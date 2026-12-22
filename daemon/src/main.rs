// Copyright 2026 The Jujutsu Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The `jj-daemon` command line: serve, and manage served workspaces.

use std::path::PathBuf;
use std::process::ExitCode;

use clap::Parser as _;
use jj_daemon::registry;
use jj_daemon::workspace_add;
use jj_daemon_api::endpoint;
/// The per-user daemon that runs jj commands for jj-daemon workspaces.
#[derive(clap::Parser, Debug)]
#[command(version)]
enum Command {
    /// Serve requests in the foreground until interrupted.
    Serve(ServeArgs),
    /// Print the socket this user's jj-daemon listens on by default.
    SocketPath,
    /// Manage the workspaces this jj-daemon serves.
    #[command(subcommand)]
    Workspace(WorkspaceCommand),
    /// Diagnostics of a running jj-daemon. Not a stable interface.
    #[command(subcommand)]
    Debug(DebugCommand),
}

#[derive(clap::Subcommand, Debug)]
enum DebugCommand {
    /// Print the running jj-daemon's counters as JSON: file content fetched
    /// from the backend for jjfsd, by path, and VFS requests, by method.
    /// They only grow; take the difference of two readings.
    Stats {
        /// Socket of the jj-daemon to ask, instead of the default.
        #[arg(long)]
        socket: Option<PathBuf>,
    },
}

/// `jj-daemon debug stats`.
fn debug_stats(socket: PathBuf) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let stats = runtime.block_on(jj_daemon::stats::get_stats(&socket))?;
    println!("{}", jj_daemon::stats::stats_json(&stats));
    Ok(())
}

#[derive(clap::Args, Debug)]
struct ServeArgs {
    /// Socket to listen on, instead of the default.
    #[arg(long)]
    socket: Option<PathBuf>,
    /// Workspace registry, instead of the default.
    #[arg(long)]
    registry: Option<PathBuf>,
    /// How often, in seconds, each mounted workspace reads the repository's
    /// operation heads to follow changes made elsewhere: at least 0.1, or 0
    /// to turn that off.
    /// By default, every second on a local repository and every 5 s with
    /// any other operation-heads store.
    #[arg(long, value_name = "SECONDS", value_parser = parse_head_poll)]
    head_poll_interval: Option<jj_daemon::HeadPoll>,
    /// The largest file jjfsd may upload, in bytes: at most what
    /// `--max-upload-bytes-in-flight` allows one upload while the others
    /// hold their shares. 512 MiB by default.
    #[arg(long, value_name = "BYTES", value_parser = clap::value_parser!(u64).range(1..))]
    max_upload_size: Option<u64>,
    /// How many uploads from jjfsd may write at once; the others wait up to
    /// 5 s for a turn. Each writes on a thread of its own, outside the
    /// blocking pool other requests use. At most 64; 8 by default.
    #[arg(
        long,
        value_name = "N",
        value_parser = clap::value_parser!(u64)
            .range(1..=jj_daemon::UploadLimits::MAX_CONCURRENT as u64),
    )]
    max_concurrent_uploads: Option<u64>,
    /// How many bytes all uploads from jjfsd together may hold. jj-daemon
    /// holds a whole upload in memory on the Git backend, so this bounds the
    /// memory that uploads take. Half of it is shared evenly among the
    /// uploads that may write at once; the other half goes to one larger
    /// upload at a time. A larger upload that waits more than 5 s for
    /// another to end fails, and jjfsd retries it later. 1 GiB by default.
    #[arg(long, value_name = "BYTES", value_parser = clap::value_parser!(u64).range(1..))]
    max_upload_bytes_in_flight: Option<u64>,
    /// Keep no file content across reads: download each file that jjfsd
    /// reads from jj-server for that read, and delete it after (except the
    /// latest one).
    #[arg(long)]
    no_content_cache: bool,
    /// How many bytes the content cache's files may take on disk. When a new
    /// file needs room, the least recently read files that no read uses go;
    /// a file that cannot fit is not cached. 10 GiB by default.
    #[arg(long, value_name = "BYTES", conflicts_with = "no_content_cache")]
    content_cache_size: Option<u64>,
}

impl ServeArgs {
    /// The serve options the arguments ask for.
    fn options(&self) -> Result<jj_daemon::ServeOptions, String> {
        let defaults = jj_daemon::UploadLimits::default();
        let mut uploads = defaults;
        uploads.max_bytes_in_flight = self
            .max_upload_bytes_in_flight
            .unwrap_or(defaults.max_bytes_in_flight);
        if let Some(n) = self.max_concurrent_uploads {
            uploads.max_concurrent = usize::try_from(n).expect("at most MAX_CONCURRENT");
        }
        let largest = uploads.largest_upload();
        uploads.max_bytes = match self.max_upload_size {
            Some(size) if size > largest => {
                return Err(format!(
                    "--max-upload-size {size} is more than the {largest} bytes that \
                     --max-upload-bytes-in-flight {} allows one upload with \
                     --max-concurrent-uploads {}: such a file could never be uploaded",
                    uploads.max_bytes_in_flight, uploads.max_concurrent
                ));
            }
            Some(size) => size,
            None => defaults.max_bytes.min(largest),
        };
        let mut content_cache = jj_daemon::ContentCacheOptions::default();
        content_cache.persistent = !self.no_content_cache;
        if let Some(size) = self.content_cache_size {
            content_cache.max_bytes = size;
        }
        Ok(jj_daemon::ServeOptions::default()
            .with_head_poll(self.head_poll_interval.unwrap_or_default())
            .with_uploads(uploads)
            .with_content_cache(content_cache))
    }
}

/// The size of jj-daemon's blocking thread pool (tokio's default). Uploads
/// write on threads of their own, outside it.
const BLOCKING_THREADS: usize = 512;

/// How long jj-daemon waits for blocking work in flight when it stops.
const SHUTDOWN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

/// The shortest `--head-poll-interval` other than 0.
const MIN_HEAD_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(100);

/// `--head-poll-interval`: seconds, 0 for none.
fn parse_head_poll(text: &str) -> Result<jj_daemon::HeadPoll, String> {
    let seconds: f64 = text
        .parse()
        .map_err(|_| format!("not a number of seconds: {text}"))?;
    if seconds == 0.0 {
        return Ok(jj_daemon::HeadPoll::Off);
    }
    let interval = std::time::Duration::try_from_secs_f64(seconds)
        .map_err(|_| format!("not a number of seconds: {text}"))?;
    if interval < MIN_HEAD_POLL_INTERVAL {
        return Err(format!(
            "at least {} seconds, or 0 for none",
            MIN_HEAD_POLL_INTERVAL.as_secs_f64()
        ));
    }
    Ok(jj_daemon::HeadPoll::Every(interval))
}

#[derive(clap::Subcommand, Debug)]
enum WorkspaceCommand {
    /// Create a jj-daemon workspace backed by a local jj workspace.
    Add {
        #[command(flatten)]
        args: workspace_add::WorkspaceAddArgs,
        /// Workspace registry, instead of the default.
        #[arg(long)]
        registry: Option<PathBuf>,
    },
    /// Register a workspace that jjfsd serves as a mount (jj-vfs).
    AddVfs {
        #[command(flatten)]
        args: workspace_add::WorkspaceAddVfsArgs,
        /// Workspace registry, instead of the default.
        #[arg(long)]
        registry: Option<PathBuf>,
    },
}

async fn serve(
    socket_path: PathBuf,
    registry_path: PathBuf,
    options: jj_daemon::ServeOptions,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Next to the registry: two jj-daemons with registries of their own
    // keep their own records, which only one jj-daemon may use.
    let ledger_dir = jj_daemon::ledger_dir_for_registry(&registry_path);
    if let Some((old, copied)) = jj_daemon::ledger_carry_over(&ledger_dir, &registry_path)? {
        eprintln!(
            "jj-daemon: copied {copied} transaction record(s) of this registry's workspaces from \
             {} to {}",
            old.display(),
            ledger_dir.display()
        );
    }
    // `kill`, `systemctl stop` and logging out send SIGTERM: stop as on
    // Ctrl-C, so that requests in flight finish and jjfsd's writes are
    // snapshotted: jjfsd may be stopping too.
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let stop = async move {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate.recv() => {}
        }
        eprintln!("jj-daemon: stopping; send the signal again to stop at once");
        // Tokio keeps catching both signals, so without this only SIGKILL
        // would end a stop that hangs on a request in flight.
        tokio::spawn(async move {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = terminate.recv() => {}
            }
            eprintln!("jj-daemon: stopping at once, without finishing the requests in flight");
            std::process::exit(1);
        });
    };
    jj_daemon::serve_with_options(socket_path, registry_path, Some(ledger_dir), options, stop)
        .await?;
    eprintln!("jj-daemon: stopped");
    Ok(())
}

fn main() -> ExitCode {
    let result = match Command::parse() {
        Command::Serve(args) => args.options().map_err(Into::into).and_then(|options| {
            // Spans go to an OTLP collector only if
            // `OTEL_EXPORTER_OTLP_ENDPOINT` is set.
            let spans = jj_daemon::telemetry::install();
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .max_blocking_threads(BLOCKING_THREADS)
                .enable_all()
                .build()?;
            let served = runtime.block_on(serve(
                args.socket.unwrap_or_else(endpoint::default_socket_path),
                args.registry.unwrap_or_else(registry::default_path),
                options,
            ));
            // Dropping the runtime would wait for every blocking task,
            // such as a read of the operation heads that never returns.
            runtime.shutdown_timeout(SHUTDOWN_TIMEOUT);
            // Sends the spans that are left, those of the requests that
            // finished during the shutdown included. Outside the runtime: the
            // exporter blocks.
            drop(spans);
            served
        }),
        Command::SocketPath => {
            println!("{}", endpoint::default_socket_path().display());
            Ok(())
        }
        Command::Debug(DebugCommand::Stats { socket }) => {
            debug_stats(socket.unwrap_or_else(endpoint::default_socket_path))
        }
        Command::Workspace(WorkspaceCommand::Add { args, registry }) => {
            workspace_add::run(&args, &registry.unwrap_or_else(registry::default_path))
                .map_err(|err| err.to_string().into())
        }
        Command::Workspace(WorkspaceCommand::AddVfs { args, registry }) => {
            workspace_add::run_vfs(&args, &registry.unwrap_or_else(registry::default_path))
                .map_err(|err| err.to_string().into())
        }
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("jj-daemon: {err}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_add_vfs_command_line() {
        let command = Command::try_parse_from([
            "jj-daemon",
            "workspace",
            "add-vfs",
            "--repository-id",
            "repo-1",
            "--workspace-name",
            "ws",
            "--mount",
            "/mnt/ws",
        ])
        .unwrap();
        let Command::Workspace(WorkspaceCommand::AddVfs { args, registry }) = command else {
            panic!("{command:?}");
        };
        assert_eq!(args.repository_id, "repo-1");
        assert_eq!(args.workspace_name, "ws");
        assert_eq!(args.mount, PathBuf::from("/mnt/ws"));
        assert_eq!(args.backing, None);
        assert_eq!(registry, None);
    }

    #[test]
    fn test_head_poll_interval() {
        let parse = |args: &[&str]| {
            let Command::Serve(args) =
                Command::try_parse_from([&["jj-daemon", "serve"], args].concat()).unwrap()
            else {
                panic!();
            };
            args.head_poll_interval
        };
        assert_eq!(parse(&[]), None);
        assert_eq!(
            parse(&["--head-poll-interval", "2.5"]),
            Some(jj_daemon::HeadPoll::Every(
                std::time::Duration::from_millis(2500)
            ))
        );
        assert_eq!(
            parse(&["--head-poll-interval", "0"]),
            Some(jj_daemon::HeadPoll::Off)
        );
        assert!(
            Command::try_parse_from(["jj-daemon", "serve", "--head-poll-interval", "x"]).is_err()
        );
        assert!(
            Command::try_parse_from(["jj-daemon", "serve", "--head-poll-interval", "-1"]).is_err()
        );
        // Below the minimum: a tight loop.
        assert!(
            Command::try_parse_from(["jj-daemon", "serve", "--head-poll-interval", "1e-9"])
                .is_err()
        );
        assert_eq!(
            parse(&["--head-poll-interval", "0.1"]),
            Some(jj_daemon::HeadPoll::Every(MIN_HEAD_POLL_INTERVAL))
        );
    }

    #[test]
    fn test_upload_limits() {
        let options = |args: &[&str]| {
            let Command::Serve(args) =
                Command::try_parse_from([&["jj-daemon", "serve"], args].concat()).unwrap()
            else {
                panic!();
            };
            args.options()
        };
        assert_eq!(
            options(&[]).unwrap().uploads,
            jj_daemon::UploadLimits::default()
        );
        assert_eq!(
            options(&[
                "--max-upload-size",
                "1000",
                "--max-concurrent-uploads",
                "2",
                "--max-upload-bytes-in-flight",
                "5000",
            ])
            .unwrap()
            .uploads,
            jj_daemon::UploadLimits {
                max_bytes: 1000,
                max_concurrent: 2,
                max_bytes_in_flight: 5000,
            }
        );
        // A file larger than one upload's part of the budget could never
        // be uploaded: with 2 uploads at once, 1000 bytes allow 750.
        let err = options(&[
            "--max-upload-size",
            "751",
            "--max-concurrent-uploads",
            "2",
            "--max-upload-bytes-in-flight",
            "1000",
        ])
        .unwrap_err();
        assert!(err.contains("--max-upload-bytes-in-flight"), "{err}");
        assert!(err.contains("750 bytes"), "{err}");
        // The budget alone lowers the default file size: with 8 uploads at
        // once, 1600 bytes allow 1600 - 7 * 100.
        assert_eq!(
            options(&["--max-upload-bytes-in-flight", "1600"])
                .unwrap()
                .uploads
                .max_bytes,
            900
        );
        for bad in [
            ["--max-upload-size", "0"],
            ["--max-upload-size", "1G"],
            ["--max-concurrent-uploads", "0"],
            // More than the most upload threads.
            ["--max-concurrent-uploads", "65"],
            ["--max-upload-bytes-in-flight", "0"],
        ] {
            assert!(
                Command::try_parse_from([&["jj-daemon", "serve"][..], &bad].concat()).is_err(),
                "{bad:?}"
            );
        }
        assert!(
            Command::try_parse_from(["jj-daemon", "serve", "--max-concurrent-uploads", "64"])
                .is_ok()
        );
    }

    #[test]
    fn test_content_cache_size() {
        let options = |args: &[&str]| {
            let Command::Serve(args) =
                Command::try_parse_from([&["jj-daemon", "serve"], args].concat()).unwrap()
            else {
                panic!();
            };
            args.options().unwrap().content_cache
        };
        assert_eq!(
            options(&[]).max_bytes,
            jj_daemon::ContentCacheOptions::DEFAULT_MAX_BYTES
        );
        assert_eq!(options(&["--content-cache-size", "1000"]).max_bytes, 1000);
        assert!(
            Command::try_parse_from([
                "jj-daemon",
                "serve",
                "--content-cache-size",
                "1000",
                "--no-content-cache"
            ])
            .is_err()
        );
    }
}
