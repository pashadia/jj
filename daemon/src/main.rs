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
}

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
    head_poll: jj_daemon::HeadPoll,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Next to the registry: two jj-daemons with registries of their own
    // keep their own records, which only one jj-daemon may use.
    let ledger_dir = jj_daemon::ledger_dir_for_registry(&registry_path);
    eprintln!(
        "jj-daemon: listening on {} (pid {}), workspaces in {}, transactions in {}",
        socket_path.display(),
        std::process::id(),
        registry_path.display(),
        ledger_dir.display()
    );
    if let Some(old) = jj_daemon::ledger_records_left_behind(&ledger_dir)? {
        // Not moved: the records may belong to a jj-daemon that serves the
        // default registry.
        eprintln!(
            "jj-daemon: warning: transaction records in {} are no longer read: with --registry, \
             this jj-daemon keeps them in {}, so a command re-sent across this restart may run \
             twice",
            old.display(),
            ledger_dir.display()
        );
    }
    let stop = async {
        tokio::signal::ctrl_c().await.ok();
    };
    jj_daemon::serve_with_head_poll(
        socket_path,
        registry_path,
        Some(ledger_dir),
        head_poll,
        stop,
    )
    .await?;
    eprintln!("jj-daemon: stopped");
    Ok(())
}

fn main() -> ExitCode {
    let result = match Command::parse() {
        Command::Serve(args) => tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .map_err(Into::into)
            .and_then(|runtime| {
                let served = runtime.block_on(serve(
                    args.socket.unwrap_or_else(endpoint::default_socket_path),
                    args.registry.unwrap_or_else(registry::default_path),
                    args.head_poll_interval.unwrap_or_default(),
                ));
                // Dropping the runtime would wait for every blocking task,
                // such as a read of the operation heads that never returns.
                runtime.shutdown_timeout(SHUTDOWN_TIMEOUT);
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
}
