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

//! The launch adapter: the only module that builds a `Command` for
//! jj-server, jj-server's CLI, jj-daemon, jjfsd or the fork's `jj`. When a
//! flag changes, only this file changes.
//!
//! PROVISIONAL: every command line here follows the pinned revisions (see
//! `acceptance/README.md`) and may change:
//! * `jj-server --host 127.0.0.1 --port 0 --store-type memory`, or, to
//!   survive a restart, `--port <port> --store-type sqlite --sqlite-path
//!   <path>`; it logs `jj-server listening on <addr>` (jj-server's
//!   `server/src/main.rs`).
//! * jj-server's CLI (its binary is also named `jj`): `server import-git
//!   --git-dir --server --repo-id --create` and `server clone --server REPO
//!   DEST --workspace-name -r` (its `cli/src/commands/`).
//! * `jj-daemon workspace add-vfs --repository-id --workspace-name --mount
//!   [--backing] --registry`, `jj-daemon workspace add DEST --backing
//!   --repository-id --workspace-name --socket --registry` and `jj-daemon
//!   serve --socket --registry` (the fork's `daemon/src/main.rs` and
//!   `daemon/src/workspace_add.rs`). Loading a workspace from jj-server has
//!   no flags yet: `workspace add-vfs` without `--backing` refuses, and this
//!   module reports that as [`SERVER_NOT_IMPLEMENTED`]. The server flag of
//!   `serve` is `--server <url>`, agreed but not implemented yet; once
//!   `add-vfs` accepts a workspace without `--backing`, a `serve` without
//!   that flag is a harness failure, not a known red.
//! * `jj-daemon debug stats --socket`, which prints one JSON object
//!   (the fork's `daemon/src/stats.rs`).
//! * `jjfsd --daemon-socket --workspace REPO/NAME --mount --state-dir`
//!   (jj-vfs's `crates/jjfsd/src/cli.rs`).

use std::ffi::OsStr;
use std::os::unix::fs::PermissionsExt as _;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;

use crate::process::CmdOutput;
use crate::process::Ctx;
use crate::process::ManagedChild;
use crate::process::poll_until;
use crate::process::run_with_timeout;
use crate::process::tail_file;

/// How long a process gets to come up (listen, accept connections).
pub const STARTUP_TIMEOUT: Duration = Duration::from_secs(30);
/// Hard timeout of one jj or jj-server CLI command.
pub const COMMAND_TIMEOUT: Duration = Duration::from_secs(60);
/// Hard timeout of commands that write or import the whole fixture.
pub const FIXTURE_TIMEOUT: Duration = Duration::from_secs(180);

/// The binaries under test. Each comes from an environment variable only.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Bin {
    JjServer,
    JjServerCli,
    JjDaemon,
    Jjfsd,
    Jj,
}

impl Bin {
    pub fn env_var(self) -> &'static str {
        match self {
            Self::JjServer => "JJ_SERVER_BIN",
            Self::JjServerCli => "JJ_SERVER_CLI_BIN",
            Self::JjDaemon => "JJ_DAEMON_BIN",
            Self::Jjfsd => "JJFSD_BIN",
            Self::Jj => "JJ_BIN",
        }
    }

    /// How to build it, as `acceptance/README.md` says.
    pub fn build_hint(self) -> &'static str {
        match self {
            Self::JjServer => "jj-vcs/jj-server at JJ_SERVER_REV: cargo build -p jj-server",
            Self::JjServerCli => {
                "jj-vcs/jj-server at JJ_SERVER_REV: cargo build -p cli, then copy target/debug/jj \
                 to jj-server-cli"
            }
            Self::JjDaemon => "pashadia/jj at FORK_DAEMON_REV: cargo build -p jj-daemon",
            Self::Jjfsd => "jj-vcs/jj-vfs at JJ_VFS_REV: cargo build -p jjfsd",
            Self::Jj => "pashadia/jj at FORK_DAEMON_REV: cargo build -p jj-cli --bin jj",
        }
    }
}

/// The path in `bin`'s variable. `Err` says what is missing if it is unset;
/// a variable that names no executable file panics (a broken setup always
/// fails).
pub fn locate(bin: Bin) -> Result<PathBuf, String> {
    match std::env::var_os(bin.env_var()) {
        Some(value) if !value.is_empty() => {
            let path = PathBuf::from(value);
            let executable = std::fs::metadata(&path)
                .is_ok_and(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0);
            assert!(
                executable,
                "{}={} is not an executable file",
                bin.env_var(),
                path.display()
            );
            Ok(path)
        }
        _ => Err(format!(
            "{} is not set (build: {})",
            bin.env_var(),
            bin.build_hint()
        )),
    }
}

fn path_of(bin: Bin) -> PathBuf {
    locate(bin).unwrap_or_else(|missing| panic!("{missing}"))
}

/// Why a launch did not happen.
#[derive(Debug)]
pub enum LaunchError {
    /// The feature or the binary is not there yet: the test is red.
    NotAvailable(NotAvailable),
    /// It is there and failed: the test fails.
    Failed(String),
}

#[derive(Debug)]
pub enum NotAvailable {
    NotImplemented(String),
}

impl NotAvailable {
    /// The `RED:` message tests fail with.
    pub fn red_message(&self) -> String {
        match self {
            Self::NotImplemented(what) => format!("RED: not implemented: {what}"),
        }
    }
}

/// Turns a launch result into its value, a `RED:` panic (not available) or
/// a plain panic (failed).
pub trait OrRed<T> {
    fn or_red(self) -> T;
}

impl<T> OrRed<T> for Result<T, LaunchError> {
    #[track_caller]
    fn or_red(self) -> T {
        match self {
            Ok(value) => value,
            Err(LaunchError::NotAvailable(missing)) => panic!("{}", missing.red_message()),
            Err(LaunchError::Failed(message)) => panic!("{message}"),
        }
    }
}

fn command(ctx: &Ctx, bin: Bin) -> Command {
    let mut command = Command::new(path_of(bin));
    ctx.isolate(&mut command);
    command
}

// --- jj-server ---------------------------------------------------------------

/// A running jj-server.
pub struct JjServer {
    pub child: ManagedChild,
    /// `http://127.0.0.1:<port>`.
    pub url: String,
    /// The port it listens on.
    pub port: u16,
}

/// Starts jj-server with a memory store on a free port and waits for its
/// `listening on` line.
pub fn start_jj_server(ctx: &Ctx) -> Result<JjServer, LaunchError> {
    start_jj_server_with(ctx, None, 0)
}

/// Starts jj-server on `port` (0: a free one) and waits for its `listening
/// on` line. With `state_dir`, its store is SQLite in `state_dir`
/// (`--store-type sqlite --sqlite-path <state_dir>/jj_server.db`, blobs
/// beside it in `jj_server.db.blobs`), so a jj-server started again on the
/// same `state_dir` has the same repositories and workspaces; without it,
/// a memory store, lost when jj-server stops.
pub fn start_jj_server_with(
    ctx: &Ctx,
    state_dir: Option<&Path>,
    port: u16,
) -> Result<JjServer, LaunchError> {
    let mut command = command(ctx, Bin::JjServer);
    command.args(["--host", "127.0.0.1", "--port", &port.to_string()]);
    match state_dir {
        Some(dir) => {
            std::fs::create_dir_all(dir).unwrap();
            command
                .args(["--store-type", "sqlite", "--sqlite-path"])
                .arg(dir.join("jj_server.db"));
        }
        None => {
            command.args(["--store-type", "memory"]);
        }
    }
    command.env("NO_COLOR", "1");
    let log = ctx.logs.join("jj-server.log");
    // A jj-server started again appends to the same log: read only what
    // this one writes.
    let skip = std::fs::metadata(&log).map_or(0, |meta| meta.len() as usize);
    let mut child = ManagedChild::spawn("jj-server", command, log.clone())
        .map_err(|err| LaunchError::Failed(format!("cannot start jj-server: {err}")))?;
    let mut address = None;
    poll_until(STARTUP_TIMEOUT, || {
        let bytes = std::fs::read(&log).unwrap_or_default();
        address = listening_address(&String::from_utf8_lossy(
            bytes.get(skip..).unwrap_or_default(),
        ));
        address.is_some() || child.exited().is_some()
    });
    let port = address
        .as_deref()
        .and_then(|address| address.rsplit_once(':'))
        .and_then(|(_, port)| port.parse().ok());
    match (address, port) {
        (Some(address), Some(port)) => Ok(JjServer {
            child,
            url: format!("http://{address}"),
            port,
        }),
        _ => Err(LaunchError::Failed(format!(
            "jj-server did not log `listening on <host>:<port>` within {STARTUP_TIMEOUT:?} (exit: \
             {:?}):\n{}",
            child.exited(),
            child.tail(30)
        ))),
    }
}

/// The address after `listening on ` in jj-server's log, without any
/// terminal escape that follows it.
fn listening_address(log: &str) -> Option<String> {
    log.lines().find_map(|line| {
        let (_, rest) = line.split_once("listening on ")?;
        let address: String = rest
            .chars()
            .take_while(|c| !c.is_whitespace() && *c != '\u{1b}')
            .collect();
        (!address.is_empty()).then_some(address)
    })
}

/// Runs jj-server's CLI in `cwd`. Its own caching daemon stays off.
pub fn server_cli<I, S>(ctx: &Ctx, cwd: &Path, args: I, timeout: Duration) -> CmdOutput
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    let mut command = command(ctx, Bin::JjServerCli);
    command
        .current_dir(cwd)
        .args(args)
        .env("JJ_SERVER_USE_DAEMON", "0");
    run_with_timeout(ctx, "jj-server-cli", command, timeout)
}

fn checked(output: CmdOutput) -> Result<CmdOutput, LaunchError> {
    if output.success() {
        Ok(output)
    } else {
        Err(LaunchError::Failed(output.describe()))
    }
}

/// Imports the Git repository at `git_dir` into jj-server as `repo_id`.
pub fn import_git(ctx: &Ctx, url: &str, git_dir: &Path, repo_id: &str) -> Result<(), LaunchError> {
    let mut args = vec!["server".into(), "import-git".into(), "--git-dir".into()];
    args.push(git_dir.as_os_str().to_owned());
    for arg in ["--server", url, "--repo-id", repo_id, "--create"] {
        args.push(arg.into());
    }
    checked(server_cli(ctx, &ctx.root, args, FIXTURE_TIMEOUT)).map(drop)
}

/// Creates the server workspace record `workspace_name` at `revision`, with
/// a local workspace in `dest` that nothing else uses.
///
/// `server import-git --create` writes commits and bookmarks but no
/// workspace (no `@` in the view, no `WorkspaceService` record); `server
/// clone` creates the record. Always with `-r`; never `server init`, which
/// creates a new repository. Confirmed by the owner of the jj-daemon to
/// jj-server work.
pub fn create_server_workspace(
    ctx: &Ctx,
    url: &str,
    repo_id: &str,
    workspace_name: &str,
    revision: &str,
    dest: &Path,
) -> Result<(), LaunchError> {
    let mut args: Vec<std::ffi::OsString> = vec![
        "server".into(),
        "clone".into(),
        "--server".into(),
        url.into(),
    ];
    args.push(repo_id.into());
    args.push(dest.as_os_str().to_owned());
    for arg in ["--workspace-name", workspace_name, "-r", revision] {
        args.push(arg.into());
    }
    checked(server_cli(ctx, &ctx.root, args, FIXTURE_TIMEOUT)).map(drop)
}

// --- jj-daemon ---------------------------------------------------------------

/// Where a jj-daemon workspace's repository lives.
pub enum Backing<'a> {
    /// A local jj workspace (`--backing`).
    Local(&'a Path),
    /// A repository in jj-server.
    Server { url: &'a str },
}

/// The start of the not-implemented message of every server-backend step
/// in jj-daemon, agreed with the owner of the jj-daemon to jj-server work.
pub const SERVER_NOT_IMPLEMENTED: &str = "jj-daemon: server connection not implemented";

/// jj-daemon's own line saying that the server backend is not implemented,
/// if `output` has one: a line where the text of [`SERVER_NOT_IMPLEMENTED`]
/// follows one or more `jj-daemon:` prefixes (jj-daemon's `main` prefixes
/// every error, so an error that carries the prefix itself shows it twice),
/// or the refusal of `workspace add-vfs` without `--backing` at the pin.
fn server_not_implemented_line(output: &str) -> Option<&str> {
    const PREFIX: &str = "jj-daemon:";
    let text = SERVER_NOT_IMPLEMENTED
        .strip_prefix(PREFIX)
        .unwrap()
        .trim_start();
    output.lines().map(str::trim).find(|line| {
        let mut rest = *line;
        let mut prefixed = false;
        while let Some(after) = rest.strip_prefix(PREFIX) {
            rest = after.trim_start();
            prefixed = true;
        }
        (prefixed && rest.starts_with(text))
            || line
                .contains("--backing is required until jj-daemon loads workspaces from jj-server")
    })
}

/// `jj-daemon workspace add-vfs`: registers a workspace that jjfsd serves
/// on `mount`.
pub fn daemon_add_vfs(
    ctx: &Ctx,
    registry: &Path,
    repository_id: &str,
    workspace_name: &str,
    mount: &Path,
    backing: Backing<'_>,
) -> Result<(), LaunchError> {
    let mut command = command(ctx, Bin::JjDaemon);
    command
        .args(["workspace", "add-vfs", "--repository-id", repository_id])
        .args(["--workspace-name", workspace_name])
        .arg("--mount")
        .arg(mount)
        .arg("--registry")
        .arg(registry);
    if let Backing::Local(backing) = backing {
        command.arg("--backing").arg(backing);
    }
    let output = run_with_timeout(ctx, "jj-daemon workspace add-vfs", command, COMMAND_TIMEOUT);
    // A hang is a failure, never "not implemented", whatever it printed.
    if output.timed_out() {
        return Err(LaunchError::Failed(output.describe()));
    }
    if let Backing::Server { .. } = backing
        && !output.success()
        && let Some(line) = server_not_implemented_line(&output.stderr_str())
    {
        return Err(LaunchError::NotAvailable(NotAvailable::NotImplemented(
            format!(
                "{SERVER_NOT_IMPLEMENTED} (`workspace add-vfs` without --backing says: {line})"
            ),
        )));
    }
    checked(output).map(drop)
}

/// `jj-daemon workspace add`: a jj-daemon workspace whose `.jj` is a real
/// directory in `dest` (not a mount).
pub fn daemon_add(
    ctx: &Ctx,
    registry: &Path,
    socket: &Path,
    dest: &Path,
    backing: &Path,
    repository_id: &str,
    workspace_name: &str,
) -> Result<(), LaunchError> {
    let mut command = command(ctx, Bin::JjDaemon);
    command
        .args(["workspace", "add"])
        .arg(dest)
        .arg("--backing")
        .arg(backing)
        .args(["--repository-id", repository_id])
        .args(["--workspace-name", workspace_name])
        .arg("--socket")
        .arg(socket)
        .arg("--registry")
        .arg(registry);
    checked(run_with_timeout(
        ctx,
        "jj-daemon workspace add",
        command,
        COMMAND_TIMEOUT,
    ))
    .map(drop)
}

/// `jj-daemon serve`, waiting until the socket accepts a connection. With
/// `server`, jj-daemon is to load its workspaces from that jj-server.
pub fn daemon_serve(
    ctx: &Ctx,
    socket: &Path,
    registry: &Path,
    server: Option<&str>,
) -> Result<ManagedChild, LaunchError> {
    daemon_serve_as(
        ctx,
        "jj-daemon",
        socket,
        registry,
        server,
        None,
        HeadPoll::Default,
    )
}

/// Whether a jj-daemon follows changes made elsewhere without a command:
/// `serve --head-poll-interval` (fork PR #55).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeadPoll {
    /// jj-daemon's default interval (1 s on a local repository).
    Default,
    /// `--head-poll-interval 0`: the mount's `@` moves only with a command.
    Off,
}

/// [`daemon_serve`] for one of several jj-daemons of a test: `name` names
/// the process and its log (`logs/<name>.log`), and `state_home`, if given,
/// is its `XDG_STATE_HOME`, kept apart from the other jj-daemons' as on
/// another machine. With `--registry` jj-daemon keeps its transaction
/// ledger next to the registry, not there: `registry-b.toml`'s in
/// `registry-b.transactions` (fork PR #57).
pub fn daemon_serve_as(
    ctx: &Ctx,
    name: &str,
    socket: &Path,
    registry: &Path,
    server: Option<&str>,
    state_home: Option<&Path>,
    head_poll: HeadPoll,
) -> Result<ManagedChild, LaunchError> {
    if let Some(url) = server {
        let mut help = command(ctx, Bin::JjDaemon);
        help.args(["serve", "--help"]);
        let help = run_with_timeout(ctx, "jj-daemon serve --help", help, COMMAND_TIMEOUT);
        if !help.success() {
            return Err(LaunchError::Failed(help.describe()));
        }
        // clap lists each option on its own line: `  --server <URL>  ...`.
        let has_flag = help.stdout_str().lines().any(|line| {
            let line = line.trim_start();
            line.strip_prefix("--server")
                .is_some_and(|rest| rest.is_empty() || rest.starts_with([' ', '=', '<']))
        });
        // `workspace add-vfs` without --backing ran before this and
        // jj-daemon accepted it, so jj-daemon has a server path: a missing
        // flag means it has another name than the provisional one.
        if !has_flag {
            return Err(LaunchError::Failed(format!(
                "`jj-daemon serve --help` lists no --server flag (wanted for {url}); `--server \
                 <url>` is the provisional name agreed with jj-server's owner: update \
                 acceptance/src/launch.rs to jj-daemon's flag\n{}",
                help.stdout_str()
            )));
        }
    }
    // A killed jj-daemon leaves its socket behind.
    std::fs::remove_file(socket).ok();
    let mut command = command(ctx, Bin::JjDaemon);
    command
        .arg("serve")
        .arg("--socket")
        .arg(socket)
        .arg("--registry")
        .arg(registry);
    if let Some(url) = server {
        command.args(["--server", url]);
    }
    if head_poll == HeadPoll::Off {
        command.args(["--head-poll-interval", "0"]);
    }
    if let Some(state_home) = state_home {
        command.env("XDG_STATE_HOME", state_home);
    }
    let mut child = ManagedChild::spawn(name, command, ctx.logs.join(format!("{name}.log")))
        .map_err(|err| LaunchError::Failed(format!("cannot start {name}: {err}")))?;
    let up = poll_until(STARTUP_TIMEOUT, || {
        UnixStream::connect(socket).is_ok() || child.exited().is_some()
    });
    if up && child.exited().is_none() {
        return Ok(child);
    }
    if server.is_some()
        && child.exited().is_some()
        && let Some(line) =
            server_not_implemented_line(&std::fs::read_to_string(child.log()).unwrap_or_default())
    {
        return Err(LaunchError::NotAvailable(NotAvailable::NotImplemented(
            format!("{SERVER_NOT_IMPLEMENTED} (`serve --server` says: {line})"),
        )));
    }
    Err(LaunchError::Failed(format!(
        "{name} did not accept connections on {} within {STARTUP_TIMEOUT:?} (exit: {:?}):\n{}",
        socket.display(),
        child.exited(),
        child.tail(30)
    )))
}

/// `jj-daemon debug stats --socket <socket>` (fork PR #58): the counters
/// of the jj-daemon listening on `socket`, as one JSON object. They only
/// grow; a test takes the difference of two readings.
pub fn daemon_stats(ctx: &Ctx, socket: &Path) -> Result<serde_json::Value, LaunchError> {
    let mut command = command(ctx, Bin::JjDaemon);
    command.args(["debug", "stats", "--socket"]).arg(socket);
    let output = checked(run_with_timeout(
        ctx,
        "jj-daemon debug stats",
        command,
        COMMAND_TIMEOUT,
    ))?;
    serde_json::from_slice(&output.stdout).map_err(|err| {
        LaunchError::Failed(format!(
            "`jj-daemon debug stats` printed no JSON object ({err}): {}",
            output.describe()
        ))
    })
}

// --- jjfsd -------------------------------------------------------------------

/// Starts jjfsd on `mount`. Does not wait for the mount: the caller checks
/// readiness through the mount itself, with timeouts.
pub fn jjfsd(
    ctx: &Ctx,
    socket: &Path,
    repository_id: &str,
    workspace_name: &str,
    mount: &Path,
    state_dir: &Path,
) -> Result<ManagedChild, LaunchError> {
    jjfsd_as(
        ctx,
        "jjfsd",
        socket,
        repository_id,
        workspace_name,
        mount,
        state_dir,
    )
}

/// [`jjfsd`] for one of several jjfsds of a test: `name` names the process
/// and its log (`logs/<name>.log`).
pub fn jjfsd_as(
    ctx: &Ctx,
    name: &str,
    socket: &Path,
    repository_id: &str,
    workspace_name: &str,
    mount: &Path,
    state_dir: &Path,
) -> Result<ManagedChild, LaunchError> {
    let mut command = command(ctx, Bin::Jjfsd);
    command
        .arg("--daemon-socket")
        .arg(socket)
        .args(["--workspace", &format!("{repository_id}/{workspace_name}")])
        .arg("--mount")
        .arg(mount)
        .arg("--state-dir")
        .arg(state_dir)
        .env("RUST_LOG", "jjfsd=info");
    ManagedChild::spawn(name, command, ctx.logs.join(format!("{name}.log")))
        .map_err(|err| LaunchError::Failed(format!("cannot start {name}: {err}")))
}

// --- the fork's jj, and shell commands -----------------------------------------

/// Runs the fork's `jj` in `cwd`.
pub fn jj<I, S>(ctx: &Ctx, cwd: &Path, args: I, timeout: Duration) -> CmdOutput
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    let mut command = command(ctx, Bin::Jj);
    command.current_dir(cwd).args(args);
    run_with_timeout(ctx, "jj", command, timeout)
}

/// Runs `script` with `bash -c` in `cwd`.
pub fn bash(ctx: &Ctx, cwd: &Path, script: &str, timeout: Duration) -> CmdOutput {
    let mut command = Command::new("bash");
    ctx.isolate(&mut command);
    command.current_dir(cwd).arg("-c").arg(script);
    run_with_timeout(ctx, "bash", command, timeout)
}

/// The last lines of a log under the temporary root.
pub fn log_tail(ctx: &Ctx, name: &str, lines: usize) -> String {
    tail_file(&ctx.logs.join(name), lines)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_listening_address() {
        assert_eq!(
            listening_address("x\n2026 INFO jj-server listening on 127.0.0.1:4242\n"),
            Some("127.0.0.1:4242".to_owned())
        );
        assert_eq!(
            listening_address("INFO jj-server listening on 127.0.0.1:1\u{1b}[0m\n"),
            Some("127.0.0.1:1".to_owned())
        );
        assert_eq!(listening_address("starting\n"), None);
    }

    #[test]
    fn test_server_not_implemented_line() {
        let agreed = "jj-daemon: server connection not implemented: clone";
        assert_eq!(server_not_implemented_line(agreed), Some(agreed));
        let doubled = "jj-daemon: jj-daemon: server connection not implemented";
        assert_eq!(
            server_not_implemented_line(&format!("x\n  {doubled}\n")),
            Some(doubled)
        );
        let refusal =
            "Error: --backing is required until jj-daemon loads workspaces from jj-server";
        assert_eq!(server_not_implemented_line(refusal), Some(refusal));
        assert_eq!(
            server_not_implemented_line("server connection not implemented"),
            None
        );
        assert_eq!(
            server_not_implemented_line(
                "jj-daemon: cannot bind: server connection not implemented"
            ),
            None
        );
    }
}
