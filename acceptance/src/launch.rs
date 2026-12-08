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
//!   --backing --registry`, `jj-daemon workspace add DEST --backing
//!   --repository-id --workspace-name --socket --registry` and `jj-daemon
//!   serve --socket --registry` (the fork's `daemon/src/main.rs` and
//!   `daemon/src/workspace_add.rs`). `--backing` is always a local jj
//!   workspace; on the server backend it is one made by jj-server's `server
//!   clone`, whose repository is in jj-server (fork PR #51's model). The
//!   pinned jj-daemon cannot load its stores: this module reports that as
//!   [`SERVER_STORE_NOT_LOADED`].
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
/// Hard timeout of `jj-daemon debug stats`, which only reads counters.
pub const STATS_TIMEOUT: Duration = Duration::from_secs(5);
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

/// The start of the not-implemented message when jj-daemon cannot load a
/// backing workspace whose repository is in jj-server.
pub const SERVER_STORE_NOT_LOADED: &str =
    "jj-daemon cannot load a backing workspace whose repository is in jj-server";

/// The jj-daemon revision known to lack jj-server's store factories: the
/// pin `FORK_DAEMON_REV` in `.github/workflows/acceptance.yml`, which it
/// must equal (move both together). Only there is "Cannot read
/// the repo" on a jj-server backing a known red. Delete it, and the known
/// red with it, when the pin moves to a jj-daemon that loads jj-server
/// repositories (fork PR #51).
pub const DAEMON_REV_WITHOUT_SERVER_STORES: &str = "2986ee596ccc2730b3550f59e272d3dbec26847d";

/// The variable that names the jj-daemon commit under test: the CI's
/// checked-out commit, or `dev.sh bins`'s.
pub const DAEMON_REV_VAR: &str = "JJ_DAEMON_REV";

/// The store type of jj-server's backend in a workspace's
/// `.jj/repo/store/type` (jj-server's `lib/src/backend/mod.rs`).
const SERVER_STORE_TYPE: &str = "jj_server";

/// jj-daemon's line for a backing workspace whose stores it cannot load:
/// jj-lib's `WorkspaceLoadError::StoreLoadError`, which jj-daemon's `main`
/// prints without its cause. A jj-daemon without jj-server's store
/// factories (the pin) fails so on a jj-server backing.
fn store_not_loaded_line(stderr: &str) -> Option<&str> {
    stderr
        .lines()
        .map(str::trim)
        .find(|line| *line == "jj-daemon: Cannot read the repo")
}

/// `jj-daemon workspace add-vfs`: registers a workspace that jjfsd serves
/// on `mount`, run in the local jj workspace `backing`, whose repository
/// is local or in jj-server.
///
/// On a backing whose store is jj-server's, a failure to load the stores
/// is reported as not implemented ([`SERVER_STORE_NOT_LOADED`]) when
/// `$JJ_DAEMON_REV` is [`DAEMON_REV_WITHOUT_SERVER_STORES`]. Any other
/// revision, or none, fails the test with the line.
pub fn daemon_add_vfs(
    ctx: &Ctx,
    registry: &Path,
    repository_id: &str,
    workspace_name: &str,
    mount: &Path,
    backing: &Path,
) -> Result<(), LaunchError> {
    let mut command = command(ctx, Bin::JjDaemon);
    command
        .args(["workspace", "add-vfs", "--repository-id", repository_id])
        .args(["--workspace-name", workspace_name])
        .arg("--mount")
        .arg(mount)
        .arg("--backing")
        .arg(backing)
        .arg("--registry")
        .arg(registry);
    let output = run_with_timeout(ctx, "jj-daemon workspace add-vfs", command, COMMAND_TIMEOUT);
    // A hang is a failure, never "not implemented", whatever it printed.
    if output.timed_out() {
        return Err(LaunchError::Failed(output.describe()));
    }
    let store_type = std::fs::read_to_string(backing.join(".jj/repo/store/type")).ok();
    if !output.success()
        && store_type.as_deref() == Some(SERVER_STORE_TYPE)
        && let Some(line) = store_not_loaded_line(&output.stderr_str())
    {
        let revision = std::env::var(DAEMON_REV_VAR).unwrap_or_default();
        let which = match revision.as_str() {
            "" => {
                return Err(LaunchError::Failed(format!(
                    "jj-daemon cannot load the backing workspace {}, whose store type is \
                     {SERVER_STORE_TYPE}: `workspace add-vfs` says: {line}\n${DAEMON_REV_VAR} is \
                     unset, so the harness cannot tell whether this jj-daemon is the one known to \
                     lack jj-server's store factories ({DAEMON_REV_WITHOUT_SERVER_STORES}): run \
                     the tests through acceptance/docker/dev.sh, or set ${DAEMON_REV_VAR} to the \
                     jj-daemon commit under test.\n{}",
                    backing.display(),
                    output.describe()
                )));
            }
            DAEMON_REV_WITHOUT_SERVER_STORES => format!("jj-daemon at {revision}"),
            _ => {
                return Err(LaunchError::Failed(format!(
                    "jj-daemon at {revision} cannot load the backing workspace {}, whose store \
                     type is {SERVER_STORE_TYPE}: `workspace add-vfs` says: {line}\nOnly \
                     {DAEMON_REV_WITHOUT_SERVER_STORES} is known to lack jj-server's store \
                     factories.\n{}",
                    backing.display(),
                    output.describe()
                )));
            }
        };
        return Err(LaunchError::NotAvailable(NotAvailable::NotImplemented(
            format!(
                "{SERVER_STORE_NOT_LOADED} ({which}; store type {SERVER_STORE_TYPE}; `workspace \
                 add-vfs` says: {line})"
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

/// `jj-daemon serve`, waiting until the socket accepts a connection.
pub fn daemon_serve(
    ctx: &Ctx,
    socket: &Path,
    registry: &Path,
) -> Result<ManagedChild, LaunchError> {
    daemon_serve_as(ctx, "jj-daemon", socket, registry, HeadPoll::Default)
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
/// the process and its log (`logs/<name>.log`).
///
/// With `--registry`, jj-daemon keeps its transaction ledger next to the
/// registry, not in `XDG_STATE_HOME` (fork PR #57), so jj-daemons with
/// registries of their own never share one: see [`ledger_dirs`].
pub fn daemon_serve_as(
    ctx: &Ctx,
    name: &str,
    socket: &Path,
    registry: &Path,
    head_poll: HeadPoll,
) -> Result<ManagedChild, LaunchError> {
    // A killed jj-daemon leaves its socket behind.
    std::fs::remove_file(socket).ok();
    let mut command = command(ctx, Bin::JjDaemon);
    command
        .arg("serve")
        .arg("--socket")
        .arg(socket)
        .arg("--registry")
        .arg(registry);
    if head_poll == HeadPoll::Off {
        command.args(["--head-poll-interval", "0"]);
    }
    let mut child = ManagedChild::spawn(name, command, ctx.logs.join(format!("{name}.log")))
        .map_err(|err| LaunchError::Failed(format!("cannot start {name}: {err}")))?;
    let up = poll_until(STARTUP_TIMEOUT, || {
        UnixStream::connect(socket).is_ok() || child.exited().is_some()
    });
    if up && child.exited().is_none() {
        return Ok(child);
    }
    Err(LaunchError::Failed(format!(
        "{name} did not accept connections on {} within {STARTUP_TIMEOUT:?} (exit: {:?}):\n{}",
        socket.display(),
        child.exited(),
        child.tail(30)
    )))
}

/// Where a jj-daemon serving `registry` keeps its transaction ledger:
/// `registry.transactions` for `registry.toml` at the pin (2986ee59), and
/// `registry.toml.transactions` in later revisions of fork PR #57. Both,
/// as the harness does not know which jj-daemon it runs.
pub fn ledger_dirs(registry: &Path) -> [PathBuf; 2] {
    let mut appended = registry.as_os_str().to_owned();
    appended.push(".transactions");
    [registry.with_extension("transactions"), appended.into()]
}

/// `jj-daemon debug stats --socket <socket>` (fork PR #58): the counters
/// of the jj-daemon listening on `socket`, as one JSON object. They only
/// grow; a test takes the difference of two readings. The command has no
/// deadline of its own on the connection or the request, so it runs with
/// [`STATS_TIMEOUT`]; running out of it is an error that names the socket.
pub fn daemon_stats(ctx: &Ctx, socket: &Path) -> Result<serde_json::Value, LaunchError> {
    let mut command = command(ctx, Bin::JjDaemon);
    command.args(["debug", "stats", "--socket"]).arg(socket);
    // The socket is in `what`, so every error below names it.
    let what = format!("jj-daemon debug stats --socket {}", socket.display());
    let output = run_with_timeout(ctx, &what, command, STATS_TIMEOUT);
    if output.timed_out() {
        return Err(LaunchError::Failed(format!(
            "`{what}` did not return within {STATS_TIMEOUT:?}: the jj-daemon on that socket does \
             not answer"
        )));
    }
    let output = checked(output)?;
    serde_json::from_slice(&output.stdout).map_err(|err| {
        LaunchError::Failed(format!(
            "no JSON object in the output ({err}) of {}",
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
    fn test_ledger_dirs() {
        assert_eq!(
            ledger_dirs(Path::new("/r/registry-b.toml")),
            [
                PathBuf::from("/r/registry-b.transactions"),
                PathBuf::from("/r/registry-b.toml.transactions"),
            ]
        );
    }

    #[test]
    fn test_store_not_loaded_line() {
        let line = "jj-daemon: Cannot read the repo";
        assert_eq!(store_not_loaded_line(&format!("x\n  {line}\n")), Some(line));
        assert_eq!(
            store_not_loaded_line("jj-daemon: Cannot read the repo: other"),
            None
        );
        assert_eq!(store_not_loaded_line("Cannot read the repo"), None);
    }
}
