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

//! A full stack on one backend: the fixture in the backend, jj-daemon
//! serving it, jjfsd mounting it. Teardown on drop, also after a panic.
//!
//! Two backends, one test body:
//! * `local`: jj-daemon on a local backing jj repository (`workspace add-vfs
//!   --backing`), as jj-vfs's end-to-end smoke script does.
//! * `server`: the fixture is imported into jj-server (memory store, or
//!   SQLite for [`Stack::start_restartable`]); jj-server's `server clone`
//!   makes the backing workspace (`server-ws`, the server's workspace
//!   record `default`), whose repository stays in jj-server, and
//!   `workspace add-vfs --backing` serves it, as in fork PR #51.
//!
//! The observer reads the backend's state from outside the stack: the head
//! operation, the workspace's working-copy commit at an operation, diffs and
//! file content.
//! * Local: the fork's `jj` with `--ignore-working-copy` in a second, plain
//!   workspace of the backing repository (`observer`, checked out at the
//!   root commit, so it holds no fixture files). Not the backing workspace
//!   itself: `workspace add-vfs` makes its working copy jj-daemon's own type
//!   (`jj_vfs`), which only jj-daemon can load. Not the mount: reading
//!   through jj-daemon would observe the system under test with itself.
//! * Server: jj-server's CLI with `--ignore-working-copy` in another
//!   workspace of the repository (`observer`, its own `server clone` at the
//!   root commit), for the same reason as on the local backend.
//!
//! Observing writes no operation: `--ignore-working-copy` never snapshots,
//! and every read is at one operation, `--at-op @` unless it names one. jj
//! would merge several operation heads into a new operation; with `--at-op
//! @` it fails instead ("resolved to more than one operation"), which the
//! observer reports as a harness error.

use std::path::Path;
use std::path::PathBuf;
use std::process::ExitStatus;
use std::time::Duration;

use crate::fixture;
use crate::launch;
use crate::launch::HeadPoll;
use crate::launch::JjServer;
use crate::launch::OrRed as _;
use crate::mount;
use crate::process::CmdOutput;
use crate::process::Ctx;
use crate::process::ManagedChild;
use crate::process::poll_until;
use crate::red::Need;
use crate::red::red;

/// The repository id jj-daemon and jj-server know the fixture by (agreed
/// with the owner of the jj-daemon to jj-server work).
pub const REPOSITORY_ID: &str = "fixture";
/// The name of the mounted workspace: jj-daemon's workspace name, the
/// server's workspace record, and the mount's
/// `.jj/working_copy/workspace`.
pub const WORKSPACE_NAME: &str = "default";
/// The jj workspace name of the local backing workspace (`jj git init`'s).
const BACKING_WORKSPACE: &str = "default";
/// The server workspace record of the observer on the server backend.
const OBSERVER_WORKSPACE: &str = "observer";
/// How long the mount gets to come up, and `jj` to work in it.
const MOUNT_TIMEOUT: Duration = Duration::from_secs(30);

/// jj-daemon's `SNAPSHOT_INTERVAL` (`daemon/src/vfs/throttle.rs` at the
/// pin): the shortest time between the starts of two snapshots that
/// jjfsd's dirty reports cause. The first report after a quiet interval
/// is snapshotted at once.
pub const SNAPSHOT_INTERVAL: Duration = Duration::from_secs(2);

/// jj-daemon's default head poll interval on a local repository, and with
/// any other operation-heads store (`daemon/src/vfs/heads.rs` at the pin).
pub const HEAD_POLL_LOCAL: Duration = Duration::from_secs(1);
pub const HEAD_POLL_OTHER: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Backend {
    Local,
    Server,
}

impl Backend {
    pub fn name(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Server => "server",
        }
    }

    /// jj-daemon's default head poll interval on this backend. The local
    /// backend's operation heads are a local store; the server backend's
    /// are jj-server's.
    pub fn head_poll_interval(self) -> Duration {
        match self {
            Self::Local => HEAD_POLL_LOCAL,
            Self::Server => HEAD_POLL_OTHER,
        }
    }

    /// The prerequisites of a full stack on this backend.
    pub fn needs(self) -> &'static [Need] {
        match self {
            Self::Local => crate::red::STACK_LOCAL,
            Self::Server => crate::red::STACK_SERVER,
        }
    }
}

/// A process of the stack, for [`Stack::kill`] and [`Stack::restart`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Process {
    JjServer,
    JjDaemon,
    Jjfsd,
}

/// Creates a jj repository (Git backend) at `dir` with the fixture
/// committed as `@-`, described [`fixture::DESCRIPTION`], with the bookmark
/// [`fixture::BOOKMARK`]. Returns the fixture commit's id.
///
/// Not colocated, as jj-daemon requires of a backing repository, unless
/// `colocate`: `server import-git` reads branches from `refs/heads`, which
/// only a colocated repository has (a non-colocated one keeps its commits
/// under `refs/jj/keep` and exports no bookmark).
pub fn create_fixture_repo(ctx: &Ctx, dir: &Path, colocate: bool) -> String {
    let jj = |cwd: &Path, args: &[&str]| {
        let output = launch::jj(ctx, cwd, args, launch::FIXTURE_TIMEOUT);
        assert!(output.success(), "fixture: {}", output.describe());
        output.stdout_str()
    };
    let colocate = if colocate {
        "--colocate"
    } else {
        "--no-colocate"
    };
    jj(&ctx.root, &["git", "init", colocate, dir.to_str().unwrap()]);
    fixture::write(dir);
    jj(dir, &["commit", "-m", fixture::DESCRIPTION]);
    jj(dir, &["bookmark", "create", fixture::BOOKMARK, "-r", "@-"]);
    jj(dir, &["log", "-r", "@-", "--no-graph", "-T", "commit_id"])
}

/// A second jj-daemon and jjfsd mounting the same workspace, as another
/// machine does: its own mount, socket, registry (and so transaction
/// ledger) and jjfsd state. See [`Stack::start_second`].
struct Second {
    mount: PathBuf,
    socket: PathBuf,
    registry: PathBuf,
    jjfsd_state: PathBuf,
    /// Its own backing directory, `backing-b`: on the local backend a second
    /// directory of workspace `default`, on the server backend a copy of
    /// `server-ws`'s `.jj`. None until `add-vfs`.
    backing: Option<PathBuf>,
    daemon: Option<ManagedChild>,
    jjfsd: Option<ManagedChild>,
}

/// Where the observer reads.
enum Observer {
    Local { dir: PathBuf },
    Server { url: String, dir: PathBuf },
}

/// A mount's working-copy state as jj-daemon recorded it, from one read of
/// its `vfs_state.toml` (see [`Stack::second_vfs_state`]).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VfsState {
    /// The operation the mount was last brought to.
    pub operation_id: Option<String>,
    /// The mount's working-copy commit at that operation.
    pub commit_id: Option<String>,
}

pub struct Stack {
    pub backend: Backend,
    /// The mount point.
    pub mount: PathBuf,
    /// jj-daemon's socket.
    pub socket: PathBuf,
    registry: PathBuf,
    jjfsd_state: PathBuf,
    /// The local backing repository (local backend only).
    backing: Option<PathBuf>,
    /// The commit holding the fixture.
    pub fixture_commit: String,
    server: Option<JjServer>,
    /// jj-server's SQLite store, if it has one (see
    /// [`Stack::start_restartable`]).
    server_state: Option<PathBuf>,
    daemon: Option<ManagedChild>,
    jjfsd: Option<ManagedChild>,
    /// jjfsd's `RUST_LOG` ([`launch::JJFSD_LOG`] or
    /// [`launch::JJFSD_LOG_REQUESTS`]).
    jjfsd_log: &'static str,
    observer: Option<Observer>,
    second: Option<Second>,
    /// The name and jjfsd of each workspace [`Stack::add_workspace`]
    /// mounted.
    workspace_jjfsds: Vec<(String, ManagedChild)>,
    torn_down: bool,
    /// Dropped last: the temporary root outlives every process.
    pub ctx: Ctx,
}

impl Stack {
    /// Starts the whole stack on `backend` and waits until `jj status` works
    /// in the mount. A missing feature fails with `RED:` at the first step
    /// that needs it.
    pub fn start(backend: Backend) -> Self {
        Self::start_with(backend, false, launch::JJFSD_LOG, None)
    }

    /// [`Stack::start`], with jjfsd's state directory (`--state-dir`) at
    /// `jjfsd_state` instead of under the temporary root, so that a test
    /// can put it on a filesystem of its own.
    pub fn start_with_jjfsd_state(backend: Backend, jjfsd_state: PathBuf) -> Self {
        Self::start_with(backend, false, launch::JJFSD_LOG, Some(jjfsd_state))
    }

    /// [`Stack::start`], with jjfsd logging every FUSE request it receives
    /// ([`launch::JJFSD_LOG_REQUESTS`]; see [`Stack::jjfsd_log`]).
    pub fn start_logging_requests(backend: Backend) -> Self {
        Self::start_with(backend, false, launch::JJFSD_LOG_REQUESTS, None)
    }

    /// [`Stack::start`], with jj-server's store in SQLite under the
    /// temporary root (`jj-server-state/`) instead of memory, so that
    /// [`Stack::restart`] can start jj-server again on the same port with
    /// the same repositories and workspaces. On the local backend, the same
    /// as [`Stack::start`].
    pub fn start_restartable(backend: Backend) -> Self {
        Self::start_with(backend, true, launch::JJFSD_LOG, None)
    }

    fn start_with(
        backend: Backend,
        restartable: bool,
        jjfsd_log: &'static str,
        jjfsd_state: Option<PathBuf>,
    ) -> Self {
        let ctx = Ctx::new();
        let root = ctx.root.clone();
        let mut stack = Self {
            backend,
            mount: root.join("mnt"),
            socket: root.join("run/d.sock"),
            registry: root.join("registry.toml"),
            jjfsd_state: jjfsd_state.unwrap_or_else(|| root.join("jjfsd-state")),
            backing: None,
            fixture_commit: String::new(),
            server: None,
            server_state: (restartable && backend == Backend::Server)
                .then(|| root.join("jj-server-state")),
            daemon: None,
            jjfsd: None,
            jjfsd_log,
            observer: None,
            second: None,
            workspace_jjfsds: Vec::new(),
            torn_down: false,
            ctx,
        };
        match backend {
            Backend::Local => stack.set_up_local(),
            Backend::Server => stack.set_up_server(),
        }
        stack.start_jjfsd();
        stack
    }

    fn set_up_local(&mut self) {
        let backing = self.ctx.root.join("backing");
        let observer = self.ctx.root.join("observer");
        self.fixture_commit = create_fixture_repo(&self.ctx, &backing, false);
        let output = launch::jj(
            &self.ctx,
            &backing,
            [
                "workspace",
                "add",
                "--name",
                "observer",
                "-r",
                "root()",
                observer.to_str().unwrap(),
            ],
            launch::COMMAND_TIMEOUT,
        );
        assert!(output.success(), "{}", output.describe());
        self.observer = Some(Observer::Local { dir: observer });
        launch::daemon_add_vfs(
            &self.ctx,
            &self.registry,
            REPOSITORY_ID,
            WORKSPACE_NAME,
            &self.mount,
            &backing,
        )
        .or_red();
        self.backing = Some(backing);
        self.daemon = Some(launch::daemon_serve(&self.ctx, &self.socket, &self.registry).or_red());
    }

    fn set_up_server(&mut self) {
        let server =
            launch::start_jj_server_with(&self.ctx, self.server_state.as_deref(), 0).or_red();
        let url = server.url.clone();
        self.server = Some(server);
        let source = self.ctx.root.join("fixture-source");
        self.fixture_commit = create_fixture_repo(&self.ctx, &source, true);
        launch::import_git(&self.ctx, &url, &source, REPOSITORY_ID).or_red();
        // No copy of the fixture stays on local disk: the backing's checkout
        // below is deleted after `add-vfs`.
        std::fs::remove_dir_all(&source).unwrap();
        // The observer: another workspace of the repository, at the root
        // commit. Not the backing: `add-vfs` makes the backing's working
        // copy jj-daemon's own type, which jj-server's CLI cannot load.
        // Cloned first, so that its operation comes before every
        // operation of the mounted workspace.
        let observer = self.ctx.root.join("observer");
        launch::create_server_workspace(
            &self.ctx,
            &url,
            REPOSITORY_ID,
            OBSERVER_WORKSPACE,
            "root()",
            &observer,
        )
        .or_red();
        // The backing: a local workspace of the jj-server repository, with
        // the server's workspace record `default` at the fixture.
        let backing = self.ctx.root.join("server-ws");
        launch::create_server_workspace(
            &self.ctx,
            &url,
            REPOSITORY_ID,
            WORKSPACE_NAME,
            fixture::BOOKMARK,
            &backing,
        )
        .or_red();
        self.observer = Some(Observer::Server { url, dir: observer });
        launch::daemon_add_vfs(
            &self.ctx,
            &self.registry,
            REPOSITORY_ID,
            WORKSPACE_NAME,
            &self.mount,
            &backing,
        )
        .or_red();
        // The VFS working copy does not use the files `server clone` checked
        // out: delete them, so that nothing can serve them.
        delete_checkout(&backing);
        self.backing = Some(backing);
        self.daemon = Some(launch::daemon_serve(&self.ctx, &self.socket, &self.registry).or_red());
    }

    /// Starts jjfsd, waits for the `.jj` marker in the mount, then for `jj
    /// status` to work there (jjfsd attaches its control stream after
    /// mounting).
    fn start_jjfsd(&mut self) {
        self.start_jjfsd_until(Settle::JjStatus);
    }

    /// Starts jjfsd and waits as far as `settle`.
    fn start_jjfsd_until(&mut self, settle: Settle) {
        let jjfsd = launch::jjfsd_as(
            &self.ctx,
            "jjfsd",
            &self.socket,
            REPOSITORY_ID,
            WORKSPACE_NAME,
            &self.mount,
            &self.jjfsd_state,
            self.jjfsd_log,
        )
        .or_red();
        let jjfsd = self.jjfsd.insert(jjfsd);
        wait_for_mount(&self.ctx, jjfsd, &self.mount, settle);
    }

    /// Starts a second jj-daemon and jjfsd that mount the same workspace,
    /// as another machine does: [`Stack::second_mount`]. Teardown covers
    /// them.
    ///
    /// Local backend: the second jj-daemon's backing is made by
    /// `add_second_backing`.
    ///
    /// Server backend: the second backing is a copy of the first
    /// (`copy_server_backing`), so the second jj-daemon serves the same
    /// jj-server workspace, `default`. Fetch follows the workspace's name,
    /// so a second server workspace (such as `default-b`) would have its
    /// own `@` and would not show the first mount's changes.
    ///
    /// The second jj-daemon follows changes made elsewhere at its default
    /// interval; see [`Stack::start_second_with`].
    pub fn start_second(&mut self) {
        self.start_second_with(HeadPoll::Default);
    }

    /// [`Stack::start_second`], with the second jj-daemon's `head_poll`:
    /// [`HeadPoll::Off`] keeps the second mount's `@` where it is until a
    /// command in that mount moves it.
    pub fn start_second_with(&mut self, head_poll: HeadPoll) {
        assert!(self.second.is_none(), "the second mount is running already");
        let root = &self.ctx.root;
        self.second = Some(Second {
            mount: root.join("mnt-b"),
            socket: root.join("run/b.sock"),
            registry: root.join("registry-b.toml"),
            jjfsd_state: root.join("jjfsd-state-b"),
            backing: None,
            daemon: None,
            jjfsd: None,
        });
        let backing = match self.backend {
            Backend::Local => self.add_second_backing(),
            Backend::Server => self.copy_server_backing(),
        };
        let ctx = &self.ctx;
        let second = self.second.as_mut().unwrap();
        launch::daemon_add_vfs(
            ctx,
            &second.registry,
            REPOSITORY_ID,
            WORKSPACE_NAME,
            &second.mount,
            &backing,
        )
        .or_red();
        second.backing = Some(backing);
        second.daemon = Some(
            launch::daemon_serve_as(
                ctx,
                "jj-daemon-b",
                &second.socket,
                &second.registry,
                head_poll,
            )
            .or_red(),
        );
        let jjfsd = launch::jjfsd_as(
            ctx,
            "jjfsd-b",
            &second.socket,
            REPOSITORY_ID,
            WORKSPACE_NAME,
            &second.mount,
            &second.jjfsd_state,
            launch::JJFSD_LOG_REQUESTS,
        )
        .or_red();
        let jjfsd = second.jjfsd.insert(jjfsd);
        wait_for_mount(ctx, jjfsd, &second.mount, Settle::JjStatus);
    }

    /// Adds workspace `name` of the fixture repository at the fixture commit,
    /// registers it with the running jj-daemon (`add-vfs`) and mounts it with
    /// a jjfsd of its own at `<root>/mnt-ws-<name>`, which it returns once `jj
    /// status` works there. One jj-daemon then serves several workspaces of
    /// one repository, each with its own `@`. Teardown covers the jjfsd. Its
    /// files are named `*-ws-<name>`, apart from [`Stack::start_second`]'s
    /// `*-b`; its jjfsd logs every FUSE request
    /// ([`Stack::workspace_jjfsd_log`]).
    ///
    /// Local backend: `jj workspace add` in the observer's directory, a plain
    /// workspace of the backing repository. Server backend: `server clone`
    /// creates the server's workspace record, as for `default`. Either way the
    /// files checked out into `<root>/backing-ws-<name>` are deleted, as
    /// `set_up_server` does for `server-ws`: nothing but the mount may serve
    /// them.
    pub fn add_workspace(&mut self, name: &str) -> PathBuf {
        let root = self.ctx.root.clone();
        let backing = root.join(format!("backing-ws-{name}"));
        let mount = root.join(format!("mnt-ws-{name}"));
        match self
            .observer
            .as_ref()
            .expect("a started stack has an observer")
        {
            Observer::Local { dir } => {
                let output = launch::jj(
                    &self.ctx,
                    dir,
                    [
                        "workspace",
                        "add",
                        "--name",
                        name,
                        "-r",
                        &self.fixture_commit,
                        backing.to_str().unwrap(),
                    ],
                    launch::COMMAND_TIMEOUT,
                );
                assert!(output.success(), "{}", output.describe());
            }
            Observer::Server { url, .. } => launch::create_server_workspace(
                &self.ctx,
                url,
                REPOSITORY_ID,
                name,
                fixture::BOOKMARK,
                &backing,
            )
            .or_red(),
        }
        delete_checkout(&backing);
        launch::daemon_add_vfs(
            &self.ctx,
            &self.registry,
            REPOSITORY_ID,
            name,
            &mount,
            &backing,
        )
        .or_red();
        let mut jjfsd = launch::jjfsd_as(
            &self.ctx,
            &format!("jjfsd-ws-{name}"),
            &self.socket,
            REPOSITORY_ID,
            name,
            &mount,
            &root.join(format!("jjfsd-state-ws-{name}")),
            launch::JJFSD_LOG_REQUESTS,
        )
        .or_red();
        wait_for_mount(&self.ctx, &mut jjfsd, &mount, Settle::JjStatus);
        self.workspace_jjfsds.push((name.to_owned(), jjfsd));
        mount
    }

    /// The log of the jjfsd of workspace `name` ([`Stack::add_workspace`]),
    /// with a line for every FUSE request ([`launch::JJFSD_LOG_REQUESTS`]).
    pub fn workspace_jjfsd_log(&self, name: &str) -> PathBuf {
        self.ctx.logs.join(format!("jjfsd-ws-{name}.log"))
    }

    /// Makes `backing-b`, the second jj-daemon's backing: a second
    /// directory of the backing repository's jj workspace `default`, which
    /// stands in for another machine's copy of that workspace, as
    /// `OtherMachine` in `cli/tests/test_daemon_vfs.rs` makes it.
    ///
    /// jj-daemon's fetch follows the working-copy commit of the backing
    /// workspace's own jj name, so a jj workspace with another name would
    /// have another `@`, and `jj workspace add` refuses a second `default`.
    /// So the directory is written by hand: `.jj/repo` names the backing
    /// repository, and `.jj/working_copy` is a copy of the first backing
    /// directory's (lock files excepted), which records the operation the
    /// first mount's working copy is at. No jj command runs, so the
    /// repository's operation log is untouched.
    fn add_second_backing(&self) -> PathBuf {
        let backing = self.backing.as_ref().expect("a local stack has a backing");
        let second = self.ctx.root.join("backing-b");
        let to = second.join(".jj/working_copy");
        std::fs::create_dir_all(&to).unwrap();
        std::fs::write(
            second.join(".jj/repo"),
            backing.join(".jj/repo").to_str().unwrap(),
        )
        .unwrap();
        for entry in std::fs::read_dir(backing.join(".jj/working_copy")).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name();
            // Lock files belong to the first jj-daemon.
            if entry.file_type().unwrap().is_file() && !name.to_string_lossy().ends_with(".lock") {
                std::fs::copy(entry.path(), to.join(&name)).unwrap();
            }
        }
        second
    }

    /// Makes `backing-b`, the second jj-daemon's backing on the server
    /// backend: a copy of the first backing workspace's `.jj` (lock files
    /// excepted), which stands in for another machine's copy of the
    /// workspace `default`. `jj server clone` refuses a workspace name that
    /// exists (jj-daemon's README, "A repository in jj-server"). The files
    /// on the first backing's disk are not copied: a VFS working copy does
    /// not use them.
    fn copy_server_backing(&self) -> PathBuf {
        let backing = self.backing.as_ref().expect("a server stack has a backing");
        let second = self.ctx.root.join("backing-b");
        copy_dir_without_locks(&backing.join(".jj"), &second.join(".jj"));
        second
    }

    /// The second mount (after [`Stack::start_second`]).
    pub fn second_mount(&self) -> &Path {
        &self.second.as_ref().expect("no second mount").mount
    }

    /// jjfsd's log. It has a line for every FUSE request jjfsd receives
    /// after [`Stack::start_logging_requests`].
    pub fn jjfsd_log(&self) -> &Path {
        self.jjfsd.as_ref().expect("jjfsd is not running").log()
    }

    /// The port jj-server listens on (server backend only).
    pub fn server_port(&self) -> u16 {
        self.server
            .as_ref()
            .expect("no jj-server in this stack")
            .port
    }

    /// The second jjfsd's log (after [`Stack::start_second`]), which has a
    /// line for every FUSE request it receives ([`launch::JJFSD_LOG_REQUESTS`]).
    pub fn second_jjfsd_log(&self) -> &Path {
        self.second
            .as_ref()
            .and_then(|second| second.jjfsd.as_ref())
            .expect("no second jjfsd")
            .log()
    }

    /// The second jj-daemon's backing workspace (after
    /// [`Stack::start_second`]), whose `.jj/working_copy` records what its
    /// mount serves.
    pub fn second_backing(&self) -> &Path {
        self.second
            .as_ref()
            .and_then(|second| second.backing.as_deref())
            .expect("no second backing")
    }

    /// The second mount's working-copy state, from one read of
    /// `.jj/working_copy/vfs_state.toml` in its backing, which jj-daemon
    /// replaces atomically (`daemon/src/vfs/working_copy.rs` at the pin).
    pub fn second_vfs_state(&self) -> VfsState {
        let path = self
            .second_backing()
            .join(".jj/working_copy/vfs_state.toml");
        let text = std::fs::read_to_string(&path)
            .unwrap_or_else(|err| panic!("{}: {err}", path.display()));
        let value = |key: &str| {
            text.lines().find_map(|line| {
                let (name, value) = line.split_once('=')?;
                (name.trim() == key).then(|| value.trim().trim_matches('"').to_owned())
            })
        };
        VfsState {
            operation_id: value("operation_id"),
            commit_id: value("commit_id"),
        }
    }

    /// jjfsd's state directory (`--state-dir`): its staging files, and the
    /// `lost-<unix seconds>/` directories a new jjfsd moves an earlier
    /// one's leftovers to.
    pub fn jjfsd_state(&self) -> &Path {
        &self.jjfsd_state
    }

    /// Runs `script` with bash in the mount, killed after `timeout`.
    pub fn sh(&self, script: &str, timeout: Duration) -> CmdOutput {
        launch::bash(&self.ctx, &self.mount, script, timeout)
    }

    /// Runs `script` in the mount; a failure is red, a timeout a failure.
    #[track_caller]
    pub fn sh_ok(&self, script: &str) -> String {
        let output = self.sh(script, Duration::from_secs(30)).no_timeout();
        if !output.success() {
            red(format!("in the mount: {}", output.describe()));
        }
        output.stdout_str()
    }

    /// Runs `script` in `mount`, one of the stack's mounts; a failure is
    /// red, a timeout a failure.
    #[track_caller]
    pub fn sh_in(&self, mount: &Path, script: &str) -> String {
        let output = launch::bash(&self.ctx, mount, script, Duration::from_secs(30)).no_timeout();
        if !output.success() {
            red(format!("in {}: {}", mount.display(), output.describe()));
        }
        output.stdout_str()
    }

    /// Runs the fork's `jj` in the mount.
    pub fn jj(&self, args: &[&str]) -> CmdOutput {
        launch::jj(&self.ctx, &self.mount, args, launch::COMMAND_TIMEOUT)
    }

    /// Directories that may hold fixture content on local disk: the
    /// mounts, jj-daemon's transaction ledgers ([`launch::ledger_dir`]) and
    /// content caches ([`launch::content_cache_dir`]), jjfsd's state, and
    /// the local backend's backing repository. On the server backend also
    /// jj-server's SQLite store, if it has one (it stands in for the remote
    /// server), and jj-server-daemon's disk cache under `XDG_CACHE_HOME`,
    /// which jj-daemon's jj-server client starts by default and which keeps
    /// the blobs it fetched.
    ///
    /// Not on the list: the observer, the server backend's backing
    /// workspace `server-ws`, and the second backing directory `backing-b`.
    /// They hold only `.jj`, with no store of their own: the observer is
    /// checked out at the root commit (on the local backend it shares the
    /// backing repository), `set_up_server` deletes everything but `.jj` in
    /// `server-ws`, and `backing-b` is a `.jj` that names the backing
    /// repository (local) or a copy of `server-ws`'s `.jj` (server).
    pub fn content_dirs(&self) -> Vec<PathBuf> {
        let mut dirs = vec![self.mount.clone(), self.jjfsd_state.clone()];
        dirs.push(launch::ledger_dir(&self.registry));
        dirs.push(launch::content_cache_dir(&self.registry));
        if self.backend == Backend::Local {
            dirs.extend(self.backing.clone());
        }
        dirs.extend(self.server_state.clone());
        if self.backend == Backend::Server {
            dirs.push(self.ctx.home.join("cache").join("jj-server"));
        }
        if let Some(second) = &self.second {
            dirs.extend([second.mount.clone(), second.jjfsd_state.clone()]);
            dirs.push(launch::ledger_dir(&second.registry));
            dirs.push(launch::content_cache_dir(&second.registry));
        }
        dirs
    }

    // --- the observer ----------------------------------------------------------

    fn observe(&self, args: &[&str]) -> Vec<u8> {
        self.try_observe(args, launch::COMMAND_TIMEOUT)
            .unwrap_or_else(|err| panic!("{err}"))
    }

    /// The observer's command with `args`, killed after `timeout`; `Err`
    /// says how it failed. Read-only: at `--at-op @` unless `args` name an
    /// operation. Panics, as a harness error, if the repository has
    /// several operation heads.
    fn try_observe(&self, args: &[&str], timeout: Duration) -> Result<Vec<u8>, String> {
        let mut all = vec!["--ignore-working-copy"];
        if !args.contains(&"--at-op") {
            all.extend(["--at-op", "@"]);
        }
        all.extend_from_slice(args);
        let output = match self.observer.as_ref().expect("the stack has no observer") {
            Observer::Local { dir } => launch::jj(&self.ctx, dir, &all, timeout),
            Observer::Server { dir, .. } => launch::server_cli(&self.ctx, dir, &all, timeout),
        };
        if output.success() {
            return Ok(output.stdout);
        }
        // jj's error for `--at-op @` on several operation heads.
        assert!(
            !output
                .stderr_str()
                .contains("resolved to more than one operation"),
            "the repository has several operation heads; the observer reads at one operation and \
             would otherwise write their merge: {}",
            output.describe()
        );
        Err(format!("observer: {}", output.describe()))
    }

    fn try_observe_str(&self, args: &[&str], timeout: Duration) -> Result<String, String> {
        self.try_observe(args, timeout)
            .map(|bytes| String::from_utf8(bytes).unwrap())
    }

    fn observe_str(&self, args: &[&str]) -> String {
        String::from_utf8(self.observe(args)).unwrap()
    }

    fn workspace_revset(&self) -> String {
        match self.observer {
            Some(Observer::Server { .. }) => format!("{WORKSPACE_NAME}@"),
            _ => format!("{BACKING_WORKSPACE}@"),
        }
    }

    /// The backend's head operation.
    pub fn head_operation(&self) -> String {
        self.try_head_operation(launch::COMMAND_TIMEOUT)
            .unwrap_or_else(|err| panic!("{err}"))
    }

    /// [`Stack::head_operation`], or how it failed, within `timeout`: the
    /// operation head the observer's `jj op log` reads, on both backends.
    /// On the server backend not the workspace record of `default`, which
    /// moves only with an operation that moves `@`
    /// ([`Stack::workspace_record_operation`]).
    pub fn try_head_operation(&self, timeout: Duration) -> Result<String, String> {
        self.try_observe_str(&["op", "log", "--no-graph", "-n", "1", "-T", "id"], timeout)
            .map(|text| text.trim().to_owned())
    }

    /// The operation jj-server's workspace record of `default` names
    /// (`GetWorkspace`; server backend only).
    pub fn workspace_record_operation(&self) -> String {
        let Some(Observer::Server { url, .. }) = &self.observer else {
            panic!("only the server backend has workspace records");
        };
        match crate::grpc::get_workspace_within(
            url,
            REPOSITORY_ID,
            WORKSPACE_NAME,
            Duration::from_secs(10),
        ) {
            Ok(Some(workspace)) => crate::grpc::hex(&workspace.operation_id),
            Ok(None) => panic!("jj-server has no workspace {WORKSPACE_NAME}"),
            Err(err) => panic!("{err}"),
        }
    }

    /// The parents of operation `op`.
    pub fn operation_parents(&self, op: &str) -> Vec<String> {
        self.observe_str(&[
            "op",
            "log",
            "--no-graph",
            "-n",
            "1",
            "--at-op",
            op,
            "-T",
            r#"parents.map(|p| p.id()).join(" ")"#,
        ])
        .split_whitespace()
        .map(str::to_owned)
        .collect()
    }

    /// The operations from `head` back to `start`, newest first, `start`
    /// excluded. Each must have exactly one parent (red otherwise), and
    /// `start` must be among the 50 newest ancestors of `head`.
    pub fn operations_since(&self, start: &str, head: &str) -> Vec<String> {
        const LIMIT: usize = 50;
        let mut operations = Vec::new();
        let mut op = head.to_owned();
        while op != start {
            if operations.len() >= LIMIT {
                red(format!(
                    "operation {start} is not among the {LIMIT} newest ancestors of {head}"
                ));
            }
            let parents = self.operation_parents(&op);
            if parents.len() != 1 {
                red(format!(
                    "operation {op} has parents {parents:?}; the history since {start} must be \
                     one line"
                ));
            }
            operations.push(op);
            op = parents.into_iter().next().unwrap();
        }
        operations
    }

    /// When operation `op` started, in seconds since the Unix epoch, to the
    /// millisecond.
    pub fn operation_start_time(&self, op: &str) -> f64 {
        let text = self.observe_str(&[
            "op",
            "log",
            "--no-graph",
            "-n",
            "1",
            "--at-op",
            op,
            "-T",
            r#"time.start().format("%s%.3f")"#,
        ]);
        text.trim()
            .parse()
            .unwrap_or_else(|err| panic!("operation {op}'s start time {text:?}: {err}"))
    }

    /// The mounted workspace's working-copy commit at operation `op`.
    pub fn working_copy_commit(&self, op: &str) -> String {
        self.try_working_copy_commit(op, launch::COMMAND_TIMEOUT)
            .unwrap_or_else(|err| panic!("{err}"))
    }

    /// [`Stack::working_copy_commit`], killed after `timeout`, or how it
    /// failed.
    pub fn try_working_copy_commit(&self, op: &str, timeout: Duration) -> Result<String, String> {
        self.try_observe_str(
            &[
                "log",
                "--at-op",
                op,
                "--no-graph",
                "-r",
                &self.workspace_revset(),
                "-T",
                "commit_id",
            ],
            timeout,
        )
        .map(|text| text.trim().to_owned())
    }

    /// `jj diff --summary --from from --to to`.
    pub fn diff_summary(&self, from: &str, to: &str) -> String {
        self.observe_str(&["diff", "--summary", "--from", from, "--to", to])
    }

    /// The paths `jj resolve --list -r commit` lists as conflicted, in its
    /// order; none if it finds no conflict (it then fails).
    pub fn conflicted_paths(&self, commit: &str) -> Vec<String> {
        match self.try_observe_str(
            &["resolve", "--list", "-r", commit],
            launch::COMMAND_TIMEOUT,
        ) {
            Ok(text) => text
                .lines()
                .filter_map(|line| line.split_whitespace().next())
                .map(str::to_owned)
                .collect(),
            Err(err) if err.contains("No conflicts found") => Vec::new(),
            Err(err) => panic!("{err}"),
        }
    }

    /// `jj diff --summary -r commit`: the commit's changes from its parent.
    pub fn changes_in(&self, commit: &str) -> String {
        self.observe_str(&["diff", "--summary", "-r", commit])
    }

    /// The description of operation `op`.
    pub fn operation_description(&self, op: &str) -> String {
        self.observe_str(&[
            "op",
            "log",
            "--no-graph",
            "-n",
            "1",
            "--at-op",
            op,
            "-T",
            "description",
        ])
    }

    /// `template` rendered for each commit of `revset` at the head, one
    /// line each.
    pub fn log_template(&self, revset: &str, template: &str) -> Vec<String> {
        let template = format!("{template} ++ \"\\n\"");
        self.observe_str(&["log", "--no-graph", "-r", revset, "-T", &template])
            .lines()
            .map(str::to_owned)
            .collect()
    }

    /// The content of `path` at `commit`.
    pub fn file_at(&self, commit: &str, path: &str) -> Vec<u8> {
        self.try_file_at(commit, path, launch::COMMAND_TIMEOUT)
            .unwrap_or_else(|err| panic!("{err}"))
    }

    /// [`Stack::file_at`], killed after `timeout`, or how it failed.
    pub fn try_file_at(
        &self,
        commit: &str,
        path: &str,
        timeout: Duration,
    ) -> Result<Vec<u8>, String> {
        let fileset = format!("root-file:{path:?}");
        self.try_observe(&["file", "show", "-r", commit, &fileset], timeout)
    }

    /// Every path in `commit`'s tree with its type and executable bit:
    /// `path`, `file_type` (`file`, `symlink`, ...) and `executable` (`true`
    /// or `false`), separated by `|`, one line each, in path order.
    pub fn tree_entries(&self, commit: &str) -> Vec<String> {
        let template = r#"path ++ "|" ++ file_type ++ "|" ++ executable ++ "\n""#;
        self.observe_str(&["file", "list", "-r", commit, "-T", template])
            .lines()
            .map(str::to_owned)
            .collect()
    }

    /// `jj diff --git --from from --to to` for `path` only. It shows modes
    /// and a symlink's target, which `jj file show` does not print.
    pub fn diff_git(&self, from: &str, to: &str, path: &str) -> String {
        let fileset = format!("root-file:{path:?}");
        self.observe_str(&["diff", "--git", "--from", from, "--to", to, &fileset])
    }

    // --- processes --------------------------------------------------------------

    /// Kills `process` with SIGKILL, as a crash would.
    pub fn kill(&mut self, process: Process) {
        let child = match process {
            Process::JjServer => self.server.as_mut().map(|server| &mut server.child),
            Process::JjDaemon => self.daemon.as_mut(),
            Process::Jjfsd => self.jjfsd.as_mut(),
        };
        child.expect("the process is not running").kill();
    }

    /// Stops `process` with SIGTERM, as a clean shutdown does, and gives it
    /// `grace` to exit before SIGKILL. Returns how it ended.
    pub fn stop(&mut self, process: Process, grace: Duration) -> ExitStatus {
        let child = match process {
            Process::JjServer => self.server.as_mut().map(|server| &mut server.child),
            Process::JjDaemon => self.daemon.as_mut(),
            Process::Jjfsd => self.jjfsd.as_mut(),
        };
        child.expect("the process is not running").stop(grace)
    }

    /// Starts `process` again after [`Stack::kill`]. jj-server starts again
    /// on the same port, so its URL stays the same, and only with the SQLite
    /// store of [`Stack::start_restartable`]: a memory store is gone with
    /// the process.
    pub fn restart(&mut self, process: Process) {
        match process {
            Process::JjServer => {
                let state = self.server_state.clone().expect(
                    "jj-server cannot restart with its memory store; use \
                     Stack::start_restartable, or pause it instead",
                );
                let mut old = self.server.take().expect("no jj-server in this stack");
                old.child.kill();
                // The port was just freed; another process may take it
                // meanwhile, or the bind may race the kernel's cleanup.
                // A few tries, then a harness error.
                const TRIES: u32 = 5;
                let mut failures = Vec::new();
                for _ in 0..TRIES {
                    match launch::start_jj_server_with(&self.ctx, Some(&state), old.port) {
                        Ok(server) => {
                            self.server = Some(server);
                            return;
                        }
                        Err(err) => failures.push(format!("{err:?}")),
                    }
                    std::thread::sleep(Duration::from_millis(200));
                }
                panic!(
                    "jj-server did not start again on port {} in {TRIES} tries:\n{}",
                    old.port,
                    failures.join("\n")
                );
            }
            Process::JjDaemon => {
                if let Some(mut old) = self.daemon.take() {
                    old.kill();
                }
                self.daemon =
                    Some(launch::daemon_serve(&self.ctx, &self.socket, &self.registry).or_red());
            }
            Process::Jjfsd => {
                if let Some(mut old) = self.jjfsd.take() {
                    old.kill();
                }
                mount::unmount(&self.mount);
                self.start_jjfsd();
            }
        }
    }

    /// Starts jjfsd again after [`Stack::kill`], as [`Stack::restart`]
    /// does, but returns as soon as the `.jj` marker is in the mount: it
    /// runs no `jj status`, whose snapshot would settle what the new jjfsd
    /// recovered.
    pub fn restart_jjfsd_unsettled(&mut self) {
        if let Some(mut old) = self.jjfsd.take() {
            old.kill();
        }
        mount::unmount(&self.mount);
        self.start_jjfsd_until(Settle::Marker);
    }

    /// Stops (SIGSTOP) or resumes (SIGCONT) jj-server: "unavailable" for a
    /// server whose memory store must survive.
    pub fn pause_server(&self, paused: bool) {
        let server = self.server.as_ref().expect("no jj-server in this stack");
        server
            .child
            .signal(if paused { libc::SIGSTOP } else { libc::SIGCONT });
    }

    /// Stops jjfsd, unmounts, stops jj-daemon and jj-server, and kills
    /// anything of the test left (`process::kill_root_processes`). Returns
    /// as problems the processes still alive after SIGKILL, the mounts still
    /// under the temporary root, and a mount table that cannot be read.
    pub fn teardown(&mut self) -> Vec<String> {
        if self.torn_down {
            return vec![];
        }
        self.torn_down = true;
        let root = self.ctx.root.clone();
        let mut problems = Vec::new();
        // First whatever the test started besides the stack, so that nothing
        // keeps the mount busy and the stack stops normally. (A process in
        // the mount loses its path there once the mount is detached.)
        let second = self.second.as_mut();
        let (second_jjfsd, second_daemon) = match second {
            Some(second) => (second.jjfsd.take(), second.daemon.take()),
            None => (None, None),
        };
        let workspace_jjfsds = std::mem::take(&mut self.workspace_jjfsds);
        let managed: Vec<u32> = [&self.jjfsd, &self.daemon, &second_jjfsd, &second_daemon]
            .into_iter()
            .flatten()
            .chain(workspace_jjfsds.iter().map(|(_, jjfsd)| jjfsd))
            .chain(self.server.as_ref().map(|server| &server.child))
            .map(ManagedChild::pid)
            .collect();
        let survivors = crate::process::kill_root_processes_except(&root, &managed).survivors;
        if !survivors.is_empty() {
            // One blocked on the mount may go once jjfsd stops; the last
            // pass below decides.
            eprintln!("teardown: alive after SIGKILL, before the stack stops: {survivors:?}");
        }
        for mut jjfsd in self
            .jjfsd
            .take()
            .into_iter()
            .chain(second_jjfsd)
            .chain(workspace_jjfsds.into_iter().map(|(_, jjfsd)| jjfsd))
        {
            jjfsd.stop(Duration::from_secs(10));
        }
        match mount::mounts_under(&root) {
            Ok(mounts) => {
                for mount_point in mounts.iter().rev() {
                    let what = mount::unmount(mount_point);
                    eprintln!("teardown: unmounted {}: {what}", mount_point.display());
                }
            }
            Err(err) => problems.push(err),
        }
        for mut daemon in self.daemon.take().into_iter().chain(second_daemon) {
            daemon.stop(Duration::from_secs(5));
        }
        if let Some(mut server) = self.server.take() {
            // A stopped process does not act on SIGTERM until it continues.
            server.child.signal(libc::SIGCONT);
            server.child.stop(Duration::from_secs(5));
        }
        let survivors = crate::process::kill_root_processes(&root).survivors;
        if !survivors.is_empty() {
            problems.push(format!("processes alive after SIGKILL: {survivors:?}"));
        }
        match mount::mounts_under(&root) {
            Ok(left) => problems.extend(
                left.into_iter()
                    .map(|left| format!("mount left behind: {}", left.display())),
            ),
            Err(err) => problems.push(err),
        }
        problems
    }

    fn print_logs(&self) {
        let workspaces = self
            .workspace_jjfsds
            .iter()
            .map(|(name, _)| format!("jjfsd-ws-{name}.log"));
        for name in [
            "jj-server.log",
            "jj-daemon.log",
            "jjfsd.log",
            "jj-daemon-b.log",
            "jjfsd-b.log",
        ]
        .map(str::to_owned)
        .into_iter()
        .chain(workspaces)
        {
            if self.ctx.logs.join(&name).exists() {
                eprintln!(
                    "--- {name}, last lines ---\n{}",
                    launch::log_tail(&self.ctx, &name, 40)
                );
            }
        }
    }
}

/// Deletes everything in the local workspace `dir` but `.jj`: a VFS working
/// copy does not use the checked-out files, and nothing may serve them.
fn delete_checkout(dir: &Path) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        if entry.file_name() != ".jj" {
            if entry.file_type().unwrap().is_dir() {
                std::fs::remove_dir_all(entry.path()).unwrap();
            } else {
                std::fs::remove_file(entry.path()).unwrap();
            }
        }
    }
}

/// How far a start of jjfsd waits.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Settle {
    /// For the `.jj` marker in the mount.
    Marker,
    /// Then for `jj status` to work there.
    JjStatus,
}

/// Waits for the `.jj` marker in `mount`, then, with [`Settle::JjStatus`],
/// for `jj status` to work there (jjfsd attaches its control stream after
/// mounting). `mount` is a direct child of the temporary root.
fn wait_for_mount(ctx: &Ctx, jjfsd: &mut ManagedChild, mount: &Path, settle: Settle) {
    let marker = format!(
        "cat {}/.jj/working_copy/type",
        mount.file_name().unwrap().to_str().unwrap()
    );
    let mut last = String::new();
    let mounted = poll_until(MOUNT_TIMEOUT, || {
        if jjfsd.exited().is_some() {
            return true;
        }
        let output = launch::bash(ctx, &ctx.root, &marker, Duration::from_secs(5));
        last = output.describe();
        output.success() && output.stdout == b"jj_daemon"
    });
    if let Some(status) = jjfsd.exited() {
        red(format!(
            "mount not available: {} exited ({status}):\n{}",
            jjfsd.name(),
            jjfsd.tail(30)
        ));
    }
    if !mounted {
        red(format!(
            "mount not available: .jj/working_copy/type not readable in {} within \
             {MOUNT_TIMEOUT:?}; last attempt: {last}",
            mount.display()
        ));
    }
    if settle == Settle::Marker {
        return;
    }
    let ready = poll_until(MOUNT_TIMEOUT, || {
        let output = launch::jj(ctx, mount, ["status"], Duration::from_secs(10));
        last = output.describe();
        output.success()
    });
    if !ready {
        red(format!(
            "jj status does not work in {} within {MOUNT_TIMEOUT:?}; last attempt: {last}",
            mount.display()
        ));
    }
}

impl Drop for Stack {
    fn drop(&mut self) {
        let panicking = std::thread::panicking();
        if panicking {
            self.print_logs();
        }
        let problems = self.teardown();
        for problem in &problems {
            crate::red::record_teardown_problem(problem.clone());
            eprintln!("TEARDOWN FAILED: {problem}");
        }
        if !problems.is_empty() && !panicking {
            panic!("teardown: {}", problems.join("; "));
        }
    }
}

/// Copies the directory `from` to `to`, recursively, without lock files
/// (`*.lock`), which belong to the process that holds them.
fn copy_dir_without_locks(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name();
        let kind = entry.file_type().unwrap();
        if kind.is_dir() {
            copy_dir_without_locks(&entry.path(), &to.join(&name));
        } else if kind.is_symlink() {
            std::os::unix::fs::symlink(std::fs::read_link(entry.path()).unwrap(), to.join(&name))
                .unwrap();
        } else if !name.to_string_lossy().ends_with(".lock") {
            std::fs::copy(entry.path(), to.join(&name)).unwrap();
        }
    }
}
