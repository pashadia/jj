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

//! Test harness for the VFS protocol: a jj-daemon with one VFS workspace,
//! `repo-1/default`, backed by a new local repository, serving the protocol
//! on a Unix socket, and gRPC clients for it.

use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use jj_lib::backend::TreeValue;
use jj_lib::commit::Commit;
use jj_lib::config::ConfigLayer;
use jj_lib::config::ConfigSource;
use jj_lib::config::StackedConfig;
use jj_lib::merged_tree::MergedTree;
use jj_lib::merged_tree_builder::MergedTreeBuilder;
use jj_lib::ref_name::WorkspaceName;
use jj_lib::repo::ReadonlyRepo;
use jj_lib::repo::Repo as _;
use jj_lib::repo::RepoLoader;
use jj_lib::repo_path::RepoPathBuf;
use jj_lib::settings::UserSettings;
use jj_lib::store::Store;
use jj_lib::workspace::Workspace;
use jjfsd_proto::v1alpha;
use jjfsd_proto::v1alpha::vfs_objects_client::VfsObjectsClient;
use pollster::FutureExt as _;
use tokio::net::UnixListener;
use tokio::sync::Notify;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::transport::Channel;
use tonic::transport::Endpoint;

use crate::service::Daemon;
use crate::service::Services;

/// The test user's configuration.
pub(crate) const USER_CONFIG: &str = r#"
user.name = "Test User"
user.email = "test.user@example.com"
operation.username = "test-username"
operation.hostname = "host.example.com"
debug.randomness-seed = 42
debug.commit-timestamp = "2001-02-03T04:05:06+07:00"
debug.operation-timestamp = "2001-02-03T04:05:06+07:00"
"#;

/// One entry of a test tree.
#[derive(Clone, Copy)]
pub(crate) enum Content<'a> {
    /// A regular file.
    File(&'a [u8]),
    /// An executable file.
    Executable(&'a [u8]),
    /// A symlink with this target.
    Symlink(&'a str),
}

/// A jj-daemon serving the VFS protocol for workspace `repo-1/default`.
pub(crate) struct Harness {
    /// `None` only while `restart_daemon` replaces it.
    services: Option<Services>,
    pub socket: PathBuf,
    /// The backing workspace, canonical.
    pub backing: PathBuf,
    temp_dir: tempfile::TempDir,
    /// The jj-server the backing repository is in, if any.
    _server: Option<TestServer>,
    pub workspace: v1alpha::WorkspaceRef,
    /// One loader, so that every tree the test writes is in the same `Store`.
    repo_loader: RepoLoader,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
}

impl Harness {
    /// Starts a jj-daemon with an empty backing repository, on jj's simple
    /// backend.
    pub async fn new() -> Self {
        Self::with_backend(Backend::Simple).await
    }

    /// Starts a jj-daemon with an empty backing repository, on the Git
    /// backend, as `jj git init` makes it.
    pub async fn new_git() -> Self {
        Self::with_backend(Backend::Git).await
    }

    /// Starts a jj-daemon with a backing workspace made by `jj server init`
    /// in a memory jj-server, as the workspace `default`. Needs
    /// `JJ_SERVER_BIN` and `JJ_SERVER_CLI_BIN`, as `test_daemon_server` does.
    pub async fn new_server() -> Self {
        Self::with_backend(Backend::Server).await
    }

    async fn with_backend(backend: Backend) -> Self {
        let temp_dir = tempfile::Builder::new()
            .prefix("jjd-vfs-")
            .tempdir_in("/tmp")
            .unwrap();
        let backing = temp_dir.path().join("backing");
        let mount = temp_dir.path().join("mount");
        std::fs::create_dir(&mount).unwrap();
        std::fs::write(temp_dir.path().join("config.toml"), USER_CONFIG).unwrap();
        let mut server = None;
        let workspace = if backend == Backend::Server {
            let started = TestServer::start();
            started.init(temp_dir.path(), "backing", "default");
            server = Some(started);
            jj_lib::default_backend_factories::default_workspace_loader_factory()
                .create(&backing)
                .unwrap()
                .load(
                    &settings(),
                    &crate::server::store_factories(),
                    &crate::server::working_copy_factories(),
                )
                .unwrap()
        } else if backend == Backend::Git {
            std::fs::create_dir(&backing).unwrap();
            Workspace::init_internal_git(
                &settings(),
                &backing,
                WorkspaceName::DEFAULT,
                gix::hash::Kind::Sha1,
            )
            .block_on()
            .unwrap()
            .0
        } else {
            std::fs::create_dir(&backing).unwrap();
            Workspace::init_simple(&settings(), &backing, WorkspaceName::DEFAULT)
                .block_on()
                .unwrap()
                .0
        };
        let repo_loader = workspace.repo_loader().clone();
        let registry_path = temp_dir.path().join("workspaces.toml");
        crate::workspace_add::run_vfs(
            &crate::workspace_add::WorkspaceAddVfsArgs {
                repository_id: "repo-1".to_owned(),
                workspace_name: "default".to_owned(),
                mount: mount.clone(),
                backing: Some(backing.clone()),
                server: None,
            },
            &registry_path,
        )
        .unwrap();
        let socket = temp_dir.path().join("daemon.sock");
        let (services, stop) = start_daemon(temp_dir.path(), &socket);
        Self {
            backing: dunce::canonicalize(&backing).unwrap(),
            temp_dir,
            _server: server,
            services: Some(services),
            socket,
            workspace: v1alpha::WorkspaceRef {
                repository_id: "repo-1".to_owned(),
                workspace_name: "default".to_owned(),
            },
            repo_loader,
            stop: Some(stop),
        }
    }

    /// Makes jj-daemon's own work in the workspace run as the user with
    /// `email`, as after a command from another environment.
    pub fn set_user_email(&self, email: &str) {
        let config = self.temp_dir.path().join("config-other.toml");
        std::fs::write(&config, USER_CONFIG.replace("test.user@example.com", email)).unwrap();
        self.daemon().vfs.set_environment(HashMap::from([
            (
                "HOME".to_owned(),
                self.temp_dir
                    .path()
                    .join("home")
                    .to_str()
                    .unwrap()
                    .to_owned(),
            ),
            ("JJ_CONFIG".to_owned(), config.to_str().unwrap().to_owned()),
        ]));
    }

    /// Makes jj-daemon's own work in the workspace sign the commits it
    /// writes with a fake gpg, as after a command from a client whose
    /// environment has `GNUPGHOME`. The fake gpg fails unless it gets that
    /// `GNUPGHOME`, and writes down its environment in `$GNUPGHOME/env`.
    /// Returns that `GNUPGHOME`.
    pub fn sign_with_client_gnupghome(&self) -> PathBuf {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = self.temp_dir.path();
        let gnupghome = dir.join("client-gnupg");
        std::fs::create_dir(&gnupghome).unwrap();
        let program = dir.join("fake-gpg");
        std::fs::write(
            &program,
            format!(
                "#!/bin/sh\n[ \"$GNUPGHOME\" = '{}' ] || exit 2\nenv > \"$GNUPGHOME/env\"\ncat > \
                 /dev/null\nprintf -- '-----BEGIN PGP SIGNATURE-----\\nfake\\n-----END PGP \
                 SIGNATURE-----\\n'\n",
                gnupghome.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
        let config = dir.join("config-signing.toml");
        std::fs::write(
            &config,
            format!(
                "{USER_CONFIG}\nsigning.behavior = 'own'\nsigning.backend = \
                 'gpg'\nsigning.backends.gpg.program = {}\n",
                toml_edit::Value::from(program.to_str().unwrap())
            ),
        )
        .unwrap();
        self.daemon().vfs.set_environment(HashMap::from([
            (
                "HOME".to_owned(),
                dir.join("home").to_str().unwrap().to_owned(),
            ),
            ("JJ_CONFIG".to_owned(), config.to_str().unwrap().to_owned()),
            (
                "GNUPGHOME".to_owned(),
                gnupghome.to_str().unwrap().to_owned(),
            ),
            // For the fake gpg's `cat`.
            ("PATH".to_owned(), std::env::var("PATH").unwrap()),
        ]));
        gnupghome
    }

    /// Stops jj-daemon and starts a new one on the same registry, backing
    /// workspace and socket, as after jj-daemon died and was started again:
    /// the new one has none of the old one's memory. (The jj-server client
    /// library's process-wide state stays: a test that needs it gone checks
    /// jj-server itself.) Clients must connect again.
    pub async fn restart_daemon(&mut self) {
        if let Some(stop) = self.stop.take() {
            stop.send(()).ok();
        }
        // The old one holds its transaction records until its last user is
        // gone.
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        let old = self.services.take().unwrap();
        while Arc::strong_count(&old.0) > 1 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the old jj-daemon is still in use"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        drop(old);
        std::fs::remove_file(&self.socket).unwrap();
        let (services, stop) = start_daemon(self.temp_dir.path(), &self.socket);
        self.services = Some(services);
        self.stop = Some(stop);
    }

    /// Stops the jj-server the backing repository is in: every later call
    /// to it fails, as while the server is unreachable.
    pub fn kill_server(&mut self) {
        if let Some(server) = &mut self._server {
            server.child.kill().ok();
            server.child.wait().ok();
        }
    }

    /// The daemon state.
    pub fn daemon(&self) -> &Arc<Daemon> {
        &self.services().0
    }

    /// The daemon's gRPC services.
    pub fn services(&self) -> &Services {
        self.services.as_ref().expect("a running jj-daemon")
    }

    /// Bytes the harness's jj-server has sent so far ([`Self::new_server`]).
    pub fn server_bytes_sent(&self) -> u64 {
        self._server
            .as_ref()
            .expect("a harness with a jj-server")
            .sent
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// A connection to the socket.
    pub async fn channel(&self) -> Channel {
        connect(&self.socket).await
    }

    /// A `VfsObjects` client.
    pub async fn objects(&self) -> VfsObjectsClient<Channel> {
        VfsObjectsClient::new(self.channel().await)
            .max_decoding_message_size(jjfsd_proto::MAX_MESSAGE_BYTES)
    }

    /// jj-daemon's cached entry of the workspace, as a command would get it.
    pub fn cache_entry(&self) -> Arc<crate::engine::WorkspaceEntry> {
        let entry = super::registry_entry(self.daemon(), &self.workspace).unwrap();
        let invocation = super::background_invocation(self.daemon(), &entry).unwrap();
        self.daemon().workspaces.get(&invocation).unwrap()
    }

    /// The backing repository at head, loaded independently of jj-daemon.
    pub fn repo(&self) -> Arc<ReadonlyRepo> {
        self.repo_loader
            .load_at_head(Some(WorkspaceName::DEFAULT))
            .block_on()
            .unwrap()
    }

    /// The working-copy commit of `default` at head.
    pub fn wc_commit(&self) -> Commit {
        let repo = self.repo();
        let id = repo
            .view()
            .get_wc_commit_id(WorkspaceName::DEFAULT)
            .unwrap()
            .clone();
        repo.store().get_commit(&id).unwrap()
    }

    /// Writes `tree` as the tree of `default`'s working-copy commit, as a
    /// published operation of its own.
    pub fn set_wc_tree(&self, tree: MergedTree) -> Commit {
        let commit = self.set_wc_tree_behind_jjfsd(tree);
        // As if jjfsd had checked the new tree out.
        super::working_copy::VfsWorkingCopy::init(
            self.repo().store().clone(),
            self.backing.join(".jj").join("working_copy"),
            WorkspaceName::DEFAULT.to_owned(),
            self.repo().op_id().clone(),
            commit.tree(),
        )
        .unwrap();
        commit
    }

    /// Writes `tree` as the tree of `default`'s working-copy commit, without
    /// telling jj-daemon's working copy: it becomes stale.
    pub fn set_wc_tree_behind_jjfsd(&self, tree: MergedTree) -> Commit {
        let repo = self.repo();
        let wc = self.wc_commit();
        let mut tx = repo.start_transaction();
        let commit = async {
            tx.repo_mut()
                .rewrite_commit(&wc)
                .await
                .set_tree(tree)
                .write()
                .await
        }
        .block_on()
        .unwrap();
        tx.repo_mut().rebase_descendants().block_on().unwrap();
        tx.commit("test: set the working-copy tree")
            .block_on()
            .unwrap();
        commit
    }

    /// Makes `default`'s working-copy commit conflicted: `conflicted` has
    /// conflicting changes, `same` doesn't.
    pub fn set_conflicted_wc(&self) -> Commit {
        let store = self.repo().store().clone();
        let tree = |content: &[u8]| {
            write_tree(
                &store,
                &[
                    ("conflicted", Content::File(content)),
                    ("same", Content::File(b"same\n")),
                ],
            )
            .tree_ids()
            .as_resolved()
            .unwrap()
            .clone()
        };
        let conflicted = MergedTree::new(
            store.clone(),
            jj_lib::merge::Merge::from_vec(vec![
                tree(b"left\n"),
                tree(b"base\n"),
                tree(b"right\n"),
            ]),
            jj_lib::conflict_labels::ConflictLabels::unlabeled(),
        );
        self.set_wc_tree(conflicted)
    }

    /// The paths of the files in `default`'s working-copy commit.
    pub fn wc_files(&self) -> Vec<String> {
        use futures::StreamExt as _;
        let tree = self.wc_commit().tree();
        tree.entries()
            .map(|(path, _)| path.as_internal_file_string().to_owned())
            .collect::<Vec<_>>()
            .block_on()
    }

    /// The backing workspace, loaded independently of jj-daemon.
    pub fn load_backing_workspace(&self) -> Workspace {
        jj_lib::default_backend_factories::default_workspace_loader_factory()
            .create(&self.backing)
            .unwrap()
            .load(
                &settings(),
                &crate::server::store_factories(),
                &super::working_copy_factories(),
            )
            .unwrap()
    }

    /// Snapshots the workspace as a command would, on a blocking thread.
    pub fn snapshot(
        &self,
    ) -> impl Future<Output = Result<Arc<ReadonlyRepo>, crate::error::DaemonError>> + use<> {
        self.snapshot_with(false)
    }

    /// [`Self::snapshot`], under the workspace's command lock, as a command
    /// takes it: a background snapshot (say, the one an attach asks for
    /// when jjfsd's view lags `@`) runs before or after it, not during it.
    pub fn locked_snapshot(
        &self,
    ) -> impl Future<Output = Result<Arc<ReadonlyRepo>, crate::error::DaemonError>> + use<> {
        self.snapshot_with(true)
    }

    fn snapshot_with(
        &self,
        command_lock: bool,
    ) -> impl Future<Output = Result<Arc<ReadonlyRepo>, crate::error::DaemonError>> + use<> {
        let daemon = self.daemon().clone();
        let workspace = self.workspace.clone();
        let handle = tokio::task::spawn_blocking(move || {
            let lock = command_lock.then(|| daemon.vfs.command_lock_of(&super::key_of(&workspace)));
            let _command = lock.as_deref().map(super::lock_command);
            let entry = super::registry_entry(&daemon, &workspace).unwrap();
            let invocation = super::background_invocation(&daemon, &entry)?;
            // As the service runs a command: the programs it starts get the
            // client's environment.
            invocation.with_environment(|| {
                let cached = daemon.workspaces.get(&invocation)?;
                let mut locked = daemon.workspaces.lock(&cached)?;
                let revsets = crate::engine::Revsets::new(&locked, &invocation)?;
                let mut held = super::HeldNotices::default();
                let result =
                    crate::engine::snapshot(&daemon, &mut locked, &invocation, &revsets, &mut held)
                        .map(|(repo, _)| repo);
                // As the service does when a command ends.
                daemon.vfs.command_ended(held, result.is_ok());
                result
            })
        });
        async move { handle.await.unwrap() }
    }

    /// [`Self::snapshot`], also returning the notices for the command.
    pub fn snapshot_reporting(&self) -> impl Future<Output = SnapshotReport> + use<> {
        let daemon = self.daemon().clone();
        let workspace = self.workspace.clone();
        let handle = tokio::task::spawn_blocking(move || {
            let entry = super::registry_entry(&daemon, &workspace).unwrap();
            let invocation = super::background_invocation(&daemon, &entry)?;
            let cached = daemon.workspaces.get(&invocation)?;
            let mut locked = daemon.workspaces.lock(&cached)?;
            let revsets = crate::engine::Revsets::new(&locked, &invocation)?;
            let mut held = super::HeldNotices::default();
            let result =
                crate::engine::snapshot(&daemon, &mut locked, &invocation, &revsets, &mut held)
                    .map(|(repo, info)| (repo, info.notices));
            daemon.vfs.command_ended(held, result.is_ok());
            result
        });
        async move { handle.await.unwrap() }
    }

    /// [`Self::snapshot_reporting`], but the command stays running until
    /// the test ends it with [`Command::end`].
    pub fn command_snapshot(
        &self,
    ) -> impl Future<Output = Result<(Vec<String>, Command), crate::error::DaemonError>> + use<>
    {
        let daemon = self.daemon().clone();
        let workspace = self.workspace.clone();
        let handle = tokio::task::spawn_blocking(move || {
            let entry = super::registry_entry(&daemon, &workspace).unwrap();
            let invocation = super::background_invocation(&daemon, &entry)?;
            let cached = daemon.workspaces.get(&invocation)?;
            let mut locked = daemon.workspaces.lock(&cached)?;
            let revsets = crate::engine::Revsets::new(&locked, &invocation)?;
            let mut held = super::HeldNotices::default();
            let result =
                crate::engine::snapshot(&daemon, &mut locked, &invocation, &revsets, &mut held);
            let command = Command {
                daemon: daemon.clone(),
                held,
            };
            match result {
                Ok((_, info)) => Ok((info.notices, command)),
                Err(err) => {
                    command.end(false);
                    Err(err)
                }
            }
        });
        async move { handle.await.unwrap() }
    }

    /// A command in the workspace that fails before its snapshot (say, on
    /// a precondition), as the service ends it.
    pub fn command_failing_before_its_snapshot(&self) {
        Command {
            daemon: self.daemon().clone(),
            held: super::HeldNotices::default(),
        }
        .end(false);
    }

    /// A snapshot that jj-daemon makes on its own (on jjfsd's
    /// `WorkspaceDirty`), now, on a blocking thread.
    pub fn background_snapshot(
        &self,
    ) -> impl Future<Output = Result<(), crate::error::DaemonError>> + use<> {
        let daemon = self.daemon().clone();
        let key = super::key_of(&self.workspace);
        let handle = tokio::task::spawn_blocking(move || {
            super::flow::background_snapshot(&daemon, &key, super::flow::Cause::Dirty)
        });
        async move { handle.await.unwrap() }
    }

    /// Queues `notice` for the workspace's next command, as a background
    /// snapshot or a failed command does.
    pub fn queue_notice(&self, notice: &str) {
        self.daemon().vfs.queue_notices(
            &super::key_of(&self.workspace),
            vec![super::KeptNotice::plain(notice.to_owned())],
        );
    }

    /// The notices queued for the workspace's next command.
    pub fn queued_notices(&self) -> Vec<String> {
        let key = super::key_of(&self.workspace);
        let queued = self.daemon().vfs.take_notices(&key);
        let texts = queued.iter().map(|notice| notice.text.clone()).collect();
        self.daemon().vfs.queue_notices(&key, queued);
        texts
    }

    /// Publishes an operation that changes nothing, with a description no
    /// other test uses. Operation ids are otherwise the same in every test
    /// (timestamps are fixed), and `crate::publish::fail_head_updates`
    /// picks operations by their parent: call this before attaching jjfsd.
    pub fn unique_head(&self) {
        let repo = self.repo();
        let tx = repo.start_transaction();
        tx.commit(format!("test: unique head {}", self.backing.display()))
            .block_on()
            .unwrap();
    }

    /// Writes `files` as the tree of `default`'s working-copy commit.
    pub fn set_wc_files(&self, files: &[(&str, Content<'_>)]) -> Commit {
        let tree = write_tree(&self.repo().store().clone(), files);
        self.set_wc_tree(tree)
    }
}

/// Starts a jj-daemon on the registry and configuration in `dir`, serving
/// the VFS protocol on `socket`.
fn start_daemon(dir: &Path, socket: &Path) -> (Services, tokio::sync::oneshot::Sender<()>) {
    let daemon = Daemon::new(
        Arc::new(Notify::new()),
        dir.join("transactions"),
        dir.join("workspaces.toml"),
    )
    .unwrap();
    daemon.vfs.set_environment(HashMap::from([
        (
            "HOME".to_owned(),
            dir.join("home").to_str().unwrap().to_owned(),
        ),
        (
            "JJ_CONFIG".to_owned(),
            dir.join("config.toml").to_str().unwrap().to_owned(),
        ),
    ]));
    let registry = dir.join("workspaces.toml");
    let cache = super::content_cache::ContentCache::open(
        crate::ledger::content_cache_dir_for_registry(&registry),
        super::content_cache::ContentCacheOptions::default(),
    )
    .unwrap();
    daemon.vfs.set_content_cache(Ok(Arc::new(cache)));
    // No head watcher unless a test starts one: it would race with the
    // requests a test expects.
    daemon.vfs.heads.set(super::heads::HeadPoll::Off);
    // The excludes' git configuration must not depend on the developer's or
    // CI's `~/.gitconfig`, nor on the test process's environment.
    daemon
        .vfs
        .isolate_git_config
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let services = Services(Arc::new(daemon));
    let listener = UnixListener::bind(socket).unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let router = tonic::transport::Server::builder()
        .layer(crate::stats::InFlightLayer(services.0.clone()))
        .add_service(super::objects::server(services.clone()))
        .add_service(super::control::server(services.clone()))
        .add_service(crate::stats::server(services.clone()));
    tokio::spawn(
        router.serve_with_incoming_shutdown(UnixListenerStream::new(listener), async {
            stopped.await.ok();
        }),
    );
    (services, stop)
}

impl Drop for Harness {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            stop.send(()).ok();
        }
    }
}

/// The backing repository's backend.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Backend {
    Simple,
    Git,
    Server,
}

/// A jj-server with in-memory storage (`JJ_SERVER_BIN`), killed on drop.
/// Clients reach it through a proxy that counts the bytes it sends them.
pub(crate) struct TestServer {
    child: std::process::Child,
    pub url: String,
    /// Bytes jj-server has sent to its clients so far.
    pub sent: Arc<std::sync::atomic::AtomicU64>,
}

impl TestServer {
    pub fn start() -> Self {
        use std::io::BufRead as _;
        // This process loads jj-server workspaces with jj-server-lib: keep it
        // off jj-server-daemon, which would otherwise be the user's own one
        // (in their real state directory) or one that outlives the test.
        static DIRECT: std::sync::Once = std::sync::Once::new();
        DIRECT.call_once(|| {
            // SAFETY: set once, before this test starts jj-server or loads a
            // workspace; nothing in the test harness reads it concurrently.
            unsafe { std::env::set_var("JJ_SERVER_USE_DAEMON", "0") };
        });
        let binary = std::env::var_os("JJ_SERVER_BIN").expect("JJ_SERVER_BIN");
        let mut child = std::process::Command::new(binary)
            .args(["--store-type", "memory", "--port", "0"])
            .env("NO_COLOR", "1")
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let stdout = child.stdout.take().unwrap();
        let (sender, address) = std::sync::mpsc::channel();
        // Keeps reading, so that the server never blocks on a full pipe.
        std::thread::spawn(move || {
            let mut sender = Some(sender);
            for line in std::io::BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                if let Some((_, rest)) = line.split_once("listening on ")
                    && let Some(sender) = sender.take()
                {
                    let address = rest.split_whitespace().next().unwrap_or_default();
                    sender.send(address.to_owned()).ok();
                }
            }
        });
        let address = address
            .recv_timeout(std::time::Duration::from_secs(30))
            .expect("jj-server didn't print its address");
        let sent = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let proxy = counting_proxy(address, sent.clone());
        Self {
            child,
            url: format!("http://{proxy}"),
            sent,
        }
    }

    /// Makes `dir/name` a workspace `workspace_name` of a new repository,
    /// with jj-server's `jj` (`JJ_SERVER_CLI_BIN`), as the user in
    /// `dir/config.toml`.
    pub fn init(&self, dir: &Path, name: &str, workspace_name: &str) {
        let binary = std::env::var_os("JJ_SERVER_CLI_BIN").expect("JJ_SERVER_CLI_BIN is not set");
        let output = std::process::Command::new(binary)
            .args(["server", "init", "--server", &self.url, "--create"])
            .args(["--name", "test", "--workspace-name", workspace_name, name])
            .current_dir(dir)
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            // jj-server-daemon would outlive the test.
            .env("JJ_SERVER_USE_DAEMON", "0")
            .env("HOME", dir.join("home"))
            .env("JJ_CONFIG", dir.join("config.toml"))
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "jj server init failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.child.kill().ok();
        self.child.wait().ok();
    }
}

/// A jj-server address that accepts connections and never answers.
pub(crate) fn hung_server() -> std::net::SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        let mut held = vec![];
        for stream in listener.incoming() {
            held.push(stream);
        }
    });
    address
}

/// A jj-server address where nothing listens.
pub(crate) fn closed_port() -> std::net::SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap()
}

/// Runs `call` on a thread, and returns its result within 10 s.
pub(crate) fn within_10s<T: Send + 'static>(call: impl FnOnce() -> T + Send + 'static) -> T {
    let (sender, outcome) = std::sync::mpsc::channel();
    std::thread::spawn(move || sender.send(call()).ok());
    outcome
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("still waiting for jj-server")
}

/// The reason in the `ErrorInfo` of `status`.
pub(crate) fn reason_of(status: &tonic::Status) -> String {
    use jj_daemon_api::protos::google::rpc;
    use prost::Message as _;
    let details = rpc::Status::decode(status.details()).unwrap();
    let info = details
        .details
        .iter()
        .find(|any| any.type_url == "type.googleapis.com/google.rpc.ErrorInfo")
        .unwrap();
    rpc::ErrorInfo::decode(info.value.as_slice())
        .unwrap()
        .reason
}

/// Asserts that `err` is `SERVER_UNAVAILABLE`, with a hint.
pub(crate) fn assert_server_unavailable(err: &crate::error::DaemonError) {
    assert_eq!(err.code, tonic::Code::Unavailable, "{err:?}");
    assert_eq!(
        err.reason,
        jj_daemon_api::reason::SERVER_UNAVAILABLE,
        "{err:?}"
    );
    assert!(!err.hints.is_empty(), "{err:?}");
}

/// An operation-heads store that jj-server-backed loads take for
/// jj-server's (by its name), and that answers from `inner` after
/// `delay`, and publishes a new head after `publish_delay`, without holding
/// the caller's thread.
#[derive(Debug)]
pub(crate) struct SlowServerOpHeads {
    pub inner: Arc<dyn jj_lib::op_heads_store::OpHeadsStore>,
    pub delay: std::time::Duration,
    pub publish_delay: std::time::Duration,
}

/// An operation store, as a repository loader holds it.
type OpStoreRef = Arc<dyn jj_lib::op_store::OpStore>;

/// How [`ScriptedViews`] answers a read of a view.
#[derive(Clone, Copy, Debug)]
pub(crate) enum ViewAnswer {
    /// Never, as a jj-server that froze after it sent the operation
    /// heads and operations.
    Never,
    /// After a delay on jj-server's client runtime.
    After(std::time::Duration),
    /// At once with `Unavailable`, as a jj-server that restarts.
    Unavailable,
}

/// An operation store that answers reads of views as `answer` says, and
/// counts the reads in `reads`.
#[derive(Debug)]
pub(crate) struct ScriptedViews {
    pub(crate) inner: OpStoreRef,
    pub(crate) answer: ViewAnswer,
    pub(crate) reads: Arc<std::sync::atomic::AtomicUsize>,
}

#[async_trait::async_trait]
impl jj_lib::op_store::OpStore for ScriptedViews {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn root_operation_id(&self) -> &jj_lib::op_store::OperationId {
        self.inner.root_operation_id()
    }

    async fn read_view(
        &self,
        id: &jj_lib::op_store::ViewId,
    ) -> jj_lib::op_store::OpStoreResult<jj_lib::op_store::View> {
        self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        match self.answer {
            ViewAnswer::Never => std::future::pending().await,
            ViewAnswer::After(delay) => {
                sleep_on_tokio(delay).await;
                self.inner.read_view(id).await
            }
            ViewAnswer::Unavailable => Err(jj_lib::op_store::OpStoreError::Other(Box::new(
                tonic_jj_server::Status::unavailable("jj-server restarts"),
            ))),
        }
    }

    async fn write_view(
        &self,
        contents: &jj_lib::op_store::View,
    ) -> jj_lib::op_store::OpStoreResult<jj_lib::op_store::ViewId> {
        self.inner.write_view(contents).await
    }

    async fn read_operation(
        &self,
        id: &jj_lib::op_store::OperationId,
    ) -> jj_lib::op_store::OpStoreResult<jj_lib::op_store::Operation> {
        self.inner.read_operation(id).await
    }

    async fn write_operation(
        &self,
        contents: &jj_lib::op_store::Operation,
    ) -> jj_lib::op_store::OpStoreResult<jj_lib::op_store::OperationId> {
        self.inner.write_operation(contents).await
    }

    async fn resolve_operation_id_prefix(
        &self,
        prefix: &jj_lib::object_id::HexPrefix,
    ) -> jj_lib::op_store::OpStoreResult<
        jj_lib::object_id::PrefixResolution<jj_lib::op_store::OperationId>,
    > {
        self.inner.resolve_operation_id_prefix(prefix).await
    }

    async fn gc(
        &self,
        head_ids: &[jj_lib::op_store::OperationId],
        keep_newer: std::time::SystemTime,
    ) -> jj_lib::op_store::OpStoreResult<()> {
        self.inner.gc(head_ids, keep_newer).await
    }
}

/// Views that jj-server sends as `answer` says, counting the reads in
/// `reads`.
pub(crate) fn scripted_views(
    answer: ViewAnswer,
    reads: Arc<std::sync::atomic::AtomicUsize>,
) -> impl FnOnce(OpStoreRef) -> OpStoreRef {
    move |inner| {
        Arc::new(ScriptedViews {
            inner,
            answer,
            reads,
        })
    }
}

/// Sleeps for `delay` on jj-server's client runtime.
pub(crate) async fn sleep_on_tokio(delay: std::time::Duration) {
    jj_server_lib::util::run_on_tokio(async move {
        tokio::time::sleep(delay).await;
        Ok(())
    })
    .await
    .ok();
}

#[async_trait::async_trait]
impl jj_lib::op_heads_store::OpHeadsStore for SlowServerOpHeads {
    fn name(&self) -> &'static str {
        jj_server_lib::op_heads_store::JjServerOpHeadsStore::name()
    }

    async fn update_op_heads(
        &self,
        old_ids: &[jj_lib::op_store::OperationId],
        new_id: &jj_lib::op_store::OperationId,
    ) -> Result<(), jj_lib::op_heads_store::OpHeadsStoreError> {
        sleep_on_tokio(self.publish_delay).await;
        self.inner.update_op_heads(old_ids, new_id).await
    }

    async fn get_op_heads(
        &self,
    ) -> Result<Vec<jj_lib::op_store::OperationId>, jj_lib::op_heads_store::OpHeadsStoreError> {
        sleep_on_tokio(self.delay).await;
        self.inner.get_op_heads().await
    }

    async fn lock(
        &self,
    ) -> Result<
        Box<dyn jj_lib::op_heads_store::OpHeadsStoreLock + '_>,
        jj_lib::op_heads_store::OpHeadsStoreError,
    > {
        self.inner.lock().await
    }
}

/// Forwards connections on a new local port to `server`, adding the bytes
/// the server sends back to `sent`, and returns that port's address.
fn counting_proxy(server: String, sent: Arc<std::sync::atomic::AtomicU64>) -> std::net::SocketAddr {
    use std::io::Read as _;
    use std::io::Write as _;
    use std::net::Shutdown;
    use std::net::TcpStream;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for client in listener.incoming() {
            let Ok(mut client) = client else { continue };
            let mut upstream = match TcpStream::connect(&server) {
                Ok(upstream) => upstream,
                Err(err) => {
                    // The client sees only a dropped connection, so say why.
                    eprintln!("counting proxy: can't connect to jj-server at {server}: {err}");
                    continue;
                }
            };
            // Without it, Nagle's algorithm holds each small HTTP/2 write
            // until the last one is acknowledged, which slows every call.
            client.set_nodelay(true).ok();
            upstream.set_nodelay(true).ok();
            let (mut from_client, mut to_server) =
                (client.try_clone().unwrap(), upstream.try_clone().unwrap());
            std::thread::spawn(move || {
                std::io::copy(&mut from_client, &mut to_server).ok();
                to_server.shutdown(Shutdown::Write).ok();
            });
            let sent = sent.clone();
            std::thread::spawn(move || {
                let mut buffer = vec![0; 64 * 1024];
                while let Ok(n @ 1..) = upstream.read(&mut buffer) {
                    if client.write_all(&buffer[..n]).is_err() {
                        break;
                    }
                    sent.fetch_add(n as u64, std::sync::atomic::Ordering::Relaxed);
                }
                client.shutdown(Shutdown::Write).ok();
            });
        }
    });
    address
}

/// Connects to a jj-daemon socket.
pub(crate) async fn connect(socket: &Path) -> Channel {
    let socket = socket.to_owned();
    Endpoint::from_static("http://jj-daemon.invalid")
        .connect_with_connector(tower::service_fn(move |_| {
            let socket = socket.clone();
            async move {
                // The socket's file exists from `bind`, but connections are
                // refused until `listen`: a test that waited for the file may
                // be in between.
                let mut tries = 0;
                let stream = loop {
                    match tokio::net::UnixStream::connect(&socket).await {
                        Err(err)
                            if err.kind() == std::io::ErrorKind::ConnectionRefused
                                && tries < 500 =>
                        {
                            tries += 1;
                            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                        }
                        result => break result?,
                    }
                };
                Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(stream))
            }
        }))
        .await
        .unwrap()
}

/// The test user's settings.
pub(crate) fn settings() -> UserSettings {
    let mut config = StackedConfig::with_defaults();
    config.add_layer(ConfigLayer::parse(ConfigSource::User, USER_CONFIG).unwrap());
    UserSettings::from_config_and_home_dir(config, None).unwrap()
}

/// Writes a tree with `files` to `store`.
pub(crate) fn write_tree(store: &Arc<Store>, files: &[(&str, Content<'_>)]) -> MergedTree {
    async {
        let mut builder = MergedTreeBuilder::new(store.empty_merged_tree());
        for (path, content) in files {
            let path = RepoPathBuf::from_internal_string(*path).unwrap();
            let value = match content {
                Content::File(bytes) | Content::Executable(bytes) => TreeValue::File {
                    id: store.write_file(&path, &mut &bytes[..]).await.unwrap(),
                    executable: matches!(content, Content::Executable(_)),
                    copy_id: jj_lib::backend::CopyId::placeholder(),
                },
                Content::Symlink(target) => {
                    TreeValue::Symlink(store.write_symlink(&path, target).await.unwrap())
                }
            };
            builder.set_or_remove(path, Some(value));
        }
        builder.write_tree().await.unwrap()
    }
    .block_on()
}

/// A changed entry.
pub(crate) fn changed(path: &str, kind: v1alpha::changed_entry::Kind) -> v1alpha::ChangedEntry {
    v1alpha::ChangedEntry {
        repo_path: path.to_owned(),
        kind: Some(kind),
    }
}

/// The repository after a snapshot, and the notices for the command.
pub(crate) type SnapshotReport =
    Result<(Arc<ReadonlyRepo>, Vec<String>), crate::error::DaemonError>;

/// A command whose snapshot ran (see [`Harness::command_snapshot`]), until
/// the test ends it.
pub(crate) struct Command {
    daemon: Arc<Daemon>,
    held: super::HeldNotices,
}

impl Command {
    /// The command ends, as the service ends it: if it failed, the client
    /// didn't get the warnings its snapshot handed it.
    pub fn end(self, succeeded: bool) {
        self.daemon.vfs.command_ended(self.held, succeeded);
    }
}

/// A jjfsd played by the test: it attaches a `Control` stream and answers
/// what the test tells it to.
pub(crate) struct ScriptedJjfsd {
    /// The workspace it serves.
    pub workspace: v1alpha::WorkspaceRef,
    /// The root tree it serves: from `ListWorkspaces`, then from the
    /// checkouts the test answers.
    pub root: Vec<u8>,
    /// The `Settings` jj-daemon replied to the attach with, the first
    /// message on the stream.
    pub settings: v1alpha::Settings,
    objects: VfsObjectsClient<Channel>,
    outbound: tokio::sync::mpsc::Sender<v1alpha::ControlFromJjfsd>,
    inbound: tonic::Streaming<v1alpha::ControlFromDaemon>,
}

impl ScriptedJjfsd {
    /// Connects and attaches to the harness's workspace, at the root tree
    /// `ListWorkspaces` gives.
    pub async fn attach(harness: &Harness) -> Self {
        let root = Self::listed_root(harness).await;
        Self::try_attach_at(harness, root).await.unwrap()
    }

    /// The root tree `ListWorkspaces` gives for the harness's workspace.
    pub async fn listed_root(harness: &Harness) -> Vec<u8> {
        let mut objects = harness.objects().await;
        objects
            .list_workspaces(v1alpha::ListWorkspacesRequest::default())
            .await
            .unwrap()
            .into_inner()
            .workspaces
            .into_iter()
            .find(|info| info.workspace.as_ref() == Some(&harness.workspace))
            .unwrap()
            .root_tree_id
    }

    /// Connects and attaches, saying it serves `root`, without an instance
    /// id (as a jjfsd older than the field).
    pub async fn try_attach_at(harness: &Harness, root: Vec<u8>) -> Result<Self, tonic::Status> {
        Self::try_attach_as(harness, root, "").await
    }

    /// Connects and attaches as the jjfsd process `instance_id`, saying it
    /// serves `root`.
    pub async fn try_attach_as(
        harness: &Harness,
        root: Vec<u8>,
        instance_id: &str,
    ) -> Result<Self, tonic::Status> {
        Self::try_attach_with(harness, root, instance_id, vec![]).await
    }

    /// Like [`Self::attach`], announcing the capabilities `capabilities`.
    pub async fn attach_with_capabilities(harness: &Harness, capabilities: Vec<String>) -> Self {
        let root = Self::listed_root(harness).await;
        Self::try_attach_with(harness, root, "", capabilities)
            .await
            .unwrap()
    }

    async fn try_attach_with(
        harness: &Harness,
        root: Vec<u8>,
        instance_id: &str,
        capabilities: Vec<String>,
    ) -> Result<Self, tonic::Status> {
        let objects = harness.objects().await;
        let attach = v1alpha::control_from_jjfsd::Msg::Attach(v1alpha::ControlAttach {
            workspace: Some(harness.workspace.clone()),
            root_tree_id: root.clone(),
            instance_id: instance_id.to_owned(),
            capabilities,
        });
        let (outbound, inbound, settings) = Self::open(harness, attach).await?;
        Ok(Self {
            workspace: harness.workspace.clone(),
            root,
            settings,
            objects,
            outbound,
            inbound,
        })
    }

    /// Whether jj-daemon ended the stream, within a few seconds.
    pub async fn stream_ended(&mut self) -> bool {
        matches!(
            tokio::time::timeout(std::time::Duration::from_secs(10), self.inbound.message()).await,
            Ok(Ok(None) | Err(_))
        )
    }

    /// Opens a `Control` stream whose first message is `first`.
    pub async fn try_open(
        harness: &Harness,
        first: v1alpha::control_from_jjfsd::Msg,
    ) -> Result<(), tonic::Status> {
        Self::open(harness, first).await.map(drop)
    }

    /// Opens a `Control` stream like [`Self::open_raw`] and takes its first
    /// message, which must be the `Settings` reply to the attach.
    async fn open(
        harness: &Harness,
        first: v1alpha::control_from_jjfsd::Msg,
    ) -> Result<
        (
            tokio::sync::mpsc::Sender<v1alpha::ControlFromJjfsd>,
            tonic::Streaming<v1alpha::ControlFromDaemon>,
            v1alpha::Settings,
        ),
        tonic::Status,
    > {
        let (outbound, mut inbound) = Self::open_raw(harness, first).await?;
        let message = tokio::time::timeout(std::time::Duration::from_secs(20), inbound.message())
            .await
            .expect("no Settings from jj-daemon")?
            .expect("the stream ended before Settings")
            .msg;
        match message {
            Some(v1alpha::control_from_daemon::Msg::Settings(settings)) => {
                Ok((outbound, inbound, settings))
            }
            other => panic!("the first message must be Settings, got {other:?}"),
        }
    }

    /// Opens a `Control` stream whose first message is `first`, and reads
    /// nothing from it.
    pub async fn open_raw(
        harness: &Harness,
        first: v1alpha::control_from_jjfsd::Msg,
    ) -> Result<
        (
            tokio::sync::mpsc::Sender<v1alpha::ControlFromJjfsd>,
            tonic::Streaming<v1alpha::ControlFromDaemon>,
        ),
        tonic::Status,
    > {
        let mut client = jjfsd_proto::v1alpha::vfs_control_client::VfsControlClient::new(
            harness.channel().await,
        )
        .max_decoding_message_size(jjfsd_proto::MAX_MESSAGE_BYTES);
        let (outbound, rx) = tokio::sync::mpsc::channel(16);
        outbound
            .send(v1alpha::ControlFromJjfsd { msg: Some(first) })
            .await
            .unwrap();
        let inbound = client
            .control(tokio_stream::wrappers::ReceiverStream::new(rx))
            .await?
            .into_inner();
        Ok((outbound, inbound))
    }

    /// Sends a message to jj-daemon.
    pub async fn send(&self, message: v1alpha::control_from_jjfsd::Msg) {
        self.outbound
            .send(v1alpha::ControlFromJjfsd { msg: Some(message) })
            .await
            .unwrap();
    }

    /// The next request from jj-daemon.
    pub async fn next_request(&mut self) -> v1alpha::control_from_daemon::Msg {
        tokio::time::timeout(std::time::Duration::from_secs(20), self.inbound.message())
            .await
            .expect("no request from jj-daemon")
            .unwrap()
            .expect("the stream ended")
            .msg
            .unwrap()
    }

    /// Waits for `done`, or for a request from jj-daemon, whichever comes
    /// first: `Err` with the request if it does. `done` taking over 20
    /// seconds fails the test.
    pub async fn race<T>(
        &mut self,
        done: impl Future<Output = T>,
    ) -> Result<T, v1alpha::control_from_daemon::Msg> {
        tokio::select! {
            output = done => Ok(output),
            message = self.inbound.message() => {
                Err(message.unwrap().expect("the stream ended").msg.unwrap())
            }
            () = tokio::time::sleep(std::time::Duration::from_secs(20)) => {
                panic!("not done within 20 seconds")
            }
        }
    }

    /// Answers jj-daemon's checkout requests with `CheckoutDone` until
    /// `done` ends, and returns its output: an error of `done` before or
    /// between its checkouts shows as itself, not as a missing request.
    pub async fn answer_checkouts_until<T>(&mut self, done: impl Future<Output = T>) -> T {
        let mut done = std::pin::pin!(done);
        loop {
            let request = match self.race(&mut done).await {
                Ok(output) => return output,
                Err(request) => request,
            };
            let v1alpha::control_from_daemon::Msg::CheckoutRequest(request) = request else {
                panic!("expected a checkout request: {request:?}");
            };
            self.send(v1alpha::control_from_jjfsd::Msg::CheckoutDone(
                v1alpha::CheckoutDone {
                    request_id: request.request_id,
                },
            ))
            .await;
            self.root = request.root_tree_id;
        }
    }

    /// Checks that jj-daemon sends no request for a while.
    pub async fn expect_no_request(&mut self) {
        let next = tokio::time::timeout(
            std::time::Duration::from_millis(300),
            self.inbound.message(),
        )
        .await;
        if let Ok(Ok(Some(message))) = next {
            panic!("unexpected request: {message:?}");
        }
    }

    /// Uploads a file and returns its id. The content goes in messages of
    /// at most the protocol's chunk size (one empty message for an empty
    /// file).
    pub async fn write_file(&mut self, content: &[u8]) -> Vec<u8> {
        let header = v1alpha::WriteFileRequest {
            msg: Some(v1alpha::write_file_request::Msg::Header(
                v1alpha::WriteFileHeader {
                    workspace: Some(self.workspace.clone()),
                    repo_path: "upload".to_owned(),
                    length: None,
                },
            )),
        };
        let data = |data: &[u8]| v1alpha::WriteFileRequest {
            msg: Some(v1alpha::write_file_request::Msg::Data(data.to_vec())),
        };
        let mut messages = vec![header];
        if content.is_empty() {
            messages.push(data(content));
        } else {
            messages.extend(content.chunks(jjfsd_proto::MAX_CHUNK_BYTES).map(data));
        }
        self.objects
            .write_file(tokio_stream::iter(messages))
            .await
            .unwrap()
            .into_inner()
            .file_id
    }
}

/// A clock that moves only when the test says so.
pub(crate) struct ManualClock {
    now: tokio::sync::watch::Sender<std::time::Instant>,
}

impl ManualClock {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            now: tokio::sync::watch::Sender::new(std::time::Instant::now()),
        })
    }

    pub fn advance(&self, by: std::time::Duration) {
        self.now.send_modify(|now| *now += by);
    }
}

/// Waits until the snapshot tasks have taken `count` reports from jjfsd in
/// all, then moves the clock through the 0.5 s settle delay.
pub(crate) async fn settle(harness: &Harness, clock: &ManualClock, count: u64) {
    harness.daemon().vfs.throttle.settles_started(count).await;
    clock.advance(std::time::Duration::from_millis(500));
}

impl super::throttle::Clock for ManualClock {
    fn now(&self) -> std::time::Instant {
        *self.now.borrow()
    }

    fn sleep_until(
        &self,
        deadline: std::time::Instant,
    ) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>> {
        let mut now = self.now.subscribe();
        Box::pin(async move {
            now.wait_for(|now| *now >= deadline).await.ok();
        })
    }
}

impl Harness {
    /// Where the backing repository is in jj-server (a backing workspace in
    /// jj-server only).
    pub fn server_config(&self) -> jj_server_lib::util::JjServerConfig {
        jj_server_lib::util::JjServerConfig::load_from_store(
            &self.backing.join(".jj").join("repo").join("store"),
        )
        .unwrap()
    }

    /// The operation id `default`'s record on jj-server names (a backing
    /// workspace in jj-server only).
    pub fn record_operation(&self) -> Vec<u8> {
        let config = self.server_config();
        jj_server_lib::util::run_async(move || async move {
            let mut client =
                jj_server_lib::util::connect_workspace_client(config.server_url).await?;
            let record = client
                .get_workspace(jj_server_common::workspace::GetWorkspaceRequest {
                    repo_id: config.repo_id,
                    workspace_name: "default".to_owned(),
                })
                .await?
                .into_inner()
                .workspace
                .expect("default has a record");
            Ok(record.operation_id)
        })
        .unwrap()
    }
}

/// What [`FaultyOpHeads`] answers to `get_op_heads` instead of the real
/// operation heads, once.
#[derive(Debug)]
pub enum OpHeadsFault {
    /// An error, as from a jj-server that doesn't answer.
    Fail,
    /// These heads, as from a reader that lags behind the store.
    Stale(Vec<jj_lib::op_store::OperationId>),
    /// The real heads, after this delay, as from a distant jj-server.
    Slow(std::time::Duration),
    /// The real heads, once the call has waited in `Overlap` for the others.
    Overlap(Arc<Overlap>),
    /// A panic.
    Panic,
}

/// Holds `get_op_heads` calls until `target` of them are held at once, or
/// for at most `wait`, and records how many were held at once.
#[derive(Debug)]
pub struct Overlap {
    target: usize,
    wait: std::time::Duration,
    /// Calls held now, and the most held at once.
    counts: std::sync::Mutex<(usize, usize)>,
    changed: std::sync::Condvar,
}

impl Overlap {
    pub fn new(target: usize, wait: std::time::Duration) -> Arc<Self> {
        Arc::new(Self {
            target,
            wait,
            counts: Default::default(),
            changed: Default::default(),
        })
    }

    /// The most calls held at once.
    pub fn most(&self) -> usize {
        self.counts.lock().unwrap().1
    }

    fn hold(&self) {
        let mut counts = self.counts.lock().unwrap();
        counts.0 += 1;
        counts.1 = counts.1.max(counts.0);
        self.changed.notify_all();
        let (mut counts, _) = self
            .changed
            .wait_timeout_while(counts, self.wait, |counts| counts.1 < self.target)
            .unwrap();
        counts.0 -= 1;
    }
}

/// A fault-injection hook: an operation-heads store that answers the next
/// `get_op_heads` calls with `faults`, one per call, and then from `inner`.
#[derive(Debug)]
pub struct FaultyOpHeads {
    inner: Arc<dyn jj_lib::op_heads_store::OpHeadsStore>,
    faults: std::sync::Mutex<std::collections::VecDeque<OpHeadsFault>>,
    /// Whether `lock` locks nothing, as jj-server's.
    unlocked: bool,
}

impl FaultyOpHeads {
    /// A store over `inner` that answers the next `get_op_heads` calls with
    /// `faults`, and whose lock locks nothing if `unlocked`.
    pub fn new(
        inner: Arc<dyn jj_lib::op_heads_store::OpHeadsStore>,
        faults: Vec<OpHeadsFault>,
        unlocked: bool,
    ) -> Self {
        Self {
            inner,
            faults: std::sync::Mutex::new(faults.into()),
            unlocked,
        }
    }
}

/// The lock of an operation-heads store that locks nothing.
struct NoLock;

impl jj_lib::op_heads_store::OpHeadsStoreLock for NoLock {}

#[async_trait::async_trait]
impl jj_lib::op_heads_store::OpHeadsStore for FaultyOpHeads {
    fn name(&self) -> &str {
        self.inner.name()
    }

    async fn update_op_heads(
        &self,
        old_ids: &[jj_lib::op_store::OperationId],
        new_id: &jj_lib::op_store::OperationId,
    ) -> Result<(), jj_lib::op_heads_store::OpHeadsStoreError> {
        self.inner.update_op_heads(old_ids, new_id).await
    }

    async fn get_op_heads(
        &self,
    ) -> Result<Vec<jj_lib::op_store::OperationId>, jj_lib::op_heads_store::OpHeadsStoreError> {
        let fault = self.faults.lock().unwrap().pop_front();
        match fault {
            None => self.inner.get_op_heads().await,
            Some(OpHeadsFault::Fail) => Err(jj_lib::op_heads_store::OpHeadsStoreError::Read(
                "test: injected failure reading the operation heads".into(),
            )),
            Some(OpHeadsFault::Stale(heads)) => Ok(heads),
            Some(OpHeadsFault::Slow(delay)) => {
                std::thread::sleep(delay);
                self.inner.get_op_heads().await
            }
            Some(OpHeadsFault::Overlap(overlap)) => {
                overlap.hold();
                self.inner.get_op_heads().await
            }
            Some(OpHeadsFault::Panic) => panic!("test: injected panic reading the operation heads"),
        }
    }

    async fn lock(
        &self,
    ) -> Result<
        Box<dyn jj_lib::op_heads_store::OpHeadsStoreLock + '_>,
        jj_lib::op_heads_store::OpHeadsStoreError,
    > {
        if self.unlocked {
            return Ok(Box::new(NoLock));
        }
        self.inner.lock().await
    }
}

impl Harness {
    /// A loader of the backing repository whose operation-heads store
    /// answers the next `get_op_heads` calls with `faults` (see
    /// [`FaultyOpHeads`]).
    pub fn repo_loader_with_op_heads_faults(&self, faults: Vec<OpHeadsFault>) -> RepoLoader {
        self.repo_loader_with_op_heads(faults, false)
    }

    /// As [`Self::repo_loader_with_op_heads_faults`], with an operation-heads
    /// lock that locks nothing, as jj-server's.
    pub fn repo_loader_with_unlocked_op_heads(&self, faults: Vec<OpHeadsFault>) -> RepoLoader {
        self.repo_loader_with_op_heads(faults, true)
    }

    fn repo_loader_with_op_heads(&self, faults: Vec<OpHeadsFault>, unlocked: bool) -> RepoLoader {
        self.repo_loader_with_op_heads_store(Arc::new(FaultyOpHeads::new(
            self.repo_loader.op_heads_store().clone(),
            faults,
            unlocked,
        )))
    }

    /// A loader of the backing repository with `op_heads` as its
    /// operation-heads store.
    pub fn repo_loader_with_op_heads_store(
        &self,
        op_heads: Arc<dyn jj_lib::op_heads_store::OpHeadsStore>,
    ) -> RepoLoader {
        crate::server::with_op_heads_store(&self.repo_loader, op_heads)
    }

    /// [`Self::repo_loader_with_op_heads_store`], with `op_store(local)`
    /// as its operation store.
    pub(crate) fn repo_loader_with_stores(
        &self,
        op_heads: Arc<dyn jj_lib::op_heads_store::OpHeadsStore>,
        op_store: impl FnOnce(OpStoreRef) -> OpStoreRef,
    ) -> RepoLoader {
        let loader = self.repo_loader_with_op_heads_store(op_heads);
        RepoLoader::new(
            loader.settings().clone(),
            loader.store().clone(),
            loader.workspace_store().clone(),
            op_store(loader.op_store().clone()),
            loader.op_heads_store().clone(),
            loader.index_store().clone(),
            loader.submodule_store().clone(),
        )
    }

    /// The operation-heads store of the backing repository.
    pub fn op_heads_store(&self) -> Arc<dyn jj_lib::op_heads_store::OpHeadsStore> {
        self.repo_loader.op_heads_store().clone()
    }
}
