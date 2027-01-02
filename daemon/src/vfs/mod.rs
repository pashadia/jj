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

//! jj-daemon's side of the VFS: the `jjfsd.v1alpha` protocol between jjfsd
//! (the FUSE daemon in jj-vfs) and jj-daemon.
//!
//! jj-daemon serves both of the protocol's services on its own Unix socket,
//! next to `jj.daemon.v1alpha`: jjfsd connects to the socket that the mount's
//! `.jj/daemon.sock` names, so jj and jjfsd reach the same jj-daemon.
//!
//! * `VfsControl` ([`control`]) holds the `Control` stream of each
//!   workspace's jjfsd, over which jj-daemon asks for snapshots and
//!   checkouts, one request at a time.
//! * A VFS workspace's backing jj workspace has a [`working_copy`] of type
//!   `jj_vfs`, which records the tree jjfsd serves. A snapshot ([`flow`])
//!   asks jjfsd for its changed entries, applies them to that tree, writes
//!   the commit and the operation, checks the new tree out on jjfsd, and
//!   publishes.
//! * `VfsObjects` ([`objects`]) reads and writes trees, files and symlinks
//!   through the workspace's jj-lib `Store`. It never takes the workspace
//!   lock, so jjfsd can call it while jj-daemon waits for jjfsd to answer a
//!   snapshot or a checkout. It reads jj-server files, and large Git ones,
//!   through the [`content_cache`], and hands jjfsd a descriptor of a cached
//!   file on the [`content_socket`].
//!
//! jjfsd never sees a conflict: the root tree jj-daemon hands out is the
//! working-copy commit's tree with every conflict materialised as a file, with
//! conflict markers or a description of the conflict ([`flatten`]).

pub(crate) mod command_lock;
pub(crate) mod content_cache;
pub(crate) mod content_socket;
pub(crate) mod control;
pub(crate) mod fetch;
pub(crate) mod flatten;
pub(crate) mod flow;
pub(crate) mod heads;
pub(crate) mod objects;
pub(crate) mod settings;
pub(crate) mod sizes;
#[cfg(test)]
pub(crate) mod testutil;
pub(crate) mod throttle;
pub(crate) mod tree_answers;
pub(crate) mod untrack;
pub(crate) mod working_copy;

use std::collections::HashMap;
use std::os::unix::ffi::OsStrExt as _;
use std::sync::Arc;
use std::sync::Mutex;

use jj_lib::backend::ChangeId;
use jj_lib::backend::FileId;
use jj_lib::ref_name::WorkspaceNameBuf;
use jj_lib::repo::RepoLoader;
use jjfsd_proto::v1alpha;
use tonic::Status;

use crate::error::DaemonError;
use crate::invocation::Invocation;
use crate::registry;
use crate::service::Daemon;
use crate::vfs::command_lock::CommandLock;

/// A workspace as the VFS protocol names it: repository id and workspace
/// name.
pub(crate) type WorkspaceKey = (String, String);

/// The key of a `WorkspaceRef`.
pub(crate) fn key_of(workspace: &v1alpha::WorkspaceRef) -> WorkspaceKey {
    (
        workspace.repository_id.clone(),
        workspace.workspace_name.clone(),
    )
}

/// A VFS workspace's stores, loaded once and shared by `VfsObjects` calls.
/// They keep the settings of that load, which object reads and writes don't
/// depend on: they sign nothing.
pub(crate) struct Loaded {
    /// The backing workspace's repository loader (and so its `Store`).
    pub repo_loader: RepoLoader,
    /// The jj workspace name of the backing workspace: the name its
    /// working-copy commit is recorded under in the view.
    pub workspace_name: WorkspaceNameBuf,
    /// What the workspace-cache entry the stores come from was loaded from,
    /// or `None` for stores given by tests.
    pub repository: Option<crate::engine::Repository>,
}

/// jj-daemon's VFS state, shared by every connection.
#[derive(Default)]
pub(crate) struct VfsState {
    /// Whether the excludes' git configuration is read without the user's and
    /// the system's global files and without the process environment (only
    /// the repository's own config). Set by tests, so that they do not
    /// depend on the developer's `~/.gitconfig`.
    pub(crate) isolate_git_config: std::sync::atomic::AtomicBool,
    /// How long `ListWorkspaces` waits for every workspace to load, if not
    /// `objects::LIST_WORKSPACES_TIMEOUT`. Set by tests.
    pub(crate) list_workspaces_timeout: Mutex<Option<std::time::Duration>>,
    /// How long the other workspaces of a repository wait for its first one
    /// to load, if not `objects::FIRST_LOAD_HEAD_START`. Set by tests.
    pub(crate) first_load_head_start: Mutex<Option<std::time::Duration>>,
    /// The `ListWorkspaces` loads that may run at once, across calls. A load
    /// holds its slot until it ends, also after its call has answered.
    pub(crate) list_workspaces_slots: objects::LoadSlots,
    /// How long a query or transaction waits for the command lock, if not
    /// `service::COMMAND_LOCK_WAIT`. Set by tests.
    pub(crate) command_lock_wait: Mutex<Option<command_lock::Wait>>,
    /// The environment jj-daemon resolves configuration with for its own
    /// work in VFS workspaces (loading stores; later, snapshots that jjfsd
    /// asks for). It starts as jj-daemon's own environment and follows the
    /// environment of the latest jj command in a VFS workspace: one
    /// jj-daemon serves one user.
    environment: Mutex<Option<HashMap<String, String>>>,
    /// Loaded workspaces.
    loaded: Mutex<HashMap<WorkspaceKey, Arc<Loaded>>>,
    /// Per workspace, held from a command's snapshot to its publish, and by
    /// snapshots that jjfsd asks for.
    command_locks: Mutex<HashMap<WorkspaceKey, Arc<CommandLock>>>,
    /// The attached jjfsd of every workspace.
    pub(crate) sessions: control::Sessions,
    /// Snapshots on `WorkspaceDirty`, throttled.
    pub(crate) throttle: throttle::Throttle,
    /// The head watchers of attached workspaces.
    pub(crate) heads: heads::Watchers,
    /// Becomes true when jj-daemon stops: the `Control` streams end, so
    /// that the server's graceful shutdown doesn't wait for jjfsd.
    pub(crate) stopping: tokio::sync::watch::Sender<bool>,
    /// File sizes by file id, for `StatFile` and `ReadTree`.
    pub(crate) sizes: sizes::SizeCache,
    /// Finished `ReadTree` answers of jj-server trees.
    pub(crate) tree_answers: tree_answers::TreeAnswers,
    /// Per workspace, the notices of background snapshots, for the next
    /// command (at most [`MAX_QUEUED_NOTICES`], the latest).
    queued_notices: Mutex<HashMap<WorkspaceKey, Vec<KeptNotice>>>,
    /// Runs in each attempt of a snapshot to record its writes, with the
    /// attempt's number, after the operation is written and before it is
    /// checked and published: a test moves `@` elsewhere there.
    #[cfg(test)]
    pub(crate) before_claim: Mutex<Option<BeforeClaim>>,
    /// The workspaces whose follow of `@` was skipped (jjfsd had a write
    /// since the snapshot): their head watchers try again at the next poll.
    follow_skipped: Mutex<std::collections::HashSet<WorkspaceKey>>,
    /// The limits on `WriteFile` uploads, and their turns.
    uploads: Mutex<Arc<objects::Uploads>>,
    /// The content cache, or why it can't be used. Set at start, once the
    /// cache is open.
    content_cache:
        tokio::sync::watch::Sender<Option<Result<Arc<content_cache::ContentCache>, String>>>,
    /// The content cache's `min_local_bytes`, known before the cache opens:
    /// `None` until set, `Some(None)` if the cache holds no Git file.
    min_local_bytes: Mutex<Option<Option<u64>>>,
}

/// See [`VfsState::before_claim`].
#[cfg(test)]
pub(crate) type BeforeClaim = Box<dyn FnMut(usize) + Send>;

/// A notice kept for a later command.
#[derive(Clone, Debug)]
pub(crate) struct KeptNotice {
    /// What the command prints.
    pub text: String,
    /// For the warning that `@` has new conflicts: the change the writes
    /// were merged into. [`flow::fresh`] drops the warning once no visible
    /// commit of that change has conflicts.
    pub conflicts_in: Option<ChangeId>,
}

impl KeptNotice {
    /// A notice that stays true.
    pub(crate) fn plain(text: String) -> Self {
        Self {
            text,
            conflicts_in: None,
        }
    }
}

/// The notices that a command's snapshot handed to the command: the
/// queued ones it took, and its own warnings. The request that snapshotted
/// owns them, and no other request touches them: when it ends, it gives
/// them to [`VfsState::command_ended`], which queues them again if the
/// command failed.
#[derive(Debug, Default)]
pub(crate) struct HeldNotices {
    key: Option<WorkspaceKey>,
    notices: Vec<KeptNotice>,
}

impl HeldNotices {
    /// Adds `notices`, which a snapshot of workspace `key` handed to the
    /// command.
    pub(crate) fn hold(&mut self, key: &WorkspaceKey, notices: Vec<KeptNotice>) {
        self.key = Some(key.clone());
        self.notices.extend(notices);
    }
}

/// The most notices kept for a workspace's next command.
const MAX_QUEUED_NOTICES: usize = 20;

impl VfsState {
    /// Replaces the environment of jj-daemon's own work in VFS workspaces.
    pub(crate) fn set_environment(&self, environment: HashMap<String, String>) {
        *self.environment.lock().expect("environment lock") = Some(environment);
    }

    /// The environment of jj-daemon's own work in VFS workspaces: the
    /// latest client's, or else jj-daemon's own (the keys a client may
    /// forward).
    fn environment(&self) -> HashMap<String, String> {
        self.environment
            .lock()
            .expect("environment lock")
            .clone()
            .unwrap_or_else(|| {
                std::env::vars()
                    .filter(|(key, _)| jj_daemon_api::environment_key_allowed(key))
                    .collect()
            })
    }

    /// Runs `f` with the programs it starts on this thread given
    /// [`Self::environment`], as [`Invocation::with_environment`] does for a
    /// [`background_invocation`]. For work that needs no configuration, and
    /// so no invocation.
    pub(crate) fn with_environment<T>(&self, f: impl FnOnce() -> T) -> T {
        jj_lib::subprocess_env::with_env(
            self.environment()
                .into_iter()
                .map(|(key, value)| (key.into(), value.into())),
            f,
        )
    }

    /// jjfsd reports that the workspace has changes no snapshot has seen.
    pub(crate) fn workspace_dirty(&self, daemon: &std::sync::Arc<Daemon>, key: &WorkspaceKey) {
        self.throttle.workspace_dirty(daemon, key);
    }

    /// Keeps `notices`, of a snapshot no command waits for, for the
    /// workspace's next command.
    pub(crate) fn queue_notices(&self, key: &WorkspaceKey, notices: Vec<KeptNotice>) {
        if notices.is_empty() {
            return;
        }
        let mut queued = self.queued_notices.lock().expect("notices lock");
        let queue = queued.entry(key.clone()).or_default();
        queue.extend(notices);
        let excess = queue.len().saturating_sub(MAX_QUEUED_NOTICES);
        queue.drain(..excess);
    }

    /// The notices kept for the workspace's next command, which this takes.
    pub(crate) fn take_notices(&self, key: &WorkspaceKey) -> Vec<KeptNotice> {
        self.queued_notices
            .lock()
            .expect("notices lock")
            .remove(key)
            .unwrap_or_default()
    }

    /// The head watcher saw an operation the workspace's working copy
    /// doesn't record: snapshot and follow `@` without waiting for the
    /// throttle's interval.
    pub(crate) fn workspace_follow(&self, daemon: &std::sync::Arc<Daemon>, key: &WorkspaceKey) {
        self.throttle.workspace_follow(daemon, key);
    }

    /// Whether notices wait for the workspace's next command.
    pub(crate) fn has_notices(&self, key: &WorkspaceKey) -> bool {
        self.queued_notices
            .lock()
            .expect("notices lock")
            .get(key)
            .is_some_and(|queue| !queue.is_empty())
    }

    /// A command ended, and gives back the notices its snapshot handed it
    /// (none if it failed before its snapshot). If it failed, the client
    /// didn't get them: they wait for the next command.
    pub(crate) fn command_ended(&self, held: HeldNotices, succeeded: bool) {
        if let (Some(key), false) = (held.key, succeeded) {
            self.queue_notices(&key, held.notices);
        }
    }

    /// Notes that the workspace's follow of `@` was skipped.
    pub(crate) fn follow_was_skipped(&self, key: &WorkspaceKey) {
        self.follow_skipped
            .lock()
            .expect("follow lock")
            .insert(key.clone());
    }

    /// Whether the workspace's follow of `@` was skipped since the last
    /// call.
    pub(crate) fn take_follow_skipped(&self, key: &WorkspaceKey) -> bool {
        self.follow_skipped.lock().expect("follow lock").remove(key)
    }

    /// A snapshot of the workspace starts now.
    pub(crate) fn snapshot_started(&self, key: &WorkspaceKey) {
        self.throttle.snapshot_started(key);
    }

    /// Sets the limits on uploads that start from now on.
    pub(crate) fn set_upload_limits(&self, limits: objects::UploadLimits) {
        *self.uploads.lock().expect("uploads lock") = Arc::new(objects::Uploads::new(limits));
    }

    /// The limits on uploads, and their turns.
    pub(crate) fn uploads(&self) -> Arc<objects::Uploads> {
        self.uploads.lock().expect("uploads lock").clone()
    }

    /// Sets the content cache, or why it can't be used. A cache that opens
    /// after jj-daemon started to stop is closed at once: the stop no
    /// longer waits to close it (see [`Self::stop`], and what that costs
    /// there).
    pub(crate) fn set_content_cache(
        &self,
        cache: Result<Arc<content_cache::ContentCache>, String>,
    ) {
        self.content_cache.send_replace(Some(cache));
        if *self.stopping.borrow()
            && let Ok(cache) = self.content_cache()
        {
            cache.close();
        }
    }

    /// Sets the content cache's `min_local_bytes`, before the cache opens.
    pub(crate) fn set_min_local_bytes(&self, min: Option<u64>) {
        *self.min_local_bytes.lock().expect("min_local_bytes lock") = Some(min);
    }

    /// The content cache's `min_local_bytes` (`Some(None)`: the cache holds
    /// no Git file), or `None` if not set.
    pub(crate) fn min_local_bytes(&self) -> Option<Option<u64>> {
        *self.min_local_bytes.lock().expect("min_local_bytes lock")
    }

    /// Whether the content cache is set: open, or failed to open.
    pub(crate) fn content_cache_set(&self) -> bool {
        self.content_cache.borrow().is_some()
    }

    /// Waits until the content cache is set, or jj-daemon stops: jj-daemon
    /// opens it after it starts to listen, as the open may walk many files.
    pub(crate) async fn content_cache_opened(&self) {
        let mut opened = self.content_cache.subscribe();
        let mut stopping = self.stopping.subscribe();
        // Both senders live in `self`.
        tokio::select! {
            _ = opened.wait_for(Option::is_some) => {}
            _ = stopping.wait_for(|stopping| *stopping) => {}
        }
    }

    /// Starts to stop: waits at most `open_wait` for the content cache to
    /// open, closes it so that the reads that wait for downloads end, then
    /// ends jjfsd's `Control` streams and the waits for the open. A cache
    /// that opens later is closed by [`Self::set_content_cache`]. If its
    /// open ends while the server still drains, the stop marks it clean as
    /// usual. If it ends after that, or never, it gets no `clean` mark, which
    /// the open removed before its walk: the next start drops the cached
    /// files.
    pub(crate) async fn stop(&self, open_wait: std::time::Duration) {
        if tokio::time::timeout(open_wait, self.content_cache_opened())
            .await
            .is_err()
        {
            eprintln!(
                "jj-daemon: the content cache didn't open within {open_wait:?}; stopping without \
                 it"
            );
        }
        if let Ok(cache) = self.content_cache() {
            cache.close();
        }
        self.stopping.send_replace(true);
        // An open that ended between the close above and `stopping`: its
        // `set_content_cache` may have seen jj-daemon not stopping yet.
        if let Ok(cache) = self.content_cache() {
            cache.close();
        }
    }

    /// The content cache, or `UNAVAILABLE` with why there is none.
    pub(crate) fn content_cache(&self) -> Result<Arc<content_cache::ContentCache>, Status> {
        match &*self.content_cache.borrow() {
            Some(Ok(cache)) => Ok(cache.clone()),
            Some(Err(why)) => Err(Status::unavailable(why.clone())),
            None if *self.stopping.borrow() => Err(Status::unavailable("jj-daemon is stopping")),
            None => Err(Status::unavailable("jj-daemon has no content cache")),
        }
    }

    /// The cached size of `id`.
    pub(crate) fn cached_size(&self, id: &FileId) -> Option<u64> {
        self.sizes.get(id)
    }

    /// Records the length of `id` learned from its content (a download, a
    /// file of the content cache, a read or an upload): it wins over a size a
    /// tree listing gives. A length that contradicts a listed size drops every cached `ReadTree`
    /// answer, as one of them may hold the listed size.
    pub(crate) fn cache_size(&self, id: FileId, size: u64) {
        if self.sizes.insert(id, size) {
            self.tree_answers.clear();
        }
    }
}

/// The registry entry for `workspace`, or `FAILED_PRECONDITION` if this
/// jj-daemon doesn't serve it.
pub(crate) fn registry_entry(
    daemon: &Daemon,
    workspace: &v1alpha::WorkspaceRef,
) -> Result<registry::Entry, Status> {
    let api_workspace = jj_daemon_api::v1alpha::WorkspaceRef {
        repository_id: workspace.repository_id.clone(),
        workspace_name: workspace.workspace_name.clone(),
    };
    registry::find(&daemon.registry_path, &api_workspace)
        .map_err(|err| match err {
            registry::RegistryError::SharedBacking(_)
            | registry::RegistryError::InvalidEntry(_) => {
                Status::failed_precondition(err.to_string())
            }
            _ => Status::internal(err.to_string()),
        })?
        .filter(|entry| entry.kind == registry::Kind::Vfs)
        .ok_or_else(|| {
            Status::failed_precondition(format!(
                "This jj-daemon doesn't serve workspace {} of repository {}",
                workspace.workspace_name, workspace.repository_id
            ))
        })
}

/// An invocation for jj-daemon's own work in the workspace of `entry`, with
/// the configuration a jj command there would have, but no arguments.
pub(crate) fn background_invocation(
    daemon: &Daemon,
    entry: &registry::Entry,
) -> Result<Invocation, DaemonError> {
    let request = jj_daemon_api::v1alpha::ResolveInvocationRequest {
        workspace: Some(jj_daemon_api::v1alpha::WorkspaceRef {
            repository_id: entry.repository_id.clone(),
            workspace_name: entry.workspace_name.clone(),
        }),
        cwd: Some(jj_daemon_api::v1alpha::NativePath {
            encoding: Some(jj_daemon_api::v1alpha::native_path::Encoding::UnixBytes(
                entry.client_root.as_os_str().as_bytes().to_vec(),
            )),
        }),
        environment: daemon.vfs.environment(),
        ..Default::default()
    };
    crate::invocation::resolve(&request, "vfs".to_owned(), &daemon.registry_path)
        .map(|(invocation, _)| invocation)
}

/// The loaded stores of `workspace`, loading them on first use. Never takes
/// the workspace lock.
pub(crate) fn loaded(
    daemon: &Daemon,
    workspace: &v1alpha::WorkspaceRef,
) -> Result<Arc<Loaded>, Status> {
    let key = key_of(workspace);
    if let Some(loaded) = daemon.vfs.loaded.lock().expect("loaded lock").get(&key) {
        return Ok(loaded.clone());
    }
    let entry = registry_entry(daemon, workspace)?;
    let invocation = background_invocation(daemon, &entry)?;
    let cached = daemon.workspaces.get(&invocation)?;
    let loaded = Arc::new(Loaded {
        repo_loader: cached.repo_loader.clone(),
        workspace_name: cached.workspace_name.clone(),
        repository: Some(cached.repository()),
    });
    Ok(daemon
        .vfs
        .loaded
        .lock()
        .expect("loaded lock")
        .entry(key)
        .or_insert(loaded)
        .clone())
}

/// Runs jj-lib work on a blocking thread: jj-lib's futures are not `Send`.
pub(crate) async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, Status> + Send + 'static,
) -> Result<T, Status> {
    tokio::task::spawn_blocking(crate::telemetry::in_current_span(work))
        .await
        .map_err(|err| Status::internal(format!("request panicked: {err}")))?
}

/// The `WorkspaceRef` of a request, which every request must carry.
pub(crate) fn required_workspace(
    workspace: Option<&v1alpha::WorkspaceRef>,
) -> Result<&v1alpha::WorkspaceRef, Status> {
    workspace.ok_or_else(|| Status::invalid_argument("workspace is required"))
}

/// The working-copy factories of jj-daemon's backing workspaces: jj's own,
/// jj-server's and the VFS working copy.
pub(crate) fn working_copy_factories() -> jj_lib::workspace::WorkingCopyFactories {
    let mut factories = crate::server::working_copy_factories();
    factories.insert(
        working_copy::VFS_WORKING_COPY_TYPE.to_owned(),
        Box::new(working_copy::VfsWorkingCopyFactory),
    );
    factories
}

/// Makes the local jj workspace at `backing_root` the backing workspace of a
/// VFS workspace: its working copy becomes a VFS working copy at the
/// working-copy commit at head, which is what jjfsd serves first. Its files
/// on disk are no longer used. Does nothing if it already is one.
pub(crate) fn make_vfs_working_copy(
    backing_root: &std::path::Path,
) -> Result<(), Box<dyn std::error::Error>> {
    use jj_lib::default_backend_factories::default_workspace_loader_factory;
    use jj_lib::repo::Repo as _;
    use pollster::FutureExt as _;

    let loader = default_workspace_loader_factory().create(backing_root)?;
    if loader.get_working_copy_type()? == working_copy::VFS_WORKING_COPY_TYPE {
        return Ok(());
    }
    let settings = jj_lib::settings::UserSettings::from_config_and_home_dir(
        jj_lib::config::StackedConfig::with_defaults(),
        None,
    )?;
    let workspace = loader.load(
        &settings,
        &crate::server::store_factories(),
        &crate::server::working_copy_factories(),
    )?;
    let name = workspace.workspace_name().to_owned();
    let repo = workspace.load_at_head().block_on()?;
    let wc_id = repo
        .view()
        .get_wc_commit_id(&name)
        .ok_or_else(|| format!("{} has no working-copy commit", backing_root.display()))?;
    let tree = repo.store().get_commit(wc_id)?.tree();
    working_copy::VfsWorkingCopy::init(
        repo.store().clone(),
        backing_root.join(".jj").join("working_copy"),
        name,
        repo.op_id().clone(),
        tree,
    )?;
    Ok(())
}

/// Makes `backing_root`, an empty directory, the backing workspace of the
/// workspace `workspace_name` of the repository `repository_id` in the
/// jj-server at `server_url`, as another machine serves it: a VFS working
/// copy at the workspace's `@` in the repository's latest operation. Adds no
/// workspace to the view and writes no record on jj-server. Refuses a
/// workspace the repository doesn't have. On an error, removes the `.jj` it
/// made.
pub(crate) fn join_backing(
    backing_root: &std::path::Path,
    server_url: &str,
    repository_id: &str,
    workspace_name: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    use jj_lib::repo::Repo as _;

    let jj_dir = backing_root.join(".jj");
    std::fs::create_dir(&jj_dir)?;
    let joined = (|| {
        let settings = jj_lib::settings::UserSettings::from_config_and_home_dir(
            jj_lib::config::StackedConfig::with_defaults(),
            None,
        )?;
        let repo_dir = jj_dir.join("repo");
        std::fs::create_dir(&repo_dir)?;
        let repo = crate::server::init_repo(&repo_dir, server_url, repository_id, &settings)?;
        let name = jj_lib::ref_name::WorkspaceNameBuf::from(workspace_name);
        let wc_id = repo.view().get_wc_commit_id(&name).ok_or_else(|| {
            format!(
                "Repository {repository_id} on {server_url} has no workspace {workspace_name}; \
                 add-vfs joins one that exists"
            )
        })?;
        let tree = repo.store().get_commit(wc_id)?.tree();
        let state_path = jj_dir.join("working_copy");
        std::fs::create_dir(&state_path)?;
        working_copy::VfsWorkingCopy::init(
            repo.store().clone(),
            state_path,
            name.clone(),
            repo.op_id().clone(),
            tree,
        )?;
        // jj's local list of the repository's workspaces on this machine:
        // `jj server clone` writes it too.
        repo.loader().workspace_store().add(&name, backing_root)?;
        Ok::<_, Box<dyn std::error::Error>>(())
    })();
    if joined.is_err() {
        std::fs::remove_dir_all(&jj_dir).ok();
    }
    joined
}

impl VfsState {
    /// The command lock of a VFS workspace.
    pub(crate) fn command_lock_of(&self, key: &WorkspaceKey) -> Arc<CommandLock> {
        self.command_locks
            .lock()
            .expect("command locks lock")
            .entry(key.clone())
            .or_default()
            .clone()
    }
}

/// The command lock of the invocation's workspace, if it is a VFS
/// workspace.
pub(crate) fn command_lock(daemon: &Daemon, invocation: &Invocation) -> Option<Arc<CommandLock>> {
    invocation.vfs.then(|| {
        daemon
            .vfs
            .command_lock_of(&flow::key_of_invocation(invocation))
    })
}

/// The error of a take of workspace `key`'s command lock that gave up after
/// `waited`, with `hint` on what to do.
pub(crate) fn busy(key: &WorkspaceKey, waited: std::time::Duration, hint: &str) -> DaemonError {
    DaemonError {
        hints: vec![hint.to_owned()],
        ..DaemonError::precondition(
            "VFS_BUSY",
            format!(
                "Waited {waited:?} for the commands and snapshots before it in workspace {} of \
                 repository {} to finish",
                key.1, key.0
            ),
        )
    }
}

/// Takes a command lock, waiting as long as it takes.
#[cfg(test)]
pub(crate) fn lock_command(lock: &CommandLock) -> command_lock::CommandGuard<'_> {
    lock.lock()
}
