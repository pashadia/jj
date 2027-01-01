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

//! Backing workspaces whose repository is in jj-server.
//!
//! A backing workspace made with `jj server init` or `jj server clone`
//! (jj-server's CLI) keeps its commits, operations and operation heads in
//! jj-server; its `.jj/repo` holds only the server's address and the
//! repository id. jj-daemon loads it with jj-server's store factories
//! ([`store_factories`], [`working_copy_factories`]).
//!
//! jj-server also keeps a record per workspace: the operation the workspace's
//! `@` was last set at, and its tree (`WorkspaceService`). Several machines
//! may serve the same workspace. An operation that moves the workspace's `@`
//! is published together with the record's move, in one jj-server
//! transaction (`PublishOperation` with `workspace`), from the operation the
//! record is at ([`Claim`]). That operation must be one the new operation
//! builds on: otherwise another client moved the record to an operation this
//! command didn't see, and the command fails with `WORKSPACE_MOVED_ON_SERVER`;
//! nothing on the server changes. As the publish and the record move are one
//! transaction, no crash or lost connection leaves the record pointing at an
//! unpublished operation. jj-daemon is the only writer of the record: the
//! working copy it loads doesn't write it.

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt as _;
use jj_lib::backend::BackendInitError;
use jj_lib::backend::CommitId;
use jj_lib::default_backend_factories::default_backend_factories;
use jj_lib::default_backend_factories::default_submodule_store_initializer;
use jj_lib::default_backend_factories::default_working_copy_factories;
use jj_lib::default_backend_factories::default_workspace_store_initializer;
use jj_lib::local_working_copy::LocalWorkingCopyFactory;
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_store::OperationId;
use jj_lib::op_store::RootOperationData;
use jj_lib::operation::Operation;
use jj_lib::ref_name::WorkspaceName;
use jj_lib::ref_name::WorkspaceNameBuf;
use jj_lib::repo::ReadonlyRepo;
use jj_lib::repo::RepoLoader;
use jj_lib::settings::UserSettings;
use jj_lib::signing_factory::signer_from_settings;
use jj_lib::store::Store;
use jj_lib::store_factories::StoreFactories;
use jj_lib::store_factories::StoreInitializers;
use jj_lib::working_copy::WorkingCopy;
use jj_lib::working_copy::WorkingCopyFactory;
use jj_lib::working_copy::WorkingCopyStateError;
use jj_lib::workspace::WorkingCopyFactories;
use jj_lib::workspace::Workspace;
use jj_server_common::workspace::GetWorkspaceRequest;
use jj_server_common::workspace::WorkspaceState;
use jj_server_lib::StoreFactoriesExt as _;
use jj_server_lib::backend::JjServerBackend;
use jj_server_lib::index_store::JjServerIndexStore;
use jj_server_lib::op_heads_store::JjServerOpHeadsStore;
use jj_server_lib::op_store::JjServerOpStore;
use jj_server_lib::util::JjServerConfig;
use jj_server_lib::working_copy::JjServerWorkingCopy;
use jj_server_lib::working_copy::JjServerWorkingCopyFactory;
use jj_server_lib::workspace_publish::WorkspacePublish;
use pollster::FutureExt as _;

use crate::error::DaemonError;
use crate::stats::ClaimEnd;
use crate::stats::PROCESS;

/// The reason of the error when jj-server's record of a workspace is at an
/// operation the command didn't build on.
pub const WORKSPACE_MOVED_ON_SERVER: &str = jj_daemon_api::reason::WORKSPACE_MOVED_ON_SERVER;

/// The reason of the error when objects written in jj-server's client
/// library couldn't be sent to jj-server.
pub const WRITES_NOT_ON_SERVER: &str = "WRITES_NOT_ON_SERVER";

/// The error of a call to jj-server: `SERVER_UNAVAILABLE` (code
/// `UNAVAILABLE`) when jj-server couldn't be reached (see [`lost_server`]),
/// or when nothing in the error says why and the call ran out of its
/// deadline (`timed_out`), so that a client may run the request again once
/// it is back; an internal error otherwise. In a transaction that was
/// publishing, the transaction's own state wins: it is `UNRESOLVED` whatever
/// this error says, as the operation may be published.
pub(crate) fn server_error(
    err: &(dyn std::error::Error + 'static),
    timed_out: bool,
) -> DaemonError {
    if let Some(refused) = DaemonError::auth_refused(err) {
        return refused;
    }
    if !lost_server(err).unwrap_or(timed_out) {
        return DaemonError::internal(err);
    }
    unavailable_error(err)
}

/// `SERVER_UNAVAILABLE` for `err`, with the hint to check jj-server.
fn unavailable_error(err: &(dyn std::error::Error + 'static)) -> DaemonError {
    let mut daemon_err = DaemonError::new(
        tonic::Code::Unavailable,
        jj_daemon_api::reason::SERVER_UNAVAILABLE,
        format!("Cannot reach jj-server: {err}"),
    );
    daemon_err.hints.push(
        "Check that jj-server is running and that this machine can reach it, then run the command \
         again."
            .to_owned(),
    );
    daemon_err
}

/// Whether `err`, from a call to jj-server, says that jj-server couldn't be
/// reached, the connection broke, or a deadline passed: the first of its
/// causes (itself included) that says anything. `None` if none says: plain
/// text, such as a claim's own deadline.
///
/// * A status `UNAVAILABLE`, `DEADLINE_EXCEEDED` or `CANCELLED` says yes.
///   `INTERNAL` or `UNKNOWN` says yes only when [`broken_link`] does. Any
///   other status is jj-server's definite answer, and says no.
/// * A deadline (`Elapsed`, [`NoAnswer`]) says yes.
/// * An I/O error under a transport error (refused or reset connection,
///   connect timeout, failed name lookup) says yes, except `InvalidData`
///   and `InvalidInput`: a TLS handshake that failed on the certificate, or
///   a bad address, which no retry fixes. One with no transport error
///   around it is the caller's own, such as the index's on a full disk, and
///   says no.
/// * A transport error by itself says nothing: an invalid `server_url` is
///   one too. Its I/O cause, if any, decides.
///
/// jj-server's client library uses its own tonic, whose types these are.
fn lost_server(err: &(dyn std::error::Error + 'static)) -> Option<bool> {
    let mut transport = false;
    // Through jj-lib's transparent wrappers, whose `source()` skips the
    // status of a failed operation or commit read.
    for err in crate::error::causes(err) {
        if let Some(status) = err.downcast_ref::<tonic_jj_server::Status>() {
            use tonic_jj_server::Code;
            return Some(match status.code() {
                Code::Unavailable | Code::DeadlineExceeded | Code::Cancelled => true,
                Code::Internal | Code::Unknown => broken_link(status),
                _ => false,
            });
        }
        if err.is::<tokio::time::error::Elapsed>() || err.is::<NoAnswer>() {
            return Some(true);
        }
        if let Some(io) = err.downcast_ref::<std::io::Error>() {
            return Some(transport && retry_may_fix(io));
        }
        transport |= err.is::<tonic_jj_server::transport::Error>();
    }
    None
}

/// Whether the causes of `status` show that the link to jj-server broke:
/// jj-server reset the stream (RST_STREAM) or closed the connection
/// (GOAWAY, also a graceful one while it drains), or an I/O error that a
/// retry may fix (see [`retry_may_fix`]), such as a connection dropped
/// mid-body. Not a reset or GOAWAY by this side, such as of a request over
/// the size limit or a malformed reply, nor a peer that doesn't speak
/// HTTP/2 (its own GOAWAY(HTTP_1_1_REQUIRED) included): no retry fixes
/// those.
///
/// A heuristic on the source that tonic attaches: a status read from
/// jj-server's trailers has none. It holds on a direct connection only:
/// through jj-server-daemon, a break beyond it arrives as a relayed status
/// with no source.
fn broken_link(status: &tonic_jj_server::Status) -> bool {
    crate::error::causes(status).any(|err| {
        if let Some(h2) = err.downcast_ref::<h2::Error>() {
            // jj-server's RST_STREAM or GOAWAY, unless it asks for HTTP/1.1.
            let by_peer = h2.is_remote()
                && (h2.is_reset()
                    || (h2.is_go_away() && h2.reason() != Some(h2::Reason::HTTP_1_1_REQUIRED)));
            by_peer || h2.get_io().is_some_and(retry_may_fix)
        } else {
            err.downcast_ref::<std::io::Error>()
                .is_some_and(retry_may_fix)
        }
    })
}

/// Whether a retry may fix `io`, an I/O error reaching jj-server: not
/// `InvalidData` or `InvalidInput`, a TLS certificate refused or a bad
/// address.
fn retry_may_fix(io: &std::io::Error) -> bool {
    !matches!(
        io.kind(),
        std::io::ErrorKind::InvalidData | std::io::ErrorKind::InvalidInput
    )
}

/// A read of jj-server that ran out of its deadline (see [`within`]).
#[derive(Debug, thiserror::Error)]
#[error("jj-server didn't answer within {0:?}")]
pub(crate) struct NoAnswer(Duration);

/// The name of jj-server's stores (backend, operation store, operation heads
/// store, index) and working copy.
const JJ_SERVER: &str = "jj_server";

/// How long a claim, a flush of written objects, or a load's read of the
/// operation heads waits for jj-server, as jj-server's own working copy
/// waits for its sync.
pub(crate) const SERVER_CALL_TIMEOUT: Duration = Duration::from_secs(30);

/// How many operations back from the new one a claim looks for the record's
/// operation. Further back, the record counts as moved.
const ANCESTRY_LIMIT: usize = 10_000;

/// jj-lib's default store factories, plus jj-server's.
pub fn store_factories() -> StoreFactories {
    let mut factories = default_backend_factories();
    factories.add_jj_server();
    factories
}

/// jj-lib's default working-copy factories, plus one for jj-server's working
/// copy type.
pub fn working_copy_factories() -> WorkingCopyFactories {
    let mut factories = default_working_copy_factories();
    factories.insert(
        JjServerWorkingCopy::name().to_owned(),
        Box::new(ServerWorkingCopyFactory),
    );
    factories
}

/// Loads jj-server's working copy type as jj's local working copy, which it
/// wraps: jj-server's own would also write the workspace's record whenever a
/// checkout finishes, without compare-and-swap, after jj-daemon's
/// [`Claim`]. Creating one is jj-server's.
struct ServerWorkingCopyFactory;

impl WorkingCopyFactory for ServerWorkingCopyFactory {
    fn init_working_copy(
        &self,
        store: Arc<Store>,
        working_copy_path: PathBuf,
        state_path: PathBuf,
        operation_id: OperationId,
        workspace_name: WorkspaceNameBuf,
        settings: &UserSettings,
    ) -> Result<Box<dyn WorkingCopy>, WorkingCopyStateError> {
        JjServerWorkingCopyFactory::new().init_working_copy(
            store,
            working_copy_path,
            state_path,
            operation_id,
            workspace_name,
            settings,
        )
    }

    fn load_working_copy(
        &self,
        store: Arc<Store>,
        working_copy_path: PathBuf,
        state_path: PathBuf,
        settings: &UserSettings,
    ) -> Result<Box<dyn WorkingCopy>, WorkingCopyStateError> {
        LocalWorkingCopyFactory {}.load_working_copy(store, working_copy_path, state_path, settings)
    }
}

/// Makes `repo_dir` (an empty `.jj/repo`) the local half of the repository
/// `repo_id` in the jj-server at `server_url`, as `jj server clone` does, and
/// loads the repository at its head. Unlike the clone, it adds no workspace
/// to the view and writes no workspace record on jj-server: a second machine
/// serves a workspace that is already there.
pub(crate) fn init_repo(
    repo_dir: &Path,
    server_url: &str,
    repo_id: &str,
    settings: &UserSettings,
) -> Result<Arc<ReadonlyRepo>, Box<dyn std::error::Error>> {
    let backend = |_settings: &UserSettings, store_path: &Path| {
        let backend = JjServerBackend::init_in_project(
            store_path,
            server_url,
            None,
            None,
            Some(repo_id),
            false,
        )
        .map_err(BackendInitError)?;
        Ok(Box::new(backend) as Box<dyn jj_lib::backend::Backend>)
    };
    let op_store = |_settings: &UserSettings, store_path: &Path, _root: RootOperationData| {
        let op_store = JjServerOpStore::load(store_path).map_err(BackendInitError)?;
        Ok(Box::new(op_store) as Box<dyn jj_lib::op_store::OpStore>)
    };
    let op_heads_store = |_settings: &UserSettings, store_path: &Path, _root: &OperationId| {
        let op_heads_store = JjServerOpHeadsStore::load(store_path).map_err(BackendInitError)?;
        Ok(Box::new(op_heads_store) as Box<dyn jj_lib::op_heads_store::OpHeadsStore>)
    };
    let index_store = |settings: &UserSettings, store_path: &Path| {
        let index_store =
            JjServerIndexStore::init(settings, store_path).map_err(BackendInitError)?;
        Ok(Box::new(index_store) as Box<dyn jj_lib::index_store::IndexStore>)
    };
    let signer = signer_from_settings(settings)?;
    let repo = StoreInitializers {
        backend: &backend,
        workspace_store: default_workspace_store_initializer(),
        op_store: &op_store,
        op_heads_store: &op_heads_store,
        index_store: &index_store,
        submodule_store: default_submodule_store_initializer(),
    }
    .init_repo(settings, repo_dir, signer)
    .block_on()?;
    Ok(repo.loader().load_at_head(None).block_on()?)
}

/// Whether `loader`'s operations are stored in jj-server.
pub(crate) fn is_on_server(loader: &RepoLoader) -> bool {
    loader.op_heads_store().name() == JJ_SERVER
}

/// `SERVER_UNAVAILABLE`, with `err`'s causes, if `err` is that of a read
/// from jj-server (`on_server`) that lost jj-server (see [`lost_server`]);
/// None otherwise.
pub(crate) fn unavailable(
    err: &(dyn std::error::Error + 'static),
    on_server: bool,
) -> Option<DaemonError> {
    (on_server && lost_server(err) == Some(true)).then(|| DaemonError {
        sources: crate::error::source_strings(err),
        ..unavailable_error(err)
    })
}

/// The error of a repository load, or of another read or write of its
/// stores: [`unavailable`]'s, else [`DaemonError::from_store_error`].
pub(crate) fn load_error(err: &(dyn std::error::Error + 'static), on_server: bool) -> DaemonError {
    unavailable(err, on_server).unwrap_or_else(|| DaemonError::from_store_error(err))
}

/// The operation heads of `loader`'s repository, read from jj-server within
/// `timeout` (see [`within`]).
pub(crate) fn op_heads_within(
    loader: &RepoLoader,
    timeout: Duration,
) -> Result<Vec<OperationId>, DaemonError> {
    read_within(loader, timeout, async {
        loader
            .op_heads_store()
            .get_op_heads()
            .await
            .map_err(Into::into)
    })
}

/// Runs `read`, reads of `loader`'s repository, within `timeout` if they go
/// to jj-server (see [`within`]), with [`load_error`]'s error.
pub(crate) fn read_within<T>(
    loader: &RepoLoader,
    timeout: Duration,
    read: impl Future<Output = Result<T, Box<dyn std::error::Error + Send + Sync>>>,
) -> Result<T, DaemonError> {
    let on_server = is_on_server(loader);
    within(on_server, timeout, read)
        .block_on()
        .map_err(|err| load_error(&*err, on_server))
}

/// The jj-server repository of a backing workspace, or None if its
/// operations are stored locally.
pub fn config_of(workspace: &Workspace) -> Result<Option<JjServerConfig>, DaemonError> {
    if !is_on_server(workspace.repo_loader()) {
        return Ok(None);
    }
    JjServerConfig::load_from_store(&workspace.repo_path().join("store"))
        .map(Some)
        .map_err(DaemonError::internal)
}

/// The operation heads of the jj-server repository `config`, from one
/// `GetOpHeads`, for the head watcher. Unlike the operation-heads store's
/// `get_op_heads`, it doesn't flush the writes this process staged for the
/// repository (a command's half-built batch), and doesn't ask jj-server to
/// reconcile divergent heads, which can make jj-server lock, load and write
/// the repository; a read-only token needs no second call. The heads may
/// be divergent: a command, or the snapshot the watcher wakes, loads the
/// repository at head, and that reconciles.
///
/// Retried once directly when the read through jj-server-daemon lost its
/// connection, as the store's reads are. Gives up after `timeout`, both
/// attempts included, so that a frozen jj-server doesn't hold the caller's
/// thread until HTTP/2 keepalive drops the connection (about 320 s).
/// Call from a blocking thread.
pub fn read_op_heads(
    config: &JjServerConfig,
    timeout: Duration,
) -> Result<Vec<OperationId>, Box<dyn std::error::Error + Send + Sync>> {
    let server_url = config.server_url.clone();
    let repo_id = config.repo_id.clone();
    let read = jj_server_lib::util::read_with_direct_retry(move || {
        let server_url = server_url.clone();
        let repo_id = repo_id.clone();
        async move {
            let mut client = jj_server_lib::util::connect_op_store_client(server_url).await?;
            let heads = client
                .get_op_heads(jj_server_common::op_store::GetOpHeadsRequest { repo_id })
                .await?
                .into_inner()
                .op_head_ids;
            op_heads_of(heads)
        }
    });
    // On jj-server-lib's runtime, where the read runs, so the timer has a
    // runtime even though the caller is a plain blocking thread. A timeout
    // drops the read, and with it the request; nothing is left half done.
    jj_server_lib::util::run_on_tokio(async move {
        tokio::time::timeout(timeout, read)
            .await
            .map_err(|_| format!("jj-server didn't answer within {timeout:?}"))?
    })
    .block_on()
}

/// The operation ids of a `GetOpHeadsResponse`'s `op_head_ids`, checked as
/// the operation-heads store checks them: at least one, each of jj-server's
/// operation id length.
fn op_heads_of(
    heads: Vec<Vec<u8>>,
) -> Result<Vec<OperationId>, Box<dyn std::error::Error + Send + Sync>> {
    if heads.is_empty() {
        return Err("jj-server returned no operation heads".into());
    }
    heads
        .into_iter()
        .map(|head| {
            if head.len() == jj_server_common::OPERATION_ID_LENGTH {
                Ok(OperationId::new(head))
            } else {
                Err(format!(
                    "jj-server returned an operation head of {} bytes, not {}",
                    head.len(),
                    jj_server_common::OPERATION_ID_LENGTH
                )
                .into())
            }
        })
        .collect()
}

/// The compare-and-swap of a workspace's record on jj-server, for an operation
/// that moves the workspace's `@`: [`Claim::check`] before anything changes
/// (before jjfsd checks the new tree out), then [`Claim::publish`], which
/// publishes the operation and moves the record in one server transaction.
pub struct Claim {
    config: JjServerConfig,
    repo_loader: RepoLoader,
    workspace_name: WorkspaceNameBuf,
    user: String,
    timeout: Duration,
}

/// Where [`Claim::check`] found the record: [`Claim::publish`] moves it from
/// there.
#[derive(Debug)]
pub struct Checked {
    /// The record's operation, if the record exists.
    from: Option<OperationId>,
}

impl Claim {
    /// The claim for an operation that moves `workspace`'s `@`. None if the
    /// workspace's operations are stored locally.
    pub fn of(workspace: &Workspace, settings: &UserSettings) -> Result<Option<Self>, DaemonError> {
        let Some(config) = config_of(workspace)? else {
            return Ok(None);
        };
        Ok(Some(Self {
            config,
            repo_loader: workspace.repo_loader().clone(),
            workspace_name: workspace.workspace_name().to_owned(),
            user: jj_server_lib::working_copy::resolve_user(settings),
            timeout: SERVER_CALL_TIMEOUT,
        }))
    }

    /// Checks that the record is at `operation` or one of its ancestors: that
    /// `operation` builds on whatever moved the workspace's `@` last. Writes
    /// nothing.
    ///
    /// # Errors
    ///
    /// `WORKSPACE_MOVED_ON_SERVER` if the record is at another operation.
    pub fn check(&self, operation: &Operation) -> Result<Checked, DaemonError> {
        let from = self.record_operation()?;
        if let Some(from) = &from
            && from != operation.id()
            && !self.is_ancestor(from, operation)?
        {
            PROCESS.publish(ClaimEnd::MovedAtCheck);
            return Err(self.moved());
        }
        Ok(Checked { from })
    }

    /// Publishes `operation`, which must be written, and moves the record to
    /// it from where `checked` found it, in one jj-server call: both happen
    /// or neither.
    ///
    /// # Errors
    ///
    /// `WORKSPACE_MOVED_ON_SERVER` if the record moved since the check:
    /// nothing was published. After any other error it's unknown whether the
    /// operation was published; publishing it again is safe. A retry
    /// after an earlier attempt published it succeeds, also when another client
    /// has moved the record on since.
    pub fn publish(&self, checked: &Checked, operation: &Operation) -> Result<(), DaemonError> {
        let Some(state) = self.state_at(operation)? else {
            // The operation removed the workspace (`jj workspace forget`):
            // there is no `@` to record.
            return publish_alone(&self.repo_loader, operation);
        };
        let expected = checked
            .from
            .as_ref()
            .map_or_else(Vec::new, |id| id.as_bytes().to_vec());
        let published = jj_server_lib::workspace_publish::publish_operation_with_workspace(
            &self.config,
            operation,
            state,
            expected,
            self.timeout,
        )
        .block_on()
        // The client library reports its deadline as `DEADLINE_EXCEEDED`.
        .map_err(|err| server_error(&*err, false))?;
        match published {
            WorkspacePublish::Published { .. } => {
                PROCESS.publish(ClaimEnd::Published);
                Ok(())
            }
            // An earlier attempt whose answer was lost published it, and another client has
            // built on it since: it is published, which is what this call is for.
            WorkspacePublish::PublishedRecordMoved => {
                PROCESS.publish(ClaimEnd::PublishedEarlier);
                Ok(())
            }
            WorkspacePublish::Moved => {
                PROCESS.publish(ClaimEnd::MovedAtPublish);
                Err(self.moved())
            }
        }
    }

    /// Sends jj-server the objects written for this workspace's repository
    /// that jj-server's client library still holds in memory, and checks
    /// that `commit`, `operation` and the trees `roots` are there (see
    /// [`flush_staged_writes`]).
    ///
    /// # Errors
    ///
    /// `WRITES_NOT_ON_SERVER` if they couldn't all be sent, or aren't there.
    pub fn flush(
        &self,
        commit: &CommitId,
        operation: Option<&OperationId>,
        roots: &[Vec<u8>],
    ) -> Result<(), DaemonError> {
        flush_staged_writes(&self.config, commit, operation, roots, self.timeout)
    }

    fn moved(&self) -> DaemonError {
        let mut err = DaemonError::new(
            tonic::Code::FailedPrecondition,
            WORKSPACE_MOVED_ON_SERVER,
            format!(
                "Workspace {} moved on jj-server to an operation this command didn't start from; \
                 nothing was changed",
                self.workspace_name.as_symbol()
            ),
        );
        err.hints.push(
            "Another client is changing this workspace; run the command again once its change is \
             published."
                .to_owned(),
        );
        err
    }

    /// Whether `ancestor` is `operation` or one of its ancestors, looking at
    /// most [`ANCESTRY_LIMIT`] operations back.
    fn is_ancestor(
        &self,
        ancestor: &OperationId,
        operation: &Operation,
    ) -> Result<bool, DaemonError> {
        if ancestor == self.repo_loader.op_store().root_operation_id() {
            return Ok(true);
        }
        let mut read = 0;
        let found = async {
            let mut ancestors = std::pin::pin!(
                jj_lib::op_walk::walk_ancestors(std::slice::from_ref(operation))
                    .take(ANCESTRY_LIMIT)
            );
            while let Some(found) = ancestors.next().await {
                read += 1;
                if found?.id() == ancestor {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        .block_on();
        PROCESS.ancestry_check(read);
        found.map_err(|err: jj_lib::op_store::OpStoreError| DaemonError::internal(err))
    }

    /// The record's state at `operation`: `@` and its tree there. None if
    /// the workspace has no `@` there.
    fn state_at(&self, operation: &Operation) -> Result<Option<WorkspaceState>, DaemonError> {
        let view = operation.view().block_on().map_err(DaemonError::internal)?;
        let name: &WorkspaceName = &self.workspace_name;
        let Some(wc_id) = view.get_wc_commit_id(name).cloned() else {
            return Ok(None);
        };
        let tree = self
            .repo_loader
            .store()
            .get_commit(&wc_id)
            .map_err(DaemonError::internal)?
            .tree();
        let tree_ids: Vec<Vec<u8>> = tree
            .tree_ids()
            .iter()
            .map(|id| id.as_bytes().to_vec())
            .collect();
        #[expect(deprecated, reason = "tree_id is the legacy form of tree_ids[0]")]
        Ok(Some(WorkspaceState {
            repo_id: self.config.repo_id.clone(),
            user: self.user.clone(),
            workspace_name: self.workspace_name.as_str().to_owned(),
            commit_id: wc_id.as_bytes().to_vec(),
            operation_id: operation.id().as_bytes().to_vec(),
            tree_id: tree_ids[0].clone(),
            tree_ids,
            conflict_labels: tree.labels().as_slice().to_vec(),
            // Every path: jj-daemon workspaces have no sparse patterns.
            sparse_patterns: vec![String::new()],
            sparse_patterns_set: true,
        }))
    }

    /// The operation the workspace's record is at, if it exists.
    fn record_operation(&self) -> Result<Option<OperationId>, DaemonError> {
        let request = GetWorkspaceRequest {
            repo_id: self.config.repo_id.clone(),
            workspace_name: self.workspace_name.as_str().to_owned(),
        };
        let server_url = self.config.server_url.clone();
        let record = self.call(async move {
            let mut client = jj_server_lib::util::connect_workspace_client(server_url).await?;
            Ok(client.get_workspace(request).await?.into_inner().workspace)
        })?;
        Ok(record.map(|record| OperationId::new(record.operation_id)))
    }

    /// Runs `call` on jj-server's client runtime, within the claim's
    /// deadline.
    fn call<T, F>(&self, call: F) -> Result<T, DaemonError>
    where
        T: Send + 'static,
        F: Future<Output = Result<T, Box<dyn std::error::Error + Send + Sync>>> + Send + 'static,
    {
        let timeout = self.timeout;
        let started = std::time::Instant::now();
        jj_server_lib::util::run_async(move || async move {
            tokio::time::timeout(timeout, call)
                .await
                .map_err(|_| format!("jj-server didn't answer within {timeout:?}"))?
        })
        .map_err(|err| server_error(&*err, started.elapsed() >= timeout))
    }
}

/// Sends jj-server every object written to `config`'s repository that
/// jj-server's client library still holds in memory, then checks that
/// jj-server has the commit `commit`, the operation `operation` (if any) and
/// the root trees `roots`, all within `timeout`.
///
/// The client library stages small files, symlinks, trees, commits, views
/// and operations in this process and sends them only when something needs
/// them on the server, such as a publish. Call this before anything outside
/// this process depends on them: once jjfsd checks out a tree, it retires the
/// writes the snapshot saw, and if jj-daemon then stopped before publishing,
/// objects still held here would exist nowhere.
///
/// A flush that succeeds doesn't prove that the objects are on the server:
/// every store of the repository in this process shares one batch, and if
/// another flush of it (a load of the operation heads, a large file) was
/// refused for good, the client library dropped the whole batch, ours too,
/// and reported the error to that caller. Hence the check, with RPCs of its
/// own that read jj-server rather than that batch. Checking the commit and
/// the operation is enough because jj-server refuses an object whose
/// dependencies it doesn't hold: a commit whose parents or root tree are
/// missing, a tree whose entries are missing, and an operation whose view or
/// parent operations are missing. So a commit on jj-server implies its trees
/// and files, and an operation implies its view. A tree that jjfsd is asked
/// to check out but that no commit names (the flattened form of a tree with
/// conflicts, or a snapshot's writes on the tree they were made on) is
/// checked by itself: its root, in `roots`.
///
/// # Errors
///
/// `WRITES_NOT_ON_SERVER` if the objects couldn't all be sent, or the
/// commit, the operation or a root isn't on jj-server after the flush. The client
/// library keeps what it couldn't send, to send again, unless jj-server
/// refused it for good. `SERVER_AUTH_FAILED` if jj-server refused the token,
/// as for a read-only one.
pub fn flush_staged_writes(
    config: &JjServerConfig,
    commit: &CommitId,
    operation: Option<&OperationId>,
    roots: &[Vec<u8>],
    timeout: Duration,
) -> Result<(), DaemonError> {
    #[cfg(test)]
    let fault = FLUSH_FAULTS
        .lock()
        .unwrap()
        .iter()
        .find(|(url, _)| *url == config.server_url)
        .map(|(_, fault)| *fault);
    #[cfg(test)]
    if fault == Some(FlushFault::Fail) {
        return Err(flush_error(
            &*Box::<dyn std::error::Error + Send + Sync>::from("refused by the test"),
        ));
    }
    let batcher = jj_server_lib::write_batcher::get_shared_write_batcher(
        &config.server_url,
        config.effective_project_id(),
        &config.repo_id,
    );
    #[cfg(test)]
    let batcher = batcher.filter(|_| fault != Some(FlushFault::SendNothing));
    let config = config.clone();
    let commit = commit.clone();
    let operation = operation.cloned();
    let roots = roots.to_vec();
    jj_server_lib::util::run_async(move || async move {
        let checked = async {
            // Always flushed, even when nothing seems staged: the flush waits
            // for one already in flight, whose objects may not be on the
            // server yet.
            if let Some(batcher) = batcher {
                batcher.flush_all().await?;
            }
            confirm_on_server(&config, &commit, operation.as_ref(), &roots).await
        };
        tokio::time::timeout(timeout, checked)
            .await
            .map_err(|_| format!("jj-server didn't take them within {timeout:?}"))?
    })
    .map_err(|err| flush_error(&*err))
}

/// The error of [`flush_staged_writes`].
fn flush_error(err: &(dyn std::error::Error + 'static)) -> DaemonError {
    DaemonError::auth_refused(err).unwrap_or_else(|| {
        DaemonError::new(
            tonic::Code::Unavailable,
            WRITES_NOT_ON_SERVER,
            format!("Cannot send the written objects to jj-server: {err}"),
        )
    })
}

/// The error of a read by [`confirm_on_server`] that failed with `status`:
/// `object` isn't on jj-server, unless jj-server refused the read, which
/// says nothing about the object.
fn not_confirmed(
    object: &str,
    status: tonic_jj_server::Status,
) -> Box<dyn std::error::Error + Send + Sync> {
    if DaemonError::auth_refused(&status).is_some() {
        return status.into();
    }
    format!("{object} isn't on jj-server: {status}").into()
}

/// Checks that jj-server has `commit`, `operation` and the root trees
/// `roots`, reading jj-server itself rather than what the client library
/// holds back.
async fn confirm_on_server(
    config: &JjServerConfig,
    commit: &CommitId,
    operation: Option<&OperationId>,
    roots: &[Vec<u8>],
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut backend =
        jj_server_lib::util::connect_backend_client(config.server_url.clone()).await?;
    backend
        .read_commit(jj_server_common::backend::ReadCommitRequest {
            project_id: config.effective_project_id().to_owned(),
            commit_id: commit.as_bytes().to_vec(),
        })
        .await
        .map_err(|status| not_confirmed(&format!("commit {}", commit.hex()), status))?;
    for root in roots {
        backend
            .read_tree(jj_server_common::backend::ReadTreeRequest {
                project_id: config.effective_project_id().to_owned(),
                tree_id: root.clone(),
                ..Default::default()
            })
            .await
            .map_err(|status| {
                let root = jj_lib::hex_util::encode_hex(root);
                not_confirmed(&format!("tree {root}"), status)
            })?;
    }
    if let Some(operation) = operation {
        let mut op_store =
            jj_server_lib::util::connect_op_store_client(config.server_url.clone()).await?;
        op_store
            .read_operation(jj_server_common::op_store::ReadOperationRequest {
                repo_id: config.repo_id.clone(),
                operation_id: operation.as_bytes().to_vec(),
            })
            .await
            .map_err(|status| not_confirmed(&format!("operation {}", operation.hex()), status))?;
    }
    Ok(())
}

/// What [`flush_staged_writes`] does wrong for a jj-server address
/// (`server_url`), for tests of what a bad flush leaves.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FlushFault {
    /// The flush fails, as if jj-server refused the writes.
    Fail,
    /// The flush succeeds without sending anything, as when another flush
    /// of the repository's writes in this process was refused for good and
    /// the client library dropped them.
    SendNothing,
}

/// The [`FlushFault`] of each jj-server address that has one.
#[cfg(test)]
pub(crate) static FLUSH_FAULTS: std::sync::Mutex<Vec<(String, FlushFault)>> =
    std::sync::Mutex::new(vec![]);

/// Makes the written `operation` an operation head, without a workspace
/// record.
pub fn publish_alone(repo_loader: &RepoLoader, operation: &Operation) -> Result<(), DaemonError> {
    publish_locally(repo_loader, operation, false, SERVER_CALL_TIMEOUT)
}

/// The reason [`publish_on_heads`] refuses with.
pub const HEAD_MOVED: &str = jj_daemon_api::reason::VFS_HEAD_MOVED;

/// [`publish_alone`], only if `operation` builds on every operation head:
/// otherwise another process (another mount's jj-daemon) published first,
/// and publishing this one too would make the two concurrent (and `@`
/// divergent). Refuses with [`HEAD_MOVED`] then, publishing nothing.
pub fn publish_on_heads(
    repo_loader: &RepoLoader,
    operation: &Operation,
) -> Result<(), DaemonError> {
    publish_locally(repo_loader, operation, true, SERVER_CALL_TIMEOUT)
}

/// Publishes `operation` (see [`publish_alone`] and [`publish_on_heads`]).
///
/// In jj-server, an update of the operation heads that fails may have
/// happened all the same: jj-server's client library gives it a deadline,
/// and an answer lost to that deadline, or to a broken connection, says
/// nothing about whether jj-server moved the heads. So after an error of
/// the update this reads the heads again, and an operation that is
/// published now (a head, or an ancestor of one, as another client may have
/// built on it since) is published. An error before the update was sent
/// (the check of a publish `on_heads`) is not read again: nothing was sent,
/// and that check has just asked. A retry `on_heads` of an operation that an
/// earlier attempt published is published too, without another update,
/// rather than refused as moved.
///
/// In jj-server, each read of the heads here (the check before a publish
/// `on_heads`, and the one after an error of the update) ends within
/// `timeout` ([`SERVER_CALL_TIMEOUT`], jj-daemon's deadline for a call to
/// jj-server). The update between them connects (the client library's
/// connect timeout, 10 s) and then has the library's deadline for a publish.
/// That is 30 s for an update that only moves the heads. An operation that
/// the stores' write batcher still holds is sent with the update, in one
/// request: that one has at least 60 s, and a second more for each 128 KiB
/// of it. So a publish to a jj-server that stops answering ends within
/// `timeout` if the check finds it so, and at worst within the connect
/// timeout, the library's deadline and twice `timeout`. A local store reads
/// the disk, with no deadline.
fn publish_locally(
    repo_loader: &RepoLoader,
    operation: &Operation,
    on_heads: bool,
    timeout: Duration,
) -> Result<(), DaemonError> {
    let on_server = is_on_server(repo_loader);
    // Whether the update was sent: only then can jj-server have moved the
    // heads without this learning of it.
    let sent = std::cell::Cell::new(false);
    let moved = async {
        let op_heads_store = repo_loader.op_heads_store();
        let _lock = op_heads_store.lock().await?;
        if on_heads {
            // A deadline that runs out drops only these reads, before the
            // update: nothing has changed then.
            let refused = within(on_server, timeout, async {
                let heads = op_heads_store.get_op_heads().await?;
                if heads
                    .iter()
                    .all(|head| operation.parent_ids().contains(head))
                {
                    // No head is or descends from `operation`, as each is
                    // one of its parents: it isn't published yet.
                    return Ok(None);
                }
                // Published by an earlier attempt whose answer was lost, if
                // a head is or descends from it; else another client
                // published first.
                let published = crate::vfs::flow::published(repo_loader, operation.id()).await?;
                Ok(Some(!published))
            })
            .await?;
            if let Some(moved) = refused {
                return Ok(moved);
            }
        }
        sent.set(true);
        op_heads_store
            .update_op_heads(operation.parent_ids(), operation.id())
            .await?;
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(false)
    }
    .block_on();
    let moved = match moved {
        Ok(moved) => moved,
        // A local store's I/O errors are the disk's, not jj-server's.
        Err(err) if !on_server => return Err(DaemonError::internal(err)),
        Err(_) if sent.get() && is_published_within(repo_loader, operation.id(), timeout) => false,
        Err(err) => return Err(server_error(&*err, false)),
    };
    if moved {
        return Err(DaemonError::precondition(
            HEAD_MOVED,
            "Another jj process or mount published an operation while this one was being recorded",
        ));
    }
    Ok(())
}

/// Whether `id` is published in jj-server (one of `repo_loader`'s
/// operation heads, or an ancestor of one), as read within `timeout`. False
/// if that can't be read.
fn is_published_within(repo_loader: &RepoLoader, id: &OperationId, timeout: Duration) -> bool {
    within(true, timeout, crate::vfs::flow::published(repo_loader, id))
        .block_on()
        .unwrap_or(false)
}

/// Runs `read`, a read of jj-server, within `timeout` if `on_server`; a
/// read of a local store runs as it is. A read that runs out of `timeout`
/// fails with [`NoAnswer`], which [`server_error`] and [`load_error`] take
/// for a jj-server that can't be reached; it is dropped then (an RPC that
/// the client library started for it may run on until its own end). A read
/// changes nothing; a load's merge of divergent heads, which writes, leaves
/// at most objects that no operation refers to, or heads that jj-server
/// moved, which the next load reads.
///
/// `read` runs on the caller's thread; the timer runs on jj-server's client
/// runtime, as the caller may have no Tokio runtime, and ends at `timeout`
/// whatever `read` does, or as soon as `read` ends.
pub(crate) async fn within<T>(
    on_server: bool,
    timeout: Duration,
    read: impl Future<Output = Result<T, Box<dyn std::error::Error + Send + Sync>>>,
) -> Result<T, Box<dyn std::error::Error + Send + Sync>> {
    if !on_server {
        return read.await;
    }
    // Dropping `_cancel` when `within` returns ends the timer task, which
    // would otherwise sleep out `timeout` after a fast read (dropping its
    // join handle doesn't stop it).
    let (_cancel, cancelled) = futures::channel::oneshot::channel::<()>();
    let deadline = jj_server_lib::util::run_on_tokio(async move {
        futures::future::select(std::pin::pin!(tokio::time::sleep(timeout)), cancelled).await;
        Ok(())
    });
    match futures::future::select(std::pin::pin!(read), std::pin::pin!(deadline)).await {
        futures::future::Either::Left((result, _)) => result,
        futures::future::Either::Right(_) => Err(Box::new(NoAnswer(timeout))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vfs::testutil::TestServer;

    /// An empty `op_head_ids` is an error, not "no heads": the watcher would
    /// otherwise see heads that are not R's and wake the snapshot.
    #[test]
    fn test_op_heads_of_rejects_no_heads() {
        assert!(op_heads_of(vec![]).is_err());
    }

    /// An id of another length than jj-server's is an error.
    #[test]
    fn test_op_heads_of_rejects_an_id_of_another_length() {
        let good = vec![0x11; jj_server_common::OPERATION_ID_LENGTH];
        assert!(op_heads_of(vec![good.clone(), vec![0x22; 20]]).is_err());
        assert_eq!(
            op_heads_of(vec![good.clone()]).unwrap(),
            vec![OperationId::new(good)]
        );
    }
    use crate::vfs::testutil::USER_CONFIG;
    use crate::vfs::testutil::assert_server_unavailable;
    use crate::vfs::testutil::closed_port;
    use crate::vfs::testutil::hung_server;
    use crate::vfs::testutil::settings;
    use crate::vfs::testutil::within_10s;

    /// A load from jj-server whose local index write fails (a full disk)
    /// isn't "Cannot reach jj-server": no check of jj-server fixes it, and
    /// a client mustn't retry it as transient.
    #[test]
    fn test_local_disk_error_in_a_load_is_not_server_unavailable() {
        let err =
            jj_lib::index_store::IndexStoreError::Write(Box::new(jj_lib::file_util::PathError {
                path: ".jj/repo/index/segments/x".into(),
                source: std::io::Error::new(std::io::ErrorKind::StorageFull, "No space left"),
            }));
        let daemon_err = load_error(&err, true);
        assert_ne!(
            daemon_err.reason,
            jj_daemon_api::reason::SERVER_UNAVAILABLE,
            "{daemon_err:?}"
        );
    }

    /// A load whose read jj-server's connection cut short (tonic reports an
    /// HTTP/2 reset as `CANCELLED`) is `SERVER_UNAVAILABLE`, and keeps its
    /// cause chain.
    #[test]
    fn test_reset_load_is_server_unavailable_with_its_causes() {
        let err = jj_lib::op_heads_store::OpHeadsStoreError::Read(Box::new(
            tonic_jj_server::Status::cancelled("h2 protocol error: stream reset"),
        ));
        let daemon_err = load_error(&err, true);
        assert_server_unavailable(&daemon_err);
        assert!(
            daemon_err
                .sources
                .iter()
                .any(|source| source.contains("stream reset")),
            "{daemon_err:?}"
        );
    }

    /// A claim on jj-server `address` for a new local repository's default
    /// workspace, with a 1 s deadline, and the repository's operation.
    fn claim_at(address: std::net::SocketAddr, dir: &std::path::Path) -> (Claim, Operation) {
        let (workspace, repo) = Workspace::init_simple(&settings(), dir, WorkspaceName::DEFAULT)
            .block_on()
            .unwrap();
        let claim = Claim {
            config: JjServerConfig {
                server_url: format!("http://{address}"),
                repo_id: "repo".to_owned(),
                project_id: None,
            },
            repo_loader: workspace.repo_loader().clone(),
            workspace_name: WorkspaceName::DEFAULT.to_owned(),
            user: String::new(),
            timeout: Duration::from_secs(1),
        };
        (claim, repo.operation().clone())
    }

    /// A jj-server that accepts connections and never answers: the claim
    /// fails within its deadline instead of holding the workspace's lock
    /// for good, with `SERVER_UNAVAILABLE`, which a client may retry.
    #[test]
    fn test_claim_has_a_deadline() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (claim, operation) = claim_at(hung_server(), temp_dir.path());
        let err = within_10s(move || claim.check(&operation)).unwrap_err();
        assert!(err.message.contains("didn't answer within"), "{err:?}");
        assert_server_unavailable(&err);
    }

    /// A jj-server that never answers the publish: it fails within the
    /// claim's deadline, with `SERVER_UNAVAILABLE`, as jj-server's client
    /// library reports its deadline as `DEADLINE_EXCEEDED`.
    #[test]
    fn test_claim_publish_has_a_deadline() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (claim, operation) = claim_at(hung_server(), temp_dir.path());
        let err =
            within_10s(move || claim.publish(&Checked { from: None }, &operation)).unwrap_err();
        assert_server_unavailable(&err);
    }

    /// A jj-server that refuses connections: `SERVER_UNAVAILABLE`, not an
    /// internal error.
    #[test]
    fn test_claim_without_a_server_is_unavailable() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (claim, operation) = claim_at(closed_port(), temp_dir.path());
        let err = within_10s(move || claim.check(&operation)).unwrap_err();
        assert_server_unavailable(&err);
    }

    /// An invalid `server_url` is a setting to fix, not an outage: an
    /// internal error, never retried. A name that doesn't resolve is
    /// reported as unreachable, as a lookup can fail for a while.
    #[test]
    fn test_claim_with_a_bad_address() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (mut claim, operation) = claim_at(closed_port(), temp_dir.path());
        claim.config.server_url = "not a url".to_owned();
        let err = within_10s(move || claim.check(&operation)).unwrap_err();
        assert_eq!(err.code, tonic::Code::Internal, "{err:?}");

        let temp_dir = tempfile::tempdir().unwrap();
        let (mut claim, operation) = claim_at(closed_port(), temp_dir.path());
        claim.config.server_url = "http://jj-server.invalid:1".to_owned();
        let err = within_10s(move || claim.check(&operation)).unwrap_err();
        assert_server_unavailable(&err);
    }

    /// A runtime for a test's calls to tonic and tokio.
    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    /// A TLS handshake that failed (`InvalidData` under the transport
    /// error), as on a refused certificate, isn't a lost jj-server: no retry
    /// fixes it. Here the server answers in plain text.
    #[test]
    fn test_failed_tls_handshake_is_not_a_lost_server() {
        let runtime = runtime();
        let plain = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = plain.local_addr().unwrap();
        std::thread::spawn(move || {
            use std::io::Write as _;
            if let Ok((mut stream, _)) = plain.accept() {
                stream.write_all(b"HTTP/1.1 400 Bad Request\r\n\r\n").ok();
                std::thread::sleep(Duration::from_secs(2));
            }
        });
        let handshake = runtime
            .block_on(jj_server_lib::util::connect_channel(format!(
                "https://{address}"
            )))
            .unwrap_err();
        // A plaintext peer, not a real certificate refusal: it gives the same
        // kind, a transport error with an `InvalidData` cause under it.
        let under_transport = crate::error::causes(&*handshake)
            .skip_while(|err| !err.is::<tonic_jj_server::transport::Error>())
            .skip(1)
            .any(|err| {
                err.downcast_ref::<std::io::Error>()
                    .is_some_and(|io| io.kind() == std::io::ErrorKind::InvalidData)
            });
        assert!(under_transport, "{handshake:?}");
        assert_eq!(lost_server(&*handshake), Some(false), "{handshake:?}");
    }

    /// tokio's deadline is a lost jj-server, also behind jj-lib's transparent
    /// wrapper in a load.
    #[test]
    fn test_elapsed_is_a_lost_server() {
        let runtime = runtime();
        let elapsed = || {
            // Made inside the runtime, whose timer it needs.
            runtime
                .block_on(async {
                    tokio::time::timeout(Duration::ZERO, std::future::pending::<()>()).await
                })
                .unwrap_err()
        };
        assert_eq!(lost_server(&elapsed()), Some(true));
        let wrapped = jj_lib::op_store::OpStoreError::Other(Box::new(elapsed()));
        assert_server_unavailable(&load_error(&wrapped, true));
    }

    /// Which errors mean that jj-server is unreachable: only those that say
    /// so, through their causes too.
    #[test]
    fn test_lost_server() {
        use tonic_jj_server::Status;
        let boxed = |err: Box<dyn std::error::Error + Send + Sync>| err;
        let io = std::io::Error::from;
        assert_eq!(lost_server(&Status::unavailable("down")), Some(true));
        assert_eq!(lost_server(&Status::deadline_exceeded("slow")), Some(true));
        assert_eq!(lost_server(&Status::cancelled("reset")), Some(true));
        assert_eq!(lost_server(&Status::internal("bug")), Some(false));
        assert_eq!(
            lost_server(&Status::permission_denied("token")),
            Some(false)
        );
        // A refused connection, under the transport error that reports it.
        let refused = runtime()
            .block_on(
                tonic_jj_server::transport::Endpoint::from_shared(format!(
                    "http://{}",
                    closed_port()
                ))
                .unwrap()
                .connect(),
            )
            .unwrap_err();
        assert_eq!(lost_server(&refused), Some(true), "{refused:?}");
        // With no transport error around it, an I/O error is the caller's
        // own, whatever its kind.
        for kind in [
            std::io::ErrorKind::ConnectionRefused,
            std::io::ErrorKind::StorageFull,
        ] {
            assert_eq!(lost_server(&io(kind)), Some(false), "{kind:?}");
        }
        assert_eq!(
            lost_server(&*boxed(
                "PublishOperation returned another operation".into()
            )),
            None
        );
        // A cause deeper in the chain counts.
        let op_heads = jj_lib::op_heads_store::OpHeadsStoreError::Read(boxed(Box::new(
            Status::unavailable("down"),
        )));
        assert_eq!(lost_server(&op_heads), Some(true));
        let err = server_error(&Status::internal("bug"), false);
        assert_eq!(err.code, tonic::Code::Internal);
        // An error that took the whole deadline and says nothing else, such
        // as a claim's own deadline, which it reports as text.
        assert_server_unavailable(&server_error(&*boxed("no answer".into()), true));
        // jj-server's definite answer wins over the elapsed time.
        let err = server_error(&Status::failed_precondition("outdated"), true);
        assert_eq!(err.code, tonic::Code::Internal);
        // A refused token says so, whatever the elapsed time.
        let err = server_error(&Status::permission_denied("token"), true);
        assert_eq!(err.reason, jj_daemon_api::reason::SERVER_AUTH_FAILED);
    }

    /// What [`fake_server`] does with the one ReadFile call it gets.
    #[derive(Clone, Copy, Debug)]
    enum Peer {
        /// After one message, RST_STREAM(INTERNAL_ERROR).
        Reset,
        /// After one message, the TCP connection closes, with no GOAWAY.
        Drop,
        /// After one message, trailers with `grpc-status: 13`: jj-server's
        /// answer.
        Internal,
        /// Nothing: the request is over the client's limit, and the client
        /// resets its stream.
        OversizedRequest,
        /// It speaks HTTP/1.1 only.
        Http1,
        /// Before the response headers, GOAWAY with this error code and last
        /// stream 0, which leaves the call out. In raw frames: h2's server
        /// doesn't let a test choose the last stream.
        GoAway(h2::Reason),
        /// After one message, the client's reads fail with `InvalidData`, as
        /// on a TLS record that fails its check.
        Corrupt,
    }

    /// Reads the client's preface and frames up to its HEADERS frame, when
    /// the call is in flight.
    async fn read_until_headers(tcp: &mut tokio::net::TcpStream) {
        use tokio::io::AsyncReadExt as _;
        tcp.read_exact(&mut [0; 24]).await.unwrap();
        loop {
            let mut header = [0; 9];
            tcp.read_exact(&mut header).await.unwrap();
            let length = u32::from_be_bytes([0, header[0], header[1], header[2]]);
            tcp.read_exact(&mut vec![0; length as usize]).await.unwrap();
            if header[3] == 0x1 {
                return;
            }
        }
    }

    /// A reader whose reads fail with `InvalidData` once `corrupt` is set.
    struct CorruptibleReader {
        read: tokio::net::tcp::OwnedReadHalf,
        corrupt: Arc<std::sync::atomic::AtomicBool>,
    }

    impl tokio::io::AsyncRead for CorruptibleReader {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            if self.corrupt.load(std::sync::atomic::Ordering::Relaxed) {
                return std::task::Poll::Ready(Err(std::io::ErrorKind::InvalidData.into()));
            }
            std::pin::Pin::new(&mut self.read).poll_read(cx, buf)
        }
    }

    /// Serves `conn` until `until` completes, for at most 10 s: the
    /// connection sends and receives frames only while it is polled.
    async fn serve(
        conn: &mut h2::server::Connection<tokio::net::TcpStream, tonic_jj_server::codegen::Bytes>,
        until: impl Future,
    ) {
        let either = async {
            tokio::select! {
                () = async { while conn.accept().await.is_some() {} } => {}
                _ = until => {}
            }
        };
        tokio::time::timeout(Duration::from_secs(10), either)
            .await
            .ok();
    }

    /// A fake jj-server over raw HTTP/2, which tonic's server can't break
    /// mid-stream. It waits for the returned sender before it ends the
    /// stream, which the client fires once it has read the first message.
    async fn fake_server(peer: Peer) -> (std::net::SocketAddr, tokio::sync::oneshot::Sender<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (read_tx, read_rx) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let (mut tcp, _) = listener.accept().await.unwrap();
            use tokio::io::AsyncWriteExt as _;
            match peer {
                Peer::Http1 => {
                    let reply = b"HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\n\r\n";
                    tcp.write_all(reply).await.ok();
                }
                Peer::GoAway(reason) => {
                    // An empty SETTINGS frame, then the client's HEADERS.
                    tcp.write_all(&[0, 0, 0, 0x4, 0, 0, 0, 0, 0]).await.ok();
                    read_until_headers(&mut tcp).await;
                    // GOAWAY: length 8, last stream 0, then the error code.
                    let mut go_away = vec![0, 0, 8, 0x7, 0, 0, 0, 0, 0, 0, 0, 0, 0];
                    go_away.extend(u32::from(reason).to_be_bytes());
                    tcp.write_all(&go_away).await.ok();
                }
                _ => {}
            }
            if let Peer::Http1 | Peer::GoAway(_) = peer {
                tokio::time::sleep(Duration::from_secs(10)).await;
                return;
            }
            let mut conn = h2::server::handshake(tcp).await.unwrap();
            if let Peer::OversizedRequest = peer {
                serve(&mut conn, std::future::pending::<()>()).await;
                return;
            }
            let (_request, mut respond) = conn.accept().await.unwrap().unwrap();
            let response = http::Response::builder()
                .header("content-type", "application/grpc")
                .body(())
                .unwrap();
            let mut send = respond.send_response(response, false).unwrap();
            // No compression, length 0.
            let message = tonic_jj_server::codegen::Bytes::from_static(&[0; 5]);
            send.send_data(message.clone(), false).unwrap();
            serve(&mut conn, read_rx).await;
            match peer {
                Peer::Reset => send.send_reset(h2::Reason::INTERNAL_ERROR),
                Peer::Drop => return,
                Peer::Internal => {
                    let mut trailers = http::HeaderMap::new();
                    trailers.insert("grpc-status", http::HeaderValue::from_static("13"));
                    send.send_trailers(trailers).unwrap();
                }
                // A second message, which the client reads as `InvalidData`.
                Peer::Corrupt => send.send_data(message, false).unwrap(),
                Peer::OversizedRequest | Peer::Http1 | Peer::GoAway(_) => unreachable!(),
            }
            serve(&mut conn, std::future::pending::<()>()).await;
        });
        (address, read_tx)
    }

    /// The messages read and the error of a ReadFile call to
    /// [`fake_server`], read to the end, over a direct connection (never
    /// through a jj-server-daemon of the machine) that [`Peer::Corrupt`]
    /// corrupts.
    fn read_file_error(peer: Peer) -> (usize, Box<dyn std::error::Error + Send + Sync>) {
        use jj_server_common::backend::ReadFileRequest;
        use jj_server_common::backend::backend_service_client::BackendServiceClient;
        runtime().block_on(async {
            let (address, read_tx) = fake_server(peer).await;
            let mut read_tx = Some(read_tx);
            let mut messages = 0;
            let corrupt = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let connector = tower::service_fn({
                let corrupt = Arc::clone(&corrupt);
                move |_| {
                    let corrupt = Arc::clone(&corrupt);
                    async move {
                        let tcp = tokio::net::TcpStream::connect(address).await?;
                        let (read, write) = tcp.into_split();
                        let stream = tokio::io::join(CorruptibleReader { read, corrupt }, write);
                        Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(stream))
                    }
                }
            });
            let read = async {
                let channel =
                    tonic_jj_server::transport::Endpoint::from_shared(format!("http://{address}"))?
                        .connect_with_connector(connector)
                        .await?;
                let mut client = BackendServiceClient::new(channel).max_encoding_message_size(64);
                let size = if matches!(peer, Peer::OversizedRequest) {
                    128
                } else {
                    0
                };
                let request = ReadFileRequest {
                    file_id: vec![7; size],
                    ..Default::default()
                };
                let mut stream = client.read_file(request).await?.into_inner();
                while stream.message().await?.is_some() {
                    messages += 1;
                    if let Peer::Corrupt = peer {
                        corrupt.store(true, std::sync::atomic::Ordering::Relaxed);
                    }
                    if let Some(read_tx) = read_tx.take() {
                        read_tx.send(()).ok();
                    }
                }
                Err::<(), Box<dyn std::error::Error + Send + Sync>>(
                    "the stream ended cleanly".into(),
                )
            };
            let result = tokio::time::timeout(Duration::from_secs(10), read).await;
            let err = result.expect("ReadFile hung").unwrap_err();
            (messages, err)
        })
    }

    /// A call that jj-server breaks is a lost jj-server, though tonic reports
    /// it as a sourced `INTERNAL` or `UNKNOWN`. jj-server's own answer, a
    /// reset by this side, an HTTP/1.1 peer (or a GOAWAY asking for one)
    /// and bad data are not: no retry fixes them.
    #[test]
    fn test_broken_stream_is_a_lost_server() {
        use tonic_jj_server::Code;
        let mut wrong = vec![];
        for (peer, code, sourced, messages, lost) in [
            (Peer::Reset, Code::Internal, true, 1, true),
            (Peer::Drop, Code::Unknown, true, 1, true),
            (Peer::Internal, Code::Internal, false, 1, false),
            (Peer::OversizedRequest, Code::Internal, true, 0, false),
            (Peer::Http1, Code::Unknown, true, 0, false),
            (
                Peer::GoAway(h2::Reason::INTERNAL_ERROR),
                Code::Internal,
                true,
                0,
                true,
            ),
            (
                Peer::GoAway(h2::Reason::NO_ERROR),
                Code::Internal,
                true,
                0,
                true,
            ),
            (
                Peer::GoAway(h2::Reason::HTTP_1_1_REQUIRED),
                Code::Unknown,
                true,
                0,
                false,
            ),
            (Peer::Corrupt, Code::Unknown, true, 1, false),
        ] {
            let (read, err) = read_file_error(peer);
            let status = err.downcast_ref::<tonic_jj_server::Status>();
            let kind = status.map(|s| (s.code(), std::error::Error::source(s).is_some()));
            let reply = if lost {
                (
                    tonic::Code::Unavailable,
                    jj_daemon_api::reason::SERVER_UNAVAILABLE,
                )
            } else {
                (tonic::Code::Internal, "INTERNAL")
            };
            let want = (messages, Some((code, sourced)), Some(lost), reply);
            let reply_err = server_error(&*err, false);
            let got = (
                read,
                kind,
                lost_server(&*err),
                (reply_err.code, reply_err.reason),
            );
            if got != want {
                wrong.push(format!("{peer:?}: want {want:?}, got {got:?}: {err:?}"));
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// A flush jj-server refuses for the token says so, whether the writes or
    /// the check after them was refused; any other failure says that the
    /// writes aren't there.
    #[test]
    fn test_a_refused_flush_is_an_auth_failure() {
        use tonic_jj_server::Status;
        let refused = || Status::permission_denied("read-only token");
        let write: Box<dyn std::error::Error + Send + Sync> =
            Box::new(jj_lib::backend::BackendError::Other(Box::new(refused())));
        for err in [write, not_confirmed("commit 12", refused())] {
            let err = flush_error(&*err);
            assert_eq!(err.reason, jj_daemon_api::reason::SERVER_AUTH_FAILED);
            assert_eq!(err.sources, [refused().to_string()]);
        }
        let err = flush_error(&*not_confirmed("commit 12", Status::not_found("no commit")));
        assert_eq!(err.reason, WRITES_NOT_ON_SERVER);
        assert!(
            err.message.contains("commit 12 isn't on jj-server"),
            "{err:?}"
        );
    }

    /// jj-daemon moves a jj-server workspace's record itself, with
    /// compare-and-swap. The working copy it loads for a backing workspace
    /// in jj-server must not write the record too, without one, when a
    /// checkout finishes.
    #[test]
    #[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
    fn test_server_working_copy_does_not_write_the_record() {
        let server = TestServer::start();
        let temp_dir = tempfile::tempdir().unwrap();
        std::fs::write(temp_dir.path().join("config.toml"), USER_CONFIG).unwrap();
        server.init(temp_dir.path(), "backing", "default");
        let workspace = jj_lib::default_backend_factories::default_workspace_loader_factory()
            .create(&temp_dir.path().join("backing"))
            .unwrap()
            .load(&settings(), &store_factories(), &working_copy_factories())
            .unwrap();
        assert_ne!(workspace.working_copy().name(), JjServerWorkingCopy::name());
    }

    /// Another client publishes and moves the record between this one's check
    /// and its publish: the publish is refused, and its operation is not an
    /// operation head.
    #[test]
    #[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
    fn test_server_record_moved_after_the_check_publishes_nothing() {
        use jj_lib::repo::Repo as _;

        let server = TestServer::start();
        let temp_dir = tempfile::tempdir().unwrap();
        std::fs::write(temp_dir.path().join("config.toml"), USER_CONFIG).unwrap();
        server.init(temp_dir.path(), "backing", "default");
        let workspace = jj_lib::default_backend_factories::default_workspace_loader_factory()
            .create(&temp_dir.path().join("backing"))
            .unwrap()
            .load(&settings(), &store_factories(), &working_copy_factories())
            .unwrap();
        let repo = workspace
            .repo_loader()
            .load_at_head(Some(WorkspaceName::DEFAULT))
            .block_on()
            .unwrap();
        let claim = Claim::of(&workspace, &settings()).unwrap().unwrap();
        // An operation that moves `@` to a new commit.
        let write = |description: &str| {
            let mut tx = repo.start_transaction();
            let store = repo.store().clone();
            let commit = tx
                .repo_mut()
                .new_commit(
                    vec![store.root_commit_id().clone()],
                    store.empty_merged_tree(),
                )
                .set_description(description)
                .write()
                .block_on()
                .unwrap();
            tx.repo_mut()
                .set_wc_commit(WorkspaceName::DEFAULT.to_owned(), commit.id().clone())
                .unwrap();
            tx.write(description)
                .block_on()
                .unwrap()
                .leave_unpublished()
        };
        let ours = write("ours");
        let theirs = write("theirs");

        // Counted for the process: other tests may claim too.
        let before = crate::stats::tests::process_stats();
        let checked = claim.check(ours.operation()).unwrap();
        let their_check = claim.check(theirs.operation()).unwrap();
        claim.publish(&their_check, theirs.operation()).unwrap();
        let err = claim.publish(&checked, ours.operation()).unwrap_err();
        assert_eq!(err.reason, WORKSPACE_MOVED_ON_SERVER, "{err:?}");

        let heads = workspace
            .repo_loader()
            .op_heads_store()
            .get_op_heads()
            .block_on()
            .unwrap();
        assert!(heads.contains(theirs.op_id()), "{heads:?}");
        assert!(!heads.contains(ours.op_id()), "{heads:?}");
        // Checking again shows the record at their operation, which ours
        // doesn't build on.
        let err = claim.check(ours.operation()).unwrap_err();
        assert_eq!(err.reason, WORKSPACE_MOVED_ON_SERVER, "{err:?}");
        let after = crate::stats::tests::process_stats();
        for outcome in ["published", "moved_at_publish", "moved_at_check"] {
            let delta = after.publishes[outcome] - before.publishes[outcome];
            assert!(delta >= 1, "{outcome}: {after:?}");
        }
        assert!(after.ancestry_checks - before.ancestry_checks >= 1);
        assert!(after.ancestry_operations_read - before.ancestry_operations_read >= 1);
    }

    /// A publish whose answer was lost is retried after another client built on
    /// it and moved the record on: the operation is published, so the retry
    /// succeeds rather than reporting the record as moved.
    #[test]
    #[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
    fn test_server_retry_after_the_record_moved_on_is_published() {
        use jj_lib::repo::Repo as _;

        let server = TestServer::start();
        let temp_dir = tempfile::tempdir().unwrap();
        std::fs::write(temp_dir.path().join("config.toml"), USER_CONFIG).unwrap();
        server.init(temp_dir.path(), "backing", "default");
        let workspace = jj_lib::default_backend_factories::default_workspace_loader_factory()
            .create(&temp_dir.path().join("backing"))
            .unwrap()
            .load(&settings(), &store_factories(), &working_copy_factories())
            .unwrap();
        let claim = Claim::of(&workspace, &settings()).unwrap().unwrap();
        // An operation on `parent` that moves `@` to a new commit.
        let write = |parent: &Operation, description: &str| {
            let repo = workspace.repo_loader().load_at(parent).block_on().unwrap();
            let mut tx = repo.start_transaction();
            let store = repo.store().clone();
            let commit = tx
                .repo_mut()
                .new_commit(
                    vec![store.root_commit_id().clone()],
                    store.empty_merged_tree(),
                )
                .set_description(description)
                .write()
                .block_on()
                .unwrap();
            tx.repo_mut()
                .set_wc_commit(WorkspaceName::DEFAULT.to_owned(), commit.id().clone())
                .unwrap();
            tx.write(description)
                .block_on()
                .unwrap()
                .leave_unpublished()
        };
        let head = workspace
            .repo_loader()
            .load_at_head(Some(WorkspaceName::DEFAULT))
            .block_on()
            .unwrap();
        let ours = write(head.operation(), "ours");
        let checked = claim.check(ours.operation()).unwrap();
        claim.publish(&checked, ours.operation()).unwrap();
        let theirs = write(ours.operation(), "theirs");
        let their_check = claim.check(theirs.operation()).unwrap();
        claim.publish(&their_check, theirs.operation()).unwrap();
        // The retry of ours, with the check it was made with.
        claim.publish(&checked, ours.operation()).unwrap();
    }

    /// What [`ServerOpHeads`] does with an update of the operation heads.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Update {
        /// Moves the heads.
        Apply,
        /// Moves the heads, then fails: the answer was lost.
        LoseAnswer,
        /// Fails, moving nothing.
        Refuse,
    }

    /// A local operation-heads store that jj-daemon takes for jj-server's,
    /// whose updates do as `update` says, and whose reads after the first
    /// update never answer with `hang_reads`.
    #[derive(Debug)]
    struct ServerOpHeads {
        inner: Arc<dyn jj_lib::op_heads_store::OpHeadsStore>,
        update: Update,
        hang_reads: bool,
        updates: std::sync::atomic::AtomicUsize,
        /// An operation that another client publishes on the new head right
        /// after an update that moves the heads, once.
        built_on: std::sync::Mutex<Option<OperationId>>,
    }

    #[async_trait::async_trait]
    impl jj_lib::op_heads_store::OpHeadsStore for ServerOpHeads {
        fn name(&self) -> &str {
            JJ_SERVER
        }

        async fn update_op_heads(
            &self,
            old_ids: &[OperationId],
            new_id: &OperationId,
        ) -> Result<(), jj_lib::op_heads_store::OpHeadsStoreError> {
            self.updates
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if self.update != Update::Refuse {
                self.inner.update_op_heads(old_ids, new_id).await?;
                let child = self.built_on.lock().unwrap().take();
                if let Some(child) = child {
                    self.inner
                        .update_op_heads(std::slice::from_ref(new_id), &child)
                        .await?;
                }
            }
            if self.update == Update::Apply {
                return Ok(());
            }
            Err(jj_lib::op_heads_store::OpHeadsStoreError::Write {
                new_op_id: new_id.clone(),
                source: Box::new(tonic_jj_server::Status::deadline_exceeded(
                    "the publish didn't finish within 30s",
                )),
            })
        }

        async fn get_op_heads(
            &self,
        ) -> Result<Vec<OperationId>, jj_lib::op_heads_store::OpHeadsStoreError> {
            if self.hang_reads && self.updates.load(std::sync::atomic::Ordering::SeqCst) > 0 {
                std::future::pending::<()>().await;
            }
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

    /// A new local repository whose operation heads are a [`ServerOpHeads`]
    /// that does `update`, and an operation written on its head but not
    /// published.
    fn unpublished_on(
        dir: &std::path::Path,
        update: Update,
        hang_reads: bool,
    ) -> (RepoLoader, Arc<ServerOpHeads>, Operation) {
        unpublished_with(dir, |inner| {
            Arc::new(ServerOpHeads {
                inner,
                update,
                hang_reads,
                updates: Default::default(),
                built_on: Default::default(),
            })
        })
    }

    /// A new local repository whose operation heads are `op_heads` of its
    /// local ones, and an operation written on its head but not published.
    fn unpublished_with<H: jj_lib::op_heads_store::OpHeadsStore + 'static>(
        dir: &std::path::Path,
        op_heads: impl FnOnce(Arc<dyn jj_lib::op_heads_store::OpHeadsStore>) -> Arc<H>,
    ) -> (RepoLoader, Arc<H>, Operation) {
        unpublished_with_stores(dir, op_heads, |op_store| op_store)
    }

    /// An operation store, as a repository loader holds it.
    type OpStoreRef = Arc<dyn jj_lib::op_store::OpStore>;

    /// [`unpublished_with`], with `op_store` of the local operation store
    /// as the loader's.
    fn unpublished_with_stores<H: jj_lib::op_heads_store::OpHeadsStore + 'static>(
        dir: &std::path::Path,
        op_heads: impl FnOnce(Arc<dyn jj_lib::op_heads_store::OpHeadsStore>) -> Arc<H>,
        op_store: impl FnOnce(OpStoreRef) -> OpStoreRef,
    ) -> (RepoLoader, Arc<H>, Operation) {
        let (workspace, repo) = Workspace::init_simple(&settings(), dir, WorkspaceName::DEFAULT)
            .block_on()
            .unwrap();
        let loader = workspace.repo_loader();
        let op_heads = op_heads(loader.op_heads_store().clone());
        let loader = RepoLoader::new(
            loader.settings().clone(),
            loader.store().clone(),
            loader.workspace_store().clone(),
            op_store(loader.op_store().clone()),
            op_heads.clone(),
            loader.index_store().clone(),
            loader.submodule_store().clone(),
        );
        let written = repo
            .start_transaction()
            .write("unpublished")
            .block_on()
            .unwrap()
            .leave_unpublished();
        (loader, op_heads, written.operation().clone())
    }

    /// An operation that another client wrote on `operation`, unpublished.
    fn child_of(loader: &RepoLoader, operation: &Operation) -> OperationId {
        let mut child = operation.store_operation().clone();
        child.parents = vec![operation.id().clone()];
        child.metadata.description = "another client".to_owned();
        loader
            .op_store()
            .write_operation(&child)
            .block_on()
            .unwrap()
    }

    fn heads(loader: &RepoLoader) -> Vec<OperationId> {
        loader.op_heads_store().get_op_heads().block_on().unwrap()
    }

    /// The update moved the heads, but its answer was lost: the operation
    /// is published, with or without a check of the heads first.
    #[test]
    fn test_publish_whose_answer_was_lost_is_published() {
        for on_heads in [false, true] {
            let temp_dir = tempfile::tempdir().unwrap();
            let (loader, _, operation) = unpublished_on(temp_dir.path(), Update::LoseAnswer, false);
            publish_locally(&loader, &operation, on_heads, SERVER_CALL_TIMEOUT).unwrap();
            assert_eq!(heads(&loader), vec![operation.id().clone()]);
        }
    }

    /// The update moved the heads, another client built on the operation,
    /// and then the update's answer was lost: the operation is published, as
    /// an ancestor of the head, with or without a check of the heads first.
    #[test]
    fn test_publish_whose_answer_was_lost_after_a_child_is_published() {
        for on_heads in [false, true] {
            let temp_dir = tempfile::tempdir().unwrap();
            let (loader, op_heads, operation) =
                unpublished_on(temp_dir.path(), Update::LoseAnswer, false);
            let child = child_of(&loader, &operation);
            *op_heads.built_on.lock().unwrap() = Some(child.clone());
            publish_locally(&loader, &operation, on_heads, SERVER_CALL_TIMEOUT).unwrap();
            assert_eq!(heads(&loader), vec![child]);
        }
    }

    /// A maker of an error of a call to jj-server.
    type MakeError = fn() -> Box<dyn std::error::Error + Send + Sync>;

    /// Asserts that `err` is `SERVER_UNAVAILABLE` if `unavailable`, else
    /// `INTERNAL`.
    fn assert_classified(err: &DaemonError, unavailable: bool) {
        if unavailable {
            assert_server_unavailable(err);
        } else {
            assert_eq!(err.code, tonic::Code::Internal, "{err:?}");
            assert_eq!(err.reason, "INTERNAL", "{err:?}");
        }
    }

    /// An error of a read from jj-server whose connection was reset (tonic
    /// reports an HTTP/2 reset as `CANCELLED`).
    fn reset() -> Box<dyn std::error::Error + Send + Sync> {
        Box::new(tonic_jj_server::Status::cancelled(
            "h2 protocol error: stream reset",
        ))
    }

    /// An I/O error of the local disk, with no transport error around it.
    fn disk_full() -> Box<dyn std::error::Error + Send + Sync> {
        Box::new(std::io::Error::new(
            std::io::ErrorKind::StorageFull,
            "No space left on device",
        ))
    }

    /// A local operation-heads store that jj-daemon takes for jj-server's,
    /// whose updates fail with `error`, and whose reads answer `heads` if
    /// set, else fail with `error`. It counts the updates.
    #[derive(Debug)]
    struct BrokenServerOpHeads {
        inner: Arc<dyn jj_lib::op_heads_store::OpHeadsStore>,
        error: MakeError,
        heads: Option<Vec<OperationId>>,
        updates: std::sync::atomic::AtomicUsize,
    }

    impl BrokenServerOpHeads {
        fn new(
            inner: Arc<dyn jj_lib::op_heads_store::OpHeadsStore>,
            error: MakeError,
            heads: Option<Vec<OperationId>>,
        ) -> Arc<Self> {
            Arc::new(Self {
                inner,
                error,
                heads,
                updates: Default::default(),
            })
        }
    }

    #[async_trait::async_trait]
    impl jj_lib::op_heads_store::OpHeadsStore for BrokenServerOpHeads {
        fn name(&self) -> &str {
            JJ_SERVER
        }

        async fn update_op_heads(
            &self,
            _old_ids: &[OperationId],
            new_id: &OperationId,
        ) -> Result<(), jj_lib::op_heads_store::OpHeadsStoreError> {
            self.updates
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Err(jj_lib::op_heads_store::OpHeadsStoreError::Write {
                new_op_id: new_id.clone(),
                source: (self.error)(),
            })
        }

        async fn get_op_heads(
            &self,
        ) -> Result<Vec<OperationId>, jj_lib::op_heads_store::OpHeadsStoreError> {
            if let Some(heads) = &self.heads {
                return Ok(heads.clone());
            }
            Err(jj_lib::op_heads_store::OpHeadsStoreError::Read((self
                .error)(
            )))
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

    /// A publish, and the read of the heads before a publish on them, whose
    /// connection jj-server reset are `SERVER_UNAVAILABLE`, as a load is; a
    /// local I/O error is not, as in a load.
    #[test]
    fn test_publish_classifies_errors_as_a_load_does() {
        for on_heads in [false, true] {
            for (error, unavailable) in [(reset as MakeError, true), (disk_full, false)] {
                let temp_dir = tempfile::tempdir().unwrap();
                let (loader, _, operation) = unpublished_with(temp_dir.path(), |inner| {
                    BrokenServerOpHeads::new(inner, error, None)
                });
                let err = within_10s(move || {
                    publish_locally(&loader, &operation, on_heads, SERVER_CALL_TIMEOUT)
                })
                .unwrap_err();
                assert_classified(&err, unavailable);
            }
        }
    }

    /// The local operation store, except that a read of the operation
    /// `fails` fails with `error` behind jj-lib's transparent
    /// `OpStoreError::Other`, and is counted.
    #[derive(Debug)]
    struct BrokenOps {
        inner: Arc<dyn jj_lib::op_store::OpStore>,
        fails: OperationId,
        error: MakeError,
        failed: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl jj_lib::op_store::OpStore for BrokenOps {
        fn name(&self) -> &str {
            self.inner.name()
        }

        fn root_operation_id(&self) -> &OperationId {
            self.inner.root_operation_id()
        }

        async fn read_view(
            &self,
            id: &jj_lib::op_store::ViewId,
        ) -> jj_lib::op_store::OpStoreResult<jj_lib::op_store::View> {
            self.inner.read_view(id).await
        }

        async fn write_view(
            &self,
            contents: &jj_lib::op_store::View,
        ) -> jj_lib::op_store::OpStoreResult<jj_lib::op_store::ViewId> {
            self.inner.write_view(contents).await
        }

        async fn read_operation(
            &self,
            id: &OperationId,
        ) -> jj_lib::op_store::OpStoreResult<jj_lib::op_store::Operation> {
            if *id == self.fails {
                self.failed
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                return Err(jj_lib::op_store::OpStoreError::Other((self.error)()));
            }
            self.inner.read_operation(id).await
        }

        async fn write_operation(
            &self,
            contents: &jj_lib::op_store::Operation,
        ) -> jj_lib::op_store::OpStoreResult<OperationId> {
            self.inner.write_operation(contents).await
        }

        async fn resolve_operation_id_prefix(
            &self,
            prefix: &jj_lib::object_id::HexPrefix,
        ) -> jj_lib::op_store::OpStoreResult<jj_lib::object_id::PrefixResolution<OperationId>>
        {
            self.inner.resolve_operation_id_prefix(prefix).await
        }

        async fn gc(
            &self,
            head_ids: &[OperationId],
            keep_newer: std::time::SystemTime,
        ) -> jj_lib::op_store::OpStoreResult<()> {
            self.inner.gc(head_ids, keep_newer).await
        }
    }

    /// Before a publish on the heads, both reads of the heads answer a head
    /// that isn't a parent (another client published first, or an earlier
    /// attempt did), so the check loads that head to learn whether it
    /// descends from the operation. That load failing on a status behind
    /// jj-lib's transparent `OpStoreError::Other` is classified as a load's,
    /// and nothing is sent.
    #[test]
    fn test_publish_on_heads_classifies_the_published_check_as_a_load_does() {
        let other_head = OperationId::new(vec![7; 64]);
        for (error, unavailable) in [(reset as MakeError, true), (disk_full, false)] {
            let temp_dir = tempfile::tempdir().unwrap();
            let failed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let (loader, op_heads, operation) = unpublished_with_stores(
                temp_dir.path(),
                |inner| BrokenServerOpHeads::new(inner, error, Some(vec![other_head.clone()])),
                |inner| {
                    Arc::new(BrokenOps {
                        inner,
                        fails: other_head.clone(),
                        error,
                        failed: failed.clone(),
                    })
                },
            );
            let err =
                within_10s(move || publish_locally(&loader, &operation, true, SERVER_CALL_TIMEOUT))
                    .unwrap_err();
            assert_classified(&err, unavailable);
            assert_eq!(failed.load(std::sync::atomic::Ordering::SeqCst), 1);
            assert_eq!(
                op_heads.updates.load(std::sync::atomic::Ordering::SeqCst),
                0
            );
        }
    }

    /// A pending checkout's operation, published alone at attach, is read
    /// again first: that read classifies its error as a load does.
    #[test]
    fn test_publish_written_operation_classifies_the_reread_as_a_load_does() {
        for (error, unavailable) in [(reset as MakeError, true), (disk_full, false)] {
            let temp_dir = tempfile::tempdir().unwrap();
            let (local, _, operation) = unpublished_with(temp_dir.path(), |inner| {
                Arc::new(crate::vfs::testutil::SlowServerOpHeads {
                    inner,
                    delay: Duration::ZERO,
                })
            });
            let failed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let loader = RepoLoader::new(
                local.settings().clone(),
                local.store().clone(),
                local.workspace_store().clone(),
                Arc::new(BrokenOps {
                    inner: local.op_store().clone(),
                    fails: operation.id().clone(),
                    error,
                    failed: failed.clone(),
                }),
                local.op_heads_store().clone(),
                local.index_store().clone(),
                local.submodule_store().clone(),
            );
            let err = crate::publish::publish_written_operation(&loader, operation.id(), None)
                .unwrap_err();
            assert_classified(&err, unavailable);
            assert_eq!(failed.load(std::sync::atomic::Ordering::SeqCst), 1);
        }
    }

    /// A claim's call that jj-server reset is `SERVER_UNAVAILABLE`, one it
    /// refuses for the token `SERVER_AUTH_FAILED`, and a local I/O error
    /// `INTERNAL`, all well within the claim's deadline.
    #[test]
    fn test_claim_call_classifies_errors_as_a_load_does() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (claim, _) = claim_at(closed_port(), temp_dir.path());
        let fail = |error: MakeError| {
            claim
                .call(async move { Err::<(), _>(error()) })
                .unwrap_err()
        };
        assert_classified(&fail(reset), true);
        assert_classified(&fail(disk_full), false);
        fn unauthenticated() -> Box<dyn std::error::Error + Send + Sync> {
            Box::new(tonic_jj_server::Status::unauthenticated("no token"))
        }
        let err = fail(unauthenticated);
        assert_eq!(err.code, tonic::Code::Unauthenticated, "{err:?}");
        assert_eq!(err.reason, jj_daemon_api::reason::SERVER_AUTH_FAILED);
    }

    /// A claim's and a publish's errors are classified as a load's (see the
    /// tests of `load_error` above): a reset, and a status behind jj-lib's
    /// transparent `OpStoreError::Other`, are `SERVER_UNAVAILABLE`; a local
    /// I/O error is not.
    #[test]
    fn test_server_error_classifies_as_a_load_error() {
        let cases: [(Box<dyn std::error::Error + Send + Sync>, bool); 3] = [
            (
                Box::new(jj_lib::op_heads_store::OpHeadsStoreError::Read(reset())),
                true,
            ),
            (
                Box::new(jj_lib::op_store::OpStoreError::Other(Box::new(
                    tonic_jj_server::Status::unavailable("jj-server restarts"),
                ))),
                true,
            ),
            (
                Box::new(jj_lib::op_heads_store::OpHeadsStoreError::Read(disk_full())),
                false,
            ),
        ];
        for (err, unavailable) in cases {
            assert_classified(&server_error(&*err, false), unavailable);
        }
    }

    /// The update failed and moved nothing: `SERVER_UNAVAILABLE`, which a
    /// client may retry.
    #[test]
    fn test_publish_that_failed_is_unavailable() {
        for on_heads in [false, true] {
            let temp_dir = tempfile::tempdir().unwrap();
            let (loader, _, operation) = unpublished_on(temp_dir.path(), Update::Refuse, false);
            let err =
                publish_locally(&loader, &operation, on_heads, SERVER_CALL_TIMEOUT).unwrap_err();
            assert_server_unavailable(&err);
            assert_eq!(heads(&loader), operation.parent_ids());
        }
    }

    /// The update failed, and jj-server doesn't answer the read of the heads
    /// after it either: the publish still ends, within the read's deadline.
    #[test]
    fn test_publish_reads_the_heads_within_a_deadline() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (loader, _, operation) = unpublished_on(temp_dir.path(), Update::Refuse, true);
        let err = within_10s(move || {
            publish_locally(&loader, &operation, false, Duration::from_millis(200))
        })
        .unwrap_err();
        assert_server_unavailable(&err);
    }

    /// A retry of an operation that an earlier attempt published, and that
    /// another client has built on since: published, not refused as moved,
    /// and without another update.
    #[test]
    fn test_publish_on_heads_again_after_a_child_is_published() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (loader, op_heads, operation) = unpublished_on(temp_dir.path(), Update::Apply, false);
        let child = child_of(&loader, &operation);
        *op_heads.built_on.lock().unwrap() = Some(child.clone());
        publish_on_heads(&loader, &operation).unwrap();
        publish_on_heads(&loader, &operation).unwrap();
        assert_eq!(
            op_heads.updates.load(std::sync::atomic::Ordering::SeqCst),
            1
        );
        assert_eq!(heads(&loader), vec![child]);
    }

    /// A jj-server that never answers the read of the heads before a publish
    /// on them: the publish ends within the deadline of that read, with
    /// `SERVER_UNAVAILABLE`. Nothing was sent, so the heads are not read a
    /// second time, which would take as long again.
    #[test]
    fn test_publish_on_heads_reads_the_heads_within_a_deadline() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (loader, _, operation) = unpublished_with(temp_dir.path(), |_| {
            Arc::new(JjServerOpHeadsStore::new(
                "repo".to_owned(),
                format!("http://{}", hung_server()),
            ))
        });
        let timeout = Duration::from_secs(2);
        let started = std::time::Instant::now();
        let err =
            within_10s(move || publish_locally(&loader, &operation, true, timeout)).unwrap_err();
        let took = started.elapsed();
        assert_server_unavailable(&err);
        assert!(took >= timeout, "{took:?}");
        assert!(took < timeout * 7 / 4, "a second read: {took:?}");
    }

    /// A retry of an operation that an earlier attempt published: published,
    /// not refused as moved, and without another update.
    #[test]
    fn test_publish_on_heads_again_is_published() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (loader, op_heads, operation) = unpublished_on(temp_dir.path(), Update::Apply, false);
        publish_on_heads(&loader, &operation).unwrap();
        publish_on_heads(&loader, &operation).unwrap();
        assert_eq!(
            op_heads.updates.load(std::sync::atomic::Ordering::SeqCst),
            1
        );
        assert_eq!(heads(&loader), vec![operation.id().clone()]);
    }
}
