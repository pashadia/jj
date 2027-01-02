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
use jj_lib::op_heads_store::OpHeadsStore;
use jj_lib::op_heads_store::OpHeadsStoreError;
use jj_lib::op_heads_store::OpHeadsStoreLock;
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
/// `UNAVAILABLE`) when jj-server couldn't be reached (see [`unreachable`]),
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
    if !unreachable(err).unwrap_or(timed_out) {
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

/// Whether the first cause of `err` (itself included) that says anything
/// says that jj-server couldn't be reached, the connection broke, or a
/// deadline passed. `None` if no cause says: plain text, such as the
/// client library's own deadline.
///
/// * A status `UNAVAILABLE` or `DEADLINE_EXCEEDED` says yes; any other
///   status is jj-server's definite answer, and says no.
/// * An I/O error (refused or reset connection, connect timeout, failed
///   name lookup) says yes, except `InvalidData` and `InvalidInput`: a TLS
///   handshake that failed on the certificate, or a bad address, which no
///   retry fixes.
/// * A deadline (`Elapsed`, [`NoAnswer`]) says yes.
/// * A transport error by itself says nothing: an invalid `server_url` is
///   one too. Its I/O cause, if any, decides.
///
/// jj-server's client library uses its own tonic, whose types these are.
fn unreachable(err: &(dyn std::error::Error + 'static)) -> Option<bool> {
    std::iter::successors(Some(err), |&err| err.source()).find_map(|err| {
        if let Some(status) = err.downcast_ref::<tonic_jj_server::Status>() {
            return Some(matches!(
                status.code(),
                tonic_jj_server::Code::Unavailable | tonic_jj_server::Code::DeadlineExceeded
            ));
        }
        if let Some(io) = err.downcast_ref::<std::io::Error>() {
            return Some(retry_may_fix(io));
        }
        (err.is::<tokio::time::error::Elapsed>() || err.is::<NoAnswer>()).then_some(true)
    })
}

/// Whether `err`, from a read of jj-server, says that jj-server couldn't be
/// reached or didn't answer. As [`unreachable`], except that a status
/// `CANCELLED` (tonic's HTTP/2 reset) says yes too, and an I/O error says yes
/// only under a transport error: the reader's own, such as the index's on a
/// full disk, says no. Nothing that says means no.
fn lost_server(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut transport = false;
    // Through jj-lib's transparent wrappers, whose `source()` skips the
    // status of a failed operation or commit read.
    for err in crate::error::causes(err) {
        if let Some(status) = err.downcast_ref::<tonic_jj_server::Status>() {
            return matches!(
                status.code(),
                tonic_jj_server::Code::Unavailable
                    | tonic_jj_server::Code::DeadlineExceeded
                    | tonic_jj_server::Code::Cancelled
            );
        }
        if err.is::<NoAnswer>() {
            return true;
        }
        if let Some(io) = err.downcast_ref::<std::io::Error>() {
            return transport && retry_may_fix(io);
        }
        transport |= err.is::<tonic_jj_server::transport::Error>();
    }
    false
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

/// One read of the operation heads of `repo_id` in the jj-server at
/// `server_url`, before a join writes anything (the join's own reads have
/// no deadline): a jj-server that doesn't answer within `timeout` gives
/// `SERVER_UNAVAILABLE`, an unknown repository jj-server's error.
pub(crate) fn check_repo(
    server_url: &str,
    repo_id: &str,
    timeout: Duration,
) -> Result<(), DaemonError> {
    let config = JjServerConfig {
        server_url: server_url.to_owned(),
        repo_id: repo_id.to_owned(),
        project_id: None,
    };
    read_op_heads(&config, timeout)
        .map(drop)
        .map_err(|err| check_error(&*err, repo_id))
}

/// [`check_repo`]'s error for `err`: NOT_FOUND for a repository jj-server
/// doesn't have, else [`load_error`]'s. jj-server's answer shows as its code
/// and message only: tonic's `Display` adds the response's metadata and
/// details.
fn check_error(err: &(dyn std::error::Error + 'static), repo_id: &str) -> DaemonError {
    let Some(status) =
        crate::error::causes(err).find_map(|err| err.downcast_ref::<tonic_jj_server::Status>())
    else {
        return load_error(err, true);
    };
    let answer = format!("{:?}: {}", status.code(), status.message());
    if status.code() == tonic_jj_server::Code::NotFound {
        return DaemonError::not_found(
            "NOT_FOUND",
            format!("jj-server has no repository {repo_id}: {answer}"),
        );
    }
    let full = status.to_string();
    let mut daemon_err = load_error(err, true);
    for text in std::iter::once(&mut daemon_err.message).chain(&mut daemon_err.sources) {
        *text = text.replace(&full, &answer);
    }
    daemon_err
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
    (on_server && lost_server(err)).then(|| DaemonError {
        sources: crate::error::source_strings(err),
        ..unavailable_error(err)
    })
}

/// The error of a repository load: [`unavailable`]'s, else
/// [`DaemonError::from_store_error`].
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
            .map_err(|_| NoAnswer(timeout))?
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
    within_until(
        on_server,
        std::time::Instant::now() + timeout,
        timeout,
        read,
    )
    .await
}

/// As [`within`], until `deadline`, failing with [`NoAnswer`] naming
/// `timeout`. A read that would start at or after `deadline` isn't started.
async fn within_until<T>(
    on_server: bool,
    deadline: std::time::Instant,
    timeout: Duration,
    read: impl Future<Output = Result<T, Box<dyn std::error::Error + Send + Sync>>>,
) -> Result<T, Box<dyn std::error::Error + Send + Sync>> {
    if !on_server {
        return read.await;
    }
    if std::time::Instant::now() >= deadline {
        return Err(Box::new(NoAnswer(timeout)));
    }
    // Dropping `_cancel` when `within` returns ends the timer task, which
    // would otherwise sleep out `timeout` after a fast read (dropping its
    // join handle doesn't stop it).
    let (_cancel, cancelled) = futures::channel::oneshot::channel::<()>();
    let timer = jj_server_lib::util::run_on_tokio(async move {
        let sleep = tokio::time::sleep_until(deadline.into());
        futures::future::select(std::pin::pin!(sleep), cancelled).await;
        Ok(())
    });
    match futures::future::select(std::pin::pin!(read), std::pin::pin!(timer)).await {
        futures::future::Either::Left((result, _)) => result,
        futures::future::Either::Right(_) => Err(Box::new(NoAnswer(timeout))),
    }
}

/// `loader`, whose reads of the operation heads from jj-server (before and
/// after a load takes the heads lock) end by `deadline` with [`NoAnswer`].
/// A merge and its publish keep their own bounds. A loader of a local
/// repository is returned as it is.
pub(crate) fn heads_read_by(loader: &RepoLoader, deadline: std::time::Instant) -> RepoLoader {
    if !is_on_server(loader) {
        return loader.clone();
    }
    let inner = loader.op_heads_store().clone();
    with_op_heads_store(loader, Arc::new(HeadsReadBy { inner, deadline }))
}

/// `loader` with `op_heads` as its operation-heads store.
pub(crate) fn with_op_heads_store(
    loader: &RepoLoader,
    op_heads: Arc<dyn OpHeadsStore>,
) -> RepoLoader {
    RepoLoader::new(
        loader.settings().clone(),
        loader.store().clone(),
        loader.workspace_store().clone(),
        loader.op_store().clone(),
        op_heads,
        loader.index_store().clone(),
        loader.submodule_store().clone(),
    )
}

/// The operation-heads store of [`heads_read_by`].
#[derive(Debug)]
struct HeadsReadBy {
    inner: Arc<dyn OpHeadsStore>,
    deadline: std::time::Instant,
}

#[async_trait::async_trait]
impl OpHeadsStore for HeadsReadBy {
    fn name(&self) -> &str {
        self.inner.name()
    }

    async fn update_op_heads(
        &self,
        old_ids: &[OperationId],
        new_id: &OperationId,
    ) -> Result<(), OpHeadsStoreError> {
        self.inner.update_op_heads(old_ids, new_id).await
    }

    async fn get_op_heads(&self) -> Result<Vec<OperationId>, OpHeadsStoreError> {
        let timeout = self
            .deadline
            .saturating_duration_since(std::time::Instant::now());
        within_until(true, self.deadline, timeout, async {
            Ok(self.inner.get_op_heads().await)
        })
        .await
        .map_err(OpHeadsStoreError::Read)?
    }

    async fn lock(&self) -> Result<Box<dyn OpHeadsStoreLock + '_>, OpHeadsStoreError> {
        self.inner.lock().await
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

    /// Joining a repository in a jj-server where nothing listens fails with
    /// `SERVER_UNAVAILABLE`, and leaves no `.jj` behind.
    #[test]
    fn test_join_of_an_unreachable_server_is_unavailable() {
        let temp_dir = tempfile::tempdir().unwrap();
        let backing = temp_dir.path().to_owned();
        let url = format!("http://{}", closed_port());
        let err = within_10s(move || {
            crate::vfs::join_backing(&backing, &url, "repo", "default", Duration::from_secs(1))
                .map_err(|err| *err.downcast::<DaemonError>().unwrap())
        })
        .unwrap_err();
        assert_server_unavailable(&err);
        assert!(!temp_dir.path().join(".jj").exists());
    }

    /// Joining a repository in a jj-server that takes the heads read and
    /// never answers (as during its restart) creates no `.jj` while it
    /// waits, and fails within its deadline with `SERVER_UNAVAILABLE`.
    #[test]
    fn test_join_of_a_stalled_server_waits_before_it_writes() {
        const REPO: &str = "stalled-repo";
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        // Signals once the request's body, which holds the repository id,
        // has arrived; never answers.
        let (received, request) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            use std::io::Read as _;
            let (mut stream, _) = listener.accept().unwrap();
            let mut seen = vec![];
            let mut buf = [0; 4096];
            while let Ok(n @ 1..) = stream.read(&mut buf) {
                seen.extend_from_slice(&buf[..n]);
                if seen.windows(REPO.len()).any(|w| w == REPO.as_bytes()) {
                    received.send(()).ok();
                    seen.clear();
                }
            }
        });
        let temp_dir = tempfile::tempdir().unwrap();
        let backing = temp_dir.path().to_owned();
        let (done, outcome) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let joined =
                crate::vfs::join_backing(&backing, &url, REPO, "default", Duration::from_secs(2));
            done.send(joined.map_err(|err| *err.downcast::<DaemonError>().unwrap()))
        });
        request
            .recv_timeout(Duration::from_secs(10))
            .expect("jj-server gets the heads read");
        assert!(!temp_dir.path().join(".jj").exists());
        let err = outcome
            .recv_timeout(Duration::from_secs(10))
            .expect("still waiting for jj-server")
            .unwrap_err();
        assert_server_unavailable(&err);
        assert!(!temp_dir.path().join(".jj").exists());
    }

    /// jj-server's answer to the check shows as its code and message, not
    /// with the metadata and details of the response.
    #[test]
    fn test_check_error_leaves_out_metadata_and_details() {
        for code in [
            tonic_jj_server::Code::NotFound,
            tonic_jj_server::Code::Unavailable,
            tonic_jj_server::Code::FailedPrecondition,
        ] {
            let mut metadata = tonic_jj_server::metadata::MetadataMap::new();
            metadata.insert("x-sentinel", "sentinel-metadata".parse().unwrap());
            let status = tonic_jj_server::Status::with_details_and_metadata(
                code,
                "the answer",
                b"sentinel-details".to_vec().into(),
                metadata,
            );
            // Boxed, as read_op_heads returns it.
            let err: Box<dyn std::error::Error + Send + Sync> = Box::new(status);
            let err = check_error(&*err, "repo-1");
            let printed = format!("{} {:?}", err.message, err.sources);
            assert!(printed.contains("the answer"), "{printed}");
            assert!(!printed.contains("sentinel"), "{printed}");
        }
    }

    /// Joining a repository the jj-server doesn't have fails with NOT_FOUND
    /// and jj-server's diagnostic, and leaves no `.jj` behind.
    #[test]
    #[ignore = "needs JJ_SERVER_BIN (see cli/tests/test_daemon_server.rs)"]
    fn test_join_of_an_unknown_repository_is_refused() {
        let server = TestServer::start();
        let temp_dir = tempfile::tempdir().unwrap();
        let err = crate::vfs::join_backing(
            temp_dir.path(),
            &server.url,
            "no-such-repo",
            "default",
            SERVER_CALL_TIMEOUT,
        )
        .unwrap_err();
        let err = err.downcast::<DaemonError>().unwrap();
        assert_eq!(err.code, tonic::Code::NotFound, "{err:?}");
        assert!(
            err.message.contains("has no repository no-such-repo")
                && err.message.contains("should have been registered"),
            "{err:?}"
        );
        assert!(
            !err.message.contains("metadata") && !err.message.contains("details"),
            "{err:?}"
        );
        assert!(!temp_dir.path().join(".jj").exists());
    }

    /// A read of jj-server whose deadline has passed isn't sent: it fails
    /// at once with `SERVER_UNAVAILABLE`.
    #[test]
    fn test_read_after_its_deadline_is_not_started() {
        let started = std::cell::Cell::new(false);
        let err = within_until(true, std::time::Instant::now(), Duration::ZERO, async {
            started.set(true);
            Ok(())
        })
        .block_on()
        .unwrap_err();
        assert!(!started.get());
        assert_server_unavailable(&load_error(&*err, true));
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

    /// Which errors mean that jj-server is unreachable: only those that say
    /// so, through their causes too.
    #[test]
    fn test_unreachable() {
        use tonic_jj_server::Status;
        let boxed = |err: Box<dyn std::error::Error + Send + Sync>| err;
        let io = std::io::Error::from;
        assert_eq!(unreachable(&Status::unavailable("down")), Some(true));
        assert_eq!(unreachable(&Status::deadline_exceeded("slow")), Some(true));
        assert_eq!(unreachable(&Status::internal("bug")), Some(false));
        assert_eq!(
            unreachable(&Status::permission_denied("token")),
            Some(false)
        );
        assert_eq!(
            unreachable(&io(std::io::ErrorKind::ConnectionRefused)),
            Some(true)
        );
        assert_eq!(unreachable(&io(std::io::ErrorKind::TimedOut)), Some(true));
        // A certificate the TLS handshake refused, or a bad address.
        assert_eq!(
            unreachable(&io(std::io::ErrorKind::InvalidData)),
            Some(false)
        );
        assert_eq!(
            unreachable(&io(std::io::ErrorKind::InvalidInput)),
            Some(false)
        );
        assert_eq!(
            unreachable(&*boxed(
                "PublishOperation returned another operation".into()
            )),
            None
        );
        // A cause deeper in the chain counts.
        let op_heads = jj_lib::op_heads_store::OpHeadsStoreError::Read(boxed(Box::new(
            Status::unavailable("down"),
        )));
        assert_eq!(unreachable(&op_heads), Some(true));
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
        let (workspace, repo) = Workspace::init_simple(&settings(), dir, WorkspaceName::DEFAULT)
            .block_on()
            .unwrap();
        let loader = workspace.repo_loader();
        let op_heads = op_heads(loader.op_heads_store().clone());
        let loader = RepoLoader::new(
            loader.settings().clone(),
            loader.store().clone(),
            loader.workspace_store().clone(),
            loader.op_store().clone(),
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
