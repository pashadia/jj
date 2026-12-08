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

//! Fetch: bring a VFS workspace's files to the workspace's latest head,
//! which another machine may have moved.
//!
//! There are no server subscriptions yet, so a machine learns that another
//! one published only when asked (`jj workspace fetch`, the
//! `WorkspaceService.FetchWorkspace` call). Under the workspace's command
//! lock (waiting at most [`LOCK_WAIT`] for a command or snapshot), fetch:
//!
//! 1. refuses while a checkout's answer is lost (a pending record): only
//!    jjfsd's next attach can tell which tree it serves;
//! 2. asks a [`HeadSource`] for the workspace's latest head (with jj-server:
//!    `GetWorkspace`). The local source merges several operation heads into
//!    one, as any command does, which writes that merge operation, before
//!    any of the refusals below;
//! 3. compares it with the operation the working copy is at, and stops if
//!    they are the same;
//! 4. refuses a head that doesn't descend from that operation: it would
//!    undo this machine's operations in the mount;
//! 5. loads the head's working-copy commit, and warns if it is divergent;
//! 6. if its tree differs from the one jjfsd serves, records a pending
//!    checkout (no operation: the head is published already) and checks the
//!    tree out on jjfsd with a strict `CheckoutRequest`, which jjfsd refuses
//!    with `DIRTY` while it holds writes no snapshot has seen;
//! 7. records the head and its tree in the working copy.
//!
//! Every refusal changes nothing in the mount or the working copy (only the
//! merge of step 2 may have been written).
//!
//! A lost answer is settled by jjfsd's next attach: with the fetched tree,
//! the working copy records that tree (and keeps its operation until the
//! next fetch); with the old one, the record is dropped.
//!
//! Known gap: any write that no snapshot has seen, made while the latest
//! head's `@` tree differs from the tree jjfsd serves, is stuck. That window
//! runs from the other machine's publish until this one fetches, and a write
//! made just before the publish (inside the 2 s throttle) falls in it too.
//! The snapshot fails as stale (naming the written files) and fetch refuses
//! the dirty mount. Nothing is lost: jjfsd keeps the write. Recording such
//! writes against the tree they were made on, and letting jj merge, comes
//! next. A mount without such writes follows `@` at every command.

use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use futures::TryStreamExt as _;
use jj_daemon_api::v1alpha as api;
use jj_lib::backend::CommitId;
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_store::OperationId;
use jj_lib::repo::Repo as _;
use jj_lib::workspace::LockedWorkspace;
use jj_lib::workspace::Workspace;
use pollster::FutureExt as _;
use tonic::Request;
use tonic::Response;
use tonic::Status;

use super::WorkspaceKey;
use super::control;
use super::control::ControlFailure;
use super::flatten::flatten;
use super::flow;
use super::working_copy::LockedVfsWorkingCopy;
use super::working_copy::Pending;
use crate::engine;
use crate::error::DaemonError;
use crate::invocation::Invocation;
use crate::service::Daemon;
use crate::service::Services;

/// Where the latest head of a workspace comes from: the operation that the
/// workspace's working copy should be at, whichever machine published it.
pub(crate) trait HeadSource: Send + Sync {
    /// The id of the latest operation of `workspace`. The operation must be
    /// readable through the workspace's operation store. Called on a
    /// blocking thread, with the workspace locked and under its command
    /// lock.
    fn latest_operation(
        &self,
        workspace: &Workspace,
        invocation: &Invocation,
        notices: &mut Vec<String>,
    ) -> Result<OperationId, DaemonError>;
}

/// The latest head of the backing repository: its operation heads, merged as
/// a command merges them. With jj-server's stores, those are the server's:
/// another machine's operations show up there. With local stores, another
/// jj-daemon or jj process that publishes to the same repository stands in
/// for another machine.
pub(crate) struct LocalHeads;

impl HeadSource for LocalHeads {
    fn latest_operation(
        &self,
        workspace: &Workspace,
        invocation: &Invocation,
        notices: &mut Vec<String>,
    ) -> Result<OperationId, DaemonError> {
        // Several heads (two machines published on the same operation) are
        // merged into one, as the next command would.
        let repo = engine::load_repo_reporting(workspace, invocation, notices)?;
        Ok(repo.op_id().clone())
    }
}

/// The workspace's head on jj-server: the operation its record names, rather
/// than the repository's latest. Not wired yet: [`LocalHeads`] already reads
/// jj-server's operation heads when the stores are jj-server's.
///
/// TODO(jj-server): if fetch should follow the record instead, implement
/// `latest_operation` as:
///
/// 1. `commit_cloud.workspace.WorkspaceService/GetWorkspace` with
///    `GetWorkspaceRequest { repo_id: invocation.workspace.repository_id,
///    user, workspace_name: invocation.workspace.workspace_name }`;
/// 2. no `workspace` in the `GetWorkspaceResponse`: fail with
///    `FAILED_PRECONDITION` (the server doesn't know the workspace);
/// 3. return `OperationId::new(workspace.operation_id)`, the operation that
///    the last `UpdateWorkspace` (from any machine) recorded.
///
/// [`fetch`] then reads that operation and its view through the workspace's
/// operation store, which with jj-server's store factories calls
/// `commit_cloud.op_store.OpStoreService/ReadOperation` and `ReadView`, and
/// the trees through the backend (`ReadTree`). Nothing else in fetch
/// changes; [`default_head_source`] would pick this source for workspaces
/// whose stores are jj-server's.
#[cfg_attr(not(test), expect(dead_code, reason = "not wired yet"))]
pub(crate) struct JjServerHeads;

impl HeadSource for JjServerHeads {
    fn latest_operation(
        &self,
        _workspace: &Workspace,
        _invocation: &Invocation,
        _notices: &mut Vec<String>,
    ) -> Result<OperationId, DaemonError> {
        Err(DaemonError::unimplemented(
            "Fetching from jj-server (GetWorkspace) isn't wired into jj-daemon yet",
        ))
    }
}

/// The head source of jj-daemon's workspaces: the backing repository's
/// operation heads, local or jj-server's.
pub(crate) fn default_head_source() -> &'static dyn HeadSource {
    &LocalHeads
}

/// What a fetch did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Fetched {
    /// The working copy was already at the latest head: nothing changed.
    UpToDate {
        /// The latest head.
        operation_id: OperationId,
    },
    /// The working copy moved to the latest head.
    Updated {
        /// The operation the working copy was at.
        old_operation_id: OperationId,
        /// The latest head, which the working copy is at now.
        operation_id: OperationId,
        /// The workspace's working-copy commit there.
        working_copy_commit_id: CommitId,
        /// Whether its tree differed from the one jjfsd served, and was
        /// checked out.
        checked_out: bool,
    },
}

fn backend(err: impl std::fmt::Display) -> DaemonError {
    DaemonError::internal(err)
}

/// The reason fetch fails with when jjfsd holds writes no snapshot has seen.
pub(crate) const UNSNAPSHOTTED_CHANGES: &str = "VFS_UNSNAPSHOTTED_CHANGES";

/// The error of a failed checkout on jjfsd.
fn checkout_error(err: ControlFailure) -> DaemonError {
    match err {
        ControlFailure::Dirty(detail) => DaemonError {
            hints: vec![
                "The writes are safe in the mount, which keeps them as they are. While the latest \
                 head's @ has another tree than the mount, jj-daemon can't record them yet; it \
                 records them once it can record writes on top of a working copy that moved."
                    .to_owned(),
            ],
            ..DaemonError::precondition(
                UNSNAPSHOTTED_CHANGES,
                format!(
                    "The mount has writes that no snapshot has seen; fetch doesn't replace them, \
                     and changes nothing in the mount or the working copy ({detail})"
                ),
            )
        },
        err if err.is_uncertain() => DaemonError::new(
            tonic::Code::Unavailable,
            flow::CHECKOUT_UNCERTAIN,
            format!(
                "{err}. jjfsd may have applied the checkout; jj-daemon records the tree jjfsd \
                 serves when it attaches again"
            ),
        ),
        err => flow::control_error(err),
    }
}

/// What a fetch did, and what to tell the user.
#[derive(Clone, Debug)]
pub(crate) struct FetchReport {
    /// What changed.
    pub fetched: Fetched,
    /// Status lines (e.g. several operation heads were merged).
    pub notices: Vec<String>,
    /// Warnings (e.g. `@` is divergent at the head).
    pub warnings: Vec<String>,
}

/// How long fetch waits for a command or snapshot in the workspace to
/// finish before it gives up.
pub(crate) const LOCK_WAIT: Duration = Duration::from_secs(30);

/// Fetches the VFS workspace `key`: brings its working copy to the latest
/// head that `heads` gives. Call from a blocking thread.
pub(crate) fn fetch(
    daemon: &Daemon,
    key: &WorkspaceKey,
    heads: &dyn HeadSource,
) -> Result<FetchReport, DaemonError> {
    fetch_within(daemon, key, heads, LOCK_WAIT)
}

/// [`fetch`], waiting at most `lock_wait` for the workspace's command lock.
pub(crate) fn fetch_within(
    daemon: &Daemon,
    key: &WorkspaceKey,
    heads: &dyn HeadSource,
    lock_wait: Duration,
) -> Result<FetchReport, DaemonError> {
    let mut notices = vec![];
    let mut warnings = vec![];
    let fetched = fetch_inner(daemon, key, heads, lock_wait, &mut notices, &mut warnings)?;
    Ok(FetchReport {
        fetched,
        notices,
        warnings,
    })
}

fn fetch_inner(
    daemon: &Daemon,
    key: &WorkspaceKey,
    heads: &dyn HeadSource,
    lock_wait: Duration,
    notices: &mut Vec<String>,
    warnings: &mut Vec<String>,
) -> Result<Fetched, DaemonError> {
    let workspace_ref = jjfsd_proto::v1alpha::WorkspaceRef {
        repository_id: key.0.clone(),
        workspace_name: key.1.clone(),
    };
    let entry = super::registry_entry(daemon, &workspace_ref).map_err(|status| DaemonError {
        hints: vec!["`jj workspace fetch` works in VFS workspaces, which jjfsd mounts".to_owned()],
        ..DaemonError::precondition("VFS_NOT_SERVED", status.message())
    })?;
    let invocation = super::background_invocation(daemon, &entry)?;
    // No command or snapshot meanwhile: they move the working copy and
    // jjfsd's tree too. A client that gave up must not find its fetch
    // applied much later, so the wait is bounded.
    let lock = daemon.vfs.command_lock_of(key);
    let _command = lock_within(lock, lock_wait)?.ok_or_else(|| {
        DaemonError::precondition(
            "VFS_BUSY",
            format!(
                "Waited {lock_wait:?} for the commands and snapshots before it in workspace {} of \
                 repository {} to finish; fetch again later",
                key.1, key.0
            ),
        )
    })?;
    let cached = daemon.workspaces.get(&invocation)?;
    let mut workspace = daemon.workspaces.lock(&cached)?;

    // A checkout whose answer was lost: only jjfsd's next attach can tell
    // whether it was applied, and recording over it would lose that (and,
    // for a snapshot's, the operation holding the user's writes).
    // With jjfsd attached, the root it serves settles it now (a command's
    // checkout succeeded, then its publish or recording the new `@` failed,
    // leaving the record).
    let served = daemon.vfs.sessions.served_root(key);
    if let Some(served) = &served {
        flow::settle_pending(
            &mut workspace,
            key,
            served,
            &invocation.settings,
            &mut vec![],
        )?;
    }
    {
        let mut locked = workspace
            .start_working_copy_mutation()
            .block_on()
            .map_err(backend)?;
        if vfs_locked(&mut locked).pending().is_some() {
            let hint = if served.is_some() {
                "jjfsd serves neither the tree of that checkout nor the working copy's. Run a jj \
                 command in the mount (for example `jj status`): it brings the mount to @ and \
                 settles the record. Then fetch again."
            } else {
                "jjfsd's next attach settles it; if jjfsd isn't running, start it. Then fetch \
                 again."
            };
            return Err(DaemonError {
                hints: vec![hint.to_owned()],
                ..DaemonError::precondition(
                    "VFS_CHECKOUT_UNSETTLED",
                    "jjfsd's answer to an earlier checkout was lost, so jj-daemon doesn't know \
                     which tree the mount serves",
                )
            });
        }
    }

    // The latest head, and the operation the working copy is at.
    let head = heads.latest_operation(&workspace, &invocation, notices)?;
    let name = workspace.workspace_name().to_owned();
    let repo_loader = workspace.repo_loader().clone();
    let mut locked = workspace
        .start_working_copy_mutation()
        .block_on()
        .map_err(backend)?;
    let old_operation_id = locked.locked_wc().old_operation_id().clone();
    if old_operation_id == head {
        return Ok(Fetched::UpToDate { operation_id: head });
    }

    // The head must descend from the working copy's operation: anything
    // else (an older operation, a sibling) would undo this machine's
    // operations in the mount.
    let operation = repo_loader
        .load_operation(&head)
        .block_on()
        .map_err(backend)?;
    let (descends, _) = descends_from(&operation, &old_operation_id)
        .block_on()
        .map_err(backend)?;
    if !descends {
        // TODO(jj-server): this is how "behind the server" shows up: a local
        // snapshot published after the server's head moved leaves the
        // working copy on a sibling of the server's head. Resolving it
        // (merging, then publishing) comes after the demo.
        return Err(DaemonError {
            hints: vec![
                "A jj command in the mount (for example `jj status`) brings the mount to @ at \
                 this machine's latest operation instead, as long as the mount has no writes that \
                 no snapshot has seen."
                    .to_owned(),
            ],
            ..DaemonError::precondition(
                "VFS_HEAD_NOT_DESCENDANT",
                format!(
                    "The latest head, operation {}, doesn't descend from operation {}, which the \
                     working copy is at: fetching it would undo this machine's operations",
                    short_hex(&head.hex()),
                    short_hex(&old_operation_id.hex())
                ),
            )
        });
    }

    // The head's working-copy commit.
    let repo = repo_loader
        .load_at(&operation)
        .block_on()
        .map_err(backend)?;
    let commit_id = repo
        .view()
        .get_wc_commit_id(&name)
        .cloned()
        .ok_or_else(|| {
            DaemonError::precondition(
                "NO_WORKING_COPY",
                format!(
                    "Workspace {} has no working-copy commit at the latest head",
                    name.as_symbol()
                ),
            )
        })?;
    let commit = repo.store().get_commit(&commit_id).map_err(backend)?;
    let targets = repo
        .resolve_change_id(commit.change_id())
        .block_on()
        .map_err(backend)?;
    if targets.is_some_and(|targets| targets.is_divergent()) {
        warnings.push(format!(
            "The working-copy commit {} is divergent at the latest head: another machine rewrote \
             it at the same time as this one",
            short_hex(&commit_id.hex())
        ));
    }

    // Check its tree out on jjfsd, strictly: jjfsd refuses while it holds
    // writes no snapshot has seen.
    let tree = commit.tree();
    let root = flatten(&tree).block_on().map_err(backend)?.to_bytes();
    let served = match daemon.vfs.sessions.served_root(key) {
        Some(served) => served,
        None => flatten(locked.locked_wc().old_tree())
            .block_on()
            .map_err(backend)?
            .to_bytes(),
    };
    let checked_out = served != root;
    if checked_out {
        // Recorded first, as for a snapshot: if the answer is lost, jjfsd's
        // next attach with `root` records the tree (the operation follows
        // with the next fetch), and one with the old tree drops the record.
        // No operation: the head is published already.
        vfs_locked(&mut locked)
            .record_pending(Pending {
                operation_id: None,
                root: root.clone(),
                tree,
                commit_id: Some(commit_id.clone()),
            })
            .map_err(backend)?;
        if let Err(err) = control::checkout(daemon, key, root, None) {
            if !err.is_uncertain()
                && let Err(clear_err) = vfs_locked(&mut locked).clear_pending()
            {
                // The refusal is what the user needs to see; a record left
                // behind only makes the next fetch refuse until jjfsd
                // attaches again.
                eprintln!(
                    "jj-daemon: workspace {} of repository {}: cannot drop the pending checkout \
                     of a refused fetch: {clear_err}",
                    key.1, key.0
                );
            }
            return Err(checkout_error(err));
        }
    }

    // Record the head in the working copy (which clears the record).
    locked
        .locked_wc()
        .reset(&commit)
        .block_on()
        .map_err(backend)?;
    locked.finish(head.clone()).block_on().map_err(backend)?;
    Ok(Fetched::Updated {
        old_operation_id,
        operation_id: head,
        working_copy_commit_id: commit_id,
        checked_out,
    })
}

/// Whether `head` is `ancestor` or descends from it, and how many
/// operations the walk read.
///
/// Walks the ancestors of both in lockstep, each in reverse topological
/// order, and stops where they meet: `head`'s walk reaching `ancestor`
/// means yes; an operation both walks reach first (a strict ancestor of
/// `ancestor` that `head`'s walk passed without reaching `ancestor`) means
/// no. So a refusal reads about twice the distance to the common ancestor,
/// not the whole operation log (with jj-server, each read is a call). A
/// success costs about twice the distance to `ancestor` too, as the
/// `ancestor` side walks alongside. `read` counts the operations the two
/// walks yielded, not store reads (a walk may read a few operations ahead).
pub(crate) async fn descends_from(
    head: &jj_lib::operation::Operation,
    ancestor: &OperationId,
) -> Result<(bool, usize), jj_lib::op_store::OpStoreError> {
    if head.id() == ancestor {
        return Ok((true, 1));
    }
    let ancestor_op = head.op_store().read_operation(ancestor).await?;
    let ancestor_op =
        jj_lib::operation::Operation::new(head.op_store().clone(), ancestor.clone(), ancestor_op);
    let mut from_head = std::pin::pin!(jj_lib::op_walk::walk_ancestors(std::slice::from_ref(head)));
    let mut from_ancestor = std::pin::pin!(jj_lib::op_walk::walk_ancestors(std::slice::from_ref(
        &ancestor_op
    )));
    let mut seen_from_head = std::collections::HashSet::new();
    let mut seen_from_ancestor = std::collections::HashSet::new();
    let mut read = 0;
    let (mut head_done, mut ancestor_done) = (false, false);
    while !(head_done && ancestor_done) {
        if !head_done {
            match from_head.try_next().await? {
                Some(operation) => {
                    read += 1;
                    if operation.id() == ancestor {
                        return Ok((true, read));
                    }
                    if seen_from_ancestor.contains(operation.id()) {
                        return Ok((false, read));
                    }
                    seen_from_head.insert(operation.id().clone());
                }
                None => head_done = true,
            }
        }
        if !ancestor_done {
            match from_ancestor.try_next().await? {
                Some(operation) => {
                    read += 1;
                    if seen_from_head.contains(operation.id()) {
                        return Ok((false, read));
                    }
                    seen_from_ancestor.insert(operation.id().clone());
                }
                None => ancestor_done = true,
            }
        }
    }
    Ok((false, read))
}

/// The VFS working copy of a locked VFS workspace.
fn vfs_locked<'a>(locked: &'a mut LockedWorkspace<'_>) -> &'a mut LockedVfsWorkingCopy {
    locked
        .locked_wc()
        .downcast_mut::<LockedVfsWorkingCopy>()
        .expect("a VFS workspace has a VFS working copy")
}

/// The first 12 digits of a hex id, as jj shows ids.
fn short_hex(hex: &str) -> &str {
    &hex[..hex.len().min(12)]
}

/// The command lock, held for fetch by a thread of its own.
struct HeldLock {
    release: Option<std::sync::mpsc::Sender<()>>,
    holder: Option<std::thread::JoinHandle<()>>,
}

impl Drop for HeldLock {
    fn drop(&mut self) {
        drop(self.release.take());
        if let Some(holder) = self.holder.take() {
            holder.join().ok();
        }
    }
}

/// Takes `lock`, waiting at most `wait`. It blocks on the lock instead of
/// polling it, so it takes the lock as soon as the OS wakes it when the lock
/// is released (not strictly in FIFO order: std's `Mutex` isn't fair). A
/// thread of its own takes and holds it, as std's `Mutex` has no timed lock;
/// if the wait ends first, the thread releases the lock as soon as it gets
/// it. A poisoned lock is taken, as in [`super::lock_command`].
fn lock_within(lock: Arc<Mutex<()>>, wait: Duration) -> Result<Option<HeldLock>, DaemonError> {
    let (acquired, is_acquired) = std::sync::mpsc::channel::<()>();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let holder = std::thread::Builder::new()
        .name("fetch-lock".to_owned())
        .spawn(move || {
            let _guard = super::lock_command(&lock);
            if acquired.send(()).is_ok() {
                // Until fetch drops its `HeldLock`.
                released.recv().ok();
            }
        })
        .map_err(|err| DaemonError::internal(format!("cannot start a thread: {err}")))?;
    match is_acquired.recv_timeout(wait) {
        Ok(()) => Ok(Some(HeldLock {
            release: Some(release),
            holder: Some(holder),
        })),
        // The thread finds `is_acquired` or `release` gone, and lets go.
        Err(_) => Ok(None),
    }
}

impl From<FetchReport> for api::FetchWorkspaceResponse {
    fn from(report: FetchReport) -> Self {
        let response = Self::from(report.fetched);
        Self {
            notices: report.notices,
            warnings: report.warnings,
            ..response
        }
    }
}

impl From<Fetched> for api::FetchWorkspaceResponse {
    fn from(fetched: Fetched) -> Self {
        match fetched {
            Fetched::UpToDate { operation_id } => Self {
                updated: false,
                old_operation_id: operation_id.to_bytes(),
                operation_id: operation_id.to_bytes(),
                working_copy_commit_id: vec![],
                checked_out: false,
                notices: vec![],
                warnings: vec![],
            },
            Fetched::Updated {
                old_operation_id,
                operation_id,
                working_copy_commit_id,
                checked_out,
            } => Self {
                updated: true,
                old_operation_id: old_operation_id.to_bytes(),
                operation_id: operation_id.to_bytes(),
                working_copy_commit_id: working_copy_commit_id.to_bytes(),
                checked_out,
                notices: vec![],
                warnings: vec![],
            },
        }
    }
}

/// The `WorkspaceService` server.
pub(crate) fn server(
    services: Services,
) -> api::workspace_service_server::WorkspaceServiceServer<Services> {
    api::workspace_service_server::WorkspaceServiceServer::new(services)
}

#[tonic::async_trait]
impl api::workspace_service_server::WorkspaceService for Services {
    async fn fetch_workspace(
        &self,
        request: Request<api::FetchWorkspaceRequest>,
    ) -> Result<Response<api::FetchWorkspaceResponse>, Status> {
        let request = request.into_inner();
        let workspace = request
            .workspace
            .ok_or_else(|| Status::invalid_argument("workspace is required"))?;
        let key = (workspace.repository_id, workspace.workspace_name);
        let daemon = self.0.clone();
        // Keys outside the allowlist are refused, as by ResolveInvocation.
        if let Some(name) = request
            .environment
            .keys()
            .find(|name| !jj_daemon_api::environment_key_allowed(name))
        {
            return Err(DaemonError::invalid("ENVIRONMENT_KEY_NOT_ALLOWED", name).into());
        }
        // As a command in a VFS workspace: jj-daemon's own work there uses
        // the latest client's environment.
        let environment = request.environment;
        let fetched = super::blocking(move || {
            // Only for a workspace this jj-daemon serves, as ResolveInvocation.
            let workspace_ref = jjfsd_proto::v1alpha::WorkspaceRef {
                repository_id: key.0.clone(),
                workspace_name: key.1.clone(),
            };
            if super::registry_entry(&daemon, &workspace_ref).is_ok() && !environment.is_empty() {
                daemon.vfs.set_environment(environment);
            }
            fetch(&daemon, &key, default_head_source()).map_err(Status::from)
        })
        .await?;
        Ok(Response::new(fetched.into()))
    }
}

#[cfg(test)]
mod tests;
