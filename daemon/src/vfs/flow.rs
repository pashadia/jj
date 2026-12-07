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

//! Snapshotting a VFS workspace, in the order of a command ("Life of a
//! Command" in jj-vfs's design document): ask jjfsd for a snapshot, write
//! the trees and the "snapshot working copy" commit and operation, check out
//! the new tree on jjfsd (which retires what the snapshot saw), then publish.

use std::sync::Arc;

use jj_lib::backend::CommitId;
use jj_lib::commit::Commit;
use jj_lib::merge::Merge;
use jj_lib::merged_tree::MergedTree;
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_store::OperationId;
use jj_lib::operation::Operation;
use jj_lib::ref_name::WorkspaceName;
use jj_lib::repo::ReadonlyRepo;
use jj_lib::repo::Repo as _;
use jj_lib::transaction::UnpublishedOperation;
use jj_lib::working_copy::LockedWorkingCopy as _;
use jj_lib::workspace::LockedWorkspace;
use jj_lib::workspace::Workspace;
use pollster::FutureExt as _;

use super::WorkspaceKey;
use super::control;
use super::control::ControlFailure;
use super::flatten::flatten;
use super::working_copy::ApplyError;
use super::working_copy::LockedVfsWorkingCopy;
use super::working_copy::Pending;
use super::working_copy::VFS_WORKING_COPY_TYPE;
use super::working_copy::VfsWorkingCopy;
use super::working_copy::apply_changes;
use crate::engine;
use crate::error::DaemonError;
use crate::invocation::Invocation;
use crate::service::Daemon;

/// Whether `workspace` is a VFS workspace.
pub(crate) fn is_vfs(workspace: &Workspace) -> bool {
    workspace.working_copy().name() == VFS_WORKING_COPY_TYPE
}

/// The key of an invocation's workspace.
pub(crate) fn key_of_invocation(invocation: &Invocation) -> WorkspaceKey {
    (
        invocation.workspace.repository_id.clone(),
        invocation.workspace.workspace_name.clone(),
    )
}

/// The error a command fails with when jjfsd fails a request.
pub(crate) fn control_error(err: ControlFailure) -> DaemonError {
    let code = match err {
        ControlFailure::NotAttached => tonic::Code::FailedPrecondition,
        ControlFailure::Dirty(_) => tonic::Code::Aborted,
        _ => tonic::Code::Unavailable,
    };
    let reason = match err {
        ControlFailure::NotAttached => "VFS_NOT_ATTACHED",
        ControlFailure::Dirty(_) => "VFS_FILES_CHANGED",
        _ => "VFS_CONTROL_FAILED",
    };
    DaemonError::new(code, reason, err)
}

fn backend(err: impl std::fmt::Display) -> DaemonError {
    DaemonError::internal(err)
}

/// The VFS working copy of a locked VFS workspace.
fn vfs_locked<'a>(locked: &'a mut LockedWorkspace<'_>) -> &'a mut LockedVfsWorkingCopy {
    locked
        .locked_wc()
        .downcast_mut::<LockedVfsWorkingCopy>()
        .expect("a VFS workspace has a VFS working copy")
}

/// The error for a checkout jjfsd may or may not have applied.
pub(crate) fn uncertain_checkout(err: ControlFailure) -> DaemonError {
    DaemonError::new(
        tonic::Code::Unavailable,
        CHECKOUT_UNCERTAIN,
        format!(
            "{err}. jjfsd may have applied the checkout; jj-daemon settles it (and publishes its \
             operation, if any) when jjfsd attaches again"
        ),
    )
}

/// The reason of [`uncertain_checkout`].
pub(crate) const CHECKOUT_UNCERTAIN: &str = "VFS_CHECKOUT_UNCERTAIN";

/// Settles the working copy's pending checkout, if any, from the root tree
/// jjfsd says it serves (`served`, from an attach or a snapshot's base):
///
/// * the pending root: jjfsd applied the checkout. Its operation, if any,
///   is published, and the working copy records its tree;
/// * the working copy's root: jjfsd didn't apply it, and the record is
///   dropped;
/// * anything else: the record stays, and this returns false.
///
/// Returns whether nothing is pending any more. Caller holds the workspace
/// lock and the workspace's command lock.
pub(crate) fn settle_pending(
    workspace: &mut Workspace,
    key: &WorkspaceKey,
    served: &[u8],
) -> Result<bool, DaemonError> {
    let repo_loader = workspace.repo_loader().clone();
    let mut locked = workspace
        .start_working_copy_mutation()
        .block_on()
        .map_err(backend)?;
    let wc = vfs_locked(&mut locked);
    let Some(pending) = wc.pending().cloned() else {
        return Ok(true);
    };
    if pending.root == served {
        let operation_id = match &pending.operation_id {
            // Published already (a command's checkout reached jjfsd, the
            // command published, then recording the new `@` failed): not
            // again.
            Some(id) if is_published(&repo_loader, id) => id.clone(),
            Some(id) => {
                if let Err(err) = crate::publish::publish_written_operation(&repo_loader, id) {
                    // Failing here would fail every later snapshot and attach
                    // the same way: drop the record, and say what is lost.
                    log_unpublishable(key, id, &err);
                    wc.clear_pending().map_err(backend)?;
                    return Ok(true);
                }
                id.clone()
            }
            // The operation the checkout's commit is visible at, if recorded.
            None => pending
                .at_operation_id
                .clone()
                .unwrap_or_else(|| wc.old_operation_id().clone()),
        };
        wc.set_tree(pending.tree);
        wc.set_commit_id(pending.commit_id);
        locked.finish(operation_id).block_on().map_err(backend)?;
        return Ok(true);
    }
    if flatten(wc.old_tree())
        .block_on()
        .map_err(backend)?
        .to_bytes()
        == served
    {
        log_dropped(key, &pending);
        wc.clear_pending().map_err(backend)?;
        return Ok(true);
    }
    Ok(false)
}

/// Whether operation `id` is an operation head or an ancestor of one. An
/// operation that can't be read (say, after `jj util gc`) isn't.
fn is_published(repo_loader: &jj_lib::repo::RepoLoader, id: &OperationId) -> bool {
    async {
        let heads = repo_loader.op_heads_store().get_op_heads().await.ok()?;
        for head in heads {
            let head = repo_loader.load_operation(&head).await.ok()?;
            if super::fetch::descends_from(&head, id).await.ok()?.0 {
                return Some(true);
            }
        }
        Some(false)
    }
    .block_on()
    .unwrap_or(false)
}

/// Logs a pending checkout whose operation can't be published: jjfsd
/// applied it, but its writes are only in that operation.
fn log_unpublishable(key: &WorkspaceKey, id: &OperationId, err: &DaemonError) {
    eprintln!(
        "jj-daemon: workspace {} of repository {}: cannot publish operation {}, whose checkout \
         jjfsd applied ({}); dropping the record, and the mount follows @. If the operation still \
         exists, `jj op show {}` shows its writes and `jj op restore {}` brings them back",
        key.1,
        key.0,
        id.hex(),
        err.message,
        id.hex(),
        id.hex()
    );
}

/// Drops a pending checkout that [`settle_pending`] couldn't settle: jjfsd
/// serves neither of its trees, so as far as anyone can tell, it didn't
/// apply it. Logged, as its operation may hold writes.
fn drop_unsettled(workspace: &mut Workspace, key: &WorkspaceKey) -> Result<(), DaemonError> {
    let mut locked = workspace
        .start_working_copy_mutation()
        .block_on()
        .map_err(backend)?;
    let wc = vfs_locked(&mut locked);
    if let Some(pending) = wc.pending().cloned() {
        log_dropped(key, &pending);
    }
    wc.clear_pending().map_err(backend)
}

/// Reconciles the working copy with the tree jjfsd says it serves when it
/// attaches. First a pending checkout is settled from `root` (see
/// [`settle_pending`]); one that jjfsd serves neither side of is dropped.
/// Then, if `root` is `@`'s tree at head (a restarted jjfsd serves what
/// `ListWorkspaces` gives), the working copy records `@`.
///
/// Any root is accepted: a view behind the working copy or `@` is not an
/// error. Returns whether the view lags `@`, so that the caller brings it
/// there with a snapshot (which keeps jjfsd's writes).
///
/// Call from a blocking thread.
pub(crate) fn reconcile_attach(
    daemon: &Daemon,
    workspace: &jjfsd_proto::v1alpha::WorkspaceRef,
    root: &[u8],
) -> Result<bool, DaemonError> {
    let entry = super::registry_entry(daemon, workspace)
        .map_err(|status| DaemonError::precondition("VFS_NOT_SERVED", status.message()))?;
    let invocation = super::background_invocation(daemon, &entry)?;
    let workspace_key = super::key_of(workspace);
    // Not during a command: a command may be about to publish.
    let lock = daemon.vfs.command_lock_of(&workspace_key);
    let _command = super::lock_command(&lock);
    let cached = daemon.workspaces.get(&invocation)?;
    let mut workspace = daemon.workspaces.lock(&cached)?;
    if !settle_pending(&mut workspace, &workspace_key, root)? {
        drop_unsettled(&mut workspace, &workspace_key)?;
    }
    let repo = engine::load_repo_reporting(&workspace, &invocation, &mut vec![])?;
    let name = workspace.workspace_name().to_owned();
    let Some(head_id) = repo.view().get_wc_commit_id(&name).cloned() else {
        return Ok(false);
    };
    let head_commit = repo.store().get_commit(&head_id).map_err(backend)?;
    let head_tree = head_commit.tree();
    if flatten(&head_tree).block_on().map_err(backend)?.to_bytes() != root {
        return Ok(true);
    }
    let mut locked = workspace
        .start_working_copy_mutation()
        .block_on()
        .map_err(backend)?;
    let wc = vfs_locked(&mut locked);
    if wc.old_tree().tree_ids_and_labels() == head_tree.tree_ids_and_labels()
        && wc.old_commit_id() == Some(&head_id)
        && wc.old_operation_id() == repo.op_id()
    {
        return Ok(false);
    }
    wc.set_tree(head_tree);
    wc.set_commit_id(Some(head_id));
    locked
        .finish(repo.op_id().clone())
        .block_on()
        .map_err(backend)?;
    Ok(false)
}

/// Logs a pending checkout that jjfsd didn't apply and that is dropped (a
/// re-attach, a snapshot or `drop_unsettled` shows it). Its operation, left
/// unpublished, may hold writes that jjfsd reported and then lost in a
/// crash; the log line lets someone recover them by hand.
fn log_dropped(key: &WorkspaceKey, pending: &Pending) {
    let Some(id) = &pending.operation_id else {
        return;
    };
    eprintln!(
        "jj-daemon: workspace {} of repository {}: dropping unpublished operation {}, whose \
         checkout jjfsd didn't apply. It may hold writes jjfsd reported before it restarted; \
         inspect it with `jj op show {}` or bring it back with `jj op restore {}`",
        key.1,
        key.0,
        id.hex(),
        id.hex(),
        id.hex()
    );
}

/// The most paths an error lists.
const MAX_LISTED_PATHS: usize = 20;

/// The paths of a snapshot's changed entries, for an error message: at most
/// [`MAX_LISTED_PATHS`], then how many more.
fn written_paths(entries: &[jjfsd_proto::v1alpha::ChangedEntry]) -> String {
    let mut listed = entries
        .iter()
        .take(MAX_LISTED_PATHS)
        .map(|entry| entry.repo_path.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    if entries.len() > MAX_LISTED_PATHS {
        listed = format!("{listed} and {} more", entries.len() - MAX_LISTED_PATHS);
    }
    listed
}

/// The reason a snapshot fails with when its writes are on a tree
/// jj-daemon doesn't know.
pub(crate) const UNKNOWN_BASE: &str = "VFS_UNKNOWN_BASE";

/// What a snapshot did.
pub(crate) struct Snapshotted {
    /// The repository at the operation the working copy records now.
    pub repo: Arc<ReadonlyRepo>,
    /// Whether a tree was checked out on jjfsd.
    pub checked_out: bool,
}

/// What [`record_writes`] did.
struct WritesRecorded {
    snapshotted: Snapshotted,
    /// What to tell the user about where the writes went, if not into `@`.
    notice: Option<String>,
}

/// Loads the repository a snapshot brings the working copy to: the head.
pub(crate) type LoadHead<'a> =
    dyn Fn(&Workspace, &mut Vec<String>) -> Result<Arc<ReadonlyRepo>, DaemonError> + 'a;

/// Snapshots the VFS workspace `workspace`, in the order above, and returns
/// the repository at head after it. Without changes, nothing is written.
///
/// The snapshot also brings the working copy and jjfsd's view to `@` at
/// head: a pending checkout is settled from the snapshot's base, and
/// without changes, a working copy or a view behind `@` moves to it (a
/// checkout that keeps the writes after the snapshot). Changes are recorded
/// against the tree they were written on and merged into the current `@`
/// (see [`record_writes`]).
///
/// Caller holds the workspace lock and the workspace's command lock.
pub(crate) fn snapshot(
    daemon: &Daemon,
    workspace: &mut Workspace,
    invocation: &Invocation,
    notices: &mut Vec<String>,
) -> Result<Arc<ReadonlyRepo>, DaemonError> {
    let load_head = |workspace: &Workspace, notices: &mut Vec<String>| {
        engine::load_repo_reporting(workspace, invocation, notices)
    };
    snapshot_to(daemon, workspace, invocation, notices, &load_head).map(|done| done.repo)
}

/// [`snapshot`], to the head that `load_head` loads.
pub(crate) fn snapshot_to(
    daemon: &Daemon,
    workspace: &mut Workspace,
    invocation: &Invocation,
    notices: &mut Vec<String>,
    load_head: &LoadHead<'_>,
) -> Result<Snapshotted, DaemonError> {
    let key = key_of_invocation(invocation);
    daemon.vfs.snapshot_started(&key);
    let result = control::snapshot(daemon, &key).map_err(control_error)?;
    // A checkout whose answer was lost, or whose record a failure left:
    // the base tells whether jjfsd applied it.
    if !settle_pending(workspace, &key, &result.base_root_tree_id)? {
        drop_unsettled(workspace, &key)?;
    }
    let repo = load_head(workspace, notices)?;
    let name = workspace.workspace_name().to_owned();
    let wc_commit = match repo.view().get_wc_commit_id(&name) {
        Some(id) => Some(repo.store().get_commit(id).map_err(backend)?),
        None => None,
    };
    // Which commits are immutable, for recording writes.
    let revsets = if result.entries.is_empty() {
        None
    } else {
        Some(engine::Revsets::new(workspace, invocation))
    };
    let locked = workspace
        .start_working_copy_mutation()
        .block_on()
        .map_err(backend)?;
    let Some(revsets) = revsets else {
        let checked_out = match wc_commit {
            Some(wc_commit) => follow(
                daemon,
                &key,
                locked,
                &repo,
                &wc_commit,
                &result.base_root_tree_id,
                result.snapshot_gen,
            )?,
            None => false,
        };
        return Ok(Snapshotted { repo, checked_out });
    };
    if wc_commit.is_none() {
        return Err(DaemonError::precondition(
            "NO_WORKING_COPY",
            "The workspace has no @",
        ));
    }
    let immutability = Immutability {
        revsets,
        key: &key,
        logged: std::cell::Cell::new(false),
    };
    let recorded = record_writes(
        daemon,
        &name,
        invocation,
        locked,
        repo,
        &immutability,
        &result,
    )?;
    if let Some(notice) = recorded.notice {
        eprintln!(
            "jj-daemon: workspace {} of repository {}: {notice}",
            key.1, key.0
        );
        notices.push(notice);
    }
    Ok(recorded.snapshotted)
}

/// The operations that record a snapshot's writes, not published yet.
enum Recorded {
    /// Nothing to write: the target commit holds the writes already.
    Nothing,
    /// One "snapshot working copy" operation on top of the head.
    Linear(UnpublishedOperation),
    /// The merge of the head with a snapshot recorded on the base's
    /// operation.
    Merged(Arc<ReadonlyRepo>),
}

/// Records the writes of a snapshot (`result`) and brings the working copy
/// and jjfsd's view to the resulting `@`:
///
/// 1. The writes' base is the commit C whose tree jjfsd's base names: the
///    working copy's commit (normally), or `@` at head. Any other base is an
///    error that names the problem, and jjfsd keeps the writes.
/// 2. The writes are applied to C's tree.
/// 3. If C's change has exactly one visible commit S at head (C itself, or
///    another mount's rewrite of C), the writes are merged into a target T:
///    the three-way merge of T's tree, C's tree as the base, and C's tree
///    with the writes. T is `@` if `@` is S or descends from S, else S
///    (with a notice that `@` moved). T is rewritten and descendants are
///    rebased, in one operation on top of the head; but an immutable T that
///    is not `@` gets a new commit on top instead (`choose_target`). A file
///    changed on both sides becomes a conflict.
/// 4. Otherwise (C was abandoned, or its change is divergent), the writes
///    are recorded as a rewrite of C in an operation on top of C's
///    operation, which is merged with the head, keeping this rewrite as the
///    workspace's `@`. That is a fallback, which may leave a divergent
///    change.
///
/// Then `@`'s tree is checked out on jjfsd, which retires the writes and
/// keeps later ones, and only then is the operation published, as for any
/// snapshot.
fn record_writes(
    daemon: &Daemon,
    name: &WorkspaceName,
    invocation: &Invocation,
    mut locked: LockedWorkspace<'_>,
    head: Arc<ReadonlyRepo>,
    immutability: &Immutability<'_>,
    result: &jjfsd_proto::v1alpha::SnapshotResult,
) -> Result<WritesRecorded, DaemonError> {
    let key = &key_of_invocation(invocation);
    let name = name.to_owned();
    let store = head.store().clone();
    let head_wc = &store
        .get_commit(&wc_commit_of(head.view(), &name)?)
        .map_err(backend)?;
    let repo_loader = head.loader().clone();

    // The base: the commit, its tree, its flattened tree, and an operation
    // at which it is visible.
    let wc = vfs_locked(&mut locked);
    let recorded_tree = wc.old_tree().clone();
    let recorded_root = flatten(&recorded_tree).block_on().map_err(backend)?;
    let head_root = flatten(&head_wc.tree()).block_on().map_err(backend)?;
    let (base_commit, base_tree, base_root, base_operation) =
        if result.base_root_tree_id == recorded_root.to_bytes() {
            let operation_id = wc.old_operation_id().clone();
            let commit = match wc.old_commit_id() {
                Some(id) => store.get_commit(id).map_err(backend)?,
                // A working copy recorded before it named its commit: `@` at
                // its operation.
                None => {
                    let operation = repo_loader
                        .load_operation(&operation_id)
                        .block_on()
                        .map_err(backend)?;
                    let view = operation.view().block_on().map_err(backend)?;
                    let id = view.get_wc_commit_id(&name).ok_or_else(|| {
                        DaemonError::precondition(
                            "NO_WORKING_COPY",
                            "The workspace had no @ where the mount's writes were made",
                        )
                    })?;
                    store.get_commit(id).map_err(backend)?
                }
            };
            (commit, recorded_tree, recorded_root, operation_id)
        } else if result.base_root_tree_id == head_root.to_bytes() {
            (
                head_wc.clone(),
                head_wc.tree(),
                head_root,
                head.op_id().clone(),
            )
        } else {
            return Err(DaemonError::precondition(
                UNKNOWN_BASE,
                format!(
                    "The mount has writes on an unknown tree, which is neither the tree jj-daemon \
                     last checked out there nor @'s, so jj-daemon can't tell what they change: \
                     {}. The writes are safe in the mount, which keeps them as they are",
                    written_paths(&result.entries)
                ),
            ));
        };
    let with_writes = apply_changes(&daemon.stats, &base_tree, &base_root, &result.entries)
        .block_on()
        .map_err(|err| match err {
            ApplyError::Invalid { .. } => DaemonError::invalid("VFS_INVALID_SNAPSHOT", err),
            // The store failed, not jjfsd's entries.
            ApplyError::Backend(err) => backend(err),
        })?;

    // Record them, unpublished.
    let visible: Vec<CommitId> = head
        .resolve_change_id(base_commit.change_id())
        .block_on()
        .map_err(backend)?
        .map(|targets| {
            targets
                .visible_with_offsets()
                .map(|(_, id)| id.clone())
                .collect()
        })
        .unwrap_or_default();
    let target = match &visible[..] {
        [successor] => {
            let successor = store.get_commit(successor).map_err(backend)?;
            Some(choose_target(&head, immutability, successor, head_wc)?)
        }
        _ => None,
    };
    let mut notice = None;
    let (recorded, wc_id) = if let Some(Target {
        commit: target,
        at,
        on_top,
    }) = target
    {
        // At head: merge the writes into the target.
        let new_tree = if target.id() == base_commit.id() {
            with_writes
        } else {
            MergedTree::merge(Merge::from_vec(vec![
                (target.tree(), target.conflict_label()),
                (
                    base_tree,
                    format!("{} (the mount's base)", base_commit.conflict_label()),
                ),
                (with_writes, "the mount's writes".to_owned()),
            ]))
            .block_on()
            .map_err(backend)?
        };
        let (recorded, written_to, wc_id) =
            if new_tree.tree_ids_and_labels() == target.tree().tree_ids_and_labels() {
                (Recorded::Nothing, target.clone(), head_wc.id().clone())
            } else {
                let mut tx = engine::start_transaction(&head, invocation, &name);
                tx.set_is_snapshot(true);
                let written_to = if on_top {
                    tx.repo_mut()
                        .new_commit(vec![target.id().clone()], new_tree)
                        .write()
                        .block_on()
                        .map_err(backend)?
                } else {
                    async {
                        let written_to = tx
                            .repo_mut()
                            .rewrite_commit(&target)
                            .await
                            .set_tree(new_tree)
                            .write()
                            .await?;
                        tx.repo_mut().rebase_descendants().await?;
                        Ok::<_, jj_lib::backend::BackendError>(written_to)
                    }
                    .block_on()
                    .map_err(backend)?
                };
                let wc_id = wc_commit_of(tx.repo().view(), &name)?;
                let unpublished = tx
                    .write("snapshot working copy")
                    .block_on()
                    .map_err(backend)?;
                (Recorded::Linear(unpublished), written_to, wc_id)
            };
        if !at && !matches!(recorded, Recorded::Nothing) {
            let place = if on_top {
                "a new commit on top of the immutable commit they were made on"
            } else {
                "the change they were made on"
            };
            notice = Some(format!(
                "The mount's writes ({}) went into commit {} (change {}), {place}, which isn't @ \
                 any more: @ moved, in another mount or workspace, before jj-daemon recorded \
                 them. The mount now shows @",
                written_paths(&result.entries),
                short_hex(&written_to.id().hex()),
                short_hex(&written_to.change_id().reverse_hex()),
            ));
        }
        (recorded, wc_id)
    } else {
        // Fallback: a rewrite of C where it is visible, merged with the
        // head.
        let operation = repo_loader
            .load_operation(&base_operation)
            .block_on()
            .map_err(backend)?;
        let base_repo = repo_loader
            .load_at(&operation)
            .block_on()
            .map_err(backend)?;
        let mut tx = engine::start_transaction(&base_repo, invocation, &name);
        tx.set_is_snapshot(true);
        if immutability.is_immutable(head.as_ref(), &base_commit) {
            // Never rewritten: a new `@` on top of it.
            let written_to = tx
                .repo_mut()
                .new_commit(vec![base_commit.id().clone()], with_writes)
                .write()
                .block_on()
                .map_err(backend)?;
            engine::edit_workspace(tx.repo_mut(), name.clone(), &written_to)?;
        } else {
            async {
                tx.repo_mut()
                    .rewrite_commit(&base_commit)
                    .await
                    .set_tree(with_writes)
                    .write()
                    .await?;
                tx.repo_mut().rebase_descendants().await?;
                Ok::<_, jj_lib::backend::BackendError>(())
            }
            .block_on()
            .map_err(backend)?;
        }
        let wc_id = wc_commit_of(tx.repo().view(), &name)?;
        let unpublished = tx
            .write("snapshot working copy")
            .block_on()
            .map_err(backend)?;
        if base_operation == *head.op_id() {
            (Recorded::Linear(unpublished), wc_id)
        } else {
            let written = unpublished.leave_unpublished();
            // This snapshot first: on a conflict over the workspace's `@`,
            // the merge keeps the commit with the writes, which the mount
            // keeps serving.
            let (merged, _) = repo_loader
                .merge_operations(
                    vec![written.operation().clone(), head.operation().clone()],
                    Some(&name),
                    Some("reconcile divergent operations"),
                    invocation
                        .attributes
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone())),
                )
                .block_on()
                .map_err(backend)?;
            let wc_id = wc_commit_of(merged.view(), &name)?;
            (Recorded::Merged(merged), wc_id)
        }
    };

    // Check `@`'s tree out on jjfsd: it retires the entries the snapshot
    // saw, and keeps later ones.
    let wc_commit = store.get_commit(&wc_id).map_err(backend)?;
    let tree = wc_commit.tree();
    let root = flatten(&tree).block_on().map_err(backend)?.to_bytes();
    let operation_id = match &recorded {
        Recorded::Nothing => None,
        Recorded::Linear(unpublished) => Some(unpublished.operation().id().clone()),
        Recorded::Merged(merged) => Some(merged.op_id().clone()),
    };
    // Recorded first: if jjfsd applies the checkout but its answer is lost,
    // its next attach tells, and the operation is published then.
    vfs_locked(&mut locked)
        .record_pending(Pending {
            // Nothing to publish: the working copy records the head.
            at_operation_id: operation_id.is_none().then(|| head.op_id().clone()),
            operation_id,
            root: root.clone(),
            tree: tree.clone(),
            commit_id: Some(wc_id.clone()),
        })
        .map_err(backend)?;
    if let Err(err) = control::checkout(daemon, key, root, Some(result.snapshot_gen)) {
        if let Recorded::Linear(unpublished) = recorded {
            // Kept in the stores, but not published (until the re-attach).
            drop(unpublished.leave_unpublished());
        }
        if err.is_uncertain() {
            return Err(uncertain_checkout(err));
        }
        vfs_locked(&mut locked).clear_pending().map_err(backend)?;
        return Err(control_error(err));
    }
    // Publish.
    let repo = match recorded {
        Recorded::Nothing => head,
        Recorded::Linear(unpublished) => crate::publish::publish_operation(unpublished)?,
        Recorded::Merged(merged) => {
            crate::publish::publish_written_operation(&repo_loader, merged.op_id())?;
            merged
        }
    };
    let wc = vfs_locked(&mut locked);
    wc.set_tree(tree);
    wc.set_commit_id(Some(wc_id));
    locked
        .finish(repo.op_id().clone())
        .block_on()
        .map_err(backend)?;
    Ok(WritesRecorded {
        snapshotted: Snapshotted {
            repo,
            checked_out: true,
        },
        notice,
    })
}

/// The commit a snapshot's writes are merged into, at head.
struct Target {
    commit: Commit,
    /// Whether it is the workspace's `@`, so that the mount keeps showing
    /// the writes.
    at: bool,
    /// Whether the writes go into a new commit on top of `commit` (which
    /// is immutable and not `@`) instead.
    on_top: bool,
}

/// Which commits are immutable, for recording writes into a commit other
/// than `@`. A check that fails (configuration that doesn't load, an
/// immutable set that doesn't resolve or evaluate) counts as immutable, so
/// that writes are never lost to a rewrite of a commit that may be
/// immutable, and never wedged either. The failure is logged once per
/// snapshot.
struct Immutability<'a> {
    revsets: Result<engine::Revsets, DaemonError>,
    key: &'a WorkspaceKey,
    logged: std::cell::Cell<bool>,
}

impl Immutability<'_> {
    fn is_immutable(&self, repo: &dyn jj_lib::repo::Repo, commit: &Commit) -> bool {
        let checked = match &self.revsets {
            Ok(revsets) => revsets.is_immutable(repo, commit.id()),
            Err(err) => Err(err.clone()),
        };
        checked.unwrap_or_else(|err| {
            if !self.logged.replace(true) {
                eprintln!(
                    "jj-daemon: workspace {} of repository {}: cannot tell which commits are \
                     immutable ({}); recording the mount's writes in a new commit instead of \
                     rewriting one",
                    self.key.1, self.key.0, err.message
                );
            }
            true
        })
    }
}

/// Where to merge writes made on a commit whose change has one visible
/// commit, `successor`, at head:
///
/// * `@` if it is `successor` or descends from it (`jj commit` or `jj new`
///   in another mount): the writes belong to `@`, and `successor` (which
///   may be bookmarked or pushed by now) stays as it is;
/// * else `successor`: `@` moved to an unrelated commit (`jj edit`), and as
///   in stock jj, the writes go into the change they were made on;
/// * a target that is not the workspace's `@` is never rewritten when it
///   is immutable: the writes go into a new commit on top of it. `@`
///   itself is rewritten without asking, as stock jj's snapshot does, so a
///   broken `immutable_heads()` can't make every snapshot stack a commit.
fn choose_target(
    head: &ReadonlyRepo,
    immutability: &Immutability<'_>,
    successor: Commit,
    wc: &Commit,
) -> Result<Target, DaemonError> {
    let wc_descends = head
        .index()
        .is_ancestor(successor.id(), wc.id())
        .block_on()
        .map_err(backend)?;
    let (commit, at) = if wc_descends {
        (wc.clone(), true)
    } else {
        (successor, false)
    };
    Ok(Target {
        on_top: !at && immutability.is_immutable(head, &commit),
        commit,
        at,
    })
}

/// The first 12 digits of a hex id, as jj shows ids.
fn short_hex(hex: &str) -> &str {
    &hex[..hex.len().min(12)]
}

/// Without changes in the mount: brings the working copy and jjfsd's view
/// to `wc_commit`, `@` at `repo`'s operation. If the view (`base`) shows
/// another tree, `@`'s tree is checked out on jjfsd, keeping the writes
/// after `snapshot_gen` (recorded first, as for a snapshot); then the
/// working copy records `@`. Nothing to do: nothing is written. Returns
/// whether a tree was checked out.
fn follow(
    daemon: &Daemon,
    key: &WorkspaceKey,
    mut locked: LockedWorkspace<'_>,
    repo: &ReadonlyRepo,
    wc_commit: &Commit,
    base: &[u8],
    snapshot_gen: u64,
) -> Result<bool, DaemonError> {
    let tree = wc_commit.tree();
    let root = flatten(&tree).block_on().map_err(backend)?.to_bytes();
    let wc = vfs_locked(&mut locked);
    let checked_out = root != base;
    if checked_out {
        wc.record_pending(Pending {
            operation_id: None,
            at_operation_id: Some(repo.op_id().clone()),
            root: root.clone(),
            tree: tree.clone(),
            commit_id: Some(wc_commit.id().clone()),
        })
        .map_err(backend)?;
        if let Err(err) = control::checkout(daemon, key, root, Some(snapshot_gen)) {
            if err.is_uncertain() {
                return Err(uncertain_checkout(err));
            }
            vfs_locked(&mut locked).clear_pending().map_err(backend)?;
            return Err(control_error(err));
        }
    } else if wc.old_tree().tree_ids_and_labels() == tree.tree_ids_and_labels()
        && wc.old_commit_id() == Some(wc_commit.id())
        && wc.old_operation_id() == repo.op_id()
    {
        return Ok(false);
    }
    let wc = vfs_locked(&mut locked);
    wc.set_tree(tree);
    wc.set_commit_id(Some(wc_commit.id().clone()));
    locked
        .finish(repo.op_id().clone())
        .block_on()
        .map_err(backend)?;
    Ok(checked_out)
}

/// The workspace `name`'s working-copy commit in `view`.
fn wc_commit_of(view: &jj_lib::view::View, name: &WorkspaceName) -> Result<CommitId, DaemonError> {
    view.get_wc_commit_id(name).cloned().ok_or_else(|| {
        DaemonError::precondition(
            "NO_WORKING_COPY",
            format!("Workspace {} has no working-copy commit", name.as_symbol()),
        )
    })
}

/// Before a command's operation is published: checks the new `@` out on
/// jjfsd, if its tree differs from the one jjfsd serves. The checkout is
/// strict: if jjfsd holds changes that the command's snapshot didn't see,
/// it refuses, and the command fails with "files changed during the
/// command; retry" without publishing.
///
/// Does nothing outside VFS workspaces, or when the command doesn't update
/// the working copy (`--at-operation`, `--ignore-working-copy`).
pub(crate) fn check_out_before_publish(
    daemon: &Daemon,
    workspace: &Workspace,
    invocation: &Invocation,
    may_update_working_copy: bool,
    operation: &Operation,
) -> Result<(), DaemonError> {
    if !may_update_working_copy || !is_vfs(workspace) {
        return Ok(());
    }
    let view = operation.view().block_on().map_err(backend)?;
    let Some(wc_id) = view.get_wc_commit_id(workspace.workspace_name()) else {
        return Ok(());
    };
    let store = workspace.repo_loader().store();
    let tree = store.get_commit(wc_id).map_err(backend)?.tree();
    let root = flatten(&tree).block_on().map_err(backend)?.to_bytes();
    let key = key_of_invocation(invocation);
    let served = match daemon.vfs.sessions.served_root(&key) {
        Some(served) => served,
        None => {
            let current = workspace.working_copy().tree().map_err(backend)?;
            flatten(current).block_on().map_err(backend)?.to_bytes()
        }
    };
    if served == root {
        return Ok(());
    }
    let wc = workspace
        .working_copy()
        .downcast_ref::<VfsWorkingCopy>()
        .expect("a VFS workspace has a VFS working copy");
    // Recorded first, as for a snapshot: a re-attach settles a lost answer.
    wc.record_pending(Pending {
        operation_id: Some(operation.id().clone()),
        at_operation_id: None,
        root: root.clone(),
        tree,
        commit_id: Some(wc_id.clone()),
    })
    .map_err(backend)?;
    match control::checkout(daemon, &key, root, None) {
        Ok(()) => Ok(()),
        Err(err) if err.is_uncertain() => Err(uncertain_checkout(err)),
        Err(err) => {
            wc.clear_pending().map_err(backend)?;
            Err(control_error(err))
        }
    }
}

/// A snapshot that jjfsd's `WorkspaceDirty` causes: under the workspace's
/// command lock, with the configuration of a command there. Call from a
/// blocking thread.
pub(crate) fn background_snapshot(daemon: &Daemon, key: &WorkspaceKey) -> Result<(), DaemonError> {
    let workspace = jjfsd_proto::v1alpha::WorkspaceRef {
        repository_id: key.0.clone(),
        workspace_name: key.1.clone(),
    };
    let entry = super::registry_entry(daemon, &workspace)
        .map_err(|status| DaemonError::precondition("VFS_NOT_SERVED", status.message()))?;
    let invocation = super::background_invocation(daemon, &entry)?;
    let lock = daemon.vfs.command_lock_of(key);
    let _command = super::lock_command(&lock);
    let cached = daemon.workspaces.get(&invocation)?;
    let mut locked = daemon.workspaces.lock(&cached)?;
    snapshot(daemon, &mut locked, &invocation, &mut vec![]).map(drop)
}

#[cfg(test)]
mod tests;
