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

use jj_lib::backend::BackendError;
use jj_lib::backend::ChangeId;
use jj_lib::backend::CommitId;
use jj_lib::backend::TreeId;
use jj_lib::commit::Commit;
use jj_lib::merge::Merge;
use jj_lib::merged_tree::MergedTree;
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_store::OpStoreError;
use jj_lib::op_store::OperationId;
use jj_lib::operation::Operation;
use jj_lib::ref_name::WorkspaceName;
use jj_lib::repo::ReadonlyRepo;
use jj_lib::repo::Repo as _;
use jj_lib::repo_path::RepoPathBuf;
use jj_lib::store::Store;
use jj_lib::transaction::UnpublishedOperation;
use jj_lib::working_copy::LockedWorkingCopy as _;
use jj_lib::workspace::LockedWorkspace;
use jj_lib::workspace::Workspace;
use pollster::FutureExt as _;

use super::HeldNotices;
use super::KeptNotice;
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
///
/// What to tell the user goes to `notices`.
///
/// # Errors
///
/// An error publishing the operation leaves the record, and the snapshot
/// or attach fails with it: publishing again later is safe, and the record
/// holds the only trace of writes that jjfsd retired. Except:
///
/// * in jj-server, another machine moved the workspace's record, which
///   refuses this operation for good: the record is dropped;
/// * with the local stores, the operation can't be read any more (`jj op
///   abandon`, `jj util gc`): the writes, which are in the tree jjfsd
///   serves, are recorded again (see [`record_lost_writes`]).
pub(crate) fn settle_pending(
    workspace: &mut Workspace,
    key: &WorkspaceKey,
    served: &[u8],
    settings: &jj_lib::settings::UserSettings,
    notices: &mut Vec<String>,
) -> Result<bool, DaemonError> {
    let repo_loader = workspace.repo_loader().clone();
    let name = workspace.workspace_name().to_owned();
    // In jj-server, publishing the operation moves the workspace's record.
    let claim = crate::server::Claim::of(workspace, settings)?;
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
                if let Err(err) =
                    crate::publish::publish_written_operation(&repo_loader, id, claim.as_ref())
                {
                    let lost = claim.is_none() && is_lost(&repo_loader, id);
                    // Publishing again later is safe, and the record holds
                    // the only trace of writes that jjfsd retired: it stays,
                    // unless another machine moved the workspace's record in
                    // jj-server, which refuses this operation for good, or
                    // the operation is gone.
                    if !lost
                        && (claim.is_none()
                            || err.reason != crate::server::WORKSPACE_MOVED_ON_SERVER)
                    {
                        return Err(DaemonError {
                            message: format!(
                                "Cannot publish operation {}, whose checkout jjfsd applied: {}. \
                                 The mount keeps the writes, and jj-daemon publishes the \
                                 operation at the next snapshot",
                                id.hex(),
                                err.message
                            ),
                            ..err
                        });
                    }
                    if lost {
                        let old_tree = wc.old_tree().clone();
                        let old_commit_id = wc.old_commit_id().cloned();
                        if let Some((operation_id, commit_id)) = record_lost_writes(
                            &repo_loader,
                            &name,
                            &old_tree,
                            old_commit_id.as_ref(),
                            &pending,
                        )? {
                            let notice = format!(
                                "Operation {}, which recorded the mount's writes, can't be read \
                                 any more; jj-daemon recorded the writes again in @ (operation {})",
                                short_hex(&id.hex()),
                                short_hex(&operation_id.hex()),
                            );
                            eprintln!(
                                "jj-daemon: workspace {} of repository {}: {notice}",
                                key.1, key.0
                            );
                            notices.push(notice);
                            wc.set_tree(pending.tree);
                            wc.set_commit_id(Some(commit_id));
                            locked.finish(operation_id).block_on().map_err(backend)?;
                            return Ok(true);
                        }
                    }
                    // Failing here would fail every later snapshot and attach
                    // the same way: drop the record, and say what is lost.
                    log_unpublishable(key, id, &err);
                    notices.push(format!(
                        "Warning: Operation {}, whose checkout the mount applied, can't be \
                         published ({}); the mount follows @",
                        short_hex(&id.hex()),
                        err.message
                    ));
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

/// Whether operation `id` is gone from the operation store: it can't be
/// published, ever.
fn is_lost(repo_loader: &jj_lib::repo::RepoLoader, id: &OperationId) -> bool {
    matches!(
        repo_loader.load_operation(id).block_on(),
        Err(OpStoreError::ObjectNotFound { .. })
    )
}

/// Records again, on the head, the writes of a pending snapshot whose
/// checkout jjfsd applied but whose operation is gone. jjfsd serves
/// `pending.tree`, which is `wc_tree` (the working copy's tree) with the
/// writes; they are merged three ways into `@` (`@`'s tree, `wc_tree` as the
/// base, `pending.tree`) in a new "snapshot working copy" operation, which
/// is published. Returns that operation (or the head's, if `@` has the
/// writes already) and the commit the working copy records with
/// `pending.tree` (what jjfsd serves): the lost snapshot's commit, if its
/// change has exactly one visible commit at the head (`@`, which may have
/// moved since), so that the next snapshot merges later writes into `@`
/// against that tree and brings the mount to `@`. Otherwise (another mount
/// abandoned the change, or it is divergent), the new `@`: later writes go
/// into `@`, not into a commit of that change.
///
/// Returns None if the record isn't a snapshot of the working copy's change
/// (its commit is another change, or unknown, as for a command such as `jj
/// new`): its tree holds no writes of the mount's own, only the command's
/// changes, which are gone with its operation.
fn record_lost_writes(
    repo_loader: &jj_lib::repo::RepoLoader,
    name: &jj_lib::ref_name::WorkspaceName,
    wc_tree: &MergedTree,
    wc_commit_id: Option<&CommitId>,
    pending: &Pending,
) -> Result<Option<(OperationId, CommitId)>, DaemonError> {
    let store = repo_loader.store();
    let (Some(pending_id), Some(wc_id)) = (&pending.commit_id, wc_commit_id) else {
        return Ok(None);
    };
    let (Ok(pending_commit), Ok(wc_commit)) =
        (store.get_commit(pending_id), store.get_commit(wc_id))
    else {
        return Ok(None);
    };
    if pending_commit.change_id() != wc_commit.change_id() {
        return Ok(None);
    }
    let head = repo_loader
        .load_at_head(Some(name))
        .block_on()
        .map_err(backend)?;
    let Some(head_wc_id) = head.view().get_wc_commit_id(name) else {
        return Ok(None);
    };
    let head_wc = store.get_commit(head_wc_id).map_err(backend)?;
    let new_tree = MergedTree::merge(Merge::from_vec(vec![
        (head_wc.tree(), head_wc.conflict_label()),
        (wc_tree.clone(), "the mount's base".to_owned()),
        (pending.tree.clone(), "the mount's writes".to_owned()),
    ]))
    .block_on()
    .map_err(backend)?;
    let one_visible = head
        .resolve_change_id(pending_commit.change_id())
        .block_on()
        .map_err(backend)?
        .is_some_and(|targets| targets.visible_with_offsets().count() == 1);
    let recorded = |at: &CommitId| {
        if one_visible {
            pending_id.clone()
        } else {
            at.clone()
        }
    };
    if new_tree.tree_ids_and_labels() == head_wc.tree().tree_ids_and_labels() {
        return Ok(Some((head.op_id().clone(), recorded(head_wc.id()))));
    }
    let mut tx = head.start_transaction();
    tx.set_is_snapshot(true);
    let new_at = async {
        let new_at = tx
            .repo_mut()
            .rewrite_commit(&head_wc)
            .await
            .set_tree(new_tree)
            .write()
            .await?;
        tx.repo_mut().rebase_descendants().await?;
        Ok::<_, jj_lib::backend::BackendError>(new_at)
    }
    .block_on()
    .map_err(backend)?;
    let unpublished = tx
        .write("snapshot working copy")
        .block_on()
        .map_err(backend)?;
    let repo = crate::publish::publish_operation(unpublished)?;
    Ok(Some((repo.op_id().clone(), recorded(new_at.id()))))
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
/// there with a snapshot (which never checks out over jjfsd's writes).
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
    // No command to tell: the next one gets the notices.
    let mut notices = vec![];
    let settled = settle_pending(
        &mut workspace,
        &workspace_key,
        root,
        &invocation.settings,
        &mut notices,
    );
    daemon.vfs.queue_notices(
        &workspace_key,
        notices
            .iter()
            .map(|notice| KeptNotice::plain(earlier(notice)))
            .collect(),
    );
    if !settled? {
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
         checkout jjfsd didn't apply. It may hold writes jjfsd reported and then lost; inspect it \
         with `jj op show {}` or bring it back with `jj op restore {}`",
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
/// jj-daemon doesn't know and the store doesn't have.
pub(crate) const UNKNOWN_BASE: &str = "VFS_UNKNOWN_BASE";

/// The tree a snapshot's writes are on, when it is neither the tree
/// jj-daemon last checked out on jjfsd nor `@`'s: read from the store as a
/// resolved tree (jjfsd only serves conflict-free trees), so that the writes
/// can be merged into `@` with it as the base.
///
/// # Errors
///
/// `VFS_UNKNOWN_BASE` if the store doesn't have it: jj-daemon can't tell
/// what the writes change. jjfsd keeps them, and only stopping jjfsd and
/// starting it again drops them (a checkout from jj-daemon would retire them, but jj-daemon
/// checks out over writes only once it has recorded them), so the hint says
/// to copy the files out, stop jjfsd and start it again, and copy them back.
fn unknown_base_tree(
    store: &Arc<Store>,
    result: &jjfsd_proto::v1alpha::SnapshotResult,
) -> Result<MergedTree, DaemonError> {
    let id = TreeId::new(result.base_root_tree_id.clone());
    match store.get_tree(RepoPathBuf::root(), &id).block_on() {
        Ok(_) => Ok(MergedTree::resolved(store.clone(), id)),
        Err(BackendError::ObjectNotFound { .. }) => Err(DaemonError {
            hints: vec![
                "To record them: copy these files out of the mount, then stop jjfsd and start it \
                 again on the same mount. It starts on @ and drops the writes (it moves their \
                 bytes to a `lost-*` folder in its state directory). Then copy the files back: \
                 they are writes on @, which the next command records"
                    .to_owned(),
            ],
            ..DaemonError::precondition(
                UNKNOWN_BASE,
                format!(
                    "The mount has writes on an unknown tree, which is neither the tree jj-daemon \
                     last checked out there nor @'s, and isn't in the repository, so jj-daemon \
                     can't tell what they change: {}. The writes are safe in the mount, which \
                     keeps them as they are",
                    written_paths(&result.entries)
                ),
            )
        }),
        Err(err) => Err(backend(err)),
    }
}

/// The notice that a snapshot's writes on a tree jj-daemon didn't know
/// there were merged into `@`.
fn merged_from_unknown_base(
    entries: &[jjfsd_proto::v1alpha::ChangedEntry],
    conflicts: bool,
) -> String {
    let conflicts = if conflicts {
        format!(
            ", and they conflict with @'s changes: {CONFLICTS}, which the mount shows with markers"
        )
    } else {
        String::new()
    };
    format!(
        "{WARNING}The mount's writes ({}) were on a tree jj-daemon hadn't checked out there \
         (neither the last tree it checked out nor @'s); they were merged into @, with that tree \
         as the base{conflicts}",
        written_paths(entries)
    )
}

/// What a snapshot did.
pub(crate) struct Snapshotted {
    /// The repository at the operation the working copy records now.
    pub repo: Arc<ReadonlyRepo>,
    /// Whether a tree was checked out on jjfsd.
    pub checked_out: bool,
    /// Whether the mount had to follow `@`, but jjfsd refused because of a
    /// write since the snapshot (see [`follow`]): the working copy stays
    /// where it was, and the next snapshot records the write.
    pub follow_skipped: bool,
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
/// strict checkout, skipped if jjfsd has writes since the snapshot; see
/// [`follow`]). Changes are recorded
/// against the tree they were written on and merged into the current `@`
/// (see [`record_writes`]).
///
/// A command's snapshot: the notices it hands the command go into `held`,
/// which the command gives back when it ends (see
/// [`super::VfsState::command_ended`]).
///
/// Caller holds the workspace lock and the workspace's command lock.
pub(crate) fn snapshot(
    daemon: &Daemon,
    workspace: &mut Workspace,
    invocation: &Invocation,
    notices: &mut Vec<String>,
    held: &mut HeldNotices,
) -> Result<Arc<ReadonlyRepo>, DaemonError> {
    let load_head = |workspace: &Workspace, notices: &mut Vec<String>| {
        engine::load_repo_reporting(workspace, invocation, notices)
    };
    snapshot_to(daemon, workspace, invocation, notices, &load_head, held).map(|done| done.repo)
}

/// [`snapshot`], to the head that `load_head` loads.
///
/// The notices of earlier background snapshots, which had no command to
/// tell, come first (see [`background_snapshot`]). They and the snapshot's
/// own warnings go into `held`, the command's: if the command fails, it
/// queues them again, and no other request touches them meanwhile.
pub(crate) fn snapshot_to(
    daemon: &Daemon,
    workspace: &mut Workspace,
    invocation: &Invocation,
    notices: &mut Vec<String>,
    load_head: &LoadHead<'_>,
    held: &mut HeldNotices,
) -> Result<Snapshotted, DaemonError> {
    let key = key_of_invocation(invocation);
    let queued = daemon.vfs.take_notices(&key);
    let mut own = vec![];
    let result = snapshot_once(daemon, workspace, invocation, &mut own, load_head);
    let name = workspace.workspace_name();
    let own_warnings = own
        .iter()
        .filter(|notice| notice.starts_with(WARNING))
        .cloned();
    match &result {
        Ok(done) => {
            let queued = fresh(queued, &done.repo);
            notices.extend(queued.iter().map(|notice| notice.text.clone()));
            held.hold(&key, queued);
            held.hold(&key, kept(own_warnings, Some(&done.repo), name));
        }
        Err(_) => {
            held.hold(&key, queued);
            held.hold(&key, kept(own_warnings, None, name));
        }
    }
    notices.extend(own);
    result
}

/// [`snapshot_to`], without the queued notices.
fn snapshot_once(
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
    if !settle_pending(
        workspace,
        &key,
        &result.base_root_tree_id,
        &invocation.settings,
        notices,
    )? {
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
    // In jj-server, publishing the writes moves the workspace's record.
    let claim = crate::server::Claim::of(workspace, &invocation.settings)?;
    let locked = workspace
        .start_working_copy_mutation()
        .block_on()
        .map_err(backend)?;
    let Some(revsets) = revsets else {
        let followed = match wc_commit {
            Some(wc_commit) => follow(
                daemon,
                &key,
                locked,
                &repo,
                &wc_commit,
                &result.base_root_tree_id,
            )?,
            None => Some(false),
        };
        return Ok(Snapshotted {
            repo,
            checked_out: followed.unwrap_or(false),
            follow_skipped: followed.is_none(),
        });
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
        claim.as_ref(),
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

impl Recorded {
    /// The operation to publish, if any.
    fn operation(&self) -> Option<&Operation> {
        match self {
            Self::Nothing => None,
            Self::Linear(unpublished) => Some(unpublished.operation()),
            Self::Merged(merged) => Some(merged.operation()),
        }
    }

    /// Keeps the operation in the stores, unpublished.
    fn leave_unpublished(self) {
        if let Self::Linear(unpublished) = self {
            drop(unpublished.leave_unpublished());
        }
    }
}

/// Records the writes of a snapshot (`result`) and brings the working copy
/// and jjfsd's view to the resulting `@`:
///
/// 1. The writes' base is the commit C whose tree jjfsd's base names: the
///    working copy's commit (normally), or `@` at head. On any other tree
///    in the store, the writes are applied to that tree and merged into
///    `@`'s tree three ways, with that tree as the base, with a notice; from
///    there on they are writes on `@` (C is `@`). A tree the store doesn't
///    have is an error that names the problem, and jjfsd keeps the writes
///    (see [`unknown_base_tree`]).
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
///
/// In jj-server (`claim`), the workspace's record must be at an operation
/// the new one builds on: checked before jjfsd checks out, and moved with
/// the publish, in one jj-server call. If another machine moved the record
/// meanwhile, the snapshot fails with `WORKSPACE_MOVED_ON_SERVER`; after
/// the checkout, its operation is logged and dropped, and the mount follows
/// `@` at the next snapshot.
#[expect(clippy::too_many_arguments)]
fn record_writes(
    daemon: &Daemon,
    name: &WorkspaceName,
    invocation: &Invocation,
    mut locked: LockedWorkspace<'_>,
    head: Arc<ReadonlyRepo>,
    immutability: &Immutability<'_>,
    claim: Option<&crate::server::Claim>,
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
    let (base_commit, base_tree, base_root, base_operation, unknown_base) =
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
            (commit, recorded_tree, recorded_root, operation_id, None)
        } else if result.base_root_tree_id == head_root.to_bytes() {
            (
                head_wc.clone(),
                head_wc.tree(),
                head_root,
                head.op_id().clone(),
                None,
            )
        } else {
            // A third tree: merged into `@` below, they are writes on `@`.
            let tree = unknown_base_tree(&store, result)?;
            (
                head_wc.clone(),
                head_wc.tree(),
                head_root,
                head.op_id().clone(),
                Some(tree),
            )
        };
    let apply = |base: &MergedTree, root: &TreeId| {
        apply_changes(base, root, &result.entries)
            .block_on()
            .map_err(|err| match err {
                ApplyError::Invalid { .. } => DaemonError::invalid("VFS_INVALID_SNAPSHOT", err),
                // The store failed, not jjfsd's entries.
                ApplyError::Backend(err) => backend(err),
            })
    };
    let with_writes = match &unknown_base {
        None => apply(&base_tree, &base_root)?,
        Some(unknown) => {
            let unknown_root = TreeId::new(result.base_root_tree_id.clone());
            let written = apply(unknown, &unknown_root)?;
            MergedTree::merge(Merge::from_vec(vec![
                (head_wc.tree(), head_wc.conflict_label()),
                (unknown.clone(), "the mount's base".to_owned()),
                (written, "the mount's writes".to_owned()),
            ]))
            .block_on()
            .map_err(backend)?
        }
    };
    // New conflicts in `@` from merging writes on an unknown base.
    let unknown_base_conflicts =
        unknown_base.is_some() && with_writes.has_conflict() && !head_wc.tree().has_conflict();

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
        // New conflicts in `@` from merging the writes deserve a word.
        let new_tree_conflicts = new_tree.has_conflict() && !target.tree().has_conflict();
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
        if at
            && new_tree_conflicts
            && unknown_base.is_none()
            && !matches!(recorded, Recorded::Nothing)
        {
            notice = Some(format!(
                "{WARNING}The mount's writes ({}) conflict with changes made to @ in another \
                 mount or workspace: {CONFLICTS}, which the mount shows with markers",
                written_paths(&result.entries),
            ));
        }
        if !at && !matches!(recorded, Recorded::Nothing) {
            let place = if on_top {
                "a new commit on top of the immutable commit of the change they were made on"
            } else {
                "the change they were made on"
            };
            notice = Some(went_elsewhere(&result.entries, &written_to, place));
        }
        (recorded, wc_id)
    } else {
        // Fallback: a rewrite of C where it is visible, merged with the
        // head. If that operation is gone (`jj op abandon`, `jj util gc`),
        // on the head instead.
        let (base_operation, operation) =
            match repo_loader.load_operation(&base_operation).block_on() {
                Ok(operation) => (base_operation, operation),
                Err(err) => {
                    eprintln!(
                        "jj-daemon: workspace {} of repository {}: cannot load operation {} \
                         ({err}); recording the mount's writes on the head",
                        key.1,
                        key.0,
                        base_operation.hex()
                    );
                    (head.op_id().clone(), head.operation().clone())
                }
            };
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
            // On a conflict over the workspace's `@`, the merge keeps the
            // first side's. The snapshot first only if the head's `@` is
            // what jj-lib put in place of C when it was abandoned (or a
            // rewrite of C): the mount keeps serving the writes. Otherwise
            // another mount moved `@` on purpose (`jj new`, `jj edit`, which
            // abandon an empty `@`), and that move stands: the writes stay
            // in their change, with a notice, as in stock jj.
            let head_wc = store
                .get_commit(&wc_commit_of(head.view(), &name)?)
                .map_err(backend)?;
            let keep_head_at =
                !replaces_or_rewrites(head.as_ref(), base_repo.as_ref(), &base_commit, &head_wc)?;
            let mut operations = vec![written.operation().clone(), head.operation().clone()];
            if keep_head_at {
                operations.reverse();
            }
            let (merged, _) = repo_loader
                .merge_operations(
                    operations,
                    Some(&name),
                    Some("reconcile divergent operations"),
                    invocation
                        .attributes
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone())),
                )
                .block_on()
                .map_err(backend)?;
            if keep_head_at {
                // The commit with the writes, as the merge left it.
                let written_to = store.get_commit(&wc_id).map_err(backend)?;
                let written_to = merged
                    .resolve_change_id(written_to.change_id())
                    .block_on()
                    .map_err(backend)?
                    .and_then(|targets| {
                        let visible: Vec<_> = targets.visible_with_offsets().collect();
                        match &visible[..] {
                            [(_, id)] => store.get_commit(id).ok(),
                            _ => None,
                        }
                    })
                    .unwrap_or(written_to);
                let place = if written_to.change_id() == base_commit.change_id() {
                    "the change they were made on"
                } else {
                    "a new commit on top of the immutable commit they were made on"
                };
                notice = Some(went_elsewhere(&result.entries, &written_to, place));
            }
            let wc_id = wc_commit_of(merged.view(), &name)?;
            (Recorded::Merged(merged), wc_id)
        }
    };

    if unknown_base.is_some() && notice.is_none() && recorded.operation().is_some() {
        notice = Some(merged_from_unknown_base(
            &result.entries,
            unknown_base_conflicts,
        ));
    }

    // In jj-server, the record must be at an operation this one builds on,
    // checked before jjfsd changes anything.
    let checked = match (claim, recorded.operation()) {
        (Some(claim), Some(operation)) => match claim.check(operation) {
            Ok(checked) => Some(checked),
            Err(err) => {
                recorded.leave_unpublished();
                return Err(err);
            }
        },
        _ => None,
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
    // Known gap: writes after the snapshot stay on top of the new tree. If
    // that isn't C's tree with the snapshot's writes (the writes were
    // merged into a moved `@`, or went elsewhere), a later write lands on
    // top of the new tree's version of its file, and the next snapshot
    // records it as an edit of that version. jjfsd's checkout can't both
    // retire the snapshot's writes and refuse later ones, so closing this
    // takes two checkouts (C's tree with the writes, keeping later ones,
    // then a strict one of `@`'s tree).
    if let Err(err) = control::checkout(daemon, key, root, Some(result.snapshot_gen)) {
        if let Recorded::Linear(unpublished) = recorded {
            // Kept in the stores, but not published (until the re-attach).
            drop(unpublished.leave_unpublished());
        }
        if err.is_uncertain() {
            // The re-attach publishes it.
            return Err(uncertain_checkout(err));
        }
        vfs_locked(&mut locked).clear_pending().map_err(backend)?;
        return Err(control_error(err));
    }
    // Publish; in jj-server, with the record's move.
    let published = match recorded {
        Recorded::Nothing => Ok(head),
        Recorded::Linear(unpublished) => match claim.zip(checked.as_ref()) {
            Some((claim, checked)) => {
                let written = unpublished.leave_unpublished();
                claim
                    .publish(checked, written.operation())
                    .map(|()| written)
            }
            None => Ok(crate::publish::publish_operation(unpublished)?),
        },
        Recorded::Merged(merged) => match claim.zip(checked.as_ref()) {
            Some((claim, checked)) => claim.publish(checked, merged.operation()).map(|()| merged),
            None => {
                crate::publish::publish_written_operation(&repo_loader, merged.op_id(), None)?;
                Ok(merged)
            }
        },
    };
    let repo = match published {
        Ok(repo) => repo,
        Err(err) => {
            if err.reason == crate::server::WORKSPACE_MOVED_ON_SERVER {
                // Another client moved the record after the check: jjfsd
                // serves the new tree, but its operation can't be
                // published. The working copy stays where it was.
                if let Some(pending) = vfs_locked(&mut locked).pending().cloned() {
                    log_dropped(key, &pending);
                }
                vfs_locked(&mut locked).clear_pending().map_err(backend)?;
            }
            return Err(err);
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
            follow_skipped: false,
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

/// How a notice that is a warning starts: unlike status lines, `--quiet`
/// keeps it.
pub(crate) const WARNING: &str = "Warning: ";

/// What the warning about new conflicts in `@` says; [`fresh`] drops it
/// once the change the writes were merged into has none.
pub(crate) const CONFLICTS: &str = "@ now has conflicts";

/// A notice of a snapshot no command waited for, as the next command shows
/// it: a warning says that it happened before that command.
fn earlier(notice: &str) -> String {
    match notice.strip_prefix(WARNING) {
        Some(rest) if !rest.starts_with(EARLIER) => format!("{WARNING}{EARLIER}{rest}"),
        _ => notice.to_owned(),
    }
}

/// How [`earlier`] marks a warning.
const EARLIER: &str = "Before this command, in the background: ";

/// `queued`, without the warnings that are no longer true in `repo`: new
/// conflicts in the change the writes were merged into, when no visible
/// commit of that change has conflicts any more (the mount resolved them,
/// or the change was abandoned). The change may not be `@` any more: `@`
/// may have moved on since, and the conflicts are still there.
pub(crate) fn fresh(queued: Vec<KeptNotice>, repo: &ReadonlyRepo) -> Vec<KeptNotice> {
    let conflicted = |change_id: &ChangeId| {
        let Ok(targets) = repo.resolve_change_id(change_id).block_on() else {
            // Can't tell: keep the warning.
            return true;
        };
        targets.is_some_and(|targets| {
            targets.visible_with_offsets().any(|(_, id)| {
                repo.store()
                    .get_commit(id)
                    .map_or(true, |commit| commit.has_conflict())
            })
        })
    };
    queued
        .into_iter()
        .filter(|notice| notice.conflicts_in.as_ref().is_none_or(conflicted))
        .collect()
}

/// `notices`, kept for a later command. The warning about new conflicts in
/// `@` keeps the change of `@` in `repo` (the repository after the snapshot
/// that merged the writes into `@`), for [`fresh`]; without `repo` (the
/// snapshot failed), it stays until a command shows it.
fn kept(
    notices: impl IntoIterator<Item = String>,
    repo: Option<&ReadonlyRepo>,
    name: &WorkspaceName,
) -> Vec<KeptNotice> {
    let change_of_at = repo.and_then(|repo| {
        let id = repo.view().get_wc_commit_id(name)?;
        Some(repo.store().get_commit(id).ok()?.change_id().clone())
    });
    notices
        .into_iter()
        .map(|text| KeptNotice {
            conflicts_in: change_of_at.clone().filter(|_| text.contains(CONFLICTS)),
            text,
        })
        .collect()
}

/// The notice for writes that went into `written_to`, at `place`, instead
/// of `@`.
fn went_elsewhere(
    entries: &[jjfsd_proto::v1alpha::ChangedEntry],
    written_to: &Commit,
    place: &str,
) -> String {
    format!(
        "{WARNING}The mount's writes ({}) went into commit {} (change {}), {place}, which isn't @ \
         any more: @ moved, in another mount or workspace, before jj-daemon recorded them. The \
         mount now shows @",
        written_paths(entries),
        short_hex(&written_to.id().hex()),
        short_hex(&written_to.change_id().reverse_hex()),
    )
}

/// Whether `head_wc`, the workspace's `@` at `head`, is a rewrite of `base`
/// (of its change), or the commit jj-lib put in place of `base` when
/// another mount ran `jj abandon` on it: a new commit (not in `base_repo`,
/// where the writes were made), empty, without a description, on `base`'s
/// parents.
///
/// A `jj new` on `base`'s parents looks the same. It abandons `base` only
/// if `base` was discardable (empty, without a description); so for such
/// a `base`, the move is taken as the user's, and stands.
fn replaces_or_rewrites(
    head: &ReadonlyRepo,
    base_repo: &ReadonlyRepo,
    base: &Commit,
    head_wc: &Commit,
) -> Result<bool, DaemonError> {
    if head_wc.change_id() == base.change_id() {
        return Ok(true);
    }
    let replacement = head_wc.parent_ids() == base.parent_ids()
        && head_wc.description().is_empty()
        && !base_repo
            .index()
            .has_id(head_wc.id())
            .block_on()
            .map_err(backend)?
        && head_wc.is_empty(head.index()).block_on().map_err(backend)?;
    let discardable = base.description().is_empty()
        && base
            .is_empty(base_repo.index())
            .block_on()
            .map_err(backend)?;
    Ok(replacement && !discardable)
}

/// The first 12 digits of a hex id, as jj shows ids.
fn short_hex(hex: &str) -> &str {
    &hex[..hex.len().min(12)]
}

/// Without changes in the mount: brings the working copy and jjfsd's view
/// to `wc_commit`, `@` at `repo`'s operation. If the view (`base`) shows
/// another tree, `@`'s tree is checked out on jjfsd (recorded first, as for
/// a snapshot); then the working copy records `@`. Nothing to do: nothing
/// is written. Returns whether a tree was checked out, or None if the
/// follow was skipped.
///
/// The checkout is strict, as fetch's is. jjfsd keeps writes after a
/// snapshot (`keep_entries_after_gen`) only on top of the tree that
/// snapshot recorded; on another commit's tree, a write made between the
/// snapshot and the checkout would land on top of that commit's version of
/// the file, and the next snapshot would record it as an edit of it,
/// silently undoing the other side's change. So if jjfsd has such a write
/// (`DIRTY`), the follow is skipped: the working copy stays where it was,
/// and the next snapshot merges the write, made on that tree, into `@`.
fn follow(
    daemon: &Daemon,
    key: &WorkspaceKey,
    mut locked: LockedWorkspace<'_>,
    repo: &ReadonlyRepo,
    wc_commit: &Commit,
    base: &[u8],
) -> Result<Option<bool>, DaemonError> {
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
        if let Err(err) = control::checkout(daemon, key, root, None) {
            if err.is_uncertain() {
                return Err(uncertain_checkout(err));
            }
            vfs_locked(&mut locked).clear_pending().map_err(backend)?;
            if matches!(err, ControlFailure::Dirty(_)) {
                // A write since the snapshot: the next snapshot records it.
                return Ok(None);
            }
            return Err(control_error(err));
        }
    } else if wc.old_tree().tree_ids_and_labels() == tree.tree_ids_and_labels()
        && wc.old_commit_id() == Some(wc_commit.id())
        && wc.old_operation_id() == repo.op_id()
    {
        return Ok(Some(false));
    }
    let wc = vfs_locked(&mut locked);
    wc.set_tree(tree);
    wc.set_commit_id(Some(wc_commit.id().clone()));
    locked
        .finish(repo.op_id().clone())
        .block_on()
        .map_err(backend)?;
    Ok(Some(checked_out))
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
/// command lock, with the configuration of a command there. Its notices
/// (such as where writes went) wait for the workspace's next command. Call
/// from a blocking thread.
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
    // No command to tell: the next one gets the notices. The queued ones
    // stay as they are, for that command: they aren't this snapshot's.
    let mut notices = vec![];
    let load_head = |workspace: &Workspace, notices: &mut Vec<String>| {
        engine::load_repo_reporting(workspace, &invocation, notices)
    };
    let result = snapshot_once(daemon, &mut locked, &invocation, &mut notices, &load_head);
    // Also if the snapshot failed: what it did before (say, it recorded a
    // pending checkout's writes again) stays done.
    let repo = result.as_ref().ok().map(|done| done.repo.as_ref());
    let notices = kept(
        notices.iter().map(|notice| earlier(notice)),
        repo,
        locked.workspace_name(),
    );
    daemon.vfs.queue_notices(key, notices);
    result.map(drop)
}

#[cfg(test)]
mod tests;
