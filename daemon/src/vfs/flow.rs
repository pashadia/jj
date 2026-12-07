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
use jj_lib::op_store::OpStoreError;
use jj_lib::op_store::OperationId;
use jj_lib::operation::Operation;
use jj_lib::repo::ReadonlyRepo;
use jj_lib::repo::Repo as _;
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
            None => wc.old_operation_id().clone(),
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
/// writes already) and the lost snapshot's commit, of `@`'s change, which
/// the working copy records with `pending.tree` (what jjfsd serves): the
/// next snapshot then merges later writes into `@` against that tree, and
/// brings the mount to `@`.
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
    if new_tree.tree_ids_and_labels() == head_wc.tree().tree_ids_and_labels() {
        return Ok(Some((head.op_id().clone(), pending_id.clone())));
    }
    let mut tx = head.start_transaction();
    tx.set_is_snapshot(true);
    async {
        tx.repo_mut()
            .rewrite_commit(&head_wc)
            .await
            .set_tree(new_tree)
            .write()
            .await?;
        tx.repo_mut().rebase_descendants().await?;
        Ok::<_, jj_lib::backend::BackendError>(())
    }
    .block_on()
    .map_err(backend)?;
    let unpublished = tx
        .write("snapshot working copy")
        .block_on()
        .map_err(backend)?;
    let repo = crate::publish::publish_operation(unpublished)?;
    Ok(Some((repo.op_id().clone(), pending_id.clone())))
}

/// The first 12 digits of a hex id, as jj shows ids.
fn short_hex(hex: &str) -> &str {
    &hex[..hex.len().min(12)]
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
    if !settle_pending(
        &mut workspace,
        &workspace_key,
        root,
        &invocation.settings,
        &mut vec![],
    )? {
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
/// unpublished, may hold writes that jjfsd reported and then lost (in a
/// crash, say); the log line lets someone recover them by hand.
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

/// What the error for writes jj-daemon can't record yet says about them.
const WRITES_ARE_SAFE: &str = "The writes are safe in the mount, which keeps them as they are; \
                               jj-daemon records them once it can record writes on top of a \
                               working copy that moved";

/// Snapshots the VFS workspace `workspace`, in the order above, and returns
/// the repository at head after it. Without changes, nothing is written.
///
/// The snapshot also brings the working copy and jjfsd's view to `@` at
/// head: a pending checkout is settled from the snapshot's base, and
/// without changes, a working copy or a view behind `@` moves to it (a
/// strict checkout, skipped if jjfsd has writes since the snapshot; see
/// [`follow`]). With changes on a
/// moved `@`, the snapshot fails, and the writes stay in the mount.
///
/// Caller holds the workspace lock and the workspace's command lock.
pub(crate) fn snapshot(
    daemon: &Daemon,
    workspace: &mut Workspace,
    invocation: &Invocation,
    notices: &mut Vec<String>,
) -> Result<Arc<ReadonlyRepo>, DaemonError> {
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
    let repo = engine::load_repo_reporting(workspace, invocation, notices)?;
    let name = workspace.workspace_name().to_owned();
    // In jj-server, the snapshot moves the workspace's record there first.
    let claim = crate::server::Claim::of(workspace, &invocation.settings)?;
    let wc_commit = match repo.view().get_wc_commit_id(&name) {
        Some(id) => Some(repo.store().get_commit(id).map_err(backend)?),
        None => None,
    };
    let mut locked = workspace
        .start_working_copy_mutation()
        .block_on()
        .map_err(backend)?;
    if result.entries.is_empty() {
        if let Some(wc_commit) = wc_commit {
            follow(
                daemon,
                &key,
                locked,
                &repo,
                &wc_commit,
                &result.base_root_tree_id,
            )?;
        }
        return Ok(repo);
    }
    let wc_commit = wc_commit
        .ok_or_else(|| DaemonError::precondition("NO_WORKING_COPY", "The workspace has no @"))?;
    let old_tree = locked.locked_wc().old_tree().clone();
    let expected_root = flatten(&old_tree).block_on().map_err(backend)?;
    if result.base_root_tree_id != expected_root.to_bytes() {
        return Err(DaemonError::precondition(
            "VFS_BASE_MISMATCH",
            format!(
                "The mount has writes on another tree than the one jj-daemon last checked out \
                 there, which jj-daemon can't record yet: {}. {WRITES_ARE_SAFE}",
                written_paths(&result.entries)
            ),
        ));
    }
    if wc_commit.tree().tree_ids_and_labels() != old_tree.tree_ids_and_labels() {
        return Err(DaemonError::precondition(
            "VFS_STALE",
            format!(
                "@ changed (in another mount or workspace) since the mount last checked it out, \
                 and the mount has writes that jj-daemon can't record on top of the new @ yet: \
                 {}. {WRITES_ARE_SAFE}",
                written_paths(&result.entries)
            ),
        ));
    }
    let new_tree = vfs_locked(&mut locked)
        .apply(&expected_root, &result.entries)
        .block_on()
        .map_err(|err| match err {
            ApplyError::Invalid { .. } => DaemonError::invalid("VFS_INVALID_SNAPSHOT", err),
            // The store failed, not jjfsd's entries.
            ApplyError::Backend(err) => backend(err),
        })?;
    // Write the trees, the commit and the operation, unpublished.
    let mut new_commit_id = wc_commit.id().clone();
    let unpublished = if new_tree.tree_ids_and_labels() == old_tree.tree_ids_and_labels() {
        None
    } else {
        let mut tx = engine::start_transaction(&repo, invocation, &name);
        tx.set_is_snapshot(true);
        let new_commit = async {
            let new_commit = tx
                .repo_mut()
                .rewrite_commit(&wc_commit)
                .await
                .set_tree(new_tree.clone())
                .write()
                .await?;
            tx.repo_mut().rebase_descendants().await?;
            Ok::<_, jj_lib::backend::BackendError>(new_commit)
        }
        .block_on()
        .map_err(backend)?;
        new_commit_id = new_commit.id().clone();
        Some(
            tx.write("snapshot working copy")
                .block_on()
                .map_err(backend)?,
        )
    };
    // In jj-server, the record must be at an operation this snapshot builds
    // on, checked before jjfsd changes anything. The record moves with the
    // publish below, in one jj-server call.
    let checked = match claim
        .as_ref()
        .zip(unpublished.as_ref())
        .map(|(claim, written)| claim.check(written.operation()))
        .transpose()
    {
        Ok(checked) => checked,
        Err(err) => {
            if let Some(unpublished) = unpublished {
                // Kept in the stores, but not published.
                drop(unpublished.leave_unpublished());
            }
            return Err(err);
        }
    };
    // Check out the new tree on jjfsd: it retires the entries the snapshot
    // saw, and keeps later ones.
    let root = flatten(&new_tree).block_on().map_err(backend)?.to_bytes();
    // Recorded first: if jjfsd applies the checkout but its answer is lost,
    // its next attach tells, and the operation is published then.
    vfs_locked(&mut locked)
        .record_pending(Pending {
            operation_id: unpublished
                .as_ref()
                .map(|unpublished| unpublished.operation().id().clone()),
            root: root.clone(),
            tree: new_tree.clone(),
            commit_id: Some(new_commit_id.clone()),
        })
        .map_err(backend)?;
    if let Err(err) = control::checkout(daemon, &key, root, Some(result.snapshot_gen)) {
        if let Some(unpublished) = unpublished {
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
    // Publish.
    let repo = match (unpublished, claim.as_ref().zip(checked.as_ref())) {
        (Some(unpublished), Some((claim, checked))) => {
            let written = unpublished.leave_unpublished();
            if let Err(err) = claim.publish(checked, written.operation()) {
                if err.reason == crate::server::WORKSPACE_MOVED_ON_SERVER {
                    // Another client moved the record after the check: jjfsd
                    // serves the new tree, but its operation can't be
                    // published. The working copy stays where it was.
                    if let Some(pending) = vfs_locked(&mut locked).pending().cloned() {
                        log_dropped(&key, &pending);
                    }
                    vfs_locked(&mut locked).clear_pending().map_err(backend)?;
                }
                return Err(err);
            }
            written
        }
        (Some(unpublished), None) => crate::publish::publish_operation(unpublished)?,
        (None, _) => repo,
    };
    vfs_locked(&mut locked).set_commit_id(Some(new_commit_id));
    locked
        .finish(repo.op_id().clone())
        .block_on()
        .map_err(backend)?;
    Ok(repo)
}

/// Without changes in the mount: brings the working copy and jjfsd's view
/// to `wc_commit`, `@` at `repo`'s operation. If the view (`base`) shows
/// another tree, `@`'s tree is checked out on jjfsd (recorded first, as for
/// a snapshot); then the working copy records `@`. Nothing to do: nothing
/// is written.
///
/// The checkout is strict, as fetch's is. jjfsd keeps writes after a
/// snapshot (`keep_entries_after_gen`) only on top of the tree that
/// snapshot recorded; on another commit's tree, a write made between the
/// snapshot and the checkout would land on top of that commit's version of
/// the file, and the next snapshot would record it as an edit of it,
/// silently undoing the other side's change. So if jjfsd has such a write
/// (`DIRTY`), the follow is skipped: the working copy stays where it was,
/// and the next snapshot sees the write on the tree it was made on.
fn follow(
    daemon: &Daemon,
    key: &WorkspaceKey,
    mut locked: LockedWorkspace<'_>,
    repo: &ReadonlyRepo,
    wc_commit: &Commit,
    base: &[u8],
) -> Result<(), DaemonError> {
    let tree = wc_commit.tree();
    let root = flatten(&tree).block_on().map_err(backend)?.to_bytes();
    let wc = vfs_locked(&mut locked);
    if root != base {
        wc.record_pending(Pending {
            operation_id: None,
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
                return Ok(());
            }
            return Err(control_error(err));
        }
    } else if wc.old_tree().tree_ids_and_labels() == tree.tree_ids_and_labels()
        && wc.old_commit_id() == Some(wc_commit.id())
        && wc.old_operation_id() == repo.op_id()
    {
        return Ok(());
    }
    let wc = vfs_locked(&mut locked);
    wc.set_tree(tree);
    wc.set_commit_id(Some(wc_commit.id().clone()));
    locked
        .finish(repo.op_id().clone())
        .block_on()
        .map_err(backend)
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
