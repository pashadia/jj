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

use std::path::Path;
use std::path::PathBuf;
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
use super::working_copy::PendingKind;
use super::working_copy::VFS_WORKING_COPY_TYPE;
use super::working_copy::VfsWorkingCopy;
use super::working_copy::apply_changes;
use crate::engine;
use crate::error::DaemonError;
use crate::fs_util::DirSync;
use crate::invocation::Invocation;
use crate::publish::BeforePublishError;
use crate::service::Daemon;
use crate::stats::BackgroundSnapshot;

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
        ControlFailure::NotAttached | ControlFailure::Settings(_) => {
            tonic::Code::FailedPrecondition
        }
        ControlFailure::Dirty(_) => tonic::Code::Aborted,
        _ => tonic::Code::Unavailable,
    };
    let reason = match err {
        ControlFailure::NotAttached => "VFS_NOT_ATTACHED",
        ControlFailure::Dirty(_) => "VFS_FILES_CHANGED",
        _ => "VFS_CONTROL_FAILED",
    };
    // About the failed snapshot or checkout only: the operation log may
    // have changed before it (say, operation heads were merged).
    let hint = match err {
        // jj-daemon already waited a moment for jjfsd to attach again.
        ControlFailure::NotAttached => Some(
            "If its mount is running, jjfsd reconnects by itself: wait a moment and run the \
             command again.",
        ),
        // Before the snapshot request, which was not sent.
        ControlFailure::Settings(_) => Some(
            "The ignore settings for jjfsd could not be read (an ignore file, the git \
             configuration or the workspace), so nothing was snapshotted and the mount is \
             unchanged. Fix what the error names and run the command again.",
        ),
        // Only the command's strict checkout is refused as dirty, after its
        // snapshot was recorded and published.
        ControlFailure::Dirty(_) => Some(
            "Files changed in the mount while the command ran, so the command wasn't applied. \
             Changes made before it are recorded. Run the command again.",
        ),
        ControlFailure::Failed(_) => Some(
            "The mount still shows the files it showed before. Run the command again; if jjfsd \
             keeps failing, check its log.",
        ),
        // The answer was lost or late: jj-daemon dropped the connection
        // (`close_if_uncertain`).
        _ if err.is_uncertain() => Some(
            "jj-daemon dropped its connection to jjfsd, which reconnects by itself. Wait a moment \
             and run the command again.",
        ),
        // Any other failure: the request didn't reach jjfsd.
        _ => Some(
            "jjfsd didn't take the request, so the mount is unchanged. Wait a moment and run the \
             command again; if it keeps failing, check jjfsd's log.",
        ),
    };
    let hints = hint.into_iter().map(str::to_owned).collect();
    DaemonError {
        hints,
        ..DaemonError::new(code, reason, err)
    }
}

/// An internal error: a store or the working copy failed.
pub(super) fn backend(err: impl std::error::Error + 'static) -> DaemonError {
    DaemonError::from_store_error(&err)
}

/// The VFS working copy of a locked VFS workspace.
pub(super) fn vfs_locked<'a>(locked: &'a mut LockedWorkspace<'_>) -> &'a mut LockedVfsWorkingCopy {
    locked
        .locked_wc()
        .downcast_mut::<LockedVfsWorkingCopy>()
        .expect("a VFS workspace has a VFS working copy")
}

/// The error for a checkout jjfsd may or may not have applied.
pub(crate) fn uncertain_checkout(err: ControlFailure) -> DaemonError {
    DaemonError {
        hints: vec![
            "Once jjfsd's mount is running again, run `jj status` to see where the workspace is."
                .to_owned(),
        ],
        ..DaemonError::new(
            tonic::Code::Unavailable,
            CHECKOUT_UNCERTAIN,
            format!(
                "{err}. jjfsd may have applied the checkout; jj-daemon settles it (and publishes \
                 its operation, if any) when jjfsd attaches again"
            ),
        )
    }
}

/// Where a working copy keeps the record of a checkout sent to jjfsd: the
/// working copy itself, or its locked form.
trait PendingRecord {
    fn record(&mut self, pending: Pending) -> Result<(), DaemonError>;
    fn clear(&mut self) -> Result<(), DaemonError>;
}

impl PendingRecord for LockedVfsWorkingCopy {
    fn record(&mut self, pending: Pending) -> Result<(), DaemonError> {
        self.record_pending(pending, DirSync::Warn).map_err(backend)
    }

    fn clear(&mut self) -> Result<(), DaemonError> {
        self.clear_pending().map_err(backend)
    }
}

impl PendingRecord for &VfsWorkingCopy {
    fn record(&mut self, pending: Pending) -> Result<(), DaemonError> {
        self.record_pending(pending).map_err(backend)
    }

    fn clear(&mut self) -> Result<(), DaemonError> {
        self.clear_pending().map_err(backend)
    }
}

/// Checks `pending`'s tree out on jjfsd, keeping the writes after
/// `keep_entries_after_gen` if any, and the files at `keep_paths` (see
/// [`control::checkout_keeping`]). The checkout is recorded first: if
/// jjfsd applies it but its answer is lost, its next attach settles it.
/// A checkout that jjfsd certainly didn't apply is forgotten; one it may
/// have applied stays recorded ([`uncertain_checkout`]).
fn check_out_recorded(
    daemon: &Daemon,
    key: &WorkspaceKey,
    wc: &mut impl PendingRecord,
    pending: Pending,
    keep_entries_after_gen: Option<u64>,
    keep_paths: &[String],
) -> Result<(), DaemonError> {
    let root = pending.root.clone();
    wc.record(pending)?;
    match control::checkout_keeping(daemon, key, root, keep_entries_after_gen, keep_paths) {
        Ok(()) => Ok(()),
        Err(err) if err.is_uncertain() => Err(uncertain_checkout(err)),
        Err(err) => {
            clear_refused(key, wc.clear());
            Err(control_error(err))
        }
    }
}

/// Forgets a pending checkout that jjfsd refused. If that fails, the failure
/// is only logged: the caller returns jjfsd's refusal, which is what the user
/// needs to see. jjfsd still serves the working copy's tree, so the next
/// snapshot or attach drops the record left behind.
fn clear_refused(key: &WorkspaceKey, cleared: Result<(), DaemonError>) {
    if let Err(err) = cleared {
        eprintln!(
            "jj-daemon: workspace {} of repository {}: cannot forget the checkout jjfsd refused \
             ({}); the next snapshot or attach drops it",
            key.1, key.0, err.message
        );
    }
}

/// The reason of [`uncertain_checkout`].
pub(crate) const CHECKOUT_UNCERTAIN: &str = "VFS_CHECKOUT_UNCERTAIN";

/// Settles the working copy's pending checkout, if any, from the root tree
/// jjfsd says it serves (`served`, from an attach or a snapshot's base):
///
/// * the pending root: jjfsd applied that checkout. Its operation, if any, is published, and
///   the working copy records its tree (see [`settle_applied_with`]);
/// * the working copy's root: jjfsd didn't apply it, and the record is
///   dropped. Except a snapshot's whose operation is unpublished: jjfsd may
///   have restarted and lost its writes (even on this tree, if `@` moved to
///   a commit with the same tree), or may still hold them, perhaps changed
///   since. The record stays, and this returns false, for
///   [`settle_on_snapshot_base`], which never drops it unmerged unless
///   jjfsd is known to hold the writes still;
/// * anything else: the record stays, and this returns false.
///
/// Returns whether nothing is pending any more. Caller holds the workspace
/// lock and the workspace's command lock.
///
/// What to tell the user goes to `notices`. A command's checkout that is
/// settled also settles its transaction in the ledger, which may have
/// recorded it as unresolved (see [`settle_transaction`]).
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
///
/// On the working copy's root, a snapshot's record whose operation heads
/// can't be read (a jj-server that doesn't answer) fails the snapshot or
/// attach too, and the record stays: whether its operation is published,
/// and so whether dropping it would lose writes, is unknown. jjfsd retries
/// the attach.
pub(crate) fn settle_pending(
    daemon: &Daemon,
    workspace: &mut Workspace,
    key: &WorkspaceKey,
    served: &[u8],
    invocation: &Invocation,
    local: Local<'_>,
    notices: &mut Vec<String>,
) -> Result<bool, DaemonError> {
    let repo_loader = workspace.repo_loader().clone();
    let name = workspace.workspace_name().to_owned();
    // In jj-server, publishing the operation moves the workspace's record.
    let claim = crate::server::Claim::of(workspace, &invocation.settings)?;
    let immutability = settle_immutability(workspace, invocation, key)?;
    let stores = LocalStores::of(local, workspace);
    let mut locked = workspace
        .start_working_copy_mutation()
        .block_on()
        .map_err(backend)?;
    let wc = vfs_locked(&mut locked);
    let Some(pending) = wc.pending().cloned() else {
        return Ok(true);
    };
    if pending.root == served {
        let applied = pending;
        let settled = settle_applied_with(
            &repo_loader,
            claim.as_ref(),
            &name,
            key,
            &immutability,
            &applied,
            &WcRecord {
                operation_id: wc.old_operation_id(),
                tree: wc.old_tree(),
                commit_id: wc.old_commit_id(),
                stores: stores.as_ref(),
            },
            notices,
        )?;
        // The operation is published if the settle returned it: it found it
        // published or published it. None is a refusal (jj-server answered
        // that another machine moved the workspace, or the local operation
        // is gone), so the command changed nothing.
        let published = matches!(
            &settled,
            Some((operation_id, _)) if Some(operation_id) == applied.operation_id.as_ref()
        );
        sync_before_forget(wc, stores.as_ref())?;
        match settled {
            Some((operation_id, commit_id)) => {
                wc.set_tree(applied.tree.clone());
                wc.set_commit_id(commit_id);
                locked.finish(operation_id).block_on().map_err(backend)?;
            }
            None => wc.clear_pending().map_err(backend)?,
        }
        settle_transaction(daemon, key, &applied, Some(published));
        return Ok(true);
    }
    if flatten(wc.old_tree())
        .block_on()
        .map_err(backend)?
        .to_bytes()
        == served
    {
        // An unpublished snapshot's operation is never dropped unmerged
        // (see [`settle_on_snapshot_base`]): jjfsd, which didn't apply the
        // checkout, may have restarted and lost the writes, even though it
        // serves the working copy's tree (`@` moved to a commit with that
        // tree, say).
        if is_unpublished_snapshot(&repo_loader, &pending)? {
            return Ok(false);
        }
        // Read before the record goes: if that fails, the record stays.
        let outcome = dropped_outcome(&repo_loader, claim.is_none(), &pending)?;
        sync_before_forget(wc, stores.as_ref())?;
        log_dropped(key, &pending);
        wc.clear_pending().map_err(backend)?;
        settle_transaction(daemon, key, &pending, outcome);
        return Ok(true);
    }
    Ok(false)
}

/// Whether the command transaction of a pending checkout that is dropped
/// (jjfsd serves another tree than the checkout's) was applied, for
/// [`settle_transaction`]: `Some(true)` if its operation is published, and
/// `Some(false)` if it isn't and that is certain, which it is only with the
/// local stores. With jj-server, the operation heads may be read from a
/// store that lags, so an unpublished operation proves nothing (see
/// [`settle_failed_publish`]): the outcome stays unknown (None), and the
/// ledger keeps the transaction unresolved. Not a command's transaction:
/// None.
///
/// Call before the record is cleared: an error reading the operation heads
/// leaves the record, as in [`settle_applied_with`].
fn dropped_outcome(
    repo_loader: &jj_lib::repo::RepoLoader,
    local_stores: bool,
    pending: &Pending,
) -> Result<Option<bool>, DaemonError> {
    let (PendingKind::Command, Some(_), Some(operation_id)) =
        (pending.kind, &pending.transaction_id, &pending.operation_id)
    else {
        return Ok(None);
    };
    Ok(if is_published(repo_loader, operation_id)? {
        Some(true)
    } else {
        local_stores.then_some(false)
    })
}

/// Records in the ledger what became of the transaction of a command's
/// pending checkout, once it is settled (published, or dropped): the
/// command was applied if its operation is published (`published` is
/// `Some(true)`), and changed nothing if it isn't (`Some(false)`). With
/// None, the outcome is unknown and the ledger is left as it is. Only a
/// transaction recorded as unresolved changes. A failure is logged: the
/// checkout is settled either way.
fn settle_transaction(
    daemon: &Daemon,
    key: &WorkspaceKey,
    pending: &Pending,
    published: Option<bool>,
) {
    let (PendingKind::Command, Some(id), Some(operation_id), Some(applied)) = (
        pending.kind,
        &pending.transaction_id,
        &pending.operation_id,
        published,
    ) else {
        return;
    };
    let result = if applied {
        crate::ledger::applied_later(id, operation_id.to_bytes())
    } else {
        crate::ledger::dropped_later(
            id,
            "its checkout was not applied, or its operation couldn't be published",
        )
    };
    if let Err(err) = daemon.ledger.settle(id, result) {
        eprintln!(
            "jj-daemon: workspace {} of repository {}: cannot record the outcome of transaction \
             {id}: {}",
            key.1, key.0, err.message
        );
    }
}

/// Which commits are immutable, for merging a pending snapshot's writes
/// into a commit other than `@` (see [`merge_after_move`]). It reads the
/// configuration only if a checkout is pending.
fn settle_immutability<'a>(
    workspace: &mut Workspace,
    invocation: &Invocation,
    key: &'a WorkspaceKey,
) -> Result<Immutability<'a>, DaemonError> {
    let pending = {
        let mut locked = workspace
            .start_working_copy_mutation()
            .block_on()
            .map_err(backend)?;
        vfs_locked(&mut locked).pending().is_some()
    };
    Ok(Immutability {
        revsets: if pending {
            engine::Revsets::new(workspace, invocation)
        } else {
            Err(DaemonError::internal("no checkout is pending"))
        },
        key,
        logged: std::cell::Cell::new(false),
    })
}

/// For a pending checkout `applied` that jjfsd applied: publishes its
/// operation if it isn't yet, and returns the operation and commit the
/// working copy records with its tree, or None if the record is dropped
/// and the working copy stays as it was.
///
/// A snapshot's operation is published only where it doesn't make `@`
/// divergent: in jj-server with the move of the workspace's record, with
/// the local stores only on the head it was written on. If another machine
/// moved the record since (jj-server), or another jj process or mount
/// published since (local stores):
///
/// * a snapshot's writes are recorded again on the head, where a snapshot
///   would put them (see [`merge_after_move`]);
/// * a command was refused: it didn't happen, and isn't published now. The
///   record is dropped, and the working copy records the command's tree
///   (which jjfsd serves) with `@` at head (see [`at_head`]); the next
///   snapshot brings the mount to `@`.
#[expect(clippy::too_many_arguments)]
fn settle_applied_with(
    repo_loader: &jj_lib::repo::RepoLoader,
    claim: Option<&crate::server::Claim>,
    name: &WorkspaceName,
    key: &WorkspaceKey,
    immutability: &Immutability<'_>,
    applied: &Pending,
    recorded: &WcRecord<'_>,
    notices: &mut Vec<String>,
) -> Result<Option<(OperationId, Option<CommitId>)>, DaemonError> {
    let Some(id) = &applied.operation_id else {
        // The operation the checkout's commit is visible at, if recorded.
        let operation_id = applied
            .at_operation_id
            .clone()
            .unwrap_or_else(|| recorded.operation_id.clone());
        return Ok(Some((operation_id, applied.commit_id.clone())));
    };
    // Published already (a command's checkout reached jjfsd, the command
    // published, then recording the new `@` failed): not again.
    // An error reading the operation heads fails the settle and keeps the
    // record: taken as unpublished, a publish refused as moved would merge
    // the writes into `@` again.
    if is_published(repo_loader, id)? {
        return Ok(Some((id.clone(), applied.commit_id.clone())));
    }
    let kind = kind_of(repo_loader, applied)?;
    // A snapshot with the local stores only on the head it was written on:
    // next to another mount's operation, `@` would be divergent.
    let published = match (claim, kind) {
        (None, PendingKind::Snapshot) => repo_loader
            .load_operation(id)
            .block_on()
            .map_err(backend)
            .and_then(|operation| crate::server::publish_on_heads(repo_loader, &operation)),
        _ => crate::publish::publish_written_operation(repo_loader, id, claim),
    };
    let err = match published {
        Ok(()) => return Ok(Some((id.clone(), applied.commit_id.clone()))),
        Err(err) => err,
    };
    // Publishing again later is safe, and the record holds the only trace
    // of writes that jjfsd retired: it stays, unless the operation is gone
    // (local stores) or another machine moved the workspace's record in
    // jj-server, which refuses this operation for good.
    let kept = |err: DaemonError| DaemonError {
        message: format!(
            "Cannot publish operation {}, whose checkout jjfsd applied: {}. The mount keeps the \
             writes, and jj-daemon publishes the operation at the next snapshot",
            id.hex(),
            err.message
        ),
        ..err
    };
    // Refused as moved, but the head may build on the operation already
    // (heads read before it was published): it is published, and its writes
    // aren't merged again.
    if moved(&err) && is_published(repo_loader, id)? {
        return Ok(Some((id.clone(), applied.commit_id.clone())));
    }
    let Some(claim) = claim else {
        if err.reason == crate::server::HEAD_MOVED {
            // Another mount published first: the writes go where a snapshot
            // on its head would put them.
            let (merged, wc_id) = merge_after_move(
                repo_loader,
                None,
                name,
                key,
                immutability,
                applied,
                id,
                recorded,
                notices,
            )?;
            return Ok(Some((merged, Some(wc_id))));
        }
        if !is_lost(repo_loader, id) {
            return Err(kept(err));
        }
        if matches!(kind, PendingKind::Snapshot)
            && let Some((operation_id, commit_id)) = record_lost_writes(
                repo_loader,
                name,
                recorded.tree,
                recorded.commit_id,
                applied,
                recorded.stores,
            )?
        {
            let notice = format!(
                "Operation {}, which recorded the mount's writes, can't be read any more; \
                 jj-daemon recorded the writes again in @ (operation {})",
                short_hex(&id.hex()),
                short_hex(&operation_id.hex()),
            );
            eprintln!(
                "jj-daemon: workspace {} of repository {}: {notice}",
                key.1, key.0
            );
            notices.push(notice);
            return Ok(Some((operation_id, Some(commit_id))));
        }
        // Failing here would fail every later snapshot and attach the same
        // way: drop the operation, and say what is lost.
        log_unpublishable(key, id, &err);
        notices.push(format!(
            "Warning: Operation {}, whose checkout the mount applied, can't be published ({}); \
             the mount follows @",
            short_hex(&id.hex()),
            err.message
        ));
        return at_head(repo_loader, name);
    };
    if err.reason != crate::server::WORKSPACE_MOVED_ON_SERVER {
        return Err(kept(err));
    }
    match kind {
        PendingKind::Command => {
            eprintln!(
                "jj-daemon: workspace {} of repository {}: not publishing operation {}, a command \
                 that jj-server refused because another machine moved the workspace; the mount \
                 follows @",
                key.1,
                key.0,
                id.hex()
            );
            notices.push(format!(
                "{WARNING}Operation {}, a command whose checkout the mount applied, isn't \
                 published: jj-server refused it because another machine moved the workspace. The \
                 mount follows @",
                short_hex(&id.hex())
            ));
            at_head(repo_loader, name)
        }
        PendingKind::Snapshot | PendingKind::Unrecorded => {
            let (merged, wc_id) = merge_after_move(
                repo_loader,
                Some(claim),
                name,
                key,
                immutability,
                applied,
                id,
                recorded,
                notices,
            )?;
            Ok(Some((merged, Some(wc_id))))
        }
    }
}

/// [`settle_applied_with`], for a test that settles without a workspace's
/// configuration: every commit other than `@` counts as immutable.
#[cfg(test)]
fn settle_applied(
    repo_loader: &jj_lib::repo::RepoLoader,
    claim: Option<&crate::server::Claim>,
    name: &WorkspaceName,
    key: &WorkspaceKey,
    applied: &Pending,
    recorded: &WcRecord<'_>,
    notices: &mut Vec<String>,
) -> Result<Option<(OperationId, Option<CommitId>)>, DaemonError> {
    let immutability = Immutability {
        revsets: Err(DaemonError::internal("no configuration in this test")),
        key,
        logged: std::cell::Cell::new(false),
    };
    settle_applied_with(
        repo_loader,
        claim,
        name,
        key,
        &immutability,
        applied,
        recorded,
        notices,
    )
}

/// What the working copy records: the operation, the tree, the commit;
/// and the local stores, synced before a recovery publish (None in
/// jj-server).
struct WcRecord<'a> {
    operation_id: &'a OperationId,
    tree: &'a MergedTree,
    commit_id: Option<&'a CommitId>,
    stores: Option<&'a LocalStores>,
}

/// Records again, on the head, the writes of the snapshot `applied`
/// (operation `id`), whose checkout jjfsd applied but whose publish was
/// refused (in jj-server, another machine moved the workspace's record;
/// with the local stores, another jj process or mount published first), and
/// publishes that: with the record's move (`claim`), or only on the head it
/// was written on. `recorded` is what the working copy records, from before
/// the snapshot. Returns the operation the working copy records, and `@`
/// there, which it records with the snapshot's tree (which jjfsd serves):
/// the next snapshot merges later writes into `@` against that tree, and
/// brings the mount to `@`.
///
/// If the writes went into `@` (`base_tree`, without `writes_elsewhere`),
/// they go where
/// [`record_writes`] puts writes made on that commit (see [`choose_target`]):
/// into `@` if `@` is still that change or descends from it, else into that
/// change, with the same notice (`@` moved elsewhere, as with `jj edit`).
/// They are merged three ways: the target's tree, the tree they were made
/// on, and the snapshot's tree. If that gives the very commit the snapshot
/// wrote (the target is the commit it rewrote, unchanged), writing it again
/// would fail: the operation is merged with the head instead, as below.
///
/// Otherwise (the writes went into another commit, or the snapshot was a
/// merge with the head), the operation is merged with the head. On a
/// conflict over `@`, as in [`record_writes`]'s fallback, the snapshot's
/// `@` wins only if the head's `@` is a rewrite of the commit the writes
/// were made on, or what jj-lib put in its place when another mount
/// abandoned it (see [`replaces_or_rewrites`]): another machine's move of
/// `@` (`jj new`, `jj edit`) stands, with the notice that the writes went
/// elsewhere. This fallback may leave a divergent change, but loses no
/// writes.
///
/// Either operation names `id` in its metadata ([`MERGED_WRITES_OF`]): if
/// jj-daemon stopped after publishing it but before the working copy
/// recorded it, settling the same record again finds it and merges nothing
/// twice, which would add another side to a conflict in `@`.
#[expect(clippy::too_many_arguments)]
fn merge_after_move(
    repo_loader: &jj_lib::repo::RepoLoader,
    claim: Option<&crate::server::Claim>,
    name: &WorkspaceName,
    key: &WorkspaceKey,
    immutability: &Immutability<'_>,
    applied: &Pending,
    id: &OperationId,
    recorded: &WcRecord<'_>,
    notices: &mut Vec<String>,
) -> Result<(OperationId, CommitId), DaemonError> {
    let operation = repo_loader.load_operation(id).block_on().map_err(backend)?;
    let store = repo_loader.store();
    // The commit the snapshot wrote, with the writes (`@` in its operation).
    let written_commit = applied
        .commit_id
        .as_ref()
        .and_then(|id| store.get_commit(id).ok());
    // The paths the writes change, for a notice.
    let changed = || {
        diff_paths(
            applied.base_tree.as_ref().unwrap_or(recorded.tree),
            &applied.tree,
        )
    };
    // The last attempt's rewrite: a redo that would write it again merges
    // the snapshot's operation instead, as writing it again would fail.
    let mut last_rewrite: Option<Commit> = None;
    for _ in 0..CLAIM_ATTEMPTS {
        // Loading the head may write a merge of divergent heads, which the
        // early returns below hand back unsynced: sync again.
        if let Some(stores) = recorded.stores {
            stores.synced.set(false);
        }
        let head = reload_head(repo_loader, name)?;
        let head_wc = store
            .get_commit(&wc_commit_of(head.view(), name)?)
            .map_err(backend)?;
        if merged_already(&head, &operation)? {
            return Ok((head.op_id().clone(), head_wc.id().clone()));
        }
        let mut notice = None;
        let into_at = applied
            .base_tree
            .as_ref()
            .filter(|_| !applied.writes_elsewhere);
        let rewritten = match into_at {
            Some(base_tree) => 'rewrite: {
                // The writes' change at head, as `record_writes` resolves it.
                // The change of the commit they were written into (`@` then),
                // as the working copy would record it had the publish gone
                // through. If it has no single visible commit (abandoned, or
                // divergent), the snapshot's operation is merged with the
                // head below, as `record_writes` falls back to: the writes
                // stay in their change, not in an unrelated `@`.
                let successor = match &written_commit {
                    Some(commit) => one_visible(&head, commit.change_id())?,
                    None => None,
                };
                let Some(successor) = successor else {
                    break 'rewrite None;
                };
                let Target {
                    commit: target,
                    at,
                    on_top,
                } = choose_target(&head, immutability, successor, &head_wc)?;
                let new_tree = MergedTree::merge(Merge::from_vec(vec![
                    (target.tree(), target.conflict_label()),
                    (base_tree.clone(), "the mount's base".to_owned()),
                    (applied.tree.clone(), "the mount's writes".to_owned()),
                ]))
                .block_on()
                .map_err(backend)?;
                if new_tree.tree_ids_and_labels() == target.tree().tree_ids_and_labels() {
                    // The target has the writes already.
                    return Ok((head.op_id().clone(), head_wc.id().clone()));
                }
                // The very commit the snapshot wrote (another machine moved
                // only `@`): writing it again would fail, so the snapshot's
                // operation is merged with the head instead, below.
                if !on_top
                    && written_commit
                        .iter()
                        .chain(&last_rewrite)
                        .any(|written| same_rewrite(written, &target, &new_tree))
                {
                    break 'rewrite None;
                }
                let new_tree_conflicts = new_tree.has_conflict() && !target.tree().has_conflict();
                let mut tx = head.start_transaction();
                tx.set_is_snapshot(true);
                tx.set_attribute(MERGED_WRITES_OF.to_owned(), id.hex());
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
                if !on_top {
                    last_rewrite = Some(written_to.clone());
                }
                if at && new_tree_conflicts {
                    notice = Some(format!(
                        "{WARNING}The mount's writes ({}) conflict with changes made to @ in \
                         another mount or workspace: {CONFLICTS}, which the mount shows with \
                         markers",
                        written_paths(&as_strs(&changed())),
                    ));
                }
                if !at {
                    let place = if on_top {
                        "a new commit on top of the immutable commit of the change they were made \
                         on"
                    } else {
                        "the change they were made on"
                    };
                    notice = Some(went_elsewhere(&as_strs(&changed()), &written_to, place));
                }
                Some(
                    tx.write("snapshot working copy")
                        .block_on()
                        .map_err(backend)?
                        .leave_unpublished(),
                )
            }
            None => None,
        };
        let written = match rewritten {
            Some(rewritten) => rewritten,
            None => {
                // The commit the writes were made on (the working copy's),
                // and the repository where they were made, if they load.
                let base = base_of(repo_loader, recorded, name);
                let keep_head_at = match &base {
                    Some((base_repo, base_commit)) => {
                        !replaces_or_rewrites(&head, base_repo, base_commit, &head_wc)?
                    }
                    None => true,
                };
                let mut operations = vec![operation.clone(), head.operation().clone()];
                if keep_head_at {
                    operations.reverse();
                }
                crate::stats::PROCESS.head_merge();
                let (merged, _) = repo_loader
                    .merge_operations(
                        operations,
                        Some(name),
                        Some("reconcile divergent operations"),
                        std::iter::once((MERGED_WRITES_OF.to_owned(), id.hex())),
                    )
                    .block_on()
                    .map_err(backend)?;
                // The notice, if the commit with the writes isn't `@`: as the
                // snapshot's operation names it (see [`WRITES_IN`]), or, for
                // an operation of an older jj-daemon, the commit it wrote if
                // that is of the change they were made on or on top of it.
                let writes_in = writes_in_of(&operation, store).or_else(|| {
                    let (_, base_commit) = base.as_ref()?;
                    let written = written_commit.as_ref()?;
                    if written.change_id() == base_commit.change_id() {
                        Some((written.clone(), WritesIn::Change))
                    } else if written.parent_ids().contains(base_commit.id()) {
                        Some((written.clone(), WritesIn::BaseOnTop))
                    } else {
                        None
                    }
                });
                if let Some((written, place)) = writes_in {
                    let written_to = one_visible(&merged, written.change_id())?.unwrap_or(written);
                    if *written_to.id() != wc_commit_of(merged.view(), name)? {
                        notice = Some(went_elsewhere(
                            &as_strs(&changed()),
                            &written_to,
                            place.place(),
                        ));
                    }
                }
                merged
            }
        };
        // With the local stores, a head never names objects that aren't on
        // disk.
        if let Some(stores) = recorded.stores {
            stores.sync()?;
        }
        let published = match claim {
            Some(claim) => claim
                .check(written.operation())
                .and_then(|checked| claim.publish(&checked, written.operation())),
            None => crate::server::publish_on_heads(repo_loader, written.operation()),
        };
        match published {
            Ok(()) => {
                if let Some(notice) = notice {
                    eprintln!(
                        "jj-daemon: workspace {} of repository {}: {notice}",
                        key.1, key.0
                    );
                    notices.push(notice);
                }
                let wc_id = wc_commit_of(written.view(), name)?;
                return Ok((written.op_id().clone(), wc_id));
            }
            Err(err) if moved(&err) => {}
            Err(err) => return Err(err),
        }
    }
    let mut err = DaemonError::precondition(
        if claim.is_some() {
            crate::server::WORKSPACE_MOVED_ON_SERVER
        } else {
            crate::server::HEAD_MOVED
        },
        format!(
            "Another jj process, mount or machine kept publishing changes to workspace {}; the \
             mount keeps the writes, and jj-daemon records them at the next snapshot",
            name.as_symbol()
        ),
    );
    err.hints.push(KEPT_WRITES_HINT.to_owned());
    Err(err)
}

/// The operation attribute with which a snapshot's operation names the
/// commit it wrote the mount's writes into, and where that commit is (see
/// [`WritesIn`]), so that settling the operation later, after its publish
/// was refused, can say where they went.
const WRITES_IN: &str = "jj-daemon-writes-in";

/// Where a snapshot's writes went, as [`WRITES_IN`] records it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WritesIn {
    /// Into `@`.
    At,
    /// Into the change they were made on, which wasn't `@`.
    Change,
    /// Into a new commit on top of the immutable commit of the change they
    /// were made on, which wasn't `@`.
    ChangeOnTop,
    /// Into a new commit on top of the immutable commit they were made on
    /// (`record_writes`' fallback).
    BaseOnTop,
}

impl WritesIn {
    fn code(self) -> &'static str {
        match self {
            Self::At => "at",
            Self::Change => "change",
            Self::ChangeOnTop => "change-on-top",
            Self::BaseOnTop => "base-on-top",
        }
    }

    fn parse(code: &str) -> Option<Self> {
        [Self::At, Self::Change, Self::ChangeOnTop, Self::BaseOnTop]
            .into_iter()
            .find(|place| place.code() == code)
    }

    /// Where, in the notice that the writes didn't go into `@`.
    fn place(self) -> &'static str {
        match self {
            Self::At => "the commit that was @ when jj-daemon recorded them",
            Self::Change => "the change they were made on",
            Self::ChangeOnTop => {
                "a new commit on top of the immutable commit of the change they were made on"
            }
            Self::BaseOnTop => "a new commit on top of the immutable commit they were made on",
        }
    }

    /// The [`WRITES_IN`] attribute for writes in `commit`.
    fn attribute(self, commit: &Commit) -> (String, String) {
        (
            WRITES_IN.to_owned(),
            format!("{} {}", commit.id().hex(), self.code()),
        )
    }
}

/// The commit `operation` wrote the mount's writes into, and where, as its
/// [`WRITES_IN`] attribute names them; None without one (an operation of
/// an older jj-daemon) or if the commit can't be read.
fn writes_in_of(operation: &Operation, store: &Arc<Store>) -> Option<(Commit, WritesIn)> {
    let value = operation.metadata().attributes.get(WRITES_IN)?;
    let (hex, code) = value.split_once(' ')?;
    let commit = store.get_commit(&CommitId::try_from_hex(hex)?).ok()?;
    Some((commit, WritesIn::parse(code)?))
}

/// Whether rewriting `target` with `new_tree` gives `written`, a commit
/// written already (by an operation that wasn't published): the same
/// change, parents, description and tree. With the timestamps of the same
/// second, it would be the very same commit, which jj-lib refuses to write
/// again as new ("Newly-created commit ... already exists").
fn same_rewrite(written: &Commit, target: &Commit, new_tree: &MergedTree) -> bool {
    written.change_id() == target.change_id()
        && written.parent_ids() == target.parent_ids()
        && written.description() == target.description()
        && written.tree().tree_ids_and_labels() == new_tree.tree_ids_and_labels()
}

/// The operation attribute with which [`merge_after_move`] names the
/// pending operation whose writes it merged into the head.
const MERGED_WRITES_OF: &str = "jj-daemon-merged-writes-of";

/// How many operations [`merged_already`] looks at, at most.
const MERGED_SEARCH_LIMIT: usize = 1000;

/// Whether `head`'s operation or one of its ancestors merged the writes of
/// `operation` already (it names it with [`MERGED_WRITES_OF`]): jj-daemon
/// published that merge, then stopped before the working copy recorded it.
///
/// That merge was written after `operation`, so it can't be one of
/// `operation`'s parents or their ancestors, which existed before it: the
/// walk skips those, and reads only the ancestors of `head` that aren't
/// theirs (usually the few operations published since). It goes by the
/// graph, not by time, so clock skew between machines doesn't matter. It
/// looks at most [`MERGED_SEARCH_LIMIT`] operations back. If `operation`'s
/// parents can't be read, it walks all of `head`'s ancestors, up to that
/// limit.
fn merged_already(head: &ReadonlyRepo, operation: &Operation) -> Result<bool, DaemonError> {
    use futures::StreamExt as _;
    let hex = operation.id().hex();
    let parents = operation.parents().block_on().unwrap_or_default();
    async {
        let mut ancestors = std::pin::pin!(
            jj_lib::op_walk::walk_ancestors_range(std::slice::from_ref(head.operation()), &parents)
                .take(MERGED_SEARCH_LIMIT)
        );
        while let Some(found) = ancestors.next().await {
            let found = found?;
            if found.metadata().attributes.get(MERGED_WRITES_OF) == Some(&hex) {
                return Ok(true);
            }
        }
        Ok(false)
    }
    .block_on()
    .map_err(|err: OpStoreError| backend(err))
}

/// The one visible commit of change `change_id` at `repo`, if it has
/// exactly one.
fn one_visible(repo: &ReadonlyRepo, change_id: &ChangeId) -> Result<Option<Commit>, DaemonError> {
    let visible: Vec<CommitId> = repo
        .resolve_change_id(change_id)
        .block_on()
        .map_err(backend)?
        .map(|targets| {
            targets
                .visible_with_offsets()
                .map(|(_, id)| id.clone())
                .collect()
        })
        .unwrap_or_default();
    match &visible[..] {
        [id] => Ok(Some(repo.store().get_commit(id).map_err(backend)?)),
        _ => Ok(None),
    }
}

/// The repository at the working copy's operation (`recorded`), and the
/// working copy's commit there (`@` at that operation if it names none),
/// or None if they don't load.
fn base_of(
    repo_loader: &jj_lib::repo::RepoLoader,
    recorded: &WcRecord<'_>,
    name: &WorkspaceName,
) -> Option<(Arc<ReadonlyRepo>, Commit)> {
    let operation = repo_loader
        .load_operation(recorded.operation_id)
        .block_on()
        .ok()?;
    let repo = repo_loader.load_at(&operation).block_on().ok()?;
    let commit_id = match recorded.commit_id {
        Some(id) => id.clone(),
        None => repo.view().get_wc_commit_id(name)?.clone(),
    };
    let commit = repo.store().get_commit(&commit_id).ok()?;
    Some((repo, commit))
}

/// The paths whose value differs between `base` and `with_writes`.
fn diff_paths(base: &MergedTree, with_writes: &MergedTree) -> Vec<String> {
    use futures::StreamExt as _;
    base.diff(with_writes, &jj_lib::matchers::EverythingMatcher)
        .map(|entry| entry.path.as_internal_file_string().to_owned())
        .collect::<Vec<_>>()
        .block_on()
}

/// `paths`, borrowed.
fn as_strs(paths: &[String]) -> Vec<&str> {
    paths.iter().map(String::as_str).collect()
}

/// Whether operation `id` is an operation head or an ancestor of one. An
/// operation that can't be read (say, after `jj util gc`) isn't.
///
/// # Errors
///
/// The operation heads, or the operations between them and `id`, can't be
/// read (a jj-server that doesn't answer, say): whether `id` is published
/// is unknown.
fn is_published(
    repo_loader: &jj_lib::repo::RepoLoader,
    id: &OperationId,
) -> Result<bool, DaemonError> {
    published(repo_loader, id).block_on().map_err(|err| {
        DaemonError::internal(format!(
            "Cannot tell whether operation {} is published: {}",
            id.hex(),
            error_chain(err.as_ref())
        ))
    })
}

/// [`is_published`], as a future, with the store's error: for callers that
/// bound the reads with a deadline of their own.
pub(crate) async fn published(
    repo_loader: &jj_lib::repo::RepoLoader,
    id: &OperationId,
) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
    match repo_loader.load_operation(id).await {
        Err(OpStoreError::ObjectNotFound { .. }) => return Ok(false),
        Err(err) => return Err(err.into()),
        Ok(_) => {}
    }
    let heads = repo_loader.op_heads_store().get_op_heads().await?;
    for head in heads {
        let head = repo_loader.load_operation(&head).await?;
        if super::fetch::descends_from(&head, id).await?.0 {
            return Ok(true);
        }
    }
    Ok(false)
}

/// `err` and its sources, joined with ": ".
fn error_chain(err: &(dyn std::error::Error + 'static)) -> String {
    let mut text = err.to_string();
    let mut source = err.source();
    while let Some(err) = source {
        text = format!("{text}: {err}");
        source = err.source();
    }
    text
}

/// The kind of pending checkout `pending`: as recorded, or, for a record of
/// an older jj-daemon, which wrote none, from its operation. Only an
/// operation that is certainly a command's (not a snapshot, with one
/// parent) counts as a command, whose record may be dropped. Anything else
/// counts as a snapshot, which keeps the writes: such as the merge of
/// [`record_writes`]' fallback ("reconcile divergent operations"), which
/// holds the mount's writes but isn't marked as a snapshot. Merging a
/// snapshot's writes twice is better than losing them. A record without an
/// operation, or whose operation is gone (`jj util gc`), counts as a
/// snapshot too, as such records were read before.
fn kind_of(
    repo_loader: &jj_lib::repo::RepoLoader,
    pending: &Pending,
) -> Result<PendingKind, DaemonError> {
    let (PendingKind::Unrecorded, Some(id)) = (pending.kind, &pending.operation_id) else {
        return Ok(match pending.kind {
            PendingKind::Unrecorded => PendingKind::Snapshot,
            kind => kind,
        });
    };
    match repo_loader.load_operation(id).block_on() {
        Ok(operation) if !operation.metadata().is_snapshot && operation.parent_ids().len() == 1 => {
            Ok(PendingKind::Command)
        }
        Ok(_) | Err(OpStoreError::ObjectNotFound { .. }) => Ok(PendingKind::Snapshot),
        Err(err) => Err(backend(err)),
    }
}

/// For a pending checkout that jjfsd applied but whose operation is
/// dropped (a refused command, or one that can't be published): the head's
/// operation and `@`, which the working copy records with the checkout's
/// tree, the one jjfsd serves. Writes the mount makes on that tree are then
/// merged into `@` three ways, with it as the base, as after writes merged
/// into a moved `@`; without writes, the next snapshot brings the mount to
/// `@`. None if the workspace has no `@` at head: the working copy stays as
/// it was.
fn at_head(
    repo_loader: &jj_lib::repo::RepoLoader,
    name: &WorkspaceName,
) -> Result<Option<(OperationId, Option<CommitId>)>, DaemonError> {
    let head = reload_head(repo_loader, name)?;
    Ok(head
        .view()
        .get_wc_commit_id(name)
        .map(|id| (head.op_id().clone(), Some(id.clone()))))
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
    stores: Option<&LocalStores>,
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
    let head = reload_head(repo_loader, name)?;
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
    // A head never names objects that aren't on disk.
    if let Some(stores) = stores {
        stores.sync()?;
    }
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

/// What [`settle_on_snapshot_base`] did with a pending snapshot.
enum OnSnapshotBase {
    /// Nothing shows that jjfsd still holds the writes, or nothing is
    /// pending: [`drop_unsettled`] settles it, merging an unpublished
    /// operation.
    No,
    /// Only a snapshot tells whether jjfsd still holds the writes: the
    /// record stays for it.
    Left,
    /// jjfsd still holds the writes: the snapshot records them, and its
    /// record replaces this one (dropped at once if it has no entries). With the dropped operation and the commit it
    /// wrote them into, if they load: recording the same writes on the same
    /// head within the same second gives that very commit, which jj-lib
    /// refuses to write again, so the snapshot merges that operation with
    /// the head instead (as after a refused publish; see [`record_writes`]).
    Dropped(Option<(Operation, Commit)>),
}

/// Whether `pending` is a snapshot's with an operation that is neither
/// published nor gone: one that may hold the only record of the mount's
/// writes. An error reading the operation heads fails the caller and keeps
/// the record.
fn is_unpublished_snapshot(
    repo_loader: &jj_lib::repo::RepoLoader,
    pending: &Pending,
) -> Result<bool, DaemonError> {
    let Some(id) = &pending.operation_id else {
        return Ok(false);
    };
    Ok(kind_of(repo_loader, pending)? == PendingKind::Snapshot
        && !is_published(repo_loader, id)?
        && !is_lost(repo_loader, id))
}

/// Settles, when it can, a pending snapshot whose checkout jjfsd didn't
/// apply (it serves another root than the pending one; see
/// [`settle_pending`]). `instance_id` is the attached jjfsd's (see
/// `ControlAttach.instance_id`), and `entries` are a snapshot's, on
/// `served`; None for an attach.
///
/// The invariant: a snapshot's unpublished operation is dropped unmerged
/// only when the jjfsd that holds its writes is known to hold them still.
/// Otherwise ([`OnSnapshotBase::No`]) [`drop_unsettled`] merges it, so that
/// writes jjfsd retired, or lost in a restart, are never left only in an
/// unpublished operation. jjfsd retires no write until a checkout with
/// `keep_entries_after_gen`, so:
///
/// * the record's instance id and the attached jjfsd's, both known: the
///   same process still holds every write, and the snapshot records them
///   from its entries, whatever paths those are (it reports no entry for a
///   name created and removed since the base) and whatever tree it serves.
///   The operation is superseded: left unpublished, with the newer content
///   winning without a conflict. Another process holds none of them: the
///   operation is merged.
/// * either id unknown (a jjfsd older than the field, or a record written
///   before jj-daemon kept it): only a snapshot on the tree the writes were
///   made on (`base_tree`) can tell, if it reports an entry at, or above,
///   every path the writes changed. Then jjfsd still holds them, or it
///   restarted and every path was written again since, which this can't
///   tell apart and where recording what the mount serves loses nothing it
///   shows. Otherwise the operation is merged: the snapshot's entries, new
///   writes made since a restart, go on top of its writes (a path both
///   wrote with different content is a conflict, as nothing tells which is
///   newer).
///
/// An attach leaves the record for the snapshot that follows it, where the
/// entries decide, unless the ids already tell that the operation must be
/// merged.
fn settle_on_snapshot_base(
    workspace: &mut Workspace,
    key: &WorkspaceKey,
    stores: Option<&LocalStores>,
    served: &[u8],
    entries: Option<&[jjfsd_proto::v1alpha::ChangedEntry]>,
    instance_id: Option<&str>,
) -> Result<OnSnapshotBase, DaemonError> {
    let repo_loader = workspace.repo_loader().clone();
    let mut locked = workspace
        .start_working_copy_mutation()
        .block_on()
        .map_err(backend)?;
    let wc = vfs_locked(&mut locked);
    let Some(pending) = wc.pending().cloned() else {
        return Ok(OnSnapshotBase::No);
    };
    let Some(id) = pending.operation_id.clone() else {
        return Ok(OnSnapshotBase::No);
    };
    if !is_unpublished_snapshot(&repo_loader, &pending)? {
        return Ok(OnSnapshotBase::No);
    }
    let known = pending
        .instance_id
        .as_deref()
        .filter(|id| !id.is_empty())
        .zip(instance_id.filter(|id| !id.is_empty()));
    match known {
        Some((recorded, attached)) if recorded != attached => {
            return Ok(OnSnapshotBase::No);
        }
        Some(_) => {}
        None => {
            let Some(base_tree) = &pending.base_tree else {
                return Ok(OnSnapshotBase::No);
            };
            if flatten(base_tree).block_on().map_err(backend)?.to_bytes() != served {
                return Ok(OnSnapshotBase::No);
            }
            if let Some(entries) = entries {
                let held = diff_paths(base_tree, &pending.tree).iter().all(|path| {
                    entries.iter().any(|entry| {
                        let at = entry.repo_path.as_str();
                        at.is_empty()
                            || path == at
                            || path
                                .strip_prefix(at)
                                .is_some_and(|below| below.starts_with('/'))
                    })
                });
                if !held {
                    return Ok(OnSnapshotBase::No);
                }
            }
        }
    }
    let Some(entries) = entries else {
        return Ok(OnSnapshotBase::Left);
    };
    eprintln!(
        "jj-daemon: workspace {} of repository {}: jjfsd still holds the writes of pending \
         operation {}, whose checkout it didn't apply, so the snapshot records them; that \
         operation is superseded and stays unpublished",
        key.1,
        key.0,
        id.hex()
    );
    // The record goes once the snapshot's own record replaces it (see
    // [`record_writes`]): if recording fails, and jjfsd then crashes, it
    // still names the writes. Without entries nothing replaces it, and
    // jjfsd holds nothing of the operation: it goes now.
    if entries.is_empty() {
        sync_before_forget(wc, stores)?;
        wc.clear_pending().map_err(backend)?;
    }
    let store = repo_loader.store();
    let written = repo_loader
        .load_operation(&id)
        .block_on()
        .ok()
        .and_then(|operation| {
            // The commit with the writes: `@` in the operation, unless they
            // went elsewhere, where the operation names it.
            let commit = if pending.writes_elsewhere {
                writes_in_of(&operation, store).map(|(commit, _)| commit)
            } else {
                pending
                    .commit_id
                    .as_ref()
                    .and_then(|commit_id| store.get_commit(commit_id).ok())
            }?;
            Some((operation, commit))
        });
    Ok(OnSnapshotBase::Dropped(written))
}

/// Drops a pending checkout that [`settle_pending`] couldn't settle, and
/// [`settle_on_snapshot_base`] couldn't show jjfsd still holds the writes
/// of: jjfsd didn't apply it, and may have restarted (a restarted jjfsd
/// serves `@` at head, which another machine or mount may have moved
/// meanwhile, or the working copy's tree).
///
/// A snapshot's operation that isn't published may hold writes that jjfsd
/// retired before it restarted: they are merged into the current `@` (see
/// [`merge_after_move`]), so that they are never left only in an
/// unpublished operation; the next snapshot brings the mount to `@`. If
/// jjfsd serves the tree of `@` before that merge (`served`, as a restarted
/// jjfsd does), or any other tree in the store (`@` moved again after
/// jjfsd restarted), the working copy then records that tree with the new
/// `@`, as after a snapshot whose writes were merged into a moved `@`:
/// writes the mount makes on it are merged into `@` three ways, with it as
/// the base. Any other record is dropped, and logged, as its operation may
/// hold writes; the working copy then records the tree jjfsd serves, if the
/// store has it, with `@` at head, by the same rule.
fn drop_unsettled(
    daemon: &Daemon,
    workspace: &mut Workspace,
    key: &WorkspaceKey,
    invocation: &Invocation,
    local: Local<'_>,
    served: &[u8],
    notices: &mut Vec<String>,
) -> Result<(), DaemonError> {
    let repo_loader = workspace.repo_loader().clone();
    let pending = {
        let mut locked = workspace
            .start_working_copy_mutation()
            .block_on()
            .map_err(backend)?;
        vfs_locked(&mut locked).pending().cloned()
    };
    // A command's transaction, which the ledger may have as unresolved. Its
    // outcome is read before the record goes: if that fails, the record
    // stays.
    let claim = crate::server::Claim::of(workspace, &invocation.settings)?;
    let outcome = match &pending {
        Some(pending) => dropped_outcome(&repo_loader, claim.is_none(), pending)?,
        None => None,
    };
    drop_unsettled_record(
        workspace,
        key,
        invocation,
        local,
        claim.as_ref(),
        served,
        notices,
    )?;
    if let Some(pending) = &pending {
        settle_transaction(daemon, key, pending, outcome);
    }
    Ok(())
}

/// [`drop_unsettled`], without the ledger.
fn drop_unsettled_record(
    workspace: &mut Workspace,
    key: &WorkspaceKey,
    invocation: &Invocation,
    local: Local<'_>,
    claim: Option<&crate::server::Claim>,
    served: &[u8],
    notices: &mut Vec<String>,
) -> Result<(), DaemonError> {
    let repo_loader = workspace.repo_loader().clone();
    let name = workspace.workspace_name().to_owned();
    let immutability = Immutability {
        revsets: engine::Revsets::new(workspace, invocation),
        key,
        logged: std::cell::Cell::new(false),
    };
    let stores = LocalStores::of(local, workspace);
    let mut locked = workspace
        .start_working_copy_mutation()
        .block_on()
        .map_err(backend)?;
    let wc = vfs_locked(&mut locked);
    let Some(pending) = wc.pending().cloned() else {
        return Ok(());
    };
    let unpublished_snapshot = match &pending.operation_id {
        Some(id) => {
            kind_of(&repo_loader, &pending)? == PendingKind::Snapshot
                && !is_published(&repo_loader, id)?
                && !is_lost(&repo_loader, id)
        }
        None => false,
    };
    match &pending.operation_id {
        Some(id) if unpublished_snapshot => {
            // The tree jjfsd serves: `@`'s before the merge, as a restarted
            // jjfsd serves it; or, if `@` moved again since jjfsd restarted,
            // the tree its root names, read from the store.
            let before = reload_head(&repo_loader, &name)?;
            let before_tree = before
                .store()
                .get_commit(&wc_commit_of(before.view(), &name)?)
                .map_err(backend)?
                .tree();
            let served_tree = if flatten(&before_tree)
                .block_on()
                .map_err(backend)?
                .to_bytes()
                == served
            {
                Some(before_tree)
            } else {
                stored_tree(before.store(), served)
            };
            let recorded = WcRecord {
                operation_id: wc.old_operation_id(),
                tree: wc.old_tree(),
                commit_id: wc.old_commit_id(),
                stores: stores.as_ref(),
            };
            let (merged, _) = merge_after_move(
                &repo_loader,
                claim,
                &name,
                key,
                &immutability,
                &pending,
                id,
                &recorded,
                notices,
            )?;
            sync_before_forget(wc, stores.as_ref())?;
            if let Some(served_tree) = served_tree {
                let operation = repo_loader
                    .load_operation(&merged)
                    .block_on()
                    .map_err(backend)?;
                let view = operation.view().block_on().map_err(backend)?;
                let wc_id = wc_commit_of(&view, &name)?;
                wc.clear_pending().map_err(backend)?;
                wc.set_tree(served_tree);
                wc.set_commit_id(Some(wc_id));
                locked.finish(merged.clone()).block_on().map_err(backend)?;
                log_merged_unsettled(key, id, &merged);
                return Ok(());
            }
            log_merged_unsettled(key, id, &merged);
        }
        _ => {
            log_dropped(key, &pending);
            // jjfsd serves neither tree: if the store has the one it
            // serves, the working copy records it with `@` at head, as for
            // a dropped command (see [`at_head`]), so that writes made on it
            // are merged into `@`. Loading the head may write and publish a
            // merge of divergent heads: the sync comes after it.
            let served_at_head = match stored_tree(repo_loader.store(), served) {
                Some(served_tree) => at_head(&repo_loader, &name)?.map(|head| (served_tree, head)),
                None => None,
            };
            sync_before_forget(wc, stores.as_ref())?;
            if let Some((served_tree, (operation_id, commit_id))) = served_at_head {
                wc.clear_pending().map_err(backend)?;
                wc.set_tree(served_tree);
                wc.set_commit_id(commit_id);
                locked.finish(operation_id).block_on().map_err(backend)?;
                return Ok(());
            }
        }
    }
    wc.clear_pending().map_err(backend)
}

/// The conflict-free tree whose id is `root`, if the store has it.
fn stored_tree(store: &Arc<jj_lib::store::Store>, root: &[u8]) -> Option<MergedTree> {
    let id = jj_lib::backend::TreeId::new(root.to_vec());
    store
        .get_tree(jj_lib::repo_path::RepoPathBuf::root(), &id)
        .block_on()
        .ok()?;
    Some(MergedTree::resolved(store.clone(), id))
}

/// Logs that [`drop_unsettled`] merged the writes of pending operation `id`
/// into `@`, in operation `merged`.
fn log_merged_unsettled(key: &WorkspaceKey, id: &OperationId, merged: &OperationId) {
    eprintln!(
        "jj-daemon: workspace {} of repository {}: jjfsd serves another tree than the pending \
         snapshot's (operation {}); its writes are merged into @ (operation {})",
        key.1,
        key.0,
        id.hex(),
        merged.hex()
    );
}

/// Reconciles the working copy with the tree jjfsd says it serves when it
/// attaches, as the jjfsd process `instance_id` (empty if it sent none).
/// First a pending checkout is settled from `root` (see [`settle_pending`]).
/// A snapshot's unpublished operation whose checkout jjfsd didn't apply
/// either stays for the snapshot that follows, whose entries tell whether
/// jjfsd still holds its writes (see [`settle_on_snapshot_base`]): the
/// attach then returns true; or, if nothing can show that (another jjfsd
/// process, or no snapshot on the tree the writes were made on), is merged
/// into `@` at once (see [`drop_unsettled`]). Any other record jjfsd didn't
/// apply is dropped. Then, if `root` is `@`'s tree at head (a restarted
/// jjfsd serves what `ListWorkspaces` gives), the working copy records `@`.
///
/// Any root is accepted: a view behind the working copy or `@` is not an
/// error. Returns whether the view lags `@`, so that the caller brings it
/// there with a snapshot (which never checks out over jjfsd's writes).
/// Changes nothing and fails with `Aborted` if `still_latest`, asked once
/// the command lock is held, says the attach was superseded or given up.
///
/// Call from a blocking thread.
pub(crate) fn reconcile_attach(
    daemon: &Daemon,
    workspace: &jjfsd_proto::v1alpha::WorkspaceRef,
    root: &[u8],
    instance_id: &str,
    still_latest: &dyn Fn() -> bool,
) -> Result<bool, DaemonError> {
    let entry = super::registry_entry(daemon, workspace)
        .map_err(|status| DaemonError::precondition("VFS_NOT_SERVED", status.message()))?;
    let invocation = super::background_invocation(daemon, &entry)?;
    // The programs the attach starts (gpg or ssh-keygen to sign the commit
    // that merging a lost snapshot's writes into `@` rewrites) get the
    // latest client's environment, as a background snapshot's do.
    invocation.with_environment(|| {
        reconcile_attach_as(
            daemon,
            workspace,
            root,
            instance_id,
            &invocation,
            still_latest,
        )
    })
}

/// [`reconcile_attach`] with the configuration of `invocation`.
fn reconcile_attach_as(
    daemon: &Daemon,
    workspace: &jjfsd_proto::v1alpha::WorkspaceRef,
    root: &[u8],
    instance_id: &str,
    invocation: &Invocation,
    still_latest: &dyn Fn() -> bool,
) -> Result<bool, DaemonError> {
    let workspace_key = super::key_of(workspace);
    // Not during a command: a command may be about to publish.
    let lock = daemon.vfs.command_lock_of(&workspace_key);
    let _command = daemon.stats.lock_command(&lock);
    // Checked under the lock: a newer attach reconciles only while holding
    // it. An attach that a newer one superseded, or that jjfsd gave up,
    // while it waited for the lock changes nothing: its root may no longer
    // be what jjfsd serves. An attach given up after this check reconciles
    // to the end and installs no session, as one whose stream broke right
    // after it attached; its root was still served, since the workspace
    // has had no session (so no checkout) since the attach began.
    if !still_latest() {
        return Err(DaemonError::new(
            tonic::Code::Aborted,
            "VFS_ATTACH_SUPERSEDED",
            "a newer attach of the workspace superseded this one, or jjfsd gave it up",
        ));
    }
    let cached = daemon.workspaces.get(invocation)?;
    let mut workspace = daemon.workspaces.lock(&cached)?;
    let local = local_entry(&cached, &workspace);
    // No command to tell: the next one gets the notices.
    let mut notices = vec![];
    let mut settled = settle_pending(
        daemon,
        &mut workspace,
        &workspace_key,
        root,
        invocation,
        local,
        &mut notices,
    );
    // A pending snapshot whose base jjfsd serves stays for the snapshot
    // that follows the attach (see [`settle_on_snapshot_base`]).
    let mut left = false;
    if matches!(settled, Ok(false)) {
        let stores = LocalStores::of(local, &workspace);
        settled = match settle_on_snapshot_base(
            &mut workspace,
            &workspace_key,
            stores.as_ref(),
            root,
            None,
            Some(instance_id),
        ) {
            Ok(OnSnapshotBase::Left) => {
                left = true;
                Ok(true)
            }
            Ok(_) => drop_unsettled(
                daemon,
                &mut workspace,
                &workspace_key,
                invocation,
                local,
                root,
                &mut notices,
            )
            .map(|()| true),
            Err(err) => Err(err),
        };
    }
    daemon.vfs.queue_notices(
        &workspace_key,
        notices
            .iter()
            .map(|notice| KeptNotice::plain(earlier(notice)))
            .collect(),
    );
    settled?;
    if left {
        return Ok(true);
    }
    let repo = engine::load_repo_reporting(&workspace, invocation, &mut vec![])?;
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
/// re-attach, a snapshot or `drop_unsettled` shows it), with its operation,
/// left unpublished, so that someone can look at it by hand:
///
/// * a snapshot's operation may hold writes that jjfsd reported and then
///   lost in a crash;
/// * a command's operation is what the command would have done: the command
///   failed, and nothing of it was applied.
fn log_dropped(key: &WorkspaceKey, pending: &Pending) {
    if let Some(message) = dropped_message(pending) {
        eprintln!(
            "jj-daemon: workspace {} of repository {}: {message}",
            key.1, key.0
        );
    }
}

/// What [`log_dropped`] logs, if anything.
fn dropped_message(pending: &Pending) -> Option<String> {
    let id = pending.operation_id.as_ref()?.hex();
    Some(match pending.kind {
        // An older jj-daemon wrote no kind: the operation may hold writes.
        PendingKind::Snapshot | PendingKind::Unrecorded => format!(
            "dropping unpublished operation {id}, whose checkout jjfsd didn't apply. It may hold \
             writes jjfsd reported and then lost; inspect it with `jj op show {id}` or bring it \
             back with `jj op restore {id}`"
        ),
        PendingKind::Command => format!(
            "dropping unpublished operation {id} of a command whose checkout jjfsd didn't apply: \
             the command failed and changed nothing. `jj op show {id}` shows what it would have \
             done"
        ),
    })
}

/// The most paths an error lists.
const MAX_LISTED_PATHS: usize = 20;

/// `paths`, for a message: at most [`MAX_LISTED_PATHS`], then how many
/// more.
fn written_paths(paths: &[&str]) -> String {
    let mut listed = paths
        .iter()
        .take(MAX_LISTED_PATHS)
        .copied()
        .collect::<Vec<_>>()
        .join(", ");
    if paths.len() > MAX_LISTED_PATHS {
        listed = format!("{listed} and {} more", paths.len() - MAX_LISTED_PATHS);
    }
    listed
}

/// The paths of a snapshot's changed entries.
fn entry_paths(entries: &[jjfsd_proto::v1alpha::ChangedEntry]) -> Vec<&str> {
    entries
        .iter()
        .map(|entry| entry.repo_path.as_str())
        .collect()
}

/// The paths of `entries` whose value differs between `base` and
/// `with_writes` (the entries applied to `base`), each once: a file
/// created and removed again before the snapshot (such as the temporary
/// file of `sed -i`, renamed over another) is not among them. All the
/// entries' paths if none differs. In the order of the entries.
fn changed_paths<'a>(
    base: &MergedTree,
    with_writes: &MergedTree,
    entries: &'a [jjfsd_proto::v1alpha::ChangedEntry],
) -> Result<Vec<&'a str>, DaemonError> {
    let mut paths: Vec<&str> = vec![];
    let mut seen = std::collections::HashSet::new();
    for entry in entries {
        let path = entry.repo_path.as_str();
        if !seen.insert(path) {
            continue;
        }
        let Ok(repo_path) = jj_lib::repo_path::RepoPath::from_internal_string(path) else {
            continue;
        };
        let before = base.path_value(repo_path).block_on().map_err(backend)?;
        let after = with_writes
            .path_value(repo_path)
            .block_on()
            .map_err(backend)?;
        if before != after {
            paths.push(path);
        }
    }
    if paths.is_empty() {
        return Ok(entry_paths(entries));
    }
    Ok(paths)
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
    // An id of another length than the store's names no tree in it.
    let found = if id.as_bytes().len() == store.empty_tree_id().as_bytes().len() {
        store
            .get_tree(RepoPathBuf::root(), &id)
            .block_on()
            .map(drop)
    } else {
        Err(BackendError::ObjectNotFound {
            object_type: "tree".to_owned(),
            hash: id.hex(),
            source: Some("the id has another length than the store's".into()),
        })
    };
    match found {
        Ok(()) => Ok(MergedTree::resolved(store.clone(), id)),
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
                    written_paths(&entry_paths(&result.entries))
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
        written_paths(&entry_paths(entries))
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
    /// `@`, if jjfsd serves another tree (the writes, given here, were
    /// merged into a moved `@`, or went elsewhere): the mount still has to
    /// follow it.
    follow: Option<(Commit, Vec<u8>)>,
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
            if done.follow_skipped {
                // The head watcher tries again at its next poll.
                daemon.vfs.follow_was_skipped(&key);
            }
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
    // With the instance id of the jjfsd that answered.
    let (result, instance_id) = control::snapshot(daemon, &key).map_err(control_error)?;
    // In jj-server, publishing the writes moves the workspace's record.
    let claim = crate::server::Claim::of(workspace, &invocation.settings)?;
    // Once for the whole snapshot (see `Local`).
    let cached = daemon.workspaces.get(invocation)?;
    let local = local_entry(&cached, workspace);
    // A checkout whose answer was lost, or whose record a failure left:
    // the base tells whether jjfsd applied it; on the tree a pending
    // snapshot's writes were made on, the entries do.
    let mut dropped = None;
    if !settle_pending(
        daemon,
        workspace,
        &key,
        &result.base_root_tree_id,
        invocation,
        local,
        notices,
    )? {
        let stores = LocalStores::of(local, workspace);
        match settle_on_snapshot_base(
            workspace,
            &key,
            stores.as_ref(),
            &result.base_root_tree_id,
            Some(&result.entries),
            instance_id.as_deref(),
        )? {
            OnSnapshotBase::Dropped(written) => dropped = written,
            OnSnapshotBase::No | OnSnapshotBase::Left => drop_unsettled(
                daemon,
                workspace,
                &key,
                invocation,
                local,
                &result.base_root_tree_id,
                notices,
            )?,
        }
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
    let local_stores = LocalStores::of(local, workspace);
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
                claim.as_ref(),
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
        local_stores.as_ref(),
        &result,
        instance_id.as_deref(),
        dropped,
    )?;
    let mut snapshotted = recorded.snapshotted;
    let mut followed = Ok(());
    if let Some((wc_commit, served)) = recorded.follow {
        // Strictly: skipped while jjfsd has writes since the snapshot, which
        // the next snapshot merges.
        followed = workspace
            .start_working_copy_mutation()
            .block_on()
            .map_err(backend)
            .and_then(|locked| {
                follow(
                    daemon,
                    &key,
                    locked,
                    &snapshotted.repo,
                    &wc_commit,
                    &served,
                    claim.as_ref(),
                )
            })
            .map(|followed| snapshotted.follow_skipped = followed.is_none());
    }
    if let Some(mut notice) = recorded.notice {
        if snapshotted.follow_skipped || followed.is_err() {
            notice = notice.replace(SHOWS_AT, SHOWS_AT_LATER);
        }
        eprintln!(
            "jj-daemon: workspace {} of repository {}: {notice}",
            key.1, key.0
        );
        notices.push(notice);
    }
    followed?;
    Ok(snapshotted)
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

/// How many attempts, counting the first, a snapshot makes to publish its
/// writes while another jj process, mount or machine keeps publishing first:
/// in jj-server, a move of the workspace's record (`WORKSPACE_MOVED_ON_SERVER`,
/// at the check or at the publish); with the local stores, a new operation
/// head (`VFS_HEAD_MOVED`). Each attempt after the first records the same
/// writes on the new head. [`merge_after_move`], which settles a pending
/// snapshot, makes as many.
const CLAIM_ATTEMPTS: usize = 5;

/// The error after [`CLAIM_ATTEMPTS`] refused attempts of one snapshot
/// whose checkout jjfsd applied: the mount serves the writes, recorded in
/// the pending checkout.
fn kept_moving(name: &WorkspaceName, err: DaemonError) -> DaemonError {
    DaemonError {
        message: format!(
            "Another jj process, mount or machine kept publishing changes to workspace {} during \
             this snapshot. The mount keeps the writes, and jj-daemon records them at the next \
             snapshot",
            name.as_symbol()
        ),
        // The refusal's own hint says to run the command again: here the
        // mount kept the writes, and the next snapshot records them.
        hints: vec![KEPT_WRITES_HINT.to_owned()],
        ..err
    }
}

/// The hint of a snapshot that gave up publishing while the mount keeps its
/// writes: they aren't lost, and the next snapshot records them.
const KEPT_WRITES_HINT: &str = "Nothing is lost: run `jj status` once the other jj process, mount \
                                or machine has stopped publishing, and it records the mount's \
                                writes.";

/// Whether `err` refused a snapshot's publish because another machine or
/// mount published first: in jj-server, a move of the workspace's record;
/// locally, a new operation head.
fn moved(err: &DaemonError) -> bool {
    err.reason == crate::server::WORKSPACE_MOVED_ON_SERVER
        || err.reason == crate::server::HEAD_MOVED
}

/// The repository at the operation heads, counted in `head_loads` (and a
/// merge of divergent heads in `head_merges`).
fn reload_head(
    repo_loader: &jj_lib::repo::RepoLoader,
    name: &WorkspaceName,
) -> Result<Arc<ReadonlyRepo>, DaemonError> {
    crate::engine::load_at_head(repo_loader, name).map_err(backend)
}

/// Records the writes of a snapshot (`result`) and brings the working copy
/// and jjfsd's view to the resulting `@`:
///
/// 1. The writes' base is the tree B that jjfsd's base names, with its
///    commit C: the working copy's tree and commit (normally), or `@`'s at
///    head. On any other tree in the store, B is that tree and C is `@` at
///    head, with a notice that the writes were on a tree jj-daemon hadn't
///    checked out there; a tree the store doesn't have is an error that
///    names the problem, and jjfsd keeps the writes (see
///    [`unknown_base_tree`]). B is C's tree, except then, or after writes
///    were merged into a moved `@` C: then B is the tree those writes were
///    made on, with the writes, which jjfsd still serves.
/// 2. The writes are applied to B, giving W.
/// 3. If C's change has exactly one visible commit S at head (C itself, or
///    another mount's rewrite of C), the writes are merged into a target T:
///    the three-way merge of T's tree, B as the base, and W. T is `@` if
///    `@` is S or descends from S, else S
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
/// Then W is checked out on jjfsd, keeping later writes: that retires the
/// snapshot's writes, and changes no file. Only then is the operation
/// published, as for any snapshot, and the working copy records W, with
/// `@`. If `@`'s tree is not W (the writes were merged into a moved `@`, or
/// went elsewhere), the mount then follows `@` with a strict checkout,
/// which jjfsd refuses while it has writes since the snapshot (see
/// [`follow`]): those were made on W, and the next snapshot merges them
/// into `@` as above. Checking `@`'s tree out at once, keeping later
/// writes, would put them on top of `@`'s version of their files, and the
/// next snapshot would record them as edits of that version, silently
/// undoing the other side's change. In jj-server, everything written is
/// sent to the server before jjfsd checks out (see
/// [`crate::server::flush_staged_writes`]).
///
/// In jj-server (`claim`), the workspace's record must be at an operation
/// the new one builds on: checked before jjfsd checks out, and moved with
/// the publish, in one jj-server call. If another machine moved the record
/// meanwhile (`WORKSPACE_MOVED_ON_SERVER`), at the check or at the publish,
/// the snapshot loads the new head and does steps 3 and 4 again with the
/// same writes, and publishes again; jjfsd serves W either way, so it
/// checks nothing out again. At the publish, jjfsd has retired the writes
/// already, so they are only in the refused operation and in this
/// snapshot: they are never dropped. If a redo's rewrite of the target is
/// the very commit the last attempt wrote (another machine moved only `@`,
/// within the same second), that attempt's operation is merged with the
/// head instead, as jj-lib can't write the same commit again. After
/// [`CLAIM_ATTEMPTS`] moves, the error is returned; the pending checkout
/// stays, and the next snapshot or attach settles it.
///
/// `dropped` is the operation and rewrite of `@` of a pending snapshot that
/// jjfsd never checked out and whose writes it still reports (see
/// [`settle_on_snapshot_base`]): the first attempt treats it as the last
/// attempt's.
#[expect(clippy::too_many_arguments)]
fn record_writes(
    daemon: &Daemon,
    name: &WorkspaceName,
    invocation: &Invocation,
    mut locked: LockedWorkspace<'_>,
    head: Arc<ReadonlyRepo>,
    immutability: &Immutability<'_>,
    claim: Option<&crate::server::Claim>,
    local_stores: Option<&LocalStores>,
    result: &jjfsd_proto::v1alpha::SnapshotResult,
    instance_id: Option<&str>,
    dropped: Option<(Operation, Commit)>,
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
            (commit, recorded_tree, recorded_root, operation_id, false)
        } else if result.base_root_tree_id == head_root.to_bytes() {
            (
                head_wc.clone(),
                head_wc.tree(),
                head_root,
                head.op_id().clone(),
                false,
            )
        } else {
            // A third tree in the store: B is that tree, and C is `@`, into
            // whose tree the writes are merged three ways (`on_base_commit`),
            // as after writes merged into a moved `@`.
            (
                head_wc.clone(),
                unknown_base_tree(&store, result)?,
                TreeId::new(result.base_root_tree_id.clone()),
                head.op_id().clone(),
                true,
            )
        };
    let with_writes = apply_changes(&daemon.stats, &base_tree, &base_root, &result.entries)
        .block_on()
        .map_err(|err| match err {
            ApplyError::Invalid { ref reserved, .. } => {
                // jjfsd retires no entry of a refused snapshot, so every
                // later snapshot reports this one again.
                let hint = match reserved {
                    Some(reserved) => format!(
                        "Every command in this workspace fails the same way until `{reserved}` is \
                         gone from the mount: remove or rename it"
                    ),
                    None => {
                        "jjfsd sent an invalid snapshot entry; this is a bug in jjfsd".to_owned()
                    }
                };
                let mut error = DaemonError::invalid("VFS_INVALID_SNAPSHOT", &err);
                error.hints.push(hint);
                error
            }
            ApplyError::UnexplainedRemoval { ref path } => {
                let mut error = DaemonError::invalid("VFS_INVALID_SNAPSHOT", &err);
                error.hints.push(format!(
                    "The writes are safe in the mount, but every command in this workspace fails \
                     the same way until those next to or below `{path}` are gone: move these \
                     files out of the mount. They are among: {}",
                    written_paths(&entry_paths(&result.entries))
                ));
                error
            }
            // The store failed, not jjfsd's entries.
            ApplyError::Backend(err) => backend(err),
        })?;
    // The paths a notice names, looked up only when there is a notice.
    let changed = || changed_paths(&base_tree, &with_writes, &result.entries);
    let with_writes_root = flatten(&with_writes)
        .block_on()
        .map_err(backend)?
        .to_bytes();
    // The writes on C itself. The working copy may record a tree other than
    // C's, after writes were merged into a moved `@` (see below): then they
    // are merged into C's tree three ways.
    let on_base_commit =
        if base_commit.tree().tree_ids_and_labels() == base_tree.tree_ids_and_labels() {
            with_writes.clone()
        } else {
            MergedTree::merge(Merge::from_vec(vec![
                (base_commit.tree(), base_commit.conflict_label()),
                (base_tree.clone(), "the mount's base".to_owned()),
                (with_writes.clone(), "the mount's writes".to_owned()),
            ]))
            .block_on()
            .map_err(backend)?
        };
    // Whether jjfsd retired the snapshot's entries (see below).
    let mut retired = false;

    let mut head = head;
    // The attempt, from 1 to [`CLAIM_ATTEMPTS`].
    let mut attempt = 1;
    // The last attempt's rewrite of the target, and its operation, which
    // wasn't published: at first, that of a pending snapshot dropped
    // because jjfsd still holds its writes (see [`settle_on_snapshot_base`]).
    let mut previous: Option<(Operation, Commit)> = dropped;
    // The fallback's operation (step 4), written once, on the base's
    // operation or on the head, with where it put the writes: a redo merges
    // the same one with its head, as writing the same rewrite of C again
    // would fail ("Newly-created commit ... already exists").
    let mut fallback_written: Option<(WritesIn, Operation, CommitId)> = None;
    loop {
        let head_wc = &store
            .get_commit(&wc_commit_of(head.view(), &name)?)
            .map_err(backend)?;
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
        // Whether merging the writes made new conflicts, in this attempt.
        let new_conflicts;
        // Whether the writes went into a rewrite of `@` at head (merged
        // three ways with the tree they were made on); otherwise into another
        // commit, or the fallback's merge.
        let mut into_at = false;
        let (recorded, wc_id) = if let Some(Target {
            commit: target,
            at,
            on_top,
        }) = target
        {
            // At head: merge the writes into the target.
            let new_tree = if target.id() == base_commit.id() {
                on_base_commit.clone()
            } else {
                MergedTree::merge(Merge::from_vec(vec![
                    (target.tree(), target.conflict_label()),
                    (
                        base_tree.clone(),
                        format!("{} (the mount's base)", base_commit.conflict_label()),
                    ),
                    (with_writes.clone(), "the mount's writes".to_owned()),
                ]))
                .block_on()
                .map_err(backend)?
            };
            // New conflicts in `@` from merging the writes deserve a word.
            let new_tree_conflicts = new_tree.has_conflict() && !target.tree().has_conflict();
            new_conflicts = new_tree_conflicts;
            let writes_in = if at {
                WritesIn::At
            } else if on_top {
                WritesIn::ChangeOnTop
            } else {
                WritesIn::Change
            };
            let (recorded, written_to, wc_id) =
                if new_tree.tree_ids_and_labels() == target.tree().tree_ids_and_labels() {
                    (Recorded::Nothing, target.clone(), head_wc.id().clone())
                } else if let Some((previous_operation, previous_commit)) = previous
                    .as_ref()
                    .filter(|(_, written)| !on_top && same_rewrite(written, &target, &new_tree))
                {
                    // The last attempt wrote this very rewrite (another
                    // machine moved only `@`, say with `jj edit`): writing
                    // it again would fail, so that attempt's operation is
                    // merged with the head. On a conflict over `@`, the
                    // first side's wins: the head's, unless the target is
                    // `@`.
                    let mut operations = vec![previous_operation.clone(), head.operation().clone()];
                    if !at {
                        operations.reverse();
                    }
                    crate::stats::PROCESS.head_merge();
                    let (merged, _) = repo_loader
                        .merge_operations(
                            operations,
                            Some(&name),
                            Some("reconcile divergent operations"),
                            invocation
                                .attributes
                                .iter()
                                .map(|(k, v)| (k.clone(), v.clone()))
                                .chain([writes_in.attribute(previous_commit)]),
                        )
                        .block_on()
                        .map_err(backend)?;
                    let written_to = one_visible(&merged, previous_commit.change_id())?
                        .unwrap_or_else(|| previous_commit.clone());
                    let wc_id = wc_commit_of(merged.view(), &name)?;
                    (Recorded::Merged(merged), written_to, wc_id)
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
                    let (key, value) = writes_in.attribute(&written_to);
                    tx.set_attribute(key, value);
                    let wc_id = wc_commit_of(tx.repo().view(), &name)?;
                    let unpublished = tx
                        .write("snapshot working copy")
                        .block_on()
                        .map_err(backend)?;
                    (Recorded::Linear(unpublished), written_to, wc_id)
                };
            if let Recorded::Linear(unpublished) = &recorded
                && !on_top
            {
                previous = Some((unpublished.operation().clone(), written_to.clone()));
            }
            if at && !on_top && !matches!(recorded, Recorded::Nothing) {
                into_at = true;
            }
            if at && new_tree_conflicts && !unknown_base && !matches!(recorded, Recorded::Nothing) {
                notice = Some(format!(
                    "{WARNING}The mount's writes ({}) conflict with changes made to @ in another \
                     mount or workspace: {CONFLICTS}, which the mount shows with markers",
                    written_paths(&changed()?),
                ));
            }
            if !at && !matches!(recorded, Recorded::Nothing) {
                let place = if on_top {
                    "a new commit on top of the immutable commit of the change they were made on"
                } else {
                    "the change they were made on"
                };
                notice = Some(went_elsewhere(&changed()?, &written_to, place));
            }
            (recorded, wc_id)
        } else {
            // Fallback: a rewrite of C where it is visible, merged with the
            // head. If that operation is gone (`jj op abandon`, `jj util
            // gc`), on the head instead.
            let (base_operation, operation) =
                match repo_loader.load_operation(&base_operation).block_on() {
                    Ok(operation) => (base_operation.clone(), operation),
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
            new_conflicts = on_base_commit.has_conflict() && !base_commit.tree().has_conflict();
            let immutable = immutability.is_immutable(head.as_ref(), &base_commit);
            let writes_in = if immutable {
                WritesIn::BaseOnTop
            } else {
                WritesIn::Change
            };
            // Written already by an earlier attempt, on the base's operation
            // or on that attempt's head: that one is merged with this
            // attempt's head. Every attempt writes the same commit (C, or a
            // new commit on it, with the same tree), whichever operation it
            // is written on.
            let cached = fallback_written
                .as_ref()
                .filter(|(place, _, _)| *place == writes_in)
                .map(|(_, written, wc_id)| (written.clone(), wc_id.clone()));
            let (written, wc_id) = match cached {
                Some((written, wc_id)) => (Ok(written), wc_id),
                None => {
                    let mut tx = engine::start_transaction(&base_repo, invocation, &name);
                    tx.set_is_snapshot(true);
                    let written_to = if immutable {
                        // Never rewritten: a new `@` on top of it.
                        let written_to = tx
                            .repo_mut()
                            .new_commit(vec![base_commit.id().clone()], on_base_commit.clone())
                            .write()
                            .block_on()
                            .map_err(backend)?;
                        engine::edit_workspace(tx.repo_mut(), name.clone(), &written_to)?;
                        written_to
                    } else {
                        async {
                            let written_to = tx
                                .repo_mut()
                                .rewrite_commit(&base_commit)
                                .await
                                .set_tree(on_base_commit.clone())
                                .write()
                                .await?;
                            tx.repo_mut().rebase_descendants().await?;
                            Ok::<_, jj_lib::backend::BackendError>(written_to)
                        }
                        .block_on()
                        .map_err(backend)?
                    };
                    let (key, value) = writes_in.attribute(&written_to);
                    tx.set_attribute(key, value);
                    let wc_id = wc_commit_of(tx.repo().view(), &name)?;
                    let unpublished = tx
                        .write("snapshot working copy")
                        .block_on()
                        .map_err(backend)?;
                    fallback_written =
                        Some((writes_in, unpublished.operation().clone(), wc_id.clone()));
                    if base_operation == *head.op_id() {
                        // On the head itself (the base's operation is the
                        // head, or is gone).
                        (Err(unpublished), wc_id)
                    } else {
                        (
                            Ok(unpublished.leave_unpublished().operation().clone()),
                            wc_id,
                        )
                    }
                }
            };
            match written {
                Err(unpublished) => (Recorded::Linear(unpublished), wc_id),
                Ok(written) => {
                    // On a conflict over the workspace's `@`, the merge keeps the
                    // first side's. The snapshot first only if the head's `@` is
                    // what jj-lib put in place of C when it was abandoned (or a
                    // rewrite of C): the mount keeps serving the writes.
                    // Otherwise another mount moved `@` on purpose (`jj new`, `jj
                    // edit`, which abandon an empty `@`), and that move stands:
                    // the writes stay in their change, with a notice, as in stock
                    // jj.
                    let keep_head_at = !replaces_or_rewrites(
                        head.as_ref(),
                        base_repo.as_ref(),
                        &base_commit,
                        head_wc,
                    )?;
                    let mut operations = vec![written.clone(), head.operation().clone()];
                    if keep_head_at {
                        operations.reverse();
                    }
                    // The commit with the writes, named for a later settle.
                    let writes_attribute = writes_in_of(&written, &store)
                        .map(|(commit, place)| place.attribute(&commit));
                    crate::stats::PROCESS.head_merge();
                    let (merged, _) = repo_loader
                        .merge_operations(
                            operations,
                            Some(&name),
                            Some("reconcile divergent operations"),
                            invocation
                                .attributes
                                .iter()
                                .map(|(k, v)| (k.clone(), v.clone()))
                                .chain(writes_attribute),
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
                        notice = Some(went_elsewhere(&changed()?, &written_to, place));
                    }
                    let wc_id = wc_commit_of(merged.view(), &name)?;
                    (Recorded::Merged(merged), wc_id)
                }
            }
        };

        if unknown_base && notice.is_none() && recorded.operation().is_some() {
            notice = Some(merged_from_unknown_base(&result.entries, new_conflicts));
        }

        #[cfg(test)]
        if let Some(hook) = daemon.vfs.before_claim.lock().expect("hook lock").as_mut() {
            hook(attempt);
        }
        // In jj-server, the record must be at an operation this one builds on,
        // checked before jjfsd changes anything.
        let checked = match (claim, recorded.operation()) {
            (Some(claim), Some(operation)) => match claim.check(operation) {
                Ok(checked) => Some(checked),
                Err(err) => {
                    recorded.leave_unpublished();
                    if err.reason == crate::server::WORKSPACE_MOVED_ON_SERVER
                        && attempt < CLAIM_ATTEMPTS
                    {
                        attempt += 1;
                        head = reload_head(&repo_loader, &name)?;
                        continue;
                    }
                    // After a refused publish, the mount serves its tree.
                    return Err(match vfs_locked(&mut locked).pending() {
                        Some(_) if err.reason == crate::server::WORKSPACE_MOVED_ON_SERVER => {
                            kept_moving(&name, err)
                        }
                        _ => err,
                    });
                }
            },
            _ => None,
        };

        // In jj-server, everything written above goes to the server before
        // jjfsd retires the writes: until the publish, the client library
        // may hold it only in this process. If that fails, jjfsd keeps the
        // writes (or, after a refused publish, the pending record does), and
        // the snapshot is tried again.
        if let Some(claim) = claim
            && let Err(err) = claim.flush(
                &wc_id,
                recorded.operation().map(Operation::id),
                std::slice::from_ref(&with_writes_root),
            )
        {
            recorded.leave_unpublished();
            return Err(err);
        }

        let operation_id = match &recorded {
            Recorded::Nothing => None,
            Recorded::Linear(unpublished) => Some(unpublished.operation().id().clone()),
            Recorded::Merged(merged) => Some(merged.op_id().clone()),
        };
        // Recorded first: if jjfsd applies the checkout but its answer is
        // lost, its next attach tells, and the operation is published then.
        // After a refused publish, this replaces the refused operation's
        // record: jjfsd serves the same tree for both.
        let pending = Pending {
            // Nothing to publish: the working copy records the head.
            at_operation_id: operation_id.is_none().then(|| head.op_id().clone()),
            root: with_writes_root.clone(),
            tree: with_writes.clone(),
            commit_id: Some(wc_id.clone()),
            kind: crate::vfs::working_copy::PendingKind::Snapshot,
            // The tree the writes were made on, wherever they went: if
            // the answer is lost, an attach on it tells that jjfsd
            // didn't apply the checkout.
            base_tree: operation_id.is_some().then(|| base_tree.clone()),
            transaction_id: None,
            // The jjfsd that answered the snapshot, which the checkout
            // goes to: if it attaches again, it still holds every write
            // it didn't apply.
            instance_id: instance_id.map(str::to_owned),
            writes_elsewhere: operation_id.is_some() && !into_at,
            operation_id,
        };
        if let Err(err) = record_pending_durably(&mut locked, pending.clone(), local_stores) {
            recorded.leave_unpublished();
            return Err(err);
        }
        // Retire the entries the snapshot saw, keeping later ones on top of W
        // (see above). Once: after a refused publish, jjfsd serves W already.
        if !retired {
            if let Err(err) = control::checkout(
                daemon,
                key,
                with_writes_root.clone(),
                Some(result.snapshot_gen),
            ) {
                recorded.leave_unpublished();
                if err.is_uncertain() {
                    // The re-attach publishes it.
                    return Err(uncertain_checkout(err));
                }
                if pending.operation_id.is_none() {
                    clear_refused(key, vfs_locked(&mut locked).clear());
                    return Err(control_error(err));
                }
                // The operation holds writes jjfsd didn't retire, or retired
                // in part: the record stays, with the instance id of the
                // jjfsd that answered the snapshot, for the next snapshot or
                // attach to supersede or merge it (see
                // [`settle_on_snapshot_base`]), so that a jjfsd that exits now
                // loses none of them. An answered failure may come after
                // jjfsd retired some entries (its apply pass failed halfway),
                // which its instance id then no longer vouches for: the
                // session is dropped, so that jjfsd attaches again with the
                // id it holds now (a new one after such a failure; see
                // `ControlAttach.instance_id`).
                if matches!(err, ControlFailure::Failed(_) | ControlFailure::Dirty(_)) {
                    control::detach(daemon, key);
                }
                eprintln!(
                    "jj-daemon: workspace {} of repository {}: the checkout of snapshot operation \
                     {} failed ({}); its record stays, for the next snapshot or attach to settle",
                    key.1,
                    key.0,
                    pending
                        .operation_id
                        .as_ref()
                        .map(|id| id.hex())
                        .unwrap_or_default(),
                    err
                );
                return Err(control_error(err));
            }
            retired = true;
        }
        // Publish; in jj-server, with the record's move.
        let published = match recorded {
            Recorded::Nothing => Ok(head.clone()),
            Recorded::Linear(unpublished) => match claim.zip(checked.as_ref()) {
                Some((claim, checked)) => {
                    let written = unpublished.leave_unpublished();
                    claim
                        .publish(checked, written.operation())
                        .map(|()| written)
                }
                // Only on the head it was written on: a concurrent snapshot
                // of another mount would make `@` divergent.
                None => {
                    let written = unpublished.leave_unpublished();
                    crate::server::publish_on_heads(&repo_loader, written.operation())
                        .map(|()| written)
                }
            },
            Recorded::Merged(merged) => match claim.zip(checked.as_ref()) {
                Some((claim, checked)) => {
                    claim.publish(checked, merged.operation()).map(|()| merged)
                }
                None => crate::server::publish_on_heads(&repo_loader, merged.operation())
                    .map(|()| merged),
            },
        };
        let repo = match published {
            Ok(repo) => repo,
            Err(err) if moved(&err) && attempt < CLAIM_ATTEMPTS => {
                // Another machine moved the record after the check, or
                // another mount published on the local head first. jjfsd
                // serves this operation's tree and has retired the writes:
                // record them again on the new head. jjfsd serves their tree
                // already, so the next attempt checks nothing out; once it
                // is published, the mount follows `@` (see above).
                eprintln!(
                    "jj-daemon: workspace {} of repository {}: another jj process, mount or \
                     machine published during this snapshot ({}); recording the mount's writes \
                     again on its new @",
                    key.1, key.0, err.reason
                );
                attempt += 1;
                head = reload_head(&repo_loader, &name)?;
                continue;
            }
            Err(err) if moved(&err) => {
                // The pending checkout stays: jjfsd serves its tree, and the
                // next snapshot or attach records the writes in it.
                return Err(kept_moving(&name, err));
            }
            Err(err) => return Err(err),
        };
        let wc = vfs_locked(&mut locked);
        sync_before_forget(wc, local_stores)?;
        wc.set_tree(with_writes);
        wc.set_commit_id(Some(wc_id.clone()));
        locked
            .finish(repo.op_id().clone())
            .block_on()
            .map_err(backend)?;
        let wc_commit = store.get_commit(&wc_id).map_err(backend)?;
        let root = flatten(&wc_commit.tree()).block_on().map_err(backend)?;
        return Ok(WritesRecorded {
            snapshotted: Snapshotted {
                repo,
                checked_out: true,
                follow_skipped: false,
            },
            notice,
            follow: (root.to_bytes() != with_writes_root).then_some((wc_commit, with_writes_root)),
        });
    }
}

/// The local stores of a repository, which jj-lib and gix write without
/// syncing them.
/// The workspace's cached entry when its stores are local, None in
/// jj-server. Taken once per snapshot or attach and passed down, so that
/// every sync in it goes through the same handles, even if a settings
/// change reloads the entry meanwhile.
type Local<'a> = Option<&'a Arc<crate::engine::WorkspaceEntry>>;

/// `cached`, if `workspace`'s stores are local: the same check as the
/// working copy's gate ([`crate::vfs::working_copy::syncs_locally`]).
fn local_entry<'a>(
    cached: &'a Arc<crate::engine::WorkspaceEntry>,
    workspace: &Workspace,
) -> Local<'a> {
    crate::vfs::working_copy::syncs_locally(workspace.repo_loader().store()).then_some(cached)
}

struct LocalStores {
    /// The workspace's cached entry, whose store filesystems were opened
    /// when it loaded (see [`crate::engine::WorkspaceEntry::local_stores`]).
    cached: Arc<crate::engine::WorkspaceEntry>,
    /// The operation heads directory, whose entries a publish adds and
    /// removes.
    heads: PathBuf,
    /// Whether [`Self::sync`] ran. The holder writes nothing to the stores
    /// after its last sync but a publish, which [`sync_before_forget`]
    /// then makes durable with the heads directory alone; a holder that
    /// writes again after a sync (see [`merge_after_move`]) resets it.
    synced: std::cell::Cell<bool>,
}

impl LocalStores {
    /// The local stores of `workspace`'s repository, with a fresh
    /// [`Self::synced`]; None in jj-server (`local`).
    fn of(local: Local<'_>, workspace: &Workspace) -> Option<Self> {
        local.map(|cached| Self {
            cached: cached.clone(),
            heads: workspace.repo_path().join("op_heads").join("heads"),
            synced: std::cell::Cell::new(false),
        })
    }

    /// Syncs the stores' filesystems. Blocking work on the caller's
    /// blocking thread, with no deadline: `syncfs` can't be interrupted,
    /// and going on without it would let a record of the mount's writes go,
    /// or jjfsd delete its copies of them, while they aren't on disk yet.
    fn sync(&self) -> Result<(), DaemonError> {
        self.cached.local_stores.sync().map_err(store_sync_error)?;
        self.synced.set(true);
        Ok(())
    }
}

/// The paths of the local stores of the repository at `repo_path`: the
/// repository (with the index), the operation store and operation heads
/// (each may be another filesystem), and on the Git backend the Git objects
/// and refs, which may be in another Git repository.
pub(crate) fn local_store_paths(store: &Store, repo_path: &Path) -> Vec<PathBuf> {
    let mut paths = vec![
        repo_path.to_owned(),
        repo_path.join("op_store"),
        repo_path.join("op_heads"),
    ];
    if let Some(backend) = store.backend_impl::<jj_lib::git_backend::GitBackend>() {
        let git_repo = backend.git_repo();
        paths.push(git_repo.objects.store_ref().path().to_owned());
        paths.push(git_repo.common_dir().to_owned());
    }
    paths
}

fn store_sync_error(err: std::io::Error) -> DaemonError {
    DaemonError::internal(format!("Cannot sync the repository to disk: {err}"))
}

/// Records a snapshot's pending checkout, before jjfsd retires its writes
/// (the first attempt) or the publish (a retry). With the local stores
/// (`local_stores`), on every attempt, first syncs them, and fails if the
/// record's directory can't be synced: a power loss must not keep the
/// record, or the checkout, and lose the objects it names. After either
/// error the new record may be in place all the same, as the rename comes
/// before the directory sync; it names objects on disk then. In jj-server
/// (`None`), the flush put the objects on the server. The record replaces
/// the last attempt's, or a superseded snapshot's (see
/// [`settle_on_snapshot_base`]), whose writes this one holds, on disk now.
fn record_pending_durably(
    locked: &mut LockedWorkspace<'_>,
    pending: Pending,
    local_stores: Option<&LocalStores>,
) -> Result<(), DaemonError> {
    let wc = vfs_locked(locked);
    let dir_sync = match local_stores {
        Some(stores) => {
            stores.sync()?;
            // It replaces only a record of an unpublished operation (the
            // last attempt's, or a superseded snapshot's): there is no head
            // to sync.
            wc.mark_pending_synced();
            DirSync::Required
        }
        None => DirSync::Warn,
    };
    wc.record_pending(pending, dir_sync).map_err(backend)
}

/// Makes the working copy's pending record safe to forget, and tells its
/// gate so (see [`LockedVfsWorkingCopy::mark_pending_synced`]). For a record
/// of the mount's writes ([`Pending::needs_sync`]) with the local stores:
/// syncs them, unless the caller synced them since its last write but a
/// publish ([`LocalStores::synced`]), then the operation heads directory,
/// so that the publish survives a power loss once the record is gone.
/// Nothing to sync for another record, nor in jj-server (`stores` None),
/// where the server holds the operation and the gate is off. On an error
/// the record stays, and the next snapshot or attach settles it again.
fn sync_before_forget(
    wc: &mut LockedVfsWorkingCopy,
    stores: Option<&LocalStores>,
) -> Result<(), DaemonError> {
    if let Some(stores) = stores
        && wc.pending().is_some_and(Pending::needs_sync)
    {
        if !stores.synced.get() {
            stores.sync()?;
        }
        crate::fs_util::sync_dir(&stores.heads).map_err(|err| {
            DaemonError::internal(format!(
                "Cannot sync the operation heads to disk: {err}. The record of the mount's writes \
                 stays, and the next snapshot or attach settles it"
            ))
        })?;
    }
    // A no-op for the gate in jj-server (`stores` None).
    wc.mark_pending_synced();
    Ok(())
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

/// How a notice that writes went elsewhere ends when the mount follows
/// `@` right away.
const SHOWS_AT: &str = "The mount now shows @";

/// [`SHOWS_AT`], when the mount couldn't follow `@` yet (it has writes
/// since the snapshot): the next snapshot records them and brings it there.
const SHOWS_AT_LATER: &str =
    "The mount still shows them, and shows @ once jj-daemon has recorded its later writes";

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
fn went_elsewhere(paths: &[&str], written_to: &Commit, place: &str) -> String {
    format!(
        "{WARNING}The mount's writes ({}) went into commit {} (change {}), {place}, which isn't @ \
         any more: @ moved, in another mount or workspace, before jj-daemon recorded them. \
         {SHOWS_AT}",
        written_paths(paths),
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
    claim: Option<&crate::server::Claim>,
) -> Result<Option<bool>, DaemonError> {
    let tree = wc_commit.tree();
    let root = flatten(&tree).block_on().map_err(backend)?.to_bytes();
    let wc = vfs_locked(&mut locked);
    let checked_out = root != base;
    if checked_out {
        // In jj-server, the tree jjfsd serves goes to the server first: its
        // flattened form, written just now if `@` has conflicts, is named by
        // no commit or operation.
        if let Some(claim) = claim {
            claim.flush(wc_commit.id(), None, std::slice::from_ref(&root))?;
        }
        let pending = Pending {
            operation_id: None,
            at_operation_id: Some(repo.op_id().clone()),
            root,
            tree: tree.clone(),
            commit_id: Some(wc_commit.id().clone()),
            kind: crate::vfs::working_copy::PendingKind::Snapshot,
            base_tree: None,
            transaction_id: None,
            instance_id: None,
            writes_elsewhere: false,
        };
        match check_out_recorded(daemon, key, wc, pending, None, &[]) {
            Ok(()) => {}
            // A write since the snapshot: the next snapshot records it.
            Err(err) if err.reason == "VFS_FILES_CHANGED" => return Ok(None),
            Err(err) => return Err(err),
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
/// it refuses.
///
/// Then jj-daemon snapshots the mount again and, if that snapshot leaves the
/// head where the command started (the writes changed nothing, as a file
/// saved unchanged or a temporary file created and deleted again), retries
/// the checkout once. Writes that the snapshot records move the head: the
/// command's `@` doesn't have them, so it isn't checked out. The snapshot's
/// notices go to `notices`, or into the error's hints. If the checkout
/// still isn't applied, the command fails with "files changed during the
/// command; retry" without publishing, and a hint about writers that keep
/// writing.
///
/// `keep_paths` are the files `jj file untrack` asks jjfsd to keep on disk
/// although the new tree lacks them; every other command passes none, and its
/// checkout deletes such files. They go with the retried checkout too.
///
/// Does nothing outside VFS workspaces, or when the command doesn't update
/// the working copy (`--at-operation`, `--ignore-working-copy`).
#[expect(clippy::too_many_arguments)]
pub(crate) fn check_out_before_publish(
    daemon: &Daemon,
    workspace: &mut Workspace,
    invocation: &Invocation,
    may_update_working_copy: bool,
    operation: &Operation,
    transaction_id: Option<&str>,
    notices: &mut Vec<String>,
    held: &mut HeldNotices,
    keep_paths: &[String],
) -> Result<(), BeforePublishError> {
    if !may_update_working_copy || !is_vfs(workspace) {
        return Ok(());
    }
    let not_applied = BeforePublishError::NotApplied;
    let view = operation
        .view()
        .block_on()
        .map_err(|err| not_applied(backend(err)))?;
    let Some(wc_id) = view.get_wc_commit_id(workspace.workspace_name()).cloned() else {
        return Ok(());
    };
    let store = workspace.repo_loader().store().clone();
    let tree = store
        .get_commit(&wc_id)
        .map_err(|err| not_applied(backend(err)))?
        .tree();
    let root = flatten(&tree)
        .block_on()
        .map_err(|err| not_applied(backend(err)))?
        .to_bytes();
    let key = key_of_invocation(invocation);
    let checkout = |workspace: &Workspace| -> Result<(), DaemonError> {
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
        // In jj-server, the command's objects and operation go to the server
        // before jjfsd serves its tree, which a re-attach would otherwise
        // publish without them.
        if let Some(config) = crate::server::config_of(workspace)? {
            crate::server::flush_staged_writes(
                &config,
                &wc_id,
                Some(operation.id()),
                std::slice::from_ref(&root),
                crate::server::CLAIM_TIMEOUT,
            )?;
        }
        let wc = workspace
            .working_copy()
            .downcast_ref::<VfsWorkingCopy>()
            .expect("a VFS workspace has a VFS working copy");
        // As for a snapshot: a re-attach settles a lost answer.
        let pending = Pending {
            operation_id: Some(operation.id().clone()),
            at_operation_id: None,
            root: root.clone(),
            tree: tree.clone(),
            commit_id: Some(wc_id.clone()),
            kind: PendingKind::Command,
            base_tree: None,
            transaction_id: transaction_id.map(str::to_owned),
            instance_id: None,
            writes_elsewhere: false,
        };
        check_out_recorded(daemon, &key, &mut { wc }, pending, None, keep_paths)
    };
    let dirty = match checkout(workspace) {
        Ok(()) => return Ok(()),
        Err(err) if err.reason == FILES_CHANGED => err,
        Err(err) => return Err(before_publish_error(err)),
    };
    // Writes since the command's snapshot. Take them in, and if they changed
    // nothing, try once more.
    let mut snapshot_notices = vec![];
    let repo = snapshot(daemon, workspace, invocation, &mut snapshot_notices, held).map_err(
        |mut err| {
            err.hints.extend(snapshot_notices.clone());
            not_applied(err)
        },
    )?;
    if operation.parent_ids() != [repo.op_id().clone()] {
        return Err(not_applied(files_changed(
            dirty,
            NotCheckedOut::HeadMoved,
            snapshot_notices,
        )));
    }
    match checkout(workspace) {
        Ok(()) => {
            notices.extend(snapshot_notices);
            Ok(())
        }
        Err(err) if err.reason == FILES_CHANGED => Err(not_applied(files_changed(
            err,
            NotCheckedOut::RefusedTwice,
            snapshot_notices,
        ))),
        Err(err) => Err(before_publish_error(err)),
    }
}

/// The reason of the error for a checkout that jjfsd refused because the
/// mount has writes (see [`control_error`]).
const FILES_CHANGED: &str = "VFS_FILES_CHANGED";

/// What `err`, from a command's strict checkout, means for the publish: an
/// uncertain checkout may be applied, anything else wasn't.
fn before_publish_error(err: DaemonError) -> BeforePublishError {
    if err.reason == CHECKOUT_UNCERTAIN {
        BeforePublishError::Uncertain(err)
    } else {
        BeforePublishError::NotApplied(err)
    }
}

/// Why a command's strict checkout wasn't applied in the end.
enum NotCheckedOut {
    /// jjfsd refused it again after jj-daemon took the writes in.
    RefusedTwice,
    /// The snapshot that took the writes in left another head: it recorded
    /// them, or another workspace or machine published meanwhile.
    HeadMoved,
}

/// The error a command fails with when writes in the mount keep its strict
/// checkout from being applied (`err`, jjfsd's refusal), with a hint about the
/// cause and the remedy, and the notices of the snapshot that took the writes
/// in.
fn files_changed(mut err: DaemonError, why: NotCheckedOut, notices: Vec<String>) -> DaemonError {
    err.hints.extend(notices);
    err.hints.push(match why {
        NotCheckedOut::RefusedTwice => {
            "Something kept writing to the mount while the command ran, also after jj-daemon took \
             those writes in and tried again: a program that keeps writing there (an IDE's \
             indexer, `cargo watch`, a build) can make every command that changes the files fail. \
             Pause it, or move its output out of the mount, and run the command again"
                .to_owned()
        }
        NotCheckedOut::HeadMoved => {
            "The repository changed while the command ran: jj-daemon recorded the mount's writes, \
             or another workspace or machine published an operation, so the command's result is \
             out of date. Run the command again; if a program keeps writing to the mount (an IDE's \
             indexer, `cargo watch`, a build), pause it first"
                .to_owned()
        }
    });
    err
}

/// What became of a command whose publish failed after jjfsd checked its new
/// `@` out (see [`settle_failed_publish`]).
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FailedPublish {
    /// No checkout of the operation is pending: nothing to do.
    Untouched,
    /// The operation is in the operation log after all: the working copy
    /// records its `@`.
    Applied,
    /// jj-server refused the operation and it isn't published: jjfsd serves
    /// the old tree again, and the command changed nothing.
    Reverted,
    /// The operation isn't known to be unpublished, or the failure isn't one
    /// that is known to come before it became a head, or jj-daemon couldn't
    /// check the old tree out again (jjfsd refused it, or its answer was
    /// lost): the record stays, and the next snapshot or attach settles
    /// it from the tree jjfsd then serves (see [`settle_pending`]).
    Unsettled,
}

impl FailedPublish {
    /// The error the command fails with, from the publish's `err`.
    pub(crate) fn error(&self, err: DaemonError) -> DaemonError {
        let message = match self {
            Self::Untouched | Self::Applied => return err,
            Self::Reverted => format!(
                "{}. The command failed and changed nothing: the mount shows the files it showed \
                 before",
                err.message
            ),
            Self::Unsettled => format!(
                "{}. jj-daemon couldn't settle whether the command was applied; the mount's next \
                 snapshot or attach settles it from the files the mount then shows, and publishes \
                 the command's operation if they are the command's result",
                err.message
            ),
        };
        DaemonError { message, ..err }
    }
}

/// Re-syncs a VFS workspace after a command's publish of `operation_id`
/// failed once jjfsd had checked the command's `@` out
/// ([`check_out_before_publish`]): jjfsd serves that tree while the working
/// copy records the old one and the pending checkout.
///
/// * If the operation is an operation head or an ancestor of one, the
///   publish got far enough: the working copy records the pending tree, as
///   [`settle_applied_with`] does for an operation found published.
/// * If it isn't, and the failure is one that is known to come before the
///   operation could become a head (`err`: jj-server answered that another
///   machine moved the workspace,
///   [`crate::server::WORKSPACE_MOVED_ON_SERVER`]), the command didn't
///   happen: jj-daemon checks the old tree out on jjfsd (strictly, so that no
///   write is lost) and forgets the record.
/// * On any other error (a failed head update may come after the operation
///   became a head, and with a remote operation-heads store the heads read
///   may be behind), the record stays, as it does if jj-daemon can't tell
///   whether the operation is published (the operation heads can't be read),
///   or if the checkout back fails. The record stays, and the next
///   snapshot or attach settles it from the tree jjfsd then serves
///   ([`settle_pending`]): the old tree drops it; the pending tree publishes
///   the operation, as [`settle_applied_with`] does, with its refusals (a
///   command refused as moved is dropped and the mount follows `@`; any other
///   failure leaves the record for the next try).
///
/// Caller holds the workspace lock and the workspace's command lock.
pub(crate) fn settle_failed_publish(
    daemon: &Daemon,
    workspace: &mut Workspace,
    invocation: &Invocation,
    operation_id: &OperationId,
    err: &DaemonError,
) -> FailedPublish {
    if !is_vfs(workspace) {
        return FailedPublish::Untouched;
    }
    let key = key_of_invocation(invocation);
    let settled = (|| -> Result<FailedPublish, DaemonError> {
        let repo_loader = workspace.repo_loader().clone();
        let mut locked = workspace
            .start_working_copy_mutation()
            .block_on()
            .map_err(backend)?;
        let wc = vfs_locked(&mut locked);
        let Some(pending) = wc
            .pending()
            .filter(|pending| pending.operation_id.as_ref() == Some(operation_id))
            .cloned()
        else {
            return Ok(FailedPublish::Untouched);
        };
        if is_published(&repo_loader, operation_id)? {
            wc.set_tree(pending.tree);
            wc.set_commit_id(pending.commit_id);
            locked
                .finish(operation_id.clone())
                .block_on()
                .map_err(backend)?;
            return Ok(FailedPublish::Applied);
        }
        if err.reason != crate::server::WORKSPACE_MOVED_ON_SERVER {
            return Err(DaemonError::internal(
                "it can't tell whether the failure came before the operation became a head",
            ));
        }
        let old_root = flatten(wc.old_tree())
            .block_on()
            .map_err(backend)?
            .to_bytes();
        if let Err(err) = control::checkout(daemon, &key, old_root, None) {
            return Err(DaemonError::internal(format!(
                "cannot check the old tree out on jjfsd again: {err}"
            )));
        }
        clear_refused(&key, wc.clear());
        Ok(FailedPublish::Reverted)
    })();
    settled.unwrap_or_else(|err| {
        eprintln!(
            "jj-daemon: workspace {} of repository {}: a command's publish of operation {} failed \
             after jjfsd checked its tree out, and {}; the next snapshot or attach settles it",
            key.1,
            key.0,
            operation_id.hex(),
            err.message
        );
        FailedPublish::Unsettled
    })
}

/// What asked for a background snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Cause {
    /// jjfsd's `WorkspaceDirty` (or an attach whose view lags `@`), or a
    /// retry of a failed snapshot.
    Dirty,
    /// The head watcher alone: a poll saw heads other than R's operation.
    Follow,
}

/// A snapshot that jjfsd's `WorkspaceDirty` or the head watcher causes:
/// under the workspace's command lock, with the configuration of a command
/// there. Its notices (such as where writes went) wait for the workspace's
/// next command. Call from a blocking thread.
///
/// A snapshot that only the head watcher asked for asks jjfsd for nothing
/// if the working copy is settled at the head by the time it holds the
/// locks (see [`settled_at_head`]): the poll that woke it ran while a
/// command was publishing (R moves to the head only after the publish), and
/// the command has brought the working copy and jjfsd to `@` since. A poll
/// now would not wake it.
pub(crate) fn background_snapshot(
    daemon: &Daemon,
    key: &WorkspaceKey,
    cause: Cause,
) -> Result<(), DaemonError> {
    let workspace = jjfsd_proto::v1alpha::WorkspaceRef {
        repository_id: key.0.clone(),
        workspace_name: key.1.clone(),
    };
    let entry = super::registry_entry(daemon, &workspace)
        .map_err(|status| DaemonError::precondition("VFS_NOT_SERVED", status.message()))?;
    let invocation = super::background_invocation(daemon, &entry)?;
    // The programs the snapshot starts (gpg or ssh-keygen to sign the
    // commit it writes) get the latest client's environment, as its
    // configuration does.
    invocation.with_environment(|| background_snapshot_as(daemon, key, cause, &invocation))
}

/// [`background_snapshot`] with the configuration of `invocation`.
fn background_snapshot_as(
    daemon: &Daemon,
    key: &WorkspaceKey,
    cause: Cause,
    invocation: &Invocation,
) -> Result<(), DaemonError> {
    let lock = daemon.vfs.command_lock_of(key);
    let _command = daemon.stats.lock_command(&lock);
    let cached = daemon.workspaces.get(invocation)?;
    let mut locked = daemon.workspaces.lock(&cached)?;
    // An error in the check means "not settled": the snapshot runs, and
    // reports it if it persists.
    if cause == Cause::Follow && settled_at_head(daemon, key, &mut locked).unwrap_or(false) {
        // The head watcher decides again at its next poll, rather than
        // trusting the heads it acted on, should this check ever be wrong.
        // Counted first: a test that sees the skip sees the count.
        daemon
            .stats
            .background_snapshot(BackgroundSnapshot::FollowSettled);
        daemon.vfs.follow_was_skipped(key);
        return Ok(());
    }
    daemon.stats.background_snapshot(match cause {
        Cause::Dirty => BackgroundSnapshot::Dirty,
        Cause::Follow => BackgroundSnapshot::Follow,
    });
    // No command to tell: the next one gets the notices. The queued ones
    // stay as they are, for that command: they aren't this snapshot's.
    let mut notices = vec![];
    let load_head = |workspace: &Workspace, notices: &mut Vec<String>| {
        engine::load_repo_reporting(workspace, invocation, notices)
    };
    let result = snapshot_once(daemon, &mut locked, invocation, &mut notices, &load_head);
    if let Ok(done) = &result
        && done.follow_skipped
    {
        // The head watcher tries again at its next poll.
        daemon.vfs.follow_was_skipped(key);
    }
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

/// Whether the working copy of `workspace` is settled at the head: the
/// operation heads are just R's operation, no checkout is pending, the
/// working copy records `@`'s commit and tree there, and jjfsd serves that
/// tree. Then a snapshot without writes would do nothing, and jjfsd's
/// writes, if any, are reported by its `WorkspaceDirty`.
///
/// Caller holds the workspace lock and the workspace's command lock, so
/// that nothing moves R or `@`'s checkout meanwhile.
fn settled_at_head(
    daemon: &Daemon,
    key: &WorkspaceKey,
    workspace: &mut Workspace,
) -> Result<bool, DaemonError> {
    let Some(served) = daemon.vfs.sessions.served_root(key) else {
        return Ok(false);
    };
    let repo_loader = workspace.repo_loader().clone();
    let name = workspace.workspace_name().to_owned();
    // Reads the state on disk again; dropped without a change.
    let mut locked = workspace
        .start_working_copy_mutation()
        .block_on()
        .map_err(backend)?;
    let wc = vfs_locked(&mut locked);
    if wc.pending().is_some() {
        return Ok(false);
    }
    let recorded = wc.old_operation_id().clone();
    let heads = repo_loader
        .op_heads_store()
        .get_op_heads()
        .block_on()
        .map_err(backend)?;
    if heads != [recorded.clone()] {
        return Ok(false);
    }
    let operation = repo_loader
        .load_operation(&recorded)
        .block_on()
        .map_err(backend)?;
    let view = operation.view().block_on().map_err(backend)?;
    let Some(wc_id) = view.get_wc_commit_id(&name) else {
        return Ok(false);
    };
    if wc.old_commit_id() != Some(wc_id) {
        return Ok(false);
    }
    let tree = repo_loader
        .store()
        .get_commit(wc_id)
        .map_err(backend)?
        .tree();
    if wc.old_tree().tree_ids_and_labels() != tree.tree_ids_and_labels() {
        return Ok(false);
    }
    Ok(flatten(&tree).block_on().map_err(backend)?.to_bytes() == served)
}

#[cfg(test)]
mod tests;
