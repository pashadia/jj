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

use jj_lib::object_id::ObjectId as _;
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

/// How to recover from a working copy and a jjfsd that disagree.
pub(crate) const RESTART_HINT: &str = "Restart jjfsd: it then serves @, and writes it hasn't \
                                       reported in a snapshot are lost; to keep them, copy the \
                                       changed files out of the mount first";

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
            "{err}. jjfsd may have applied the checkout; jj-daemon publishes it when jjfsd \
             attaches again with the new tree"
        ),
    )
}

/// The reason of [`uncertain_checkout`].
pub(crate) const CHECKOUT_UNCERTAIN: &str = "VFS_CHECKOUT_UNCERTAIN";

/// Reconciles the working copy with the tree jjfsd says it serves when it
/// attaches:
///
/// * a pending checkout to `root` was applied: its operation is published
///   and the working copy finished;
/// * `root` is the working copy's tree: a pending checkout wasn't applied
///   and is dropped;
/// * `root` is `@`'s tree at head (a restarted jjfsd serves what
///   `ListWorkspaces` gives): the working copy is reset to it;
/// * anything else is refused.
///
/// Call from a blocking thread.
pub(crate) fn reconcile_attach(
    daemon: &Daemon,
    workspace: &jjfsd_proto::v1alpha::WorkspaceRef,
    root: &[u8],
) -> Result<(), DaemonError> {
    let entry = super::registry_entry(daemon, workspace)
        .map_err(|status| DaemonError::precondition("VFS_NOT_SERVED", status.message()))?;
    let invocation = super::background_invocation(daemon, &entry)?;
    let workspace_key = super::key_of(workspace);
    // Not during a command: a command may be about to publish.
    let lock = daemon.vfs.command_lock_of(&workspace_key);
    let _command = super::lock_command(&lock);
    let cached = daemon.workspaces.get(&invocation)?;
    let mut workspace = daemon.workspaces.lock(&cached)?;
    let repo = engine::load_repo_reporting(&workspace, &invocation, &mut vec![])?;
    let name = workspace.workspace_name().to_owned();
    let repo_loader = workspace.repo_loader().clone();
    let claim = crate::server::Claim::of(&workspace, &invocation.settings)?;
    let mut locked = workspace
        .start_working_copy_mutation()
        .block_on()
        .map_err(backend)?;
    let wc = vfs_locked(&mut locked);
    let old_tree = wc.old_tree().clone();
    let old_operation = wc.old_operation_id().clone();
    if let Some(pending) = wc.pending().cloned()
        && pending.root == root
    {
        let operation_id = match &pending.operation_id {
            Some(id) => {
                if let Err(err) =
                    crate::publish::publish_written_operation(&repo_loader, id, claim.as_ref())
                {
                    if err.reason == crate::server::WORKSPACE_MOVED_ON_SERVER {
                        // Another client moved the record meanwhile: the
                        // snapshot can't be published, and jjfsd must serve
                        // @ again.
                        log_dropped(&workspace_key, &pending);
                        wc.clear_pending().map_err(backend)?;
                        return Err(DaemonError {
                            hints: vec![RESTART_HINT.to_owned()],
                            ..err
                        });
                    }
                    return Err(err);
                }
                id.clone()
            }
            None => old_operation,
        };
        wc.set_tree(pending.tree);
        return locked.finish(operation_id).block_on().map_err(backend);
    }
    if flatten(&old_tree).block_on().map_err(backend)?.to_bytes() == root {
        if let Some(pending) = wc.pending().cloned() {
            log_dropped(&workspace_key, &pending);
            wc.clear_pending().map_err(backend)?;
        }
        return Ok(());
    }
    let head_tree = match repo.view().get_wc_commit_id(&name) {
        Some(id) => Some(repo.store().get_commit(id).map_err(backend)?.tree()),
        None => None,
    };
    if let Some(head_tree) = head_tree
        && flatten(&head_tree).block_on().map_err(backend)?.to_bytes() == root
    {
        if let Some(pending) = wc.pending().cloned() {
            log_dropped(&workspace_key, &pending);
        }
        wc.set_tree(head_tree);
        return locked
            .finish(repo.op_id().clone())
            .block_on()
            .map_err(backend);
    }
    Err(DaemonError::precondition(
        "VFS_UNKNOWN_ROOT",
        format!("jjfsd serves a tree that is neither the working copy's nor @'s. {RESTART_HINT}"),
    ))
}

/// Logs a pending checkout that a re-attach shows jjfsd didn't apply. Its
/// operation, left unpublished, may hold writes that jjfsd reported and
/// then lost in a crash; the log line lets someone recover them by hand.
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

/// Snapshots the VFS workspace `workspace`, in the order above, and returns
/// the repository at head after it. Without changes, nothing is written.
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
    let repo = engine::load_repo_reporting(workspace, invocation, notices)?;
    let name = workspace.workspace_name().to_owned();
    // In jj-server, the snapshot moves the workspace's record there first.
    let claim = crate::server::Claim::of(workspace, &invocation.settings)?;
    let mut locked = workspace
        .start_working_copy_mutation()
        .block_on()
        .map_err(backend)?;
    let old_tree = locked.locked_wc().old_tree().clone();
    let expected_root = flatten(&old_tree).block_on().map_err(backend)?;
    if result.base_root_tree_id != expected_root.to_bytes() {
        return Err(DaemonError::precondition(
            "VFS_BASE_MISMATCH",
            format!("jjfsd serves another tree than the working copy's. {RESTART_HINT}"),
        ));
    }
    if result.entries.is_empty() {
        return Ok(repo);
    }
    let wc_id = repo
        .view()
        .get_wc_commit_id(&name)
        .cloned()
        .ok_or_else(|| DaemonError::precondition("NO_WORKING_COPY", "The workspace has no @"))?;
    let wc_commit = repo.store().get_commit(&wc_id).map_err(backend)?;
    if wc_commit.tree().tree_ids_and_labels() != old_tree.tree_ids_and_labels() {
        return Err(DaemonError::precondition(
            "VFS_STALE",
            format!(
                "The working copy is stale: @ changed since jjfsd last checked it out. \
                 {RESTART_HINT}"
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
    let unpublished = if new_tree.tree_ids_and_labels() == old_tree.tree_ids_and_labels() {
        None
    } else {
        let mut tx = engine::start_transaction(&repo, invocation, &name);
        tx.set_is_snapshot(true);
        async {
            tx.repo_mut()
                .rewrite_commit(&wc_commit)
                .await
                .set_tree(new_tree.clone())
                .write()
                .await?;
            tx.repo_mut().rebase_descendants().await?;
            Ok::<_, jj_lib::backend::BackendError>(())
        }
        .block_on()
        .map_err(backend)?;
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
                    return Err(DaemonError {
                        hints: vec![RESTART_HINT.to_owned()],
                        ..err
                    });
                }
                return Err(err);
            }
            written
        }
        (Some(unpublished), None) => crate::publish::publish_operation(unpublished)?,
        (None, _) => repo,
    };
    locked
        .finish(repo.op_id().clone())
        .block_on()
        .map_err(backend)?;
    Ok(repo)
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
