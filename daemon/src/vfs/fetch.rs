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
//! 1. asks a [`HeadSource`] for the workspace's latest head (with jj-server:
//!    `GetWorkspace`). The local source merges several operation heads into
//!    one, as any command does, which writes that merge operation;
//! 2. stops if the working copy is at that operation, with nothing pending,
//!    and the mount shows `@` there (a snapshot whose checkout of `@` jjfsd
//!    refused leaves the working copy at the head with the mount's writes
//!    only, see [`shows_at`]);
//! 3. loads the head: the local operation heads, merged with the source's
//!    head if it is neither one of them nor behind them, as concurrent
//!    operations are merged (which writes and publishes the merge);
//! 4. snapshots the mount to that head, as a command does
//!    ([`flow::snapshot_to`]): writes no snapshot has seen are merged into
//!    the current `@`, and `@`'s tree is checked out on jjfsd. Without such
//!    writes, that checkout is strict: a write since the snapshot fails the
//!    fetch (`VFS_FILES_CHANGED`), and the next snapshot records it;
//! 5. warns if the working-copy commit is divergent.
//!
//! Fetch never refuses because of writes in the mount. Without an attached
//! jjfsd, fetch only records a head whose `@` has the tree the working copy
//! records; anything else waits for jjfsd's attach, which brings the mount
//! to `@` by itself.

use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use futures::TryStreamExt as _;
use jj_daemon_api::v1alpha as api;
use jj_lib::backend::CommitId;
use jj_lib::config::StackedConfig;
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_store::OperationId;
use jj_lib::repo::ReadonlyRepo;
use jj_lib::repo::Repo as _;
use jj_lib::settings::UserSettings;
use jj_lib::working_copy::LockedWorkingCopy as _;
use jj_lib::workspace::Workspace;
use pollster::FutureExt as _;
use tonic::Request;
use tonic::Response;
use tonic::Status;

use super::HeldNotices;
use super::WorkspaceKey;
use super::control::ControlFailure;
use super::flatten::flatten;
use super::flow;
use super::flow::backend;
use super::flow::vfs_locked;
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

/// What a fetch did, and what to tell the user.
#[derive(Clone, Debug)]
pub(crate) struct FetchReport {
    /// What changed.
    pub fetched: Fetched,
    /// Status lines (e.g. several operation heads were merged).
    pub notices: Vec<String>,
    /// Warnings (e.g. `@` is divergent at the head).
    pub warnings: Vec<String>,
    /// When the working copy moved: its new `@` and the parents, as `jj
    /// workspace update-stale` prints them.
    pub report: String,
}

/// How long fetch waits for a command or snapshot in the workspace to
/// finish before it gives up.
pub(crate) const LOCK_WAIT: Duration = Duration::from_secs(30);

/// Fetches the VFS workspace `key`: brings its working copy to the latest
/// head that `heads` gives. Call from a blocking thread.
pub(crate) fn fetch(
    daemon: &Arc<Daemon>,
    key: &WorkspaceKey,
    heads: &dyn HeadSource,
) -> Result<FetchReport, DaemonError> {
    fetch_within(daemon, key, heads, LOCK_WAIT)
}

/// [`fetch`], waiting at most `lock_wait` for the workspace's command lock.
pub(crate) fn fetch_within(
    daemon: &Arc<Daemon>,
    key: &WorkspaceKey,
    heads: &dyn HeadSource,
    lock_wait: Duration,
) -> Result<FetchReport, DaemonError> {
    let mut notices = vec![];
    let mut warnings = vec![];
    let mut report = String::new();
    // The notices a snapshot or the queue hands this fetch: if it fails,
    // they wait for the next command.
    let mut held = HeldNotices::default();
    let fetched = fetch_inner(
        daemon,
        key,
        heads,
        lock_wait,
        &mut notices,
        &mut warnings,
        &mut report,
        &mut held,
    );
    daemon.vfs.command_ended(held, fetched.is_ok());
    let fetched = fetched?;
    // `jj workspace fetch` prints warnings with their heading.
    let (warned, notices): (Vec<String>, Vec<String>) = notices
        .into_iter()
        .partition(|notice| notice.starts_with(flow::WARNING));
    warnings.extend(
        warned
            .into_iter()
            .map(|warning| warning[flow::WARNING.len()..].to_owned()),
    );
    Ok(FetchReport {
        fetched,
        notices,
        warnings,
        report,
    })
}

#[expect(clippy::too_many_arguments)]
fn fetch_inner(
    daemon: &Arc<Daemon>,
    key: &WorkspaceKey,
    heads: &dyn HeadSource,
    lock_wait: Duration,
    notices: &mut Vec<String>,
    warnings: &mut Vec<String>,
    report: &mut String,
    held: &mut HeldNotices,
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
    // The programs the fetch starts (gpg or ssh-keygen to sign the commits
    // it writes) get the latest client's environment, as its configuration
    // does.
    invocation.with_environment(|| {
        fetch_as(
            daemon,
            key,
            heads,
            lock_wait,
            &invocation,
            notices,
            warnings,
            report,
            held,
        )
    })
}

/// [`fetch_inner`] with the configuration of `invocation`.
#[expect(clippy::too_many_arguments)]
fn fetch_as(
    daemon: &Arc<Daemon>,
    key: &WorkspaceKey,
    heads: &dyn HeadSource,
    lock_wait: Duration,
    invocation: &Invocation,
    notices: &mut Vec<String>,
    warnings: &mut Vec<String>,
    report: &mut String,
    held: &mut HeldNotices,
) -> Result<Fetched, DaemonError> {
    // No command or snapshot meanwhile: they move the working copy and
    // jjfsd's tree too. A client that gave up must not find its fetch
    // applied much later, so the wait is bounded.
    let lock = daemon.vfs.command_lock_of(key);
    let _command = lock_within(daemon.clone(), lock, lock_wait)?.ok_or_else(|| DaemonError {
        hints: vec!["Run `jj workspace fetch` again once they finish.".to_owned()],
        ..DaemonError::precondition(
            "VFS_BUSY",
            format!(
                "Waited {lock_wait:?} for the commands and snapshots before it in workspace {} of \
                 repository {} to finish",
                key.1, key.0
            ),
        )
    })?;
    let cached = daemon.workspaces.get(invocation)?;
    let mut workspace = daemon.workspaces.lock(&cached)?;

    // Whether this fetch merged operation heads and published the merge
    // (the head source, or loading the head, may), so that an error after
    // it says so.
    let merged = std::cell::Cell::new(false);
    let heads_before = op_heads(&workspace)?;
    // The latest head, and the operation the working copy is at.
    let head = heads.latest_operation(&workspace, invocation, notices)?;
    if merges(&workspace, &heads_before, &head)? {
        merged.set(true);
    }
    let name = workspace.workspace_name().to_owned();
    let (old_operation_id, pending, old_commit_id, old_tree) = {
        // Read from disk, as the cached workspace may hold an older state.
        let mut locked = workspace
            .start_working_copy_mutation()
            .block_on()
            .map_err(backend)?;
        let wc = vfs_locked(&mut locked);
        (
            wc.old_operation_id().clone(),
            wc.pending().is_some(),
            wc.old_commit_id().cloned(),
            wc.old_tree().clone(),
        )
    };
    if old_operation_id == head
        && !pending
        && shows_at(
            daemon,
            key,
            &workspace,
            &head,
            old_commit_id.as_ref(),
            &old_tree,
        )?
    {
        // Nothing to snapshot: the notices that earlier background
        // snapshots kept for the next command are this fetch's. They are
        // taken once the repository is loaded: if that fails, they stay.
        if daemon.vfs.has_notices(key) {
            let repo = engine::load_repo_reporting(&workspace, invocation, &mut vec![])?;
            let queued = flow::fresh(daemon.vfs.take_notices(key), &repo);
            notices.extend(queued.iter().map(|notice| notice.text.clone()));
            held.hold(key, queued);
        }
        return Ok(Fetched::UpToDate { operation_id: head });
    }

    let (repo, checked_out) = if daemon.vfs.sessions.served_root(key).is_some() {
        let load_head = |workspace: &Workspace, notices: &mut Vec<String>| {
            head_repo(workspace, invocation, &head, notices, &merged)
        };
        let done = flow::snapshot_to(
            daemon,
            &mut workspace,
            invocation,
            notices,
            &load_head,
            held,
        )
        .map_err(|err| {
            // A merge published before the snapshot or checkout failed
            // stays published.
            if merged.get() {
                with_merged_hint(err)
            } else {
                err
            }
        })?;
        if done.follow_skipped {
            let err = DaemonError {
                hints: vec!["Fetch again once jj-daemon has recorded the write".to_owned()],
                ..DaemonError::new(
                    tonic::Code::Aborted,
                    "VFS_FILES_CHANGED",
                    "A file in the mount changed during the fetch, so the mount stays on its \
                     tree; jj-daemon records the write and merges it into @ at the next snapshot",
                )
            };
            return Err(if merged.get() {
                with_merged_hint(err)
            } else {
                err
            });
        }
        (done.repo, done.checked_out)
    } else {
        // Without jjfsd, nothing can be checked out, and a pending checkout
        // waits for its attach.
        if pending {
            return Err(not_attached());
        }
        let repo = head_repo(&workspace, invocation, &head, notices, &merged)?;
        let commit = wc_commit(&repo, &name)?;
        let mut locked = workspace
            .start_working_copy_mutation()
            .block_on()
            .map_err(backend)?;
        let recorded = flatten(locked.locked_wc().old_tree())
            .block_on()
            .map_err(backend)?;
        if flatten(&commit.tree()).block_on().map_err(backend)? != recorded {
            return Err(not_attached());
        }
        locked
            .locked_wc()
            .reset(&commit)
            .block_on()
            .map_err(backend)?;
        locked
            .finish(repo.op_id().clone())
            .block_on()
            .map_err(backend)?;
        (repo, false)
    };
    let commit = wc_commit(&repo, &name)?;
    if *repo.op_id() == old_operation_id && !checked_out {
        return Ok(Fetched::UpToDate {
            operation_id: old_operation_id,
        });
    }
    let targets = repo
        .resolve_change_id(commit.change_id())
        .block_on()
        .map_err(backend)?;
    if let Some(targets) = targets.filter(|targets| targets.is_divergent()) {
        // As jj names divergent commits: the change id and the offset.
        let change = &commit.change_id().reverse_hex()[..8];
        let name = |id: &CommitId| {
            let offset = targets
                .find_offset(id)
                .map_or(String::new(), |n| format!("/{n}"));
            format!("{change}{offset}")
        };
        let others = in_words(
            targets
                .visible_with_offsets()
                .map(|(_, id)| id)
                .filter(|id| *id != commit.id())
                .map(name),
        );
        warnings.push(format!(
            "The working-copy commit {} is divergent at the latest head: another machine rewrote \
             it at the same time as this one, as {others}. They may hold changes the working copy \
             lacks, such as files snapshotted on one of the machines",
            name(commit.id()),
        ));
    }
    // As `jj workspace update-stale` prints it, with the user's templates.
    // The working copy has moved already: a template that fails is replaced
    // with jj's default, with a warning, and the fetch succeeds.
    let render = |config: &StackedConfig, settings: &UserSettings| {
        crate::engine::Revsets::new(&workspace, invocation).and_then(|revsets| {
            crate::query::render_wc_report(
                &repo,
                &revsets,
                config,
                settings,
                &crate::query::Render {
                    color: "never",
                    width: 0,
                },
                None,
                &name,
                None,
            )
        })
    };
    *report = render_with_fallback(
        || render(&invocation.config, &invocation.settings),
        || default_config().and_then(|(config, settings)| render(&config, &settings)),
        warnings,
    );
    Ok(Fetched::Updated {
        old_operation_id,
        operation_id: repo.op_id().clone(),
        working_copy_commit_id: commit.id().clone(),
        checked_out,
    })
}

/// Whether the mount shows `@` at `head`, where the working copy is: the
/// working copy records `@`'s tree (and commit, if any), and an attached
/// jjfsd serves that tree. A snapshot can leave the working copy at the head with
/// another tree: one that merged the mount's writes into a moved `@`, and
/// whose checkout of `@` jjfsd refused for a write made meanwhile. jjfsd
/// then serves the writes as they were, without the changes made to `@`
/// elsewhere (or the conflict markers between them), until a snapshot
/// brings it to `@`. Without an attached jjfsd there is nothing to check
/// out, and the attach brings the mount to `@`.
fn shows_at(
    daemon: &Daemon,
    key: &WorkspaceKey,
    workspace: &Workspace,
    head: &OperationId,
    commit_id: Option<&CommitId>,
    tree: &jj_lib::merged_tree::MergedTree,
) -> Result<bool, DaemonError> {
    let Some(served) = daemon.vfs.sessions.served_root(key) else {
        return Ok(true);
    };
    let repo_loader = workspace.repo_loader();
    let operation = repo_loader
        .load_operation(head)
        .block_on()
        .map_err(backend)?;
    let view = operation.view().block_on().map_err(backend)?;
    let Some(wc_id) = view.get_wc_commit_id(workspace.workspace_name()) else {
        // Nothing to show: the snapshot reports the missing `@`.
        return Ok(false);
    };
    // A working copy that jjfsd's first attach initialized records no
    // commit yet.
    if commit_id.is_some_and(|id| id != wc_id) {
        return Ok(false);
    }
    let wc_tree = repo_loader
        .store()
        .get_commit(wc_id)
        .map_err(backend)?
        .tree();
    if tree.tree_ids_and_labels() != wc_tree.tree_ids_and_labels() {
        return Ok(false);
    }
    Ok(flatten(&wc_tree).block_on().map_err(backend)?.to_bytes() == served)
}

/// The working copy's report from `user` (the user's templates), else from
/// `default` (jj's), with a warning that says which. Empty if neither
/// renders: jj then prints the commit id.
fn render_with_fallback(
    user: impl FnOnce() -> Result<Vec<u8>, DaemonError>,
    default: impl FnOnce() -> Result<Vec<u8>, DaemonError>,
    warnings: &mut Vec<String>,
) -> String {
    let rendered = user().or_else(|err| {
        let fallback = default();
        warnings.push(match &fallback {
            Ok(_) => format!(
                "Couldn't render the working copy: {}; used jj's default template",
                err.message
            ),
            Err(_) => format!("Couldn't render the working copy: {}", err.message),
        });
        fallback
    });
    rendered
        .map(|rendered| String::from_utf8_lossy(&rendered).into_owned())
        .unwrap_or_default()
}

/// `names` in a sentence: "a", "a and b", "a, b and c".
fn in_words(names: impl IntoIterator<Item = String>) -> String {
    let mut names: Vec<String> = names.into_iter().collect();
    match names.pop() {
        None => String::new(),
        Some(last) if names.is_empty() => last,
        Some(last) => format!("{} and {last}", names.join(", ")),
    }
}

/// jj's default configuration, without the user's: what the working copy is
/// rendered with when the user's templates fail.
fn default_config() -> Result<(StackedConfig, UserSettings), DaemonError> {
    let mut config = StackedConfig::with_defaults();
    config.extend_layers(jj_cli::config::default_config_layers());
    let settings = UserSettings::from_config_and_home_dir(config.clone(), None).map_err(backend)?;
    Ok((config, settings))
}

/// The operation heads of `workspace`'s repository, sorted.
fn op_heads(workspace: &Workspace) -> Result<Vec<OperationId>, DaemonError> {
    let mut heads = workspace
        .repo_loader()
        .op_heads_store()
        .get_op_heads()
        .block_on()
        .map_err(backend)?;
    heads.sort();
    Ok(heads)
}

/// Whether `op_id` merges exactly `heads_before`, the operation heads read
/// before it was loaded: the merge a load of several heads writes. A head
/// another process published meanwhile is no merge of them.
fn merges(
    workspace: &Workspace,
    heads_before: &[OperationId],
    op_id: &OperationId,
) -> Result<bool, DaemonError> {
    if heads_before.len() < 2 || heads_before.contains(op_id) {
        return Ok(false);
    }
    let op = workspace
        .repo_loader()
        .load_operation(op_id)
        .block_on()
        .map_err(backend)?;
    let mut parents = op.parent_ids().to_vec();
    parents.sort();
    Ok(parents == heads_before)
}

/// `err`, from a snapshot or checkout that failed after fetch merged
/// operation heads and published the merge, with a hint that says so.
fn with_merged_hint(mut err: DaemonError) -> DaemonError {
    let hint = if err.reason == flow::CHECKOUT_UNCERTAIN {
        "The operation heads were merged, and the merge published, before the checkout."
    } else {
        "The operation heads were merged, and the merge published; the mount wasn't updated. Run \
         `jj workspace fetch` again to update it."
    };
    err.hints.insert(0, hint.to_owned());
    err
}

/// The error of a fetch that needs jjfsd while none is attached.
fn not_attached() -> DaemonError {
    DaemonError {
        hints: vec![
            "jjfsd's next attach brings the mount to @ by itself; if jjfsd isn't running, start \
             it."
            .to_owned(),
        ],
        ..flow::control_error(ControlFailure::NotAttached)
    }
}

/// The working-copy commit of workspace `name` at `repo`'s operation.
fn wc_commit(
    repo: &ReadonlyRepo,
    name: &jj_lib::ref_name::WorkspaceName,
) -> Result<jj_lib::commit::Commit, DaemonError> {
    let id = repo.view().get_wc_commit_id(name).ok_or_else(|| {
        DaemonError::precondition(
            "NO_WORKING_COPY",
            format!(
                "Workspace {} has no working-copy commit at the latest head",
                name.as_symbol()
            ),
        )
    })?;
    repo.store().get_commit(id).map_err(backend)
}

/// The repository at the latest head: the local operation heads (merged,
/// as a command merges them), merged with `head` from the head source
/// unless `head` is one of them or behind them. Like any merge of
/// concurrent operations, that merge is written and published; `merged`
/// is then set.
fn head_repo(
    workspace: &Workspace,
    invocation: &Invocation,
    head: &OperationId,
    notices: &mut Vec<String>,
    merged: &std::cell::Cell<bool>,
) -> Result<Arc<ReadonlyRepo>, DaemonError> {
    let heads_before = op_heads(workspace)?;
    let local = engine::load_repo_reporting(workspace, invocation, notices)?;
    if merges(workspace, &heads_before, local.op_id())? {
        merged.set(true);
    }
    if local.op_id() == head {
        return Ok(local);
    }
    let (behind, _) = descends_from(local.operation(), head)
        .block_on()
        .map_err(backend)?;
    if behind {
        return Ok(local);
    }
    let loader = local.loader();
    let head = loader.load_operation(head).block_on().map_err(backend)?;
    notices.push("Concurrent modification detected, resolving automatically.".to_owned());
    crate::stats::PROCESS.head_merge();
    let (reconciled, _) = loader
        .merge_operations(
            vec![local.operation().clone(), head],
            Some(workspace.workspace_name()),
            Some("reconcile divergent operations"),
            invocation
                .attributes
                .iter()
                .map(|(k, v)| (k.clone(), v.clone())),
        )
        .block_on()
        .map_err(backend)?;
    crate::publish::publish_written_operation(loader, reconciled.op_id(), None)?;
    merged.set(true);
    Ok(reconciled)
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
/// it. The thread's wait is counted in `daemon`'s stats, as another take's
/// ([`crate::stats::Stats::lock_command`]), also after the wait here ended.
/// A poisoned lock is taken.
fn lock_within(
    daemon: Arc<Daemon>,
    lock: Arc<Mutex<()>>,
    wait: Duration,
) -> Result<Option<HeldLock>, DaemonError> {
    let (acquired, is_acquired) = std::sync::mpsc::channel::<()>();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let holder = std::thread::Builder::new()
        .name("fetch-lock".to_owned())
        .spawn(move || {
            let _guard = daemon.stats.lock_command(&lock);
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
            report: report.report,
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
                report: String::new(),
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
                report: String::new(),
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
