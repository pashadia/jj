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

//! `VfsWorkingCopy`: the working copy of a VFS workspace, as jj-lib sees it.
//!
//! The files live in jjfsd's mount, not on jj-daemon's disk. This working
//! copy records only which working-copy commit, tree and operation jjfsd was
//! last brought to, in `vfs_state.toml` in the backing workspace's
//! `.jj/working_copy/`.
//!
//! * A snapshot applies the changed entries jjfsd reported (handed over with
//!   [`LockedVfsWorkingCopy::apply`]) to the recorded tree.
//! * A checkout only records the new tree: jj-daemon sends jjfsd the
//!   `CheckoutRequest` itself, before it publishes the operation.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use futures::AsyncReadExt as _;
use futures::StreamExt as _;
use jj_lib::backend::BackendError;
use jj_lib::backend::CommitId;
use jj_lib::backend::CopyId;
use jj_lib::backend::FileId;
use jj_lib::backend::MergedTreeValue;
use jj_lib::backend::MergedTreeValueExt as _;
use jj_lib::backend::TreeId;
use jj_lib::backend::TreeValue;
use jj_lib::commit::Commit;
use jj_lib::conflict_labels::ConflictLabels;
use jj_lib::conflicts;
use jj_lib::conflicts::MaterializedTreeValue;
use jj_lib::conflicts::materialize_tree_value;
use jj_lib::matchers::DifferenceMatcher;
use jj_lib::matchers::EverythingMatcher;
use jj_lib::matchers::PrefixMatcher;
use jj_lib::merge::Merge;
use jj_lib::merge::SameChange;
use jj_lib::merged_tree::MergedTree;
use jj_lib::merged_tree_builder::MergedTreeBuilder;
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_store::OperationId;
use jj_lib::ref_name::WorkspaceName;
use jj_lib::ref_name::WorkspaceNameBuf;
use jj_lib::repo_path::RepoPath;
use jj_lib::repo_path::RepoPathBuf;
use jj_lib::settings::UserSettings;
use jj_lib::store::Store;
use jj_lib::working_copy::CheckoutError;
use jj_lib::working_copy::CheckoutStats;
use jj_lib::working_copy::LockedWorkingCopy;
use jj_lib::working_copy::ResetError;
use jj_lib::working_copy::SnapshotError;
use jj_lib::working_copy::SnapshotOptions;
use jj_lib::working_copy::SnapshotStats;
use jj_lib::working_copy::WorkingCopy;
use jj_lib::working_copy::WorkingCopyFactory;
use jj_lib::working_copy::WorkingCopyStateError;
use jjfsd_proto::v1alpha;
use jjfsd_proto::v1alpha::changed_entry::Kind;

use crate::stats::Stats;

/// The working-copy type of VFS workspaces, in `.jj/working_copy/type`.
pub(crate) const VFS_WORKING_COPY_TYPE: &str = "jj_vfs";

/// Sparse patterns: everything.
static ALL_PATHS: [RepoPathBuf; 1] = [RepoPathBuf::root()];

/// The state file, in the working copy's state directory.
const STATE_FILE: &str = "vfs_state.toml";

/// State directories whose next `clear_pending` fails. For tests.
#[cfg(test)]
static CLEAR_FAILURES: std::sync::Mutex<Vec<PathBuf>> = std::sync::Mutex::new(Vec::new());

/// Makes the next `clear_pending` of the working copy in `state_path` fail.
#[cfg(test)]
pub(crate) fn fail_next_clear(state_path: PathBuf) {
    CLEAR_FAILURES.lock().unwrap().push(state_path);
}

/// The failure [`fail_next_clear`] asks for, if any.
#[cfg(test)]
fn injected_clear_failure(state_path: &Path) -> Result<(), WorkingCopyStateError> {
    let mut failures = CLEAR_FAILURES.lock().unwrap();
    match failures.iter().position(|path| path == state_path) {
        Some(index) => {
            failures.remove(index);
            Err(state_error(
                "test failure clearing the pending checkout",
                "injected",
            ))
        }
        None => Ok(()),
    }
}

fn state_error(
    message: impl Into<String>,
    err: impl Into<Box<dyn std::error::Error + Send + Sync>>,
) -> WorkingCopyStateError {
    WorkingCopyStateError {
        message: message.into(),
        err: err.into(),
    }
}

/// A checkout jj-daemon sent jjfsd but hasn't seen answered: recorded
/// before the request goes out, so that a re-attach can tell whether jjfsd
/// applied it.
#[derive(Clone, Debug)]
pub(crate) struct Pending {
    /// The operation to publish once jjfsd serves `root`, if any.
    pub operation_id: Option<OperationId>,
    /// Without `operation_id`: the operation the working copy records once
    /// jjfsd serves `root` (the one `commit_id` is visible at), if known.
    pub at_operation_id: Option<OperationId>,
    /// The root tree jjfsd serves once it applied the checkout.
    pub root: Vec<u8>,
    /// The working copy's tree then.
    pub tree: MergedTree,
    /// The working-copy commit then, if known.
    pub commit_id: Option<CommitId>,
    /// What wrote the operation: a snapshot (the mount's writes) or a
    /// command.
    pub kind: PendingKind,
    /// For a snapshot with an operation: the tree the writes were made on
    /// (`tree` is that tree with the writes), so that an attach on it tells
    /// that jjfsd didn't apply the checkout, and writes that went into `@`
    /// can be merged into another `@` again. A record written before
    /// jj-daemon kept it for every snapshot has one only for writes that
    /// went into `@`.
    pub base_tree: Option<MergedTree>,
    /// A command's: the transaction it runs in, if any, whose ledger record
    /// is updated once the checkout is settled.
    pub transaction_id: Option<String>,
    /// A snapshot's: the instance id of the jjfsd process the checkout was
    /// sent to (see `ControlAttach.instance_id`), if it sent one. None in a
    /// record written before jj-daemon kept it.
    pub instance_id: Option<String>,
    /// A snapshot's whose writes went into another commit than `@` (`@`
    /// moved away from the change they were made on): `base_tree` is then
    /// only the tree they were made on, and `commit_id` is `@`, not the
    /// commit with the writes. False in a record written before jj-daemon
    /// kept it, which has a base tree only for writes that went into `@`.
    pub writes_elsewhere: bool,
}

/// What wrote a pending checkout's operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PendingKind {
    /// A snapshot: the operation holds the mount's writes.
    Snapshot,
    /// A command: if its publish is refused, the command didn't happen.
    Command,
    /// Not recorded: an older jj-daemon wrote no kind for a snapshot, nor
    /// for a command. The operation's `is_snapshot` metadata tells which it
    /// is.
    Unrecorded,
}

/// Reads the pending checkout written with `prefix`, if any.
fn read_pending(
    store: &Arc<Store>,
    doc: &toml_edit::DocumentMut,
    prefix: &str,
) -> Result<Option<Pending>, String> {
    let hex = |key: &str| {
        doc.get(&format!("{prefix}{key}"))
            .and_then(|item| item.as_str())
    };
    let operation_id = |key: &str| match hex(key) {
        None => Ok(None),
        Some(id) => OperationId::try_from_hex(id)
            .map(Some)
            .ok_or_else(|| format!("{prefix}{key}")),
    };
    let Some(root) = hex("root") else {
        return Ok(None);
    };
    Ok(Some(Pending {
        operation_id: operation_id("operation_id")?,
        at_operation_id: operation_id("at_operation_id")?,
        root: jj_lib::hex_util::decode_hex(root).ok_or_else(|| format!("{prefix}root"))?,
        tree: read_tree(store, doc, prefix).ok_or_else(|| format!("{prefix}tree_ids"))?,
        commit_id: match hex("commit_id") {
            None => None,
            Some(id) => {
                Some(CommitId::try_from_hex(id).ok_or_else(|| format!("{prefix}commit_id"))?)
            }
        },
        kind: match hex("kind") {
            None => PendingKind::Unrecorded,
            Some("snapshot") => PendingKind::Snapshot,
            Some("command") => PendingKind::Command,
            Some(_) => return Err(format!("{prefix}kind")),
        },
        // Absent without an operation, or in a record of an older jj-daemon
        // whose writes didn't go into `@`; malformed is an error, as for the
        // other fields.
        base_tree: {
            let base = format!("{prefix}base_");
            let present = ["tree_ids", "conflict_labels"]
                .iter()
                .any(|key| doc.contains_key(&format!("{base}{key}")));
            match read_tree(store, doc, &base) {
                None if present => return Err(format!("{base}tree_ids")),
                tree => tree,
            }
        },
        transaction_id: hex("transaction_id").map(str::to_owned),
        instance_id: hex("instance_id").map(str::to_owned),
        writes_elsewhere: match doc.get(&format!("{prefix}writes_elsewhere")) {
            None => false,
            Some(item) => item
                .as_bool()
                .ok_or_else(|| format!("{prefix}writes_elsewhere"))?,
        },
    }))
}

/// Writes `pending` with `prefix`.
fn write_pending(doc: &mut toml_edit::DocumentMut, prefix: &str, pending: &Pending) {
    let mut set = |key: &str, value: String| {
        doc[&format!("{prefix}{key}")] = toml_edit::value(value);
    };
    set("root", jj_lib::hex_util::encode_hex(&pending.root));
    if let Some(id) = &pending.operation_id {
        set("operation_id", id.hex());
    }
    if let Some(id) = &pending.at_operation_id {
        set("at_operation_id", id.hex());
    }
    if let Some(id) = &pending.commit_id {
        set("commit_id", id.hex());
    }
    // Every record names its kind: an older jj-daemon wrote none, and a
    // missing kind is read from the operation's metadata.
    match pending.kind {
        PendingKind::Snapshot => set("kind", "snapshot".to_owned()),
        PendingKind::Command => set("kind", "command".to_owned()),
        PendingKind::Unrecorded => {}
    }
    write_tree(doc, prefix, &pending.tree);
    if let Some(tree) = &pending.base_tree {
        write_tree(doc, &format!("{prefix}base_"), tree);
    }
    if let Some(id) = &pending.transaction_id {
        doc[&format!("{prefix}transaction_id")] = toml_edit::value(id.as_str());
    }
    if let Some(id) = &pending.instance_id {
        doc[&format!("{prefix}instance_id")] = toml_edit::value(id.as_str());
    }
    if pending.writes_elsewhere {
        doc[&format!("{prefix}writes_elsewhere")] = toml_edit::value(true);
    }
}

/// What a VFS working copy records.
#[derive(Clone)]
struct State {
    workspace_name: WorkspaceNameBuf,
    operation_id: OperationId,
    tree: MergedTree,
    /// The working-copy commit whose tree `tree` is, if known: a state
    /// written before jj-daemon recorded it, or right after `add-vfs`, has
    /// none.
    commit_id: Option<CommitId>,
    pending: Option<Pending>,
}

fn read_tree(store: &Arc<Store>, doc: &toml_edit::DocumentMut, prefix: &str) -> Option<MergedTree> {
    let strings = |key: &str| {
        doc.get(&format!("{prefix}{key}"))?
            .as_array()?
            .iter()
            .map(|value| value.as_str().map(str::to_owned))
            .collect::<Option<Vec<_>>>()
    };
    let tree_ids = strings("tree_ids")?
        .iter()
        .map(TreeId::try_from_hex)
        .collect::<Option<Vec<_>>>()
        .filter(|ids| ids.len() % 2 == 1)?;
    let labels = strings("conflict_labels")?;
    Some(MergedTree::new(
        store.clone(),
        Merge::from_vec(tree_ids),
        ConflictLabels::from_vec(labels),
    ))
}

fn write_tree(doc: &mut toml_edit::DocumentMut, prefix: &str, tree: &MergedTree) {
    doc[&format!("{prefix}tree_ids")] = toml_edit::value(
        tree.tree_ids()
            .iter()
            .map(|id| id.hex())
            .collect::<toml_edit::Array>(),
    );
    doc[&format!("{prefix}conflict_labels")] = toml_edit::value(
        tree.labels()
            .as_slice()
            .iter()
            .collect::<toml_edit::Array>(),
    );
}

impl State {
    fn read(store: &Arc<Store>, state_path: &Path) -> Result<Self, WorkingCopyStateError> {
        let path = state_path.join(STATE_FILE);
        let text = std::fs::read_to_string(&path)
            .map_err(|err| state_error(format!("Cannot read {}", path.display()), err))?;
        let invalid =
            |what: &str| state_error(format!("Invalid {}", path.display()), what.to_owned());
        let doc: toml_edit::DocumentMut = text.parse().map_err(|_| invalid("not TOML"))?;
        let hex = |key: &str| doc.get(key).and_then(|item| item.as_str());
        let workspace_name = hex("workspace_name").ok_or_else(|| invalid("workspace_name"))?;
        let operation_id = hex("operation_id")
            .and_then(OperationId::try_from_hex)
            .ok_or_else(|| invalid("operation_id"))?;
        let tree = read_tree(store, &doc, "").ok_or_else(|| invalid("tree_ids"))?;
        let commit_id = |key: &str| match hex(key) {
            None => Ok(None),
            Some(id) => CommitId::try_from_hex(id)
                .map(Some)
                .ok_or_else(|| invalid(key)),
        };
        let pending = read_pending(store, &doc, "pending_").map_err(|key| invalid(&key))?;
        Ok(Self {
            workspace_name: workspace_name.into(),
            operation_id,
            tree,
            commit_id: commit_id("commit_id")?,
            pending,
        })
    }

    fn write(&self, state_path: &Path) -> Result<(), WorkingCopyStateError> {
        let mut doc = toml_edit::DocumentMut::new();
        doc["workspace_name"] = toml_edit::value(self.workspace_name.as_str());
        doc["operation_id"] = toml_edit::value(self.operation_id.hex());
        write_tree(&mut doc, "", &self.tree);
        if let Some(id) = &self.commit_id {
            doc["commit_id"] = toml_edit::value(id.hex());
        }
        if let Some(pending) = &self.pending {
            write_pending(&mut doc, "pending_", pending);
        }
        let path = state_path.join(STATE_FILE);
        crate::fs_util::write_durably(&path, doc.to_string().as_bytes())
            .map_err(|err| state_error(format!("Cannot write {}", path.display()), err))
    }
}

/// The operation that the VFS working copy whose state directory is
/// `state_path` records. Reads only that: no store, and no lock, as the
/// state file is replaced atomically.
pub(crate) fn recorded_operation_id(
    state_path: &Path,
) -> Result<OperationId, WorkingCopyStateError> {
    let path = state_path.join(STATE_FILE);
    let text = std::fs::read_to_string(&path)
        .map_err(|err| state_error(format!("Cannot read {}", path.display()), err))?;
    let doc: toml_edit::DocumentMut = text
        .parse()
        .map_err(|_| state_error(format!("Invalid {}", path.display()), "not TOML"))?;
    doc.get("operation_id")
        .and_then(|item| item.as_str())
        .and_then(OperationId::try_from_hex)
        .ok_or_else(|| state_error(format!("Invalid {}", path.display()), "operation_id"))
}

/// The working copy of a VFS workspace.
pub(crate) struct VfsWorkingCopy {
    store: Arc<Store>,
    state_path: PathBuf,
    state: State,
}

impl VfsWorkingCopy {
    /// The pending checkout, if any.
    #[cfg(test)]
    pub(crate) fn pending(&self) -> Option<&Pending> {
        self.state.pending.as_ref()
    }

    /// Records a checkout about to be sent to jjfsd, in the state on disk.
    pub(crate) fn record_pending(&self, pending: Pending) -> Result<(), WorkingCopyStateError> {
        let mut state = State::read(&self.store, &self.state_path)?;
        state.pending = Some(pending);
        state.write(&self.state_path)
    }

    /// Forgets a checkout that jjfsd certainly didn't apply.
    pub(crate) fn clear_pending(&self) -> Result<(), WorkingCopyStateError> {
        #[cfg(test)]
        injected_clear_failure(&self.state_path)?;
        let mut state = State::read(&self.store, &self.state_path)?;
        state.pending = None;
        state.write(&self.state_path)
    }

    /// Records that jjfsd serves `tree` at `operation_id`, and makes the
    /// working copy in `state_path` a VFS working copy.
    pub(crate) fn init(
        store: Arc<Store>,
        state_path: PathBuf,
        workspace_name: WorkspaceNameBuf,
        operation_id: OperationId,
        tree: MergedTree,
    ) -> Result<Self, WorkingCopyStateError> {
        let state = State {
            workspace_name,
            operation_id,
            tree,
            commit_id: None,
            pending: None,
        };
        state.write(&state_path)?;
        crate::fs_util::write_durably(&state_path.join("type"), VFS_WORKING_COPY_TYPE.as_bytes())
            .map_err(|err| state_error("Cannot write the working-copy type", err))?;
        Ok(Self {
            store,
            state_path,
            state,
        })
    }
}

#[async_trait(?Send)]
impl WorkingCopy for VfsWorkingCopy {
    fn name(&self) -> &str {
        VFS_WORKING_COPY_TYPE
    }

    fn workspace_name(&self) -> &WorkspaceName {
        &self.state.workspace_name
    }

    fn operation_id(&self) -> &OperationId {
        &self.state.operation_id
    }

    fn tree(&self) -> Result<&MergedTree, WorkingCopyStateError> {
        Ok(&self.state.tree)
    }

    fn sparse_patterns(&self) -> Result<&[RepoPathBuf], WorkingCopyStateError> {
        Ok(&ALL_PATHS)
    }

    async fn start_mutation(&self) -> Result<Box<dyn LockedWorkingCopy>, WorkingCopyStateError> {
        // Read the state again: another loaded copy of this workspace may
        // have changed it. jj-daemon's workspace lock serialises mutations.
        let state = State::read(&self.store, &self.state_path)?;
        Ok(Box::new(LockedVfsWorkingCopy {
            store: self.store.clone(),
            state_path: self.state_path.clone(),
            workspace_name: state.workspace_name.clone(),
            tree: state.tree.clone(),
            commit_id: state.commit_id.clone(),
            old_state: state,
        }))
    }
}

/// A VFS working copy being changed.
pub(crate) struct LockedVfsWorkingCopy {
    store: Arc<Store>,
    state_path: PathBuf,
    workspace_name: WorkspaceNameBuf,
    old_state: State,
    tree: MergedTree,
    commit_id: Option<CommitId>,
}

impl LockedVfsWorkingCopy {
    /// The pending checkout recorded when the lock was taken, if any.
    pub(crate) fn pending(&self) -> Option<&Pending> {
        self.old_state.pending.as_ref()
    }

    /// Sets the tree [`LockedWorkingCopy::finish`] records.
    pub(crate) fn set_tree(&mut self, tree: MergedTree) {
        self.tree = tree;
    }

    /// The working-copy commit recorded when the lock was taken, if known.
    pub(crate) fn old_commit_id(&self) -> Option<&CommitId> {
        self.old_state.commit_id.as_ref()
    }

    /// Sets the working-copy commit [`LockedWorkingCopy::finish`] records.
    pub(crate) fn set_commit_id(&mut self, commit_id: Option<CommitId>) {
        self.commit_id = commit_id;
    }

    /// Records a checkout about to be sent to jjfsd, in the state on disk;
    /// the recorded tree and operation stay the old ones until `finish`.
    pub(crate) fn record_pending(&mut self, pending: Pending) -> Result<(), WorkingCopyStateError> {
        self.old_state.pending = Some(pending);
        self.old_state.write(&self.state_path)
    }

    /// Forgets a checkout that jjfsd certainly didn't apply.
    pub(crate) fn clear_pending(&mut self) -> Result<(), WorkingCopyStateError> {
        #[cfg(test)]
        injected_clear_failure(&self.state_path)?;
        self.old_state.pending = None;
        self.old_state.write(&self.state_path)
    }
}

#[async_trait]
impl LockedWorkingCopy for LockedVfsWorkingCopy {
    fn old_operation_id(&self) -> &OperationId {
        &self.old_state.operation_id
    }

    fn old_tree(&self) -> &MergedTree {
        &self.old_state.tree
    }

    async fn snapshot(
        &mut self,
        _options: &SnapshotOptions,
    ) -> Result<(MergedTree, SnapshotStats), SnapshotError> {
        // jj-daemon never scans the mount: jjfsd reports changes, which
        // `flow::snapshot` records with `apply_changes`.
        Ok((self.tree.clone(), SnapshotStats::default()))
    }

    async fn check_out(&mut self, commit: &Commit) -> Result<CheckoutStats, CheckoutError> {
        self.tree = commit.tree();
        self.commit_id = Some(commit.id().clone());
        Ok(CheckoutStats::default())
    }

    fn rename_workspace(&mut self, new_workspace_name: WorkspaceNameBuf) {
        self.workspace_name = new_workspace_name;
    }

    async fn reset(&mut self, commit: &Commit) -> Result<(), ResetError> {
        self.tree = commit.tree();
        self.commit_id = Some(commit.id().clone());
        Ok(())
    }

    async fn recover(&mut self, commit: &Commit) -> Result<(), ResetError> {
        self.tree = commit.tree();
        self.commit_id = Some(commit.id().clone());
        Ok(())
    }

    fn sparse_patterns(&self) -> Result<&[RepoPathBuf], WorkingCopyStateError> {
        Ok(&ALL_PATHS)
    }

    async fn set_sparse_patterns(
        &mut self,
        _new_sparse_patterns: Vec<RepoPathBuf>,
    ) -> Result<CheckoutStats, CheckoutError> {
        Err(CheckoutError::Other {
            message: "VFS workspaces have no sparse patterns".to_owned(),
            err: "unsupported".into(),
        })
    }

    async fn finish(
        self: Box<Self>,
        operation_id: OperationId,
    ) -> Result<Box<dyn WorkingCopy>, WorkingCopyStateError> {
        // A finished working copy has no pending checkout.
        let state = State {
            workspace_name: self.workspace_name,
            operation_id,
            tree: self.tree,
            commit_id: self.commit_id,
            pending: None,
        };
        state.write(&self.state_path)?;
        Ok(Box::new(VfsWorkingCopy {
            store: self.store,
            state_path: self.state_path,
            state,
        }))
    }
}

/// Creates and loads VFS working copies.
pub(crate) struct VfsWorkingCopyFactory;

impl WorkingCopyFactory for VfsWorkingCopyFactory {
    fn init_working_copy(
        &self,
        store: Arc<Store>,
        _working_copy_path: PathBuf,
        state_path: PathBuf,
        operation_id: OperationId,
        workspace_name: WorkspaceNameBuf,
        _settings: &UserSettings,
    ) -> Result<Box<dyn WorkingCopy>, WorkingCopyStateError> {
        let tree = store.empty_merged_tree();
        Ok(Box::new(VfsWorkingCopy::init(
            store,
            state_path,
            workspace_name,
            operation_id,
            tree,
        )?))
    }

    fn load_working_copy(
        &self,
        store: Arc<Store>,
        _working_copy_path: PathBuf,
        state_path: PathBuf,
        _settings: &UserSettings,
    ) -> Result<Box<dyn WorkingCopy>, WorkingCopyStateError> {
        let state = State::read(&store, &state_path)?;
        Ok(Box::new(VfsWorkingCopy {
            store,
            state_path,
            state,
        }))
    }
}

/// An error in a changed entry from jjfsd.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ApplyError {
    #[error("Invalid changed entry for {path:?}: {message}")]
    Invalid {
        path: String,
        message: String,
        /// The file or directory with a reserved name that `path` is or is
        /// below, if that is why the entry is refused.
        reserved: Option<String>,
    },
    /// Recording the entries would remove a file that none of them removes
    /// (see [`check_removals`]).
    #[error(
        "Recording the mount's writes would remove {path:?}, which nothing in the mount removed; \
         nothing was recorded"
    )]
    UnexplainedRemoval { path: String },
    /// Entries would record something at or below a Git submodule of the
    /// base tree, which a snapshot never changes. `paths` holds every such
    /// path, in path order; the message names the first.
    #[error(
        "{first:?} is at or below the Git submodule {submodule:?}, which a jj-daemon workspace \
         can't change; nothing was recorded",
        first = .paths.first().map_or("", String::as_str)
    )]
    Submodule {
        paths: Vec<String>,
        submodule: String,
    },
    #[error(transparent)]
    Backend(#[from] BackendError),
}

/// Names a snapshot refuses to record, at any depth: the names of
/// `RESERVED_DIR_NAMES` in `local-working-copy/src/local_working_copy.rs`
/// (private). Stock jj skips such paths, but jjfsd retires every entry a
/// snapshot saw, so a skipped entry would be deleted from the mount: the
/// snapshot is refused instead, and jjfsd keeps the files. Keeping them in
/// jjfsd as local-only files, never reported, is the follow-up.
const RESERVED_NAMES: &[&str] = &[".git", ".jj"];

/// Why a path with a reserved name is refused.
const RESERVED_MESSAGE: &str = "a `.git` or `.jj` file or directory can't be recorded in a \
                                jj-daemon workspace; remove it or move it out of the mount (jjfsd \
                                keeps it until then)";

/// Refuses `path` if it has a reserved name (see [`RESERVED_NAMES`]).
fn check_not_reserved(path: &RepoPath) -> Result<(), ApplyError> {
    let mut reserved = RepoPathBuf::root();
    for name in path.components() {
        reserved = reserved.join(name);
        if RESERVED_NAMES.contains(&name.as_internal_str()) {
            return Err(ApplyError::Invalid {
                path: path.as_internal_file_string().to_owned(),
                message: RESERVED_MESSAGE.to_owned(),
                reserved: Some(reserved.as_internal_file_string().to_owned()),
            });
        }
    }
    Ok(())
}

/// Parses a changed entry's path.
fn entry_path(repo_path: &str) -> Result<RepoPathBuf, ApplyError> {
    let invalid = |message: &str| ApplyError::Invalid {
        path: repo_path.to_owned(),
        message: message.to_owned(),
        reserved: None,
    };
    // Git's tree encoding ends a name at NUL.
    if repo_path.contains('\0') {
        return Err(invalid("a path can't contain NUL"));
    }
    let path = super::objects::parse_repo_path(repo_path).map_err(|_| invalid("invalid path"))?;
    if path.is_root() {
        return Err(invalid("the root can't be changed"));
    }
    Ok(path)
}

/// Whether jj-server has file `id`: reads at most its first byte, which
/// jj-server answers with `NotFound` (`ObjectNotFound`) for a missing file.
/// A file jj-server's client still holds unsent is found without a call.
/// The read counts as one fetch of the file in `stats`, with the bytes read.
/// Like the Git backend's header lookup, this doesn't re-verify the content
/// against `id`: jj-server computes ids on write and stores a file's content
/// before its record, so a partial upload can't be found.
async fn server_file_exists(
    server: &jj_server_lib::backend::JjServerBackend,
    stats: &Stats,
    path: &RepoPath,
    id: &FileId,
) -> Result<(), BackendError> {
    use futures::StreamExt as _;
    let mut chunks = server.read_file_range(path, id, 0, Some(1), None).await?;
    let fetched = stats.fetch(path.as_internal_file_string());
    if let Some(chunk) = chunks.next().await.transpose()? {
        fetched.add_bytes(chunk.len() as u64);
    }
    Ok(())
}

/// Checks every changed entry before any is applied, and returns them with
/// their parsed paths. Only a deletion may have a reserved name: it records
/// nothing, and jjfsd may report one once the user removed such a
/// directory. A file or tree id must have the length
/// of the store's ids and name an object of the store: the Git backend
/// panics on an id of another length when it writes a tree, and an id of a
/// missing object would leave a tree that names it. On the Git backend a
/// file is looked up by its header, and in jj-server by its first byte, so
/// its content isn't read again. Looking up a file already sent to jj-server
/// is a round trip, so as many lookups run at once as the store allows.
pub(super) async fn check_entries<'a>(
    store: &Arc<Store>,
    stats: &Stats,
    entries: &'a [v1alpha::ChangedEntry],
) -> Result<Vec<(RepoPathBuf, &'a Kind)>, ApplyError> {
    use futures::StreamExt as _;
    use futures::TryStreamExt as _;
    // All ids of a store have the length of its empty tree's.
    let id_len = store.empty_tree_id().as_bytes().len();
    let git_repo = store
        .backend_impl::<jj_lib::git_backend::GitBackend>()
        .map(|backend| backend.git_repo());
    let server = store.backend_impl::<jj_server_lib::backend::JjServerBackend>();
    let git_repo = git_repo.as_ref();
    let check = async |entry: &'a v1alpha::ChangedEntry| {
        let invalid = |message: String| ApplyError::Invalid {
            path: entry.repo_path.clone(),
            message,
            reserved: None,
        };
        let path = entry_path(&entry.repo_path)?;
        let kind = entry
            .kind
            .as_ref()
            .ok_or_else(|| invalid("no kind".to_owned()))?;
        if !matches!(kind, Kind::Deleted(_)) {
            check_not_reserved(&path)?;
        }
        let check_len = |what: &str, id: &[u8]| {
            if id.len() == id_len {
                Ok(())
            } else {
                Err(invalid(format!(
                    "{what} has {} bytes, not {id_len}",
                    id.len()
                )))
            }
        };
        // A missing object is the entry's fault; other errors are the store's.
        let found = |what: &str, result: Result<(), BackendError>| match result {
            Err(BackendError::ObjectNotFound { .. }) => {
                Err(invalid(format!("{what} names no object in the store")))
            }
            other => other.map_err(ApplyError::Backend),
        };
        match kind {
            Kind::Deleted(_) => {}
            Kind::File(file) => {
                check_len("file_id", &file.file_id)?;
                let id = FileId::new(file.file_id.clone());
                let exists = match (git_repo, server) {
                    // From the object's header, without reading the file.
                    (Some(repo), _) => {
                        super::objects::git_object_size(repo, &id, gix::object::Kind::Blob)
                            .map(drop)
                    }
                    // jj-lib's `read_file` downloads the whole file: ask for
                    // its first byte instead.
                    (None, Some(server)) => server_file_exists(server, stats, &path, &id).await,
                    // Elsewhere, opening the file is the cheapest lookup.
                    // It reads no bytes here, but is a fetch.
                    (None, None) => store.read_file(&path, &id).await.map(|_| {
                        stats.fetch(path.as_internal_file_string());
                    }),
                };
                // An object of another kind fails to read; a tree is the
                // likely mistake.
                if matches!(exists, Err(BackendError::ReadObject { .. }))
                    && store
                        .get_tree(path.clone(), &TreeId::new(file.file_id.clone()))
                        .await
                        .is_ok()
                {
                    return Err(invalid("file_id names a tree, not a file".to_owned()));
                }
                found("file_id", exists)?;
            }
            Kind::Symlink(symlink) => {
                if symlink.target.contains('\0') {
                    return Err(invalid("a symlink target can't contain NUL".to_owned()));
                }
            }
            Kind::Tree(tree) => {
                check_len("tree_id", &tree.tree_id)?;
                // The store caches the tree, which the entry's application
                // reads again.
                let id = TreeId::new(tree.tree_id.clone());
                let exists = store.get_tree(path.clone(), &id).await.map(drop);
                // An object of another kind fails to read; a file is the
                // likely mistake. Only this error path opens it.
                if matches!(exists, Err(BackendError::ReadObject { .. }))
                    && store
                        .read_file(&path, &FileId::new(tree.tree_id.clone()))
                        .await
                        .is_ok()
                {
                    return Err(invalid("tree_id names a file, not a tree".to_owned()));
                }
                found("tree_id", exists)?;
            }
        }
        Ok((path, kind))
    };
    // `buffered` keeps the order, so the first bad entry is the one reported.
    futures::stream::iter(entries)
        .map(check)
        .buffered(store.concurrency().max(1))
        .try_collect()
        .await
}

/// The value a file jjfsd saved at `path` gets, given the value `prior` it
/// had before: a conflict between files was served flattened, with conflict
/// markers, so the markers are parsed back as stock jj does; the conflict
/// stays until they are gone. Any other path gets a plain file.
///
/// A conflict that is not between files (a file against a directory, say) is
/// served as a file that describes it. As in stock jj, the conflict stays if
/// that file is made executable, or saved with the same text (see
/// [`same_description`]). Saving another content resolves the conflict to the
/// saved file. Stock jj keeps the conflict then, too, and leaves the edited
/// file on disk, unrecorded; the mount can't, as it shows only what is
/// recorded: the edit would be lost.
async fn saved_file_value(
    stats: &Stats,
    base: &MergedTree,
    path: &RepoPath,
    prior: &MergedTreeValue,
    id: FileId,
    executable: bool,
) -> Result<MergedTreeValue, ApplyError> {
    // The copy id stays, if the prior value has a single one, as in stock jj.
    let copy_id = prior
        .to_copy_id_merge()
        .and_then(|ids| ids.resolve_trivial(SameChange::Accept).cloned().flatten())
        .unwrap_or_else(CopyId::placeholder);
    let plain = |id| {
        Merge::normal(TreeValue::File {
            id,
            executable,
            copy_id: copy_id.clone(),
        })
    };
    if prior.is_resolved() || !prior.is_file_like() {
        return Ok(plain(id));
    }
    let store = base.store();
    let shown = materialize_tree_value(store, path, prior.clone(), base.labels()).await?;
    let mut content = vec![];
    let mut reader = store.read_file(path, &id).await?;
    let fetched = stats.fetch(path.as_internal_file_string());
    reader
        .read_to_end(&mut content)
        .await
        .map_err(|err| BackendError::ReadFile {
            path: path.to_owned(),
            id: id.clone(),
            source: err.into(),
        })?;
    fetched.add_bytes(content.len() as u64);
    let file = match shown {
        MaterializedTreeValue::FileConflict(file) => file,
        MaterializedTreeValue::OtherConflict {
            id: conflict,
            labels,
        } => {
            let same = same_description(&content, &conflict.describe(&labels));
            return Ok(if same { conflict } else { plain(id) });
        }
        _ => return Ok(plain(id)),
    };
    // Parsed at the length jjfsd serves the file with now. Known limitation:
    // an editor that still holds the file as served before an earlier save
    // lengthened its markers saves shorter markers, which this doesn't parse,
    // so the conflict resolves into marker text. Stock jj parses with the
    // length it materialized; the fix is to remember the served length per
    // path.
    let marker_len = super::flatten::conflict_marker_len(&file);
    let new_ids =
        conflicts::update_from_content(&file.unsimplified_ids, store, path, &content, marker_len)
            .await?;
    Ok(match new_ids.into_resolved() {
        Ok(new_id) => plain(new_id.unwrap_or(id)),
        // Still a conflict: its executable bits stay, as in stock jj.
        Err(new_ids) => prior.with_new_file_ids(&new_ids),
    })
}

/// Whether `saved` is the description `shown` of a conflict, apart from the
/// labels at the ends of the lines, the line endings, and the whitespace
/// around lines. An editor may change those, and a rebase changes the labels
/// while an editor still holds the old text. The sides, which the lines name
/// by their ids, must be the same.
fn same_description(saved: &[u8], shown: &str) -> bool {
    fn sides(text: &str) -> impl Iterator<Item = &str> {
        text.lines()
            .map(str::trim)
            .map(|line| {
                let label = line
                    .strip_suffix(')')
                    .and_then(|line| line.split_once(" ("));
                label.map_or(line, |(side, _label)| side)
            })
            .filter(|line| !line.is_empty())
    }
    str::from_utf8(saved).is_ok_and(|saved| sides(saved).eq(sides(shown)))
}

/// The directories of `base` that hold a conflict, by the id of their
/// flattened tree in `flat_tree`, the flattened `base`: the subtree ids
/// jjfsd serves for them.
async fn flattened_dirs(
    base: &MergedTree,
    flat_tree: &TreeId,
) -> Result<HashMap<TreeId, Vec<RepoPathBuf>>, ApplyError> {
    let mut dirs: HashMap<TreeId, Vec<RepoPathBuf>> = HashMap::new();
    if !base.has_conflict() {
        return Ok(dirs);
    }
    let flat = MergedTree::new(
        base.store().clone(),
        Merge::resolved(flat_tree.clone()),
        ConflictLabels::unlabeled(),
    );
    let mut seen = HashSet::new();
    let mut conflicts = base.conflicts();
    while let Some((path, value)) = conflicts.next().await {
        value?;
        for dir in path.ancestors().skip(1) {
            if dir.is_root() || !seen.insert(dir.to_owned()) {
                break;
            }
            if let Some(Some(TreeValue::Tree(id))) = flat.path_value(dir).await?.as_resolved() {
                dirs.entry(id.clone()).or_default().push(dir.to_owned());
            }
        }
    }
    Ok(dirs)
}

/// Checks that `result`, which is `base` with entries at `entry_paths`
/// applied, lacks no path of `base` for another reason than an entry: one at
/// or above the path, or one below it if the mount showed a file or symlink
/// there, which a directory then replaced. A submodule is shown as an empty
/// directory, not as a file or symlink, so nobody replaced it.
///
/// This is a safety net: a mistake in [`apply_changes`] then refuses the
/// snapshot, and jjfsd keeps the writes, instead of losing files without a
/// word. It reads only directories that the entries changed.
async fn check_removals(
    base: &MergedTree,
    result: &MergedTree,
    entry_paths: &[RepoPathBuf],
) -> Result<(), ApplyError> {
    let elsewhere = DifferenceMatcher::new(EverythingMatcher, PrefixMatcher::new(entry_paths));
    let mut changes = base.diff(result, &elsewhere);
    while let Some(change) = changes.next().await {
        let values = change.values?;
        if values.after.is_present() {
            continue;
        }
        let not_submodule = !is_submodule(&values.before);
        let replaced = entry_paths
            .iter()
            .any(|path| path.starts_with(&change.path));
        if !(not_submodule && replaced) {
            return Err(ApplyError::UnexplainedRemoval {
                path: change.path.as_internal_file_string().to_owned(),
            });
        }
    }
    Ok(())
}

/// Whether `value` is a Git submodule, not a conflict with one.
fn is_submodule(value: &MergedTreeValue) -> bool {
    matches!(value.as_resolved(), Some(Some(TreeValue::GitSubmodule(_))))
}

/// Applies jjfsd's changed entries, in order, to `base`: the tree the
/// entries are relative to. Paths no entry touches keep their value, conflicts
/// included.
///
/// jjfsd serves `base` flattened (see [`super::flatten`]), so its files hold
/// conflict markers where `base` has conflicts. As in stock jj, a conflicted
/// file that jjfsd saves stays a conflict until its markers are gone, and a
/// moved directory that held conflicts keeps them at its new path. A copied
/// one (its source stays) gets the flattened files, as stock jj gives a
/// copied conflicted file. `flat_tree` is the id of the flattened `base`.
/// Reads of the uploaded files go to `stats` as fetches.
///
/// A submodule of `base` stays as it is, as in stock jj, which never looks at
/// its path: removing it or a directory above it keeps it, and it doesn't move
/// with its directory. An entry that records something at or below it is
/// refused. Stock jj ignores such a write, but jjfsd retires every entry a
/// snapshot saw, so an ignored write would be lost; refused, it stays in the
/// mount. As in stock jj, a file or symlink written at a directory above a
/// submodule replaces the directory, and the submodule with it.
pub(crate) async fn apply_changes(
    stats: &Stats,
    base: &MergedTree,
    flat_tree: &TreeId,
    entries: &[v1alpha::ChangedEntry],
) -> Result<MergedTree, ApplyError> {
    let store = base.store().clone();
    let entries = check_entries(&store, stats, entries).await?;
    // The value of every path an entry touched.
    let mut changed: BTreeMap<RepoPathBuf, MergedTreeValue> = BTreeMap::new();
    // The directories of `base` by flattened tree id, once a moved subtree
    // needs them.
    let mut flat_dirs: Option<HashMap<TreeId, Vec<RepoPathBuf>>> = None;
    // The paths the entries replace or delete, with everything below them.
    let replaced: Vec<RepoPathBuf> = entries.iter().map(|(path, _)| path.clone()).collect();
    // The submodules of `base` at, above or below an entry's path, with their
    // values: every one that a changed path can reach.
    let mut submodules: BTreeMap<RepoPathBuf, MergedTreeValue> = BTreeMap::new();

    // The value of `path` after the entries so far.
    async fn current_value(
        base: &MergedTree,
        changed: &BTreeMap<RepoPathBuf, MergedTreeValue>,
        path: &RepoPath,
    ) -> Result<MergedTreeValue, ApplyError> {
        Ok(match changed.get(path) {
            Some(value) => value.clone(),
            None => base.path_value(path).await?,
        })
    }

    // Removes `path` and everything below it, except the submodules of
    // `base`, which go to `submodules`.
    async fn remove_subtree(
        base: &MergedTree,
        changed: &mut BTreeMap<RepoPathBuf, MergedTreeValue>,
        submodules: &mut BTreeMap<RepoPathBuf, MergedTreeValue>,
        path: &RepoPathBuf,
    ) -> Result<(), ApplyError> {
        let matcher = PrefixMatcher::new([path]);
        let mut entries = base.entries_matching(&matcher);
        while let Some((below, value)) = entries.next().await {
            let value = value?;
            if is_submodule(&value) {
                submodules.insert(below, value);
            } else {
                changed.insert(below, Merge::absent());
            }
        }
        for (below, value) in changed.range_mut(path.clone()..) {
            if !below.starts_with(path) {
                break;
            }
            *value = Merge::absent();
        }
        Ok(())
    }

    // Removes the files and symlinks at the ancestors of `path`, the files
    // shown for conflicts included: `path` becomes a path below directories.
    // A directory with a conflict in it is an unresolved merge, too, but
    // still a directory, and stays. So does a submodule, which goes to
    // `submodules`.
    async fn remove_file_ancestors(
        base: &MergedTree,
        changed: &mut BTreeMap<RepoPathBuf, MergedTreeValue>,
        submodules: &mut BTreeMap<RepoPathBuf, MergedTreeValue>,
        path: &RepoPathBuf,
    ) -> Result<(), ApplyError> {
        for ancestor in path.ancestors().skip(1) {
            if ancestor.is_root() {
                break;
            }
            let value = current_value(base, changed, ancestor).await?;
            if is_submodule(&value) {
                submodules.insert(ancestor.to_owned(), value);
            } else if value.is_file_like() {
                changed.insert(ancestor.to_owned(), Merge::absent());
            }
        }
        Ok(())
    }

    for (path, kind) in entries {
        let prior = match kind {
            // A file that was removed and put back since the last snapshot:
            // stock jj sees only that it is there, so a conflict it still
            // shows stays.
            Kind::File(_) => match current_value(base, &changed, &path).await? {
                current if current.is_absent() => base.path_value(&path).await?,
                current => current,
            },
            _ => Merge::absent(),
        };
        remove_subtree(base, &mut changed, &mut submodules, &path).await?;
        match kind {
            Kind::Deleted(_) => {}
            Kind::File(file) => {
                remove_file_ancestors(base, &mut changed, &mut submodules, &path).await?;
                let id = FileId::new(file.file_id.clone());
                let value =
                    saved_file_value(stats, base, &path, &prior, id, file.executable).await?;
                changed.insert(path, value);
            }
            Kind::Symlink(symlink) => {
                remove_file_ancestors(base, &mut changed, &mut submodules, &path).await?;
                let id = store.write_symlink(&path, &symlink.target).await?;
                changed.insert(path, Merge::normal(TreeValue::Symlink(id)));
            }
            Kind::Tree(tree) => {
                remove_file_ancestors(base, &mut changed, &mut submodules, &path).await?;
                let tree_id = TreeId::new(tree.tree_id.clone());
                if flat_dirs.is_none() {
                    flat_dirs = Some(flattened_dirs(base, flat_tree).await?);
                }
                // The flattened form of a directory of `base` with conflicts,
                // which this snapshot removes: a move of that directory.
                let moved_from = flat_dirs
                    .as_ref()
                    .and_then(|dirs| dirs.get(&tree_id))
                    .and_then(|dirs| {
                        dirs.iter()
                            .find(|dir| replaced.iter().any(|gone| dir.starts_with(gone)))
                    });
                if let Some(old) = moved_from {
                    // Move that directory, conflicts included, but not its
                    // submodules (see above).
                    let matcher = PrefixMatcher::new([old]);
                    let mut below = base.entries_matching(&matcher);
                    while let Some((old_path, value)) = below.next().await {
                        let value = value?;
                        if is_submodule(&value) {
                            continue;
                        }
                        let new_path = old_path
                            .strip_prefix(old)
                            .expect("a matched path is below the prefix")
                            .components()
                            .fold(path.clone(), |dir, name| dir.join(name));
                        check_not_reserved(&new_path)?;
                        changed.insert(new_path, value);
                    }
                } else {
                    let tree = store.get_tree(path.clone(), &tree_id).await?;
                    let mut below = tree.entries_matching(&EverythingMatcher);
                    // A tree jjfsd was served can hold reserved names too
                    // (`.jj` from an imported Git commit, say): such paths
                    // are refused whenever they are recorded again, by a
                    // rename or an edit below them, until the user deletes
                    // them.
                    // A submodule in the tree is the one of a directory of
                    // `base` that moved or stayed: it stays where it was.
                    while let Some((below_path, value)) = below.next().await {
                        let value = value?;
                        if matches!(value, TreeValue::GitSubmodule(_)) {
                            continue;
                        }
                        check_not_reserved(&below_path)?;
                        changed.insert(below_path, Merge::normal(value));
                    }
                }
            }
        }
    }
    keep_submodules(&mut changed, submodules)?;
    let mut builder = MergedTreeBuilder::new(base.clone());
    for (path, value) in changed {
        builder
            .set_or_remove_merge(path, value)
            .expect("conflicts come from the base tree");
    }
    let result = builder.write_tree().await?;
    check_removals(base, &result, &replaced).await?;
    Ok(result)
}

/// Refuses `changed` if it records something at or below one of
/// `submodules`, the submodules of the base tree that the entries reached,
/// and then puts back each one that no file or symlink at a directory above
/// it replaces.
///
/// After the check, nothing at or below a submodule is present in `changed`,
/// and a directory above it is absent or untouched there, unless it holds the
/// file or symlink that replaces the submodule. An absent one is what an entry
/// at or above it removed, with everything of the base tree below it. For a
/// removed path with overrides below it, `MergedTreeBuilder` starts from an
/// empty directory: the submodule put back below it survives, and nothing else
/// of the base tree comes back with it.
fn keep_submodules(
    changed: &mut BTreeMap<RepoPathBuf, MergedTreeValue>,
    submodules: BTreeMap<RepoPathBuf, MergedTreeValue>,
) -> Result<(), ApplyError> {
    // A submodule has nothing below it, so putting one back can't change the
    // check of another.
    for (submodule, value) in submodules {
        let paths: Vec<String> = changed
            .range(submodule.clone()..)
            .take_while(|(path, _)| path.starts_with(&submodule))
            .filter(|(_, value)| value.is_present())
            .map(|(path, _)| path.as_internal_file_string().to_owned())
            .collect();
        if !paths.is_empty() {
            return Err(ApplyError::Submodule {
                paths,
                submodule: submodule.as_internal_file_string().to_owned(),
            });
        }
        let replaced = submodule
            .ancestors()
            .skip(1)
            .any(|dir| changed.get(dir).is_some_and(|value| value.is_present()));
        if !replaced {
            changed.insert(submodule, value);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
