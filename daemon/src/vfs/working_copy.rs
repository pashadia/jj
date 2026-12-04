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
//! copy records only which operation and tree jjfsd was last brought to, in
//! `vfs_state.toml` in the backing workspace's `.jj/working_copy/`.
//!
//! * A snapshot applies the changed entries jjfsd reported (handed over with
//!   [`LockedVfsWorkingCopy::set_changes`]) to the recorded tree.
//! * A checkout only records the new tree: jj-daemon sends jjfsd the
//!   `CheckoutRequest` itself, before it publishes the operation.

use std::collections::BTreeMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use futures::StreamExt as _;
use jj_lib::backend::BackendError;
use jj_lib::backend::CopyId;
use jj_lib::backend::FileId;
use jj_lib::backend::TreeId;
use jj_lib::backend::TreeValue;
use jj_lib::commit::Commit;
use jj_lib::conflict_labels::ConflictLabels;
use jj_lib::matchers::EverythingMatcher;
use jj_lib::matchers::PrefixMatcher;
use jj_lib::merge::Merge;
use jj_lib::merged_tree::MergedTree;
use jj_lib::merged_tree_builder::MergedTreeBuilder;
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_store::OperationId;
use jj_lib::ref_name::WorkspaceName;
use jj_lib::ref_name::WorkspaceNameBuf;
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

/// The working-copy type of VFS workspaces, in `.jj/working_copy/type`.
pub(crate) const VFS_WORKING_COPY_TYPE: &str = "jj_vfs";

/// Sparse patterns: everything.
static ALL_PATHS: [RepoPathBuf; 1] = [RepoPathBuf::root()];

/// The state file, in the working copy's state directory.
const STATE_FILE: &str = "vfs_state.toml";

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
    /// The root tree jjfsd serves once it applied the checkout.
    pub root: Vec<u8>,
    /// The working copy's tree then.
    pub tree: MergedTree,
}

/// What a VFS working copy records.
#[derive(Clone)]
struct State {
    workspace_name: WorkspaceNameBuf,
    operation_id: OperationId,
    tree: MergedTree,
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
        let pending = match hex("pending_root") {
            None => None,
            Some(root) => Some(Pending {
                operation_id: match hex("pending_operation_id") {
                    None => None,
                    Some(id) => Some(
                        OperationId::try_from_hex(id)
                            .ok_or_else(|| invalid("pending_operation_id"))?,
                    ),
                },
                root: jj_lib::hex_util::decode_hex(root).ok_or_else(|| invalid("pending_root"))?,
                tree: read_tree(store, &doc, "pending_")
                    .ok_or_else(|| invalid("pending_tree_ids"))?,
            }),
        };
        Ok(Self {
            workspace_name: workspace_name.into(),
            operation_id,
            tree,
            pending,
        })
    }

    fn write(&self, state_path: &Path) -> Result<(), WorkingCopyStateError> {
        let mut doc = toml_edit::DocumentMut::new();
        doc["workspace_name"] = toml_edit::value(self.workspace_name.as_str());
        doc["operation_id"] = toml_edit::value(self.operation_id.hex());
        write_tree(&mut doc, "", &self.tree);
        if let Some(pending) = &self.pending {
            doc["pending_root"] = toml_edit::value(jj_lib::hex_util::encode_hex(&pending.root));
            if let Some(id) = &pending.operation_id {
                doc["pending_operation_id"] = toml_edit::value(id.hex());
            }
            write_tree(&mut doc, "pending_", &pending.tree);
        }
        let path = state_path.join(STATE_FILE);
        let temp = state_path.join(format!("{STATE_FILE}.tmp"));
        std::fs::write(&temp, doc.to_string())
            .and_then(|()| std::fs::rename(&temp, &path))
            .map_err(|err| state_error(format!("Cannot write {}", path.display()), err))
    }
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
            pending: None,
        };
        state.write(&state_path)?;
        std::fs::write(state_path.join("type"), VFS_WORKING_COPY_TYPE)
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
}

impl LockedVfsWorkingCopy {
    /// Applies the changed entries of jjfsd's `SnapshotResult` to the
    /// working copy's tree and returns the new tree: the snapshot of a VFS
    /// working copy.
    pub(crate) async fn apply(
        &mut self,
        entries: &[v1alpha::ChangedEntry],
    ) -> Result<MergedTree, ApplyError> {
        self.tree = apply_changes(&self.tree, entries).await?;
        Ok(self.tree.clone())
    }

    /// The pending checkout recorded when the lock was taken, if any.
    pub(crate) fn pending(&self) -> Option<&Pending> {
        self.old_state.pending.as_ref()
    }

    /// Sets the tree [`LockedWorkingCopy::finish`] records.
    pub(crate) fn set_tree(&mut self, tree: MergedTree) {
        self.tree = tree;
    }

    /// Records a checkout about to be sent to jjfsd, in the state on disk;
    /// the recorded tree and operation stay the old ones until `finish`.
    pub(crate) fn record_pending(&mut self, pending: Pending) -> Result<(), WorkingCopyStateError> {
        self.old_state.pending = Some(pending);
        self.old_state.write(&self.state_path)
    }

    /// Forgets a checkout that jjfsd certainly didn't apply.
    pub(crate) fn clear_pending(&mut self) -> Result<(), WorkingCopyStateError> {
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
        // `apply` takes.
        Ok((self.tree.clone(), SnapshotStats::default()))
    }

    async fn check_out(&mut self, commit: &Commit) -> Result<CheckoutStats, CheckoutError> {
        self.tree = commit.tree();
        Ok(CheckoutStats::default())
    }

    fn rename_workspace(&mut self, new_workspace_name: WorkspaceNameBuf) {
        self.workspace_name = new_workspace_name;
    }

    async fn reset(&mut self, commit: &Commit) -> Result<(), ResetError> {
        self.tree = commit.tree();
        Ok(())
    }

    async fn recover(&mut self, commit: &Commit) -> Result<(), ResetError> {
        self.tree = commit.tree();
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
    Invalid { path: String, message: String },
    #[error(transparent)]
    Backend(#[from] BackendError),
}

/// Parses a changed entry's path. `.jj` at the root is reserved.
fn entry_path(repo_path: &str) -> Result<RepoPathBuf, ApplyError> {
    let invalid = |message: &str| ApplyError::Invalid {
        path: repo_path.to_owned(),
        message: message.to_owned(),
    };
    let path = super::objects::parse_repo_path(repo_path).map_err(|_| invalid("invalid path"))?;
    if path.is_root() {
        return Err(invalid("the root can't be changed"));
    }
    if path
        .components()
        .next()
        .is_some_and(|c| c.as_internal_str() == ".jj")
    {
        return Err(invalid(".jj is reserved"));
    }
    Ok(path)
}

/// Applies jjfsd's changed entries, in order, to `base`: the tree the
/// entries are relative to. Paths no entry touches keep their value, conflicts
/// included.
pub(crate) async fn apply_changes(
    base: &MergedTree,
    entries: &[v1alpha::ChangedEntry],
) -> Result<MergedTree, ApplyError> {
    let store = base.store().clone();
    // The value of every path an entry touched: None for absent.
    let mut changed: BTreeMap<RepoPathBuf, Option<TreeValue>> = BTreeMap::new();

    // Removes `path` and everything below it.
    async fn remove_subtree(
        base: &MergedTree,
        changed: &mut BTreeMap<RepoPathBuf, Option<TreeValue>>,
        path: &RepoPathBuf,
    ) -> Result<(), ApplyError> {
        let matcher = PrefixMatcher::new([path]);
        let mut entries = base.entries_matching(&matcher);
        while let Some((below, value)) = entries.next().await {
            value?;
            changed.insert(below, None);
        }
        for (below, value) in changed.range_mut(path.clone()..) {
            if !below.starts_with(path) {
                break;
            }
            *value = None;
        }
        Ok(())
    }

    // Removes files and symlinks at the ancestors of `path`: `path` becomes
    // a path below directories.
    async fn remove_file_ancestors(
        base: &MergedTree,
        changed: &mut BTreeMap<RepoPathBuf, Option<TreeValue>>,
        path: &RepoPathBuf,
    ) -> Result<(), ApplyError> {
        for ancestor in path.ancestors().skip(1) {
            if ancestor.is_root() {
                break;
            }
            let is_file = match changed.get(ancestor) {
                Some(value) => value.is_some(),
                None => {
                    let value = base.path_value(ancestor).await?;
                    value.is_present()
                        && !matches!(value.as_resolved(), Some(Some(TreeValue::Tree(_))))
                }
            };
            if is_file {
                changed.insert(ancestor.to_owned(), None);
            }
        }
        Ok(())
    }

    for entry in entries {
        let path = entry_path(&entry.repo_path)?;
        let invalid = |message: &str| ApplyError::Invalid {
            path: entry.repo_path.clone(),
            message: message.to_owned(),
        };
        let kind = entry.kind.as_ref().ok_or_else(|| invalid("no kind"))?;
        remove_subtree(base, &mut changed, &path).await?;
        match kind {
            Kind::Deleted(_) => {}
            Kind::File(file) => {
                if file.file_id.is_empty() {
                    return Err(invalid("empty file_id"));
                }
                remove_file_ancestors(base, &mut changed, &path).await?;
                let value = TreeValue::File {
                    id: FileId::new(file.file_id.clone()),
                    executable: file.executable,
                    copy_id: CopyId::placeholder(),
                };
                changed.insert(path, Some(value));
            }
            Kind::Symlink(symlink) => {
                remove_file_ancestors(base, &mut changed, &path).await?;
                let id = store.write_symlink(&path, &symlink.target).await?;
                changed.insert(path, Some(TreeValue::Symlink(id)));
            }
            Kind::Tree(tree) => {
                if tree.tree_id.is_empty() {
                    return Err(invalid("empty tree_id"));
                }
                remove_file_ancestors(base, &mut changed, &path).await?;
                let tree = store
                    .get_tree(path.clone(), &TreeId::new(tree.tree_id.clone()))
                    .await?;
                let mut below = tree.entries_matching(&EverythingMatcher);
                while let Some((below_path, value)) = below.next().await {
                    changed.insert(below_path, Some(value?));
                }
            }
        }
    }
    let mut builder = MergedTreeBuilder::new(base.clone());
    for (path, value) in changed {
        builder.set_or_remove(path, value);
    }
    Ok(builder.write_tree().await?)
}
