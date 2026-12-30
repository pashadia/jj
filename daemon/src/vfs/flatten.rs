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

//! Flattening: the conflict-free tree jjfsd serves for a jj tree.

use futures::StreamExt as _;
use jj_lib::backend::BackendResult;
use jj_lib::backend::CopyId;
use jj_lib::backend::MergedTreeValueExt as _;
use jj_lib::backend::TreeId;
use jj_lib::backend::TreeValue;
use jj_lib::conflicts::ConflictMarkerStyle;
use jj_lib::conflicts::ConflictMaterializeOptions;
use jj_lib::conflicts::MaterializedFileConflictValue;
use jj_lib::conflicts::MaterializedTreeValue;
use jj_lib::conflicts::choose_materialized_conflict_marker_len;
use jj_lib::conflicts::materialize_merge_result_to_bytes;
use jj_lib::conflicts::materialize_tree_value;
use jj_lib::merged_tree::MergedTree;
use jj_lib::merged_tree_builder::MergedTreeBuilder;

/// The length of the conflict markers [`flatten`] writes for `file`: what
/// a snapshot parses the markers back with.
pub(crate) fn conflict_marker_len(file: &MaterializedFileConflictValue) -> usize {
    choose_materialized_conflict_marker_len(&file.contents)
}

/// The id of a conflict-free tree with the content of `tree`: `tree`'s own
/// id if it has no conflict; otherwise a tree written to the store, in which
/// every conflicted file is a plain file with conflict markers.
///
/// A conflict that is not between files (a file against a directory, say)
/// becomes a file that describes the conflict, as in stock jj, so that the
/// mount shows every conflict.
pub(crate) async fn flatten(tree: &MergedTree) -> BackendResult<TreeId> {
    if let Some(id) = tree.tree_ids().as_resolved() {
        return Ok(id.clone());
    }
    let store = tree.store();
    let mut builder = MergedTreeBuilder::new(store.empty_merged_tree());
    let mut entries = tree.entries();
    while let Some((path, value)) = entries.next().await {
        let value = match value?.into_resolved() {
            Ok(value) => value,
            Err(conflict) => {
                match materialize_tree_value(store, &path, conflict, tree.labels()).await? {
                    MaterializedTreeValue::FileConflict(file) => {
                        let options = ConflictMaterializeOptions {
                            marker_style: ConflictMarkerStyle::Diff,
                            marker_len: Some(conflict_marker_len(&file)),
                            merge: store.merge_options().clone(),
                        };
                        let content = materialize_merge_result_to_bytes(
                            &file.contents,
                            &file.labels,
                            &options,
                        );
                        let id = store.write_file(&path, &mut &content[..]).await?;
                        Some(TreeValue::File {
                            id,
                            executable: file.executable.unwrap_or(false),
                            copy_id: CopyId::placeholder(),
                        })
                    }
                    MaterializedTreeValue::OtherConflict { id, labels } => {
                        let text = id.describe(&labels);
                        let id = store.write_file(&path, &mut text.as_bytes()).await?;
                        Some(TreeValue::File {
                            id,
                            executable: false,
                            copy_id: CopyId::placeholder(),
                        })
                    }
                    _ => None,
                }
            }
        };
        builder.set_or_remove(path, value);
    }
    let flat = builder.write_tree().await?;
    Ok(flat
        .tree_ids()
        .as_resolved()
        .expect("a tree built from resolved values is resolved")
        .clone())
}
