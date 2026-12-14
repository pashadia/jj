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

//! Validation of jjfsd's changed entries in [`apply_changes`], on jj's
//! simple backend and on the Git backend.

use std::sync::Arc;

use futures::StreamExt as _;
use jj_lib::backend::TreeValue;
use jj_lib::matchers::EverythingMatcher;
use jj_lib::merged_tree::MergedTree;
use jj_lib::object_id::ObjectId as _;
use jj_lib::ref_name::WorkspaceName;
use jj_lib::repo::Repo as _;
use jj_lib::store::Store;
use jj_lib::workspace::Workspace;
use jjfsd_proto::v1alpha;
use jjfsd_proto::v1alpha::changed_entry::Kind;
use pollster::FutureExt as _;

use super::ApplyError;
use super::apply_changes;
use crate::vfs::testutil::Content;
use crate::vfs::testutil::changed;
use crate::vfs::testutil::settings;
use crate::vfs::testutil::write_tree;

/// A store on each backend (Git first), with the directory that holds it.
fn stores() -> Vec<(tempfile::TempDir, Arc<Store>)> {
    [true, false]
        .into_iter()
        .map(|git| {
            let dir = tempfile::tempdir().unwrap();
            let (_, repo) = if git {
                // The default hash kind: SHA-1, as `jj git init` uses.
                Workspace::init_internal_git(
                    &settings(),
                    dir.path(),
                    WorkspaceName::DEFAULT,
                    Default::default(),
                )
                .block_on()
            } else {
                Workspace::init_simple(&settings(), dir.path(), WorkspaceName::DEFAULT).block_on()
            }
            .unwrap();
            (dir, repo.store().clone())
        })
        .collect()
}

/// Applies `entries` to `base`, which has no conflicts.
fn apply(base: &MergedTree, entries: &[v1alpha::ChangedEntry]) -> Result<MergedTree, ApplyError> {
    let flat_tree = base.tree_ids().as_resolved().unwrap().clone();
    apply_changes(&crate::stats::Stats::default(), base, &flat_tree, entries).block_on()
}

/// The paths of the files in `tree`.
fn files(tree: &MergedTree) -> Vec<String> {
    async {
        let mut entries = tree.entries_matching(&EverythingMatcher);
        let mut paths = vec![];
        while let Some((path, value)) = entries.next().await {
            value.unwrap();
            paths.push(path.as_internal_file_string().to_owned());
        }
        paths
    }
    .block_on()
}

/// The id of a file with `content`, written to `store`.
fn file_id(store: &Arc<Store>, content: &[u8]) -> Vec<u8> {
    let tree = write_tree(store, &[("f", Content::File(content))]);
    let value = tree
        .path_value(jj_lib::repo_path::RepoPath::from_internal_string("f").unwrap())
        .block_on()
        .unwrap();
    let Some(Some(TreeValue::File { id, .. })) = value.as_resolved() else {
        panic!("f is not a file");
    };
    id.to_bytes()
}

fn file(file_id: Vec<u8>) -> Kind {
    Kind::File(v1alpha::changed_entry::File {
        file_id,
        executable: false,
    })
}

fn tree(tree_id: Vec<u8>) -> Kind {
    Kind::Tree(v1alpha::TreeRef { tree_id })
}

/// Asserts that `result` refuses the entry at `path`, saying `problem`.
#[track_caller]
fn assert_refused(result: Result<MergedTree, ApplyError>, path: &str, problem: &str) {
    match result {
        Err(err @ ApplyError::Invalid { .. }) => {
            let ApplyError::Invalid {
                path: refused,
                message,
                ..
            } = &err
            else {
                unreachable!()
            };
            assert_eq!(refused, path, "{err}");
            assert!(message.contains(problem), "{err}");
        }
        other => panic!("expected the entry at {path:?} to be refused, got {other:?}"),
    }
}

/// A file id of the wrong length is refused; on the Git backend it reached
/// `write_tree`, which panics on it.
#[test]
fn test_wrong_length_file_id_is_refused() {
    for (_dir, store) in stores() {
        let base = write_tree(&store, &[("a", Content::File(b"a\n"))]);
        let mut id = file_id(&store, b"b\n");
        id.push(0);
        let result = apply(&base, &[changed("b", file(id))]);
        assert_refused(result, "b", "file_id");
    }
}

/// A well-formed id of a file the store doesn't have is refused: it would
/// write a tree that names a missing object.
#[test]
fn test_missing_file_is_refused() {
    for (_dir, store) in stores() {
        let base = write_tree(&store, &[("a", Content::File(b"a\n"))]);
        let mut id = file_id(&store, b"b\n");
        id[0] ^= 0xff;
        let result = apply(&base, &[changed("b", file(id))]);
        assert_refused(result, "b", "file_id");
    }
}

/// A tree id of the wrong length or of a tree the store doesn't have is
/// refused.
#[test]
fn test_bad_tree_id_is_refused() {
    for (_dir, store) in stores() {
        let base = write_tree(&store, &[("src/a", Content::File(b"a\n"))]);
        let src = base.tree_ids().as_resolved().unwrap().to_bytes();
        let mut short = src.clone();
        short.pop();
        let result = apply(&base, &[changed("dst", tree(short))]);
        assert_refused(result, "dst", "tree_id");
        let mut missing = src.clone();
        missing[0] ^= 0xff;
        let result = apply(&base, &[changed("dst", tree(missing))]);
        assert_refused(result, "dst", "tree_id");
    }
}

/// An id of an object of the wrong kind is refused: a tree id as a file's,
/// a file id as a tree's.
#[test]
fn test_wrong_kind_id_is_refused() {
    for (_dir, store) in stores() {
        let base = write_tree(&store, &[("src/a", Content::File(b"a\n"))]);
        let tree_id = base.tree_ids().as_resolved().unwrap().to_bytes();
        let blob_id = file_id(&store, b"b\n");
        let result = apply(&base, &[changed("b", file(tree_id))]);
        assert_refused(result, "b", "file_id");
        let result = apply(&base, &[changed("dst", tree(blob_id))]);
        assert_refused(result, "dst", "tree_id");
    }
}

/// A path with a NUL byte is refused: Git's tree encoding ends a name at
/// NUL.
#[test]
fn test_nul_in_path_is_refused() {
    for (_dir, store) in stores() {
        let base = write_tree(&store, &[("a", Content::File(b"a\n"))]);
        let id = file_id(&store, b"b\n");
        let result = apply(&base, &[changed("dir/b\0c", file(id))]);
        assert_refused(result, "dir/b\0c", "NUL");
    }
}

/// A file or symlink under a `.git` or `.jj` directory at any depth is
/// refused, naming the first such path, and nothing of the snapshot is
/// applied: jjfsd retires every entry a snapshot saw, so a skipped entry
/// would be lost from the mount.
#[test]
fn test_reserved_names_are_refused() {
    for (_dir, store) in stores() {
        let base = write_tree(&store, &[("a", Content::File(b"a\n"))]);
        let id = file_id(&store, b"b\n");
        let symlink = || {
            Kind::Symlink(v1alpha::changed_entry::Symlink {
                target: "config".to_owned(),
            })
        };
        for (reserved, kind) in [
            ("sub/.git/config", file(id.clone())),
            ("a/b/.jj/x", file(id.clone())),
            ("sub/.git/link", symlink()),
            (".git", file(id.clone())),
            (".git/HEAD", file(id.clone())),
            (".jj/x", file(id.clone())),
        ] {
            let result = apply(
                &base,
                &[
                    changed("kept", file(id.clone())),
                    changed(reserved, kind),
                    changed(".git/later", file(id.clone())),
                ],
            );
            assert_refused(result, reserved, "can't be recorded");
        }
    }
}

/// Deleting a `.git` or `.jj` path is accepted: it records nothing, and
/// once the user removed such a directory from the mount, jjfsd may report
/// its deletion.
#[test]
fn test_reserved_names_can_be_deleted() {
    for (_dir, store) in stores() {
        let base = write_tree(&store, &[("a", Content::File(b"a\n"))]);
        let id = file_id(&store, b"b\n");
        let result = apply(
            &base,
            &[
                changed(".git", Kind::Deleted(Default::default())),
                changed("sub/.jj", Kind::Deleted(Default::default())),
                changed("b", file(id)),
            ],
        )
        .unwrap();
        assert_eq!(files(&result), ["a", "b"]);
    }
}

/// A tree entry with a `.git` or `.jj` below it is refused too, naming the
/// path below the entry.
#[test]
fn test_tree_entry_with_reserved_names_is_refused() {
    for (_dir, store) in stores() {
        let base = write_tree(&store, &[("a", Content::File(b"a\n"))]);
        for reserved in [".git/config", "d/.jj/x"] {
            let with_reserved = write_tree(
                &store,
                &[
                    ("f", Content::File(b"f\n")),
                    (reserved, Content::File(b"x\n")),
                ],
            );
            let id = with_reserved.tree_ids().as_resolved().unwrap().to_bytes();
            let result = apply(&base, &[changed("moved", tree(id))]);
            assert_refused(result, &format!("moved/{reserved}"), "can't be recorded");
        }
    }
}

/// On the Git backend, a file id is checked from the object's header, not
/// its content: a loose object cut short after its header still passes,
/// where reading the file fails.
#[test]
fn test_git_file_id_is_checked_without_its_content() {
    let (_dir, store) = stores().remove(0);
    let base = write_tree(&store, &[("a", Content::File(b"a\n"))]);
    // Content zlib can't shrink much, so the loose object is large.
    let mut state = 1u32;
    let content: Vec<u8> = (0..1 << 20)
        .map(|_| {
            state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            (state >> 24) as u8
        })
        .collect();
    let id = file_id(&store, &content);
    let hex = jj_lib::hex_util::encode_hex(&id);
    let backend = store
        .backend_impl::<jj_lib::git_backend::GitBackend>()
        .unwrap();
    let object = backend
        .git_repo_path()
        .join("objects")
        .join(&hex[..2])
        .join(&hex[2..]);
    // Git writes loose objects read-only.
    let mut permissions = std::fs::metadata(&object).unwrap().permissions();
    #[expect(clippy::permissions_set_readonly_false)]
    permissions.set_readonly(false);
    std::fs::set_permissions(&object, permissions).unwrap();
    let loose = std::fs::OpenOptions::new()
        .write(true)
        .open(&object)
        .unwrap();
    assert!(loose.metadata().unwrap().len() > 1 << 19);
    loose.set_len(1024).unwrap();
    let path = jj_lib::repo_path::RepoPath::from_internal_string("b").unwrap();
    let id_value = jj_lib::backend::FileId::new(id.clone());
    assert!(
        store.read_file(path, &id_value).block_on().is_err(),
        "the content is cut short"
    );
    let result = apply(&base, &[changed("b", file(id))]).unwrap();
    assert_eq!(files(&result), ["a", "b"]);
}

/// A state file with a pending snapshot whose base tree is `base`, in a
/// new directory, and that directory.
fn state_with_pending(store: &Arc<Store>, base: MergedTree) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let tree = write_tree(store, &[("a", Content::File(b"a\n"))]);
    super::State {
        workspace_name: WorkspaceName::DEFAULT.to_owned(),
        operation_id: jj_lib::op_store::OperationId::new(vec![0; 64]),
        tree: base.clone(),
        commit_id: None,
        pending: Some(super::Pending {
            operation_id: Some(jj_lib::op_store::OperationId::new(vec![1; 64])),
            at_operation_id: None,
            root: tree.tree_ids().as_resolved().unwrap().to_bytes(),
            tree,
            commit_id: None,
            kind: super::PendingKind::Snapshot,
            base_tree: Some(base),
            transaction_id: None,
            instance_id: Some("0123456789abcdef0123456789abcdef".to_owned()),
            writes_elsewhere: false,
        }),
    }
    .write(dir.path())
    .unwrap();
    dir
}

/// Edits the state file in `dir` with `edit`.
fn edit_state(dir: &tempfile::TempDir, edit: impl FnOnce(&mut toml_edit::DocumentMut)) {
    let path = dir.path().join(super::STATE_FILE);
    let mut doc: toml_edit::DocumentMut = std::fs::read_to_string(&path).unwrap().parse().unwrap();
    edit(&mut doc);
    std::fs::write(&path, doc.to_string()).unwrap();
}

/// Every pending checkout records its kind, a snapshot's too; one without
/// (written by an older jj-daemon) reads as unrecorded, for the settle to
/// tell from its operation.
#[test]
fn test_pending_kind_is_written_and_missing_reads_as_unrecorded() {
    for (_dir, store) in stores() {
        let base = write_tree(&store, &[]);
        let dir = state_with_pending(&store, base);
        let read = super::State::read(&store, dir.path()).unwrap();
        assert_eq!(read.pending.unwrap().kind, super::PendingKind::Snapshot);
        let text = std::fs::read_to_string(dir.path().join(super::STATE_FILE)).unwrap();
        assert!(text.contains("pending_kind = \"snapshot\""), "{text}");

        edit_state(&dir, |doc| {
            doc.remove("pending_kind");
        });
        let read = super::State::read(&store, dir.path()).unwrap();
        assert_eq!(read.pending.unwrap().kind, super::PendingKind::Unrecorded);
    }
}

/// A pending snapshot records the instance id of the jjfsd its checkout
/// went to; a state file without one (written before jj-daemon kept it)
/// still reads, with no id.
#[test]
fn test_pending_instance_id_is_written_and_missing_reads_as_none() {
    for (_dir, store) in stores() {
        let base = write_tree(&store, &[]);
        let dir = state_with_pending(&store, base);
        let read = super::State::read(&store, dir.path()).unwrap();
        assert_eq!(
            read.pending.unwrap().instance_id.as_deref(),
            Some("0123456789abcdef0123456789abcdef")
        );

        edit_state(&dir, |doc| {
            doc.remove("pending_instance_id");
        });
        let read = super::State::read(&store, dir.path()).unwrap();
        assert_eq!(read.pending.unwrap().instance_id, None);
    }
}

/// A pending checkout whose base tree is malformed: reading the state is
/// an error, not a pending checkout without a base tree.
#[test]
fn test_malformed_pending_base_tree_is_an_error() {
    for (_dir, store) in stores() {
        let base = write_tree(&store, &[("b", Content::File(b"b\n"))]);
        let dir = state_with_pending(&store, base.clone());
        let read = super::State::read(&store, dir.path()).unwrap();
        assert_eq!(
            read.pending
                .unwrap()
                .base_tree
                .map(|tree| tree.tree_ids().clone()),
            Some(base.tree_ids().clone())
        );

        edit_state(&dir, |doc| {
            doc["pending_base_tree_ids"] = toml_edit::value(toml_edit::Array::from_iter(["zz"]));
        });
        let Err(err) = super::State::read(&store, dir.path()) else {
            panic!("a malformed base tree reads");
        };
        assert!(
            format!("{err:?}").contains("pending_base_tree_ids"),
            "{err:?}"
        );
    }
}
