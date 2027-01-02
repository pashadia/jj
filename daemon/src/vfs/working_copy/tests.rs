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

use futures::AsyncReadExt as _;
use futures::StreamExt as _;
use jj_lib::backend::MergedTreeValue;
use jj_lib::backend::MergedTreeValueExt as _;
use jj_lib::backend::TreeValue;
use jj_lib::matchers::EverythingMatcher;
use jj_lib::merge::Merge;
use jj_lib::merged_tree::MergedTree;
use jj_lib::merged_tree_builder::MergedTreeBuilder;
use jj_lib::object_id::ObjectId as _;
use jj_lib::ref_name::WorkspaceName;
use jj_lib::repo::Repo as _;
use jj_lib::repo_path::RepoPath;
use jj_lib::store::Store;
use jj_lib::workspace::Workspace;
use jjfsd_proto::v1alpha;
use jjfsd_proto::v1alpha::changed_entry::Kind;
use pollster::FutureExt as _;

use super::ApplyError;
use super::apply_changes;
use super::check_removals;
use crate::vfs::flatten::flatten;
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

/// The merge of `left` and `right`, two changes of `base`.
fn merged(left: &MergedTree, base: &MergedTree, right: &MergedTree) -> MergedTree {
    MergedTree::merge(Merge::from_vec(vec![
        (left.clone(), "left".to_owned()),
        (base.clone(), "base".to_owned()),
        (right.clone(), "right".to_owned()),
    ]))
    .block_on()
    .unwrap()
}

/// Applies `entries` to `base`, which has conflicts, as jjfsd serves it.
fn apply_flattened(base: &MergedTree, entries: &[v1alpha::ChangedEntry]) -> MergedTree {
    assert!(base.has_conflict());
    let flat_tree = flatten(base).block_on().unwrap();
    apply_changes(&crate::stats::Stats::default(), base, &flat_tree, entries)
        .block_on()
        .unwrap()
}

fn value(tree: &MergedTree, path: &str) -> MergedTreeValue {
    let path = RepoPath::from_internal_string(path).unwrap();
    tree.path_value(path).block_on().unwrap()
}

fn deleted() -> Kind {
    Kind::Deleted(v1alpha::changed_entry::Deleted {})
}

/// A directory with a conflict in it is itself an unresolved merge, of trees.
/// It is still a directory: a write below it changes only what was written,
/// and leaves the conflicts in other files as they are.
#[test]
fn test_write_next_to_a_conflict_keeps_the_directory() {
    const ALL: [&str; 6] = ["d/other", "d/sub/f", "d/sub/x", "d/sub/y", "d/z/k", "top"];
    for (_dir, store) in stores() {
        let side = |f: &[u8]| {
            let files = ALL.map(|path| {
                let content: &[u8] = if path == "d/sub/f" { f } else { b"same\n" };
                (path, Content::File(content))
            });
            write_tree(&store, &files)
        };
        let base = merged(&side(b"left\n"), &side(b"base\n"), &side(b"right\n"));
        let moved = write_tree(&store, &[("in", Content::File(b"in\n"))]);
        let moved = moved.tree_ids().as_resolved().unwrap().to_bytes();
        let new = || file(file_id(&store, b"new\n"));
        let link = Kind::Symlink(v1alpha::changed_entry::Symlink {
            target: "x".to_owned(),
        });
        // What is written, and the paths that this adds and removes.
        type Case<'a> = (&'a str, Kind, &'a [&'a str], &'a [&'a str]);
        let cases: [Case; 9] = [
            ("d/sub/f", new(), &[], &[]),
            ("d/sub/x", new(), &[], &[]),
            ("d/sub/new", new(), &["d/sub/new"], &[]),
            ("d/sub/a/b", new(), &["d/sub/a/b"], &[]),
            ("d/new", new(), &["d/new"], &[]),
            ("d/sub/link", link, &["d/sub/link"], &[]),
            ("d/sub/dir", tree(moved), &["d/sub/dir/in"], &[]),
            ("d/sub/x", deleted(), &[], &["d/sub/x"]),
            ("d/sub/f", deleted(), &[], &["d/sub/f"]),
        ];
        for (path, kind, added, removed) in cases {
            let what = format!("{path}: {kind:?}");
            let result = apply_flattened(&base, &[changed(path, kind)]);
            let mut expected: Vec<&str> = ALL.iter().chain(added).copied().collect();
            expected.retain(|path| !removed.contains(path));
            expected.sort_unstable();
            let mut actual = files(&result);
            actual.sort_unstable();
            assert_eq!(actual, expected, "{what}");
            // Writing or removing the conflicted file resolves it.
            assert_eq!(result.has_conflict(), path != "d/sub/f", "{what}");
            for other in ALL.iter().filter(|other| **other != path) {
                assert_eq!(value(&result, other), value(&base, other), "{what}");
            }
        }
    }
}

/// One side deleted the directory `d`, the other edited a file in it. `d` is
/// still a directory in the mount, with the conflicted file in it: that a
/// side has nothing there doesn't make it a file, and a write below keeps it.
#[test]
fn test_write_in_a_directory_that_one_side_deleted_keeps_it() {
    for (_dir, store) in stores() {
        let side = |entries: &[(&str, Content)]| {
            let top = [("top", Content::File(b"top\n"))];
            write_tree(&store, &[&top, entries].concat())
        };
        let base = merged(
            &side(&[("d/sub/f", Content::File(b"edited\n"))]),
            &side(&[("d/sub/f", Content::File(b"base\n"))]),
            &side(&[]),
        );
        assert!(value(&base, "d").iter().any(|side| side.is_none()));
        assert_eq!(files(&shown(&base)), ["d/sub/f", "top"]);
        for path in ["d/new", "d/sub/new"] {
            let entry = changed(path, file(file_id(&store, b"new\n")));
            let result = apply_flattened(&base, &[entry]);
            let mut expected = ["d/sub/f", path, "top"];
            expected.sort_unstable();
            assert_eq!(files(&result), expected);
            assert_eq!(value(&result, "d/sub/f"), value(&base, "d/sub/f"));
        }
    }
}

/// Both sides made a directory of the file `d`. The mount shows a file there,
/// so no directory can be renamed to `d` over sides that the user hasn't
/// seen: whoever renames one there has removed that file, which resolves the
/// conflict, as in stock jj.
#[test]
fn test_rename_onto_a_conflict_of_directories() {
    for (_dir, store) in stores() {
        let side = |path| {
            let entries = [
                (path, Content::File(b"side\n")),
                ("src/s", Content::File(b"s\n")),
            ];
            write_tree(&store, &entries)
        };
        let base = merged(&side("d/left"), &side("d"), &side("d/right"));
        assert_eq!(files(&shown(&base)), ["d", "src/s"]);
        let renamed = [
            changed("src", deleted()),
            changed("d", shown_kind(&base, "src")),
        ];
        let result = apply_flattened(&base, &renamed);
        assert_eq!(files(&result), ["d/s"]);
        assert!(!result.has_conflict());
    }
}

/// Every kind of conflict that is not between files, at `p/d`, next to
/// `p/k`, with what each side has there.
fn described_conflicts(store: &Arc<Store>) -> Vec<(&'static str, MergedTree)> {
    let kept = ("p/k", Content::File(b"k\n"));
    let side = |entries: &[(&str, Content)]| write_tree(store, &[&[kept], entries].concat());
    let file = |content| side(&[("p/d", Content::File(content))]);
    let link = side(&[("p/d", Content::Symlink("k"))]);
    let left = side(&[("p/d/left", Content::File(b"l\n"))]);
    let right = side(&[("p/d/right", Content::File(b"r\n"))]);
    vec![
        (
            "directories in place of a file",
            merged(&left, &file(b"base\n"), &right),
        ),
        (
            "directory and file",
            merged(&left, &file(b"base\n"), &file(b"new\n")),
        ),
        (
            "directory and deletion",
            merged(&left, &file(b"base\n"), &side(&[])),
        ),
        (
            "symlink and file",
            merged(&link, &file(b"base\n"), &file(b"new\n")),
        ),
        (
            "symlink and directory",
            merged(&link, &file(b"base\n"), &right),
        ),
        (
            "two symlinks",
            merged(
                &link,
                &file(b"base\n"),
                &side(&[("p/d", Content::Symlink("l"))]),
            ),
        ),
    ]
}

/// The tree that the mount shows for `tree`.
fn shown(tree: &MergedTree) -> MergedTree {
    MergedTree::resolved(tree.store().clone(), flatten(tree).block_on().unwrap())
}

/// The entry kind for what the mount shows at `path`, as jjfsd reports it
/// when it is saved again or moved.
fn shown_kind(base: &MergedTree, path: &str) -> Kind {
    match value(&shown(base), path).into_resolved() {
        Ok(Some(TreeValue::File { id, .. })) => file(id.to_bytes()),
        Ok(Some(TreeValue::Tree(id))) => tree(id.to_bytes()),
        other => panic!("{path}: {other:?}"),
    }
}

/// A conflict that is not between files is shown as stock jj shows it: as a
/// file that describes it.
#[test]
fn test_other_conflicts_are_shown_as_their_description() {
    for (_dir, store) in stores() {
        for (what, base) in described_conflicts(&store) {
            let path = RepoPath::from_internal_string("p/d").unwrap();
            let conflict = value(&base, "p/d");
            assert!(!conflict.is_resolved(), "{what}");
            let shown = value(&shown(&base), "p/d");
            let Some(Some(TreeValue::File { id, executable, .. })) = shown.as_resolved() else {
                panic!("{what}: {shown:?}");
            };
            assert!(!executable, "{what}");
            let mut text = String::new();
            let mut reader = store.read_file(path, id).block_on().unwrap();
            reader.read_to_string(&mut text).block_on().unwrap();
            assert_eq!(text, conflict.describe(base.labels()), "{what}");
        }
    }
}

/// Such a conflict stays when its description is saved without a change (an
/// editor's temporary file and rename, or `chmod`, included), and moves with
/// the directory above it, also when there are writes next to it in the same
/// snapshot. The description itself, copied or renamed, is a plain file.
#[test]
fn test_described_conflict_stays() {
    for (_dir, store) in stores() {
        for (what, base) in described_conflicts(&store) {
            let conflict = value(&base, "p/d");
            let same = || shown_kind(&base, "p/d");
            let Kind::File(description) = same() else {
                panic!("{what}");
            };
            let executable = Kind::File(v1alpha::changed_entry::File {
                executable: true,
                ..description
            });
            let new = || file(file_id(&store, b"new\n"));
            let dir = || shown_kind(&base, "p");
            // The entries, and what is there then.
            type Case<'a> = (Vec<v1alpha::ChangedEntry>, &'a str, &'a [&'a str]);
            let cases: [Case; 5] = [
                (vec![changed("p/n", new())], "p/d", &["p/d", "p/k", "p/n"]),
                (vec![changed("p/d", same())], "p/d", &["p/d", "p/k"]),
                (vec![changed("p/d", executable)], "p/d", &["p/d", "p/k"]),
                (
                    vec![changed("p", deleted()), changed("q", dir())],
                    "q/d",
                    &["q/d", "q/k"],
                ),
                (
                    vec![
                        changed("q", dir()),
                        changed("q/d", same()),
                        changed("q/n", new()),
                        changed("p", deleted()),
                    ],
                    "q/d",
                    &["q/d", "q/k", "q/n"],
                ),
            ];
            for (entries, path, expected) in cases {
                let result = apply_flattened(&base, &entries);
                assert_eq!(files(&result), expected, "{what}: {entries:?}");
                assert_eq!(value(&result, path), conflict, "{what}: {entries:?}");
            }
            // As in stock jj; a copy leaves the conflict where it is.
            let result = apply_flattened(&base, &[changed("copy", same())]);
            assert!(value(&result, "copy").is_resolved(), "{what}");
            assert_eq!(value(&result, "p/d"), conflict, "{what}");
            let renamed = [changed("p/d", deleted()), changed("e/f", same())];
            let result = apply_flattened(&base, &renamed);
            assert_eq!(files(&result), ["e/f", "p/k"], "{what}");
            assert_eq!(value(&result, "e/f"), value(&shown(&base), "p/d"), "{what}");
            assert!(!result.has_conflict(), "{what}");
            // The same with writes next to both, and below the old path.
            let mut entries = renamed.to_vec();
            entries.extend(["e/n", "p/d/a/n", "p/n"].map(|path| changed(path, new())));
            let result = apply_flattened(&base, &entries);
            let expected = ["e/f", "e/n", "p/d/a/n", "p/k", "p/n"];
            assert_eq!(files(&result), expected, "{what}");
            assert_eq!(value(&result, "e/f"), value(&shown(&base), "p/d"), "{what}");
            assert!(!result.has_conflict(), "{what}");
        }
    }
}

/// The content of the file that the mount shows at `path`.
fn shown_text(base: &MergedTree, path: &str) -> String {
    let shown = value(&shown(base), path);
    let Some(Some(TreeValue::File { id, .. })) = shown.as_resolved() else {
        panic!("{path}: {shown:?}");
    };
    let path = RepoPath::from_internal_string(path).unwrap();
    let mut text = String::new();
    let mut reader = base.store().read_file(path, id).block_on().unwrap();
    reader.read_to_string(&mut text).block_on().unwrap();
    text
}

/// Such a conflict also stays when only the labels, the line endings or the
/// whitespace around the lines of its description change: an editor adds a
/// final newline, or still holds the text from before a rebase. Any other
/// change resolves it.
#[test]
fn test_trivial_changes_to_the_description_keep_the_conflict() {
    for (_dir, store) in stores() {
        for (what, base) in described_conflicts(&store) {
            let text = shown_text(&base, "p/d");
            assert!(text.contains(" (left)\n"), "{what}: {text}");
            let save = |text: &str| {
                let entry = changed("p/d", file(file_id(&store, text.as_bytes())));
                value(&apply_flattened(&base, &[entry]), "p/d")
            };
            for same in [
                text.trim_end().to_owned(),
                format!("{text}\n"),
                text.replace('\n', "\r\n"),
                text.replace("  ", "\t"),
                text.replace(" (left)", " (rebased \"(x)\")"),
                text.replace(" (left)", ""),
            ] {
                assert_ne!(same, text, "{what}");
                assert_eq!(save(&same), value(&base, "p/d"), "{what}: {same:?}");
            }
            let (first, last) = text.trim_end().rsplit_once('\n').unwrap();
            for other in [
                first.to_owned(),
                format!("{text}more\n"),
                text.replace(" (left)", " (left) note"),
                format!("{first}\n{first}\n{last}\n"),
                text.replace("Adding", "Removing"),
                text.replace(" with id ", " with id 0"),
                String::new(),
            ] {
                let saved = file(file_id(&store, other.as_bytes()));
                let Kind::File(saved) = saved else {
                    unreachable!()
                };
                let result = save(&other);
                let Some(Some(TreeValue::File { id, .. })) = result.as_resolved() else {
                    panic!("{what}: {other:?}: {result:?}");
                };
                assert_eq!(id.to_bytes(), saved.file_id, "{what}: {other:?}");
            }
        }
    }
}

/// A conflict stays, as in stock jj, when what the mount shows for it is
/// removed and put back between two snapshots, alone or with the directory
/// above it. What the user put there instead wins, and so does a file that
/// comes back only after a snapshot without it.
#[test]
fn test_conflict_removed_and_put_back_stays() {
    for (_dir, store) in stores() {
        for (what, described) in described_conflicts(&store) {
            // `p/f` is a conflict between files.
            let with_f = |content: &[u8]| {
                let mut builder = MergedTreeBuilder::new(store.empty_merged_tree());
                let path = RepoPath::from_internal_string("p/f").unwrap();
                let tree = write_tree(&store, &[("p/f", Content::File(content))]);
                builder.set_or_remove(
                    path.to_owned(),
                    value(&tree, "p/f").into_resolved().unwrap(),
                );
                builder.write_tree().block_on().unwrap()
            };
            let files_conflict = merged(&with_f(b"1\n"), &with_f(b"0\n"), &with_f(b"2\n"));
            let mut builder = MergedTreeBuilder::new(described);
            let path = RepoPath::from_internal_string("p/f").unwrap();
            builder
                .set_or_remove_merge(path.to_owned(), value(&files_conflict, "p/f"))
                .unwrap();
            let base = builder.write_tree().block_on().unwrap();
            let back = |path: &str| changed(path, shown_kind(&base, path));
            let gone = |path: &str| changed(path, deleted());
            for entries in [
                vec![gone("p"), back("p/d"), back("p/f"), back("p/k")],
                vec![gone("p/d"), gone("p/f"), back("p/d"), back("p/f")],
            ] {
                let result = apply_flattened(&base, &entries);
                assert_eq!(files(&result), ["p/d", "p/f", "p/k"], "{what}");
                for path in ["p/d", "p/f", "p/k"] {
                    assert_eq!(value(&result, path), value(&base, path), "{what}: {path}");
                }
            }

            let new = || file(file_id(&store, b"new\n"));
            let replaced = [gone("p"), changed("p/d", new()), changed("p/f", new())];
            let result = apply_flattened(&base, &replaced);
            assert_eq!(files(&result), ["p/d", "p/f"], "{what}");
            for path in ["p/d", "p/f"] {
                let expected = write_tree(&store, &[(path, Content::File(b"new\n"))]);
                assert_eq!(
                    value(&result, path),
                    value(&expected, path),
                    "{what}: {path}"
                );
            }

            let without = apply_flattened(&base, &[gone("p/d"), gone("p/f")]);
            assert_eq!(files(&without), ["p/k"], "{what}");
            let result = apply(&without, &[back("p/d"), back("p/f")]).unwrap();
            assert!(!result.has_conflict(), "{what}");
            assert_eq!(files(&result), ["p/d", "p/f", "p/k"], "{what}");
        }
    }
}

/// Such a conflict is resolved by what replaces its description: another
/// content, a symlink, a directory or nothing. A write at any depth below
/// means that a directory took its place, whether jjfsd reports the removal
/// of the file or not, and also where the snapshot moved the conflict.
#[test]
fn test_replacing_the_description_resolves_the_conflict() {
    for (_dir, store) in stores() {
        let new = || file(file_id(&store, b"new\n"));
        let link = || {
            Kind::Symlink(v1alpha::changed_entry::Symlink {
                target: "x".to_owned(),
            })
        };
        let moved = write_tree(&store, &[("in", Content::File(b"in\n"))]);
        let moved = || tree(moved.tree_ids().as_resolved().unwrap().to_bytes());
        for (what, base) in described_conflicts(&store) {
            let move_p = [
                changed("p", deleted()),
                changed("q", shown_kind(&base, "p")),
            ];
            type Case<'a> = (Vec<v1alpha::ChangedEntry>, &'a [&'a str]);
            let mut cases: Vec<Case> = vec![
                (vec![changed("p/d", new())], &["p/d", "p/k"]),
                (vec![changed("p/d", link())], &["p/d", "p/k"]),
                (vec![changed("p/d", moved())], &["p/d/in", "p/k"]),
                (vec![changed("p/d", deleted())], &["p/k"]),
                (vec![changed("p", deleted())], &[]),
                (vec![changed("p/d/left", new())], &["p/d/left", "p/k"]),
                (vec![changed("p/d/a/b", link())], &["p/d/a/b", "p/k"]),
                (vec![changed("p/d/a", moved())], &["p/d/a/in", "p/k"]),
                (
                    vec![changed("p/d", deleted()), changed("p/d/a/b", new())],
                    &["p/d/a/b", "p/k"],
                ),
            ];
            for path in ["q/d/n", "q/d/a/b"] {
                let mut entries = move_p.to_vec();
                entries.push(changed(path, new()));
                let expected: &[&str] = if path == "q/d/n" {
                    &["q/d/n", "q/k"]
                } else {
                    &["q/d/a/b", "q/k"]
                };
                cases.push((entries, expected));
            }
            for (entries, expected) in cases {
                let result = apply_flattened(&base, &entries);
                assert_eq!(files(&result), expected, "{what}: {entries:?}");
                assert!(!result.has_conflict(), "{what}: {entries:?}");
            }
        }
    }
}

/// A side that is a file doesn't make a path a file if a base of the
/// conflict cancels it out: `a/d` is a directory here, which the mount shows,
/// and a write below it keeps the files in it. So it does after `a` moved.
#[test]
fn test_write_below_a_directory_with_a_canceled_file_keeps_it() {
    for (_dir, store) in stores() {
        let side = |paths: &[&str]| {
            let entries: Vec<_> = paths
                .iter()
                .map(|path| (*path, Content::File(path.as_bytes())))
                .collect();
            write_tree(&store, &entries)
        };
        // As written by a jj that didn't resolve what cancels out.
        let base = MergedTree::merge_no_resolve(Merge::from_vec(vec![
            (side(&["a/d", "o1"]), "1".to_owned()),
            (side(&["a/d", "o2"]), "2".to_owned()),
            (side(&["a/d/l", "o"]), "3".to_owned()),
            (side(&["o"]), "4".to_owned()),
            (side(&["a/d/r"]), "5".to_owned()),
        ]));
        assert!(
            value(&base, "a/d")
                .adds()
                .flatten()
                .any(|side| matches!(side, TreeValue::File { .. }))
        );
        assert!(files(&shown(&base)).contains(&"a/d/l".to_owned()));
        let new = || file(file_id(&store, b"new\n"));
        let result = apply_flattened(&base, &[changed("a/d/x/n", new())]);
        let below = |tree: &MergedTree, dir: &str| {
            let mut files = files(tree);
            files.retain(|path| path.starts_with(dir));
            files
        };
        assert_eq!(below(&result, "a/"), ["a/d/l", "a/d/r", "a/d/x/n"]);
        let moved = [
            changed("a", deleted()),
            changed("b", shown_kind(&base, "a")),
            changed("b/d/x/n", new()),
        ];
        let result = apply_flattened(&base, &moved);
        assert_eq!(below(&result, "b/"), ["b/d/l", "b/d/r", "b/d/x/n"]);
    }
}

/// A conflict with a submodule is shown as a file that describes it, like
/// the others.
#[test]
fn test_conflict_with_a_submodule_is_shown() {
    let (_dir, store) = stores().remove(0);
    let submodule = write_tree(&store, &[("d", Content::Submodule)]);
    let side = |content| write_tree(&store, &[("d/keep", Content::File(content))]);
    let base = merged(&submodule, &side(b"1\n"), &side(b"2\n"));
    assert!(matches!(
        value(&shown(&base), "d").as_resolved(),
        Some(Some(TreeValue::File { .. }))
    ));
    let result = apply_flattened(&base, &[changed("n", file(file_id(&store, b"n\n")))]);
    assert_eq!(value(&result, "d"), value(&base, "d"));
}

/// The safety net: a path may leave the tree only if an entry is at or above
/// it, or below a file or symlink that the mount showed there.
#[test]
fn test_unexplained_removals_are_refused() {
    let content = Content::File(b"x\n");
    // The files before and after, the entries, and the path that is lost.
    type Case<'a> = (&'a [&'a str], &'a [&'a str], &'a [&'a str], Option<&'a str>);
    let cases: [Case; 7] = [
        (&["d/a", "d/b"], &["d/a", "d/b", "d/n"], &["d/n"], None),
        (&["d/a", "d/b"], &["d/n"], &["d/n"], Some("d/a")),
        (&["d/a", "d/b"], &["d/a"], &["d/a"], Some("d/b")),
        (&["d/a", "d/b", "e"], &["e"], &["d"], None),
        (&["d/a", "d/b", "e"], &[], &["d"], Some("e")),
        (&["d", "e"], &["d/n/m", "e"], &["d/n/m"], None),
        (&["d", "dd"], &["d/n"], &["d/n"], Some("dd")),
    ];
    for (_dir, store) in stores() {
        let tree = |paths: &[&str]| {
            let entries: Vec<_> = paths.iter().map(|path| (*path, content)).collect();
            write_tree(&store, &entries)
        };
        for (before, after, entries, lost) in cases {
            let paths: Vec<_> = entries
                .iter()
                .map(|path| RepoPath::from_internal_string(path).unwrap().to_owned())
                .collect();
            let result = check_removals(&tree(before), &tree(after), &paths).block_on();
            match (result, lost) {
                (Ok(()), None) => {}
                (Err(ApplyError::UnexplainedRemoval { path }), Some(lost)) => {
                    assert_eq!(path, lost);
                }
                (result, _) => panic!("{before:?} to {after:?} with {entries:?}: {result:?}"),
            }
        }
    }
}

/// The id of the root tree of `tree`, for a `Tree` entry.
fn tree_of(root: &MergedTree) -> Kind {
    tree(root.tree_ids().as_resolved().unwrap().to_bytes())
}

/// Asserts that `result` refuses the entry at `path`, at or below
/// `submodule`.
#[track_caller]
fn assert_submodule_refused(result: Result<MergedTree, ApplyError>, path: &str, submodule: &str) {
    match result {
        Err(ApplyError::Submodule {
            paths,
            submodule: reached,
        }) => assert_eq!((paths[0].as_str(), reached.as_str()), (path, submodule)),
        other => panic!("expected {path:?} to be refused below {submodule:?}, got {other:?}"),
    }
}

/// A snapshot never changes a submodule: removing it or a directory above it
/// keeps it, whatever the directory held in between, and it doesn't move with
/// its directory.
#[test]
fn test_submodule_is_kept() {
    // The Git store: the simple backend can't store a submodule.
    let (_dir, store) = stores().remove(0);
    let content = Content::File(b"x\n");
    let base = write_tree(
        &store,
        &[
            ("d/a", content),
            ("d/sub", Content::Submodule),
            ("module", Content::Submodule),
            ("top", content),
        ],
    );
    let new = || file(file_id(&store, b"new\n"));
    let with_a = write_tree(&store, &[("a", content)]);
    let with_sub = write_tree(&store, &[("sub", content)]);
    let d = tree_of(&write_tree(
        &store,
        &[("a", content), ("sub", Content::Submodule)],
    ));
    // The entries and the files after them, submodules included.
    type Case<'a> = (&'a str, Vec<v1alpha::ChangedEntry>, &'a [&'a str]);
    let cases: Vec<Case> = vec![
        (
            "remove the directory",
            vec![changed("d", deleted())],
            &["d/sub", "module", "top"],
        ),
        (
            "remove the submodule",
            vec![changed("module", deleted())],
            &["d/a", "d/sub", "module", "top"],
        ),
        (
            "remove a path below it",
            vec![changed("module/n", deleted())],
            &["d/a", "d/sub", "module", "top"],
        ),
        (
            "copy the directory back",
            vec![
                changed("d", deleted()),
                changed("d/a", new()),
                changed("d/b", new()),
            ],
            &["d/a", "d/b", "d/sub", "module", "top"],
        ),
        (
            "write below it, then remove that",
            vec![changed("module/n", new()), changed("module/n", deleted())],
            &["d/a", "d/sub", "module", "top"],
        ),
        (
            "rename a directory onto it, then empty it",
            vec![
                changed("module", tree_of(&with_a)),
                changed("module/a", deleted()),
            ],
            &["d/a", "d/sub", "module", "top"],
        ),
        (
            "rename an empty directory onto it",
            vec![changed("module", tree_of(&store.empty_merged_tree()))],
            &["d/a", "d/sub", "module", "top"],
        ),
        (
            "move the directory",
            vec![changed("d", deleted()), changed("e", d.clone())],
            &["d/sub", "e/a", "module", "top"],
        ),
        (
            "the directory holds the directory again",
            vec![changed("d", d)],
            &["d/a", "d/sub", "module", "top"],
        ),
        // Absent values at and above the submodule, left by a later entry.
        (
            "write a file at the submodule in a directory, then remove it",
            vec![
                changed("d", tree_of(&with_sub)),
                changed("d/sub", deleted()),
            ],
            &["d/sub", "module", "top"],
        ),
        (
            "write a file at the directory, then remove it",
            vec![
                changed("d", deleted()),
                changed("d", new()),
                changed("d", deleted()),
            ],
            &["d/sub", "module", "top"],
        ),
    ];
    for (what, entries, after) in cases {
        let result = apply(&base, &entries).unwrap_or_else(|err| panic!("{what}: {err}"));
        assert_eq!(files(&result), after, "{what}");
        for submodule in ["d/sub", "module"] {
            assert_eq!(value(&result, submodule), value(&base, submodule), "{what}");
        }
    }
}

/// A submodule below a directory that an entry makes a file, and a later
/// entry removes, is kept: the removal leaves an absent value above it.
#[test]
fn test_submodule_below_a_removed_file_is_kept() {
    // The Git store: the simple backend can't store a submodule.
    let (_dir, store) = stores().remove(0);
    let content = Content::File(b"x\n");
    let with_sub = write_tree(&store, &[("sub", content)]);
    let base = write_tree(
        &store,
        &[("d/a", content), ("d/sub/module", Content::Submodule)],
    );
    let entries = [
        changed("d", tree_of(&with_sub)),
        changed("d/sub", deleted()),
    ];
    let result = apply(&base, &entries).unwrap();
    assert_eq!(files(&result), ["d/sub/module"]);
    assert_eq!(value(&result, "d/sub/module"), value(&base, "d/sub/module"));
}

/// Recording anything at or below a submodule is refused, naming the path
/// and the submodule: jjfsd keeps the writes.
#[test]
fn test_write_at_or_below_a_submodule_is_refused() {
    // The Git store: the simple backend can't store a submodule.
    let (_dir, store) = stores().remove(0);
    let content = Content::File(b"x\n");
    let base = write_tree(
        &store,
        &[
            ("d/a", content),
            ("d/sub", Content::Submodule),
            ("module", Content::Submodule),
        ],
    );
    let new = || file(file_id(&store, b"new\n"));
    let link = Kind::Symlink(v1alpha::changed_entry::Symlink {
        target: "a".to_owned(),
    });
    let with_a = write_tree(&store, &[("a", content)]);
    let with_sub = write_tree(&store, &[("sub", content)]);
    let with_sub_x = write_tree(&store, &[("sub/x", content)]);
    let cases = [
        (vec![changed("module", new())], "module", "module"),
        (vec![changed("module", link)], "module", "module"),
        (
            vec![changed("module", tree_of(&with_a))],
            "module/a",
            "module",
        ),
        (vec![changed("module/n", new())], "module/n", "module"),
        (
            vec![changed("module", deleted()), changed("module/n", new())],
            "module/n",
            "module",
        ),
        (
            vec![changed("d", deleted()), changed("d", tree_of(&with_sub_x))],
            "d/sub/x",
            "d/sub",
        ),
        (vec![changed("d", tree_of(&with_sub))], "d/sub", "d/sub"),
    ];
    for (entries, path, submodule) in cases {
        assert_submodule_refused(apply(&base, &entries), path, submodule);
    }
}

/// As in stock jj, a file or symlink written at a directory above a
/// submodule replaces the directory, and the submodule with it.
#[test]
fn test_file_above_a_submodule_replaces_it() {
    // The Git store: the simple backend can't store a submodule.
    let (_dir, store) = stores().remove(0);
    let content = Content::File(b"x\n");
    let base = write_tree(&store, &[("d/a", content), ("d/sub", Content::Submodule)]);
    let new = file(file_id(&store, b"new\n"));
    let result = apply(&base, &[changed("d", deleted()), changed("d", new)]).unwrap();
    assert_eq!(files(&result), ["d"]);

    let base = write_tree(&store, &[("d/a/sub", Content::Submodule)]);
    let with_a = write_tree(&store, &[("a", content)]);
    let result = apply(&base, &[changed("d", tree_of(&with_a))]).unwrap();
    assert_eq!(files(&result), ["d/a"]);
    assert!(matches!(
        value(&result, "d/a").into_resolved(),
        Ok(Some(TreeValue::File { .. }))
    ));
}

/// Moving a directory with a conflict in it moves the conflict, but its
/// submodule stays where it is, as when the directory has no conflict.
#[test]
fn test_submodule_stays_when_a_directory_with_a_conflict_moves() {
    let (_dir, store) = stores().remove(0);
    let side = |content| {
        write_tree(
            &store,
            &[
                ("d/c", Content::File(content)),
                ("d/sub", Content::Submodule),
            ],
        )
    };
    let base = merged(&side(b"1\n"), &side(b"0\n"), &side(b"2\n"));
    assert!(base.has_conflict());
    let entries = [
        changed("d", deleted()),
        changed("e", shown_kind(&base, "d")),
    ];
    let result = apply_flattened(&base, &entries);
    assert_eq!(value(&result, "d/sub"), value(&base, "d/sub"));
    assert!(value(&result, "e/c").is_present(), "the conflict moved");
    assert!(
        value(&result, "e/sub").is_absent(),
        "{:?}",
        value(&result, "e/sub")
    );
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
