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

//! Snapshots of a VFS workspace, with a scripted jjfsd on the `Control`
//! stream.

use jj_lib::backend::TreeValue;
use jj_lib::object_id::ObjectId as _;
use jj_lib::repo::Repo as _;
use jj_lib::repo_path::RepoPath;
use jjfsd_proto::v1alpha;
use jjfsd_proto::v1alpha::changed_entry::Kind;
use jjfsd_proto::v1alpha::control_from_daemon::Msg as ToJjfsd;
use jjfsd_proto::v1alpha::control_from_jjfsd::Msg as FromJjfsd;
use pollster::FutureExt as _;
use tonic::Code;

use crate::vfs::testutil::Content;
use crate::vfs::testutil::Harness;
use crate::vfs::testutil::ScriptedJjfsd;
use crate::vfs::testutil::changed;

/// The value at `path` in `default`'s working-copy commit at head.
fn wc_value(harness: &Harness, path: &str) -> Option<TreeValue> {
    harness
        .wc_commit()
        .tree()
        .path_value(RepoPath::from_internal_string(path).unwrap())
        .block_on()
        .unwrap()
        .into_resolved()
        .unwrap()
}

/// Answers the next request, which must be a `SnapshotRequest`, with
/// `entries` at `snapshot_gen`, on top of the tree jjfsd serves.
async fn answer_snapshot(
    jjfsd: &mut ScriptedJjfsd,
    snapshot_gen: u64,
    entries: Vec<v1alpha::ChangedEntry>,
) {
    let ToJjfsd::SnapshotRequest(request) = jjfsd.next_request().await else {
        panic!("expected a snapshot request");
    };
    assert_eq!(request.workspace, Some(jjfsd.workspace.clone()));
    let base_root_tree_id = jjfsd.root.clone();
    jjfsd
        .send(FromJjfsd::SnapshotResult(v1alpha::SnapshotResult {
            request_id: request.request_id,
            snapshot_gen,
            entries,
            base_root_tree_id,
        }))
        .await;
}

/// Answers the next request, which must be a `CheckoutRequest`, with
/// `CheckoutDone`, and returns it.
async fn answer_checkout(jjfsd: &mut ScriptedJjfsd) -> v1alpha::CheckoutRequest {
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    jjfsd
        .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
            request_id: request.request_id,
        }))
        .await;
    jjfsd.root = request.root_tree_id.clone();
    request
}

/// Answers the two checkouts of a snapshot whose writes went into an `@`
/// with another tree than the writes' (merged into a moved `@`, or gone
/// elsewhere): the one that retires the snapshot's entries at
/// `snapshot_gen`, keeping later writes on top of the tree they were made
/// on, then the strict one of `@`'s tree. Returns both.
async fn answer_retire_and_follow(
    jjfsd: &mut ScriptedJjfsd,
    snapshot_gen: u64,
) -> (v1alpha::CheckoutRequest, v1alpha::CheckoutRequest) {
    let retire = answer_checkout(jjfsd).await;
    assert_eq!(retire.keep_entries_after_gen, Some(snapshot_gen));
    let follow = answer_checkout(jjfsd).await;
    assert_eq!(
        follow.keep_entries_after_gen, None,
        "later writes must not land on top of another commit's tree"
    );
    (retire, follow)
}

/// No changed entries: no commit, no operation, no checkout.
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_without_changes_writes_nothing() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let before = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 3, vec![]).await;
    let repo = snapshot.await.unwrap();
    assert_eq!(repo.op_id(), &before);
    assert_eq!(harness.repo().op_id(), &before);
    jjfsd.expect_no_request().await;
}

/// The changed entries become one commit, in one "snapshot working copy"
/// operation, and the new tree is checked out on jjfsd, retiring what the
/// snapshot saw.
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_writes_one_commit() {
    let harness = Harness::new().await;
    let old = harness.set_wc_files(&[
        ("kept", Content::File(b"kept\n")),
        ("gone", Content::File(b"gone\n")),
        ("dir/gone-too", Content::File(b"gone\n")),
    ]);
    let before = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let new_file = jjfsd.write_file(b"new\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(
        &mut jjfsd,
        7,
        vec![
            changed("gone", Kind::Deleted(Default::default())),
            changed("dir", Kind::Deleted(Default::default())),
            changed(
                "new",
                Kind::File(v1alpha::changed_entry::File {
                    file_id: new_file.clone(),
                    executable: true,
                }),
            ),
            changed(
                "link",
                Kind::Symlink(v1alpha::changed_entry::Symlink {
                    target: "new".to_owned(),
                }),
            ),
        ],
    )
    .await;
    let checkout = answer_checkout(&mut jjfsd).await;
    let repo = snapshot.await.unwrap();

    let operation = repo.operation();
    assert_eq!(operation.metadata().description, "snapshot working copy");
    assert!(operation.metadata().is_snapshot);
    assert_eq!(operation.parent_ids(), [before]);
    assert_eq!(harness.repo().op_id(), repo.op_id(), "published");

    let wc = harness.wc_commit();
    assert_eq!(wc.change_id(), old.change_id(), "@ was rewritten");
    assert_eq!(
        checkout,
        v1alpha::CheckoutRequest {
            request_id: checkout.request_id,
            workspace: Some(harness.workspace.clone()),
            root_tree_id: wc.tree().tree_ids().as_resolved().unwrap().to_bytes(),
            keep_entries_after_gen: Some(7),
            keep_paths: vec![],
        }
    );
    assert!(matches!(
        wc_value(&harness, "kept"),
        Some(TreeValue::File { .. })
    ));
    assert_eq!(wc_value(&harness, "gone"), None);
    assert_eq!(wc_value(&harness, "dir/gone-too"), None);
    let Some(TreeValue::File { id, executable, .. }) = wc_value(&harness, "new") else {
        panic!("new is not a file");
    };
    assert_eq!(id.to_bytes(), new_file);
    assert!(executable);
    assert!(matches!(
        wc_value(&harness, "link"),
        Some(TreeValue::Symlink(_))
    ));

    // The next snapshot starts from the new tree.
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 8, vec![]).await;
    assert_eq!(snapshot.await.unwrap().op_id(), repo.op_id());
}

/// Entries apply in order: a moved subtree, entries below it, a file that
/// becomes a directory, and a directory that becomes a file.
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_applies_entries_in_order() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[
        ("src/a", Content::File(b"a\n")),
        ("src/b", Content::File(b"b\n")),
        ("was-file", Content::File(b"file\n")),
        ("was-dir/x", Content::File(b"x\n")),
    ]);
    let src_tree = harness
        .wc_commit()
        .tree()
        .path_value(RepoPath::from_internal_string("src").unwrap())
        .block_on()
        .unwrap()
        .into_resolved()
        .unwrap();
    let Some(TreeValue::Tree(src_tree)) = src_tree else {
        panic!("src is not a tree");
    };
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let changed_b = jjfsd.write_file(b"b changed\n").await;
    let file = jjfsd.write_file(b"now a file\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(
        &mut jjfsd,
        1,
        vec![
            // `mv src dst`, then a write to dst/b.
            changed("src", Kind::Deleted(Default::default())),
            changed(
                "dst",
                Kind::Tree(v1alpha::TreeRef {
                    tree_id: src_tree.to_bytes(),
                }),
            ),
            changed(
                "dst/b",
                Kind::File(v1alpha::changed_entry::File {
                    file_id: changed_b.clone(),
                    executable: false,
                }),
            ),
            // A file replaced by a directory.
            changed("was-file", Kind::Deleted(Default::default())),
            changed(
                "was-file/inner",
                Kind::File(v1alpha::changed_entry::File {
                    file_id: file.clone(),
                    executable: false,
                }),
            ),
            // A directory replaced by a file.
            changed(
                "was-dir",
                Kind::File(v1alpha::changed_entry::File {
                    file_id: file.clone(),
                    executable: false,
                }),
            ),
        ],
    )
    .await;
    answer_checkout(&mut jjfsd).await;
    snapshot.await.unwrap();
    let paths: Vec<String> = harness.wc_files();
    assert_eq!(paths, ["dst/a", "dst/b", "was-dir", "was-file/inner"]);
    let Some(TreeValue::File { id, .. }) = wc_value(&harness, "dst/b") else {
        panic!("dst/b is not a file");
    };
    assert_eq!(id.to_bytes(), changed_b);
}

/// A conflicted working copy is served flattened; a snapshot keeps the
/// conflicts of the files it doesn't touch.
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_keeps_untouched_conflicts() {
    let harness = Harness::new().await;
    harness.set_conflicted_wc();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let new_file = jjfsd.write_file(b"new\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(
        &mut jjfsd,
        1,
        vec![changed(
            "new",
            Kind::File(v1alpha::changed_entry::File {
                file_id: new_file,
                executable: false,
            }),
        )],
    )
    .await;
    let checkout = answer_checkout(&mut jjfsd).await;
    snapshot.await.unwrap();
    let tree = harness.wc_commit().tree();
    assert!(tree.has_conflict(), "the untouched conflict stays");
    assert!(wc_value(&harness, "new").is_some());
    // jjfsd gets the flattened tree.
    assert_eq!(
        checkout.root_tree_id,
        crate::vfs::flatten::flatten(&tree)
            .block_on()
            .unwrap()
            .to_bytes()
    );
}

/// A snapshot whose writes are on a tree jj-daemon doesn't know (neither
/// the working copy's nor `@`'s at head) can't be recorded: it fails with an
/// error that names the problem and the paths, and jjfsd isn't asked to
/// retire anything, so the next snapshot reports the writes again. Once the
/// base is known, they are recorded.
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_with_an_unknown_base_keeps_the_writes() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let before = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let known_root = jjfsd.root.clone();
    let file = jjfsd.write_file(b"b\n").await;
    let entry = changed(
        "b",
        Kind::File(v1alpha::changed_entry::File {
            file_id: file,
            executable: false,
        }),
    );
    jjfsd.root = missing_tree_id(&harness);
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry.clone()]).await;
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, "VFS_UNKNOWN_BASE", "{err:?}");
    assert!(err.message.contains("unknown tree"), "{err:?}");
    assert!(err.message.contains('b'), "{err:?}");
    assert!(err.message.contains("safe"), "{err:?}");
    assert!(!err.message.to_lowercase().contains("restart"), "{err:?}");
    // It says what to do about it.
    assert!(
        err.hints.iter().any(|hint| hint.contains("copy")),
        "{err:?}"
    );
    assert_eq!(harness.repo().op_id(), &before);
    assert_eq!(pending_root(&harness), None);
    jjfsd.expect_no_request().await;

    // The writes are still jjfsd's to report; on a known base, they are
    // recorded.
    jjfsd.root = known_root;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 2, vec![entry]).await;
    answer_checkout(&mut jjfsd).await;
    snapshot.await.unwrap();
    assert_eq!(harness.wc_files(), ["a", "b"]);
}

/// A mount can still show the tree that an older jj-daemon flattened, which
/// showed one side of a conflict that is not between files, or nothing. The
/// writes made there are judged by what the mount showed, not by what
/// jj-daemon would show now: no side of the conflict is lost, and neither is
/// a write.
#[tokio::test(flavor = "multi_thread")]
async fn test_writes_on_a_tree_flattened_by_an_older_daemon_keep_the_conflict() {
    use jj_lib::merge::Merge;
    use jj_lib::merged_tree::MergedTree;

    use crate::vfs::testutil::write_tree;
    // What the right side has at `p/d`, what the older jj-daemon showed
    // there, and what is written.
    let right_file = ("p/d", Content::File(b"right\n"));
    let right_dir = ("p/d/right", Content::File(b"right\n"));
    for (right, shown, path) in [
        (right_dir, None, "p/d/new"),
        (right_dir, None, "p/d/left"),
        (right_dir, None, "p/d"),
        (right_dir, None, "p/k"),
        (right_file, Some(right_file), "p/d"),
        (right_file, Some(right_file), "p/k"),
    ] {
        let harness = Harness::new().await;
        let store = harness.repo().store().clone();
        let kept = ("p/k", Content::File(b"k\n"));
        let tree = |entry| write_tree(&store, &[kept, entry]);
        harness.set_wc_tree(
            MergedTree::merge(Merge::from_vec(vec![
                (
                    tree(("p/d/left", Content::File(b"left\n"))),
                    "left".to_owned(),
                ),
                (tree(("p/d", Content::File(b"base\n"))), "base".to_owned()),
                (tree(right), "right".to_owned()),
            ]))
            .block_on()
            .unwrap(),
        );
        let before = harness.wc_commit().tree();
        let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
        let old_root = match shown {
            Some(entry) => tree(entry),
            None => write_tree(&store, &[kept]),
        };
        jjfsd.root = root_of(&old_root);
        assert_ne!(jjfsd.root, root_of(&before));
        let entry = written(&mut jjfsd, path, b"written\n").await;
        let snapshot = harness.snapshot_reporting();
        answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
        let (result, checkout) = answer_checkouts_until(&mut jjfsd, snapshot).await;
        result.unwrap();
        let after = harness.wc_commit().tree();
        assert!(after.has_conflict(), "{path}");
        assert_eq!(checkout.root_tree_id, root_of(&after), "{path}");
        let at = |tree: &MergedTree, path: &str| {
            let path = RepoPath::from_internal_string(path).unwrap();
            tree.path_value(path).block_on().unwrap()
        };
        let conflict = at(&after, "p/d");
        if path == "p/k" {
            assert_eq!(conflict, at(&before, "p/d"));
            assert_eq!(served_text(&after, "p/k"), "written\n");
            continue;
        }
        // The sides are all there, but for the one that was written over.
        for side in at(&before, "p/d").adds().flatten() {
            let written_over = path == "p/d" && matches!(side, TreeValue::File { .. });
            assert_eq!(
                conflict.adds().flatten().any(|kept| kept == side),
                !written_over,
                "{path}: {side:?} in {conflict:?}"
            );
        }
        assert_eq!(
            conflict.adds().flatten().count(),
            at(&before, "p/d").adds().flatten().count() + usize::from(shown.is_none()),
            "{path}: the write is a side: {conflict:?}"
        );
    }
}

/// A tree id of the store's length that names no tree in the store.
fn missing_tree_id(harness: &Harness) -> Vec<u8> {
    let length = harness.repo().store().empty_tree_id().as_bytes().len();
    vec![0x5a; length]
}

/// Answers every `CheckoutRequest` until `snapshot` ends; returns its
/// result and the last checkout, which there must be.
async fn answer_checkouts_until<T>(
    jjfsd: &mut ScriptedJjfsd,
    snapshot: impl std::future::Future<Output = T>,
) -> (T, v1alpha::CheckoutRequest) {
    let mut snapshot = std::pin::pin!(snapshot);
    let mut last = None;
    loop {
        tokio::select! {
            result = &mut snapshot => break (result, last.expect("no checkout")),
            request = jjfsd.next_request() => {
                let ToJjfsd::CheckoutRequest(request) = request else {
                    panic!("expected a checkout request");
                };
                jjfsd
                    .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
                        request_id: request.request_id,
                    }))
                    .await;
                jjfsd.root = request.root_tree_id.clone();
                last = Some(request);
            }
        }
    }
}

/// The mount's writes are on a third tree, neither the working copy's nor
/// `@`'s, but one the store has (here an older version of `@`): jj-daemon
/// applies them to that tree and merges them into `@` three ways, with that
/// tree as the base, and says so. The mount then serves `@`, and jjfsd
/// retires the writes.
async fn writes_on_a_stored_unknown_base_are_merged_into_at(harness: &Harness) {
    harness.set_wc_files(&[
        ("a", Content::File(b"a\n")),
        ("f", Content::File(b"f\n")),
        ("old", Content::File(b"old\n")),
    ]);
    let mut jjfsd = ScriptedJjfsd::attach(harness).await;
    let older = jjfsd.root.clone();
    // `@` moves on (`a` changes, `c` and `x` are new), and jj-daemon checks
    // it out, but the mount stays on the older tree (as if jjfsd's
    // checkout went to another jjfsd, or jj-daemon's state was reset).
    let store = harness.repo().store().clone();
    harness.set_wc_tree(crate::vfs::testutil::write_tree(
        &store,
        &[
            ("a", Content::File(b"a, changed in @\n")),
            ("c", Content::File(b"c\n")),
            ("f", Content::File(b"f\n")),
            ("old", Content::File(b"old\n")),
            ("x", Content::File(b"x\n")),
        ],
    ));
    jjfsd.root = older;
    let entries = vec![
        written(&mut jjfsd, "b", b"b\n").await,
        written(&mut jjfsd, "f", b"f, written in the mount\n").await,
        changed("old", Kind::Deleted(Default::default())),
    ];
    let snapshot = harness.snapshot_reporting();
    answer_snapshot(&mut jjfsd, 4, entries).await;
    let (result, checkout) = answer_checkouts_until(&mut jjfsd, snapshot).await;
    let (repo, notices) = result.unwrap();

    assert_eq!(harness.wc_files(), ["a", "b", "c", "f", "x"]);
    let tree = harness.wc_commit().tree();
    assert!(!tree.has_conflict());
    assert_eq!(served_text(&tree, "a"), "a, changed in @\n");
    assert_eq!(served_text(&tree, "b"), "b\n");
    assert_eq!(served_text(&tree, "f"), "f, written in the mount\n");
    assert_eq!(
        repo.operation().metadata().description,
        "snapshot working copy"
    );
    assert_eq!(harness.repo().op_id(), repo.op_id(), "published");
    let notice = notices
        .iter()
        .find(|notice| notice.contains("merged into @"))
        .unwrap_or_else(|| panic!("no notice: {notices:?}"));
    assert!(notice.starts_with("Warning: "), "{notice}");
    assert!(notice.contains("hadn't checked out"), "{notice}");
    assert!(notice.contains('b'), "{notice}");
    assert!(!notice.contains("conflicts"), "{notice}");
    // The mount ends on `@`: the last checkout is of `@`'s root.
    assert_eq!(checkout.root_tree_id, root_of(&tree));
    until_recorded_at_head(harness).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_writes_on_a_stored_unknown_base_are_merged_into_at() {
    writes_on_a_stored_unknown_base_are_merged_into_at(&Harness::new().await).await;
}

/// The same, in jj-server: the snapshot also moves the workspace's record.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_writes_on_a_stored_unknown_base_are_merged_into_at() {
    let harness = Harness::new_server().await;
    let record = harness.record_operation();
    writes_on_a_stored_unknown_base_are_merged_into_at(&harness).await;
    assert_ne!(harness.record_operation(), record, "the record moved");
    assert_eq!(
        harness.record_operation(),
        harness.repo().op_id().as_bytes()
    );
}

/// Writes on a third tree in the store that conflict with `@`'s changes:
/// the merge records a jj conflict in `@`, which the mount serves with
/// markers, and the notice says so. Nothing fails.
#[tokio::test(flavor = "multi_thread")]
async fn test_writes_on_a_stored_unknown_base_conflicting_with_at_give_a_conflict() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("f", Content::File(b"base\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let older = jjfsd.root.clone();
    let store = harness.repo().store().clone();
    harness.set_wc_tree(crate::vfs::testutil::write_tree(
        &store,
        &[("f", Content::File(b"from @\n"))],
    ));
    jjfsd.root = older;
    let entry = written(&mut jjfsd, "f", b"from the mount\n").await;
    let snapshot = harness.snapshot_reporting();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    let (result, checkout) = answer_checkouts_until(&mut jjfsd, snapshot).await;
    let (_, notices) = result.unwrap();

    let tree = harness.wc_commit().tree();
    assert!(tree.has_conflict(), "f is a conflict");
    assert_eq!(checkout.root_tree_id, root_of(&tree));
    let served = served_text(&tree, "f");
    assert!(served.contains("from @"), "{served}");
    assert!(served.contains("from the mount"), "{served}");
    assert!(served.contains("<<<<<<<"), "{served}");
    let notice = notices
        .iter()
        .find(|notice| notice.contains("merged into @"))
        .unwrap_or_else(|| panic!("no notice: {notices:?}"));
    assert!(notice.contains("@ now has conflicts"), "{notice}");
    until_recorded_at_head(&harness).await;
}

/// The mount's writes are on a tree the store doesn't have, so jj-daemon
/// can't tell what they change: the snapshot fails with `VFS_UNKNOWN_BASE`
/// and a hint, and nothing is retired. Following the hint records them:
/// copy the files out, restart jjfsd (which starts on `@`, without the old
/// writes), and copy them back, which makes them writes on `@`.
async fn writes_on_a_missing_base_are_recorded_by_following_the_hint(harness: &Harness) {
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let before = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(harness).await;
    let entry = written(&mut jjfsd, "b", b"b\n").await;
    jjfsd.root = missing_tree_id(harness);
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry.clone()]).await;
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, "VFS_UNKNOWN_BASE", "{err:?}");
    assert!(err.message.contains('b'), "{err:?}");
    let hint = err.hints.join("\n");
    assert!(hint.contains("copy"), "{hint}");
    assert!(hint.contains("start it again"), "{hint}");
    assert!(!hint.contains("jj status"), "{hint}");
    assert_eq!(harness.repo().op_id(), &before);
    assert_eq!(pending_root(harness), None);
    jjfsd.expect_no_request().await;

    // Without a restart, jjfsd reports the same writes on the same base,
    // and the snapshot fails the same way.
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 2, vec![entry]).await;
    assert_eq!(snapshot.await.unwrap_err().reason, "VFS_UNKNOWN_BASE");

    // The hint's steps: the files are copied out of the mount, and jjfsd
    // restarts. A new jjfsd starts on the root `ListWorkspaces` gives, `@`'s
    // tree, with none of the old writes.
    drop(jjfsd);
    let mut jjfsd = ScriptedJjfsd::attach(harness).await;
    assert_eq!(jjfsd.root, root_of(&harness.wc_commit().tree()));
    // Copied back, the files are writes on `@`, and are recorded.
    let entry = written(&mut jjfsd, "b", b"b\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    answer_checkout(&mut jjfsd).await;
    snapshot.await.unwrap();
    assert_eq!(harness.wc_files(), ["a", "b"]);
    assert_eq!(served_text(&harness.wc_commit().tree(), "b"), "b\n");
    until_recorded_at_head(harness).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_writes_on_a_missing_base_are_recorded_by_following_the_hint() {
    writes_on_a_missing_base_are_recorded_by_following_the_hint(&Harness::new().await).await;
}

/// The same, in jj-server, whose store reports a missing tree its own way.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_writes_on_a_missing_base_are_recorded_by_following_the_hint() {
    let harness = Harness::new_server().await;
    writes_on_a_missing_base_are_recorded_by_following_the_hint(&harness).await;
    assert_eq!(
        harness.record_operation(),
        harness.repo().op_id().as_bytes()
    );
}

/// A changed entry with an id of the wrong length is refused, naming its
/// path, and nothing is written; the workspace takes the next snapshot.
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_refuses_a_bad_file_id() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let before = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let file = jjfsd.write_file(b"b\n").await;
    let mut bad = file.clone();
    bad.pop();
    let snapshot = harness.snapshot();
    answer_snapshot(
        &mut jjfsd,
        1,
        vec![changed(
            "dir/b",
            Kind::File(v1alpha::changed_entry::File {
                file_id: bad,
                executable: false,
            }),
        )],
    )
    .await;
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.code, Code::InvalidArgument, "{err:?}");
    assert_eq!(err.reason, "VFS_INVALID_SNAPSHOT", "{err:?}");
    assert!(err.message.contains("dir/b"), "{err:?}");
    // Not the user's to fix.
    assert_eq!(
        err.hints,
        ["jjfsd sent an invalid snapshot entry; this is a bug in jjfsd"],
        "{err:?}"
    );
    assert_eq!(harness.repo().op_id(), &before);
    jjfsd.expect_no_request().await;

    let snapshot = harness.snapshot();
    answer_snapshot(
        &mut jjfsd,
        2,
        vec![changed(
            "dir/b",
            Kind::File(v1alpha::changed_entry::File {
                file_id: file,
                executable: false,
            }),
        )],
    )
    .await;
    answer_checkout(&mut jjfsd).await;
    snapshot.await.unwrap();
    assert_eq!(harness.wc_files(), ["a", "dir/b"]);
}

/// A snapshot with a file in a `.git` directory is refused as a whole and
/// checks nothing out, so jjfsd retires none of its entries: they are all
/// reported again by the next snapshot.
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_refuses_a_git_directory() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let before = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let file = jjfsd.write_file(b"b\n").await;
    let entries = vec![
        changed(
            "b",
            Kind::File(v1alpha::changed_entry::File {
                file_id: file.clone(),
                executable: false,
            }),
        ),
        changed(
            "clone/.git/HEAD",
            Kind::File(v1alpha::changed_entry::File {
                file_id: file,
                executable: false,
            }),
        ),
    ];
    for snapshot_gen in [1, 2] {
        let snapshot = harness.snapshot();
        answer_snapshot(&mut jjfsd, snapshot_gen, entries.clone()).await;
        let err = snapshot.await.unwrap_err();
        assert_eq!(err.code, Code::InvalidArgument, "{err:?}");
        assert_eq!(err.reason, "VFS_INVALID_SNAPSHOT", "{err:?}");
        assert!(err.message.contains("clone/.git/HEAD"), "{err:?}");
        assert!(err.message.contains("move it out of the mount"), "{err:?}");
        assert_eq!(err.hints.len(), 1, "{err:?}");
        // The hint names the `.git` directory, not the file below it.
        assert!(err.hints[0].contains("`clone/.git`"), "{err:?}");
        assert!(err.hints[0].contains("remove or rename"), "{err:?}");
        jjfsd.expect_no_request().await;
        assert_eq!(harness.repo().op_id(), &before);
        assert_eq!(wc_value(&harness, "b"), None);
    }
}

/// A snapshot that would remove a path which nothing in the mount removed
/// is refused, names the path and records nothing. The mount keeps the
/// writes, and once the one in question is gone, the others are recorded.
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_refuses_to_remove_what_the_mount_did_not() {
    let harness = Harness::new_git().await;
    let store = harness.repo().store().clone();
    let mut builder = jj_lib::merged_tree_builder::MergedTreeBuilder::new(
        crate::vfs::testutil::write_tree(&store, &[("a", Content::File(b"a\n"))]),
    );
    let submodule = RepoPath::from_internal_string("module").unwrap();
    let id = jj_lib::backend::CommitId::new(vec![1; 20]);
    builder.set_or_remove(submodule.to_owned(), Some(TreeValue::GitSubmodule(id)));
    harness.set_wc_tree(builder.write_tree().block_on().unwrap());
    let before = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let b = written(&mut jjfsd, "b", b"b\n").await;
    let below = written(&mut jjfsd, "module/n", b"n\n").await;

    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![b.clone(), below]).await;
    // A snapshot that is not refused asks for a checkout and waits for the
    // answer: fail on the request instead of waiting too.
    jjfsd.expect_no_request().await;
    let err = tokio::time::timeout(std::time::Duration::from_secs(20), snapshot)
        .await
        .expect("the snapshot was neither refused nor finished")
        .unwrap_err();
    assert_eq!(err.reason, "VFS_INVALID_SNAPSHOT", "{err:?}");
    assert!(err.message.contains("\"module\""), "{err:?}");
    assert!(err.hints[0].contains("safe in the mount"), "{err:?}");
    assert!(err.hints[0].contains("module/n"), "{err:?}");
    assert_eq!(harness.repo().op_id(), &before);

    let gone = changed("module/n", Kind::Deleted(Default::default()));
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 2, vec![b, gone]).await;
    answer_checkout(&mut jjfsd).await;
    snapshot.await.unwrap();
    assert!(wc_value(&harness, "b").is_some());
    assert!(matches!(
        wc_value(&harness, "module"),
        Some(TreeValue::GitSubmodule(_))
    ));
}

/// Once the user deletes the `.git` directory that a snapshot refused,
/// jjfsd reports the deletion, and the next snapshot records the other
/// writes.
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_after_deleting_a_refused_git_directory() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let file = jjfsd.write_file(b"b\n").await;
    let b = changed(
        "b",
        Kind::File(v1alpha::changed_entry::File {
            file_id: file.clone(),
            executable: false,
        }),
    );
    let snapshot = harness.snapshot();
    answer_snapshot(
        &mut jjfsd,
        1,
        vec![
            b.clone(),
            changed(
                "clone/.git/HEAD",
                Kind::File(v1alpha::changed_entry::File {
                    file_id: file,
                    executable: false,
                }),
            ),
        ],
    )
    .await;
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, "VFS_INVALID_SNAPSHOT", "{err:?}");

    // The user deletes `clone/.git`: jjfsd reports the deletion in place of
    // the file below it.
    let snapshot = harness.snapshot();
    answer_snapshot(
        &mut jjfsd,
        2,
        vec![
            b,
            changed("clone/.git", Kind::Deleted(Default::default())),
            changed("clone", Kind::Deleted(Default::default())),
        ],
    )
    .await;
    answer_checkout(&mut jjfsd).await;
    snapshot.await.unwrap();
    assert_eq!(harness.wc_files(), ["a", "b"]);
}

/// If jjfsd fails the checkout, the snapshot's operation stays unpublished.
#[tokio::test(flavor = "multi_thread")]
async fn test_failed_checkout_publishes_nothing() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let before = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let snapshot = harness.snapshot();
    answer_snapshot(
        &mut jjfsd,
        1,
        vec![changed("a", Kind::Deleted(Default::default()))],
    )
    .await;
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    jjfsd
        .send(FromJjfsd::Error(v1alpha::ControlError {
            request_id: request.request_id,
            code: v1alpha::ControlErrorCode::Internal.into(),
            message: "disk full".to_owned(),
        }))
        .await;
    let err = snapshot.await.unwrap_err();
    assert!(err.message.contains("disk full"), "{err:?}");
    assert_eq!(harness.repo().op_id(), &before);
    assert!(wc_value(&harness, "a").is_some());
}

/// Without an attached jjfsd, or when it fails, a snapshot fails.
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_needs_jjfsd() {
    let harness = Harness::new().await;
    let err = harness.snapshot().await.unwrap_err();
    assert_eq!(err.reason, "VFS_NOT_ATTACHED", "{err:?}");

    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let snapshot = harness.snapshot();
    let ToJjfsd::SnapshotRequest(request) = jjfsd.next_request().await else {
        panic!("expected a snapshot request");
    };
    jjfsd
        .send(FromJjfsd::Error(v1alpha::ControlError {
            request_id: request.request_id,
            code: v1alpha::ControlErrorCode::Internal.into(),
            message: "upload failed".to_owned(),
        }))
        .await;
    let err = snapshot.await.unwrap_err();
    assert!(err.message.contains("upload failed"), "{err:?}");

    // A broken stream fails the request in flight.
    let snapshot = harness.snapshot();
    let ToJjfsd::SnapshotRequest(_) = jjfsd.next_request().await else {
        panic!("expected a snapshot request");
    };
    drop(jjfsd);
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.code, tonic::Code::Unavailable, "{err:?}");
}

/// A second attach replaces the first: requests go to the newest stream.
#[tokio::test(flavor = "multi_thread")]
async fn test_reattach_replaces_the_stream() {
    let harness = Harness::new().await;
    let mut first = ScriptedJjfsd::attach(&harness).await;
    let mut second = ScriptedJjfsd::attach(&harness).await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut second, 1, vec![]).await;
    snapshot.await.unwrap();
    first.expect_no_request().await;
}

/// The first message must attach to a workspace this jj-daemon serves.
#[tokio::test(flavor = "multi_thread")]
async fn test_attach_errors() {
    let harness = Harness::new().await;
    let status = ScriptedJjfsd::try_open(
        &harness,
        FromJjfsd::WorkspaceDirty(v1alpha::WorkspaceDirty {
            workspace: Some(harness.workspace.clone()),
            stopping: false,
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument, "{status:?}");
    let status = ScriptedJjfsd::try_open(
        &harness,
        FromJjfsd::Attach(v1alpha::ControlAttach {
            workspace: Some(v1alpha::WorkspaceRef {
                repository_id: "repo-1".to_owned(),
                workspace_name: "other".to_owned(),
            }),
            root_tree_id: vec![1],
            instance_id: String::new(),
            capabilities: vec![],
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
}

/// The working copy's state survives a reload of the workspace.
#[tokio::test(flavor = "multi_thread")]
async fn test_working_copy_state_survives_reload() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let snapshot = harness.snapshot();
    answer_snapshot(
        &mut jjfsd,
        1,
        vec![changed("a", Kind::Deleted(Default::default()))],
    )
    .await;
    answer_checkout(&mut jjfsd).await;
    let repo = snapshot.await.unwrap();
    let workspace = harness.load_backing_workspace();
    assert_eq!(workspace.working_copy().name(), "jj_vfs");
    assert_eq!(workspace.working_copy().operation_id(), repo.op_id());
    assert_eq!(
        workspace.working_copy().tree().unwrap().tree_ids(),
        harness.wc_commit().tree().tree_ids()
    );
    assert_eq!(workspace.workspace_name().as_str(), "default");
}

/// jj-daemon stops while a jjfsd is attached: it snapshots the workspace,
/// then ends the `Control` stream.
#[tokio::test(flavor = "multi_thread")]
async fn test_serve_stops_with_jjfsd_attached() {
    let harness = Harness::new().await;
    let socket = harness.socket.with_file_name("serve").join("daemon.sock");
    let registry_path = harness.daemon().registry_path.clone();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(crate::serve(
        socket.clone(),
        registry_path.clone(),
        Some(registry_path.with_file_name("serve-transactions")),
        async {
            stopped.await.ok();
        },
    ));
    for _ in 0..1000 {
        if socket.exists() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let channel = crate::vfs::testutil::connect(&socket).await;
    let mut client = jjfsd_proto::v1alpha::vfs_control_client::VfsControlClient::new(channel);
    let (outbound, rx) = tokio::sync::mpsc::channel(1);
    outbound
        .send(v1alpha::ControlFromJjfsd {
            msg: Some(FromJjfsd::Attach(v1alpha::ControlAttach {
                workspace: Some(harness.workspace.clone()),
                root_tree_id: ScriptedJjfsd::listed_root(&harness).await,
                instance_id: String::new(),
                capabilities: vec![],
            })),
        })
        .await
        .unwrap();
    let root = ScriptedJjfsd::listed_root(&harness).await;
    let mut inbound = client
        .control(tokio_stream::wrappers::ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();
    // The reply to the attach: the Settings come before anything else.
    let settings = inbound
        .message()
        .await
        .unwrap()
        .expect("the stream ended before the Settings");
    assert!(
        matches!(settings.msg, Some(ToJjfsd::Settings(_))),
        "expected the Settings first, got {settings:?}"
    );
    stop.send(()).unwrap();
    // Before the stream ends, a final snapshot records jjfsd's writes.
    let request = tokio::time::timeout(std::time::Duration::from_secs(20), inbound.message())
        .await
        .expect("no final snapshot request")
        .unwrap()
        .expect("the stream ended without a final snapshot");
    let Some(ToJjfsd::SnapshotRequest(request)) = request.msg else {
        panic!("expected a snapshot request, got {request:?}");
    };
    outbound
        .send(v1alpha::ControlFromJjfsd {
            msg: Some(FromJjfsd::SnapshotResult(v1alpha::SnapshotResult {
                request_id: request.request_id,
                snapshot_gen: 1,
                entries: vec![],
                base_root_tree_id: root,
            })),
        })
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(20), server)
        .await
        .expect("jj-daemon waited for jjfsd's stream")
        .unwrap()
        .unwrap();
    let ended = tokio::time::timeout(std::time::Duration::from_secs(5), inbound.message())
        .await
        .expect("the stream didn't end");
    assert!(matches!(ended, Ok(None) | Err(_)), "{ended:?}");
    drop(outbound);
}

type SnapshotResult = Result<std::sync::Arc<jj_lib::repo::ReadonlyRepo>, crate::error::DaemonError>;

/// Snapshots a change to `a` and waits for jj-daemon's checkout request,
/// which the test then "applies" without answering. Returns the pending
/// snapshot and the request.
async fn snapshot_until_checkout(
    harness: &Harness,
    jjfsd: &mut ScriptedJjfsd,
) -> (
    impl Future<Output = SnapshotResult> + use<>,
    v1alpha::CheckoutRequest,
) {
    let snapshot = harness.snapshot();
    answer_snapshot(
        jjfsd,
        1,
        vec![changed("a", Kind::Deleted(Default::default()))],
    )
    .await;
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    (snapshot, request)
}

/// The pending checkout recorded in the backing workspace's VFS state.
fn pending_root(harness: &Harness) -> Option<Vec<u8>> {
    let workspace = harness.load_backing_workspace();
    workspace
        .working_copy()
        .downcast_ref::<crate::vfs::working_copy::VfsWorkingCopy>()
        .unwrap()
        .pending()
        .map(|pending| pending.root.clone())
}

/// jjfsd applies the checkout, but the stream breaks before `CheckoutDone`.
/// When jjfsd attaches again with the new tree, jj-daemon publishes the
/// snapshot instead of reverting jjfsd's files.
#[tokio::test(flavor = "multi_thread")]
async fn test_checkout_applied_but_answer_lost_is_published_on_reattach() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let before = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let (snapshot, request) = snapshot_until_checkout(&harness, &mut jjfsd).await;
    drop(jjfsd);
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, "VFS_CHECKOUT_UNCERTAIN", "{err:?}");
    assert_eq!(harness.repo().op_id(), &before, "not published yet");
    assert_eq!(pending_root(&harness), Some(request.root_tree_id.clone()));

    let mut jjfsd = ScriptedJjfsd::try_attach_at(&harness, request.root_tree_id.clone())
        .await
        .unwrap();
    let repo = harness.repo();
    assert_eq!(
        repo.operation().metadata().description,
        "snapshot working copy"
    );
    assert_eq!(wc_value(&harness, "a"), None);
    assert_eq!(pending_root(&harness), None);
    assert_eq!(
        harness
            .load_backing_workspace()
            .working_copy()
            .operation_id(),
        repo.op_id()
    );
    assert_eq!(
        ScriptedJjfsd::listed_root(&harness).await,
        request.root_tree_id
    );
    // The next snapshot starts from the new tree: nothing is reverted.
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 2, vec![]).await;
    assert_eq!(snapshot.await.unwrap().op_id(), repo.op_id());
    jjfsd.expect_no_request().await;
}

/// jjfsd applies the checkout but doesn't answer in time: jj-daemon drops
/// the stream, and the re-attach publishes the snapshot.
#[tokio::test(flavor = "multi_thread")]
async fn test_checkout_timeout_ends_the_stream() {
    let harness = Harness::new().await;
    harness
        .daemon()
        .vfs
        .sessions
        .set_checkout_timeout(std::time::Duration::from_millis(300));
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let (snapshot, request) = snapshot_until_checkout(&harness, &mut jjfsd).await;
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, "VFS_CHECKOUT_UNCERTAIN", "{err:?}");
    assert!(jjfsd.stream_ended().await, "jj-daemon kept the stream");
    let err = harness.snapshot().await.unwrap_err();
    assert_eq!(err.reason, "VFS_NOT_ATTACHED", "{err:?}");

    let _jjfsd = ScriptedJjfsd::try_attach_at(&harness, request.root_tree_id.clone())
        .await
        .unwrap();
    assert_eq!(
        harness.repo().operation().metadata().description,
        "snapshot working copy"
    );
    assert_eq!(wc_value(&harness, "a"), None);
    assert_eq!(pending_root(&harness), None);
}

/// The checkout wasn't applied: the same jjfsd attaches again with the old
/// tree, still holding the snapshot's write. The record is kept for the
/// snapshot that follows the attach, which records the write once.
#[tokio::test(flavor = "multi_thread")]
async fn test_reattach_with_the_old_root_keeps_the_pending_checkout() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let before = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let old_root = jjfsd.root.clone();
    let (snapshot, _request) = snapshot_until_checkout(&harness, &mut jjfsd).await;
    drop(jjfsd);
    snapshot.await.unwrap_err();

    let mut jjfsd = ScriptedJjfsd::try_attach_at(&harness, old_root)
        .await
        .unwrap();
    assert_eq!(harness.repo().op_id(), &before);
    assert!(
        pending_root(&harness).is_some(),
        "the record is kept for the next snapshot"
    );
    assert!(wc_value(&harness, "a").is_some());
    // The change is snapshotted again.
    let result = snapshot_reporting_entries_once(
        &harness,
        &mut jjfsd,
        vec![changed("a", Kind::Deleted(Default::default()))],
    )
    .await;
    assert!(result.is_ok(), "{:?}", result.err());
    assert_eq!(wc_value(&harness, "a"), None);
    until_recorded_at_head(&harness).await;
    assert_eq!(jjfsd.root, root_of(&harness.wc_commit().tree()));
}

/// The operation of the backing workspace's pending checkout, if any.
fn pending_operation(harness: &Harness) -> Option<jj_lib::op_store::OperationId> {
    let workspace = harness.load_backing_workspace();
    workspace
        .working_copy()
        .downcast_ref::<crate::vfs::working_copy::VfsWorkingCopy>()
        .unwrap()
        .pending()
        .and_then(|pending| pending.operation_id.clone())
}

/// A background snapshot O on tree T0 deletes `a` and writes `b.txt` = v1
/// (and, with `temp`, creates `b.txt.swp`), sent by the jjfsd process
/// `first` (an instance id, empty for a jjfsd that sends none); its checkout
/// answer is lost, and the jjfsd process `second` attaches again still
/// serving T0 (it didn't apply the checkout). Returns jjfsd, attached
/// again, and O.
///
/// The attach keeps O's pending record, unpublished, for the snapshot that
/// follows, which tells whether jjfsd still holds O's writes; unless the
/// instance ids differ, which tells that it doesn't, and O is merged at
/// once.
async fn lose_checkout_and_reattach_as(
    harness: &Harness,
    first: &str,
    second: &str,
    temp: bool,
) -> (ScriptedJjfsd, jj_lib::op_store::OperationId) {
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let before = harness.repo().op_id().clone();
    let old_root = ScriptedJjfsd::listed_root(harness).await;
    let mut jjfsd = ScriptedJjfsd::try_attach_as(harness, old_root.clone(), first)
        .await
        .unwrap();
    let snapshot = harness.snapshot();
    let mut entries = vec![
        changed("a", Kind::Deleted(Default::default())),
        written(&mut jjfsd, "b.txt", b"v1\n").await,
    ];
    if temp {
        entries.push(written(&mut jjfsd, "b.txt.swp", b"swap\n").await);
    }
    answer_snapshot(&mut jjfsd, 1, entries).await;
    let ToJjfsd::CheckoutRequest(_) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    drop(jjfsd);
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, "VFS_CHECKOUT_UNCERTAIN", "{err:?}");
    let stranded = pending_operation(harness).expect("the snapshot's operation is pending");

    let jjfsd = ScriptedJjfsd::try_attach_as(harness, old_root, second)
        .await
        .expect("the attach was refused");
    if first.is_empty() || second.is_empty() || first == second {
        assert_eq!(harness.repo().op_id(), &before, "nothing is published yet");
        assert_eq!(
            pending_operation(harness),
            Some(stranded.clone()),
            "the record of the snapshot jjfsd didn't apply must be kept for the next snapshot"
        );
    } else {
        // Another process: it holds none of O's writes, which the attach
        // merges into `@` at once.
        assert_eq!(
            pending_operation(harness),
            None,
            "O is merged at the attach"
        );
        assert_ne!(harness.repo().op_id(), &before, "O is merged at the attach");
    }
    (jjfsd, stranded)
}

/// The jjfsd instance ids of the tests: two processes.
const ONE: &str = "11111111111111111111111111111111";
const TWO: &str = "22222222222222222222222222222222";

/// A: a fresh jjfsd (restarted: another instance id) attaches on the old
/// tree and reports nothing: it holds none of O's writes, which are only in
/// O. They are merged into `@`, and the mount ends on `@`'s tree.
#[tokio::test(flavor = "multi_thread")]
async fn test_reattach_with_the_old_root_after_restart_keeps_the_writes() {
    let harness = Harness::new().await;
    let (mut jjfsd, _stranded) = lose_checkout_and_reattach_as(&harness, ONE, TWO, false).await;
    let result = snapshot_reporting_entries_once(&harness, &mut jjfsd, vec![]).await;
    assert!(result.is_ok(), "{:?}", result.err());
    let tree = harness.wc_commit().tree();
    assert_eq!(wc_value(&harness, "a"), None, "O's deletion of `a` is lost");
    assert!(!tree.has_conflict());
    assert_eq!(served_text(&tree, "b.txt"), "v1\n", "O's write is lost");
    until_recorded_at_head(&harness).await;
    assert_eq!(jjfsd.root, root_of(&tree), "the mount shows @");
    jjfsd.expect_no_request().await;
}

/// B: the same jjfsd (the same instance id) attaches on the old tree,
/// still holding O's writes, and `b.txt` changed since (v2). Its snapshot
/// records them on T0 and the newer content wins, without a conflict with
/// O's; O is superseded and stays unpublished.
#[tokio::test(flavor = "multi_thread")]
async fn test_reattach_with_the_old_root_keeps_newer_writes() {
    let harness = Harness::new().await;
    let (mut jjfsd, stranded) = lose_checkout_and_reattach_as(&harness, ONE, ONE, false).await;
    let entries = vec![
        changed("a", Kind::Deleted(Default::default())),
        written(&mut jjfsd, "b.txt", b"v2\n").await,
    ];
    let result = snapshot_reporting_entries_once(&harness, &mut jjfsd, entries).await;
    assert!(result.is_ok(), "{:?}", result.err());
    let tree = harness.wc_commit().tree();
    assert!(!tree.has_conflict(), "{}", served_text(&tree, "b.txt"));
    assert_eq!(wc_value(&harness, "a"), None);
    assert_eq!(served_text(&tree, "b.txt"), "v2\n");
    assert!(
        !super::is_published(&harness.repo().loader().clone(), &stranded).unwrap(),
        "O is superseded"
    );
    until_recorded_at_head(&harness).await;
    assert_eq!(jjfsd.root, root_of(&tree), "the mount shows @");
    jjfsd.expect_no_request().await;
}

/// C: a fresh jjfsd (another instance id) attaches on the old tree with a
/// new write on only some of O's paths (`b.txt` = v3). It doesn't hold O's
/// writes, so O is merged into `@` and the mount's write goes on top of it:
/// `a` stays deleted, and `b.txt`, added by both from T0, is a conflict
/// between v1 and v3. (Nothing tells whether the user wrote v3 knowing v1,
/// which the restart took out of the mount; a conflict loses neither.)
#[tokio::test(flavor = "multi_thread")]
async fn test_reattach_with_the_old_root_merges_partial_new_writes() {
    let harness = Harness::new().await;
    let (mut jjfsd, _stranded) = lose_checkout_and_reattach_as(&harness, ONE, TWO, false).await;
    let entries = vec![written(&mut jjfsd, "b.txt", b"v3\n").await];
    let result = snapshot_reporting_entries_once(&harness, &mut jjfsd, entries).await;
    assert!(result.is_ok(), "{:?}", result.err());
    let tree = harness.wc_commit().tree();
    assert_eq!(wc_value(&harness, "a"), None, "O's deletion of `a` is lost");
    let text = served_text(&tree, "b.txt");
    assert!(tree.has_conflict(), "b.txt: {text}");
    assert!(text.contains("v1") && text.contains("v3"), "{text}");
    until_recorded_at_head(&harness).await;
    assert_eq!(jjfsd.root, root_of(&tree), "the mount shows @");
    jjfsd.expect_no_request().await;
}

/// The review's case: the same jjfsd (the same instance id) attaches on the
/// old tree. O also caught a temporary file (an editor's swap file), gone
/// since, and `b.txt` changed since (v2). jjfsd reports no entry for a name
/// that is absent now and was absent in the base, so its entries don't
/// cover every path O changed; it still holds O's other writes, and the
/// snapshot records what it serves: no conflict, no temporary file back,
/// and the newest `b.txt`.
#[tokio::test(flavor = "multi_thread")]
async fn test_same_jjfsd_supersedes_a_snapshot_whose_temporary_file_is_gone() {
    let harness = Harness::new().await;
    let (mut jjfsd, stranded) = lose_checkout_and_reattach_as(&harness, ONE, ONE, true).await;
    let entries = vec![
        changed("a", Kind::Deleted(Default::default())),
        written(&mut jjfsd, "b.txt", b"v2\n").await,
    ];
    let result = snapshot_reporting_entries_once(&harness, &mut jjfsd, entries).await;
    assert!(result.is_ok(), "{:?}", result.err());
    let tree = harness.wc_commit().tree();
    assert!(
        !tree.has_conflict(),
        "b.txt: {}",
        served_text(&tree, "b.txt")
    );
    assert_eq!(served_text(&tree, "b.txt"), "v2\n");
    assert_eq!(
        wc_value(&harness, "b.txt.swp"),
        None,
        "the removed temporary file came back"
    );
    assert_eq!(wc_value(&harness, "a"), None);
    assert!(
        !super::is_published(&harness.repo().loader().clone(), &stranded).unwrap(),
        "O is superseded"
    );
    until_recorded_at_head(&harness).await;
    assert_eq!(jjfsd.root, root_of(&tree), "the mount shows @");
    jjfsd.expect_no_request().await;
}

/// Another jjfsd process (another instance id) attaches on the old tree and
/// reports an entry at every path O changed: new writes made since its
/// start, not O's. O is merged into `@` anyway, and the new writes go on
/// top: `b.txt` is a conflict between O's v1 and the new v3, rather than
/// v1 lost.
#[tokio::test(flavor = "multi_thread")]
async fn test_another_jjfsd_reporting_every_path_still_merges_the_snapshot() {
    let harness = Harness::new().await;
    let (mut jjfsd, _stranded) = lose_checkout_and_reattach_as(&harness, ONE, TWO, false).await;
    let entries = vec![
        changed("a", Kind::Deleted(Default::default())),
        written(&mut jjfsd, "b.txt", b"v3\n").await,
    ];
    let result = snapshot_reporting_entries_once(&harness, &mut jjfsd, entries).await;
    assert!(result.is_ok(), "{:?}", result.err());
    let tree = harness.wc_commit().tree();
    assert_eq!(wc_value(&harness, "a"), None);
    let text = served_text(&tree, "b.txt");
    assert!(tree.has_conflict(), "O's b.txt is lost: {text}");
    assert!(text.contains("v1") && text.contains("v3"), "{text}");
    until_recorded_at_head(&harness).await;
    assert_eq!(jjfsd.root, root_of(&tree), "the mount shows @");
    jjfsd.expect_no_request().await;
}

/// Without an instance id on either side (a jjfsd older than the field, or
/// a record written before jj-daemon kept it), the entries decide: jjfsd
/// still holds O's writes if they cover every path O changed.
#[tokio::test(flavor = "multi_thread")]
async fn test_unknown_instance_falls_back_to_the_reported_paths() {
    // The record has no id: entries at every path supersede O.
    let harness = Harness::new().await;
    let (mut jjfsd, _stranded) = lose_checkout_and_reattach_as(&harness, "", TWO, false).await;
    let entries = vec![
        changed("a", Kind::Deleted(Default::default())),
        written(&mut jjfsd, "b.txt", b"v2\n").await,
    ];
    let result = snapshot_reporting_entries_once(&harness, &mut jjfsd, entries).await;
    assert!(result.is_ok(), "{:?}", result.err());
    let tree = harness.wc_commit().tree();
    assert!(!tree.has_conflict(), "{}", served_text(&tree, "b.txt"));
    assert_eq!(served_text(&tree, "b.txt"), "v2\n");
    assert_eq!(wc_value(&harness, "a"), None);
    until_recorded_at_head(&harness).await;

    // The attach has no id: entries at only some paths merge O.
    let harness = Harness::new().await;
    let (mut jjfsd, _stranded) = lose_checkout_and_reattach_as(&harness, ONE, "", false).await;
    let entries = vec![written(&mut jjfsd, "b.txt", b"v3\n").await];
    let result = snapshot_reporting_entries_once(&harness, &mut jjfsd, entries).await;
    assert!(result.is_ok(), "{:?}", result.err());
    let tree = harness.wc_commit().tree();
    assert_eq!(wc_value(&harness, "a"), None);
    let text = served_text(&tree, "b.txt");
    assert!(tree.has_conflict(), "{text}");
    assert!(text.contains("v1") && text.contains("v3"), "{text}");
    until_recorded_at_head(&harness).await;
}

/// A pending record on a base tree that jjfsd, the same process, serves
/// again: one of `kind` with `operation`, the tree with a write `x`, and
/// the working copy's tree as its base.
fn record_on_the_old_tree(
    harness: &Harness,
    kind: crate::vfs::working_copy::PendingKind,
    operation: jj_lib::op_store::OperationId,
) {
    let base = harness.wc_commit().tree();
    let store = harness.repo().store().clone();
    let tree = crate::vfs::testutil::write_tree(
        &store,
        &[("a", Content::File(b"a\n")), ("x", Content::File(b"x\n"))],
    );
    record_pending(
        harness,
        crate::vfs::working_copy::Pending {
            operation_id: Some(operation),
            at_operation_id: None,
            root: root_of(&tree),
            tree,
            commit_id: Some(harness.wc_commit().id().clone()),
            kind,
            base_tree: Some(base),
            transaction_id: None,
            instance_id: Some(ONE.to_owned()),
            writes_elsewhere: false,
        },
    );
}

/// A command's record whose checkout jjfsd didn't apply is dropped at the
/// attach, as before: its command already reported, and its operation
/// holds no writes of the mount.
#[tokio::test(flavor = "multi_thread")]
async fn test_command_record_on_the_old_tree_is_dropped() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let old_root = ScriptedJjfsd::listed_root(&harness).await;
    let jjfsd = ScriptedJjfsd::try_attach_as(&harness, old_root.clone(), ONE)
        .await
        .unwrap();
    let before = harness.repo().op_id().clone();
    // A real command's operation, written and left unpublished: it adds
    // `x` to `@`, as the record's tree says.
    let repo = harness.repo();
    let mut tx = repo.start_transaction();
    let store = repo.store().clone();
    let wc = harness.wc_commit();
    async {
        tx.repo_mut()
            .rewrite_commit(&wc)
            .await
            .set_tree(crate::vfs::testutil::write_tree(
                &store,
                &[("a", Content::File(b"a\n")), ("x", Content::File(b"x\n"))],
            ))
            .write()
            .await
    }
    .block_on()
    .unwrap();
    tx.repo_mut().rebase_descendants().block_on().unwrap();
    let unpublished = tx
        .write("test: a command")
        .block_on()
        .unwrap()
        .leave_unpublished()
        .op_id()
        .clone();
    record_on_the_old_tree(
        &harness,
        crate::vfs::working_copy::PendingKind::Command,
        unpublished.clone(),
    );
    drop(jjfsd);
    let mut jjfsd = ScriptedJjfsd::try_attach_as(&harness, old_root, ONE)
        .await
        .unwrap();
    assert_eq!(pending_root(&harness), None);
    assert_eq!(harness.repo().op_id(), &before);
    assert_eq!(wc_value(&harness, "x"), None);
    assert!(!super::is_published(&harness.repo().loader().clone(), &unpublished).unwrap());
    assert!(
        !super::is_lost(&harness.repo().loader().clone(), &unpublished),
        "the operation exists: the record is dropped as a command's"
    );
    jjfsd.expect_no_request().await;
}

/// A snapshot's record whose operation is published already is dropped at
/// the attach on its base: there is nothing to supersede or merge.
#[tokio::test(flavor = "multi_thread")]
async fn test_published_snapshot_record_on_the_old_tree_is_dropped() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let old_root = ScriptedJjfsd::listed_root(&harness).await;
    let jjfsd = ScriptedJjfsd::try_attach_as(&harness, old_root.clone(), ONE)
        .await
        .unwrap();
    let before = harness.repo().op_id().clone();
    record_on_the_old_tree(
        &harness,
        crate::vfs::working_copy::PendingKind::Snapshot,
        before.clone(),
    );
    drop(jjfsd);
    let mut jjfsd = ScriptedJjfsd::try_attach_as(&harness, old_root, ONE)
        .await
        .unwrap();
    assert_eq!(pending_root(&harness), None);
    assert_eq!(harness.repo().op_id(), &before);
    assert_eq!(wc_value(&harness, "x"), None);
    jjfsd.expect_no_request().await;
}

/// How another machine or mount moves `@` away from C, the commit the
/// mount's writes are made on, before the snapshot that records them. In
/// every case the tree jjfsd serves (C's) is also the new `@`'s, so a
/// restarted jjfsd attaches on the working copy's root.
#[derive(Clone, Copy, Debug)]
enum MovedAway {
    /// C is an empty `@` on P, and `jj new P` abandons it: the writes
    /// revive C (the fallback, merged with the head).
    NewOnAnEmptyAt,
    /// `jj edit` to another commit with the same tree: the writes go into C.
    EditToTheSameTree,
    /// As `EditToTheSameTree`, with C immutable: the writes go into a new
    /// commit on top of C.
    EditAwayFromAnImmutableAt,
    /// Two concurrent rewrites of C (descriptions only): its change is
    /// divergent, and the writes go into a rewrite of C merged with the
    /// head.
    DivergentAt,
}

/// Sets `default`'s `@` up for `moved` (`a` in its tree) and attaches the
/// jjfsd process `instance`. Returns jjfsd and C.
async fn attach_on_c(
    harness: &Harness,
    moved: MovedAway,
    instance: &str,
) -> (ScriptedJjfsd, jj_lib::commit::Commit) {
    let mut c = harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    if let MovedAway::NewOnAnEmptyAt = moved {
        // An empty `@` on top of P.
        let repo = harness.repo();
        let mut tx = repo.start_transaction();
        c = tx
            .repo_mut()
            .new_commit(vec![c.id().clone()], c.tree())
            .write()
            .block_on()
            .unwrap();
        tx.repo_mut()
            .set_wc_commit(
                jj_lib::ref_name::WorkspaceName::DEFAULT.to_owned(),
                c.id().clone(),
            )
            .unwrap();
        tx.commit("test: new empty @").block_on().unwrap();
        crate::vfs::working_copy::VfsWorkingCopy::init(
            harness.repo().store().clone(),
            harness.backing.join(".jj").join("working_copy"),
            jj_lib::ref_name::WorkspaceName::DEFAULT.to_owned(),
            harness.repo().op_id().clone(),
            c.tree(),
        )
        .unwrap();
    }
    let root = ScriptedJjfsd::listed_root(harness).await;
    assert_eq!(root, root_of(&c.tree()));
    let jjfsd = ScriptedJjfsd::try_attach_as(harness, root, instance)
        .await
        .unwrap();
    (jjfsd, c)
}

/// Moves `@` away from C as `moved` says, keeping the tree jjfsd serves.
fn move_away(harness: &Harness, moved: MovedAway, c: &jj_lib::commit::Commit) {
    let name = jj_lib::ref_name::WorkspaceName::DEFAULT.to_owned();
    let repo = harness.repo();
    match moved {
        MovedAway::NewOnAnEmptyAt => {
            let mut tx = repo.start_transaction();
            let x = tx
                .repo_mut()
                .new_commit(c.parent_ids().to_vec(), c.tree())
                .write()
                .block_on()
                .unwrap();
            tx.repo_mut().record_abandoned_commit(c);
            tx.repo_mut().rebase_descendants().block_on().unwrap();
            tx.repo_mut().set_wc_commit(name, x.id().clone()).unwrap();
            tx.commit("test: jj new P elsewhere").block_on().unwrap();
        }
        MovedAway::EditToTheSameTree | MovedAway::EditAwayFromAnImmutableAt => {
            let store = repo.store().clone();
            let mut tx = repo.start_transaction();
            let x = tx
                .repo_mut()
                .new_commit(vec![store.root_commit_id().clone()], c.tree())
                .set_description("same tree")
                .write()
                .block_on()
                .unwrap();
            tx.repo_mut().set_wc_commit(name, x.id().clone()).unwrap();
            tx.commit("test: edit elsewhere").block_on().unwrap();
            if let MovedAway::EditAwayFromAnImmutableAt = moved {
                tag(harness, c);
            }
        }
        MovedAway::DivergentAt => {
            for text in ["one", "two"] {
                let mut tx = repo.start_transaction();
                async {
                    tx.repo_mut()
                        .rewrite_commit(c)
                        .await
                        .set_description(text)
                        .write()
                        .await
                        .unwrap();
                    tx.repo_mut().rebase_descendants().await.unwrap();
                }
                .block_on();
                tx.commit(text).block_on().unwrap();
            }
        }
    }
    assert_eq!(
        root_of(&harness.wc_commit().tree()),
        root_of(&c.tree()),
        "@ has C's tree"
    );
}

/// The visible commits at head whose tree has `notes.txt`, with its text.
fn commits_with_notes(harness: &Harness) -> Vec<(jj_lib::commit::Commit, String)> {
    let repo = harness.repo();
    let path = RepoPath::from_internal_string("notes.txt").unwrap();
    let mut found = vec![];
    for id in repo.view().heads() {
        let commit = repo.store().get_commit(id).unwrap();
        let value = commit.tree().path_value(path).block_on().unwrap();
        if value.is_present() {
            found.push((commit.clone(), served_text(&commit.tree(), "notes.txt")));
        }
    }
    found
}

/// Checks that the writes are in one visible commit, with `text` and no
/// conflict, and returns it.
fn assert_notes_once(harness: &Harness, moved: MovedAway, text: &str) -> jj_lib::commit::Commit {
    let found = commits_with_notes(harness);
    let [(commit, found_text)] = &found[..] else {
        panic!("{moved:?}: the writes are in one visible commit: {found:?}");
    };
    assert_eq!(found_text, text, "{moved:?}");
    assert!(!commit.tree().has_conflict(), "{moved:?}");
    commit.clone()
}

/// Checks that the writes are in C's change (or, for an immutable C, in a
/// commit on top of it), once, with `text` and no conflict.
fn assert_notes_in_c(harness: &Harness, moved: MovedAway, c: &jj_lib::commit::Commit, text: &str) {
    let commit = assert_notes_once(harness, moved, text);
    match moved {
        MovedAway::EditAwayFromAnImmutableAt => {
            assert_eq!(commit.parent_ids(), [c.id().clone()], "{moved:?}");
        }
        _ => assert_eq!(
            commit.change_id(),
            c.change_id(),
            "{moved:?}: the writes are in {:?} (parents {:?}), C is {:?} (parents {:?}), @ is {:?}",
            commit.id(),
            commit.parent_ids(),
            c.id(),
            c.parent_ids(),
            harness.wc_commit().id()
        ),
    }
}

/// The jjfsd process `first` writes `notes.txt` = "draft" on C, `@` moves
/// away from C (`moved`), and the snapshot that records the write loses
/// the answer to its first checkout. Returns C and the old root, which a
/// restarted jjfsd attaches on.
async fn lose_writes_that_went_elsewhere(
    harness: &Harness,
    moved: MovedAway,
    first: &str,
) -> (jj_lib::commit::Commit, Vec<u8>) {
    let (mut jjfsd, c) = attach_on_c(harness, moved, first).await;
    let old_root = jjfsd.root.clone();
    move_away(harness, moved, &c);
    let entry = written(&mut jjfsd, "notes.txt", b"draft\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    let ToJjfsd::CheckoutRequest(_) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    drop(jjfsd);
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, "VFS_CHECKOUT_UNCERTAIN", "{moved:?}: {err:?}");
    assert!(
        pending_operation(harness).is_some(),
        "{moved:?}: the snapshot's operation is pending"
    );
    (c, old_root)
}

const ALL_MOVES: [MovedAway; 4] = [
    MovedAway::NewOnAnEmptyAt,
    MovedAway::EditToTheSameTree,
    MovedAway::EditAwayFromAnImmutableAt,
    MovedAway::DivergentAt,
];

/// Writes that went into another commit than `@` (`@` moved away from the
/// change they were made on), whose checkout answer was lost: a restarted
/// jjfsd (another instance id) attaches on the working copy's root, which
/// is also `@`'s, and reports nothing. The writes exist only in the
/// unpublished operation; they are merged, once, into the change they
/// were made on.
#[tokio::test(flavor = "multi_thread")]
async fn test_lost_writes_that_went_elsewhere_survive_a_restart() {
    for moved in ALL_MOVES {
        let harness = Harness::new().await;
        let (c, old_root) = lose_writes_that_went_elsewhere(&harness, moved, ONE).await;
        let mut jjfsd = ScriptedJjfsd::try_attach_as(&harness, old_root, TWO)
            .await
            .unwrap();
        let result = snapshot_reporting_entries_once(&harness, &mut jjfsd, vec![]).await;
        assert!(result.is_ok(), "{moved:?}: {:?}", result.err());
        assert_notes_in_c(&harness, moved, &c, "draft\n");
        until_recorded_at_head(&harness).await;
        assert_eq!(pending_root(&harness), None, "{moved:?}");
    }
}

/// As above, but the same jjfsd (the same instance id) attaches again,
/// still holding the write, which changed since: it is recorded once, in
/// the change it was made on, and the newest content wins, without a
/// conflict.
#[tokio::test(flavor = "multi_thread")]
async fn test_lost_writes_that_went_elsewhere_are_recorded_once_by_the_same_jjfsd() {
    for moved in ALL_MOVES {
        let harness = Harness::new().await;
        let (c, old_root) = lose_writes_that_went_elsewhere(&harness, moved, ONE).await;
        let mut jjfsd = ScriptedJjfsd::try_attach_as(&harness, old_root, ONE)
            .await
            .unwrap();
        let entry = written(&mut jjfsd, "notes.txt", b"final\n").await;
        let result = snapshot_reporting_entries_once(&harness, &mut jjfsd, vec![entry]).await;
        assert!(result.is_ok(), "{moved:?}: {:?}", result.err());
        assert_notes_in_c(&harness, moved, &c, "final\n");
        until_recorded_at_head(&harness).await;
    }
}

/// Without instance ids, a jjfsd whose entries don't cover the writes
/// can't be shown to hold them: they are merged, never dropped.
#[tokio::test(flavor = "multi_thread")]
async fn test_lost_writes_that_went_elsewhere_survive_without_instance_ids() {
    let harness = Harness::new().await;
    let moved = MovedAway::EditToTheSameTree;
    let (c, old_root) = lose_writes_that_went_elsewhere(&harness, moved, "").await;
    let mut jjfsd = ScriptedJjfsd::try_attach_at(&harness, old_root)
        .await
        .unwrap();
    let result = snapshot_reporting_entries_once(&harness, &mut jjfsd, vec![]).await;
    assert!(result.is_ok(), "{:?}", result.err());
    assert_notes_in_c(&harness, moved, &c, "draft\n");
    until_recorded_at_head(&harness).await;
}

/// jj-daemon restarts between the lost checkout answer and the attach: the
/// pending record, with the instance id of the jjfsd its checkout went to,
/// is in `vfs_state.toml`, and a restarted jjfsd gets the writes merged.
#[tokio::test(flavor = "multi_thread")]
async fn test_lost_writes_survive_a_jj_daemon_restart_before_the_attach() {
    let mut harness = Harness::new().await;
    let moved = MovedAway::EditToTheSameTree;
    let (c, old_root) = lose_writes_that_went_elsewhere(&harness, moved, ONE).await;
    harness.restart_daemon().await;
    let recorded = harness
        .load_backing_workspace()
        .working_copy()
        .downcast_ref::<crate::vfs::working_copy::VfsWorkingCopy>()
        .unwrap()
        .pending()
        .and_then(|pending| pending.instance_id.clone());
    assert_eq!(recorded.as_deref(), Some(ONE));
    let mut jjfsd = ScriptedJjfsd::try_attach_as(&harness, old_root, TWO)
        .await
        .unwrap();
    let result = snapshot_reporting_entries_once(&harness, &mut jjfsd, vec![]).await;
    assert!(result.is_ok(), "{:?}", result.err());
    assert_notes_in_c(&harness, moved, &c, "draft\n");
    until_recorded_at_head(&harness).await;
}

/// O deletes `a` and writes `b.txt` = v1, from the jjfsd process ONE, and
/// its retiring checkout fails without being uncertain: `fail` makes it
/// fail once the snapshot is answered. Returns jjfsd if it is still
/// attached, the old root, and O.
async fn snapshot_whose_checkout_fails(
    harness: &Harness,
    fail: CheckoutFailure,
) -> (
    Option<ScriptedJjfsd>,
    Vec<u8>,
    jj_lib::op_store::OperationId,
) {
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let old_root = ScriptedJjfsd::listed_root(harness).await;
    let mut jjfsd = ScriptedJjfsd::try_attach_as(harness, old_root.clone(), ONE)
        .await
        .unwrap();
    // Set once jj-daemon has the snapshot's answer.
    let answered = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    if let CheckoutFailure::DiesBeforeTheRequest = fail {
        // jj-daemon reaches its checkout only once jjfsd's stream is gone.
        let daemon = harness.daemon().clone();
        let key = crate::vfs::key_of(&harness.workspace);
        let answered = answered.clone();
        *harness.daemon().vfs.before_claim.lock().unwrap() = Some(Box::new(move |_| {
            answered.store(true, std::sync::atomic::Ordering::SeqCst);
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while daemon.vfs.sessions.served_root(&key).is_some() {
                assert!(std::time::Instant::now() < deadline, "jjfsd never detached");
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
        }));
    }
    let snapshot = harness.snapshot();
    let entries = vec![
        changed("a", Kind::Deleted(Default::default())),
        written(&mut jjfsd, "b.txt", b"v1\n").await,
    ];
    answer_snapshot(&mut jjfsd, 1, entries).await;
    let jjfsd = match fail {
        CheckoutFailure::DiesBeforeTheRequest => {
            while !answered.load(std::sync::atomic::Ordering::SeqCst) {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            drop(jjfsd);
            let err = snapshot.await.unwrap_err();
            assert_eq!(err.reason, "VFS_NOT_ATTACHED", "{err:?}");
            harness.daemon().vfs.before_claim.lock().unwrap().take();
            None
        }
        CheckoutFailure::Refused => {
            let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
                panic!("expected a checkout request");
            };
            jjfsd
                .send(FromJjfsd::Error(v1alpha::ControlError {
                    request_id: request.request_id,
                    code: v1alpha::ControlErrorCode::Internal.into(),
                    message: "jjfsd is shutting down and no longer applies checkouts".to_owned(),
                }))
                .await;
            snapshot.await.unwrap_err();
            Some(jjfsd)
        }
    };
    let stranded = pending_operation(harness)
        .expect("the record of a snapshot whose checkout failed must be kept");
    (jjfsd, old_root, stranded)
}

/// How the retiring checkout of [`snapshot_whose_checkout_fails`] fails.
#[derive(Clone, Copy)]
enum CheckoutFailure {
    /// jjfsd answers the snapshot and exits before the checkout goes out:
    /// `VFS_NOT_ATTACHED`.
    DiesBeforeTheRequest,
    /// jjfsd answers the checkout with an error (one that may come after it
    /// retired some entries, or as it shuts down).
    Refused,
}

/// A snapshot's checkout that fails because jjfsd went away before it was
/// sent, and a restarted jjfsd: the writes are merged, not dropped.
#[tokio::test(flavor = "multi_thread")]
async fn test_writes_survive_a_jjfsd_gone_before_the_checkout() {
    let harness = Harness::new().await;
    let (_, old_root, _) =
        snapshot_whose_checkout_fails(&harness, CheckoutFailure::DiesBeforeTheRequest).await;
    let mut jjfsd = ScriptedJjfsd::try_attach_as(&harness, old_root, TWO)
        .await
        .unwrap();
    let result = snapshot_reporting_entries_once(&harness, &mut jjfsd, vec![]).await;
    assert!(result.is_ok(), "{:?}", result.err());
    assert_eq!(wc_value(&harness, "a"), None, "O's deletion of `a` is lost");
    assert_eq!(served_text(&harness.wc_commit().tree(), "b.txt"), "v1\n");
    until_recorded_at_head(&harness).await;
}

/// jjfsd refuses a snapshot's checkout as it shuts down, then exits; a
/// restarted jjfsd gets the writes merged.
#[tokio::test(flavor = "multi_thread")]
async fn test_writes_survive_a_checkout_refused_at_shutdown() {
    let harness = Harness::new().await;
    let (jjfsd, old_root, _) =
        snapshot_whose_checkout_fails(&harness, CheckoutFailure::Refused).await;
    drop(jjfsd);
    let mut jjfsd = ScriptedJjfsd::try_attach_as(&harness, old_root, TWO)
        .await
        .unwrap();
    let result = snapshot_reporting_entries_once(&harness, &mut jjfsd, vec![]).await;
    assert!(result.is_ok(), "{:?}", result.err());
    assert_eq!(wc_value(&harness, "a"), None, "O's deletion of `a` is lost");
    assert_eq!(served_text(&harness.wc_commit().tree(), "b.txt"), "v1\n");
    until_recorded_at_head(&harness).await;
}

/// jjfsd refuses a snapshot's checkout as it shuts down, then exits; the
/// restarted jjfsd (another instance id) has, before its first snapshot, a
/// write on every path O changed, made on the content it serves, which
/// isn't O's. O is still merged: `b.txt` is a conflict between O's v1 and
/// the new v3, rather than v1 lost.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_restart_after_a_refused_checkout_reporting_every_path_still_merges() {
    let harness = Harness::new().await;
    let (jjfsd, old_root, _) =
        snapshot_whose_checkout_fails(&harness, CheckoutFailure::Refused).await;
    drop(jjfsd);
    let mut jjfsd = ScriptedJjfsd::try_attach_as(&harness, old_root, TWO)
        .await
        .unwrap();
    let entries = vec![
        changed("a", Kind::Deleted(Default::default())),
        written(&mut jjfsd, "b.txt", b"v3\n").await,
    ];
    let result = snapshot_reporting_entries_once(&harness, &mut jjfsd, entries).await;
    assert!(result.is_ok(), "{:?}", result.err());
    assert_eq!(wc_value(&harness, "a"), None);
    let tree = harness.wc_commit().tree();
    let text = served_text(&tree, "b.txt");
    assert!(tree.has_conflict(), "O's b.txt is lost: {text}");
    assert!(text.contains("v1") && text.contains("v3"), "{text}");
    until_recorded_at_head(&harness).await;
}

/// A checkout error may come after jjfsd retired some of the entries (its
/// apply pass failed halfway): jjfsd then no longer reports them, and draws
/// a new instance id, which it attaches with once jj-daemon drops the
/// session. O is merged: `a`, which it retired, stays deleted.
#[tokio::test(flavor = "multi_thread")]
async fn test_writes_survive_a_checkout_that_failed_halfway() {
    let harness = Harness::new().await;
    let (jjfsd, old_root, _) =
        snapshot_whose_checkout_fails(&harness, CheckoutFailure::Refused).await;
    let mut jjfsd = jjfsd.unwrap();
    // jj-daemon drops the session after the error, so that jjfsd attaches
    // again with the instance id it holds now: a new one, as its apply pass
    // failed after it retired `a`'s deletion.
    assert!(jjfsd.stream_ended().await, "jj-daemon kept the session");
    let renewed = "33333333333333333333333333333333";
    let mut jjfsd = ScriptedJjfsd::try_attach_as(&harness, old_root, renewed)
        .await
        .unwrap();
    let entries = vec![written(&mut jjfsd, "b.txt", b"v2\n").await];
    let result = snapshot_reporting_entries_once(&harness, &mut jjfsd, entries).await;
    assert!(result.is_ok(), "{:?}", result.err());
    assert_eq!(
        wc_value(&harness, "a"),
        None,
        "the retired deletion of `a` is lost"
    );
    let text = served_text(&harness.wc_commit().tree(), "b.txt");
    assert!(text.contains("v2"), "{text}");
    until_recorded_at_head(&harness).await;
}

/// The same jjfsd attaches again and its next snapshot would supersede O,
/// but recording it fails (an entry jj can't record), and then jjfsd
/// crashes: O's record is still there, and the restarted jjfsd gets O
/// merged.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_failed_supersede_keeps_the_record() {
    let harness = Harness::new().await;
    let (mut jjfsd, stranded) = lose_checkout_and_reattach_as(&harness, ONE, ONE, false).await;
    let old_root = jjfsd.root.clone();
    // The snapshot that follows the attach: the writes, and an invalid entry.
    let entries = vec![
        changed("a", Kind::Deleted(Default::default())),
        written(&mut jjfsd, "b.txt", b"v1\n").await,
        written(&mut jjfsd, ".jj/x", b"x\n").await,
    ];
    // The attach asks for it (the record stays for it); it fails, and no
    // retry can fix it, so none comes.
    answer_snapshot(&mut jjfsd, 2, entries).await;
    jjfsd.expect_no_request().await;
    assert_eq!(
        pending_operation(&harness),
        Some(stranded),
        "the record must stay until a snapshot records the writes"
    );
    drop(jjfsd);
    let mut jjfsd = ScriptedJjfsd::try_attach_as(&harness, old_root, TWO)
        .await
        .unwrap();
    let result = snapshot_reporting_entries_once(&harness, &mut jjfsd, vec![]).await;
    assert!(result.is_ok(), "{:?}", result.err());
    assert_eq!(wc_value(&harness, "a"), None, "O's deletion of `a` is lost");
    assert_eq!(served_text(&harness.wc_commit().tree(), "b.txt"), "v1\n");
    until_recorded_at_head(&harness).await;
}

/// jjfsd applies a snapshot's checkout, then crashes before it answers,
/// and a fresh jjfsd, which holds no writes, attaches again serving the
/// snapshot's tree: the snapshot's operation itself is published, and the
/// mount stays on its tree.
#[tokio::test(flavor = "multi_thread")]
async fn test_stranded_snapshot_is_published_after_restart_on_its_tree() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let (snapshot, request) = snapshot_until_checkout(&harness, &mut jjfsd).await;
    // jjfsd exits without answering.
    drop(jjfsd);
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, "VFS_CHECKOUT_UNCERTAIN", "{err:?}");
    let stranded = pending_operation(&harness).expect("the snapshot's operation is pending");
    assert!(!super::is_published(&harness.repo().loader().clone(), &stranded).unwrap());

    let mut jjfsd = ScriptedJjfsd::try_attach_at(&harness, request.root_tree_id.clone())
        .await
        .expect("the attach was refused");
    until_recorded_at_head(&harness).await;
    assert!(super::is_published(&harness.repo().loader().clone(), &stranded).unwrap());
    assert_eq!(
        harness.repo().operation().metadata().description,
        "snapshot working copy"
    );
    assert_eq!(wc_value(&harness, "a"), None);
    assert_eq!(jjfsd.root, request.root_tree_id);
    assert_eq!(
        ScriptedJjfsd::listed_root(&harness).await,
        request.root_tree_id
    );
    jjfsd.expect_no_request().await;
}

/// jjfsd applies a snapshot's checkout, and publishing its operation O
/// fails, twice, while the mount writes `b.txt` again. jjfsd serves O's
/// tree, not the one O's writes were made on, so O is never superseded:
/// once the publish works, O itself is published, and the newer write is
/// recorded on top of it.
#[tokio::test(flavor = "multi_thread")]
async fn test_applied_checkout_whose_publish_fails_is_never_superseded() {
    use std::os::unix::fs::PermissionsExt as _;
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let snapshot = harness.snapshot();
    let entries = vec![
        changed("a", Kind::Deleted(Default::default())),
        written(&mut jjfsd, "b.txt", b"v1\n").await,
    ];
    answer_snapshot(&mut jjfsd, 1, entries).await;
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    let heads = heads_dir(&harness);
    // Writable again however the test ends, a failed assertion included.
    struct Writable<'a>(&'a std::path::Path);
    impl Drop for Writable<'_> {
        fn drop(&mut self) {
            std::fs::set_permissions(self.0, std::fs::Permissions::from_mode(0o755)).ok();
        }
    }
    std::fs::set_permissions(&heads, std::fs::Permissions::from_mode(0o555)).unwrap();
    let writable = Writable(&heads);
    if std::fs::write(heads.join("probe"), "").is_ok() {
        // Running as root: permissions don't make the publish fail.
        std::fs::remove_file(heads.join("probe")).unwrap();
        return;
    }
    jjfsd
        .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
            request_id: request.request_id,
        }))
        .await;
    jjfsd.root = request.root_tree_id.clone();
    snapshot.await.unwrap_err();
    let applied = pending_operation(&harness).expect("the snapshot's operation is pending");

    // A newer write of `b.txt`, on O's tree; the publish fails again.
    let entry = written(&mut jjfsd, "b.txt", b"v2\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 2, vec![entry.clone()]).await;
    snapshot.await.unwrap_err();
    assert_eq!(pending_operation(&harness), Some(applied.clone()));

    drop(writable);
    let result = snapshot_answering_checkouts(&harness, &mut jjfsd, 3, vec![entry]).await;
    assert!(result.is_ok(), "{:?}", result.err());
    assert!(
        super::is_published(&harness.repo().loader().clone(), &applied).unwrap(),
        "O is published, not superseded"
    );
    let tree = harness.wc_commit().tree();
    assert!(!tree.has_conflict(), "{}", served_text(&tree, "b.txt"));
    assert_eq!(wc_value(&harness, "a"), None);
    assert_eq!(served_text(&tree, "b.txt"), "v2\n");
    until_recorded_at_head(&harness).await;
    jjfsd.expect_no_request().await;
}

/// The flattened root tree jjfsd serves for `tree`.
/// The `before_publish` of a command that publishes as `execute` does: it
/// checks the new `@` out on jjfsd first.
fn before_publish<'a>(
    daemon: &'a crate::service::Daemon,
    invocation: &'a crate::invocation::Invocation,
) -> impl FnOnce(
    &mut jj_lib::workspace::Workspace,
    &jj_lib::operation::Operation,
) -> Result<(), crate::publish::BeforePublishError>
+ 'a {
    move |workspace, operation| {
        super::check_out_before_publish(
            daemon,
            workspace,
            invocation,
            true,
            operation,
            None,
            &mut vec![],
            &mut crate::vfs::HeldNotices::default(),
            &[],
        )
    }
}

fn root_of(tree: &jj_lib::merged_tree::MergedTree) -> Vec<u8> {
    crate::vfs::flatten::flatten(tree)
        .block_on()
        .unwrap()
        .to_bytes()
}

/// What the backing workspace's VFS working copy records: its operation
/// and its tree.
fn recorded(harness: &Harness) -> (jj_lib::op_store::OperationId, Vec<u8>) {
    let workspace = harness.load_backing_workspace();
    let wc = workspace.working_copy();
    (wc.operation_id().clone(), root_of(wc.tree().unwrap()))
}

/// Waits until the working copy records `@` at head, with no pending
/// checkout.
async fn until_recorded_at_head(harness: &Harness) {
    for _ in 0..200 {
        let repo = harness.repo();
        if recorded(harness) == (repo.op_id().clone(), root_of(&harness.wc_commit().tree()))
            && pending_root(harness).is_none()
        {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    panic!(
        "the working copy didn't follow @: it records {:?}, pending {:?}",
        recorded(harness),
        pending_root(harness)
    );
}

/// A jjfsd that attaches again with a tree jj-daemon knows nothing about
/// is accepted: the view is only behind. jj-daemon then brings it to `@`
/// with a snapshot and a strict checkout. The snapshot whose checkout
/// answer was lost (it deletes `a`) isn't dropped: jjfsd may have retired
/// its writes before it lost its state, so they go into `@`.
#[tokio::test(flavor = "multi_thread")]
async fn test_reattach_with_an_unknown_root_is_followed() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let (snapshot, _request) = snapshot_until_checkout(&harness, &mut jjfsd).await;
    drop(jjfsd);
    snapshot.await.unwrap_err();
    let store = harness.repo().store().clone();
    let other = crate::vfs::testutil::write_tree(&store, &[("x", Content::File(b"x\n"))]);
    let mut jjfsd = ScriptedJjfsd::try_attach_at(&harness, root_of(&other))
        .await
        .expect("the attach was refused");
    // The reconcile: a snapshot, then a checkout of `@`.
    answer_snapshot(&mut jjfsd, 5, vec![]).await;
    let checkout = answer_checkout(&mut jjfsd).await;
    assert_eq!(checkout.root_tree_id, root_of(&harness.wc_commit().tree()));
    assert_eq!(checkout.keep_entries_after_gen, None);
    until_recorded_at_head(&harness).await;
    assert!(wc_value(&harness, "a").is_none(), "@ has the mount's write");
}

/// A snapshot without changes of another tree than `@`'s (the view lags)
/// is not an error: jj-daemon checks `@` out on jjfsd, keeping the writes
/// after the snapshot.
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_without_changes_brings_a_lagging_view_to_at() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let before = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    jjfsd.root = harness.repo().store().empty_tree_id().to_bytes();
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 3, vec![]).await;
    let checkout = answer_checkout(&mut jjfsd).await;
    assert_eq!(checkout.root_tree_id, root_of(&harness.wc_commit().tree()));
    assert_eq!(checkout.keep_entries_after_gen, None);
    let repo = snapshot.await.unwrap();
    assert_eq!(repo.op_id(), &before, "nothing is written");
    until_recorded_at_head(&harness).await;
}

/// `@` moved behind jjfsd's back (another mount or workspace) and the
/// mount has no writes: a command's snapshot moves the working copy to `@`
/// and checks it out on jjfsd, keeping writes after the snapshot. The next
/// snapshot records writes on top of it.
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_without_changes_follows_a_moved_at() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let store = harness.repo().store().clone();
    let moved = harness.set_wc_tree_behind_jjfsd(crate::vfs::testutil::write_tree(
        &store,
        &[("b", Content::File(b"b\n"))],
    ));
    let head = harness.repo().op_id().clone();
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 4, vec![]).await;
    let checkout = answer_checkout(&mut jjfsd).await;
    assert_eq!(checkout.root_tree_id, root_of(&moved.tree()));
    assert_eq!(checkout.keep_entries_after_gen, None);
    let repo = snapshot.await.unwrap();
    assert_eq!(repo.op_id(), &head, "following @ writes no operation");
    assert_eq!(recorded(&harness), (head, root_of(&moved.tree())));
    assert_eq!(pending_root(&harness), None);

    let file = jjfsd.write_file(b"c\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(
        &mut jjfsd,
        5,
        vec![changed(
            "c",
            Kind::File(v1alpha::changed_entry::File {
                file_id: file,
                executable: false,
            }),
        )],
    )
    .await;
    answer_checkout(&mut jjfsd).await;
    snapshot.await.unwrap();
    assert_eq!(harness.wc_files(), ["b", "c"]);
}

/// Another workspace of the repository rewrites `@`'s parent, which
/// rebases `@`: the next command's snapshot follows it without an error.
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_follows_a_rebase_by_another_workspace() {
    let harness = Harness::new().await;
    let store = harness.repo().store().clone();
    let a = crate::vfs::testutil::write_tree(&store, &[("a", Content::File(b"a\n"))]);
    // `@` on top of a parent with `a`.
    let repo = harness.repo();
    let mut tx = repo.start_transaction();
    let parent = tx
        .repo_mut()
        .new_commit(vec![store.root_commit_id().clone()], a.clone())
        .write()
        .block_on()
        .unwrap();
    let wc = tx
        .repo_mut()
        .new_commit(vec![parent.id().clone()], a.clone())
        .write()
        .block_on()
        .unwrap();
    tx.repo_mut()
        .set_wc_commit(
            jj_lib::ref_name::WorkspaceName::DEFAULT.to_owned(),
            wc.id().clone(),
        )
        .unwrap();
    tx.commit("test: @ on a parent").block_on().unwrap();
    harness.set_wc_tree(a);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;

    // Another workspace adds `p` to the parent.
    let repo = harness.repo();
    let mut tx = repo.start_transaction();
    let parent = repo.store().get_commit(parent.id()).unwrap();
    let with_p = crate::vfs::testutil::write_tree(
        &store,
        &[("a", Content::File(b"a\n")), ("p", Content::File(b"p\n"))],
    );
    async {
        tx.repo_mut()
            .rewrite_commit(&parent)
            .await
            .set_tree(with_p)
            .write()
            .await
            .unwrap();
        tx.repo_mut().rebase_descendants().await.unwrap();
    }
    .block_on();
    tx.commit("test: another workspace rewrites @-")
        .block_on()
        .unwrap();
    assert_eq!(harness.wc_files(), ["a", "p"], "@ was rebased");

    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 2, vec![]).await;
    let checkout = answer_checkout(&mut jjfsd).await;
    assert_eq!(checkout.root_tree_id, root_of(&harness.wc_commit().tree()));
    snapshot.await.unwrap();
    until_recorded_at_head(&harness).await;

    // The next write lands on the rebased `@`.
    let snapshot = harness.snapshot();
    answer_snapshot(
        &mut jjfsd,
        3,
        vec![changed("a", Kind::Deleted(Default::default()))],
    )
    .await;
    answer_checkout(&mut jjfsd).await;
    snapshot.await.unwrap();
    assert_eq!(harness.wc_files(), ["p"]);
}

/// jjfsd reports a change (`WorkspaceDirty`) after `@` moved, and its
/// snapshot finds none: the background snapshot moves the working copy and
/// the view to `@`.
#[tokio::test(flavor = "multi_thread")]
async fn test_background_snapshot_follows_a_moved_at() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let store = harness.repo().store().clone();
    let moved = harness.set_wc_tree_behind_jjfsd(crate::vfs::testutil::write_tree(
        &store,
        &[("b", Content::File(b"b\n"))],
    ));
    jjfsd
        .send(FromJjfsd::WorkspaceDirty(v1alpha::WorkspaceDirty {
            workspace: Some(jjfsd.workspace.clone()),
            stopping: false,
        }))
        .await;
    answer_snapshot(&mut jjfsd, 2, vec![]).await;
    let checkout = answer_checkout(&mut jjfsd).await;
    assert_eq!(checkout.root_tree_id, root_of(&moved.tree()));
    assert_eq!(checkout.keep_entries_after_gen, None);
    until_recorded_at_head(&harness).await;
    let snapshots = harness.daemon().stats.snapshot().background_snapshots;
    assert!(snapshots["dirty"] >= 1, "{snapshots:?}");
    assert_eq!(snapshots["follow"], 0, "{snapshots:?}");
}

/// A command's checkout reached jjfsd, but the working copy kept the record
/// (its answer was lost, or recording the new `@` failed). jjfsd's next
/// snapshot names the pending root as its base: the record is settled, and
/// the snapshot's writes are recorded on top of it.
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_settles_a_pending_checkout_from_its_base() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let store = harness.repo().store().clone();
    let moved = harness.set_wc_tree_behind_jjfsd(crate::vfs::testutil::write_tree(
        &store,
        &[("b", Content::File(b"b\n"))],
    ));
    harness
        .load_backing_workspace()
        .working_copy()
        .downcast_ref::<crate::vfs::working_copy::VfsWorkingCopy>()
        .unwrap()
        .record_pending(crate::vfs::working_copy::Pending {
            operation_id: None,
            at_operation_id: None,
            root: root_of(&moved.tree()),
            tree: moved.tree(),
            commit_id: None,
            kind: crate::vfs::working_copy::PendingKind::Snapshot,
            base_tree: None,
            transaction_id: None,
            instance_id: None,
            writes_elsewhere: false,
        })
        .unwrap();
    // jjfsd applied it.
    jjfsd.root = root_of(&moved.tree());
    let file = jjfsd.write_file(b"c\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(
        &mut jjfsd,
        2,
        vec![changed(
            "c",
            Kind::File(v1alpha::changed_entry::File {
                file_id: file,
                executable: false,
            }),
        )],
    )
    .await;
    answer_checkout(&mut jjfsd).await;
    snapshot.await.unwrap();
    assert_eq!(harness.wc_files(), ["b", "c"]);
    until_recorded_at_head(&harness).await;
}

/// The text of the file at `path` in `tree`, flattened as jjfsd serves it
/// (a conflict with its markers).
fn served_text(tree: &jj_lib::merged_tree::MergedTree, path: &str) -> String {
    use futures::AsyncReadExt as _;
    async {
        let store = tree.store().clone();
        let flat = jj_lib::merged_tree::MergedTree::new(
            store.clone(),
            jj_lib::merge::Merge::resolved(crate::vfs::flatten::flatten(tree).await.unwrap()),
            jj_lib::conflict_labels::ConflictLabels::unlabeled(),
        );
        let path = RepoPath::from_internal_string(path).unwrap();
        let Some(TreeValue::File { id, .. }) = flat
            .path_value(path)
            .await
            .unwrap()
            .into_resolved()
            .unwrap()
        else {
            panic!("not a file");
        };
        let mut content = vec![];
        store
            .read_file(path, &id)
            .await
            .unwrap()
            .read_to_end(&mut content)
            .await
            .unwrap();
        String::from_utf8(content).unwrap()
    }
    .block_on()
}

/// A file write in the mount, as a changed entry.
async fn written(jjfsd: &mut ScriptedJjfsd, path: &str, content: &[u8]) -> v1alpha::ChangedEntry {
    let file_id = jjfsd.write_file(content).await;
    changed(
        path,
        Kind::File(v1alpha::changed_entry::File {
            file_id,
            executable: false,
        }),
    )
}

/// The visible commits of `commit`'s change at head.
fn visible_of_change(
    harness: &Harness,
    commit: &jj_lib::commit::Commit,
) -> Vec<jj_lib::backend::CommitId> {
    harness
        .repo()
        .resolve_change_id(commit.change_id())
        .block_on()
        .unwrap()
        .map(|targets| {
            targets
                .visible_with_offsets()
                .map(|(_, id)| id.clone())
                .collect()
        })
        .unwrap_or_default()
}

/// Scenario 2 of the view model: another mount snapshots a change to `x`
/// (which rewrites `@`, the same change), and this mount, which hasn't
/// followed yet, has written `b` on the old tree. The snapshot merges `b`
/// into the current `@`: both files are there, in one linear operation on
/// top of the head, with no divergent change. The view ends at `@`.
#[tokio::test(flavor = "multi_thread")]
async fn test_writes_on_a_moved_at_are_merged_into_it() {
    let harness = Harness::new().await;
    let old = harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let store = harness.repo().store().clone();
    harness.set_wc_tree_behind_jjfsd(crate::vfs::testutil::write_tree(
        &store,
        &[("a", Content::File(b"a\n")), ("x", Content::File(b"x\n"))],
    ));
    let head = harness.repo().op_id().clone();
    let entry = written(&mut jjfsd, "b", b"b\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 6, vec![entry]).await;
    let (retire, checkout) = answer_retire_and_follow(&mut jjfsd, 6).await;
    let repo = snapshot.await.unwrap();

    assert_eq!(harness.wc_files(), ["a", "b", "x"]);
    let wc = harness.wc_commit();
    assert_eq!(wc.change_id(), old.change_id());
    assert_eq!(
        visible_of_change(&harness, &wc),
        [wc.id().clone()],
        "not divergent"
    );
    let operation = repo.operation();
    assert_eq!(operation.metadata().description, "snapshot working copy");
    assert_eq!(operation.parent_ids(), [head], "one linear operation");
    assert_eq!(harness.repo().op_id(), repo.op_id(), "published");
    assert_eq!(checkout.root_tree_id, root_of(&wc.tree()));
    assert_eq!(
        retire.root_tree_id,
        root_of(&crate::vfs::testutil::write_tree(
            &store,
            &[("a", Content::File(b"a\n")), ("b", Content::File(b"b\n"))],
        )),
        "the writes on the tree they were made on"
    );
    until_recorded_at_head(&harness).await;
}

/// Scenario 3: both mounts edit `f` before either snapshot reaches the
/// other. `f` becomes a jj conflict in `@` holding both versions, which the
/// mount serves with markers; saving a resolution resolves it.
#[tokio::test(flavor = "multi_thread")]
async fn test_both_mounts_edit_one_file_gives_a_conflict() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("f", Content::File(b"base\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let store = harness.repo().store().clone();
    harness.set_wc_tree_behind_jjfsd(crate::vfs::testutil::write_tree(
        &store,
        &[("f", Content::File(b"from A\n"))],
    ));
    let entry = written(&mut jjfsd, "f", b"from B\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    let (_, checkout) = answer_retire_and_follow(&mut jjfsd, 1).await;
    snapshot.await.unwrap();

    let tree = harness.wc_commit().tree();
    assert!(tree.has_conflict(), "f is a conflict");
    assert_eq!(checkout.root_tree_id, root_of(&tree));
    let served = served_text(&tree, "f");
    assert!(served.contains("from A"), "{served}");
    assert!(served.contains("from B"), "{served}");
    assert!(served.contains("<<<<<<<"), "{served}");

    // Saving a resolution resolves it.
    let entry = written(&mut jjfsd, "f", b"resolved\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 2, vec![entry]).await;
    answer_checkout(&mut jjfsd).await;
    snapshot.await.unwrap();
    let tree = harness.wc_commit().tree();
    assert!(!tree.has_conflict());
    assert_eq!(served_text(&tree, "f"), "resolved\n");
}

/// Scenario 4: another workspace abandons `@` while the mount has writes
/// on it. `@`'s change has no visible successor, so the writes are recorded
/// as a rewrite of the old `@` in an operation concurrent with the head,
/// which jj merges: the writes survive in a visible commit of the old
/// change, which stays the workspace's `@`, and the mount serves it.
#[tokio::test(flavor = "multi_thread")]
async fn test_writes_on_an_abandoned_at_survive() {
    let harness = Harness::new().await;
    let old = harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let recorded_op = recorded(&harness).0;
    // Another workspace abandons `@`: the workspace gets a new empty `@`.
    let repo = harness.repo();
    let mut tx = repo.start_transaction();
    tx.repo_mut().record_abandoned_commit(&old);
    tx.repo_mut().rebase_descendants().block_on().unwrap();
    tx.commit("test: abandon @ elsewhere").block_on().unwrap();
    let head = harness.repo().op_id().clone();
    assert_ne!(harness.wc_commit().change_id(), old.change_id());

    let entry = written(&mut jjfsd, "b", b"b\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 3, vec![entry]).await;
    let checkout = answer_checkout(&mut jjfsd).await;
    let repo = snapshot.await.unwrap();

    let wc = harness.wc_commit();
    assert_eq!(wc.change_id(), old.change_id(), "@ keeps the writes");
    assert_eq!(harness.wc_files(), ["a", "b"]);
    assert_eq!(visible_of_change(&harness, &old), [wc.id().clone()]);
    assert_eq!(checkout.root_tree_id, root_of(&wc.tree()));
    assert_eq!(checkout.keep_entries_after_gen, Some(3));
    // The merge of the head and the snapshot recorded on the old operation.
    let operation = repo.operation();
    assert_eq!(operation.parent_ids().len(), 2, "{operation:?}");
    assert!(operation.parent_ids().contains(&head));
    let parents = operation.parents().block_on().unwrap();
    let snapshot_op = parents
        .into_iter()
        .find(|parent| parent.id() != &head)
        .unwrap();
    assert_eq!(snapshot_op.metadata().description, "snapshot working copy");
    assert_eq!(snapshot_op.parent_ids(), [recorded_op]);
    assert_eq!(harness.repo().op_id(), repo.op_id(), "published");
    until_recorded_at_head(&harness).await;
}

/// Another mount "commits" `@`: `@` (with `x` added) gets a description,
/// and a new empty `@` goes on top of it. Returns (the described commit,
/// the new `@`).
fn commit_elsewhere(harness: &Harness) -> (jj_lib::commit::Commit, jj_lib::commit::Commit) {
    let store = harness.repo().store().clone();
    let old = harness.wc_commit();
    let tree = crate::vfs::testutil::write_tree(
        &store,
        &[("a", Content::File(b"a\n")), ("x", Content::File(b"x\n"))],
    );
    let repo = harness.repo();
    let mut tx = repo.start_transaction();
    let (done, new_wc) = async {
        let done = tx
            .repo_mut()
            .rewrite_commit(&old)
            .await
            .set_tree(tree.clone())
            .set_description("done")
            .write()
            .await
            .unwrap();
        tx.repo_mut().rebase_descendants().await.unwrap();
        let new_wc = tx
            .repo_mut()
            .new_commit(vec![done.id().clone()], tree)
            .write()
            .await
            .unwrap();
        tx.repo_mut()
            .set_wc_commit(
                jj_lib::ref_name::WorkspaceName::DEFAULT.to_owned(),
                new_wc.id().clone(),
            )
            .unwrap();
        (done, new_wc)
    }
    .block_on();
    tx.commit("test: commit elsewhere").block_on().unwrap();
    (done, new_wc)
}

/// Another mount runs `jj commit` (the old `@` gets a description and a
/// new empty `@` goes on top) while this one writes `b` on the old tree.
/// The writes go into the new `@`, not into the committed change, which
/// stays as it was.
#[tokio::test(flavor = "multi_thread")]
async fn test_writes_after_a_commit_elsewhere_go_into_the_new_at() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let (done, new_wc) = commit_elsewhere(&harness);
    let entry = written(&mut jjfsd, "b", b"b\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 2, vec![entry]).await;
    let (_, checkout) = answer_retire_and_follow(&mut jjfsd, 2).await;
    snapshot.await.unwrap();

    assert_eq!(
        visible_of_change(&harness, &done),
        [done.id().clone()],
        "unchanged"
    );
    let wc = harness.wc_commit();
    assert_eq!(wc.change_id(), new_wc.change_id());
    assert_eq!(wc.parent_ids(), [done.id().clone()]);
    assert_eq!(harness.wc_files(), ["a", "b", "x"]);
    assert_eq!(checkout.root_tree_id, root_of(&wc.tree()));
}

/// Another mount runs `jj new` (a new empty `@` on top of the old one)
/// while this one writes `b`: the writes go into the new `@`, and the old
/// one stays as it was.
#[tokio::test(flavor = "multi_thread")]
async fn test_writes_after_new_elsewhere_go_into_the_new_at() {
    let harness = Harness::new().await;
    let old = harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let repo = harness.repo();
    let mut tx = repo.start_transaction();
    let new_wc = tx
        .repo_mut()
        .new_commit(vec![old.id().clone()], old.tree())
        .write()
        .block_on()
        .unwrap();
    tx.repo_mut()
        .set_wc_commit(
            jj_lib::ref_name::WorkspaceName::DEFAULT.to_owned(),
            new_wc.id().clone(),
        )
        .unwrap();
    tx.commit("test: new elsewhere").block_on().unwrap();

    let entry = written(&mut jjfsd, "b", b"b\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 2, vec![entry]).await;
    answer_checkout(&mut jjfsd).await;
    snapshot.await.unwrap();

    assert_eq!(
        visible_of_change(&harness, &old),
        [old.id().clone()],
        "unchanged"
    );
    let wc = harness.wc_commit();
    assert_eq!(wc.change_id(), new_wc.change_id());
    assert_eq!(harness.wc_files(), ["a", "b"]);
}

/// Another mount moved `@` to an unrelated commit (`jj edit`) while this
/// one wrote `b`: as in stock jj, the writes go into the change they were
/// made on, which leaves the mount. The command is told which commit got
/// them, and the mount serves the new `@`.
#[tokio::test(flavor = "multi_thread")]
async fn test_writes_after_edit_elsewhere_say_where_they_went() {
    let harness = Harness::new().await;
    let old = harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let store = harness.repo().store().clone();
    let repo = harness.repo();
    let mut tx = repo.start_transaction();
    let other = tx
        .repo_mut()
        .new_commit(
            vec![store.root_commit_id().clone()],
            crate::vfs::testutil::write_tree(&store, &[("o", Content::File(b"o\n"))]),
        )
        .write()
        .block_on()
        .unwrap();
    tx.repo_mut()
        .set_wc_commit(
            jj_lib::ref_name::WorkspaceName::DEFAULT.to_owned(),
            other.id().clone(),
        )
        .unwrap();
    tx.commit("test: edit elsewhere").block_on().unwrap();

    let entry = written(&mut jjfsd, "b", b"b\n").await;
    let snapshot = harness.snapshot_reporting();
    answer_snapshot(&mut jjfsd, 2, vec![entry]).await;
    let (_, checkout) = answer_retire_and_follow(&mut jjfsd, 2).await;
    let (_, notices) = snapshot.await.unwrap();

    let [written_to] = &visible_of_change(&harness, &old)[..] else {
        panic!("the old change isn't visible once");
    };
    let written_to = store.get_commit(written_to).unwrap();
    let files = {
        use futures::StreamExt as _;
        written_to
            .tree()
            .entries()
            .map(|(path, _)| path.as_internal_file_string().to_owned())
            .collect::<Vec<_>>()
            .block_on()
    };
    assert_eq!(files, ["a", "b"]);
    assert_eq!(harness.wc_commit().id(), other.id(), "@ is unchanged");
    assert_eq!(checkout.root_tree_id, root_of(&other.tree()));
    let short_change = &written_to.change_id().reverse_hex()[..12];
    let short_commit = &written_to.id().hex()[..12];
    assert!(
        notices
            .iter()
            .any(|notice| notice.contains(short_change) && notice.contains(short_commit)),
        "{notices:?}"
    );
}

/// `@` itself is immutable (a tag names it): as in stock jj, whose snapshot
/// doesn't check immutability, the writes still rewrite `@`.
#[tokio::test(flavor = "multi_thread")]
async fn test_writes_on_an_immutable_at_rewrite_it_as_jj_does() {
    let harness = Harness::new().await;
    let old = harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let repo = harness.repo();
    let mut tx = repo.start_transaction();
    tx.repo_mut().set_local_tag_target(
        jj_lib::ref_name::RefName::new("v1"),
        jj_lib::op_store::RefTarget::normal(old.id().clone()),
    );
    tx.commit("test: tag @").block_on().unwrap();

    let entry = written(&mut jjfsd, "b", b"b\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 2, vec![entry]).await;
    answer_checkout(&mut jjfsd).await;
    snapshot.await.unwrap();

    let wc = harness.wc_commit();
    assert_eq!(wc.change_id(), old.change_id());
    assert_eq!(wc.parent_ids(), old.parent_ids(), "no commit on top");
    assert_eq!(visible_of_change(&harness, &old), [wc.id().clone()]);
    assert_eq!(harness.wc_files(), ["a", "b"], "@ holds the writes");
}

/// Moves `default`'s `@` to a new commit with `o` on the root commit, as
/// `jj edit` in another mount would. Returns it.
fn edit_elsewhere(harness: &Harness) -> jj_lib::commit::Commit {
    let store = harness.repo().store().clone();
    let repo = harness.repo();
    let mut tx = repo.start_transaction();
    let other = tx
        .repo_mut()
        .new_commit(
            vec![store.root_commit_id().clone()],
            crate::vfs::testutil::write_tree(&store, &[("o", Content::File(b"o\n"))]),
        )
        .write()
        .block_on()
        .unwrap();
    tx.repo_mut()
        .set_wc_commit(
            jj_lib::ref_name::WorkspaceName::DEFAULT.to_owned(),
            other.id().clone(),
        )
        .unwrap();
    tx.commit("test: edit elsewhere").block_on().unwrap();
    other
}

/// Tags `commit` at head, which makes it immutable.
fn tag(harness: &Harness, commit: &jj_lib::commit::Commit) {
    let repo = harness.repo();
    let mut tx = repo.start_transaction();
    tx.repo_mut().set_local_tag_target(
        jj_lib::ref_name::RefName::new("v1"),
        jj_lib::op_store::RefTarget::normal(commit.id().clone()),
    );
    tx.commit("test: tag").block_on().unwrap();
}

/// The files of `commit`'s tree.
fn files_of(commit: &jj_lib::commit::Commit) -> Vec<String> {
    use futures::StreamExt as _;
    commit
        .tree()
        .entries()
        .map(|(path, _)| path.as_internal_file_string().to_owned())
        .collect::<Vec<_>>()
        .block_on()
}

/// The commit the writes were made on is immutable, and `@` moved to an
/// unrelated commit: the writes go into a new commit on top of the
/// immutable one (not into the unrelated `@`, which never had its files),
/// and the notice names it.
#[tokio::test(flavor = "multi_thread")]
async fn test_writes_on_an_immutable_commit_left_behind_go_on_top_of_it() {
    let harness = Harness::new().await;
    let old = harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let other = edit_elsewhere(&harness);
    tag(&harness, &old);

    let entry = written(&mut jjfsd, "a", b"edited\n").await;
    let snapshot = harness.snapshot_reporting();
    answer_snapshot(&mut jjfsd, 2, vec![entry]).await;
    answer_retire_and_follow(&mut jjfsd, 2).await;
    let (repo, notices) = snapshot.await.unwrap();

    assert_eq!(harness.wc_commit().id(), other.id(), "@ is unchanged");
    assert!(visible_of_change(&harness, &old).contains(old.id()));
    let children: Vec<_> = repo
        .view()
        .heads()
        .iter()
        .map(|id| repo.store().get_commit(id).unwrap())
        .filter(|commit| commit.parent_ids() == [old.id().clone()])
        .collect();
    let [child] = &children[..] else {
        panic!("one new commit on top of the immutable one: {children:?}");
    };
    assert_eq!(served_text(&child.tree(), "a"), "edited\n");
    assert!(!child.tree().has_conflict());
    let short_commit = &child.id().hex()[..12];
    assert!(
        notices.iter().any(|notice| notice.contains(short_commit)),
        "{notices:?}"
    );
}

/// Writes that change nothing (a file saved with its content) on a commit
/// `@` moved away from: nothing is written, and nothing is said.
#[tokio::test(flavor = "multi_thread")]
async fn test_unchanged_writes_left_behind_say_nothing() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    edit_elsewhere(&harness);
    let head = harness.repo().op_id().clone();

    let entry = written(&mut jjfsd, "a", b"a\n").await;
    let snapshot = harness.snapshot_reporting();
    answer_snapshot(&mut jjfsd, 2, vec![entry]).await;
    answer_retire_and_follow(&mut jjfsd, 2).await;
    let (_, notices) = snapshot.await.unwrap();
    assert_eq!(notices, Vec::<String>::new());
    assert_eq!(harness.repo().op_id(), &head, "nothing written");
}

/// The immutable set can't be evaluated (`immutable_heads()` names a
/// symbol that doesn't exist): `@` is rewritten all the same, as in stock
/// jj, whose snapshot doesn't check immutability.
#[tokio::test(flavor = "multi_thread")]
async fn test_writes_with_a_broken_immutable_set_dont_wedge() {
    let harness = Harness::new().await;
    let old = harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    break_immutable_heads(&harness, "no_such_bookmark");
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;

    let entry = written(&mut jjfsd, "b", b"b\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 2, vec![entry]).await;
    answer_checkout(&mut jjfsd).await;
    snapshot.await.unwrap();
    let wc = harness.wc_commit();
    assert_eq!(wc.change_id(), old.change_id());
    assert_eq!(wc.parent_ids(), old.parent_ids());
    assert_eq!(visible_of_change(&harness, &old), [wc.id().clone()]);
    assert_eq!(files_of(&wc), ["a", "b"]);
}

/// With a broken immutable set, repeated snapshots with writes keep
/// rewriting `@` instead of stacking a new commit on top of it each time.
#[tokio::test(flavor = "multi_thread")]
async fn test_repeated_writes_with_a_broken_immutable_set_dont_stack_commits() {
    let harness = Harness::new().await;
    let old = harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    break_immutable_heads(&harness, "no_such_bookmark");
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;

    for (snapshot_gen, file) in [(2, "b"), (3, "c"), (4, "d")] {
        let entry = written(&mut jjfsd, file, file.as_bytes()).await;
        let snapshot = harness.snapshot();
        answer_snapshot(&mut jjfsd, snapshot_gen, vec![entry]).await;
        answer_checkout(&mut jjfsd).await;
        snapshot.await.unwrap();
    }
    let wc = harness.wc_commit();
    assert_eq!(wc.parent_ids(), old.parent_ids(), "no commit was stacked");
    assert_eq!(visible_of_change(&harness, &old), [wc.id().clone()]);
    assert_eq!(files_of(&wc), ["a", "b", "c", "d"]);
}

/// Makes `immutable_heads()` the revset `expression` in the backing
/// workspace's configuration.
fn break_immutable_heads(harness: &Harness, expression: &str) {
    let config = harness.backing.parent().unwrap().join("config.toml");
    let mut text = std::fs::read_to_string(&config).unwrap();
    text.push_str("[revset-aliases]\n'immutable_heads()' = '");
    text.push_str(expression);
    text.push_str("'\n");
    std::fs::write(&config, text).unwrap();
}

/// Configuration that can't even be loaded into a revset environment (an
/// `immutable_heads()` that doesn't parse) doesn't wedge the background
/// snapshot either: the writes land in `@`.
#[tokio::test(flavor = "multi_thread")]
async fn test_background_writes_with_an_unparsable_immutable_set_dont_wedge() {
    let harness = Harness::new().await;
    let old = harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    break_immutable_heads(&harness, "((");
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;

    let entry = written(&mut jjfsd, "b", b"b\n").await;
    jjfsd
        .send(FromJjfsd::WorkspaceDirty(v1alpha::WorkspaceDirty {
            workspace: Some(jjfsd.workspace.clone()),
            stopping: false,
        }))
        .await;
    answer_snapshot(&mut jjfsd, 2, vec![entry]).await;
    answer_checkout(&mut jjfsd).await;
    for _ in 0..200 {
        if harness.wc_commit().id() != old.id() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let wc = harness.wc_commit();
    assert_eq!(files_of(&wc), ["a", "b"]);
    assert_eq!(wc.parent_ids(), old.parent_ids());
}

/// The fallback (the change is divergent at head) doesn't rewrite an
/// immutable commit either: the writes go into a new commit on top of it,
/// which becomes `@`.
#[tokio::test(flavor = "multi_thread")]
async fn test_fallback_doesnt_rewrite_an_immutable_commit() {
    let harness = Harness::new().await;
    let old = harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    tag(&harness, &old);
    // Two concurrent rewrites of `@`: divergent.
    let base = harness.repo();
    for text in ["one", "two"] {
        let mut tx = base.start_transaction();
        async {
            tx.repo_mut()
                .rewrite_commit(&old)
                .await
                .set_description(text)
                .write()
                .await
                .unwrap();
            tx.repo_mut().rebase_descendants().await.unwrap();
        }
        .block_on();
        tx.commit(text).block_on().unwrap();
    }

    let entry = written(&mut jjfsd, "b", b"b\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 2, vec![entry]).await;
    answer_checkout(&mut jjfsd).await;
    snapshot.await.unwrap();
    let wc = harness.wc_commit();
    assert_eq!(wc.parent_ids(), [old.id().clone()]);
    assert_eq!(files_of(&wc), ["a", "b"]);
    assert!(
        harness
            .repo()
            .resolve_change_id(old.change_id())
            .block_on()
            .unwrap()
            .unwrap()
            .visible_with_offsets()
            // (The new `@` may share the change id: the test's ids are
            // deterministic.)
            .all(|(_, id)| id == old.id()
                || id == wc.id()
                || files_of(&harness.repo().store().get_commit(id).unwrap()) == ["a"]),
        "no rewrite of the immutable commit holds the writes"
    );
}

/// A settled pending checkout with no operation of its own (a follow's)
/// records the operation it was made at, not the working copy's older
/// one. Otherwise writes recorded with the fallback would be written on an
/// operation where the working copy's commit isn't visible, and the
/// workspace's `@` would lose them.
#[tokio::test(flavor = "multi_thread")]
async fn test_settled_follow_records_its_operation() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let store = harness.repo().store().clone();
    let moved = harness.set_wc_tree_behind_jjfsd(crate::vfs::testutil::write_tree(
        &store,
        &[("a", Content::File(b"a\n")), ("m", Content::File(b"m\n"))],
    ));
    // A follow's checkout reached jjfsd, but recording it failed.
    harness
        .load_backing_workspace()
        .working_copy()
        .downcast_ref::<crate::vfs::working_copy::VfsWorkingCopy>()
        .unwrap()
        .record_pending(crate::vfs::working_copy::Pending {
            operation_id: None,
            at_operation_id: Some(harness.repo().op_id().clone()),
            root: root_of(&moved.tree()),
            tree: moved.tree(),
            commit_id: Some(moved.id().clone()),
            kind: crate::vfs::working_copy::PendingKind::Snapshot,
            base_tree: None,
            transaction_id: None,
            instance_id: None,
            writes_elsewhere: false,
        })
        .unwrap();
    jjfsd.root = root_of(&moved.tree());
    // Then another workspace abandons `@`.
    let repo = harness.repo();
    let mut tx = repo.start_transaction();
    tx.repo_mut().record_abandoned_commit(&moved);
    tx.repo_mut().rebase_descendants().block_on().unwrap();
    tx.commit("test: abandon @ elsewhere").block_on().unwrap();

    let entry = written(&mut jjfsd, "b", b"b\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 3, vec![entry]).await;
    answer_checkout(&mut jjfsd).await;
    snapshot.await.unwrap();
    assert_eq!(harness.wc_commit().change_id(), moved.change_id());
    assert_eq!(harness.wc_files(), ["a", "b", "m"]);
}

mod conflict_markers {
    use futures::AsyncReadExt as _;
    use jj_lib::backend::TreeValue;
    use jj_lib::merged_tree::MergedTree;
    use jj_lib::repo::Repo as _;
    use jj_lib::repo_path::RepoPath;
    use jjfsd_proto::v1alpha;
    use jjfsd_proto::v1alpha::changed_entry::Kind;
    use pollster::FutureExt as _;

    use super::answer_checkout;
    use super::answer_snapshot;
    use crate::vfs::testutil::Harness;
    use crate::vfs::testutil::ScriptedJjfsd;
    use crate::vfs::testutil::changed;

    /// The bytes jjfsd serves for `conflicted`: the flattened file.
    async fn served_conflicted(harness: &Harness) -> String {
        let store = harness.repo().store().clone();
        let flat_id = crate::vfs::flatten::flatten(&harness.wc_commit().tree())
            .await
            .unwrap();
        let flat = MergedTree::new(
            store.clone(),
            jj_lib::merge::Merge::resolved(flat_id),
            jj_lib::conflict_labels::ConflictLabels::unlabeled(),
        );
        let path = RepoPath::from_internal_string("conflicted").unwrap();
        let value = flat
            .path_value(path)
            .await
            .unwrap()
            .into_resolved()
            .unwrap();
        let Some(TreeValue::File { id, .. }) = value else {
            panic!("not a file: {value:?}");
        };
        let mut content = vec![];
        store
            .read_file(path, &id)
            .await
            .unwrap()
            .read_to_end(&mut content)
            .await
            .unwrap();
        String::from_utf8(content).unwrap()
    }

    /// Saves `content` to `conflicted` in the mount, snapshots, and returns
    /// whether `conflicted` is still a conflict in @.
    async fn save_conflicted(content: impl Fn(&str) -> String) -> bool {
        let harness = Harness::new().await;
        harness.set_conflicted_wc();
        let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
        let served = served_conflicted(&harness).await;
        eprintln!("--- served by the mount ---\n{served}---");
        let saved = content(&served);
        eprintln!("--- saved by the user ---\n{saved}---");
        let file = jjfsd.write_file(saved.as_bytes()).await;
        let snapshot = harness.snapshot();
        answer_snapshot(
            &mut jjfsd,
            1,
            vec![changed(
                "conflicted",
                Kind::File(v1alpha::changed_entry::File {
                    file_id: file,
                    executable: false,
                }),
            )],
        )
        .await;
        answer_checkout(&mut jjfsd).await;
        snapshot.await.unwrap();
        let value = harness
            .wc_commit()
            .tree()
            .path_value(RepoPath::from_internal_string("conflicted").unwrap())
            .block_on()
            .unwrap();
        eprintln!("--- @'s value at `conflicted` after the snapshot ---\n{value:?}");
        !value.is_resolved()
    }

    /// Re-saving the served file unchanged (an editor's save, `touch` + rewrite).
    #[tokio::test(flavor = "multi_thread")]
    async fn test_resave_unchanged_keeps_conflict() {
        assert!(
            save_conflicted(|served| served.to_owned()).await,
            "conflict was resolved into marker text"
        );
    }

    /// Editing one side inside the markers.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_edit_one_side_keeps_conflict() {
        assert!(
            save_conflicted(|served| served.replace("right\n", "RIGHT\n")).await,
            "conflict was resolved into marker text"
        );
    }

    /// A snapshot's reads of uploaded files are counted as fetches: on a
    /// backend without object headers, checking that an uploaded file
    /// exists opens it (no bytes read), and a file saved at a conflicted
    /// path is read again to parse its markers.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_snapshot_reads_are_counted_as_fetches() {
        let harness = Harness::new().await;
        harness.set_conflicted_wc();
        let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
        let saved = served_conflicted(&harness)
            .await
            .replace("right\n", "RIGHT\n");
        let conflicted = jjfsd.write_file(saved.as_bytes()).await;
        let plain = jjfsd.write_file(b"plain\n").await;
        let before = harness.daemon().stats.snapshot();
        let snapshot = harness.snapshot();
        let file = |file_id| {
            Kind::File(v1alpha::changed_entry::File {
                file_id,
                executable: false,
            })
        };
        answer_snapshot(
            &mut jjfsd,
            1,
            vec![
                changed("conflicted", file(conflicted)),
                changed("plain", file(plain)),
            ],
        )
        .await;
        answer_checkout(&mut jjfsd).await;
        snapshot.await.unwrap();
        let after = harness.daemon().stats.snapshot();
        let fetches = |stats: &jj_daemon_api::debug_v1alpha::GetStatsResponse, path: &str| {
            stats
                .fetches
                .get(path)
                .map_or((0, 0), |fetch| (fetch.count, fetch.bytes))
        };
        assert_eq!(fetches(&before, "conflicted"), (0, 0));
        assert_eq!(
            fetches(&after, "conflicted"),
            (2, saved.len() as u64),
            "checked, then read for its markers"
        );
        assert_eq!(fetches(&after, "plain"), (1, 0), "checked only");
    }
}

/// More cases of conflicted files saved in the mount: moved directories,
/// resolved markers, executable files, and longer conflict markers.
mod conflict_markers_cases {
    use futures::AsyncReadExt as _;
    use jj_lib::backend::MergedTreeValue;
    use jj_lib::backend::TreeValue;
    use jj_lib::conflict_labels::ConflictLabels;
    use jj_lib::merge::Merge;
    use jj_lib::merged_tree::MergedTree;
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::repo::Repo as _;
    use jj_lib::repo_path::RepoPath;
    use jjfsd_proto::v1alpha;
    use jjfsd_proto::v1alpha::changed_entry::Kind;
    use pollster::FutureExt as _;

    use super::answer_checkout;
    use super::answer_snapshot;
    use crate::vfs::testutil::Content;
    use crate::vfs::testutil::Harness;
    use crate::vfs::testutil::ScriptedJjfsd;
    use crate::vfs::testutil::changed;
    use crate::vfs::testutil::write_tree;

    /// Makes `default`'s working copy a three-sided conflict at `path`, with
    /// the contents `left`, `base` and `right`, executable if `executable`.
    fn set_conflict(
        harness: &Harness,
        path: &str,
        [left, base, right]: [&[u8]; 3],
        executable: bool,
    ) -> MergedTree {
        let store = harness.repo().store().clone();
        let tree = |content: &[u8]| {
            let content = if executable {
                Content::Executable(content)
            } else {
                Content::File(content)
            };
            write_tree(
                &store,
                &[(path, content), ("same", Content::File(b"same\n"))],
            )
            .tree_ids()
            .as_resolved()
            .unwrap()
            .clone()
        };
        let conflicted = MergedTree::new(
            store.clone(),
            Merge::from_vec(vec![tree(left), tree(base), tree(right)]),
            ConflictLabels::unlabeled(),
        );
        harness.set_wc_tree(conflicted).tree()
    }

    /// The flattened tree jjfsd serves for `default`'s working copy.
    async fn served_tree(harness: &Harness) -> MergedTree {
        let flat_id = crate::vfs::flatten::flatten(&harness.wc_commit().tree())
            .await
            .unwrap();
        MergedTree::new(
            harness.repo().store().clone(),
            Merge::resolved(flat_id),
            ConflictLabels::unlabeled(),
        )
    }

    /// The resolved value jjfsd serves at `path`.
    async fn served_value(harness: &Harness, path: &str) -> TreeValue {
        served_tree(harness)
            .await
            .path_value(RepoPath::from_internal_string(path).unwrap())
            .await
            .unwrap()
            .into_resolved()
            .unwrap()
            .unwrap()
    }

    /// The text jjfsd serves for the file at `path`.
    async fn served_text(harness: &Harness, path: &str) -> String {
        let TreeValue::File { id, .. } = served_value(harness, path).await else {
            panic!("not a file");
        };
        let mut content = vec![];
        harness
            .repo()
            .store()
            .read_file(RepoPath::from_internal_string(path).unwrap(), &id)
            .await
            .unwrap()
            .read_to_end(&mut content)
            .await
            .unwrap();
        String::from_utf8(content).unwrap()
    }

    /// Snapshots `entries` and returns @'s value at `path` afterwards.
    async fn snapshot(
        harness: &Harness,
        jjfsd: &mut ScriptedJjfsd,
        entries: Vec<v1alpha::ChangedEntry>,
        path: &str,
    ) -> MergedTreeValue {
        let snapshot = harness.snapshot();
        answer_snapshot(jjfsd, 1, entries).await;
        answer_checkout(jjfsd).await;
        snapshot.await.unwrap();
        let value = harness
            .wc_commit()
            .tree()
            .path_value(RepoPath::from_internal_string(path).unwrap())
            .block_on()
            .unwrap();
        eprintln!("--- @'s value at `{path}` after the snapshot ---\n{value:?}");
        value
    }

    fn file(id: Vec<u8>, executable: bool) -> Kind {
        Kind::File(v1alpha::changed_entry::File {
            file_id: id,
            executable,
        })
    }

    /// The value at `path` in `tree`.
    fn value_at(tree: &MergedTree, path: &str) -> MergedTreeValue {
        tree.path_value(RepoPath::from_internal_string(path).unwrap())
            .block_on()
            .unwrap()
    }

    /// Renaming a directory that holds a conflicted file keeps the conflict
    /// at the new path.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_move_directory_keeps_conflict() {
        let harness = Harness::new().await;
        let before = set_conflict(
            &harness,
            "dir/conflicted",
            [b"left\n", b"base\n", b"right\n"],
            false,
        );
        let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
        let TreeValue::Tree(flat_dir) = served_value(&harness, "dir").await else {
            panic!("not a tree");
        };
        let value = snapshot(
            &harness,
            &mut jjfsd,
            vec![
                changed("dir", Kind::Deleted(v1alpha::changed_entry::Deleted {})),
                changed(
                    "moved",
                    Kind::Tree(v1alpha::TreeRef {
                        tree_id: flat_dir.to_bytes(),
                    }),
                ),
            ],
            "moved/conflicted",
        )
        .await;
        assert!(
            !value.is_resolved(),
            "conflict was resolved into marker text"
        );
        assert_eq!(value, value_at(&before, "dir/conflicted"));
        assert!(value_at(&harness.wc_commit().tree(), "dir/conflicted").is_absent());
    }

    /// Renaming a directory with a conflicted file, then editing one side
    /// of the file at its new path, keeps a conflict there.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_move_directory_then_edit_keeps_conflict() {
        let harness = Harness::new().await;
        set_conflict(
            &harness,
            "dir/conflicted",
            [b"left\n", b"base\n", b"right\n"],
            false,
        );
        let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
        let TreeValue::Tree(flat_dir) = served_value(&harness, "dir").await else {
            panic!("not a tree");
        };
        let edited = served_text(&harness, "dir/conflicted")
            .await
            .replace("right\n", "RIGHT\n");
        let edited = jjfsd.write_file(edited.as_bytes()).await;
        let value = snapshot(
            &harness,
            &mut jjfsd,
            vec![
                changed("dir", Kind::Deleted(v1alpha::changed_entry::Deleted {})),
                changed(
                    "moved",
                    Kind::Tree(v1alpha::TreeRef {
                        tree_id: flat_dir.to_bytes(),
                    }),
                ),
                changed("moved/conflicted", file(edited, false)),
            ],
            "moved/conflicted",
        )
        .await;
        assert!(
            !value.is_resolved(),
            "conflict was resolved into marker text"
        );
        assert_eq!(
            terms(&harness, &value).await,
            opt(&[Some("left\n"), Some("base\n"), Some("RIGHT\n")])
        );
    }

    /// Removing the markers resolves the conflict, as in stock jj.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_remove_markers_resolves_conflict() {
        let harness = Harness::new().await;
        set_conflict(
            &harness,
            "conflicted",
            [b"left\n", b"base\n", b"right\n"],
            false,
        );
        let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
        let resolved = jjfsd.write_file(b"resolved\n").await;
        let value = snapshot(
            &harness,
            &mut jjfsd,
            vec![changed("conflicted", file(resolved.clone(), false))],
            "conflicted",
        )
        .await;
        let Ok(Some(TreeValue::File { id, executable, .. })) = value.into_resolved() else {
            panic!("not resolved to a file");
        };
        assert_eq!(id.to_bytes(), resolved);
        assert!(!executable);
    }

    /// Re-saving a conflicted executable file unchanged keeps the conflict
    /// and its executable bit.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_resave_executable_keeps_conflict() {
        let harness = Harness::new().await;
        let before = set_conflict(
            &harness,
            "conflicted",
            [b"left\n", b"base\n", b"right\n"],
            true,
        );
        let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
        let served = served_text(&harness, "conflicted").await;
        let saved = jjfsd.write_file(served.as_bytes()).await;
        let value = snapshot(
            &harness,
            &mut jjfsd,
            vec![changed("conflicted", file(saved, true))],
            "conflicted",
        )
        .await;
        assert!(
            !value.is_resolved(),
            "conflict was resolved into marker text"
        );
        assert_eq!(value, value_at(&before, "conflicted"));
    }

    /// Sides that contain lines like conflict markers are served with longer
    /// markers; editing one side keeps the conflict, with the sides read
    /// back at that length.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_longer_markers_keep_conflict() {
        let harness = Harness::new().await;
        // Each side has a line like a conflict marker, inside the conflict.
        let left: &[u8] = b"left\n<<<<<<< left\n";
        let base: &[u8] = b"base\n======= base\n";
        let right: &[u8] = b"right\n>>>>>>> right\n";
        let before = set_conflict(&harness, "conflicted", [left, base, right], false);
        let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
        let served = served_text(&harness, "conflicted").await;
        eprintln!("--- served by the mount ---\n{served}---");
        assert!(
            served.contains("<<<<<<<<<<< "),
            "served with longer markers"
        );
        // Unchanged: the same conflict.
        let saved = jjfsd.write_file(served.as_bytes()).await;
        let value = snapshot(
            &harness,
            &mut jjfsd,
            vec![changed("conflicted", file(saved, false))],
            "conflicted",
        )
        .await;
        assert!(
            !value.is_resolved(),
            "conflict was resolved into marker text"
        );
        assert_eq!(value, value_at(&before, "conflicted"));
        // One side edited: still a conflict, with three sides.
        let served = served_text(&harness, "conflicted").await;
        let saved = jjfsd
            .write_file(served.replacen("right\n", "RIGHT\n", 1).as_bytes())
            .await;
        let value = snapshot(
            &harness,
            &mut jjfsd,
            vec![changed("conflicted", file(saved, false))],
            "conflicted",
        )
        .await;
        assert!(
            !value.is_resolved(),
            "conflict was resolved into marker text"
        );
        assert_eq!(
            terms(&harness, &value).await,
            opt(&[
                Some("left\n<<<<<<< left\n"),
                Some("base\n======= base\n"),
                Some("RIGHT\n>>>>>>> right\n"),
            ])
        );
    }

    /// The content of each term of `value`, in order: for a three-sided
    /// conflict, left, base, right.
    async fn terms(harness: &Harness, value: &MergedTreeValue) -> Vec<Option<String>> {
        let store = harness.repo().store().clone();
        let mut terms = vec![];
        for term in value {
            terms.push(match term {
                None => None,
                Some(TreeValue::File { id, .. }) => {
                    let mut content = vec![];
                    store
                        .read_file(RepoPath::root(), id)
                        .await
                        .unwrap()
                        .read_to_end(&mut content)
                        .await
                        .unwrap();
                    Some(String::from_utf8(content).unwrap())
                }
                Some(other) => panic!("not a file: {other:?}"),
            });
        }
        terms
    }

    /// Makes `default`'s working copy the three-sided conflict between the
    /// trees with `files`: left, base, right.
    fn set_trees(harness: &Harness, files: [&[(&str, Content<'_>)]; 3]) -> MergedTree {
        let store = harness.repo().store().clone();
        let ids: Vec<_> = files
            .iter()
            .map(|files| {
                write_tree(&store, files)
                    .tree_ids()
                    .as_resolved()
                    .unwrap()
                    .clone()
            })
            .collect();
        let tree = MergedTree::new(store, Merge::from_vec(ids), ConflictLabels::unlabeled());
        harness.set_wc_tree(tree).tree()
    }

    /// Saves `content` at `path` and snapshots; returns @'s value there.
    async fn save(
        harness: &Harness,
        jjfsd: &mut ScriptedJjfsd,
        path: &str,
        content: &str,
    ) -> MergedTreeValue {
        let id = jjfsd.write_file(content.as_bytes()).await;
        snapshot(harness, jjfsd, vec![changed(path, file(id, false))], path).await
    }

    fn opt(terms: &[Option<&str>]) -> Vec<Option<String>> {
        terms.iter().map(|term| term.map(str::to_owned)).collect()
    }

    /// Editing one side keeps the other sides as they were.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_edit_one_side_changes_only_that_side() {
        let harness = Harness::new().await;
        set_conflict(
            &harness,
            "conflicted",
            [b"left\n", b"base\n", b"right\n"],
            false,
        );
        let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
        let served = served_text(&harness, "conflicted").await;
        let value = save(
            &harness,
            &mut jjfsd,
            "conflicted",
            &served.replace("right\n", "RIGHT\n"),
        )
        .await;
        assert_eq!(
            terms(&harness, &value).await,
            opt(&[Some("left\n"), Some("base\n"), Some("RIGHT\n")])
        );
    }

    /// Editing, snapshotting and editing again keeps the conflict, with both
    /// edits.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_second_edit_keeps_conflict() {
        let harness = Harness::new().await;
        set_conflict(
            &harness,
            "conflicted",
            [b"left\n", b"base\n", b"right\n"],
            false,
        );
        let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
        let served = served_text(&harness, "conflicted").await;
        save(
            &harness,
            &mut jjfsd,
            "conflicted",
            &served.replace("right\n", "RIGHT\n"),
        )
        .await;
        let served = served_text(&harness, "conflicted").await;
        let value = save(
            &harness,
            &mut jjfsd,
            "conflicted",
            &served.replace("left\n", "LEFT\n"),
        )
        .await;
        assert_eq!(
            terms(&harness, &value).await,
            opt(&[Some("LEFT\n"), Some("base\n"), Some("RIGHT\n")])
        );
    }

    /// A modify/delete conflict keeps its absent side when re-saved
    /// unchanged and when its present side is edited.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_modify_delete_keeps_absent_side() {
        let harness = Harness::new().await;
        let before = set_trees(
            &harness,
            [
                &[("conflicted", Content::File(b"left\n"))],
                &[("conflicted", Content::File(b"base\n"))],
                &[("same", Content::File(b"same\n"))],
            ],
        );
        let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
        let served = served_text(&harness, "conflicted").await;
        let value = save(&harness, &mut jjfsd, "conflicted", &served).await;
        assert_eq!(value, value_at(&before, "conflicted"));
        let value = save(
            &harness,
            &mut jjfsd,
            "conflicted",
            &served.replace("left\n", "LEFT\n"),
        )
        .await;
        assert_eq!(
            terms(&harness, &value).await,
            opt(&[Some("LEFT\n"), Some("base\n"), None])
        );
    }

    const TWO_HUNKS: [&[u8]; 3] = [
        b"a\nleft\nb\nc\nleft2\nd\n",
        b"a\nbase\nb\nc\nbase2\nd\n",
        b"a\nright\nb\nc\nright2\nd\n",
    ];

    /// A broken first hunk (its start marker deleted) becomes text in every
    /// side, as stock jj parses it; the intact second hunk stays a conflict.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_broken_marker_keeps_other_hunk() {
        let harness = Harness::new().await;
        set_conflict(&harness, "conflicted", TWO_HUNKS, false);
        let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
        let served = served_text(&harness, "conflicted").await;
        let saved = served.replacen("<<<<<<< conflict 1 of 2\n", "", 1);
        let value = save(&harness, &mut jjfsd, "conflicted", &saved).await;
        let broken = &saved[..saved.find("b\nc\n").unwrap()];
        assert_eq!(
            terms(&harness, &value).await,
            opt(&[
                Some(&format!("{broken}b\nc\nleft2\nd\n")),
                Some(&format!("{broken}b\nc\nbase2\nd\n")),
                Some(&format!("{broken}b\nc\nright2\nd\n")),
            ])
        );
    }

    /// KNOWN LIMITATION, asserted so that a fix flips this test on purpose:
    /// after a save that lengthens the served markers, a save of the
    /// editor's older buffer, with the shorter markers, resolves the conflict
    /// into that marker text. Stock jj keeps the conflict, since it parses
    /// with the marker length it materialized; the fix is to remember the
    /// served marker length per path.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_stale_buffer_with_shorter_markers_resolves_known_limitation() {
        let harness = Harness::new().await;
        set_conflict(&harness, "conflicted", TWO_HUNKS, false);
        let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
        let served = served_text(&harness, "conflicted").await;
        let buffer = served.replacen("<<<<<<< conflict 1 of 2\n", "", 1);
        save(&harness, &mut jjfsd, "conflicted", &buffer).await;
        assert!(
            served_text(&harness, "conflicted")
                .await
                .contains("<<<<<<<<<<< "),
            "served again with longer markers"
        );
        let buffer = buffer.replacen("d\n", "D\n", 1);
        let value = save(&harness, &mut jjfsd, "conflicted", &buffer).await;
        assert!(
            value.is_resolved(),
            "the limitation is fixed: flip this test"
        );
        assert_eq!(terms(&harness, &value).await, opt(&[Some(&buffer)]));
    }

    /// Resolving to a side that itself holds a complete conflict block with
    /// 7-character markers (a test fixture, say), by removing the longer
    /// served markers, resolves the file to exactly that side, as in stock
    /// jj.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_resolve_to_side_with_marker_block() {
        let harness = Harness::new().await;
        let left = "x\n<<<<<<< a\nfoo\n||||||| base\nb\n=======\nbar\n>>>>>>> b\ny\n";
        set_conflict(
            &harness,
            "conflicted",
            [left.as_bytes(), b"x\nbase\ny\n", b"x\nright\ny\n"],
            false,
        );
        let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
        assert!(
            served_text(&harness, "conflicted")
                .await
                .contains("<<<<<<<<<<< "),
            "served with longer markers"
        );
        let value = save(&harness, &mut jjfsd, "conflicted", left).await;
        assert!(value.is_resolved(), "the conflict stayed");
        assert_eq!(terms(&harness, &value).await, opt(&[Some(left)]));
    }

    /// Copying a conflicted directory (`cp -r`: no deletion) gives plain
    /// files at the copy, as stock jj does for a copied file, and keeps the
    /// original conflict.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_copy_directory_gives_plain_files() {
        let harness = Harness::new().await;
        let before = set_conflict(
            &harness,
            "dir/conflicted",
            [b"left\n", b"base\n", b"right\n"],
            false,
        );
        let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
        let served = served_value(&harness, "dir/conflicted").await;
        let TreeValue::Tree(flat_dir) = served_value(&harness, "dir").await else {
            panic!("not a tree");
        };
        let value = snapshot(
            &harness,
            &mut jjfsd,
            vec![changed(
                "copy",
                Kind::Tree(v1alpha::TreeRef {
                    tree_id: flat_dir.to_bytes(),
                }),
            )],
            "copy/conflicted",
        )
        .await;
        assert_eq!(value, Merge::normal(served));
        assert_eq!(
            value_at(&harness.wc_commit().tree(), "dir/conflicted"),
            value_at(&before, "dir/conflicted")
        );
    }

    /// A clean directory with the same content as the flattened form of a
    /// conflicted one stays clean when moved.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_move_clean_lookalike_directory_stays_clean() {
        let harness = Harness::new().await;
        set_conflict(
            &harness,
            "dir/conflicted",
            [b"left\n", b"base\n", b"right\n"],
            false,
        );
        let text = served_text(&harness, "dir/conflicted").await;
        let flat = || Content::File(text.as_bytes());
        set_trees(
            &harness,
            [
                &[
                    ("dir/conflicted", Content::File(b"left\n")),
                    ("copy/conflicted", flat()),
                ],
                &[
                    ("dir/conflicted", Content::File(b"base\n")),
                    ("copy/conflicted", flat()),
                ],
                &[
                    ("dir/conflicted", Content::File(b"right\n")),
                    ("copy/conflicted", flat()),
                ],
            ],
        );
        let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
        let TreeValue::Tree(copy_dir) = served_value(&harness, "copy").await else {
            panic!("not a tree");
        };
        let TreeValue::Tree(flat_dir) = served_value(&harness, "dir").await else {
            panic!("not a tree");
        };
        assert_eq!(copy_dir, flat_dir, "the lookalike has the flattened id");
        let value = snapshot(
            &harness,
            &mut jjfsd,
            vec![
                changed("copy", Kind::Deleted(v1alpha::changed_entry::Deleted {})),
                changed(
                    "moved",
                    Kind::Tree(v1alpha::TreeRef {
                        tree_id: copy_dir.to_bytes(),
                    }),
                ),
            ],
            "moved/conflicted",
        )
        .await;
        assert_eq!(terms(&harness, &value).await, opt(&[Some(&text)]));
        assert!(!value_at(&harness.wc_commit().tree(), "dir/conflicted").is_resolved());
    }
}

/// Runs a command whose strict checkout's answer is lost: the command's
/// operation ("new empty commit", an empty tree) is left unpublished, and
/// the working copy's pending record holds the checkout's root. Returns
/// the root jjfsd served before (the working copy's tree) and the
/// checkout's root.
async fn lose_checkout_answer(harness: &Harness) -> (Vec<u8>, Vec<u8>) {
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let before = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(harness).await;
    let old_root = jjfsd.root.clone();
    let daemon = harness.daemon().clone();
    let workspace_ref = harness.workspace.clone();
    let command = tokio::task::spawn_blocking(move || {
        let entry = crate::vfs::registry_entry(&daemon, &workspace_ref).unwrap();
        let invocation = crate::vfs::background_invocation(&daemon, &entry).unwrap();
        let cached = daemon.workspaces.get(&invocation).unwrap();
        let mut workspace = daemon.workspaces.lock(&cached).unwrap();
        let repo = workspace
            .repo_loader()
            .load_at_head(None)
            .block_on()
            .unwrap();
        let name = workspace.workspace_name().to_owned();
        let mut tx = repo.start_transaction();
        let root_commit = repo.store().root_commit_id().clone();
        let new = tx
            .repo_mut()
            .new_commit(vec![root_commit], repo.store().empty_merged_tree())
            .set_description("new")
            .write()
            .block_on()
            .unwrap();
        tx.repo_mut().set_wc_commit(name, new.id().clone()).unwrap();
        tx.repo_mut().rebase_descendants().block_on().unwrap();
        let mut publishing = false;
        let result = crate::publish::publish(
            tx,
            "new empty commit",
            &mut workspace,
            &invocation,
            None,
            before_publish(&daemon, &invocation),
            || publishing = true,
        );
        (result.map(drop), publishing)
    });
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    assert_eq!(request.keep_entries_after_gen, None);
    drop(jjfsd);
    let (result, publishing) = command.await.unwrap();
    let err = result.unwrap_err();
    assert_eq!(err.reason, "VFS_CHECKOUT_UNCERTAIN", "{err:?}");
    assert!(
        publishing,
        "an uncertain checkout makes the result unresolved"
    );
    assert_eq!(harness.repo().op_id(), &before);
    assert_eq!(pending_root(harness), Some(request.root_tree_id.clone()));
    (old_root, request.root_tree_id)
}

/// A command's strict checkout whose answer is lost: the command's
/// operation is left unpublished and its result is uncertain (the publish
/// started); the re-attach with the new tree publishes it.
#[tokio::test(flavor = "multi_thread")]
async fn test_command_checkout_answer_lost_is_published_on_reattach() {
    let harness = Harness::new().await;
    let (_, new_root) = lose_checkout_answer(&harness).await;
    let _jjfsd = ScriptedJjfsd::try_attach_at(&harness, new_root)
        .await
        .unwrap();
    let repo = harness.repo();
    assert_eq!(repo.operation().metadata().description, "new empty commit");
    assert_eq!(harness.wc_files(), Vec::<String>::new());
    assert_eq!(pending_root(&harness), None);
    assert_eq!(
        harness
            .load_backing_workspace()
            .working_copy()
            .operation_id(),
        repo.op_id()
    );
}

/// Takes the workspace's command lock, as a command does, and holds it
/// until the returned sender is dropped.
async fn hold_command_lock(
    harness: &Harness,
) -> (std::sync::mpsc::Sender<()>, std::thread::JoinHandle<()>) {
    let lock = harness
        .daemon()
        .vfs
        .command_lock_of(&crate::vfs::key_of(&harness.workspace));
    let (locked_tx, locked_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let holder = std::thread::spawn(move || {
        let _command = crate::vfs::lock_command(&lock);
        locked_tx.send(()).unwrap();
        release_rx.recv().ok();
    });
    locked_rx.await.unwrap();
    (release_tx, holder)
}

/// How many takes of a command lock found it held so far.
fn lock_waiters(harness: &Harness) -> u64 {
    harness
        .daemon()
        .stats
        .command_lock_waiters
        .load(std::sync::atomic::Ordering::SeqCst)
}

/// Waits until `count` takes of a command lock found it held.
async fn wait_for_lock_waiters(harness: &Harness, count: u64) {
    let daemon = harness.daemon().clone();
    tokio::task::spawn_blocking(move || {
        crate::stats::tests::wait_for_command_lock_waiters(&daemon.stats, count);
    })
    .await
    .unwrap();
}

/// An attach that a newer one superseded while its reconcile waited for
/// the command lock changes nothing, whichever of the two takes the lock
/// first: the newer attach publishes the command's operation and gets the
/// session.
#[tokio::test(flavor = "multi_thread")]
async fn test_superseded_attach_changes_nothing() {
    let harness = Harness::new().await;
    let (old_root, new_root) = lose_checkout_answer(&harness).await;
    let waiters = lock_waiters(&harness);
    let (release, holder) = hold_command_lock(&harness).await;
    let mut stale = std::pin::pin!(ScriptedJjfsd::try_attach_at(&harness, old_root));
    tokio::select! {
        _ = &mut stale => panic!("the attach finished during a command"),
        () = wait_for_lock_waiters(&harness, waiters + 1) => {}
    }
    let mut fresh = std::pin::pin!(ScriptedJjfsd::try_attach_at(&harness, new_root));
    tokio::select! {
        _ = &mut stale => panic!("the attach finished during a command"),
        _ = &mut fresh => panic!("the attach finished during a command"),
        () = wait_for_lock_waiters(&harness, waiters + 2) => {}
    }
    drop(release);
    holder.join().unwrap();
    let (stale, fresh) = tokio::join!(stale, fresh);
    let Err(status) = stale else {
        panic!("the superseded attach succeeded");
    };
    assert_eq!(status.code(), Code::Aborted, "{status:?}");
    let mut fresh = fresh.unwrap();
    assert_eq!(pending_root(&harness), None);
    assert_eq!(
        harness.repo().operation().metadata().description,
        "new empty commit"
    );
    let snapshot = harness.snapshot();
    answer_snapshot(&mut fresh, 1, vec![]).await;
    snapshot.await.unwrap();
}

/// An attach that jjfsd gave up while its reconcile waited for the command
/// lock changes nothing when the reconcile takes the lock later.
#[tokio::test(flavor = "multi_thread")]
async fn test_cancelled_attach_changes_nothing() {
    let harness = Harness::new().await;
    let (old_root, new_root) = lose_checkout_answer(&harness).await;
    let before = harness.repo().op_id().clone();
    let waiters = lock_waiters(&harness);
    let waits = harness.daemon().stats.snapshot().command_lock_waits;
    let (release, holder) = hold_command_lock(&harness).await;
    let mut stale = Box::pin(ScriptedJjfsd::try_attach_at(&harness, old_root));
    tokio::select! {
        _ = &mut stale => panic!("the attach finished during a command"),
        () = wait_for_lock_waiters(&harness, waiters + 1) => {}
    }
    drop(stale);
    let mut attaching = harness.daemon().vfs.sessions.subscribe_attaching();
    tokio::time::timeout(
        std::time::Duration::from_secs(20),
        attaching.wait_for(|count| *count == 0),
    )
    .await
    .expect("the server did not drop the given-up attach")
    .unwrap();
    drop(release);
    holder.join().unwrap();
    // The reconcile counts its wait once it holds the lock; the lock is
    // free again once it is done.
    let daemon = harness.daemon().clone();
    let key = crate::vfs::key_of(&harness.workspace);
    tokio::task::spawn_blocking(move || {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        while daemon.stats.snapshot().command_lock_waits == waits {
            assert!(std::time::Instant::now() < deadline, "no reconcile ran");
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        drop(crate::vfs::lock_command(&daemon.vfs.command_lock_of(&key)));
    })
    .await
    .unwrap();
    assert_eq!(pending_root(&harness), Some(new_root));
    assert_eq!(harness.repo().op_id(), &before);
}

/// In jj-server: a snapshot with writes publishes its operation together
/// with the move of the workspace's record.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_snapshot_moves_the_record() {
    let harness = Harness::new_server().await;
    let record = harness.record_operation();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let entry = written(&mut jjfsd, "a", b"a\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    answer_checkout(&mut jjfsd).await;
    let repo = snapshot.await.unwrap();
    assert_eq!(harness.wc_files(), ["a"]);
    assert_ne!(harness.record_operation(), record, "the record moved");
    assert_eq!(harness.record_operation(), repo.op_id().as_bytes());
}

/// In jj-server: a snapshot's checkout is applied but its answer lost, and
/// jj-daemon's own work then runs as another user (a command from another
/// environment came in meanwhile). The re-attach with the new tree still
/// publishes the snapshot and moves the record: the record is still where
/// the snapshot found it, whichever user publishes.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_reattach_as_another_user_publishes_the_pending_checkout() {
    let harness = Harness::new_server().await;
    let before = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let file = jjfsd.write_file(b"a\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(
        &mut jjfsd,
        1,
        vec![changed(
            "a",
            Kind::File(v1alpha::changed_entry::File {
                file_id: file,
                executable: false,
            }),
        )],
    )
    .await;
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    drop(jjfsd);
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, "VFS_CHECKOUT_UNCERTAIN", "{err:?}");
    assert_eq!(harness.repo().op_id(), &before, "not published yet");

    harness.set_user_email("another.user@example.com");
    let attached = ScriptedJjfsd::try_attach_at(&harness, request.root_tree_id.clone()).await;
    assert!(attached.is_ok(), "{:?}", attached.err());
    assert_eq!(
        harness.repo().operation().metadata().description,
        "snapshot working copy"
    );
    assert_eq!(pending_root(&harness), None);
}

/// In jj-server: the snapshot checked the record, then failed before it
/// asked jjfsd to check out (recording the pending checkout failed). The
/// record doesn't move: nothing was published.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_failure_after_the_check_leaves_the_record() {
    let harness = Harness::new_server().await;
    let before = harness.repo().op_id().clone();
    let record = harness.record_operation();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let file = jjfsd.write_file(b"a\n").await;
    // Writing the VFS state goes through a temporary file in this
    // directory, which can't be created while it is read-only.
    let state_dir = harness.backing.join(".jj").join("working_copy");
    let set_mode = |mode| {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&state_dir, std::fs::Permissions::from_mode(mode)).unwrap();
    };
    set_mode(0o555);
    let snapshot = harness.snapshot();
    answer_snapshot(
        &mut jjfsd,
        1,
        vec![changed(
            "a",
            Kind::File(v1alpha::changed_entry::File {
                file_id: file,
                executable: false,
            }),
        )],
    )
    .await;
    let err = snapshot.await.unwrap_err();
    set_mode(0o755);
    assert!(err.message.contains("vfs_state.toml"), "{err:?}");
    jjfsd.expect_no_request().await;
    assert_eq!(harness.repo().op_id(), &before);
    assert_eq!(harness.record_operation(), record);
}

/// What jj-server itself holds, read with raw RPCs that bypass the stores
/// and their write batcher: jj-server's client library keeps small writes
/// in memory, shared by every store of the repository in this process,
/// until it flushes them, and the stores read them back from there. (The
/// RPCs may share the process's connections to jj-server; what matters is
/// that they don't go through the batcher.)
struct OnServer(jj_server_lib::util::JjServerConfig);

impl OnServer {
    fn of(harness: &Harness) -> Self {
        Self(harness.server_config())
    }

    /// Reads operation `id` and its view.
    fn operation(&self, id: &jj_lib::op_store::OperationId) -> Result<(), String> {
        let config = self.0.clone();
        let id = id.as_bytes().to_vec();
        jj_server_lib::util::run_async(move || async move {
            let mut client =
                jj_server_lib::util::connect_op_store_client(config.server_url.clone()).await?;
            let operation = client
                .read_operation(jj_server_common::op_store::ReadOperationRequest {
                    repo_id: config.repo_id.clone(),
                    operation_id: id,
                })
                .await?
                .into_inner()
                .operation
                .ok_or("no operation")?;
            client
                .read_view(jj_server_common::op_store::ReadViewRequest {
                    repo_id: config.repo_id.clone(),
                    view_id: operation.view_id,
                })
                .await?;
            Ok(())
        })
        .map_err(|err| err.to_string())
    }

    /// Reads commit `id` and its root trees.
    fn commit(&self, id: &jj_lib::backend::CommitId) -> Result<(), String> {
        let config = self.0.clone();
        let id = id.as_bytes().to_vec();
        jj_server_lib::util::run_async(move || async move {
            let project_id = config.effective_project_id().to_owned();
            let mut client =
                jj_server_lib::util::connect_backend_client(config.server_url.clone()).await?;
            let commit = client
                .read_commit(jj_server_common::backend::ReadCommitRequest {
                    project_id: project_id.clone(),
                    commit_id: id,
                })
                .await?
                .into_inner()
                .commit
                .ok_or("no commit")?;
            for tree_id in commit.root_tree_id {
                client
                    .read_tree(jj_server_common::backend::ReadTreeRequest {
                        project_id: project_id.clone(),
                        tree_id,
                        ..Default::default()
                    })
                    .await?;
            }
            Ok(())
        })
        .map_err(|err| err.to_string())
    }

    /// Reads root tree `id`.
    fn tree(&self, id: &[u8]) -> Result<(), String> {
        let config = self.0.clone();
        let id = id.to_vec();
        jj_server_lib::util::run_async(move || async move {
            let mut client =
                jj_server_lib::util::connect_backend_client(config.server_url.clone()).await?;
            client
                .read_tree(jj_server_common::backend::ReadTreeRequest {
                    project_id: config.effective_project_id().to_owned(),
                    tree_id: id,
                    ..Default::default()
                })
                .await?;
            Ok(())
        })
        .map_err(|err| err.to_string())
    }

    /// The content of file `id`.
    fn file(&self, id: &[u8]) -> Result<Vec<u8>, String> {
        let config = self.0.clone();
        let id = id.to_vec();
        jj_server_lib::util::run_async(move || async move {
            let mut client =
                jj_server_lib::util::connect_backend_client(config.server_url.clone()).await?;
            let mut chunks = client
                .read_file(jj_server_common::backend::ReadFileRequest {
                    project_id: config.effective_project_id().to_owned(),
                    file_id: id,
                    ..Default::default()
                })
                .await?
                .into_inner();
            let mut content = vec![];
            while let Some(chunk) = chunks.message().await? {
                content.extend(chunk.chunk);
            }
            Ok(content)
        })
        .map_err(|err| err.to_string())
    }
}

/// The pending checkout in the backing workspace's VFS state.
fn pending(harness: &Harness) -> crate::vfs::working_copy::Pending {
    let workspace = harness.load_backing_workspace();
    workspace
        .working_copy()
        .downcast_ref::<crate::vfs::working_copy::VfsWorkingCopy>()
        .unwrap()
        .pending()
        .expect("a pending checkout")
        .clone()
}

/// Asserts that jj-server holds the operation and the working-copy commit
/// of the pending checkout, which jjfsd has just been asked to apply.
fn assert_pending_on_server(harness: &Harness) {
    let pending = pending(harness);
    let server = OnServer::of(harness);
    let operation = pending.operation_id.expect("an operation to publish");
    if let Err(err) = server.operation(&operation) {
        panic!(
            "operation {} isn't on jj-server when jjfsd is asked to check out: {err}",
            operation.hex()
        );
    }
    let commit = pending.commit_id.expect("a working-copy commit");
    if let Err(err) = server.commit(&commit) {
        panic!(
            "commit {} isn't on jj-server when jjfsd is asked to check out: {err}",
            commit.hex()
        );
    }
}

/// In jj-server: when jjfsd is asked to check the snapshot's tree out, which
/// retires the writes the snapshot saw, everything the snapshot wrote is on
/// jj-server already: the commit and its tree, the operation and its view.
/// If jj-daemon died now, before its publish, nothing would be lost: jjfsd
/// no longer has the writes, so jj-server must.
///
/// The file is checked too, but it would be there anyway: it is uploaded
/// before the snapshot, whose load of the operation heads flushes it. The
/// commit and the operation are what the snapshot writes itself.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_holds_the_snapshot_before_jjfsd_retires_the_writes() {
    let harness = Harness::new_server().await;
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let file_id = jjfsd.write_file(b"a\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(
        &mut jjfsd,
        1,
        vec![changed(
            "a",
            Kind::File(v1alpha::changed_entry::File {
                file_id: file_id.clone(),
                executable: false,
            }),
        )],
    )
    .await;
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    assert_eq!(
        OnServer::of(&harness).file(&file_id).as_deref(),
        Ok(&b"a\n"[..]),
        "the file is on jj-server when jjfsd is asked to check out"
    );
    assert_pending_on_server(&harness);

    jjfsd
        .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
            request_id: request.request_id,
        }))
        .await;
    let repo = snapshot.await.unwrap();
    assert_eq!(harness.record_operation(), repo.op_id().as_bytes());
}

/// Runs a command, on a blocking thread, that makes `@` a new commit with
/// `files` and checks it out on jjfsd before it publishes, with the
/// workspace's claim on jj-server.
fn server_command(
    harness: &Harness,
    files: &'static [(&'static str, &'static [u8])],
) -> tokio::task::JoinHandle<Result<(), crate::error::DaemonError>> {
    let daemon = harness.daemon().clone();
    let workspace_ref = harness.workspace.clone();
    tokio::task::spawn_blocking(move || {
        let entry = crate::vfs::registry_entry(&daemon, &workspace_ref).unwrap();
        let invocation = crate::vfs::background_invocation(&daemon, &entry).unwrap();
        let cached = daemon.workspaces.get(&invocation).unwrap();
        let mut workspace = daemon.workspaces.lock(&cached).unwrap();
        let claim = crate::server::Claim::of(&workspace, &invocation.settings)
            .unwrap()
            .unwrap();
        let repo = workspace
            .repo_loader()
            .load_at_head(None)
            .block_on()
            .unwrap();
        let name = workspace.workspace_name().to_owned();
        let mut tx = repo.start_transaction();
        let store = repo.store().clone();
        let files: Vec<_> = files
            .iter()
            .map(|(path, content)| (*path, Content::File(content)))
            .collect();
        let tree = crate::vfs::testutil::write_tree(&store, &files);
        let new = tx
            .repo_mut()
            .new_commit(vec![store.root_commit_id().clone()], tree)
            .set_description("new")
            .write()
            .block_on()
            .unwrap();
        tx.repo_mut().set_wc_commit(name, new.id().clone()).unwrap();
        tx.repo_mut().rebase_descendants().block_on().unwrap();
        crate::publish::publish(
            tx,
            "new commit",
            &mut workspace,
            &invocation,
            Some(&claim),
            before_publish(&daemon, &invocation),
            || {},
        )
        .map(drop)
    })
}

/// Waits for `done`, during which jj-daemon must not ask jjfsd to check
/// out. If it does, the test fails, saying first whether the pending
/// checkout's operation and commit are on jj-server.
async fn no_checkout<T>(
    harness: &Harness,
    jjfsd: &mut ScriptedJjfsd,
    done: impl Future<Output = T>,
) -> T {
    match jjfsd.race(done).await {
        Ok(output) => output,
        Err(request) => {
            assert_pending_on_server(harness);
            panic!("jjfsd was asked to check out: {request:?}");
        }
    }
}

/// A [`crate::server::FlushFault`] for the harness's jj-server, until
/// dropped.
struct FaultyFlushes(String);

impl FaultyFlushes {
    fn new(harness: &Harness, fault: crate::server::FlushFault) -> Self {
        let url = harness.server_config().server_url;
        crate::server::FLUSH_FAULTS
            .lock()
            .unwrap()
            .push((url.clone(), fault));
        Self(url)
    }
}

impl Drop for FaultyFlushes {
    fn drop(&mut self) {
        crate::server::FLUSH_FAULTS
            .lock()
            .unwrap()
            .retain(|(url, _)| *url != self.0);
    }
}

/// In jj-server: a command's checkout goes to jjfsd only once the command's
/// commit and operation are on jj-server.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_holds_a_command_before_jjfsd_checks_it_out() {
    let harness = Harness::new_server().await;
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let command = server_command(&harness, &[("b", b"b\n")]);
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    assert_pending_on_server(&harness);

    jjfsd
        .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
            request_id: request.request_id,
        }))
        .await;
    command.await.unwrap().unwrap();
    assert_eq!(harness.wc_files(), ["b"]);
}

/// In jj-server: a command's objects can't be sent to jj-server, or the
/// flush leaves them off it (`fault`). The command fails before jjfsd is
/// asked to check out: nothing is pending or published, and the record
/// stays.
async fn command_with_faulty_flush(fault: crate::server::FlushFault) {
    let harness = Harness::new_server().await;
    let before = harness.repo().op_id().clone();
    let record = harness.record_operation();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let faulty = FaultyFlushes::new(&harness, fault);
    let command = server_command(&harness, &[("b", b"b\n")]);
    let err = no_checkout(&harness, &mut jjfsd, command)
        .await
        .unwrap()
        .unwrap_err();
    drop(faulty);
    assert_eq!(err.reason, crate::server::WRITES_NOT_ON_SERVER, "{err:?}");
    assert_eq!(pending_root(&harness), None);
    assert_eq!(harness.record_operation(), record, "the record stays");
    assert_eq!(harness.repo().op_id(), &before, "nothing was published");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_failed_flush_stops_a_command_checkout() {
    command_with_faulty_flush(crate::server::FlushFault::Fail).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_command_objects_missing_after_the_flush_stop_its_checkout() {
    command_with_faulty_flush(crate::server::FlushFault::SendNothing).await;
}

/// In jj-server: the snapshot's objects can't be sent to jj-server, or the
/// flush leaves them off it (`fault`). The snapshot fails before jjfsd is
/// asked to check out, so jjfsd keeps the writes, nothing is pending or
/// published, and the next snapshot (the throttle's retry) records them.
async fn snapshot_with_faulty_flush(fault: crate::server::FlushFault) {
    let harness = Harness::new_server().await;
    let record = harness.record_operation();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let entry = written(&mut jjfsd, "a", b"a\n").await;
    let faulty = FaultyFlushes::new(&harness, fault);
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry.clone()]).await;
    let err = no_checkout(&harness, &mut jjfsd, snapshot)
        .await
        .unwrap_err();
    drop(faulty);
    assert_eq!(err.reason, crate::server::WRITES_NOT_ON_SERVER, "{err:?}");
    assert_eq!(pending_root(&harness), None);
    assert_eq!(harness.record_operation(), record, "nothing was published");

    // The retry: jjfsd still has the writes, and one more made since (with
    // the test's fixed change ids and timestamps, the same writes alone
    // would make the very commit the failed attempt wrote).
    let later = jjfsd.write_file(b"b\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(
        &mut jjfsd,
        2,
        vec![
            entry,
            changed(
                "b",
                Kind::File(v1alpha::changed_entry::File {
                    file_id: later.clone(),
                    executable: false,
                }),
            ),
        ],
    )
    .await;
    answer_checkout(&mut jjfsd).await;
    let repo = snapshot.await.unwrap();
    assert_ne!(harness.record_operation(), record, "the record moved");
    assert_eq!(harness.record_operation(), repo.op_id().as_bytes());
    assert_eq!(harness.wc_files(), ["a", "b"]);
    assert_eq!(
        OnServer::of(&harness).file(&later).as_deref(),
        Ok(&b"b\n"[..]),
        "the later write is on jj-server"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_failed_flush_keeps_the_writes_in_jjfsd() {
    snapshot_with_faulty_flush(crate::server::FlushFault::Fail).await;
}

/// The flush succeeds but the snapshot's objects aren't on jj-server (as
/// when another flush of the repository's writes in this process was
/// refused for good and dropped them): jj-daemon finds them missing and
/// doesn't ask jjfsd to check out.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_objects_missing_after_the_flush_keep_the_writes_in_jjfsd() {
    snapshot_with_faulty_flush(crate::server::FlushFault::SendNothing).await;
}

/// In jj-server: another machine moves the record while jjfsd checks the
/// snapshot's tree out, so the publish is refused and the snapshot redoes
/// the merge on the new head; then the redo's objects can't be sent to
/// jj-server. The redo's checkout isn't sent: jjfsd keeps serving the
/// first tree, whose pending record stays, for the next snapshot or attach
/// to merge into the other machine's `@` (as
/// `test_server_reattach_on_the_refused_tree_keeps_the_writes` shows).
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_failed_flush_in_the_redo_keeps_the_first_checkout() {
    let harness = Harness::new_server().await;
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let entry = written(&mut jjfsd, "mine", b"mine\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    let ToJjfsd::CheckoutRequest(first) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    move_record_elsewhere(&harness, &[("theirs", Content::File(b"theirs\n"))]);
    let moved = harness.record_operation();
    let faulty = FaultyFlushes::new(&harness, crate::server::FlushFault::Fail);
    jjfsd
        .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
            request_id: first.request_id,
        }))
        .await;
    jjfsd.root = first.root_tree_id.clone();
    let err = no_checkout(&harness, &mut jjfsd, snapshot)
        .await
        .unwrap_err();
    drop(faulty);
    assert_eq!(err.reason, crate::server::WRITES_NOT_ON_SERVER, "{err:?}");
    assert_eq!(pending_root(&harness), Some(first.root_tree_id.clone()));
    assert_eq!(
        harness.record_operation(),
        moved,
        "nothing more was published"
    );
}

/// Another machine serving `default` rewrites `@` with `files` as its tree,
/// and publishes that together with the move of `default`'s record on
/// jj-server, as its jj-daemon does.
fn move_record_elsewhere(harness: &Harness, files: &[(&str, Content<'_>)]) {
    let workspace = harness.load_backing_workspace();
    let repo = harness.repo();
    let wc = harness.wc_commit();
    let tree = crate::vfs::testutil::write_tree(repo.store(), files);
    let mut tx = repo.start_transaction();
    async {
        tx.repo_mut()
            .rewrite_commit(&wc)
            .await
            .set_tree(tree)
            .write()
            .await
            .unwrap();
        tx.repo_mut().rebase_descendants().await.unwrap();
    }
    .block_on();
    let written = tx
        .write("test: snapshot on another machine")
        .block_on()
        .unwrap()
        .leave_unpublished();
    let claim = crate::server::Claim::of(&workspace, &crate::vfs::testutil::settings())
        .unwrap()
        .expect("a backing workspace in jj-server");
    let checked = claim.check(written.operation()).unwrap();
    claim.publish(&checked, written.operation()).unwrap();
}

/// In jj-server: the mount writes `mine` while another machine's snapshot
/// of the same workspace writes `theirs`. The other machine moves the
/// record after this snapshot checked it, while jjfsd checks the new tree
/// out, so the publish is refused. jjfsd has retired the writes by then,
/// so the snapshot loads the new head and merges the same writes into the
/// moved `@` again, checks that out and publishes it. Returns the `@` it
/// ends at.
async fn record_moved_during_checkout(
    mine: (&str, &[u8]),
    theirs: (&str, &[u8]),
) -> (Harness, jj_lib::commit::Commit) {
    let harness = Harness::new_server().await;
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let entry = written(&mut jjfsd, mine.0, mine.1).await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    let ToJjfsd::CheckoutRequest(first) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    move_record_elsewhere(&harness, &[(theirs.0, Content::File(theirs.1))]);
    let moved = harness.record_operation();
    jjfsd
        .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
            request_id: first.request_id,
        }))
        .await;
    jjfsd.root = first.root_tree_id.clone();
    // The redone merge, published without another checkout (jjfsd
    // retired the writes already), then checked out strictly.
    let second = answer_checkout(&mut jjfsd).await;
    let repo = snapshot.await.unwrap();

    let wc = harness.wc_commit();
    assert_eq!(second.root_tree_id, root_of(&wc.tree()));
    assert_eq!(first.keep_entries_after_gen, Some(1));
    assert_eq!(second.keep_entries_after_gen, None);
    assert_eq!(harness.repo().op_id(), repo.op_id(), "published");
    assert_eq!(
        harness.record_operation(),
        repo.op_id().as_bytes(),
        "the record moved with the publish"
    );
    assert!(
        repo.operation()
            .parent_ids()
            .iter()
            .any(|id| id.as_bytes() == moved),
        "built on the other machine's operation"
    );
    assert_eq!(pending_root(&harness), None);
    assert_eq!(
        recorded(&harness),
        (repo.op_id().clone(), root_of(&wc.tree()))
    );
    jjfsd.expect_no_request().await;
    (harness, wc)
}

/// In jj-server: a snapshot's checkout is applied but its answer lost,
/// then another machine moves the record before jjfsd attaches again. The
/// snapshot's operation can't be published as it is any more: the
/// re-attach merges it with the new head, keeping the writes in `@`, and
/// publishes that with the record's move instead of dropping it.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_reattach_after_the_record_moved_keeps_the_writes() {
    let harness = Harness::new_server().await;
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let entry = written(&mut jjfsd, "a", b"a\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    drop(jjfsd);
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, "VFS_CHECKOUT_UNCERTAIN", "{err:?}");
    move_record_elsewhere(&harness, &[("x", Content::File(b"x\n"))]);
    let moved = harness.record_operation();

    let attached = ScriptedJjfsd::try_attach_at(&harness, request.root_tree_id.clone()).await;
    assert!(attached.is_ok(), "{:?}", attached.err());
    assert_eq!(pending_root(&harness), None);
    let repo = harness.repo();
    assert_eq!(harness.record_operation(), repo.op_id().as_bytes());
    assert!(
        repo.operation()
            .parent_ids()
            .iter()
            .any(|id| id.as_bytes() == moved),
        "merged with the other machine's operation"
    );
    assert_eq!(
        harness.wc_files(),
        ["a", "x"],
        "the writes are merged into the other machine's @"
    );
    let wc = harness.wc_commit();
    assert_eq!(
        visible_of_change(&harness, &wc),
        [wc.id().clone()],
        "not divergent"
    );
    // The mount still shows the pending tree; the next snapshot follows @.
    assert_eq!(recorded(&harness).1, request.root_tree_id);
}

/// Whether the backing workspace's VFS state on disk records a pending
/// checkout, read from the file (the stores may be unreachable).
fn pending_on_disk(harness: &Harness) -> bool {
    std::fs::read_to_string(
        harness
            .backing
            .join(".jj")
            .join("working_copy")
            .join("vfs_state.toml"),
    )
    .unwrap()
    .contains("pending_root")
}

/// In jj-server: a snapshot's checkout is applied but its answer lost, and
/// jj-server is unreachable when jjfsd attaches again. Publishing again
/// later is safe, so the attach fails and the pending checkout stays: it
/// holds the only record of the writes jjfsd retired.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_unreachable_at_reattach_keeps_the_pending_checkout() {
    let mut harness = Harness::new_server().await;
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let entry = written(&mut jjfsd, "a", b"a\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    drop(jjfsd);
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, "VFS_CHECKOUT_UNCERTAIN", "{err:?}");
    harness.kill_server();

    let attached = ScriptedJjfsd::try_attach_at(&harness, request.root_tree_id.clone()).await;
    assert!(
        attached.is_err(),
        "the attach fails while jj-server is unreachable"
    );
    assert!(pending_on_disk(&harness), "the pending checkout stays");
}

/// In jj-server: a command's checkout reaches jjfsd, then another machine
/// moves the record, so the command's publish is refused ("nothing was
/// changed"). The next snapshot, which finds jjfsd on the command's tree,
/// must not publish the refused command after all: the mount follows the
/// other machine's `@`.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_refused_command_is_not_published_later() {
    let harness = Harness::new_server().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let daemon = harness.daemon().clone();
    let workspace_ref = harness.workspace.clone();
    let command = tokio::task::spawn_blocking(move || {
        let entry = crate::vfs::registry_entry(&daemon, &workspace_ref).unwrap();
        let invocation = crate::vfs::background_invocation(&daemon, &entry).unwrap();
        let cached = daemon.workspaces.get(&invocation).unwrap();
        let mut workspace = daemon.workspaces.lock(&cached).unwrap();
        let claim = crate::server::Claim::of(&workspace, &invocation.settings)
            .unwrap()
            .unwrap();
        let repo = workspace
            .repo_loader()
            .load_at_head(None)
            .block_on()
            .unwrap();
        let name = workspace.workspace_name().to_owned();
        let mut tx = repo.start_transaction();
        let root_commit = repo.store().root_commit_id().clone();
        let new = tx
            .repo_mut()
            .new_commit(vec![root_commit], repo.store().empty_merged_tree())
            .set_description("refused")
            .write()
            .block_on()
            .unwrap();
        tx.repo_mut().set_wc_commit(name, new.id().clone()).unwrap();
        tx.repo_mut().rebase_descendants().block_on().unwrap();
        crate::publish::publish(
            tx,
            "new empty commit",
            &mut workspace,
            &invocation,
            Some(&claim),
            before_publish(&daemon, &invocation),
            || {},
        )
        .map(drop)
    });
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    move_record_elsewhere(&harness, &[("x", Content::File(b"x\n"))]);
    let moved = harness.record_operation();
    jjfsd
        .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
            request_id: request.request_id,
        }))
        .await;
    jjfsd.root = request.root_tree_id.clone();
    let err = command.await.unwrap().unwrap_err();
    assert_eq!(
        err.reason,
        crate::server::WORKSPACE_MOVED_ON_SERVER,
        "{err:?}"
    );

    // The next snapshot: no writes, jjfsd on the refused command's tree.
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![]).await;
    let checkout = answer_checkout(&mut jjfsd).await;
    snapshot.await.unwrap();
    assert_eq!(
        harness.record_operation(),
        moved,
        "the command stays refused"
    );
    assert_eq!(harness.wc_files(), ["x"]);
    assert_eq!(checkout.root_tree_id, root_of(&harness.wc_commit().tree()));
    assert_ne!(harness.wc_commit().description(), "refused\n");
    assert_eq!(pending_root(&harness), None);
}

/// In jj-server: the snapshot's publish is refused after jjfsd applied its
/// checkout, so the snapshot records the writes again, merged into the
/// other machine's `@`, and publishes that without another checkout. The
/// second checkout is the strict follow of that `@`, whose answer is lost;
/// jjfsd didn't apply it, and attaches again on the tree of the refused
/// snapshot, which the working copy records: the attach drops the follow's
/// record, and the writes are in `@`. (This doesn't reach the merge in
/// `drop_unsettled`; `reattach_on_a_third_tree_keeps_the_writes` does.)
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_reattach_on_the_refused_tree_keeps_the_writes() {
    let harness = Harness::new_server().await;
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let entry = written(&mut jjfsd, "a", b"a\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    let ToJjfsd::CheckoutRequest(first) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    move_record_elsewhere(&harness, &[("x", Content::File(b"x\n"))]);
    jjfsd
        .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
            request_id: first.request_id,
        }))
        .await;
    // The strict follow of `@`, after the redo was published.
    let ToJjfsd::CheckoutRequest(_second) = jjfsd.next_request().await else {
        panic!("expected the redone checkout");
    };
    drop(jjfsd);
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, "VFS_CHECKOUT_UNCERTAIN", "{err:?}");

    let attached = ScriptedJjfsd::try_attach_at(&harness, first.root_tree_id.clone()).await;
    assert!(attached.is_ok(), "{:?}", attached.err());
    assert_eq!(pending_root(&harness), None);
    assert_eq!(harness.wc_files(), ["a", "x"], "the writes are in @");
    assert_eq!(
        harness.record_operation(),
        harness.repo().op_id().as_bytes()
    );
}

/// In jj-server: jj-daemon dies after jjfsd applied the snapshot's
/// checkout, which retired the writes, and before the publish. Then only
/// jj-server and the backing workspace's pending record hold the writes: a
/// new jj-daemon, with nothing of the old one's memory, publishes them when
/// jjfsd attaches again, and jj-server has the result.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_daemon_restart_between_checkout_and_publish_keeps_the_writes() {
    let mut harness = Harness::new_server().await;
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let before = harness.repo().op_id().clone();
    let entry = written(&mut jjfsd, "a", b"from the mount\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    let ToJjfsd::CheckoutRequest(checkout) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    // jj-daemon dies here. The client library's staged writes would die with
    // it, but they are process-wide and outlive `restart_daemon`: so what
    // jj-server holds at this point is checked directly.
    assert_pending_on_server(&harness);
    let recorded = pending(&harness);
    assert_eq!(
        recorded.root, checkout.root_tree_id,
        "the record is for the tree jjfsd is asked to check out"
    );
    let recorded_operation = recorded.operation_id.expect("an operation to publish");
    // jjfsd applies the checkout, and jj-daemon never hears so.
    drop(jjfsd);
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, "VFS_CHECKOUT_UNCERTAIN", "{err:?}");
    assert_eq!(harness.repo().op_id(), &before, "nothing is published yet");
    harness.restart_daemon().await;

    // A restarted jjfsd attaches on the tree it checked out, with no entries.
    let attached = ScriptedJjfsd::try_attach_at(&harness, checkout.root_tree_id.clone()).await;
    assert!(attached.is_ok(), "{:?}", attached.err());
    assert_eq!(pending_root(&harness), None);
    assert_ne!(harness.repo().op_id(), &before, "the snapshot is published");
    assert_eq!(
        harness.repo().op_id(),
        &recorded_operation,
        "the restarted daemon publishes the operation recorded before the restart"
    );
    assert_eq!(
        harness.record_operation(),
        harness.repo().op_id().as_bytes()
    );
    let wc = harness.wc_commit();
    assert_eq!(served_text(&wc.tree(), "a"), "from the mount\n");
    assert_eq!(
        root_of(&wc.tree()),
        checkout.root_tree_id,
        "the mount shows @"
    );
    let server = OnServer::of(&harness);
    assert_eq!(server.operation(harness.repo().op_id()), Ok(()));
    assert_eq!(server.commit(wc.id()), Ok(()));
}

/// Different files: both are in `@`.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_record_moved_during_checkout_redoes_the_merge() {
    let (harness, _) = record_moved_during_checkout(("a", b"a\n"), ("x", b"x\n")).await;
    assert_eq!(harness.wc_files(), ["a", "x"]);
}

/// The same file: it is a conflict in `@` holding both versions.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_record_moved_during_checkout_conflicts_on_one_file() {
    let (_harness, wc) = record_moved_during_checkout(("f", b"mine\n"), ("f", b"theirs\n")).await;
    let tree = wc.tree();
    assert!(tree.has_conflict(), "f is a conflict");
    let served = served_text(&tree, "f");
    assert!(served.contains("mine"), "{served}");
    assert!(served.contains("theirs"), "{served}");
}

/// Records `pending` in the backing workspace's VFS state, as a checkout
/// whose answer was lost would.
fn record_pending(harness: &Harness, pending: crate::vfs::working_copy::Pending) {
    harness
        .load_backing_workspace()
        .working_copy()
        .downcast_ref::<crate::vfs::working_copy::VfsWorkingCopy>()
        .unwrap()
        .record_pending(pending)
        .unwrap();
}

/// The repository's operation heads, without merging them.
fn op_heads(harness: &Harness) -> Vec<jj_lib::op_store::OperationId> {
    harness
        .repo()
        .loader()
        .op_heads_store()
        .get_op_heads()
        .block_on()
        .unwrap()
}

/// A pending checkout names an operation that is published already, below
/// the head (a command's checkout reached jjfsd, the command published, and
/// recording the new `@` failed). Settling it publishes nothing again: the
/// head stays the only operation head.
#[tokio::test(flavor = "multi_thread")]
async fn test_settle_of_an_already_published_operation() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let store = harness.repo().store().clone();
    let moved = harness.set_wc_tree_behind_jjfsd(crate::vfs::testutil::write_tree(
        &store,
        &[("b", Content::File(b"b\n"))],
    ));
    let published = harness.repo().op_id().clone();
    // Another operation on top, keeping the tree.
    let repo = harness.repo();
    let mut tx = repo.start_transaction();
    tx.repo_mut()
        .rewrite_commit(&moved)
        .block_on()
        .set_description("later")
        .write()
        .block_on()
        .unwrap();
    tx.repo_mut().rebase_descendants().block_on().unwrap();
    tx.commit("test: later").block_on().unwrap();
    let head = harness.repo().op_id().clone();
    record_pending(
        &harness,
        crate::vfs::working_copy::Pending {
            operation_id: Some(published),
            at_operation_id: None,
            root: root_of(&moved.tree()),
            tree: moved.tree(),
            commit_id: Some(moved.id().clone()),
            kind: crate::vfs::working_copy::PendingKind::Snapshot,
            base_tree: None,
            transaction_id: None,
            instance_id: None,
            writes_elsewhere: false,
        },
    );
    jjfsd.root = root_of(&moved.tree());
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![]).await;
    let repo = snapshot.await.unwrap();
    assert_eq!(repo.op_id(), &head);
    assert_eq!(op_heads(&harness), [head]);
    assert_eq!(pending_root(&harness), None);
    until_recorded_at_head(&harness).await;
    jjfsd.expect_no_request().await;
}

/// A pending checkout names an operation that can't be published (here it
/// can't even be read, as after `jj util gc`), and that names no commit of
/// the working copy's change, so it holds no writes of the mount's own (as
/// a command's, such as `jj new`). The record is dropped (and logged)
/// instead of failing every later snapshot, and the view follows `@`.
#[tokio::test(flavor = "multi_thread")]
async fn test_settle_of_an_unpublishable_operation_drops_the_record() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let store = harness.repo().store().clone();
    let other = crate::vfs::testutil::write_tree(&store, &[("x", Content::File(b"x\n"))]);
    let head = harness.repo().op_id().clone();
    record_pending(
        &harness,
        crate::vfs::working_copy::Pending {
            operation_id: Some(jj_lib::op_store::OperationId::new(vec![0xab; 64])),
            at_operation_id: None,
            root: root_of(&other),
            tree: other.clone(),
            commit_id: None,
            kind: crate::vfs::working_copy::PendingKind::Snapshot,
            base_tree: None,
            transaction_id: None,
            instance_id: None,
            writes_elsewhere: false,
        },
    );
    // jjfsd applied that checkout.
    jjfsd.root = root_of(&other);
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 2, vec![]).await;
    let checkout = answer_checkout(&mut jjfsd).await;
    assert_eq!(checkout.root_tree_id, root_of(&harness.wc_commit().tree()));
    assert_eq!(checkout.keep_entries_after_gen, None);
    snapshot.await.unwrap();
    assert_eq!(harness.repo().op_id(), &head);
    until_recorded_at_head(&harness).await;
}

/// The checkout that brings the view to a moved `@` is lost: the snapshot
/// fails as uncertain, the record stays, and the working copy keeps its
/// tree. jjfsd's next attach with `@`'s tree settles it.
#[tokio::test(flavor = "multi_thread")]
async fn test_follow_checkout_answer_lost() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let before = recorded(&harness);
    let store = harness.repo().store().clone();
    let moved = harness.set_wc_tree_behind_jjfsd(crate::vfs::testutil::write_tree(
        &store,
        &[("b", Content::File(b"b\n"))],
    ));
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![]).await;
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    assert_eq!(request.root_tree_id, root_of(&moved.tree()));
    drop(jjfsd);
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, "VFS_CHECKOUT_UNCERTAIN", "{err:?}");
    assert_eq!(pending_root(&harness), Some(root_of(&moved.tree())));
    assert_eq!(recorded(&harness), before);

    let mut jjfsd = ScriptedJjfsd::try_attach_at(&harness, root_of(&moved.tree()))
        .await
        .unwrap();
    until_recorded_at_head(&harness).await;
    jjfsd.expect_no_request().await;
}

/// jjfsd refuses the checkout that brings the view to a moved `@`: the
/// snapshot fails, the record is dropped, and the working copy keeps its
/// tree. The next snapshot follows `@`.
#[tokio::test(flavor = "multi_thread")]
async fn test_follow_checkout_refused() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let before = recorded(&harness);
    let store = harness.repo().store().clone();
    let moved = harness.set_wc_tree_behind_jjfsd(crate::vfs::testutil::write_tree(
        &store,
        &[("b", Content::File(b"b\n"))],
    ));
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![]).await;
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    jjfsd
        .send(FromJjfsd::Error(v1alpha::ControlError {
            request_id: request.request_id,
            code: v1alpha::ControlErrorCode::Internal.into(),
            message: "disk full".to_owned(),
        }))
        .await;
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, "VFS_CONTROL_FAILED", "{err:?}");
    assert_eq!(pending_root(&harness), None);
    assert_eq!(recorded(&harness), before);

    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 2, vec![]).await;
    let checkout = answer_checkout(&mut jjfsd).await;
    assert_eq!(checkout.root_tree_id, root_of(&moved.tree()));
    snapshot.await.unwrap();
    until_recorded_at_head(&harness).await;
}

/// What a command that jjfsd failed tells the user to do, by failure.
#[test]
fn test_control_error_hints() {
    use std::time::Duration;

    use super::super::control::ControlFailure;
    let hints = |failure| super::control_error(failure).hints;
    // The answer was lost or late: jj-daemon dropped jjfsd's connection,
    // and jjfsd attaches again by itself.
    for failure in [
        ControlFailure::Timeout(Duration::from_secs(1)),
        ControlFailure::Broken,
        ControlFailure::Unexpected("snapshot"),
    ] {
        let hints = hints(failure);
        assert_eq!(hints.len(), 1);
        assert!(hints[0].contains("reconnects"), "{hints:?}");
    }
    let failed = hints(ControlFailure::Failed("disk full".to_owned()));
    assert_eq!(failed.len(), 1);
    assert!(failed[0].contains("log"), "{failed:?}");
    let dirty = hints(ControlFailure::Dirty("a.txt".to_owned()));
    assert_eq!(dirty.len(), 1);
    assert!(dirty[0].contains("again"), "{dirty:?}");
    let not_attached = hints(ControlFailure::NotAttached);
    assert_eq!(not_attached.len(), 1);
    assert!(not_attached[0].contains("reconnects"), "{not_attached:?}");
}

/// A write lands in the mount between a follow's snapshot and its checkout.
/// The follow's checkout is strict, as fetch's is: jjfsd refuses it while
/// it holds a write that no snapshot saw, instead of keeping the write on
/// top of the new `@`'s tree (where the next snapshot would record it as an
/// edit of `@`'s content, silently undoing `@`'s change to that file). The
/// snapshot succeeds without following, nothing is pending, and the
/// working copy keeps its tree, so that the next snapshot sees the write on
/// the tree it was made on.
#[tokio::test(flavor = "multi_thread")]
async fn test_follow_is_strict_and_skipped_while_jjfsd_has_writes() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let before = recorded(&harness);
    let store = harness.repo().store().clone();
    let moved = harness.set_wc_tree_behind_jjfsd(crate::vfs::testutil::write_tree(
        &store,
        &[("a", Content::File(b"from elsewhere\n"))],
    ));
    let head = harness.repo().op_id().clone();
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![]).await;
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    assert_eq!(request.root_tree_id, root_of(&moved.tree()));
    assert_eq!(
        request.keep_entries_after_gen, None,
        "a follow must not keep writes on top of another commit's tree"
    );
    jjfsd
        .send(FromJjfsd::Error(v1alpha::ControlError {
            request_id: request.request_id,
            code: v1alpha::ControlErrorCode::Dirty.into(),
            message: "dirty entries".to_owned(),
        }))
        .await;
    let repo = snapshot.await.unwrap();
    assert_eq!(repo.op_id(), &head, "nothing is written");
    assert_eq!(pending_root(&harness), None);
    assert_eq!(recorded(&harness), before, "the working copy didn't move");
    jjfsd.expect_no_request().await;
}

/// With the local stores, publishing a snapshot's operation fails after
/// jjfsd applied its checkout (here the operation heads can't be written).
/// The record stays, and every later snapshot fails with that error, until
/// the operation can be published: the writes, which jjfsd retired, are
/// never dropped from the mount.
#[tokio::test(flavor = "multi_thread")]
async fn test_unpublished_snapshot_is_kept_until_it_can_be_published() {
    use std::os::unix::fs::PermissionsExt as _;
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let head = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let (snapshot, request) = snapshot_until_checkout(&harness, &mut jjfsd).await;
    let heads = heads_dir(&harness);
    assert!(heads.is_dir(), "{}", heads.display());
    std::fs::set_permissions(&heads, std::fs::Permissions::from_mode(0o555)).unwrap();
    if std::fs::write(heads.join("probe"), "").is_ok() {
        // Running as root: permissions don't make the publish fail.
        std::fs::remove_file(heads.join("probe")).unwrap();
        std::fs::set_permissions(&heads, std::fs::Permissions::from_mode(0o755)).unwrap();
        return;
    }
    jjfsd
        .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
            request_id: request.request_id,
        }))
        .await;
    jjfsd.root = request.root_tree_id.clone();
    snapshot.await.unwrap_err();
    assert_eq!(pending_root(&harness), Some(request.root_tree_id.clone()));

    // The next snapshot settles the record from its base, and fails to
    // publish again: the record stays, and the mount isn't touched.
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 2, vec![]).await;
    let err = snapshot.await.unwrap_err();
    assert!(err.message.contains("jjfsd applied"), "{err:?}");
    assert_eq!(pending_root(&harness), Some(request.root_tree_id.clone()));
    assert_eq!(harness.repo().op_id(), &head);
    jjfsd.expect_no_request().await;

    // Once the operation heads can be written, the snapshot publishes it.
    std::fs::set_permissions(&heads, std::fs::Permissions::from_mode(0o755)).unwrap();
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 3, vec![]).await;
    snapshot.await.unwrap();
    assert_eq!(wc_value(&harness, "a"), None, "the write is in @");
    assert_eq!(
        harness.repo().operation().metadata().description,
        "snapshot working copy"
    );
    until_recorded_at_head(&harness).await;
    jjfsd.expect_no_request().await;
}

/// A pending snapshot whose checkout jjfsd applied names an operation that
/// can't be read any more (`jj op abandon`, `jj util gc`), so it can't be
/// published. Its writes are in the tree jjfsd serves: jj-daemon records
/// them again on `@`, says so, and the mount keeps them.
#[tokio::test(flavor = "multi_thread")]
async fn test_settle_of_a_lost_snapshot_records_its_writes_again() {
    let harness = Harness::new().await;
    let wc = harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let store = harness.repo().store().clone();
    let with_writes = crate::vfs::testutil::write_tree(
        &store,
        &[("a", Content::File(b"a\n")), ("x", Content::File(b"x\n"))],
    );
    // The lost snapshot's commit: a rewrite of `@` with the writes, in the
    // store, but in no operation that can be read.
    let repo = harness.repo();
    let mut tx = repo.start_transaction();
    let written = async {
        tx.repo_mut()
            .rewrite_commit(&wc)
            .await
            .set_tree(with_writes.clone())
            .write()
            .await
    }
    .block_on()
    .unwrap();
    drop(tx);
    let lost = jj_lib::op_store::OperationId::new(vec![0xab; 64]);
    record_pending(
        &harness,
        crate::vfs::working_copy::Pending {
            operation_id: Some(lost.clone()),
            at_operation_id: None,
            root: root_of(&with_writes),
            tree: with_writes.clone(),
            commit_id: Some(written.id().clone()),
            kind: crate::vfs::working_copy::PendingKind::Snapshot,
            base_tree: None,
            transaction_id: None,
            instance_id: None,
            writes_elsewhere: false,
        },
    );
    // jjfsd applied that checkout.
    jjfsd.root = root_of(&with_writes);
    let (syncs, _hook) = record_syncs(&harness, None);
    let snapshot = harness.snapshot_reporting();
    answer_snapshot(&mut jjfsd, 2, vec![]).await;
    let (_, notices) = snapshot.await.unwrap();
    assert_synced_before_the_publish(&harness, &syncs);
    assert_eq!(harness.wc_files(), ["a", "x"], "the writes are in @");
    assert_eq!(
        harness.repo().operation().metadata().description,
        "snapshot working copy"
    );
    assert!(
        notices
            .iter()
            .any(|notice| notice.contains(&lost.hex()[..12])),
        "{notices:?}"
    );
    assert_eq!(pending_root(&harness), None);
    until_recorded_at_head(&harness).await;
    jjfsd.expect_no_request().await;
}

/// Another mount moves `@` away while this mount writes on the old `@`, and
/// that move abandoned the old `@` (it was empty, as after `jj new`). The
/// other mount's move must stand: this mount's writes go into the old
/// change, with the "went into commit …" notice, not back into `@`.
///
/// At this PR the writes take the fallback (the old `@` is abandoned), which
/// merges `[snapshot operation, head]`. jj-lib's `merge_wc_commit` keeps the
/// first side's `@`, so `@` jumps back to the resurrected old change and the
/// other mount's new `@` is orphaned. When the old `@` isn't empty, the same
/// move keeps `@` (`test_writes_after_edit_elsewhere_say_where_they_went`).
#[tokio::test(flavor = "multi_thread")]
async fn test_writes_on_an_at_abandoned_by_a_move_dont_undo_the_move() {
    let harness = Harness::new().await;
    let old = harness.wc_commit();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;

    // The other mount runs `jj new` on another commit: `@` becomes a new
    // commit there, and the old, empty `@` is abandoned, as jj does.
    let store = harness.repo().store().clone();
    let repo = harness.repo();
    let mut tx = repo.start_transaction();
    let elsewhere = tx
        .repo_mut()
        .new_commit(
            vec![store.root_commit_id().clone()],
            crate::vfs::testutil::write_tree(&store, &[("o", Content::File(b"o\n"))]),
        )
        .write()
        .block_on()
        .unwrap();
    tx.repo_mut()
        .set_wc_commit(
            jj_lib::ref_name::WorkspaceName::DEFAULT.to_owned(),
            elsewhere.id().clone(),
        )
        .unwrap();
    tx.repo_mut().record_abandoned_commit(&old);
    tx.repo_mut().rebase_descendants().block_on().unwrap();
    tx.commit("test: jj new elsewhere").block_on().unwrap();
    assert_eq!(harness.wc_commit().id(), elsewhere.id());

    // This mount wrote b on the old `@` before it followed; its next
    // snapshot records the write.
    let entry = written(&mut jjfsd, "b", b"b\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    answer_retire_and_follow(&mut jjfsd, 1).await;
    snapshot.await.unwrap();

    // `@` is still the other mount's new commit.
    assert_eq!(
        harness.wc_commit().id(),
        elsewhere.id(),
        "the other mount's move of @ was undone"
    );
}

/// A background snapshot (jjfsd's `WorkspaceDirty`) puts the writes into
/// the change they were made on, as `@` moved elsewhere: no command is
/// there to tell. The next command gets the notice, as a warning, which
/// `--quiet` keeps.
#[tokio::test(flavor = "multi_thread")]
async fn test_background_snapshot_tells_the_next_command_where_writes_went() {
    let harness = Harness::new().await;
    let old = harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let store = harness.repo().store().clone();
    let repo = harness.repo();
    let mut tx = repo.start_transaction();
    let other = tx
        .repo_mut()
        .new_commit(
            vec![store.root_commit_id().clone()],
            crate::vfs::testutil::write_tree(&store, &[("o", Content::File(b"o\n"))]),
        )
        .write()
        .block_on()
        .unwrap();
    tx.repo_mut()
        .set_wc_commit(
            jj_lib::ref_name::WorkspaceName::DEFAULT.to_owned(),
            other.id().clone(),
        )
        .unwrap();
    tx.commit("test: edit elsewhere").block_on().unwrap();

    let entry = written(&mut jjfsd, "b", b"b\n").await;
    jjfsd
        .send(FromJjfsd::WorkspaceDirty(v1alpha::WorkspaceDirty {
            workspace: Some(jjfsd.workspace.clone()),
            stopping: false,
        }))
        .await;
    answer_snapshot(&mut jjfsd, 2, vec![entry]).await;
    answer_retire_and_follow(&mut jjfsd, 2).await;
    until_recorded_at_head(&harness).await;

    let snapshot = harness.snapshot_reporting();
    answer_snapshot(&mut jjfsd, 3, vec![]).await;
    let (_, notices) = snapshot.await.unwrap();
    let [written_to] = &visible_of_change(&harness, &old)[..] else {
        panic!("the old change isn't visible once");
    };
    let short_commit = &written_to.hex()[..12];
    assert!(
        notices
            .iter()
            .any(|notice| notice.starts_with("Warning: ") && notice.contains(short_commit)),
        "{notices:?}"
    );
    // Told once.
    let snapshot = harness.snapshot_reporting();
    answer_snapshot(&mut jjfsd, 4, vec![]).await;
    let (_, notices) = snapshot.await.unwrap();
    assert!(notices.is_empty(), "{notices:?}");
}

/// As `test_writes_on_an_at_abandoned_by_a_move_dont_undo_the_move`, but
/// the other mount's `jj new` makes an empty commit on the old `@`'s
/// parents, which looks like the commit jj-lib puts in place of an
/// abandoned `@`. The old `@` was empty, so `jj new` (not `jj abandon`)
/// abandoned it: the move stands, the writes are in the old change, still
/// visible, and the command is told where they went.
#[tokio::test(flavor = "multi_thread")]
async fn test_writes_on_an_at_abandoned_by_jj_new_on_its_parent_dont_undo_the_move() {
    let harness = Harness::new().await;
    let old = harness.wc_commit();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let store = harness.repo().store().clone();
    let repo = harness.repo();
    let mut tx = repo.start_transaction();
    let elsewhere = tx
        .repo_mut()
        .new_commit(old.parent_ids().to_vec(), store.empty_merged_tree())
        .write()
        .block_on()
        .unwrap();
    tx.repo_mut()
        .set_wc_commit(
            jj_lib::ref_name::WorkspaceName::DEFAULT.to_owned(),
            elsewhere.id().clone(),
        )
        .unwrap();
    tx.repo_mut().record_abandoned_commit(&old);
    tx.repo_mut().rebase_descendants().block_on().unwrap();
    tx.commit("test: jj new on @'s parent elsewhere")
        .block_on()
        .unwrap();

    let entry = written(&mut jjfsd, "b", b"b\n").await;
    let snapshot = harness.snapshot_reporting();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    answer_retire_and_follow(&mut jjfsd, 1).await;
    let (_, notices) = snapshot.await.unwrap();

    assert_eq!(
        harness.wc_commit().id(),
        elsewhere.id(),
        "the other mount's move of @ was undone"
    );
    let [written_to] = &visible_of_change(&harness, &old)[..] else {
        panic!("the old change isn't visible once");
    };
    let short_commit = &written_to.hex()[..12];
    assert!(
        notices
            .iter()
            .any(|notice| notice.contains("went into commit") && notice.contains(short_commit)),
        "{notices:?}"
    );
}

/// Two mounts of one workspace write different files at the same moment:
/// each jj-daemon snapshots on the same head. Here the other mount's
/// snapshot (a rewrite of `@` with `other`) is published while this
/// snapshot waits for jjfsd's checkout, so this snapshot's operation would
/// be concurrent with it, and `@` divergent, one mount's file in each
/// side. Instead the writes are merged three ways into the other mount's
/// `@`: one `@`, not divergent, with both files, which the mount serves.
#[tokio::test(flavor = "multi_thread")]
async fn test_concurrent_snapshots_of_two_mounts_merge_into_one_at() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let store = harness.repo().store().clone();

    let entry = written(&mut jjfsd, "mine", b"mine\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    // The other mount's snapshot lands now, on the same head.
    harness.set_wc_tree_behind_jjfsd(crate::vfs::testutil::write_tree(
        &store,
        &[
            ("a", Content::File(b"a\n")),
            ("other", Content::File(b"other\n")),
        ],
    ));
    jjfsd
        .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
            request_id: request.request_id,
        }))
        .await;
    jjfsd.root = request.root_tree_id.clone();
    // Any checkout of the merged tree that follows.
    let mut snapshot = std::pin::pin!(snapshot);
    let result = loop {
        tokio::select! {
            result = &mut snapshot => break result,
            request = jjfsd.next_request() => {
                let ToJjfsd::CheckoutRequest(request) = request else {
                    panic!("expected a checkout request");
                };
                jjfsd
                    .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
                        request_id: request.request_id,
                    }))
                    .await;
                jjfsd.root = request.root_tree_id.clone();
            }
        }
    };
    result.unwrap();

    let repo = harness.repo();
    assert_eq!(
        repo.view().heads().len(),
        1,
        "@ became divergent: {:?}",
        repo.view().heads()
    );
    assert_eq!(harness.wc_files(), ["a", "mine", "other"]);
    assert_eq!(jjfsd.root, root_of(&harness.wc_commit().tree()));
    until_recorded_at_head(&harness).await;
}

/// As `test_settle_of_a_lost_snapshot_records_its_writes_again`, but
/// another mount rewrote `@` since (it added `o`), and the same snapshot
/// brings new writes (`c`). The lost writes are merged into the moved `@`,
/// and the new ones are merged on top of what the mount serves: `@` keeps
/// the other mount's file too.
#[tokio::test(flavor = "multi_thread")]
async fn test_lost_snapshot_and_new_writes_on_a_moved_at_keep_its_change() {
    let harness = Harness::new().await;
    let wc = harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let store = harness.repo().store().clone();
    let with_writes = crate::vfs::testutil::write_tree(
        &store,
        &[("a", Content::File(b"a\n")), ("x", Content::File(b"x\n"))],
    );
    let repo = harness.repo();
    let mut tx = repo.start_transaction();
    let lost_commit = async {
        tx.repo_mut()
            .rewrite_commit(&wc)
            .await
            .set_tree(with_writes.clone())
            .write()
            .await
    }
    .block_on()
    .unwrap();
    drop(tx);
    record_pending(
        &harness,
        crate::vfs::working_copy::Pending {
            operation_id: Some(jj_lib::op_store::OperationId::new(vec![0xab; 64])),
            at_operation_id: None,
            root: root_of(&with_writes),
            tree: with_writes.clone(),
            commit_id: Some(lost_commit.id().clone()),
            kind: crate::vfs::working_copy::PendingKind::Snapshot,
            base_tree: None,
            transaction_id: None,
            instance_id: None,
            writes_elsewhere: false,
        },
    );
    jjfsd.root = root_of(&with_writes);
    // Another mount adds `o` to `@`.
    harness.set_wc_tree_behind_jjfsd(crate::vfs::testutil::write_tree(
        &store,
        &[("a", Content::File(b"a\n")), ("o", Content::File(b"o\n"))],
    ));

    let entry = written(&mut jjfsd, "c", b"c\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 2, vec![entry]).await;
    answer_retire_and_follow(&mut jjfsd, 2).await;
    snapshot.await.unwrap();
    assert_eq!(harness.wc_files(), ["a", "c", "o", "x"]);
    until_recorded_at_head(&harness).await;
}

/// A background snapshot's merge into a moved `@` conflicts, and its
/// warning waits for the next command. The mount resolves the conflict
/// before that command: the warning is stale by then, and isn't shown.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_resolved_conflict_has_no_stale_warning() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let store = harness.repo().store().clone();
    harness.set_wc_tree_behind_jjfsd(crate::vfs::testutil::write_tree(
        &store,
        &[("a", Content::File(b"other\n"))],
    ));
    let dirty = |jjfsd: &ScriptedJjfsd| {
        FromJjfsd::WorkspaceDirty(v1alpha::WorkspaceDirty {
            workspace: Some(jjfsd.workspace.clone()),
            stopping: false,
        })
    };
    let entry = written(&mut jjfsd, "a", b"mine\n").await;
    jjfsd.send(dirty(&jjfsd)).await;
    answer_snapshot(&mut jjfsd, 2, vec![entry]).await;
    answer_retire_and_follow(&mut jjfsd, 2).await;
    until_recorded_at_head(&harness).await;
    assert!(harness.wc_commit().has_conflict(), "the merge conflicts");
    assert!(
        harness
            .queued_notices()
            .iter()
            .any(|notice| notice.contains("now has conflicts")),
        "the warning waits for the next command: {:?}",
        harness.queued_notices()
    );

    // The mount resolves it.
    let entry = written(&mut jjfsd, "a", b"resolved\n").await;
    jjfsd.send(dirty(&jjfsd)).await;
    answer_snapshot(&mut jjfsd, 3, vec![entry]).await;
    answer_checkout(&mut jjfsd).await;
    until_recorded_at_head(&harness).await;
    assert!(!harness.wc_commit().has_conflict());

    let snapshot = harness.snapshot_reporting();
    answer_snapshot(&mut jjfsd, 4, vec![]).await;
    let (_, notices) = snapshot.await.unwrap();
    assert!(
        !notices
            .iter()
            .any(|notice| notice.contains("now has conflicts")),
        "{notices:?}"
    );
}

/// A write in the mount: `path` with `content`, or deleted.
async fn write_entry(
    jjfsd: &mut ScriptedJjfsd,
    (path, content): (&str, Option<&[u8]>),
) -> v1alpha::ChangedEntry {
    match content {
        Some(content) => written(jjfsd, path, content).await,
        None => changed(path, Kind::Deleted(Default::default())),
    }
}

/// Where another mount's change to `@` lands while this mount's snapshot
/// waits for jjfsd's checkout.
#[derive(Clone, Copy)]
enum Elsewhere {
    /// Another machine moves the workspace's record on jj-server.
    Server,
    /// Another mount publishes on the local operation head.
    Local,
}

/// One snapshot of the mount, with `entries` at generation `snapshot_gen`,
/// answered as jjfsd answers when `dirty`: it has a write since the
/// snapshot, so it applies a checkout that keeps later writes and refuses
/// a strict one. Before it answers the first checkout, `elsewhere` (if any)
/// rewrites `@` with `theirs` as its tree. Returns the snapshot's notices.
async fn snapshot_with_later_writes(
    harness: &Harness,
    jjfsd: &mut ScriptedJjfsd,
    snapshot_gen: u64,
    entries: Vec<v1alpha::ChangedEntry>,
    dirty: bool,
    elsewhere: Option<(Elsewhere, &[(&str, Content<'_>)])>,
) -> Vec<String> {
    let snapshot = harness.snapshot_reporting();
    answer_snapshot(jjfsd, snapshot_gen, entries).await;
    let mut elsewhere = elsewhere;
    let mut snapshot = std::pin::pin!(snapshot);
    loop {
        tokio::select! {
            result = &mut snapshot => break result.unwrap().1,
            request = jjfsd.next_request() => {
                let ToJjfsd::CheckoutRequest(request) = request else {
                    panic!("expected a checkout request");
                };
                if let Some((kind, theirs)) = elsewhere.take() {
                    match kind {
                        Elsewhere::Server => move_record_elsewhere(harness, theirs),
                        Elsewhere::Local => {
                            let store = harness.repo().store().clone();
                            harness.set_wc_tree_behind_jjfsd(
                                crate::vfs::testutil::write_tree(&store, theirs),
                            );
                        }
                    }
                }
                if dirty && request.keep_entries_after_gen.is_none() {
                    jjfsd
                        .send(FromJjfsd::Error(v1alpha::ControlError {
                            request_id: request.request_id,
                            code: v1alpha::ControlErrorCode::Dirty.into(),
                            message: "dirty entries".to_owned(),
                        }))
                        .await;
                } else {
                    jjfsd
                        .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
                            request_id: request.request_id,
                        }))
                        .await;
                    jjfsd.root = request.root_tree_id.clone();
                }
            }
        }
    }
}

/// Mounts A and B edit the same line of `f` at about the same time. A's
/// snapshot lands while B's snapshot waits for jjfsd's checkout, so B's
/// writes are merged into A's `@` (in jj-server, by the redo after the
/// refused publish). B's snapshot saw only `first` of its writes; `rest`
/// came after it, and jjfsd keeps them on top of what it serves. The next
/// snapshot records `rest`. In the end `f` must be a conflict between A's
/// and B's versions: B's later writes are not an edit of A's version.
async fn same_line_in_two_mounts(
    harness: Harness,
    elsewhere: Elsewhere,
    first: &[(&str, Option<&[u8]>)],
    rest: &[(&str, Option<&[u8]>)],
) {
    harness.set_wc_files(&[("f", Content::File(b"retries = 3\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let mut entries = vec![];
    for &write in first {
        entries.push(write_entry(&mut jjfsd, write).await);
    }
    snapshot_with_later_writes(
        &harness,
        &mut jjfsd,
        1,
        entries,
        !rest.is_empty(),
        Some((elsewhere, &[("f", Content::File(b"retries = A\n"))])),
    )
    .await;
    if !rest.is_empty() {
        let mut entries = vec![];
        for &write in rest {
            entries.push(write_entry(&mut jjfsd, write).await);
        }
        snapshot_with_later_writes(&harness, &mut jjfsd, 2, entries, false, None).await;
    }

    let repo = harness.repo();
    assert_eq!(repo.view().heads().len(), 1, "{:?}", repo.view().heads());
    let wc = harness.wc_commit();
    assert_eq!(
        visible_of_change(&harness, &wc),
        [wc.id().clone()],
        "not divergent"
    );
    assert_eq!(harness.wc_files(), ["f"], "no temporary file is left");
    let tree = wc.tree();
    assert!(
        tree.has_conflict(),
        "f is a conflict: {}",
        served_text(&tree, "f")
    );
    let served = served_text(&tree, "f");
    assert!(served.contains("retries = A"), "{served}");
    assert!(served.contains("retries = B"), "{served}");
    if matches!(elsewhere, Elsewhere::Server) {
        assert_eq!(harness.record_operation(), repo.op_id().as_bytes());
    }
    // Once jjfsd has no later writes, the mount follows `@`.
    snapshot_with_later_writes(&harness, &mut jjfsd, 3, vec![], false, None).await;
    assert_eq!(jjfsd.root, root_of(&harness.wc_commit().tree()));
    until_recorded_at_head(&harness).await;
}

/// `sed -i`: a temporary file with the new content, then renamed over
/// `f`. B's snapshot sees only the temporary file.
const SED_TEMP: &[(&str, Option<&[u8]>)] = &[("sedtmp", Some(b"retries = B\n"))];
/// The rename of `sed -i`'s temporary file over `f`: the temporary file is
/// gone again.
const SED_RENAME: &[(&str, Option<&[u8]>)] = &[("sedtmp", None), ("f", Some(b"retries = B\n"))];
/// `echo > f`: truncated first, then written.
const TRUNCATE: &[(&str, Option<&[u8]>)] = &[("f", Some(b""))];
/// The write after the truncation.
const WRITE: &[(&str, Option<&[u8]>)] = &[("f", Some(b"retries = B\n"))];

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_rename_over_a_file_after_a_redone_snapshot_conflicts() {
    let harness = Harness::new_server().await;
    same_line_in_two_mounts(harness, Elsewhere::Server, SED_TEMP, SED_RENAME).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_write_after_a_redone_snapshot_conflicts() {
    let harness = Harness::new_server().await;
    same_line_in_two_mounts(harness, Elsewhere::Server, TRUNCATE, WRITE).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_rename_over_a_file_in_one_snapshot_conflicts() {
    let harness = Harness::new_server().await;
    same_line_in_two_mounts(harness, Elsewhere::Server, SED_RENAME, &[]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_rename_over_a_file_after_a_redone_snapshot_conflicts() {
    let harness = Harness::new().await;
    same_line_in_two_mounts(harness, Elsewhere::Local, SED_TEMP, SED_RENAME).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_write_after_a_redone_snapshot_conflicts() {
    let harness = Harness::new().await;
    same_line_in_two_mounts(harness, Elsewhere::Local, TRUNCATE, WRITE).await;
}

/// The conflict warning names only the paths the writes change: not
/// `sed -i`'s temporary file, created and renamed away before the
/// snapshot.
#[tokio::test(flavor = "multi_thread")]
async fn test_conflict_warning_names_only_changed_paths() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("f", Content::File(b"retries = 3\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let mut entries = vec![];
    for &write in SED_RENAME {
        entries.push(write_entry(&mut jjfsd, write).await);
    }
    let notices = snapshot_with_later_writes(
        &harness,
        &mut jjfsd,
        1,
        entries,
        false,
        Some((Elsewhere::Local, &[("f", Content::File(b"retries = A\n"))])),
    )
    .await;
    assert!(harness.wc_commit().has_conflict());
    let warning = notices
        .iter()
        .find(|notice| notice.contains("conflict with changes"))
        .unwrap_or_else(|| panic!("no conflict warning: {notices:?}"));
    assert!(warning.contains("The mount's writes (f)"), "{warning}");
    assert!(!warning.contains("sedtmp"), "{warning}");
}

/// With the local stores: the single operation head, and `@` at it, which
/// is the only visible commit of its change.
fn assert_one_head_and_at(harness: &Harness) {
    assert_eq!(op_heads(harness).len(), 1, "{:?}", op_heads(harness));
    let repo = harness.repo();
    assert_eq!(repo.view().heads().len(), 1, "{:?}", repo.view().heads());
    let wc = harness.wc_commit();
    assert_eq!(
        visible_of_change(harness, &wc),
        [wc.id().clone()],
        "not divergent"
    );
}

/// With the local stores: a snapshot's checkout is applied but its answer
/// lost, then another mount publishes a change to `@` before jjfsd attaches
/// again. The re-attach doesn't publish the snapshot next to the other
/// mount's operation (two operation heads, and `@` divergent): it merges
/// the writes into the other mount's `@`.
#[tokio::test(flavor = "multi_thread")]
async fn test_reattach_after_another_mount_published_keeps_one_at() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let entry = written(&mut jjfsd, "b", b"b\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    drop(jjfsd);
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, "VFS_CHECKOUT_UNCERTAIN", "{err:?}");
    let store = harness.repo().store().clone();
    harness.set_wc_tree_behind_jjfsd(crate::vfs::testutil::write_tree(
        &store,
        &[("a", Content::File(b"a\n")), ("x", Content::File(b"x\n"))],
    ));

    let attached = ScriptedJjfsd::try_attach_at(&harness, request.root_tree_id.clone()).await;
    assert!(attached.is_ok(), "{:?}", attached.err());
    assert_eq!(pending_root(&harness), None);
    assert_one_head_and_at(&harness);
    assert_eq!(harness.wc_files(), ["a", "b", "x"]);
}

/// As above, with signing: the attach rewrites the other mount's `@` with
/// the writes, and signs it as a command would. The signing program gets
/// the environment of the latest client (here its `GNUPGHOME`), not an
/// empty one nor jj-daemon's own.
#[tokio::test(flavor = "multi_thread")]
async fn test_reattach_that_merges_writes_signs_with_the_clients_environment() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    // Before the workspace is first loaded, which reads the configuration.
    let gnupghome = harness.sign_with_client_gnupghome();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let entry = written(&mut jjfsd, "b", b"b\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    drop(jjfsd);
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, "VFS_CHECKOUT_UNCERTAIN", "{err:?}");
    let store = harness.repo().store().clone();
    harness.set_wc_tree_behind_jjfsd(crate::vfs::testutil::write_tree(
        &store,
        &[("a", Content::File(b"a\n")), ("x", Content::File(b"x\n"))],
    ));
    // The snapshot signed its commit too: only the attach counts below.
    std::fs::remove_file(gnupghome.join("env")).unwrap();

    let attached = ScriptedJjfsd::try_attach_at(&harness, request.root_tree_id.clone()).await;
    assert!(attached.is_ok(), "{:?}", attached.err());
    assert_eq!(harness.wc_files(), ["a", "b", "x"]);
    assert!(
        harness.wc_commit().is_signed(),
        "the merged commit is signed"
    );
    let seen = std::fs::read_to_string(gnupghome.join("env")).unwrap();
    assert!(
        seen.contains(&format!("GNUPGHOME={}\n", gnupghome.display())),
        "{seen}"
    );
}

/// With the local stores: a snapshot's operation is left unpublished with
/// its checkout applied (as after other mounts kept publishing during the
/// snapshot), and another mount publishes again. The next snapshot settles
/// it by merging the writes into the other mount's `@`, not by publishing
/// it next to the other mount's operation.
#[tokio::test(flavor = "multi_thread")]
async fn test_settle_after_another_mount_published_keeps_one_at() {
    let harness = Harness::new().await;
    let wc = harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let store = harness.repo().store().clone();
    let with_writes = crate::vfs::testutil::write_tree(
        &store,
        &[("a", Content::File(b"a\n")), ("b", Content::File(b"b\n"))],
    );
    let repo = harness.repo();
    let mut tx = repo.start_transaction();
    let written_wc = async {
        tx.repo_mut()
            .rewrite_commit(&wc)
            .await
            .set_tree(with_writes.clone())
            .write()
            .await
    }
    .block_on()
    .unwrap();
    tx.repo_mut().rebase_descendants().block_on().unwrap();
    let written = tx
        .write("snapshot working copy")
        .block_on()
        .unwrap()
        .leave_unpublished();
    record_pending(
        &harness,
        crate::vfs::working_copy::Pending {
            operation_id: Some(written.op_id().clone()),
            at_operation_id: None,
            root: root_of(&with_writes),
            tree: with_writes.clone(),
            commit_id: Some(written_wc.id().clone()),
            kind: crate::vfs::working_copy::PendingKind::Snapshot,
            base_tree: Some(wc.tree()),
            transaction_id: None,
            instance_id: None,
            writes_elsewhere: false,
        },
    );
    jjfsd.root = root_of(&with_writes);
    harness.set_wc_tree_behind_jjfsd(crate::vfs::testutil::write_tree(
        &store,
        &[("a", Content::File(b"a\n")), ("x", Content::File(b"x\n"))],
    ));

    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![]).await;
    // Then the mount follows `@`.
    answer_checkout(&mut jjfsd).await;
    snapshot.await.unwrap();
    assert_eq!(pending_root(&harness), None);
    assert_one_head_and_at(&harness);
    assert_eq!(harness.wc_files(), ["a", "b", "x"]);
    until_recorded_at_head(&harness).await;
}

/// In jj-server: the publish is refused (another machine moved the record
/// while jjfsd checked out), so jjfsd has retired the writes; the redo is
/// published without another checkout, and the answer to the second
/// checkout, the strict follow of `@`, is lost, and jjfsd restarts. A
/// restarted jjfsd serves `@` at head, which is the follow's tree, so the
/// attach settles the follow as applied. The writes must end up in `@`,
/// not only in an unpublished operation. (This doesn't reach the merge in
/// `drop_unsettled`; `reattach_on_a_third_tree_keeps_the_writes` does.)
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_reattach_on_a_third_tree_keeps_the_writes() {
    let harness = Harness::new_server().await;
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let entry = written(&mut jjfsd, "a", b"a\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    let ToJjfsd::CheckoutRequest(first) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    move_record_elsewhere(&harness, &[("x", Content::File(b"x\n"))]);
    jjfsd
        .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
            request_id: first.request_id,
        }))
        .await;
    // The strict follow of the redo's `@`, after the redo was published:
    // its answer is lost.
    let ToJjfsd::CheckoutRequest(_redo) = jjfsd.next_request().await else {
        panic!("expected the redo's checkout");
    };
    drop(jjfsd);
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, "VFS_CHECKOUT_UNCERTAIN", "{err:?}");

    // jjfsd restarts and serves `@` at head: the other machine's tree.
    let head_root = root_of(&harness.wc_commit().tree());
    let attached = ScriptedJjfsd::try_attach_at(&harness, head_root).await;
    assert!(attached.is_ok(), "{:?}", attached.err());

    assert!(
        harness.wc_files().contains(&"a".to_owned()),
        "the mount's write is only in an unpublished operation: @ has {:?}",
        harness.wc_files()
    );
}

/// A snapshot's checkout answer is lost, another machine or mount
/// publishes a change to `@`, and jjfsd restarts, serving `@` at head: a
/// third tree, neither the snapshot's nor the working copy's. jjfsd may
/// have retired the writes before it restarted, so they must still end up
/// in `@`, not only in an unpublished operation.
async fn reattach_on_a_third_tree_keeps_the_writes(harness: Harness, elsewhere: Elsewhere) {
    harness.set_wc_files(&[("o", Content::File(b"o\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let entry = written(&mut jjfsd, "a", b"a\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    let ToJjfsd::CheckoutRequest(_request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    drop(jjfsd);
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, "VFS_CHECKOUT_UNCERTAIN", "{err:?}");
    let theirs = [("o", Content::File(b"o\n")), ("x", Content::File(b"x\n"))];
    match elsewhere {
        Elsewhere::Server => move_record_elsewhere(&harness, &theirs),
        Elsewhere::Local => {
            let store = harness.repo().store().clone();
            harness.set_wc_tree_behind_jjfsd(crate::vfs::testutil::write_tree(&store, &theirs));
        }
    }

    let head_root = root_of(&harness.wc_commit().tree());
    let attached = ScriptedJjfsd::try_attach_at(&harness, head_root).await;
    let mut jjfsd = attached.unwrap();
    assert_eq!(pending_root(&harness), None);
    assert_eq!(harness.wc_files(), ["a", "o", "x"], "the writes are in @");
    let wc = harness.wc_commit();
    assert_eq!(
        visible_of_change(&harness, &wc),
        [wc.id().clone()],
        "not divergent"
    );
    if matches!(elsewhere, Elsewhere::Server) {
        assert_eq!(
            harness.record_operation(),
            harness.repo().op_id().as_bytes()
        );
    }
    // The view lags `@`: a snapshot, the attach's or a command's, brings the
    // mount there.
    let result = snapshot_after_a_reattach(&harness, &mut jjfsd, 1, vec![]).await;
    assert!(result.is_ok(), "{:?}", result.err());
    assert_eq!(jjfsd.root, root_of(&harness.wc_commit().tree()));
    until_recorded_at_head(&harness).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_reattach_on_a_third_tree_after_a_lost_answer_keeps_the_writes() {
    reattach_on_a_third_tree_keeps_the_writes(Harness::new_server().await, Elsewhere::Server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_reattach_on_a_third_tree_after_a_lost_answer_keeps_the_writes() {
    reattach_on_a_third_tree_keeps_the_writes(Harness::new().await, Elsewhere::Local).await;
}

/// `theirs` as `@`'s tree, written by another machine (`Server`) or mount
/// (`Local`), as its snapshot publishes it.
fn move_at_elsewhere(harness: &Harness, elsewhere: Elsewhere, theirs: &[(&str, Content<'_>)]) {
    match elsewhere {
        Elsewhere::Server => move_record_elsewhere(harness, theirs),
        Elsewhere::Local => {
            let store = harness.repo().store().clone();
            harness.set_wc_tree_behind_jjfsd(crate::vfs::testutil::write_tree(&store, theirs));
        }
    }
}

/// Snapshots `entries` and answers every checkout that follows, until the
/// snapshot ends; returns its result.
async fn snapshot_answering_checkouts(
    harness: &Harness,
    jjfsd: &mut ScriptedJjfsd,
    snapshot_gen: u64,
    entries: Vec<v1alpha::ChangedEntry>,
) -> Result<std::sync::Arc<jj_lib::repo::ReadonlyRepo>, crate::error::DaemonError> {
    let snapshot = harness.snapshot();
    answer_snapshot(jjfsd, snapshot_gen, entries).await;
    let mut snapshot = std::pin::pin!(snapshot);
    loop {
        tokio::select! {
            result = &mut snapshot => break result,
            request = jjfsd.next_request() => {
                let ToJjfsd::CheckoutRequest(request) = request else {
                    panic!("expected a checkout request");
                };
                jjfsd
                    .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
                        request_id: request.request_id,
                    }))
                    .await;
                jjfsd.root = request.root_tree_id.clone();
            }
        }
    }
}

/// A command's snapshot right after an attach whose view lags `@`: under
/// the command lock, so the snapshot that the attach asks for in the
/// background (when jj-daemon's 2 s interval allows, which a slow jj-server
/// can make come first) runs before or after it. The first snapshot request
/// gets `entries`; later ones get none, as jjfsd retired the entries at the
/// first snapshot's checkout. Answers every checkout, until the command's
/// snapshot ends; returns its result.
async fn snapshot_after_a_reattach(
    harness: &Harness,
    jjfsd: &mut ScriptedJjfsd,
    snapshot_gen: u64,
    entries: Vec<v1alpha::ChangedEntry>,
) -> Result<std::sync::Arc<jj_lib::repo::ReadonlyRepo>, crate::error::DaemonError> {
    let snapshot = harness.locked_snapshot();
    answer_snapshot(jjfsd, snapshot_gen, entries).await;
    let mut snapshot_gen = snapshot_gen;
    let mut snapshot = std::pin::pin!(snapshot);
    loop {
        tokio::select! {
            result = &mut snapshot => break result,
            request = jjfsd.next_request() => match request {
                ToJjfsd::SnapshotRequest(request) => {
                    snapshot_gen += 1;
                    jjfsd
                        .send(FromJjfsd::SnapshotResult(v1alpha::SnapshotResult {
                            request_id: request.request_id,
                            snapshot_gen,
                            entries: vec![],
                            base_root_tree_id: jjfsd.root.clone(),
                        }))
                        .await;
                }
                ToJjfsd::CheckoutRequest(request) => {
                    jjfsd
                        .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
                            request_id: request.request_id,
                        }))
                        .await;
                    jjfsd.root = request.root_tree_id.clone();
                }
                ToJjfsd::Settings(_) => panic!("Settings come once, before any request"),
            },
        }
    }
}

/// A snapshot's checkout answer is lost, another machine or mount moves
/// `@`, and jjfsd restarts on `@` at head (a third tree, X). The attach
/// merges the lost snapshot's writes into `@`. A write the mount then
/// makes, on X, which jjfsd serves, is recorded by the next snapshot and
/// merged into `@` too: X is a base jj-daemon knows.
async fn write_after_a_reattach_on_a_third_tree(harness: Harness, elsewhere: Elsewhere) {
    harness.set_wc_files(&[("o", Content::File(b"o\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let entry = written(&mut jjfsd, "a", b"a\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    let ToJjfsd::CheckoutRequest(_request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    drop(jjfsd);
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, "VFS_CHECKOUT_UNCERTAIN", "{err:?}");
    move_at_elsewhere(
        &harness,
        elsewhere,
        &[("o", Content::File(b"o\n")), ("x", Content::File(b"x\n"))],
    );
    let head_root = root_of(&harness.wc_commit().tree());
    let mut jjfsd = ScriptedJjfsd::try_attach_at(&harness, head_root)
        .await
        .unwrap();

    // The attach's snapshot, or a command's, sees a write made on X.
    let entry = written(&mut jjfsd, "c", b"c\n").await;
    let result = snapshot_after_a_reattach(&harness, &mut jjfsd, 1, vec![entry]).await;
    assert!(result.is_ok(), "{:?}", result.err());
    assert_eq!(harness.wc_files(), ["a", "c", "o", "x"]);
    let wc = harness.wc_commit();
    assert_eq!(
        visible_of_change(&harness, &wc),
        [wc.id().clone()],
        "not divergent"
    );
    assert_eq!(jjfsd.root, root_of(&wc.tree()), "the mount shows @");
    until_recorded_at_head(&harness).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_write_after_a_reattach_on_a_third_tree_is_recorded() {
    write_after_a_reattach_on_a_third_tree(Harness::new_server().await, Elsewhere::Server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_write_after_a_reattach_on_a_third_tree_is_recorded() {
    write_after_a_reattach_on_a_third_tree(Harness::new().await, Elsewhere::Local).await;
}

/// As `write_after_a_reattach_on_a_third_tree`, but the pending snapshot is
/// still there when the snapshot runs (the attach couldn't merge it, say
/// jj-server was unreachable then): the snapshot merges it, and records the
/// write made on X.
async fn write_on_a_third_tree_with_a_pending_snapshot(harness: Harness, elsewhere: Elsewhere) {
    let wc = harness.set_wc_files(&[("o", Content::File(b"o\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let store = harness.repo().store().clone();
    let with_writes = crate::vfs::testutil::write_tree(
        &store,
        &[("a", Content::File(b"a\n")), ("o", Content::File(b"o\n"))],
    );
    let repo = harness.repo();
    let mut tx = repo.start_transaction();
    let written_wc = async {
        tx.repo_mut()
            .rewrite_commit(&wc)
            .await
            .set_tree(with_writes.clone())
            .write()
            .await
    }
    .block_on()
    .unwrap();
    tx.repo_mut().rebase_descendants().block_on().unwrap();
    let unpublished = tx
        .write("snapshot working copy")
        .block_on()
        .unwrap()
        .leave_unpublished();
    record_pending(
        &harness,
        crate::vfs::working_copy::Pending {
            operation_id: Some(unpublished.op_id().clone()),
            at_operation_id: None,
            root: root_of(&with_writes),
            tree: with_writes,
            commit_id: Some(written_wc.id().clone()),
            kind: crate::vfs::working_copy::PendingKind::Snapshot,
            base_tree: Some(wc.tree()),
            transaction_id: None,
            instance_id: None,
            writes_elsewhere: false,
        },
    );
    move_at_elsewhere(
        &harness,
        elsewhere,
        &[("o", Content::File(b"o\n")), ("x", Content::File(b"x\n"))],
    );
    // jjfsd restarted on `@` at head.
    jjfsd.root = root_of(&harness.wc_commit().tree());

    let entry = written(&mut jjfsd, "c", b"c\n").await;
    let result = snapshot_answering_checkouts(&harness, &mut jjfsd, 1, vec![entry]).await;
    assert!(result.is_ok(), "{:?}", result.err());
    assert_eq!(pending_root(&harness), None);
    assert_eq!(harness.wc_files(), ["a", "c", "o", "x"]);
    assert_eq!(
        jjfsd.root,
        root_of(&harness.wc_commit().tree()),
        "the mount shows @"
    );
    until_recorded_at_head(&harness).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_write_on_a_third_tree_with_a_pending_snapshot_is_recorded() {
    write_on_a_third_tree_with_a_pending_snapshot(Harness::new_server().await, Elsewhere::Server)
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_write_on_a_third_tree_with_a_pending_snapshot_is_recorded() {
    write_on_a_third_tree_with_a_pending_snapshot(Harness::new().await, Elsewhere::Local).await;
}

/// Writes that went into the change they were made on, as `@` moved
/// elsewhere, while jjfsd has a later write: the mount can't follow `@`
/// yet, and the notice doesn't claim that it shows `@`.
#[tokio::test(flavor = "multi_thread")]
async fn test_writes_left_behind_with_a_later_write_dont_claim_the_mount_shows_at() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    edit_elsewhere(&harness);
    let entry = written(&mut jjfsd, "b", b"b\n").await;
    let notices =
        snapshot_with_later_writes(&harness, &mut jjfsd, 2, vec![entry], true, None).await;
    let notice = notices
        .iter()
        .find(|notice| notice.contains("went into commit"))
        .unwrap_or_else(|| panic!("{notices:?}"));
    assert!(!notice.contains("now shows @"), "{notice}");
    assert!(notice.contains("shows @ once"), "{notice}");
}

/// The warnings among `notices`.
fn warnings(notices: &[String]) -> Vec<String> {
    notices
        .iter()
        .filter(|notice| notice.starts_with("Warning: "))
        .cloned()
        .collect()
}

/// Two commands in one workspace interleave. A's snapshot gets the queued
/// warning `first`; a background snapshot then queues `second`, and B's
/// snapshot gets it, but not `first` again. Each command owns the warnings
/// its snapshot handed it: a command that fails before its snapshot queues
/// none of them again, A's end doesn't touch B's, and B's failure queues
/// `second` again, which the next command shows once.
#[tokio::test(flavor = "multi_thread")]
async fn test_interleaved_commands_each_show_their_warnings_once() {
    let harness = Harness::new().await;
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    harness.queue_notice("Warning: first");
    let a = harness.command_snapshot();
    answer_snapshot(&mut jjfsd, 2, vec![]).await;
    let (notices, a) = a.await.unwrap();
    assert_eq!(warnings(&notices), ["Warning: first"]);

    harness.queue_notice("Warning: second");
    let b = harness.command_snapshot();
    answer_snapshot(&mut jjfsd, 3, vec![]).await;
    let (notices, b) = b.await.unwrap();
    assert_eq!(
        warnings(&notices),
        ["Warning: second"],
        "B doesn't show A's warning again"
    );

    harness.command_failing_before_its_snapshot();
    assert_eq!(
        harness.queued_notices(),
        Vec::<String>::new(),
        "a command that failed before its snapshot had no warnings to give back"
    );
    a.end(true);
    b.end(false);
    assert_eq!(harness.queued_notices(), ["Warning: second"]);

    let c = harness.command_snapshot();
    answer_snapshot(&mut jjfsd, 4, vec![]).await;
    let (notices, c) = c.await.unwrap();
    assert_eq!(warnings(&notices), ["Warning: second"]);
    c.end(true);
    assert_eq!(harness.queued_notices(), Vec::<String>::new());
}

/// As `test_a_resolved_conflict_has_no_stale_warning`, but the conflict
/// stays: before the next command, another mount of the workspace moves
/// `@` to a new commit on its parent (as `jj new main` does). `@` has no
/// conflicts, but the change the writes were merged into still has them:
/// the warning is still true, and the next command shows it.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_conflict_warning_stays_when_at_moves_on() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let store = harness.repo().store().clone();
    harness.set_wc_tree_behind_jjfsd(crate::vfs::testutil::write_tree(
        &store,
        &[("a", Content::File(b"other\n"))],
    ));
    let entry = written(&mut jjfsd, "a", b"mine\n").await;
    jjfsd
        .send(FromJjfsd::WorkspaceDirty(v1alpha::WorkspaceDirty {
            workspace: Some(jjfsd.workspace.clone()),
            stopping: false,
        }))
        .await;
    answer_snapshot(&mut jjfsd, 2, vec![entry]).await;
    answer_retire_and_follow(&mut jjfsd, 2).await;
    until_recorded_at_head(&harness).await;
    let conflicted = harness.wc_commit();
    assert!(conflicted.has_conflict(), "the merge conflicts");

    // The other mount runs `jj new` on `@`'s parent.
    let repo = harness.repo();
    let mut tx = repo.start_transaction();
    let new = tx
        .repo_mut()
        .new_commit(conflicted.parent_ids().to_vec(), store.empty_merged_tree())
        .write()
        .block_on()
        .unwrap();
    tx.repo_mut()
        .set_wc_commit(
            jj_lib::ref_name::WorkspaceName::DEFAULT.to_owned(),
            new.id().clone(),
        )
        .unwrap();
    tx.commit("test: jj new elsewhere").block_on().unwrap();

    let snapshot = harness.snapshot_reporting();
    answer_snapshot(&mut jjfsd, 3, vec![]).await;
    answer_checkout(&mut jjfsd).await;
    let (_, notices) = snapshot.await.unwrap();
    assert!(!harness.wc_commit().has_conflict(), "@ moved on");
    assert_eq!(
        visible_of_change(&harness, &conflicted),
        [conflicted.id().clone()],
        "the conflicted change is still there"
    );
    assert!(
        notices
            .iter()
            .any(|notice| notice.contains("now has conflicts")),
        "{notices:?}"
    );
}

/// A command that failed gave its warning back, for the next command. A
/// background snapshot before that command doesn't make the warning its
/// own: the next command shows it as the failed one would have, without
/// "Before this command, in the background".
#[tokio::test(flavor = "multi_thread")]
async fn test_a_failed_commands_warning_isnt_from_the_background() {
    let harness = Harness::new().await;
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    // What a failed command gives back.
    harness.queue_notice("Warning: the command's");
    let background = harness.background_snapshot();
    answer_snapshot(&mut jjfsd, 2, vec![]).await;
    background.await.unwrap();

    let snapshot = harness.snapshot_reporting();
    answer_snapshot(&mut jjfsd, 3, vec![]).await;
    let (_, notices) = snapshot.await.unwrap();
    assert_eq!(warnings(&notices), ["Warning: the command's"]);
}

/// A background snapshot signs the commit it writes as a command would:
/// the signing program gets the environment of the latest client (here
/// its `GNUPGHOME`), not an empty one nor jj-daemon's own.
#[tokio::test(flavor = "multi_thread")]
async fn test_background_snapshot_signs_with_the_clients_environment() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let gnupghome = harness.sign_with_client_gnupghome();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;

    let entry = written(&mut jjfsd, "b", b"b\n").await;
    let background = harness.background_snapshot();
    answer_snapshot(&mut jjfsd, 2, vec![entry]).await;
    jjfsd.answer_checkouts_until(background).await.unwrap();
    assert_eq!(harness.wc_files(), ["a", "b"]);
    assert!(harness.wc_commit().is_signed(), "the snapshot is signed");
    let seen = std::fs::read_to_string(gnupghome.join("env")).unwrap();
    assert!(
        seen.contains(&format!("GNUPGHOME={}\n", gnupghome.display())),
        "{seen}"
    );
}

/// As `test_settle_of_a_lost_snapshot_records_its_writes_again`, in a
/// background snapshot, which then fails: jjfsd fails the checkout of a new
/// write. The lost writes are recorded again in `@` by then, and that
/// stays: the next command says so.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_failed_background_snapshot_keeps_what_it_settled() {
    let harness = Harness::new().await;
    let wc = harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let store = harness.repo().store().clone();
    let with_writes = crate::vfs::testutil::write_tree(
        &store,
        &[("a", Content::File(b"a\n")), ("x", Content::File(b"x\n"))],
    );
    let repo = harness.repo();
    let mut tx = repo.start_transaction();
    let written_commit = async {
        tx.repo_mut()
            .rewrite_commit(&wc)
            .await
            .set_tree(with_writes.clone())
            .write()
            .await
    }
    .block_on()
    .unwrap();
    drop(tx);
    let lost = jj_lib::op_store::OperationId::new(vec![0xab; 64]);
    record_pending(
        &harness,
        crate::vfs::working_copy::Pending {
            operation_id: Some(lost.clone()),
            at_operation_id: None,
            root: root_of(&with_writes),
            tree: with_writes.clone(),
            commit_id: Some(written_commit.id().clone()),
            kind: crate::vfs::working_copy::PendingKind::Snapshot,
            base_tree: None,
            transaction_id: None,
            instance_id: None,
            writes_elsewhere: false,
        },
    );
    jjfsd.root = root_of(&with_writes);

    let entry = written(&mut jjfsd, "c", b"c\n").await;
    let background = harness.background_snapshot();
    answer_snapshot(&mut jjfsd, 2, vec![entry.clone()]).await;
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    jjfsd
        .send(FromJjfsd::Error(v1alpha::ControlError {
            request_id: request.request_id,
            code: v1alpha::ControlErrorCode::Internal.into(),
            message: "disk full".to_owned(),
        }))
        .await;
    background.await.unwrap_err();
    assert_eq!(harness.wc_files(), ["a", "x"], "the lost writes are in @");
    // jj-daemon drops the session after the error, so that jjfsd attaches
    // again with the instance id it holds now (here none, as an older
    // jjfsd), still holding the write; the attach asks for a snapshot, which
    // records it.
    assert!(jjfsd.stream_ended().await, "jj-daemon kept the session");
    let root = jjfsd.root.clone();
    let mut jjfsd = ScriptedJjfsd::try_attach_at(&harness, root).await.unwrap();
    answer_snapshot(&mut jjfsd, 3, vec![entry]).await;
    answer_checkout(&mut jjfsd).await;
    until_recorded_at_head(&harness).await;

    let snapshot = harness.snapshot_reporting();
    answer_snapshot(&mut jjfsd, 4, vec![]).await;
    let (_, notices) = snapshot.await.unwrap();
    assert_eq!(harness.wc_files(), ["a", "c", "x"]);
    assert!(
        notices
            .iter()
            .any(|notice| notice.contains(&lost.hex()[..12])),
        "{notices:?}"
    );
}

/// As `test_settle_of_a_lost_snapshot_records_its_writes_again`, but
/// another mount abandoned `@` since (its change has no visible commit),
/// and the same snapshot brings a new write (`c`). The lost writes go into
/// the new `@`, and so does the new write: the abandoned change stays
/// abandoned.
#[tokio::test(flavor = "multi_thread")]
async fn test_lost_snapshot_of_an_abandoned_change_doesnt_revive_it() {
    let harness = Harness::new().await;
    let wc = harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let store = harness.repo().store().clone();
    let with_writes = crate::vfs::testutil::write_tree(
        &store,
        &[("a", Content::File(b"a\n")), ("x", Content::File(b"x\n"))],
    );
    let repo = harness.repo();
    let mut tx = repo.start_transaction();
    let lost_commit = async {
        tx.repo_mut()
            .rewrite_commit(&wc)
            .await
            .set_tree(with_writes.clone())
            .write()
            .await
    }
    .block_on()
    .unwrap();
    drop(tx);
    record_pending(
        &harness,
        crate::vfs::working_copy::Pending {
            operation_id: Some(jj_lib::op_store::OperationId::new(vec![0xab; 64])),
            at_operation_id: None,
            root: root_of(&with_writes),
            tree: with_writes.clone(),
            commit_id: Some(lost_commit.id().clone()),
            kind: crate::vfs::working_copy::PendingKind::Snapshot,
            base_tree: None,
            transaction_id: None,
            instance_id: None,
            writes_elsewhere: false,
        },
    );
    jjfsd.root = root_of(&with_writes);
    // Another mount abandons `@`: the workspace gets a new empty `@`.
    let repo = harness.repo();
    let mut tx = repo.start_transaction();
    tx.repo_mut().record_abandoned_commit(&wc);
    tx.repo_mut().rebase_descendants().block_on().unwrap();
    tx.commit("test: abandon @ elsewhere").block_on().unwrap();
    let new_at = harness.wc_commit();
    assert_ne!(new_at.change_id(), wc.change_id());

    let entry = written(&mut jjfsd, "c", b"c\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 2, vec![entry]).await;
    answer_retire_and_follow(&mut jjfsd, 2).await;
    snapshot.await.unwrap();
    assert_eq!(harness.wc_commit().change_id(), new_at.change_id());
    // The writes are merged into the new `@`, which doesn't have `a`.
    assert_eq!(harness.wc_files(), ["c", "x"]);
    assert_eq!(
        visible_of_change(&harness, &wc),
        Vec::<jj_lib::backend::CommitId>::new(),
        "the abandoned change stays abandoned"
    );
    until_recorded_at_head(&harness).await;
}

/// Runs a command as jj-daemon does, in a blocking task: `jj new` on the
/// root commit (an empty tree), described as `description`, checked out on
/// jjfsd before the publish and published with the move of the
/// workspace's record. Returns the task.
fn spawn_new_on_root(
    harness: &Harness,
    description: &'static str,
) -> tokio::task::JoinHandle<Result<(), crate::error::DaemonError>> {
    let daemon = harness.daemon().clone();
    let workspace_ref = harness.workspace.clone();
    tokio::task::spawn_blocking(move || {
        let entry = crate::vfs::registry_entry(&daemon, &workspace_ref).unwrap();
        let invocation = crate::vfs::background_invocation(&daemon, &entry).unwrap();
        let cached = daemon.workspaces.get(&invocation).unwrap();
        let mut workspace = daemon.workspaces.lock(&cached).unwrap();
        let claim = crate::server::Claim::of(&workspace, &invocation.settings)
            .unwrap()
            .unwrap();
        let repo = workspace
            .repo_loader()
            .load_at_head(None)
            .block_on()
            .unwrap();
        let name = workspace.workspace_name().to_owned();
        let mut tx = repo.start_transaction();
        let root_commit = repo.store().root_commit_id().clone();
        let new = tx
            .repo_mut()
            .new_commit(vec![root_commit], repo.store().empty_merged_tree())
            .set_description(description)
            .write()
            .block_on()
            .unwrap();
        tx.repo_mut().set_wc_commit(name, new.id().clone()).unwrap();
        tx.repo_mut().rebase_descendants().block_on().unwrap();
        crate::publish::publish(
            tx,
            "new empty commit",
            &mut workspace,
            &invocation,
            Some(&claim),
            before_publish(&daemon, &invocation),
            || {},
        )
        .map(drop)
    })
}

/// In jj-server: a command whose checkout jjfsd applied, and whose publish
/// jj-server refused because another machine moved the workspace's record
/// (to `@` with `x`). Returns jjfsd, which serves the refused command's
/// tree (an empty one), and the operation the record is at.
async fn refused_command(harness: &Harness) -> (ScriptedJjfsd, Vec<u8>) {
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(harness).await;
    let command = spawn_new_on_root(harness, "refused");
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    move_record_elsewhere(harness, &[("x", Content::File(b"x\n"))]);
    let moved = harness.record_operation();
    jjfsd
        .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
            request_id: request.request_id,
        }))
        .await;
    jjfsd.root = request.root_tree_id.clone();
    let err = command.await.unwrap().unwrap_err();
    assert_eq!(
        err.reason,
        crate::server::WORKSPACE_MOVED_ON_SERVER,
        "{err:?}"
    );
    (jjfsd, moved)
}

/// In jj-server: after a refused command, the mount writes `b` on the tree
/// it serves, the refused command's, before any snapshot has brought it to
/// `@`. The next snapshot records `b` in `@`, merged three ways with that
/// tree as the base, instead of failing with `VFS_UNKNOWN_BASE` (and every
/// later snapshot with it).
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_write_after_a_refused_command_is_recorded() {
    let harness = Harness::new_server().await;
    let (mut jjfsd, moved) = refused_command(&harness).await;

    // The mount writes b on the tree it serves (the refused command's)
    // before any snapshot has followed @.
    let entry = written(&mut jjfsd, "b", b"b\n").await;
    // The snapshot also checks out the tree with the write (retiring it),
    // then `@`'s: answered as it runs.
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        snapshot_answering_checkouts(&harness, &mut jjfsd, 1, vec![entry]),
    )
    .await
    .expect("the snapshot hangs");
    assert!(
        result.is_ok(),
        "the write after a refused command: {:?}",
        result.err()
    );
    assert!(
        harness.wc_files().contains(&"b".to_owned()),
        "@ has {:?}",
        harness.wc_files()
    );
    assert_eq!(harness.wc_files(), ["b", "x"]);
    assert_ne!(harness.wc_commit().description(), "refused\n");
    assert_ne!(harness.record_operation(), moved, "the write is published");
    assert_eq!(
        harness.record_operation(),
        harness.repo().op_id().as_bytes()
    );
    assert_eq!(
        jjfsd.root,
        root_of(&harness.wc_commit().tree()),
        "the mount shows @"
    );
    until_recorded_at_head(&harness).await;
}

/// With the local stores: jjfsd applied a command's checkout, whose
/// operation can't be read any more (`jj op abandon`, `jj util gc`), so it
/// can't be published and its record is dropped. The mount then writes on
/// the tree it serves, the command's: the next snapshot records the write
/// in `@`, merged three ways with that tree as the base, instead of failing
/// with `VFS_UNKNOWN_BASE`.
#[tokio::test(flavor = "multi_thread")]
async fn test_write_after_an_unpublishable_command_is_recorded() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let store = harness.repo().store().clone();
    let commands = crate::vfs::testutil::write_tree(&store, &[("x", Content::File(b"x\n"))]);
    record_pending(
        &harness,
        crate::vfs::working_copy::Pending {
            operation_id: Some(jj_lib::op_store::OperationId::new(vec![0xab; 64])),
            at_operation_id: None,
            root: root_of(&commands),
            tree: commands.clone(),
            commit_id: None,
            kind: crate::vfs::working_copy::PendingKind::Command,
            base_tree: None,
            transaction_id: None,
            instance_id: None,
            writes_elsewhere: false,
        },
    );
    // jjfsd applied that checkout, and the mount writes on it.
    jjfsd.root = root_of(&commands);
    let entry = written(&mut jjfsd, "b", b"b\n").await;
    let result = snapshot_answering_checkouts(&harness, &mut jjfsd, 1, vec![entry]).await;
    assert!(result.is_ok(), "{:?}", result.err());
    assert_eq!(pending_root(&harness), None);
    // The command's `x` is gone with its operation; the write is in `@`.
    assert_eq!(harness.wc_files(), ["a", "b"]);
    assert_eq!(
        jjfsd.root,
        root_of(&harness.wc_commit().tree()),
        "the mount shows @"
    );
    until_recorded_at_head(&harness).await;
}

/// A snapshot's checkout answer is lost, another machine or mount moves
/// `@` (to X), and jjfsd restarts on `@` at head, X. Before its attach
/// reaches jj-daemon, `@` moves again (to Y). jjfsd serves X, which is
/// neither the pending tree, nor the working copy's, nor `@`'s when the
/// attach merges the pending writes into `@`. The working copy records X
/// all the same: a write the mount then makes on it is merged into `@`
/// three ways, instead of failing with `VFS_UNKNOWN_BASE`.
async fn write_after_a_reattach_on_an_older_at(harness: Harness, elsewhere: Elsewhere) {
    harness.set_wc_files(&[("o", Content::File(b"o\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let entry = written(&mut jjfsd, "a", b"a\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    let ToJjfsd::CheckoutRequest(_request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    drop(jjfsd);
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, "VFS_CHECKOUT_UNCERTAIN", "{err:?}");
    move_at_elsewhere(
        &harness,
        elsewhere,
        &[("o", Content::File(b"o\n")), ("x", Content::File(b"x\n"))],
    );
    let older_root = root_of(&harness.wc_commit().tree());
    move_at_elsewhere(
        &harness,
        elsewhere,
        &[
            ("o", Content::File(b"o\n")),
            ("x", Content::File(b"x\n")),
            ("y", Content::File(b"y\n")),
        ],
    );
    let mut jjfsd = ScriptedJjfsd::try_attach_at(&harness, older_root)
        .await
        .unwrap();
    assert_eq!(pending_root(&harness), None);

    let entry = written(&mut jjfsd, "c", b"c\n").await;
    let result = snapshot_after_a_reattach(&harness, &mut jjfsd, 1, vec![entry]).await;
    assert!(result.is_ok(), "{:?}", result.err());
    assert_eq!(harness.wc_files(), ["a", "c", "o", "x", "y"]);
    let wc = harness.wc_commit();
    assert_eq!(
        visible_of_change(&harness, &wc),
        [wc.id().clone()],
        "not divergent"
    );
    assert_eq!(jjfsd.root, root_of(&wc.tree()), "the mount shows @");
    until_recorded_at_head(&harness).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_write_after_a_reattach_on_an_older_at_is_recorded() {
    write_after_a_reattach_on_an_older_at(Harness::new_server().await, Elsewhere::Server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_write_after_a_reattach_on_an_older_at_is_recorded() {
    write_after_a_reattach_on_an_older_at(Harness::new().await, Elsewhere::Local).await;
}

/// The result of [`super::settle_applied`].
type Settled = Result<
    Option<(
        jj_lib::op_store::OperationId,
        Option<jj_lib::backend::CommitId>,
    )>,
    crate::error::DaemonError,
>;

/// A snapshot's operation X is published (its checkout's answer was lost
/// after the publish, say), and another machine or mount built on it,
/// editing the same file, and moved `@`. Its pending checkout is then
/// settled while the operation heads read wrong once (`fault`): X's writes
/// must not be merged into `@` again, which would turn the other side's
/// edit into a conflict. Then it is settled again, with the operation
/// heads read right, which finds X published. Returns what the first settle
/// returned.
async fn settle_published_snapshot_with_faulty_op_heads(
    harness: &Harness,
    elsewhere: Elsewhere,
    fault: crate::vfs::testutil::OpHeadsFault,
) -> Settled {
    let base = harness.set_wc_files(&[("o", Content::File(b"o\n"))]);
    let before = harness.repo().op_id().clone();
    // X: the mount's snapshot, published.
    move_at_elsewhere(
        harness,
        elsewhere,
        &[("a", Content::File(b"1\n")), ("o", Content::File(b"o\n"))],
    );
    let x = harness.repo().op_id().clone();
    let x_wc = harness.wc_commit();
    // Y, on top of X: the other side edits `a`.
    move_at_elsewhere(
        harness,
        elsewhere,
        &[("a", Content::File(b"2\n")), ("o", Content::File(b"o\n"))],
    );
    let y = harness.repo().op_id().clone();
    let pending = crate::vfs::working_copy::Pending {
        operation_id: Some(x.clone()),
        at_operation_id: None,
        root: root_of(&x_wc.tree()),
        tree: x_wc.tree(),
        commit_id: Some(x_wc.id().clone()),
        kind: crate::vfs::working_copy::PendingKind::Snapshot,
        base_tree: Some(base.tree()),
        transaction_id: None,
        instance_id: None,
        writes_elsewhere: false,
    };
    let fault = match fault {
        crate::vfs::testutil::OpHeadsFault::Stale(_) => {
            crate::vfs::testutil::OpHeadsFault::Stale(vec![before.clone()])
        }
        fault => fault,
    };
    let workspace = harness.load_backing_workspace();
    let claim = crate::server::Claim::of(&workspace, &crate::vfs::testutil::settings()).unwrap();
    let key = crate::vfs::key_of(&harness.workspace);
    let base_tree = base.tree();
    let settle = |faults| {
        super::settle_applied(
            &harness.repo_loader_with_op_heads_faults(faults),
            claim.as_ref(),
            jj_lib::ref_name::WorkspaceName::DEFAULT,
            &key,
            &pending,
            &super::WcRecord {
                operation_id: &before,
                tree: &base_tree,
                commit_id: Some(base.id()),
                stores: None,
            },
            &mut vec![],
        )
    };
    let settled = settle(vec![fault]);
    assert_eq!(
        harness.repo().op_id(),
        &y,
        "X's writes were merged into @ again: {settled:?}"
    );
    assert_eq!(served_text(&harness.wc_commit().tree(), "a"), "2\n");
    let again = settle(vec![]);
    assert_eq!(
        again.unwrap(),
        Some((x.clone(), Some(x_wc.id().clone()))),
        "published already"
    );
    assert_eq!(harness.repo().op_id(), &y);
    settled
}

/// [`settle_published_snapshot_with_faulty_op_heads`], with an error
/// reading the operation heads: the settle fails, which keeps the record
/// for a later try.
async fn settle_with_unreadable_op_heads(harness: Harness, elsewhere: Elsewhere) {
    let settled = settle_published_snapshot_with_faulty_op_heads(
        &harness,
        elsewhere,
        crate::vfs::testutil::OpHeadsFault::Fail,
    )
    .await;
    let err = settled.unwrap_err();
    assert!(err.message.contains("operation heads"), "{err:?}");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_settle_with_unreadable_op_heads_keeps_the_record() {
    settle_with_unreadable_op_heads(Harness::new_server().await, Elsewhere::Server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_settle_with_unreadable_op_heads_keeps_the_record() {
    settle_with_unreadable_op_heads(Harness::new().await, Elsewhere::Local).await;
}

/// [`settle_published_snapshot_with_faulty_op_heads`], with operation
/// heads from before X, as from a reader that lags: the publish is refused
/// as moved, and the settle then finds X published.
async fn settle_with_stale_op_heads(harness: Harness, elsewhere: Elsewhere) {
    let settled = settle_published_snapshot_with_faulty_op_heads(
        &harness,
        elsewhere,
        crate::vfs::testutil::OpHeadsFault::Stale(vec![]),
    )
    .await;
    assert!(matches!(settled, Ok(Some((_, Some(_))))), "{settled:?}");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_settle_with_stale_op_heads_doesnt_merge_again() {
    settle_with_stale_op_heads(Harness::new_server().await, Elsewhere::Server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_settle_with_stale_op_heads_doesnt_merge_again() {
    settle_with_stale_op_heads(Harness::new().await, Elsewhere::Local).await;
}

/// Removes `pending_kind` from the backing workspace's VFS state file, as
/// an older jj-daemon wrote it.
fn strip_pending_kind(harness: &Harness) {
    let state = vfs_state(harness);
    let text = std::fs::read_to_string(&state).unwrap();
    assert!(text.contains("pending_kind"), "{text}");
    let old: Vec<&str> = text
        .lines()
        .filter(|line| !line.starts_with("pending_kind"))
        .collect();
    std::fs::write(&state, old.join("\n")).unwrap();
}

/// In jj-server: a command's pending checkout, written by an older
/// jj-daemon that recorded no kind, is refused. It is settled as the
/// command its operation's metadata says it is (not a snapshot): it isn't
/// published, and the mount follows `@`.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_refused_command_without_a_recorded_kind_is_not_published() {
    let harness = Harness::new_server().await;
    let (mut jjfsd, moved) = refused_command(&harness).await;
    strip_pending_kind(&harness);

    let result = snapshot_answering_checkouts(&harness, &mut jjfsd, 1, vec![]).await;
    assert!(result.is_ok(), "{:?}", result.err());
    assert_eq!(
        harness.record_operation(),
        moved,
        "the command stays refused"
    );
    assert_eq!(harness.wc_files(), ["x"]);
    assert_ne!(harness.wc_commit().description(), "refused\n");
    assert_eq!(
        jjfsd.root,
        root_of(&harness.wc_commit().tree()),
        "the mount shows @"
    );
    assert_eq!(pending_root(&harness), None);
}

/// A pending checkout whose operation is published already (its answer was
/// lost after the publish, say) names a tree jjfsd doesn't serve: another
/// machine or mount moved `@` (to X), jjfsd restarted on X, and `@` moved
/// again (to Y) before its attach reached jj-daemon. The record is dropped,
/// and the working copy records X, which jjfsd serves, with `@`: a write
/// the mount then makes on X is merged into `@` three ways, instead of
/// failing with `VFS_UNKNOWN_BASE`.
async fn write_after_a_dropped_record_on_an_older_at(harness: Harness, elsewhere: Elsewhere) {
    harness.set_wc_files(&[("o", Content::File(b"o\n"))]);
    let jjfsd = ScriptedJjfsd::attach(&harness).await;
    let published = harness.repo().op_id().clone();
    let store = harness.repo().store().clone();
    let applied = crate::vfs::testutil::write_tree(
        &store,
        &[("o", Content::File(b"o\n")), ("p", Content::File(b"p\n"))],
    );
    record_pending(
        &harness,
        crate::vfs::working_copy::Pending {
            operation_id: Some(published),
            at_operation_id: None,
            root: root_of(&applied),
            tree: applied,
            commit_id: None,
            kind: crate::vfs::working_copy::PendingKind::Snapshot,
            base_tree: None,
            transaction_id: None,
            instance_id: None,
            writes_elsewhere: false,
        },
    );
    drop(jjfsd);
    move_at_elsewhere(
        &harness,
        elsewhere,
        &[("o", Content::File(b"o\n")), ("x", Content::File(b"x\n"))],
    );
    let older_root = root_of(&harness.wc_commit().tree());
    move_at_elsewhere(
        &harness,
        elsewhere,
        &[
            ("o", Content::File(b"o\n")),
            ("x", Content::File(b"x\n")),
            ("y", Content::File(b"y\n")),
        ],
    );
    let mut jjfsd = ScriptedJjfsd::try_attach_at(&harness, older_root)
        .await
        .unwrap();
    assert_eq!(pending_root(&harness), None);

    // The view lags `@`, so the attach starts a background snapshot too:
    // whichever snapshot comes first sees the write; every request is
    // answered until the command's snapshot ends.
    let mut entries = vec![written(&mut jjfsd, "c", b"c\n").await];
    let snapshot = harness.snapshot();
    let mut snapshot = std::pin::pin!(snapshot);
    let mut snapshot_gen = 0;
    let result = loop {
        tokio::select! {
            result = &mut snapshot => break result,
            request = jjfsd.next_request() => match request {
                ToJjfsd::SnapshotRequest(request) => {
                    snapshot_gen += 1;
                    jjfsd
                        .send(FromJjfsd::SnapshotResult(v1alpha::SnapshotResult {
                            request_id: request.request_id,
                            snapshot_gen,
                            entries: std::mem::take(&mut entries),
                            base_root_tree_id: jjfsd.root.clone(),
                        }))
                        .await;
                }
                ToJjfsd::CheckoutRequest(request) => {
                    jjfsd
                        .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
                            request_id: request.request_id,
                        }))
                        .await;
                    jjfsd.root = request.root_tree_id.clone();
                }
                ToJjfsd::Settings(_) => panic!("Settings come once, before any request"),
            },
        }
    };
    assert!(result.is_ok(), "{:?}", result.err());
    assert_eq!(harness.wc_files(), ["c", "o", "x", "y"]);
    assert_eq!(
        jjfsd.root,
        root_of(&harness.wc_commit().tree()),
        "the mount shows @"
    );
    until_recorded_at_head(&harness).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_write_after_a_dropped_record_on_an_older_at_is_recorded() {
    write_after_a_dropped_record_on_an_older_at(Harness::new_server().await, Elsewhere::Server)
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_write_after_a_dropped_record_on_an_older_at_is_recorded() {
    write_after_a_dropped_record_on_an_older_at(Harness::new().await, Elsewhere::Local).await;
}

/// The backing workspace in `backing`, loaded as another jj process
/// would: with another seed than the harness's, so that its new commits get
/// other change ids than the harness's.
fn load_workspace(backing: &std::path::Path) -> jj_lib::workspace::Workspace {
    let mut config = jj_lib::config::StackedConfig::with_defaults();
    for text in [
        crate::vfs::testutil::USER_CONFIG,
        "debug.randomness-seed = 4242",
    ] {
        config.add_layer(
            jj_lib::config::ConfigLayer::parse(jj_lib::config::ConfigSource::User, text).unwrap(),
        );
    }
    let settings = jj_lib::settings::UserSettings::from_config_and_home_dir(config, None).unwrap();
    jj_lib::default_backend_factories::default_workspace_loader_factory()
        .create(backing)
        .unwrap()
        .load(
            &settings,
            &crate::server::store_factories(),
            &crate::vfs::working_copy_factories(),
        )
        .unwrap()
}

/// How another machine or mount moves `default`'s `@`.
#[derive(Clone, Copy)]
enum MoveAt {
    /// `jj new`: a new empty commit on top of `@`.
    New,
    /// `jj edit`: to a new commit with `o` on the root commit.
    Edit,
    /// A snapshot there: `@` rewritten with these files as its tree.
    Rewrite(&'static [(&'static str, &'static [u8])]),
}

/// Moves `default`'s `@` in the repository of `backing` as `how` says, and
/// publishes that as another machine (`Server`: with the move of the
/// workspace's record on jj-server, as its jj-daemon does) or mount
/// (`Local`: on the local operation heads) does. Returns the new `@`.
fn move_at_in(
    backing: &std::path::Path,
    elsewhere: Elsewhere,
    how: MoveAt,
) -> jj_lib::commit::Commit {
    let name = jj_lib::ref_name::WorkspaceName::DEFAULT;
    let workspace = load_workspace(backing);
    let repo = workspace
        .repo_loader()
        .load_at_head(Some(name))
        .block_on()
        .unwrap();
    let store = repo.store().clone();
    let wc = store
        .get_commit(repo.view().get_wc_commit_id(name).unwrap())
        .unwrap();
    let mut tx = repo.start_transaction();
    let new_at = match how {
        MoveAt::New => tx
            .repo_mut()
            .new_commit(vec![wc.id().clone()], wc.tree())
            .write()
            .block_on()
            .unwrap(),
        MoveAt::Edit => tx
            .repo_mut()
            .new_commit(
                vec![store.root_commit_id().clone()],
                crate::vfs::testutil::write_tree(&store, &[("o", Content::File(b"o\n"))]),
            )
            .write()
            .block_on()
            .unwrap(),
        MoveAt::Rewrite(files) => {
            let files: Vec<_> = files
                .iter()
                .map(|(path, content)| (*path, Content::File(content)))
                .collect();
            let tree = crate::vfs::testutil::write_tree(&store, &files);
            async {
                tx.repo_mut()
                    .rewrite_commit(&wc)
                    .await
                    .set_tree(tree)
                    .write()
                    .await
            }
            .block_on()
            .unwrap()
        }
    };
    tx.repo_mut()
        .set_wc_commit(name.to_owned(), new_at.id().clone())
        .unwrap();
    tx.repo_mut().rebase_descendants().block_on().unwrap();
    match elsewhere {
        Elsewhere::Local => {
            tx.commit("test: elsewhere").block_on().unwrap();
        }
        Elsewhere::Server => {
            let written = tx
                .write("test: elsewhere")
                .block_on()
                .unwrap()
                .leave_unpublished();
            let claim = crate::server::Claim::of(&workspace, &crate::vfs::testutil::settings())
                .unwrap()
                .expect("a backing workspace in jj-server");
            let checked = claim.check(written.operation()).unwrap();
            claim.publish(&checked, written.operation()).unwrap();
        }
    }
    new_at
}

/// Records as pending an unpublished "snapshot working copy" operation on
/// the head that rewrites `@` with `files` as its tree (W), as a snapshot
/// whose publish was refused leaves it: with the tree the writes were made
/// on (`@`'s) if `into_at` (the writes went into `@`), else without (say,
/// the snapshot was a merge with the head). jjfsd serves W. Returns the
/// rewritten commit.
fn pending_snapshot(
    harness: &Harness,
    jjfsd: &mut ScriptedJjfsd,
    files: &[(&str, Content<'_>)],
    into_at: bool,
) -> jj_lib::commit::Commit {
    let wc = harness.wc_commit();
    let store = harness.repo().store().clone();
    let with_writes = crate::vfs::testutil::write_tree(&store, files);
    let repo = harness.repo();
    let mut tx = repo.start_transaction();
    tx.set_is_snapshot(true);
    let written_wc = async {
        tx.repo_mut()
            .rewrite_commit(&wc)
            .await
            .set_tree(with_writes.clone())
            .write()
            .await
    }
    .block_on()
    .unwrap();
    tx.repo_mut().rebase_descendants().block_on().unwrap();
    let written = tx
        .write("snapshot working copy")
        .block_on()
        .unwrap()
        .leave_unpublished();
    record_pending(
        harness,
        crate::vfs::working_copy::Pending {
            operation_id: Some(written.op_id().clone()),
            at_operation_id: None,
            root: root_of(&with_writes),
            tree: with_writes.clone(),
            commit_id: Some(written_wc.id().clone()),
            kind: crate::vfs::working_copy::PendingKind::Snapshot,
            base_tree: into_at.then(|| wc.tree()),
            transaction_id: None,
            instance_id: None,
            writes_elsewhere: false,
        },
    );
    jjfsd.root = root_of(&with_writes);
    written_wc
}

/// Whether `notices` say that the writes went into a commit of `change`'s
/// change instead of `@`.
fn says_went_into(notices: &[String], change: &jj_lib::commit::Commit) -> bool {
    let short_change = &change.change_id().reverse_hex()[..12];
    notices
        .iter()
        .any(|notice| notice.contains("went into commit") && notice.contains(short_change))
}

/// The one visible commit of `commit`'s change at head.
fn only_visible_of_change(
    harness: &Harness,
    commit: &jj_lib::commit::Commit,
) -> jj_lib::commit::Commit {
    let [id] = &visible_of_change(harness, commit)[..] else {
        panic!(
            "the change isn't visible once: {:?}",
            visible_of_change(harness, commit)
        );
    };
    harness.repo().store().get_commit(id).unwrap()
}

/// A snapshot's operation without a base tree (its writes didn't go into
/// `@` the usual way) is left unpublished with its checkout applied, and
/// another machine or mount then moves `@` on purpose (`how`: `jj new` or
/// `jj edit`). The snapshot that settles it merges its operation with the
/// head's, and the other side's move of `@` stands: the writes stay in
/// their change, with the notice, as when `record_writes` falls back to
/// that merge.
async fn settle_by_a_merge_keeps_a_move_of_at(harness: Harness, elsewhere: Elsewhere, how: MoveAt) {
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let written = pending_snapshot(
        &harness,
        &mut jjfsd,
        &[("a", Content::File(b"a\n")), ("b", Content::File(b"b\n"))],
        false,
    );
    let moved = move_at_in(&harness.backing, elsewhere, how);

    let notices = snapshot_with_later_writes(&harness, &mut jjfsd, 1, vec![], false, None).await;
    assert_eq!(pending_root(&harness), None);
    let wc = harness.wc_commit();
    assert_eq!(
        wc.change_id(),
        moved.change_id(),
        "the other side's move of @ stands"
    );
    assert_eq!(
        files_of(&only_visible_of_change(&harness, &written)),
        ["a", "b"]
    );
    assert!(says_went_into(&notices, &written), "{notices:?}");
    assert_eq!(jjfsd.root, root_of(&wc.tree()), "the mount shows @");
    until_recorded_at_head(&harness).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_settle_by_a_merge_keeps_jj_new_elsewhere() {
    settle_by_a_merge_keeps_a_move_of_at(
        Harness::new_server().await,
        Elsewhere::Server,
        MoveAt::New,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_settle_by_a_merge_keeps_jj_edit_elsewhere() {
    settle_by_a_merge_keeps_a_move_of_at(
        Harness::new_server().await,
        Elsewhere::Server,
        MoveAt::Edit,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_settle_by_a_merge_keeps_jj_new_elsewhere() {
    settle_by_a_merge_keeps_a_move_of_at(Harness::new().await, Elsewhere::Local, MoveAt::New).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_settle_by_a_merge_keeps_jj_edit_elsewhere() {
    settle_by_a_merge_keeps_a_move_of_at(Harness::new().await, Elsewhere::Local, MoveAt::Edit)
        .await;
}

/// A snapshot whose writes went into `@` is left unpublished with its
/// checkout applied, and another machine or mount then runs `jj edit`
/// elsewhere. The snapshot that settles it puts the writes where
/// `record_writes` does: into the change they were made on, with the
/// notice, not into the unrelated new `@`.
async fn settle_after_edit_elsewhere_keeps_the_writes_in_their_change(
    harness: Harness,
    elsewhere: Elsewhere,
) {
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let written = pending_snapshot(
        &harness,
        &mut jjfsd,
        &[("a", Content::File(b"a\n")), ("b", Content::File(b"b\n"))],
        true,
    );
    let other = move_at_in(&harness.backing, elsewhere, MoveAt::Edit);

    let notices = snapshot_with_later_writes(&harness, &mut jjfsd, 1, vec![], false, None).await;
    assert_eq!(pending_root(&harness), None);
    assert_eq!(harness.wc_commit().id(), other.id(), "@ is unchanged");
    assert_eq!(
        files_of(&only_visible_of_change(&harness, &written)),
        ["a", "b"]
    );
    assert!(says_went_into(&notices, &written), "{notices:?}");
    assert_eq!(jjfsd.root, root_of(&other.tree()), "the mount shows @");
    until_recorded_at_head(&harness).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_settle_after_edit_elsewhere_keeps_the_writes_in_their_change() {
    settle_after_edit_elsewhere_keeps_the_writes_in_their_change(
        Harness::new_server().await,
        Elsewhere::Server,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_settle_after_edit_elsewhere_keeps_the_writes_in_their_change() {
    settle_after_edit_elsewhere_keeps_the_writes_in_their_change(
        Harness::new().await,
        Elsewhere::Local,
    )
    .await;
}

/// The backing workspace's VFS state file.
fn vfs_state_file(harness: &Harness) -> std::path::PathBuf {
    harness
        .backing
        .join(".jj")
        .join("working_copy")
        .join("vfs_state.toml")
}

/// A pending snapshot's writes are merged into a moved `@`, which makes a
/// conflict, and jj-daemon crashes after it published that merge but
/// before the working copy recorded it: the old record, with the pending
/// checkout, is back. Settling it again must not merge the same writes
/// into `@` once more, which would add another side to the conflict.
async fn settle_again_after_a_crash_adds_no_conflict_side(harness: Harness, elsewhere: Elsewhere) {
    harness.set_wc_files(&[("f", Content::File(b"base\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    pending_snapshot(
        &harness,
        &mut jjfsd,
        &[("f", Content::File(b"mine\n"))],
        true,
    );
    let served = jjfsd.root.clone();
    move_at_in(
        &harness.backing,
        elsewhere,
        MoveAt::Rewrite(&[("f", b"theirs\n")]),
    );
    let before_the_merge = std::fs::read(vfs_state_file(&harness)).unwrap();

    snapshot_with_later_writes(&harness, &mut jjfsd, 1, vec![], false, None).await;
    let merged = harness.wc_commit();
    assert!(merged.tree().has_conflict(), "f is a conflict");
    assert_eq!(pending_root(&harness), None);

    // The crash: the working copy's record from before the merge.
    std::fs::write(vfs_state_file(&harness), before_the_merge).unwrap();
    jjfsd.root = served;
    snapshot_with_later_writes(&harness, &mut jjfsd, 2, vec![], false, None).await;
    assert_eq!(pending_root(&harness), None);
    let wc = harness.wc_commit();
    assert_eq!(
        wc.tree().tree_ids().as_slice().len(),
        merged.tree().tree_ids().as_slice().len(),
        "no extra conflict side: {}",
        served_text(&wc.tree(), "f")
    );
    assert_eq!(wc.id(), merged.id(), "@ is the merge");
    until_recorded_at_head(&harness).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_settle_again_after_a_crash_adds_no_conflict_side() {
    settle_again_after_a_crash_adds_no_conflict_side(
        Harness::new_server().await,
        Elsewhere::Server,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_settle_again_after_a_crash_adds_no_conflict_side() {
    settle_again_after_a_crash_adds_no_conflict_side(Harness::new().await, Elsewhere::Local).await;
}

/// In the given attempts of the snapshots that record writes from now on,
/// after the attempt wrote its operation and before it is checked and
/// published, another machine or mount moves `@`: in attempt n, it adds
/// `xn` to `@`'s tree, which already has `o` and the files added before.
/// Returns every attempt's number, as they run.
fn move_at_in_attempts(
    harness: &Harness,
    elsewhere: Elsewhere,
    attempts: &'static [usize],
) -> std::sync::Arc<std::sync::Mutex<Vec<usize>>> {
    const FILES: &[(&str, &[u8])] = &[
        ("o", b"o\n"),
        ("x1", b"x1\n"),
        ("x2", b"x2\n"),
        ("x3", b"x3\n"),
        ("x4", b"x4\n"),
        ("x5", b"x5\n"),
    ];
    let seen = std::sync::Arc::new(std::sync::Mutex::new(vec![]));
    let backing = harness.backing.clone();
    let mut moved = 0;
    let hook = {
        let seen = seen.clone();
        move |attempt: usize| {
            seen.lock().unwrap().push(attempt);
            if attempts.contains(&attempt) {
                moved += 1;
                move_at_in(&backing, elsewhere, MoveAt::Rewrite(&FILES[..=moved]));
            }
        }
    };
    *harness.daemon().vfs.before_claim.lock().unwrap() = Some(Box::new(hook));
    seen
}

/// In jj-server: another machine moves the record after the snapshot loaded
/// the head, so the check (before jjfsd checks anything out) answers that
/// the record moved. The snapshot records the writes again on the new head
/// and publishes them; jjfsd checks out once to retire them, then follows
/// `@`.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_record_moved_before_the_check_redoes_the_merge() {
    let harness = Harness::new_server().await;
    harness.set_wc_files(&[("o", Content::File(b"o\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let attempts = move_at_in_attempts(&harness, Elsewhere::Server, &[1]);
    let entry = written(&mut jjfsd, "a", b"a\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    let (retire, follow) = answer_retire_and_follow(&mut jjfsd, 1).await;
    let repo = snapshot.await.unwrap();

    assert_eq!(*attempts.lock().unwrap(), [1, 2]);
    assert_eq!(harness.wc_files(), ["a", "o", "x1"]);
    assert_eq!(harness.record_operation(), repo.op_id().as_bytes());
    let wc = harness.wc_commit();
    assert_eq!(
        visible_of_change(&harness, &wc),
        [wc.id().clone()],
        "not divergent"
    );
    assert_ne!(retire.root_tree_id, follow.root_tree_id);
    assert_eq!(follow.root_tree_id, root_of(&wc.tree()));
    jjfsd.expect_no_request().await;
    until_recorded_at_head(&harness).await;
}

/// Another machine or mount moves `@` in the first two attempts of a
/// snapshot (in jj-server, at the check; locally, at the publish): the
/// third attempt records the writes on the latest head, with both moves.
async fn two_redos_in_a_row(harness: Harness, elsewhere: Elsewhere) {
    harness.set_wc_files(&[("o", Content::File(b"o\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let attempts = move_at_in_attempts(&harness, elsewhere, &[1, 2]);
    let entry = written(&mut jjfsd, "a", b"a\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    answer_retire_and_follow(&mut jjfsd, 1).await;
    let repo = snapshot.await.unwrap();

    assert_eq!(*attempts.lock().unwrap(), [1, 2, 3]);
    assert_eq!(harness.wc_files(), ["a", "o", "x1", "x2"]);
    let wc = harness.wc_commit();
    assert_eq!(
        visible_of_change(&harness, &wc),
        [wc.id().clone()],
        "not divergent"
    );
    match elsewhere {
        Elsewhere::Server => assert_eq!(harness.record_operation(), repo.op_id().as_bytes()),
        Elsewhere::Local => assert_one_head_and_at(&harness),
    }
    assert_eq!(jjfsd.root, root_of(&wc.tree()), "the mount shows @");
    jjfsd.expect_no_request().await;
    until_recorded_at_head(&harness).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_two_redos_in_a_row() {
    two_redos_in_a_row(Harness::new_server().await, Elsewhere::Server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_two_redos_in_a_row() {
    two_redos_in_a_row(Harness::new().await, Elsewhere::Local).await;
}

/// In jj-server: another machine moves the record in every attempt, at the
/// check. After [`super::CLAIM_ATTEMPTS`] attempts the snapshot fails with
/// `WORKSPACE_MOVED_ON_SERVER`, having changed nothing: jjfsd checked
/// nothing out and keeps the writes, and a later snapshot records them.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_record_moving_in_every_attempt_fails_the_snapshot() {
    let harness = Harness::new_server().await;
    harness.set_wc_files(&[("o", Content::File(b"o\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let attempts = move_at_in_attempts(&harness, Elsewhere::Server, &[1, 2, 3, 4, 5]);
    let entry = written(&mut jjfsd, "a", b"a\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry.clone()]).await;
    let err = snapshot.await.unwrap_err();

    assert_eq!(
        *attempts.lock().unwrap(),
        (1..=super::CLAIM_ATTEMPTS).collect::<Vec<_>>()
    );
    assert_eq!(
        err.reason,
        crate::server::WORKSPACE_MOVED_ON_SERVER,
        "{err:?}"
    );
    jjfsd.expect_no_request().await;
    assert_eq!(pending_root(&harness), None);
    assert_eq!(harness.wc_files(), ["o", "x1", "x2", "x3", "x4", "x5"]);

    harness.daemon().vfs.before_claim.lock().unwrap().take();
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 2, vec![entry]).await;
    answer_retire_and_follow(&mut jjfsd, 2).await;
    snapshot.await.unwrap();
    assert_eq!(harness.wc_files(), ["a", "o", "x1", "x2", "x3", "x4", "x5"]);
    until_recorded_at_head(&harness).await;
}

/// In jj-server: another machine moves the record while jjfsd checks out
/// the first attempt's tree, so that attempt's publish is refused after
/// jjfsd retired the writes; then again at the check of every later
/// attempt. After [`super::CLAIM_ATTEMPTS`] attempts the snapshot fails
/// with `WORKSPACE_MOVED_ON_SERVER`. jjfsd serves the first attempt's tree
/// and no longer has the writes, so its pending checkout stays (the
/// redos fail at the check, before they record one), and the next snapshot
/// merges the writes into `@`.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_record_moving_after_the_checkout_keeps_the_pending_checkout() {
    let harness = Harness::new_server().await;
    harness.set_wc_files(&[("o", Content::File(b"o\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let attempts = move_at_in_attempts(&harness, Elsewhere::Server, &[2, 3, 4, 5]);
    let entry = written(&mut jjfsd, "a", b"a\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    let ToJjfsd::CheckoutRequest(retire) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    move_at_in(&harness.backing, Elsewhere::Server, MoveAt::New);
    jjfsd
        .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
            request_id: retire.request_id,
        }))
        .await;
    jjfsd.root = retire.root_tree_id.clone();
    let err = snapshot.await.unwrap_err();

    assert_eq!(
        *attempts.lock().unwrap(),
        (1..=super::CLAIM_ATTEMPTS).collect::<Vec<_>>()
    );
    assert_eq!(
        err.reason,
        crate::server::WORKSPACE_MOVED_ON_SERVER,
        "{err:?}"
    );
    assert!(err.message.contains("kept publishing"), "{err:?}");
    // Not the refusal's own hint: the mount kept the writes.
    assert_eq!(err.hints, [super::KEPT_WRITES_HINT], "{err:?}");
    jjfsd.expect_no_request().await;
    assert_eq!(pending_root(&harness), Some(retire.root_tree_id.clone()));
    assert_eq!(harness.wc_files(), ["o", "x1", "x2", "x3", "x4"]);
    assert_eq!(
        harness.record_operation(),
        harness.repo().op_id().as_bytes(),
        "the record is where the other machine put it"
    );

    harness.daemon().vfs.before_claim.lock().unwrap().take();
    let result = snapshot_answering_checkouts(&harness, &mut jjfsd, 2, vec![]).await;
    assert!(result.is_ok(), "{:?}", result.err());
    assert_eq!(harness.wc_files(), ["a", "o", "x1", "x2", "x3", "x4"]);
    assert_eq!(
        harness.record_operation(),
        harness.repo().op_id().as_bytes()
    );
    assert_eq!(
        jjfsd.root,
        root_of(&harness.wc_commit().tree()),
        "the mount shows @"
    );
    until_recorded_at_head(&harness).await;
}

/// In jj-server: the first attempt's publish is refused (another machine
/// moves the record while jjfsd checks out), and the redo's check answers
/// that the record moved again. The third attempt records the writes on
/// the latest head and publishes them, without another checkout to retire
/// them (jjfsd did that once); then the mount follows `@`.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_record_moved_at_the_check_of_a_redo() {
    let harness = Harness::new_server().await;
    harness.set_wc_files(&[("o", Content::File(b"o\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let attempts = move_at_in_attempts(&harness, Elsewhere::Server, &[2]);
    let entry = written(&mut jjfsd, "a", b"a\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    let ToJjfsd::CheckoutRequest(retire) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    move_at_in(&harness.backing, Elsewhere::Server, MoveAt::New);
    jjfsd
        .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
            request_id: retire.request_id,
        }))
        .await;
    jjfsd.root = retire.root_tree_id.clone();
    let follow = answer_checkout(&mut jjfsd).await;
    let repo = snapshot.await.unwrap();

    assert_eq!(*attempts.lock().unwrap(), [1, 2, 3]);
    assert_eq!(
        follow.keep_entries_after_gen, None,
        "the follow of @, not another retiring checkout"
    );
    assert_eq!(harness.wc_files(), ["a", "o", "x1"]);
    assert_eq!(harness.record_operation(), repo.op_id().as_bytes());
    assert_eq!(follow.root_tree_id, root_of(&harness.wc_commit().tree()));
    jjfsd.expect_no_request().await;
    until_recorded_at_head(&harness).await;
}

/// With the local stores: another mount publishes in every attempt of a
/// snapshot, so every publish is refused. After
/// [`super::CLAIM_ATTEMPTS`] attempts the snapshot fails with
/// `VFS_HEAD_MOVED`; jjfsd has retired the writes, so the pending
/// checkout stays, and the next snapshot merges them into `@`.
#[tokio::test(flavor = "multi_thread")]
async fn test_head_moving_in_every_attempt_keeps_the_writes() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("o", Content::File(b"o\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let attempts = move_at_in_attempts(&harness, Elsewhere::Local, &[1, 2, 3, 4, 5]);
    let entry = written(&mut jjfsd, "a", b"a\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    let retire = answer_checkout(&mut jjfsd).await;
    assert_eq!(retire.keep_entries_after_gen, Some(1));
    let err = snapshot.await.unwrap_err();

    assert_eq!(
        *attempts.lock().unwrap(),
        (1..=super::CLAIM_ATTEMPTS).collect::<Vec<_>>()
    );
    assert_eq!(err.reason, crate::server::HEAD_MOVED, "{err:?}");
    // Unlike the refusal of a publish, which changed nothing, this one says
    // the mount keeps the writes, and what to do.
    assert!(
        err.message.contains("The mount keeps the writes"),
        "{err:?}"
    );
    assert_eq!(err.hints, [super::KEPT_WRITES_HINT], "{err:?}");
    assert_eq!(pending_root(&harness), Some(retire.root_tree_id.clone()));
    assert_eq!(harness.wc_files(), ["o", "x1", "x2", "x3", "x4", "x5"]);

    harness.daemon().vfs.before_claim.lock().unwrap().take();
    snapshot_with_later_writes(&harness, &mut jjfsd, 2, vec![], false, None).await;
    assert_eq!(pending_root(&harness), None);
    assert_one_head_and_at(&harness);
    assert_eq!(harness.wc_files(), ["a", "o", "x1", "x2", "x3", "x4", "x5"]);
    assert_eq!(
        jjfsd.root,
        root_of(&harness.wc_commit().tree()),
        "the mount shows @"
    );
    until_recorded_at_head(&harness).await;
}

/// Another machine or mount runs `jj edit` elsewhere in the first attempt
/// of a snapshot, after it wrote the writes into `@`. The redo then puts
/// the writes into the change they were made on, which is still the commit
/// the first attempt rewrote: the same rewrite, in the same second (the
/// timestamps are fixed here), is the very commit the first attempt wrote.
/// The snapshot must still record the writes there, with the notice.
async fn redo_after_edit_elsewhere_rewrites_the_same_commit(
    harness: Harness,
    elsewhere: Elsewhere,
) {
    let old = harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let attempts = std::sync::Arc::new(std::sync::Mutex::new(vec![]));
    let backing = harness.backing.clone();
    let other = std::sync::Arc::new(std::sync::Mutex::new(None));
    {
        let attempts = attempts.clone();
        let other = other.clone();
        *harness.daemon().vfs.before_claim.lock().unwrap() =
            Some(Box::new(move |attempt: usize| {
                attempts.lock().unwrap().push(attempt);
                if attempt == 1 {
                    *other.lock().unwrap() = Some(move_at_in(&backing, elsewhere, MoveAt::Edit));
                }
            }));
    }
    let entry = written(&mut jjfsd, "b", b"b\n").await;
    let notices =
        snapshot_with_later_writes(&harness, &mut jjfsd, 1, vec![entry], false, None).await;

    let other = other.lock().unwrap().clone().unwrap();
    assert_eq!(*attempts.lock().unwrap(), [1, 2]);
    assert_eq!(harness.wc_commit().id(), other.id(), "@ is unchanged");
    let written_to = only_visible_of_change(&harness, &old);
    assert_eq!(files_of(&written_to), ["a", "b"]);
    assert!(says_went_into(&notices, &old), "{notices:?}");
    assert_eq!(jjfsd.root, root_of(&other.tree()), "the mount shows @");
    until_recorded_at_head(&harness).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_redo_after_edit_elsewhere_rewrites_the_same_commit() {
    redo_after_edit_elsewhere_rewrites_the_same_commit(
        Harness::new_server().await,
        Elsewhere::Server,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_redo_after_edit_elsewhere_rewrites_the_same_commit() {
    redo_after_edit_elsewhere_rewrites_the_same_commit(Harness::new().await, Elsewhere::Local)
        .await;
}

/// The mount's writes are on a third tree in the store (an older `@`), and
/// the mount writes `f` again while that snapshot is recorded. The later
/// write lands on the tree with the snapshot's writes (W), not on `@`'s
/// version of `f`: the strict follow of `@` is refused while jjfsd has it,
/// and the next snapshot merges it into `@` three ways, with W as the base.
/// `@` changed `f` too, so that is a conflict holding both versions, not
/// the mount's version silently replacing `@`'s.
async fn write_during_an_unknown_base_snapshot_is_merged_three_ways(harness: Harness) {
    harness.set_wc_files(&[("f", Content::File(b"base\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let older = jjfsd.root.clone();
    let store = harness.repo().store().clone();
    harness.set_wc_tree(crate::vfs::testutil::write_tree(
        &store,
        &[("f", Content::File(b"from @\n"))],
    ));
    // The mount is still on the older tree, which jj-daemon lost track of.
    jjfsd.root = older;
    let entry = written(&mut jjfsd, "b", b"b\n").await;
    // jjfsd has a later write, so it refuses the strict follow of `@`.
    let notices =
        snapshot_with_later_writes(&harness, &mut jjfsd, 1, vec![entry], true, None).await;
    assert!(
        notices
            .iter()
            .any(|notice| notice.contains("hadn't checked out")),
        "{notices:?}"
    );
    assert_eq!(harness.wc_files(), ["b", "f"]);
    assert_eq!(served_text(&harness.wc_commit().tree(), "f"), "from @\n");
    assert_ne!(
        jjfsd.root,
        root_of(&harness.wc_commit().tree()),
        "the mount still serves W"
    );

    // The later write: `f` edited on W, whose `f` is the older `base`.
    let entry = written(&mut jjfsd, "f", b"from the mount\n").await;
    snapshot_with_later_writes(&harness, &mut jjfsd, 2, vec![entry], false, None).await;
    let tree = harness.wc_commit().tree();
    assert!(tree.has_conflict(), "f: {}", served_text(&tree, "f"));
    let served = served_text(&tree, "f");
    assert!(served.contains("from @"), "{served}");
    assert!(served.contains("from the mount"), "{served}");
    assert_eq!(harness.wc_files(), ["b", "f"]);
    assert_eq!(jjfsd.root, root_of(&tree), "the mount shows @");
    until_recorded_at_head(&harness).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_write_during_an_unknown_base_snapshot_is_merged_three_ways() {
    write_during_an_unknown_base_snapshot_is_merged_three_ways(Harness::new().await).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_write_during_an_unknown_base_snapshot_is_merged_three_ways() {
    write_during_an_unknown_base_snapshot_is_merged_three_ways(Harness::new_server().await).await;
}

/// Snapshots until a snapshot ends, answering each snapshot request with
/// `entries` (the first one; later ones with none), on the tree jjfsd
/// serves, and each checkout with `CheckoutDone`. The attach's background
/// snapshot, if any, may get the entries first.
async fn snapshot_reporting_entries_once(
    harness: &Harness,
    jjfsd: &mut ScriptedJjfsd,
    entries: Vec<v1alpha::ChangedEntry>,
) -> Result<std::sync::Arc<jj_lib::repo::ReadonlyRepo>, crate::error::DaemonError> {
    let mut entries = entries;
    let mut snapshot_gen = 1;
    let snapshot = harness.snapshot();
    let mut snapshot = std::pin::pin!(snapshot);
    loop {
        tokio::select! {
            result = &mut snapshot => break result,
            request = jjfsd.next_request() => match request {
                ToJjfsd::SnapshotRequest(request) => {
                    snapshot_gen += 1;
                    let base_root_tree_id = jjfsd.root.clone();
                    jjfsd
                        .send(FromJjfsd::SnapshotResult(v1alpha::SnapshotResult {
                            request_id: request.request_id,
                            snapshot_gen,
                            entries: std::mem::take(&mut entries),
                            base_root_tree_id,
                        }))
                        .await;
                }
                ToJjfsd::CheckoutRequest(request) => {
                    jjfsd
                        .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
                            request_id: request.request_id,
                        }))
                        .await;
                    jjfsd.root = request.root_tree_id.clone();
                }
                ToJjfsd::Settings(_) => panic!("Settings come once, before any request"),
            },
        }
    }
}

/// A snapshot's writes are on a third tree U (neither the working copy's
/// nor `@`'s, but in the store), its checkout's answer is lost, and jjfsd
/// didn't apply it: it attaches again on U, still holding the writes. They
/// are merged into `@` exactly once: `f`, changed in `@` and in the mount,
/// is a conflict of three sides, not five (the attach merging the pending
/// operation, and the next snapshot merging the same writes again).
async fn unapplied_checkout_on_a_third_tree_merges_the_writes_once(harness: Harness) {
    harness.set_wc_files(&[("f", Content::File(b"base\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let older = jjfsd.root.clone();
    let store = harness.repo().store().clone();
    harness.set_wc_tree(crate::vfs::testutil::write_tree(
        &store,
        &[("f", Content::File(b"from @\n"))],
    ));
    jjfsd.root = older.clone();
    let entry = written(&mut jjfsd, "f", b"from the mount\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry.clone()]).await;
    let ToJjfsd::CheckoutRequest(_request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    drop(jjfsd);
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, "VFS_CHECKOUT_UNCERTAIN", "{err:?}");

    // jjfsd didn't apply the checkout: it serves U, with the write.
    let mut jjfsd = ScriptedJjfsd::try_attach_at(&harness, older).await.unwrap();
    let result = snapshot_reporting_entries_once(&harness, &mut jjfsd, vec![entry]).await;
    assert!(result.is_ok(), "{:?}", result.err());
    assert_eq!(pending_root(&harness), None);
    let tree = harness.wc_commit().tree();
    assert_eq!(
        tree.tree_ids().as_slice().len(),
        3,
        "the write is merged into @ once: {}",
        served_text(&tree, "f")
    );
    let text = served_text(&tree, "f");
    assert_eq!(text.matches("from the mount").count(), 1, "{text}");
    assert!(text.contains("from @"), "{text}");
    let wc = harness.wc_commit();
    assert_eq!(
        visible_of_change(&harness, &wc),
        [wc.id().clone()],
        "not divergent"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_unapplied_checkout_on_a_third_tree_merges_the_writes_once() {
    unapplied_checkout_on_a_third_tree_merges_the_writes_once(Harness::new().await).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_unapplied_checkout_on_a_third_tree_merges_the_writes_once() {
    unapplied_checkout_on_a_third_tree_merges_the_writes_once(Harness::new_server().await).await;
}

/// As `unapplied_checkout_on_a_third_tree_merges_the_writes_once`, but the
/// writes are on `@`'s tree H at head while the working copy records an
/// older tree, and another machine or mount moves `@` after the lost
/// answer: jjfsd, which didn't apply the checkout, attaches again on H with
/// the writes, which are merged into the moved `@` once.
async fn unapplied_checkout_on_at_s_tree_merges_the_writes_once(
    harness: Harness,
    elsewhere: Elsewhere,
) {
    harness.set_wc_files(&[("f", Content::File(b"base\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let store = harness.repo().store().clone();
    let at_tree = crate::vfs::testutil::write_tree(&store, &[("g", Content::File(b"g\n"))]);
    harness.set_wc_tree_behind_jjfsd(at_tree.clone());
    // The mount serves H, `@`'s tree, which the working copy doesn't record.
    let at_root = root_of(&at_tree);
    jjfsd.root = at_root.clone();
    let entry = written(&mut jjfsd, "g", b"from the mount\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry.clone()]).await;
    let ToJjfsd::CheckoutRequest(_request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    drop(jjfsd);
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, "VFS_CHECKOUT_UNCERTAIN", "{err:?}");
    move_at_elsewhere(&harness, elsewhere, &[("g", Content::File(b"from @\n"))]);

    let mut jjfsd = ScriptedJjfsd::try_attach_at(&harness, at_root)
        .await
        .unwrap();
    let result = snapshot_reporting_entries_once(&harness, &mut jjfsd, vec![entry]).await;
    assert!(result.is_ok(), "{:?}", result.err());
    assert_eq!(pending_root(&harness), None);
    let tree = harness.wc_commit().tree();
    assert_eq!(
        tree.tree_ids().as_slice().len(),
        3,
        "the write is merged into @ once: {}",
        served_text(&tree, "g")
    );
    let text = served_text(&tree, "g");
    assert_eq!(text.matches("from the mount").count(), 1, "{text}");
    assert!(text.contains("from @"), "{text}");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_unapplied_checkout_on_at_s_tree_merges_the_writes_once() {
    unapplied_checkout_on_at_s_tree_merges_the_writes_once(Harness::new().await, Elsewhere::Local)
        .await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_unapplied_checkout_on_at_s_tree_merges_the_writes_once() {
    unapplied_checkout_on_at_s_tree_merges_the_writes_once(
        Harness::new_server().await,
        Elsewhere::Server,
    )
    .await;
}

/// The writes are on `@`'s tree H at head while the working copy records
/// an older tree, the checkout's answer is lost, and jjfsd applied it,
/// retiring the writes, then restarted: it attaches again on H, which
/// `ListWorkspaces` gives (the snapshot's operation isn't published), with
/// no entries. The tree is the one the writes were made on, as when jjfsd
/// didn't apply the checkout, but its snapshot reports none of them: they
/// are only in the pending operation, which is merged into `@`.
async fn restart_on_at_s_tree_after_a_lost_answer_keeps_the_writes(harness: Harness) {
    harness.set_wc_files(&[("f", Content::File(b"base\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let store = harness.repo().store().clone();
    let at_tree = crate::vfs::testutil::write_tree(&store, &[("g", Content::File(b"g\n"))]);
    harness.set_wc_tree_behind_jjfsd(at_tree.clone());
    let at_root = root_of(&at_tree);
    jjfsd.root = at_root.clone();
    let entry = written(&mut jjfsd, "g", b"from the mount\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    let ToJjfsd::CheckoutRequest(_request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    drop(jjfsd);
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, "VFS_CHECKOUT_UNCERTAIN", "{err:?}");
    // A restarted jjfsd starts on `@`'s tree at head.
    assert_eq!(root_of(&harness.wc_commit().tree()), at_root);

    let mut jjfsd = ScriptedJjfsd::try_attach_at(&harness, at_root)
        .await
        .unwrap();
    let result = snapshot_reporting_entries_once(&harness, &mut jjfsd, vec![]).await;
    assert!(result.is_ok(), "{:?}", result.err());
    assert_eq!(pending_root(&harness), None);
    let tree = harness.wc_commit().tree();
    assert!(!tree.has_conflict());
    assert_eq!(
        served_text(&tree, "g"),
        "from the mount\n",
        "the write is in @"
    );
    assert_eq!(jjfsd.root, root_of(&tree), "the mount shows @");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_restart_on_at_s_tree_after_a_lost_answer_keeps_the_writes() {
    restart_on_at_s_tree_after_a_lost_answer_keeps_the_writes(Harness::new().await).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_restart_on_at_s_tree_after_a_lost_answer_keeps_the_writes() {
    restart_on_at_s_tree_after_a_lost_answer_keeps_the_writes(Harness::new_server().await).await;
}

/// The backing workspace's pending checkout.
fn the_pending(harness: &Harness) -> crate::vfs::working_copy::Pending {
    harness
        .load_backing_workspace()
        .working_copy()
        .downcast_ref::<crate::vfs::working_copy::VfsWorkingCopy>()
        .unwrap()
        .pending()
        .cloned()
        .expect("a pending checkout")
}

/// Publishes `tx`, a transaction on the repository of `workspace`, as
/// another machine (`Server`: with the move of the workspace's record) or
/// mount (`Local`) does.
fn publish_elsewhere(
    workspace: &jj_lib::workspace::Workspace,
    elsewhere: Elsewhere,
    tx: jj_lib::transaction::Transaction,
) {
    match elsewhere {
        Elsewhere::Local => {
            tx.commit("test: elsewhere").block_on().unwrap();
        }
        Elsewhere::Server => {
            let written = tx
                .write("test: elsewhere")
                .block_on()
                .unwrap()
                .leave_unpublished();
            let claim = crate::server::Claim::of(workspace, &crate::vfs::testutil::settings())
                .unwrap()
                .expect("a backing workspace in jj-server");
            let checked = claim.check(written.operation()).unwrap();
            claim.publish(&checked, written.operation()).unwrap();
        }
    }
}

/// Abandons `commit` in the repository of `backing`, as `jj abandon` in
/// another machine or mount does.
fn abandon_in(backing: &std::path::Path, elsewhere: Elsewhere, commit: &jj_lib::commit::Commit) {
    let workspace = load_workspace(backing);
    let repo = workspace
        .repo_loader()
        .load_at_head(Some(jj_lib::ref_name::WorkspaceName::DEFAULT))
        .block_on()
        .unwrap();
    let mut tx = repo.start_transaction();
    tx.repo_mut().record_abandoned_commit(commit);
    tx.repo_mut().rebase_descendants().block_on().unwrap();
    publish_elsewhere(&workspace, elsewhere, tx);
}

/// A pending record written by an older jj-daemon, which recorded no kind,
/// whose operation is the merge of `record_writes`' fallback ("reconcile
/// divergent operations", which isn't marked as a snapshot): it holds the
/// mount's writes, so it counts as a snapshot, not as a command that may be
/// dropped.
#[tokio::test(flavor = "multi_thread")]
async fn test_kind_of_an_old_record_of_a_fallback_merge_is_a_snapshot() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    pending_snapshot(
        &harness,
        &mut jjfsd,
        &[("a", Content::File(b"a\n")), ("b", Content::File(b"b\n"))],
        false,
    );
    let pending = the_pending(&harness);
    move_at_in(&harness.backing, Elsewhere::Local, MoveAt::Edit);
    let head = harness.repo();
    let loader = head.loader().clone();
    let snapshot = loader
        .load_operation(pending.operation_id.as_ref().unwrap())
        .block_on()
        .unwrap();
    let (merged, _) = loader
        .merge_operations(
            vec![head.operation().clone(), snapshot],
            Some(jj_lib::ref_name::WorkspaceName::DEFAULT),
            Some("reconcile divergent operations"),
            std::iter::empty(),
        )
        .block_on()
        .unwrap();
    let old = crate::vfs::working_copy::Pending {
        operation_id: Some(merged.op_id().clone()),
        kind: crate::vfs::working_copy::PendingKind::Unrecorded,
        ..pending
    };
    assert_eq!(
        super::kind_of(&loader, &old).unwrap(),
        crate::vfs::working_copy::PendingKind::Snapshot
    );
}

/// In jj-server: such an old record, whose merge jj-server then refuses
/// because the record moved again. The writes are merged into the head, not
/// dropped as a refused command's.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_old_record_of_a_fallback_merge_keeps_the_writes() {
    let harness = Harness::new_server().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let written = pending_snapshot(
        &harness,
        &mut jjfsd,
        &[("a", Content::File(b"a\n")), ("b", Content::File(b"b\n"))],
        false,
    );
    let pending = the_pending(&harness);
    move_at_in(&harness.backing, Elsewhere::Server, MoveAt::Edit);
    let head = harness.repo();
    let loader = head.loader().clone();
    let snapshot = loader
        .load_operation(pending.operation_id.as_ref().unwrap())
        .block_on()
        .unwrap();
    let name = jj_lib::ref_name::WorkspaceName::DEFAULT;
    let (merged, _) = loader
        .merge_operations(
            vec![head.operation().clone(), snapshot],
            Some(name),
            Some("reconcile divergent operations"),
            std::iter::empty(),
        )
        .block_on()
        .unwrap();
    record_pending(
        &harness,
        crate::vfs::working_copy::Pending {
            operation_id: Some(merged.op_id().clone()),
            commit_id: merged.view().get_wc_commit_id(name).cloned(),
            kind: crate::vfs::working_copy::PendingKind::Unrecorded,
            ..pending
        },
    );
    // The record moves again: the merge is refused.
    move_at_in(&harness.backing, Elsewhere::Server, MoveAt::New);

    let result = snapshot_answering_checkouts(&harness, &mut jjfsd, 1, vec![]).await;
    assert!(result.is_ok(), "{:?}", result.err());
    assert_eq!(pending_root(&harness), None);
    assert_eq!(
        files_of(&only_visible_of_change(&harness, &written)),
        ["a", "b"],
        "the writes are lost"
    );
}

/// A pending snapshot's writes went into `@` (C); another machine or mount
/// then moves `@` elsewhere (`jj edit`) and abandons C. The settle puts the
/// writes where `record_writes` does when the writes' change has no visible
/// commit: they stay in their change, `@` stays as it is, and a notice says
/// where they went. They don't go silently into the unrelated `@`.
async fn settle_after_the_change_was_abandoned_keeps_the_writes_in_it(
    harness: Harness,
    elsewhere: Elsewhere,
) {
    let old = harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let written = pending_snapshot(
        &harness,
        &mut jjfsd,
        &[("a", Content::File(b"a\n")), ("b", Content::File(b"b\n"))],
        true,
    );
    let other = move_at_in(&harness.backing, elsewhere, MoveAt::Edit);
    abandon_in(&harness.backing, elsewhere, &old);

    let notices = snapshot_with_later_writes(&harness, &mut jjfsd, 1, vec![], false, None).await;
    assert_eq!(pending_root(&harness), None);
    assert_eq!(harness.wc_commit().id(), other.id(), "@ is unchanged");
    assert_eq!(
        files_of(&only_visible_of_change(&harness, &written)),
        ["a", "b"]
    );
    assert!(says_went_into(&notices, &written), "{notices:?}");
    assert_eq!(jjfsd.root, root_of(&other.tree()), "the mount shows @");
    until_recorded_at_head(&harness).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_settle_after_the_change_was_abandoned_keeps_the_writes_in_it() {
    settle_after_the_change_was_abandoned_keeps_the_writes_in_it(
        Harness::new().await,
        Elsewhere::Local,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_settle_after_the_change_was_abandoned_keeps_the_writes_in_it() {
    settle_after_the_change_was_abandoned_keeps_the_writes_in_it(
        Harness::new_server().await,
        Elsewhere::Server,
    )
    .await;
}

/// `@` moved elsewhere (`jj edit`) before the snapshot, so its writes go
/// into the change they were made on, not into `@`; then every attempt to
/// publish is refused, and the pending checkout stays. The snapshot that
/// settles it says where the writes went, as `record_writes` does.
#[tokio::test(flavor = "multi_thread")]
async fn test_settle_of_writes_left_in_their_change_says_where_they_went() {
    let harness = Harness::new().await;
    let old = harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    move_at_in(&harness.backing, Elsewhere::Local, MoveAt::Edit);
    move_at_in_attempts(&harness, Elsewhere::Local, &[1, 2, 3, 4, 5]);
    let entry = written(&mut jjfsd, "b", b"b\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    answer_checkout(&mut jjfsd).await;
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, crate::server::HEAD_MOVED, "{err:?}");
    harness.daemon().vfs.before_claim.lock().unwrap().take();

    let notices = snapshot_with_later_writes(&harness, &mut jjfsd, 2, vec![], false, None).await;
    assert_eq!(pending_root(&harness), None);
    assert_eq!(
        files_of(&only_visible_of_change(&harness, &old)),
        ["a", "b"]
    );
    assert_ne!(harness.wc_commit().change_id(), old.change_id());
    assert!(says_went_into(&notices, &old), "{notices:?}");
}

/// In jj-server: the same, with the record moved while jjfsd checks out
/// (so the publish is refused after the writes were retired) and then at
/// the check of every later attempt.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_settle_of_writes_left_in_their_change_says_where_they_went() {
    let harness = Harness::new_server().await;
    let old = harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    move_at_in(&harness.backing, Elsewhere::Server, MoveAt::Edit);
    move_at_in_attempts(&harness, Elsewhere::Server, &[2, 3, 4, 5]);
    let entry = written(&mut jjfsd, "b", b"b\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    move_at_in(
        &harness.backing,
        Elsewhere::Server,
        MoveAt::Rewrite(&[("o", b"o\n"), ("y", b"y\n")]),
    );
    jjfsd
        .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
            request_id: request.request_id,
        }))
        .await;
    jjfsd.root = request.root_tree_id.clone();
    let err = snapshot.await.unwrap_err();
    assert_eq!(
        err.reason,
        crate::server::WORKSPACE_MOVED_ON_SERVER,
        "{err:?}"
    );
    harness.daemon().vfs.before_claim.lock().unwrap().take();

    let notices = snapshot_with_later_writes(&harness, &mut jjfsd, 2, vec![], false, None).await;
    assert_eq!(pending_root(&harness), None);
    assert_eq!(
        files_of(&only_visible_of_change(&harness, &old)),
        ["a", "b"]
    );
    assert_ne!(harness.wc_commit().change_id(), old.change_id());
    assert!(says_went_into(&notices, &old), "{notices:?}");
}

/// Another mount abandoned `@` (C), so a snapshot's writes on C take
/// `record_writes`' fallback, and another machine or mount moves `@` in its
/// first attempt. The redo writes the same rewrite of C, which must not fail
/// as a commit that exists already; the writes end up in C's change.
async fn fallback_redo_records_the_writes(harness: Harness, elsewhere: Elsewhere) {
    let old = harness.set_wc_files(&[("o", Content::File(b"o\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    abandon_in(&harness.backing, elsewhere, &old);
    assert_ne!(harness.wc_commit().change_id(), old.change_id());
    let attempts = move_at_in_attempts(&harness, elsewhere, &[1]);
    let entry = written(&mut jjfsd, "b", b"b\n").await;
    let result = snapshot_answering_checkouts(&harness, &mut jjfsd, 1, vec![entry]).await;
    assert!(result.is_ok(), "{:?}", result.err());
    assert_eq!(*attempts.lock().unwrap(), [1, 2]);
    // The other side's `@` has content of its own now, so it stands, and the
    // writes are in C's change.
    assert_eq!(
        files_of(&only_visible_of_change(&harness, &old)),
        ["b", "o"]
    );
    until_recorded_at_head(&harness).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_fallback_redo_records_the_writes() {
    fallback_redo_records_the_writes(Harness::new().await, Elsewhere::Local).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_fallback_redo_records_the_writes() {
    fallback_redo_records_the_writes(Harness::new_server().await, Elsewhere::Server).await;
}

/// A snapshot whose base root isn't even a tree id of the store's length is
/// on a tree jj-daemon can't know: `VFS_UNKNOWN_BASE`, not an internal
/// error, and nothing is retired.
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_with_a_malformed_base_is_an_unknown_base() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let entry = written(&mut jjfsd, "b", b"b\n").await;
    jjfsd.root = vec![0x5a; 3];
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, "VFS_UNKNOWN_BASE", "{err:?}");
    jjfsd.expect_no_request().await;
    assert_eq!(pending_root(&harness), None);
}

/// In jj-server: a command that jj-server refused, whose checkout jjfsd
/// applied, isn't published later; the next snapshot tells the user so, as
/// for an operation that can't be published with the local stores.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_refused_command_is_told_at_the_next_snapshot() {
    let harness = Harness::new_server().await;
    let (mut jjfsd, _) = refused_command(&harness).await;
    let notices = snapshot_with_later_writes(&harness, &mut jjfsd, 1, vec![], false, None).await;
    assert!(
        notices
            .iter()
            .any(|notice| notice.starts_with("Warning: ") && notice.contains("refused")),
        "{notices:?}"
    );
}

/// `@`'s change is divergent and the working copy records the head, so the
/// snapshot takes the fallback (step 4 of `record_writes`) on the head
/// itself: a rewrite of `@` in a linear operation on top of it. Another
/// machine or mount moves `@` before that is published, and the redo must
/// merge the same operation with the new head: writing the same rewrite
/// again would fail ("Newly-created commit ... already exists"). With
/// `base_gone`, the working copy's operation can't be read (`jj op
/// abandon`, `jj util gc`), so every attempt records on its own head.
async fn fallback_on_the_head_then_a_redo(harness: Harness, elsewhere: Elsewhere, base_gone: bool) {
    let old = harness.set_wc_files(&[("o", Content::File(b"o\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    // Another commit of `@`'s change, published elsewhere: `@` is divergent.
    {
        let workspace = load_workspace(&harness.backing);
        let name = jj_lib::ref_name::WorkspaceName::DEFAULT;
        let repo = workspace
            .repo_loader()
            .load_at_head(Some(name))
            .block_on()
            .unwrap();
        let store = repo.store().clone();
        let mut tx = repo.start_transaction();
        tx.repo_mut()
            .new_commit(
                vec![store.root_commit_id().clone()],
                crate::vfs::testutil::write_tree(&store, &[("d", Content::File(b"d\n"))]),
            )
            .set_change_id(old.change_id().clone())
            .write()
            .block_on()
            .unwrap();
        match elsewhere {
            Elsewhere::Local => {
                tx.commit("test: divergent").block_on().unwrap();
            }
            Elsewhere::Server => {
                let written = tx
                    .write("test: divergent")
                    .block_on()
                    .unwrap()
                    .leave_unpublished();
                let claim = crate::server::Claim::of(&workspace, &crate::vfs::testutil::settings())
                    .unwrap()
                    .unwrap();
                let checked = claim.check(written.operation()).unwrap();
                claim.publish(&checked, written.operation()).unwrap();
            }
        }
    }
    assert_eq!(visible_of_change(&harness, &old).len(), 2, "divergent");
    // A snapshot with no writes: the working copy records the head.
    let result = snapshot_answering_checkouts(&harness, &mut jjfsd, 1, vec![]).await;
    assert!(result.is_ok(), "{:?}", result.err());
    assert_eq!(recorded(&harness).0, *harness.repo().op_id());
    if base_gone {
        let state = std::fs::read_to_string(vfs_state_file(&harness)).unwrap();
        let recorded = harness.repo().op_id().hex();
        assert!(state.contains(&recorded), "{state}");
        let gone =
            jj_lib::op_store::OperationId::new(vec![0xab; harness.repo().op_id().as_bytes().len()])
                .hex();
        std::fs::write(vfs_state_file(&harness), state.replace(&recorded, &gone)).unwrap();
    }
    let attempts = move_at_in_attempts(&harness, elsewhere, &[1]);
    let entry = written(&mut jjfsd, "b", b"b\n").await;
    let result = snapshot_answering_checkouts(&harness, &mut jjfsd, 2, vec![entry]).await;
    assert!(result.is_ok(), "{:?}", result.err());
    assert_eq!(*attempts.lock().unwrap(), [1, 2]);
    // The write is in a visible commit of its change.
    let store = harness.repo().store().clone();
    assert!(
        visible_of_change(&harness, &old)
            .iter()
            .any(|id| files_of(&store.get_commit(id).unwrap()).contains(&"b".to_owned())),
        "the write is kept"
    );
    assert_eq!(pending_root(&harness), None);
    until_recorded_at_head(&harness).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_fallback_on_the_head_then_a_redo() {
    fallback_on_the_head_then_a_redo(Harness::new().await, Elsewhere::Local, false).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_fallback_on_the_head_then_a_redo() {
    fallback_on_the_head_then_a_redo(Harness::new_server().await, Elsewhere::Server, false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_fallback_with_a_gone_base_operation_then_a_redo() {
    fallback_on_the_head_then_a_redo(Harness::new().await, Elsewhere::Local, true).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_fallback_with_a_gone_base_operation_then_a_redo() {
    fallback_on_the_head_then_a_redo(Harness::new_server().await, Elsewhere::Server, true).await;
}

/// A published operation on `repo` that adds an empty commit, with
/// `attributes` in its metadata.
fn op_on(
    repo: &std::sync::Arc<jj_lib::repo::ReadonlyRepo>,
    attributes: &[(&str, String)],
) -> std::sync::Arc<jj_lib::repo::ReadonlyRepo> {
    let store = repo.store().clone();
    let mut tx = repo.start_transaction();
    tx.repo_mut()
        .new_commit(
            vec![store.root_commit_id().clone()],
            store.empty_merged_tree(),
        )
        .write()
        .block_on()
        .unwrap();
    for (key, value) in attributes {
        tx.set_attribute((*key).to_owned(), value.clone());
    }
    tx.commit("test").block_on().unwrap()
}

/// Operations `grandparent` and `parent`, a pending (unpublished) operation
/// on `parent`, and `after` operations published on `parent`, the one at
/// index `tagged` (if any) naming the pending one as merged. Returns the
/// grandparent, the pending operation and the head.
fn pending_and_later_ops(
    harness: &Harness,
    after: usize,
    tagged: Option<usize>,
) -> (
    jj_lib::operation::Operation,
    jj_lib::operation::Operation,
    std::sync::Arc<jj_lib::repo::ReadonlyRepo>,
) {
    let grandparent = op_on(&harness.repo(), &[]);
    let parent = op_on(&grandparent, &[]);
    let mut tx = parent.start_transaction();
    tx.repo_mut()
        .new_commit(
            vec![parent.store().root_commit_id().clone()],
            parent.store().empty_merged_tree(),
        )
        .write()
        .block_on()
        .unwrap();
    let pending = tx
        .write("test: pending")
        .block_on()
        .unwrap()
        .leave_unpublished()
        .operation()
        .clone();
    let mut head = parent;
    for i in 0..after {
        let attributes = if tagged == Some(i) {
            vec![(super::MERGED_WRITES_OF, pending.id().hex())]
        } else {
            vec![]
        };
        head = op_on(&head, &attributes);
    }
    (grandparent.operation().clone(), pending, head)
}

/// The merge that names a pending operation is found many operations back.
#[tokio::test(flavor = "multi_thread")]
async fn test_merged_already_finds_a_merge_many_operations_back() {
    let harness = Harness::new().await;
    let (_, pending, head) = pending_and_later_ops(&harness, 30, Some(2));
    assert!(super::merged_already(&head, &pending).unwrap());
    let (_, pending, head) = pending_and_later_ops(&harness, 30, None);
    assert!(!super::merged_already(&head, &pending).unwrap());
}

/// The walk for that merge ends at the pending operation's parents: it
/// never reads an operation older than they are (here, one that can't be
/// read any more).
#[tokio::test(flavor = "multi_thread")]
async fn test_merged_already_stops_at_the_pending_operations_parents() {
    let harness = Harness::new().await;
    let (grandparent, pending, head) = pending_and_later_ops(&harness, 5, None);
    let older = &grandparent.parent_ids()[0];
    std::fs::remove_file(
        harness
            .backing
            .join(".jj")
            .join("repo")
            .join("op_store")
            .join("operations")
            .join(older.hex()),
    )
    .unwrap();
    assert!(!super::merged_already(&head, &pending).unwrap());
}

/// In jj-server: the redo's merge conflicts, so the tree jjfsd is asked to
/// check out is the flattened one (with conflict markers), which `flatten`
/// writes after the flush and which no commit or operation names. It must
/// be on jj-server when jjfsd is asked to check it out, as the commit and
/// the operation are: a jj-daemon that stops before the publish leaves
/// jjfsd serving it.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_holds_a_conflicted_redo_tree_before_jjfsd_checks_it_out() {
    let harness = Harness::new_server().await;
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let entry = written(&mut jjfsd, "f", b"mine\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    let ToJjfsd::CheckoutRequest(first) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    move_record_elsewhere(&harness, &[("f", Content::File(b"theirs\n"))]);
    jjfsd
        .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
            request_id: first.request_id,
        }))
        .await;
    jjfsd.root = first.root_tree_id.clone();
    let ToJjfsd::CheckoutRequest(redo) = jjfsd.next_request().await else {
        panic!("expected the redo's checkout");
    };

    let on_server = OnServer::of(&harness).tree(&redo.root_tree_id);
    assert!(
        on_server.is_ok(),
        "the tree jjfsd is asked to check out isn't on jj-server: {on_server:?}"
    );

    jjfsd
        .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
            request_id: redo.request_id,
        }))
        .await;
    snapshot.await.unwrap();
}

/// In jj-server: a snapshot checks that each file jjfsd uploaded exists
/// before it records it, without downloading the file again. The file is
/// 4 MiB, above the 1 MiB that jj-server's client keeps in memory before it
/// sends, so a download would go over the network; the harness counts what
/// jj-server sends. The whole snapshot (the check, the tree, the commit and
/// the operation) must take far less than the file.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_snapshot_does_not_download_the_uploaded_files() {
    let harness = Harness::new_server().await;
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let size = 4 << 20;
    let file = jjfsd.write_file(&vec![b'x'; size]).await;

    let before = harness.server_bytes_sent();
    let snapshot = harness.snapshot();
    answer_snapshot(
        &mut jjfsd,
        1,
        vec![changed(
            "big",
            Kind::File(v1alpha::changed_entry::File {
                file_id: file,
                executable: false,
            }),
        )],
    )
    .await;
    answer_checkout(&mut jjfsd).await;
    snapshot.await.unwrap();
    let sent = harness.server_bytes_sent() - before;

    assert_eq!(harness.wc_files(), ["big"]);
    assert!(
        sent < size as u64 / 4,
        "the snapshot downloaded {sent} bytes for a {size}-byte file"
    );
}

/// In jj-server: an empty file that is already on jj-server, not still held
/// by its client, passes that check. Its read has no bytes to return, so
/// the only check is that the empty content matches the id.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_snapshot_finds_an_empty_file_already_on_jj_server() {
    let harness = Harness::new_server().await;
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let entry = written(&mut jjfsd, "first", b"").await;
    let Some(Kind::File(v1alpha::changed_entry::File { file_id, .. })) = entry.kind.clone() else {
        panic!("expected a file");
    };
    // The first snapshot's publish flushes the empty file to jj-server.
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    answer_checkout(&mut jjfsd).await;
    snapshot.await.unwrap();

    let snapshot = harness.snapshot();
    answer_snapshot(
        &mut jjfsd,
        2,
        vec![changed(
            "second",
            Kind::File(v1alpha::changed_entry::File {
                file_id,
                executable: false,
            }),
        )],
    )
    .await;
    answer_checkout(&mut jjfsd).await;
    snapshot.await.unwrap();

    assert_eq!(harness.wc_files(), ["first", "second"]);
}

/// In jj-server: a file id that jj-server doesn't have is still refused by
/// that check, before anything is recorded.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_snapshot_refuses_a_file_jj_server_does_not_have() {
    let harness = Harness::new_server().await;
    let before = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let snapshot = harness.snapshot();
    answer_snapshot(
        &mut jjfsd,
        1,
        vec![changed(
            "missing",
            Kind::File(v1alpha::changed_entry::File {
                file_id: vec![0xab; 20],
                executable: false,
            }),
        )],
    )
    .await;
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, "VFS_INVALID_SNAPSHOT", "{err:?}");
    assert!(err.message.contains("names no object"), "{err:?}");
    jjfsd.expect_no_request().await;
    assert_eq!(harness.repo().op_id(), &before);
}

/// How [`spawn_command`]'s publish fails.
#[derive(Clone, Copy)]
enum PublishFailure {
    None,
    /// After the checkout, at the head update, before the operation
    /// becomes a head, this many times (the command's publish, then the
    /// publishes that settle it).
    BeforeHead(usize),
    /// As `BeforeHead(1)`, but the error says what jj-server answers when
    /// another machine moved the workspace's record.
    MovedOnServer,
    /// After the operation became a head, as when removing the old heads
    /// fails.
    AfterHead,
}

/// What [`spawn_command`]'s command did.
struct CommandOutcome {
    result: Result<(), crate::error::DaemonError>,
    /// Whether the publish started.
    publishing: bool,
    /// What `settle_failed_publish` made of a failed publish.
    failed: Option<super::FailedPublish>,
}

/// Runs a command that makes a new empty `@` (operation "new empty
/// commit"), published as `execute` publishes it: the new `@` is checked out
/// on jjfsd first, and a publish that fails after that is settled with
/// `settle_failed_publish`, whose outcome makes the error.
fn spawn_command(
    harness: &Harness,
    failure: PublishFailure,
) -> tokio::task::JoinHandle<CommandOutcome> {
    spawn_command_keeping(harness, failure, &[])
}

/// [`spawn_command`] for a command that asks jjfsd to keep `keep_paths` on
/// disk (as `jj file untrack` does).
fn spawn_command_keeping(
    harness: &Harness,
    failure: PublishFailure,
    keep_paths: &[&str],
) -> tokio::task::JoinHandle<CommandOutcome> {
    let keep_paths: Vec<String> = keep_paths.iter().map(|path| (*path).to_owned()).collect();
    let daemon = harness.daemon().clone();
    let workspace_ref = harness.workspace.clone();
    match failure {
        PublishFailure::BeforeHead(count) => {
            crate::publish::fail_head_updates(harness.repo().op_id().clone(), count);
        }
        PublishFailure::MovedOnServer => {
            crate::publish::fail_head_updates(harness.repo().op_id().clone(), 1);
        }
        PublishFailure::None | PublishFailure::AfterHead => {}
    }
    tokio::task::spawn_blocking(move || {
        let entry = crate::vfs::registry_entry(&daemon, &workspace_ref).unwrap();
        let invocation = crate::vfs::background_invocation(&daemon, &entry).unwrap();
        let lock = daemon
            .vfs
            .command_lock_of(&super::key_of_invocation(&invocation));
        let _command = crate::vfs::lock_command(&lock);
        let cached = daemon.workspaces.get(&invocation).unwrap();
        let mut workspace = daemon.workspaces.lock(&cached).unwrap();
        let repo = workspace
            .repo_loader()
            .load_at_head(None)
            .block_on()
            .unwrap();
        let name = workspace.workspace_name().to_owned();
        let mut tx = repo.start_transaction();
        let root_commit = repo.store().root_commit_id().clone();
        let new = tx
            .repo_mut()
            .new_commit(vec![root_commit], repo.store().empty_merged_tree())
            .set_description("new")
            .write()
            .block_on()
            .unwrap();
        tx.repo_mut().set_wc_commit(name, new.id().clone()).unwrap();
        tx.repo_mut().rebase_descendants().block_on().unwrap();
        let mut publishing = false;
        let mut ready = None;
        let published = crate::publish::publish(
            tx,
            "new empty commit",
            &mut workspace,
            &invocation,
            None,
            |workspace, operation| {
                super::check_out_before_publish(
                    &daemon,
                    workspace,
                    &invocation,
                    true,
                    operation,
                    None,
                    &mut vec![],
                    &mut crate::vfs::HeldNotices::default(),
                    &keep_paths,
                )?;
                ready = Some(operation.id().clone());
                Ok(())
            },
            || publishing = true,
        );
        let published = match failure {
            PublishFailure::AfterHead => published.and_then(|_| {
                Err(crate::error::DaemonError::internal(
                    "test failure after the operation heads were updated",
                ))
            }),
            PublishFailure::MovedOnServer => published.map_err(|err| crate::error::DaemonError {
                reason: crate::server::WORKSPACE_MOVED_ON_SERVER,
                ..err
            }),
            _ => published,
        };
        let (result, failed) = match (published, ready) {
            (Ok(_), _) => (Ok(()), None),
            (Err(err), None) => (Err(err), None),
            (Err(err), Some(operation_id)) => {
                let failed = super::settle_failed_publish(
                    &daemon,
                    &mut workspace,
                    &invocation,
                    &operation_id,
                    &err,
                );
                (Err(failed.error(err)), Some(failed))
            }
        };
        CommandOutcome {
            result,
            publishing,
            failed,
        }
    })
}

/// A command's publish fails after jjfsd checked its new `@` out, and jj-server
/// answers that another machine moved the workspace, so the operation didn't
/// become a head. jj-daemon checks the old tree out on jjfsd again and forgets
/// the record: the command failed and changed nothing, and the next snapshot
/// doesn't publish it after all.
#[tokio::test(flavor = "multi_thread")]
async fn test_command_refused_by_the_server_reverts_the_mount() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    harness.unique_head();
    let before = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let old_root = jjfsd.root.clone();
    let command = spawn_command(&harness, PublishFailure::MovedOnServer);
    let checkout = answer_checkout(&mut jjfsd).await;
    assert_eq!(checkout.keep_entries_after_gen, None);
    assert_ne!(checkout.root_tree_id, old_root);
    // The mount is brought back, strictly, so that no write is lost.
    let revert = answer_checkout(&mut jjfsd).await;
    assert_eq!(revert.root_tree_id, old_root);
    assert_eq!(revert.keep_entries_after_gen, None);
    let CommandOutcome { result, failed, .. } = command.await.unwrap();
    assert_eq!(failed, Some(super::FailedPublish::Reverted));
    let err = result.unwrap_err();
    assert!(err.message.contains("changed nothing"), "{err:?}");
    assert_eq!(harness.repo().op_id(), &before);
    assert_eq!(pending_root(&harness), None);
    assert_eq!(recorded(&harness), (before.clone(), old_root));

    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![]).await;
    assert_eq!(snapshot.await.unwrap().op_id(), &before);
    assert_eq!(
        harness.repo().op_id(),
        &before,
        "the refused command was published"
    );
    jjfsd.expect_no_request().await;
}

/// As above, and jjfsd refuses the checkout back (a write came in
/// meanwhile). The record stays, and the next snapshot, whose base is the
/// command's tree, settles it as a re-attach would: the command's operation
/// is published (here the store works again; jj-server would refuse it
/// again, and a command refused as moved is dropped then).
#[tokio::test(flavor = "multi_thread")]
async fn test_refused_revert_keeps_the_record() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    harness.unique_head();
    let before = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let command = spawn_command(&harness, PublishFailure::MovedOnServer);
    let checkout = answer_checkout(&mut jjfsd).await;
    refuse_as_dirty(&mut jjfsd).await;
    let CommandOutcome { result, failed, .. } = command.await.unwrap();
    assert_eq!(failed, Some(super::FailedPublish::Unsettled));
    let err = result.unwrap_err();
    assert!(err.message.contains("couldn't settle"), "{err:?}");
    assert_eq!(harness.repo().op_id(), &before);
    assert_eq!(pending_root(&harness), Some(checkout.root_tree_id.clone()));

    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![]).await;
    let repo = snapshot.await.unwrap();
    assert_eq!(repo.operation().metadata().description, "new empty commit");
    assert_eq!(pending_root(&harness), None);
    until_recorded_at_head(&harness).await;
}

/// A command's publish fails at the head update, and nothing says that the
/// operation didn't become a head (with a remote operation-heads store, the
/// update may have happened): the old tree isn't checked out again, the
/// record stays, and the next snapshot publishes the operation.
#[tokio::test(flavor = "multi_thread")]
async fn test_command_publish_failure_after_checkout_keeps_the_record() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    harness.unique_head();
    let before = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let command = spawn_command(&harness, PublishFailure::BeforeHead(1));
    let checkout = answer_checkout(&mut jjfsd).await;
    let CommandOutcome { result, failed, .. } = command.await.unwrap();
    assert_eq!(failed, Some(super::FailedPublish::Unsettled));
    let err = result.unwrap_err();
    assert!(err.message.contains("couldn't settle"), "{err:?}");
    assert_eq!(harness.repo().op_id(), &before);
    assert_eq!(pending_root(&harness), Some(checkout.root_tree_id.clone()));
    jjfsd.expect_no_request().await;

    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![]).await;
    let repo = snapshot.await.unwrap();
    assert_eq!(repo.operation().metadata().description, "new empty commit");
    assert_eq!(pending_root(&harness), None);
    until_recorded_at_head(&harness).await;
}

/// A command's publish fails after its operation became a head: the
/// command was applied, and the working copy records its `@`, which jjfsd
/// already serves.
#[tokio::test(flavor = "multi_thread")]
async fn test_command_publish_failure_after_head_update_records_the_new_at() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let command = spawn_command(&harness, PublishFailure::AfterHead);
    let checkout = answer_checkout(&mut jjfsd).await;
    let CommandOutcome { result, failed, .. } = command.await.unwrap();
    assert_eq!(failed, Some(super::FailedPublish::Applied));
    result.unwrap_err();
    let repo = harness.repo();
    assert_eq!(repo.operation().metadata().description, "new empty commit");
    assert_eq!(pending_root(&harness), None);
    assert_eq!(
        recorded(&harness),
        (repo.op_id().clone(), checkout.root_tree_id)
    );
    jjfsd.expect_no_request().await;

    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![]).await;
    assert_eq!(snapshot.await.unwrap().op_id(), repo.op_id());
    jjfsd.expect_no_request().await;
}

/// Answers the next request, a strict `CheckoutRequest`, with `Dirty`.
async fn refuse_as_dirty(jjfsd: &mut ScriptedJjfsd) -> v1alpha::CheckoutRequest {
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    assert_eq!(request.keep_entries_after_gen, None);
    jjfsd
        .send(FromJjfsd::Error(v1alpha::ControlError {
            request_id: request.request_id,
            code: v1alpha::ControlErrorCode::Dirty.into(),
            message: "the mount has writes".to_owned(),
        }))
        .await;
    request
}

/// `a` written again with the content it has: a write that changes
/// nothing.
async fn unchanged_write(jjfsd: &mut ScriptedJjfsd) -> v1alpha::ChangedEntry {
    written(jjfsd, "a", b"a\n").await
}

/// A write during a command that changes nothing (a file saved unchanged)
/// makes jjfsd refuse the strict checkout. jj-daemon snapshots it, which
/// writes nothing, and the second strict checkout succeeds: the command is
/// published.
#[tokio::test(flavor = "multi_thread")]
async fn test_strict_checkout_is_retried_after_writes_that_change_nothing() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let before = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let command = spawn_command(&harness, PublishFailure::None);
    let refused = refuse_as_dirty(&mut jjfsd).await;
    let entry = unchanged_write(&mut jjfsd).await;
    answer_snapshot(&mut jjfsd, 4, vec![entry]).await;
    // The snapshot retires the write.
    let retire = answer_checkout(&mut jjfsd).await;
    assert_eq!(retire.keep_entries_after_gen, Some(4));
    let retried = answer_checkout(&mut jjfsd).await;
    assert_eq!(retried.root_tree_id, refused.root_tree_id);
    assert_eq!(retried.keep_entries_after_gen, None);
    let CommandOutcome { result, .. } = command.await.unwrap();
    result.unwrap();
    let repo = harness.repo();
    assert_eq!(repo.operation().metadata().description, "new empty commit");
    assert_eq!(repo.operation().parent_ids(), [before]);
}

/// A command that keeps files on disk (`jj file untrack`) is refused as dirty
/// by a write that changes nothing, and its retried checkout carries the same
/// paths: without them jjfsd would delete the file the command promised to
/// leave. The retirement checkout that follows the snapshot carries none.
#[tokio::test(flavor = "multi_thread")]
async fn test_retried_strict_checkout_keeps_the_paths_of_the_command() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach_with_capabilities(
        &harness,
        vec![crate::vfs::control::KEEP_PATHS.to_owned()],
    )
    .await;
    let command = spawn_command_keeping(&harness, PublishFailure::None, &["local.env", "x"]);
    let refused = refuse_as_dirty(&mut jjfsd).await;
    assert_eq!(refused.keep_paths, ["local.env", "x"]);
    let entry = unchanged_write(&mut jjfsd).await;
    answer_snapshot(&mut jjfsd, 4, vec![entry]).await;
    let retire = answer_checkout(&mut jjfsd).await;
    assert_eq!(retire.keep_entries_after_gen, Some(4));
    assert!(retire.keep_paths.is_empty(), "{retire:?}");
    let retried = answer_checkout(&mut jjfsd).await;
    assert_eq!(retried.root_tree_id, refused.root_tree_id);
    assert_eq!(retried.keep_entries_after_gen, None);
    assert_eq!(retried.keep_paths, ["local.env", "x"], "{retried:?}");
    let CommandOutcome { result, .. } = command.await.unwrap();
    result.unwrap();
}

/// Writes keep coming: the retried strict checkout is refused too, and the
/// command fails with the error and a hint about the cause and the remedy.
#[tokio::test(flavor = "multi_thread")]
async fn test_strict_checkout_refused_twice_fails_with_a_hint() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let before = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let command = spawn_command(&harness, PublishFailure::None);
    refuse_as_dirty(&mut jjfsd).await;
    let entry = unchanged_write(&mut jjfsd).await;
    answer_snapshot(&mut jjfsd, 4, vec![entry]).await;
    answer_checkout(&mut jjfsd).await;
    refuse_as_dirty(&mut jjfsd).await;
    let CommandOutcome {
        result, publishing, ..
    } = command.await.unwrap();
    let err = result.unwrap_err();
    assert_eq!(err.reason, "VFS_FILES_CHANGED", "{err:?}");
    assert!(
        err.message
            .contains("files changed during the command; retry"),
        "{err:?}"
    );
    assert!(
        err.hints.iter().any(|hint| hint.contains("Pause it")),
        "{err:?}"
    );
    assert!(!publishing);
    assert_eq!(harness.repo().op_id(), &before);
    assert_eq!(pending_root(&harness), None);
    jjfsd.expect_no_request().await;
}

/// The writes during the command change a file: the snapshot records them
/// (publishing its own operation), and the command's `@` doesn't have them,
/// so it isn't checked out again: the command fails, with the hint.
#[tokio::test(flavor = "multi_thread")]
async fn test_strict_checkout_isnt_retried_over_recorded_writes() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let command = spawn_command(&harness, PublishFailure::None);
    refuse_as_dirty(&mut jjfsd).await;
    let entry = written(&mut jjfsd, "b", b"b\n").await;
    answer_snapshot(&mut jjfsd, 4, vec![entry]).await;
    answer_checkout(&mut jjfsd).await;
    let CommandOutcome { result, .. } = command.await.unwrap();
    let err = result.unwrap_err();
    assert_eq!(err.reason, "VFS_FILES_CHANGED", "{err:?}");
    assert!(
        err.hints.iter().any(|hint| hint.contains("pause it")),
        "{err:?}"
    );
    assert_eq!(
        harness.repo().operation().metadata().description,
        "snapshot working copy"
    );
    assert_eq!(harness.wc_files(), ["a", "b"]);
    jjfsd.expect_no_request().await;
}

/// jjfsd refuses a checkout, and forgetting the pending record fails too
/// (a test hook fails it): the snapshot fails with
/// jjfsd's refusal, not with the state's error. The record left behind
/// names a tree jjfsd doesn't serve, and the next snapshot drops it.
#[tokio::test(flavor = "multi_thread")]
async fn test_refused_checkout_keeps_its_error_when_the_record_cant_be_cleared() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let store = harness.repo().store().clone();
    let moved = harness.set_wc_tree_behind_jjfsd(crate::vfs::testutil::write_tree(
        &store,
        &[("b", Content::File(b"b\n"))],
    ));
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![]).await;
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    crate::vfs::working_copy::fail_next_clear(harness.backing.join(".jj").join("working_copy"));
    jjfsd
        .send(FromJjfsd::Error(v1alpha::ControlError {
            request_id: request.request_id,
            code: v1alpha::ControlErrorCode::Internal.into(),
            message: "disk full".to_owned(),
        }))
        .await;
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, "VFS_CONTROL_FAILED", "{err:?}");
    assert_eq!(pending_root(&harness), Some(root_of(&moved.tree())));

    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 2, vec![]).await;
    let checkout = answer_checkout(&mut jjfsd).await;
    assert_eq!(checkout.root_tree_id, root_of(&moved.tree()));
    snapshot.await.unwrap();
    until_recorded_at_head(&harness).await;
}

/// A dropped pending checkout is logged as what it was: a snapshot's
/// operation may hold writes, a command's is only what the command would
/// have done. The kind and the command's transaction survive in the state
/// file.
#[tokio::test(flavor = "multi_thread")]
async fn test_dropped_record_is_logged_by_kind() {
    use crate::vfs::working_copy::Pending;
    use crate::vfs::working_copy::PendingKind;
    let harness = Harness::new().await;
    let tree = harness.wc_commit().tree();
    let pending = |kind| Pending {
        kind,
        operation_id: Some(jj_lib::op_store::OperationId::new(vec![0xab; 64])),
        at_operation_id: None,
        root: root_of(&tree),
        tree: tree.clone(),
        commit_id: None,
        base_tree: None,
        transaction_id: None,
        instance_id: None,
        writes_elsewhere: false,
    };
    let snapshot = super::dropped_message(&pending(PendingKind::Snapshot)).unwrap();
    assert!(snapshot.contains("may hold writes"), "{snapshot}");
    let command = super::dropped_message(&pending(PendingKind::Command)).unwrap();
    assert!(
        command.contains("the command failed and changed nothing"),
        "{command}"
    );
    assert!(!command.contains("may hold writes"), "{command}");

    record_pending(
        &harness,
        Pending {
            transaction_id: Some("t-1".to_owned()),
            ..pending(PendingKind::Command)
        },
    );
    let workspace = harness.load_backing_workspace();
    let wc = workspace
        .working_copy()
        .downcast_ref::<crate::vfs::working_copy::VfsWorkingCopy>()
        .unwrap();
    let pending = wc.pending().unwrap();
    assert_eq!(pending.kind, PendingKind::Command);
    assert_eq!(pending.transaction_id.as_deref(), Some("t-1"));
}

/// Marks transaction `id` in `harness`'s ledger as finished unresolved.
fn unresolved_transaction(harness: &Harness, id: &str) {
    let workspace = jj_daemon_api::v1alpha::WorkspaceRef {
        repository_id: harness.workspace.repository_id.clone(),
        workspace_name: harness.workspace.workspace_name.clone(),
    };
    let ledger = &harness.daemon().ledger;
    ledger.begin(id, &workspace).unwrap();
    let result = jj_daemon_api::v1alpha::TransactionResult {
        transaction: Some(jj_daemon_api::v1alpha::Transaction {
            name: format!("transactions/{id}"),
            state: jj_daemon_api::v1alpha::TransactionState::Unresolved.into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    ledger.finish(id, &workspace, result).1.unwrap();
}

/// The state and operations `harness`'s ledger records for `id`.
fn ledger_state(
    harness: &Harness,
    id: &str,
) -> (jj_daemon_api::v1alpha::TransactionState, Vec<Vec<u8>>) {
    let crate::ledger::Lookup::Done(_, result) = harness.daemon().ledger.lookup(id).unwrap() else {
        panic!("{id} isn't done");
    };
    let transaction = result.transaction.unwrap();
    (transaction.state(), transaction.operation_ids)
}

/// A command's pending checkout, of transaction `t1`, whose operation is
/// published already (its publish failed after the head update, and
/// settling it failed too).
fn published_command_pending(harness: &Harness) -> jj_lib::op_store::OperationId {
    let store = harness.repo().store().clone();
    let tree = crate::vfs::testutil::write_tree(&store, &[("x", Content::File(b"x\n"))]);
    let published = harness.repo().op_id().clone();
    unresolved_transaction(harness, "t1");
    record_pending(
        harness,
        crate::vfs::working_copy::Pending {
            kind: crate::vfs::working_copy::PendingKind::Command,
            operation_id: Some(published.clone()),
            at_operation_id: None,
            root: root_of(&tree),
            tree,
            commit_id: None,
            base_tree: None,
            transaction_id: Some("t1".to_owned()),
            instance_id: None,
            writes_elsewhere: false,
        },
    );
    published
}

/// jjfsd re-attaches with a root that is neither side of a command's pending
/// checkout, whose operation is published: the record is dropped, but the
/// command was applied, and the ledger says so, so that a client doesn't run
/// it again.
#[tokio::test(flavor = "multi_thread")]
async fn test_dropped_record_of_a_published_command_isnt_failed() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    harness.unique_head();
    let jjfsd = ScriptedJjfsd::attach(&harness).await;
    let published = published_command_pending(&harness);
    drop(jjfsd);
    let store = harness.repo().store().clone();
    let unknown = crate::vfs::testutil::write_tree(&store, &[("y", Content::File(b"y\n"))]);
    let _jjfsd = ScriptedJjfsd::try_attach_at(&harness, root_of(&unknown))
        .await
        .unwrap();
    assert_eq!(pending_root(&harness), None);
    assert_eq!(
        ledger_state(&harness, "t1"),
        (
            jj_daemon_api::v1alpha::TransactionState::SucceededWithErrors,
            vec![published.to_bytes()]
        )
    );
}

/// As above, with jjfsd serving the old tree.
#[tokio::test(flavor = "multi_thread")]
async fn test_old_tree_record_of_a_published_command_isnt_failed() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    harness.unique_head();
    let jjfsd = ScriptedJjfsd::attach(&harness).await;
    let old_root = jjfsd.root.clone();
    let published = published_command_pending(&harness);
    drop(jjfsd);
    let _jjfsd = ScriptedJjfsd::try_attach_at(&harness, old_root)
        .await
        .unwrap();
    assert_eq!(pending_root(&harness), None);
    assert_eq!(
        ledger_state(&harness, "t1"),
        (
            jj_daemon_api::v1alpha::TransactionState::SucceededWithErrors,
            vec![published.to_bytes()]
        )
    );
}

/// A command's pending checkout is dropped (jjfsd serves another tree) while
/// its operation isn't among the heads read. Only a read that can be trusted
/// says the command changed nothing: with the local stores, it can; with
/// jj-server, the operation heads may come from a store that lags, so the
/// outcome stays unknown and the ledger keeps the transaction unresolved.
/// A published operation is applied either way, and an unreadable heads
/// store is an error (the record then stays).
#[tokio::test(flavor = "multi_thread")]
async fn test_dropped_command_outcome_distrusts_a_lagging_heads_read() {
    use crate::vfs::testutil::OpHeadsFault;
    use crate::vfs::working_copy::Pending;
    use crate::vfs::working_copy::PendingKind;

    let harness = Harness::new().await;
    let before = harness.repo().op_id().clone();
    let published = harness
        .repo()
        .start_transaction()
        .commit("test: the command")
        .block_on()
        .unwrap();
    let tree = harness.wc_commit().tree();
    let pending = |kind| Pending {
        operation_id: Some(published.op_id().clone()),
        at_operation_id: None,
        root: root_of(&tree),
        tree: tree.clone(),
        commit_id: None,
        kind,
        base_tree: None,
        transaction_id: Some("t1".to_owned()),
        instance_id: None,
        writes_elsewhere: false,
    };
    let command = pending(PendingKind::Command);
    let outcome = |faults, local_stores, pending: &Pending| {
        super::dropped_outcome(
            &harness.repo_loader_with_op_heads_faults(faults),
            local_stores,
            pending,
        )
    };
    let lagging = || vec![OpHeadsFault::Stale(vec![before.clone()])];
    // The heads read is right: published.
    assert_eq!(outcome(vec![], true, &command).unwrap(), Some(true));
    assert_eq!(outcome(vec![], false, &command).unwrap(), Some(true));
    // It lags: not published for sure only with the local stores.
    assert_eq!(outcome(lagging(), true, &command).unwrap(), Some(false));
    assert_eq!(outcome(lagging(), false, &command).unwrap(), None);
    // It fails: the record must stay.
    outcome(vec![OpHeadsFault::Fail], false, &command).unwrap_err();
    outcome(vec![OpHeadsFault::Fail], true, &command).unwrap_err();
    // A snapshot has no transaction to settle.
    let snapshot = pending(PendingKind::Snapshot);
    assert_eq!(outcome(lagging(), true, &snapshot).unwrap(), None);
}

/// A command's publish fails after the checkout, and the mount gets writes
/// on top of the command's tree. The snapshot that settles the record
/// publishes the command's operation, which fails again: the snapshot fails,
/// the record stays (it holds the only trace of the command), and nothing
/// is lost. The next snapshot publishes the command's operation, then the
/// writes go on top of it.
#[tokio::test(flavor = "multi_thread")]
async fn test_command_record_whose_settle_publish_fails_again_keeps_the_writes() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    harness.unique_head();
    let before = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let command = spawn_command(&harness, PublishFailure::BeforeHead(2));
    let checkout = answer_checkout(&mut jjfsd).await;
    let CommandOutcome { failed, .. } = command.await.unwrap();
    assert_eq!(failed, Some(super::FailedPublish::Unsettled));
    // A write on top of the command's tree.
    let entry = written(&mut jjfsd, "b", b"b\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 2, vec![entry.clone()]).await;
    let err = snapshot.await.unwrap_err();
    assert!(
        err.message.contains("test failure at the operation heads"),
        "{err:?}"
    );
    assert_eq!(harness.repo().op_id(), &before);
    assert_eq!(pending_root(&harness), Some(checkout.root_tree_id.clone()));
    jjfsd.expect_no_request().await;

    // The publish works now.
    let repo = snapshot_answering_checkouts(&harness, &mut jjfsd, 2, vec![entry])
        .await
        .unwrap();
    assert_eq!(
        repo.operation().metadata().description,
        "snapshot working copy"
    );
    let command_op = repo.operation().parents().block_on().unwrap().remove(0);
    assert_eq!(command_op.metadata().description, "new empty commit");
    assert_eq!(pending_root(&harness), None);
    assert_eq!(harness.wc_files(), ["b"]);
    until_recorded_at_head(&harness).await;
}

/// In jj-server: another machine moves `@` to another change whose tree
/// has a conflict, and the mount has no writes. The next snapshot follows
/// `@`: a strict checkout of `@`'s flattened tree. It publishes nothing and
/// leaves the record where the other machine put it. It doesn't send the
/// operation, which is published already, but it must send the flattened
/// tree (with conflict markers) before jjfsd is asked to check it out:
/// `flatten` has just written it, and no commit or operation names it
/// (`follow` in flow.rs).
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_follow_to_another_change_sends_the_flattened_tree() {
    let harness = Harness::new_server().await;
    harness.set_wc_files(&[("f", Content::File(b"base\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    // Another machine runs `jj edit` to a commit with a conflict in `f`.
    let repo = harness.repo();
    let store = repo.store().clone();
    let side =
        |content: &[u8]| crate::vfs::testutil::write_tree(&store, &[("f", Content::File(content))]);
    let conflicted = jj_lib::merged_tree::MergedTree::merge(jj_lib::merge::Merge::from_vec(vec![
        (side(b"left\n"), "left".to_owned()),
        (side(b"base\n"), "base".to_owned()),
        (side(b"right\n"), "right".to_owned()),
    ]))
    .block_on()
    .unwrap();
    let mut tx = repo.start_transaction();
    let other = tx
        .repo_mut()
        .new_commit(vec![store.root_commit_id().clone()], conflicted)
        .write()
        .block_on()
        .unwrap();
    tx.repo_mut()
        .set_wc_commit(
            jj_lib::ref_name::WorkspaceName::DEFAULT.to_owned(),
            other.id().clone(),
        )
        .unwrap();
    let written = tx
        .write("test: elsewhere")
        .block_on()
        .unwrap()
        .leave_unpublished();
    let claim = crate::server::Claim::of(
        &harness.load_backing_workspace(),
        &crate::vfs::testutil::settings(),
    )
    .unwrap()
    .unwrap();
    let checked = claim.check(written.operation()).unwrap();
    claim.publish(&checked, written.operation()).unwrap();
    assert!(other.tree().has_conflict());
    let head = harness.repo().op_id().clone();
    let moved = harness.record_operation();
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![]).await;
    let ToJjfsd::CheckoutRequest(follow) = jjfsd.next_request().await else {
        panic!("expected the follow's checkout");
    };
    assert_eq!(follow.keep_entries_after_gen, None);
    assert_eq!(follow.root_tree_id, root_of(&other.tree()));
    let on_server = OnServer::of(&harness).tree(&follow.root_tree_id);
    assert!(
        on_server.is_ok(),
        "the tree jjfsd is asked to check out isn't on jj-server: {on_server:?}"
    );
    jjfsd
        .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
            request_id: follow.request_id,
        }))
        .await;
    jjfsd.root = follow.root_tree_id.clone();
    let repo = snapshot.await.unwrap();

    assert_eq!(repo.op_id(), &head, "nothing is published");
    assert_eq!(harness.record_operation(), moved, "the record stays");
    assert_eq!(harness.wc_commit().id(), other.id());
    jjfsd.expect_no_request().await;
    until_recorded_at_head(&harness).await;
}

/// The backing workspace's VFS state file.
fn vfs_state(harness: &Harness) -> std::path::PathBuf {
    harness
        .backing
        .join(".jj")
        .join("working_copy")
        .join("vfs_state.toml")
}

/// In jj-server: jj-daemon publishes a snapshot, moving the record, and
/// dies before the working copy records it (`locked.finish` in
/// `record_writes`): the state file still has the old operation and tree,
/// and the pending checkout of the published operation. When jjfsd
/// attaches again, to a new jj-daemon, settling that record finds the
/// operation published and publishes nothing again: the head and the
/// record stay, and the working copy records the head with jjfsd's tree.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_restart_between_publish_and_finish_publishes_nothing_again() {
    let mut harness = Harness::new_server().await;
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let state = vfs_state(&harness);
    let entry = written(&mut jjfsd, "a", b"a\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    let ToJjfsd::CheckoutRequest(checkout) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    // The state from here until `finish`: the old operation and tree, and
    // the pending checkout.
    let before_finish = std::fs::read(&state).unwrap();
    jjfsd
        .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
            request_id: checkout.request_id,
        }))
        .await;
    jjfsd.root = checkout.root_tree_id.clone();
    let published = snapshot.await.unwrap().op_id().clone();
    assert_eq!(harness.record_operation(), published.as_bytes());

    // jj-daemon dies after the publish and before `finish`.
    drop(jjfsd);
    harness.restart_daemon().await;
    std::fs::write(&state, before_finish).unwrap();
    assert_ne!(recorded(&harness).0, published);

    let attached = ScriptedJjfsd::try_attach_at(&harness, checkout.root_tree_id.clone()).await;
    assert!(attached.is_ok(), "{:?}", attached.err());
    assert_eq!(
        harness.repo().op_id(),
        &published,
        "nothing is published again"
    );
    assert_eq!(op_heads(&harness), std::slice::from_ref(&published));
    assert_eq!(harness.record_operation(), published.as_bytes());
    assert_eq!(pending_root(&harness), None);
    assert_eq!(recorded(&harness), (published, checkout.root_tree_id));
}

/// In jj-server: a command's checkout is applied but its answer is lost,
/// and the state file is as an older jj-daemon wrote it, without
/// `pending_kind`. jjfsd's next attach reads the record and publishes the
/// command with the record's move, as for a record with its kind.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_old_state_file_with_a_command_record_is_published() {
    let harness = Harness::new_server().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let before = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let command = spawn_new_on_root(&harness, "lost answer");
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    drop(jjfsd);
    let err = command.await.unwrap().unwrap_err();
    assert_eq!(err.reason, "VFS_CHECKOUT_UNCERTAIN", "{err:?}");
    assert_eq!(harness.repo().op_id(), &before);
    strip_pending_kind(&harness);

    let attached = ScriptedJjfsd::try_attach_at(&harness, request.root_tree_id.clone()).await;
    assert!(attached.is_ok(), "{:?}", attached.err());
    let repo = harness.repo();
    assert_eq!(repo.operation().metadata().description, "new empty commit");
    assert_eq!(harness.record_operation(), repo.op_id().as_bytes());
    assert_eq!(pending_root(&harness), None);
    assert_eq!(
        recorded(&harness),
        (repo.op_id().clone(), request.root_tree_id)
    );
}

/// The review's case on the old code: after jjfsd applied a snapshot's
/// checkout (`a`'s first line changed to X), publishing its operation O
/// fails, and so does publishing O again when the next snapshot, of a
/// second edit of `a` (its last line changed to Y, on O's tree, which
/// jjfsd serves), settles it first. That snapshot fails before it records
/// anything, so jjfsd keeps reporting the second edit. Once publishing
/// works, the snapshot of it must keep the first edit: `@`'s `a` has both.
///
/// Background snapshots publish with `publish_on_heads`, which
/// `crate::publish::fail_head_updates` doesn't reach: the publishes fail
/// with a read-only operation heads directory instead.
#[tokio::test(flavor = "multi_thread")]
async fn test_second_edit_after_two_publish_failures_keeps_the_first() {
    use std::os::unix::fs::PermissionsExt as _;
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"1\n2\n3\n4\n5\n6\n7\n"))]);
    harness.unique_head();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let head = harness.repo().op_id().clone();
    let heads = heads_dir(&harness);
    // Writable again however the test ends, a failed assertion included.
    struct Writable<'a>(&'a std::path::Path);
    impl Drop for Writable<'_> {
        fn drop(&mut self) {
            std::fs::set_permissions(self.0, std::fs::Permissions::from_mode(0o755)).ok();
        }
    }
    std::fs::set_permissions(&heads, std::fs::Permissions::from_mode(0o555)).unwrap();
    let writable = Writable(&heads);
    if std::fs::write(heads.join("probe"), "").is_ok() {
        // Running as root: permissions don't make the publish fail.
        std::fs::remove_file(heads.join("probe")).unwrap();
        return;
    }

    // Failure 1: the first snapshot's publish, after jjfsd applied its
    // checkout.
    let entry = written(&mut jjfsd, "a", b"X\n2\n3\n4\n5\n6\n7\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 2, vec![entry]).await;
    answer_checkout(&mut jjfsd).await;
    snapshot.await.unwrap_err();
    assert_eq!(harness.repo().op_id(), &head, "not published");
    let applied = pending_operation(&harness).expect("the snapshot's operation is pending");

    // Failure 2: the second edit's snapshot settles O first, and that
    // publish fails too.
    let entry = written(&mut jjfsd, "a", b"X\n2\n3\n4\n5\n6\nY\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 3, vec![entry.clone()]).await;
    let err = snapshot.await.unwrap_err();
    assert!(
        err.message.contains("whose checkout jjfsd applied"),
        "{err:?}"
    );
    assert_eq!(harness.repo().op_id(), &head, "not published");
    assert_eq!(pending_operation(&harness), Some(applied.clone()));
    jjfsd.expect_no_request().await;

    // Publishing works again; jjfsd still reports the second edit.
    drop(writable);
    let result = snapshot_answering_checkouts(&harness, &mut jjfsd, 4, vec![entry]).await;
    assert!(result.is_ok(), "{:?}", result.err());
    let tree = harness.wc_commit().tree();
    assert!(!tree.has_conflict(), "{}", served_text(&tree, "a"));
    assert_eq!(served_text(&tree, "a"), "X\n2\n3\n4\n5\n6\nY\n");
    assert!(
        super::is_published(&harness.repo().loader().clone(), &applied).unwrap(),
        "O, whose checkout jjfsd applied, is published"
    );
    until_recorded_at_head(&harness).await;
    jjfsd.expect_no_request().await;
}

/// Reloads of the head, and the load that records lost writes, count their
/// load, and a merge of divergent heads.
#[tokio::test(flavor = "multi_thread")]
async fn test_head_reloads_count_their_load_and_merge() {
    use crate::stats::tests::thread_heads_of;
    let harness = Harness::new().await;
    let loader = harness.repo_loader_with_op_heads_faults(vec![]);
    let op_heads = || loader.op_heads_store().get_op_heads().block_on().unwrap();
    // Two operations on the one head.
    let diverge = || {
        let base = harness.repo();
        for side in ["one side", "other side"] {
            base.start_transaction()
                .commit(format!("test: {side}"))
                .block_on()
                .unwrap();
        }
        assert_eq!(op_heads().len(), 2);
    };
    let name = jj_lib::ref_name::WorkspaceName::DEFAULT;
    assert_eq!(op_heads().len(), 1);
    let (_, counted) = thread_heads_of(|| super::reload_head(&loader, name).unwrap());
    assert_eq!(counted, (1, 0));

    diverge();
    let (head, counted) = thread_heads_of(|| super::reload_head(&loader, name).unwrap());
    assert_eq!(counted, (1, 1));
    assert_eq!(head.operation().parent_ids().len(), 2);
    let merge = head.operation().metadata();
    assert_eq!(merge.workspace_name.as_deref(), Some(name));
    assert_eq!(merge.description, "reconcile divergent operations");
    assert_eq!(op_heads().len(), 1);

    // A workspace with no working-copy commit at head: the writes' commit is
    // `@`'s change, so it loads the head, and then has nothing to record.
    // (Read before the heads diverge: `wc_commit` would merge them.)
    let wc = harness.wc_commit();
    diverge();
    let pending = crate::vfs::working_copy::Pending {
        operation_id: None,
        at_operation_id: None,
        root: vec![],
        tree: wc.tree(),
        commit_id: Some(wc.id().clone()),
        kind: crate::vfs::working_copy::PendingKind::Snapshot,
        base_tree: None,
        transaction_id: None,
        instance_id: None,
        writes_elsewhere: false,
    };
    let other = jj_lib::ref_name::WorkspaceNameBuf::from("other");
    let (recorded, counted) = thread_heads_of(|| {
        super::record_lost_writes(&loader, &other, &wc.tree(), Some(wc.id()), &pending, None)
            .unwrap()
    });
    assert_eq!(recorded, None);
    assert_eq!(counted, (1, 1));
    assert_eq!(op_heads().len(), 1);

    // A load that fails reading the heads counts too.
    let failing =
        harness.repo_loader_with_op_heads_faults(vec![crate::vfs::testutil::OpHeadsFault::Fail]);
    let (reloaded, counted) = thread_heads_of(|| super::reload_head(&failing, name));
    assert!(reloaded.is_err());
    assert_eq!(counted, (1, 0));
}

/// An older attach that jjfsd gives up while a newer one waits behind it
/// for the command lock does not take the newer one down: the newer attach
/// publishes the command's operation and gets the session. Deterministic,
/// unlike the order in `test_superseded_attach_changes_nothing`.
#[tokio::test(flavor = "multi_thread")]
async fn test_given_up_older_attach_keeps_newer_one() {
    let harness = Harness::new().await;
    let (old_root, new_root) = lose_checkout_answer(&harness).await;
    let waiters = lock_waiters(&harness);
    let (release, holder) = hold_command_lock(&harness).await;
    let mut stale = Box::pin(ScriptedJjfsd::try_attach_at(&harness, old_root));
    tokio::select! {
        _ = &mut stale => panic!("the attach finished during a command"),
        () = wait_for_lock_waiters(&harness, waiters + 1) => {}
    }
    let mut fresh = Box::pin(ScriptedJjfsd::try_attach_at(&harness, new_root));
    tokio::select! {
        _ = &mut stale => panic!("the attach finished during a command"),
        _ = &mut fresh => panic!("the attach finished during a command"),
        () = wait_for_lock_waiters(&harness, waiters + 2) => {}
    }
    drop(stale);
    let mut attaching = harness.daemon().vfs.sessions.subscribe_attaching();
    tokio::time::timeout(
        std::time::Duration::from_secs(20),
        attaching.wait_for(|count| *count == 1),
    )
    .await
    .expect("the server did not drop the given-up attach")
    .unwrap();
    drop(release);
    holder.join().unwrap();
    let mut fresh = fresh.await.expect("the newer attach is the latest");
    assert_eq!(pending_root(&harness), None);
    assert_eq!(
        harness.repo().operation().metadata().description,
        "new empty commit"
    );
    let snapshot = harness.snapshot();
    answer_snapshot(&mut fresh, 1, vec![]).await;
    snapshot.await.unwrap();
}

/// A sync under the backing workspace, in the order made, with whether the
/// VFS state file held a pending checkout then.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Synced {
    /// A filesystem sync of the local stores.
    Store { pending: bool },
    /// The directory sync after a write of the VFS state file.
    StateDir { pending: bool },
    /// The directory sync of the operation heads.
    Heads { pending: bool },
}

/// Which sync [`record_syncs`] fails, once.
type FailSync = fn(&Synced) -> bool;

fn is_store(synced: &Synced) -> bool {
    matches!(synced, Synced::Store { .. })
}

fn is_state_dir(synced: &Synced) -> bool {
    matches!(synced, Synced::StateDir { .. })
}

fn is_heads(synced: &Synced) -> bool {
    matches!(synced, Synced::Heads { .. })
}

/// What [`record_syncs`] records while its guard lives: the syncs under the
/// backing workspace (see [`Synced`]), and the operation heads (their ids,
/// in hex) at each store sync and at each heads sync.
#[derive(Default)]
struct SyncLog {
    syncs: std::sync::Mutex<Vec<Synced>>,
    heads_at_store: std::sync::Mutex<Vec<Vec<String>>>,
    heads_at_heads: std::sync::Mutex<Vec<Vec<String>>>,
}

/// Records the syncs under the backing workspace, failing the first one
/// `fail` matches, if any, until the guard is dropped.
fn record_syncs(
    harness: &Harness,
    fail: Option<FailSync>,
) -> (std::sync::Arc<SyncLog>, crate::fs_util::SyncHookGuard) {
    use crate::fs_util::SyncKind;
    let log = std::sync::Arc::new(SyncLog::default());
    let state_dir = harness.backing.join(".jj").join("working_copy");
    let heads_dir = heads_dir(harness);
    let mut fail = fail;
    let guard = crate::fs_util::on_sync(&harness.backing, {
        let log = log.clone();
        move |kind, path| {
            if kind == SyncKind::Open {
                return Ok(());
            }
            let pending = std::fs::read_to_string(state_dir.join("vfs_state.toml"))
                .unwrap()
                .contains("pending_");
            let heads = || {
                std::fs::read_dir(&heads_dir)
                    .into_iter()
                    .flatten()
                    .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                    .collect()
            };
            let synced = match kind {
                SyncKind::Filesystem => {
                    log.heads_at_store.lock().unwrap().push(heads());
                    Synced::Store { pending }
                }
                SyncKind::Directory if path == state_dir => Synced::StateDir { pending },
                SyncKind::Directory if path == heads_dir => {
                    log.heads_at_heads.lock().unwrap().push(heads());
                    Synced::Heads { pending }
                }
                SyncKind::Directory | SyncKind::Open => return Ok(()),
            };
            log.syncs.lock().unwrap().push(synced);
            if fail.is_some_and(|fail| fail(&synced)) {
                fail = None;
                return Err(std::io::Error::other("injected sync failure"));
            }
            Ok(())
        }
    });
    (log, guard)
}

/// The syncs recorded so far.
fn syncs_of(log: &SyncLog) -> Vec<Synced> {
    log.syncs.lock().unwrap().clone()
}

/// The backing repository's operation heads directory.
fn heads_dir(harness: &Harness) -> std::path::PathBuf {
    harness
        .backing
        .join(".jj")
        .join("repo")
        .join("op_heads")
        .join("heads")
}

/// Asserts that the store, then the heads, were synced while the record
/// was there, that the record is gone, and that the head is `operation`.
fn assert_synced_then_forgot(
    harness: &Harness,
    log: &SyncLog,
    operation: &jj_lib::op_store::OperationId,
) {
    assert_eq!(
        syncs_of(log)[..2],
        [
            Synced::Store { pending: true },
            Synced::Heads { pending: true }
        ]
    );
    assert_eq!(pending_root(harness), None);
    assert_eq!(harness.repo().op_id(), operation);
    assert_head_was_synced(harness, log);
}

/// Asserts that the head now was a head at the last heads sync.
fn assert_head_was_synced(harness: &Harness, log: &SyncLog) {
    let head = harness.repo().op_id().hex();
    let heads = log.heads_at_heads.lock().unwrap().clone();
    assert!(
        heads.last().is_some_and(|last| last.contains(&head)),
        "{head} {heads:?}"
    );
}

/// Asserts that a recovery publish synced the store before its operation
/// (the head now) was a head, and the heads while the record was there.
fn assert_synced_before_the_publish(harness: &Harness, log: &SyncLog) {
    let head = harness.repo().op_id().hex();
    let heads = log.heads_at_store.lock().unwrap().clone();
    assert!(!heads.is_empty() && !heads[0].contains(&head), "{heads:?}");
    assert!(
        syncs_of(log).contains(&Synced::Heads { pending: true }),
        "{:?}",
        syncs_of(log)
    );
    assert_head_was_synced(harness, log);
}

/// With the local stores, a snapshot with writes syncs the store (one
/// filesystem here) before it records the pending checkout, and syncs that
/// record's directory, before jjfsd is asked to retire the writes: a power
/// loss can't keep the checkout, or the record, and lose the objects. On
/// the Git backend, whose objects gix writes without syncing them (that
/// they are among the stores: `test_local_stores_include_the_git_objects`).
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_syncs_the_store_and_the_record_before_the_checkout() {
    let harness = Harness::new_git().await;
    harness.set_wc_files(&[("o", Content::File(b"o\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let (syncs, _hook) = record_syncs(&harness, None);
    let entry = written(&mut jjfsd, "a", b"a\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    let at_checkout = syncs_of(&syncs);
    jjfsd
        .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
            request_id: request.request_id,
        }))
        .await;
    snapshot.await.unwrap();

    assert_eq!(
        at_checkout,
        [
            Synced::Store { pending: false },
            Synced::StateDir { pending: true }
        ]
    );
    assert!(wc_value(&harness, "a").is_some());
}

/// Each attempt of a snapshot whose local publish finds a new head syncs
/// the store again, before it replaces the pending record and publishes:
/// each attempt writes a new operation.
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_syncs_the_store_in_every_attempt() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("o", Content::File(b"o\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let attempts = move_at_in_attempts(&harness, Elsewhere::Local, &[1, 2]);
    let (syncs, _hook) = record_syncs(&harness, None);
    let entry = written(&mut jjfsd, "a", b"a\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    answer_retire_and_follow(&mut jjfsd, 1).await;
    snapshot.await.unwrap();
    harness.daemon().vfs.before_claim.lock().unwrap().take();

    assert_eq!(*attempts.lock().unwrap(), [1, 2, 3]);
    let syncs = syncs_of(&syncs);
    let stores: Vec<_> = syncs
        .iter()
        .enumerate()
        .filter(|(_, synced)| matches!(synced, Synced::Store { .. }))
        .map(|(index, _)| index)
        .collect();
    assert_eq!(stores.len(), 3, "{syncs:?}");
    for index in stores {
        assert!(
            matches!(syncs.get(index + 1), Some(Synced::StateDir { .. })),
            "{syncs:?}"
        );
    }
}

/// A snapshot with one write whose first sync of `fail` fails: it must
/// fail before the checkout, so jjfsd is asked for nothing and keeps the
/// writes, and publish nothing. Returns the error and the syncs made.
async fn snapshot_whose_sync_fails(
    harness: &Harness,
    fail: FailSync,
) -> (crate::error::DaemonError, Vec<Synced>) {
    harness.set_wc_files(&[("o", Content::File(b"o\n"))]);
    let before = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(harness).await;
    let (syncs, _hook) = record_syncs(harness, Some(fail));
    let entry = written(&mut jjfsd, "a", b"a\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    // A snapshot that goes on asks for a checkout and waits for the answer.
    jjfsd.expect_no_request().await;
    let err = tokio::time::timeout(std::time::Duration::from_secs(20), snapshot)
        .await
        .expect("the snapshot went on to the checkout")
        .unwrap_err();
    assert_eq!(harness.repo().op_id(), &before, "nothing was published");
    (err, syncs_of(&syncs))
}

/// A failed sync of the store fails the snapshot before it records the
/// pending checkout.
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_fails_when_the_store_sync_fails() {
    let harness = Harness::new().await;
    let (err, syncs) = snapshot_whose_sync_fails(&harness, is_store).await;
    assert_eq!(err.reason, "INTERNAL", "{err:?}");
    assert!(err.message.contains("injected sync failure"), "{err:?}");
    assert_eq!(syncs, [Synced::Store { pending: false }]);
    assert_eq!(pending_root(&harness), None);
}

/// A failed sync of the pending record's directory fails the snapshot
/// before the checkout. The rename came first, so the new record is in
/// place, naming objects the store sync put on disk.
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_fails_when_the_record_sync_fails() {
    let harness = Harness::new().await;
    let before = harness.repo().op_id().clone();
    let (err, syncs) = snapshot_whose_sync_fails(&harness, is_state_dir).await;
    assert!(
        err.sources
            .iter()
            .any(|source| source.contains("injected sync failure")),
        "{err:?}"
    );
    assert_eq!(
        syncs,
        [
            Synced::Store { pending: false },
            Synced::StateDir { pending: true }
        ]
    );
    let pending = pending_operation(&harness).expect("the new record is in place");
    assert_ne!(pending, before);
}

/// The local stores include the operation store and heads, and on the Git
/// backend gix's object directory and the Git repository: each may be on
/// another filesystem than the repository.
#[tokio::test(flavor = "multi_thread")]
async fn test_local_stores_include_the_git_objects() {
    let harness = Harness::new_git().await;
    let repo = harness.repo();
    let repo_path = harness.backing.join(".jj").join("repo");
    let paths = super::local_store_paths(repo.store(), &repo_path);
    for dir in ["op_store", "op_heads"] {
        assert!(paths.contains(&repo_path.join(dir)), "{paths:?}");
    }
    let backend = repo
        .store()
        .backend_impl::<jj_lib::git_backend::GitBackend>()
        .unwrap();
    let git_repo = backend.git_repo();
    assert!(
        paths.contains(&git_repo.objects.store_ref().path().to_owned()),
        "{paths:?}"
    );
    assert!(
        paths.contains(&git_repo.common_dir().to_owned()),
        "{paths:?}"
    );
}

/// The store's filesystems are opened when the workspace loads and kept,
/// so that a sync reports every write-back error since (uploads included):
/// snapshots don't open them again.
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshots_keep_the_stores_opened_at_load() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("o", Content::File(b"o\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let opens = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let _hook = crate::fs_util::on_sync(&harness.backing, {
        let opens = opens.clone();
        move |kind, _| {
            if kind == crate::fs_util::SyncKind::Open {
                opens.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            Ok(())
        }
    });
    for (generation, name) in [(1, "a"), (2, "b")] {
        let entry = written(&mut jjfsd, name, b"x\n").await;
        let snapshot = harness.snapshot();
        answer_snapshot(&mut jjfsd, generation, vec![entry]).await;
        answer_checkout(&mut jjfsd).await;
        snapshot.await.unwrap();
    }
    assert_eq!(opens.load(std::sync::atomic::Ordering::SeqCst), 0);
}

/// Stores that can't be opened at load fail only a sync: a snapshot
/// without writes goes on, and one with writes fails before the checkout,
/// with the open's error, and jjfsd keeps the writes. Once they can be
/// opened, the next sync opens them, and the writes are recorded.
#[tokio::test(flavor = "multi_thread")]
async fn test_stores_that_cannot_be_opened_fail_only_a_sync() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("o", Content::File(b"o\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let hook = crate::fs_util::on_sync(&harness.backing, |kind, _| match kind {
        crate::fs_util::SyncKind::Open => Err(std::io::Error::from_raw_os_error(
            rustix::io::Errno::ACCESS.raw_os_error(),
        )),
        _ => Ok(()),
    });
    harness
        .daemon()
        .workspaces
        .evict_entry(&harness.cache_entry());
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![]).await;
    snapshot.await.unwrap();
    let before = harness.repo().op_id().clone();
    let entry = written(&mut jjfsd, "a", b"a\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 2, vec![entry.clone()]).await;
    jjfsd.expect_no_request().await;
    let err = tokio::time::timeout(std::time::Duration::from_secs(20), snapshot)
        .await
        .expect("the snapshot went on to the checkout")
        .unwrap_err();
    assert!(
        err.message.contains("Cannot sync the repository"),
        "{err:?}"
    );
    assert_eq!(harness.repo().op_id(), &before, "nothing was published");
    assert_eq!(pending_root(&harness), None);
    drop(hook);
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 3, vec![entry]).await;
    answer_checkout(&mut jjfsd).await;
    snapshot.await.unwrap();
    assert!(wc_value(&harness, "a").is_some());
}

/// A snapshot without writes syncs nothing.
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_without_changes_syncs_nothing() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("o", Content::File(b"o\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let (syncs, _hook) = record_syncs(&harness, None);
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![]).await;
    snapshot.await.unwrap();
    assert_eq!(syncs_of(&syncs), []);
}

/// In jj-server the objects are on the server (the flush before the
/// checkout): the local store is not synced.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_snapshot_syncs_no_local_store() {
    let harness = Harness::new_server().await;
    harness.set_wc_files(&[("o", Content::File(b"o\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let (syncs, _hook) = record_syncs(&harness, None);
    let entry = written(&mut jjfsd, "a", b"a\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    answer_checkout(&mut jjfsd).await;
    snapshot.await.unwrap();
    let syncs = syncs_of(&syncs);
    assert!(
        !syncs
            .iter()
            .any(|synced| matches!(synced, Synced::Store { .. })),
        "{syncs:?}"
    );
}

/// After the publish and before the record goes, a snapshot with a write
/// syncs the operation heads directory (the store's filesystems were synced
/// before the record was written): a power loss then keeps the operation as
/// a head.
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_syncs_the_heads_before_the_record_goes() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("o", Content::File(b"o\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let (syncs, _hook) = record_syncs(&harness, None);
    let entry = written(&mut jjfsd, "a", b"a\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    answer_checkout(&mut jjfsd).await;
    snapshot.await.unwrap();

    assert_eq!(
        syncs_of(&syncs)[..3],
        [
            Synced::Store { pending: false },
            Synced::StateDir { pending: true },
            Synced::Heads { pending: true }
        ]
    );
    assert_eq!(pending_root(&harness), None);
}

/// A snapshot with one write whose heads sync fails: it errs after its
/// publish, saying its record stays, and it does, naming
/// its operation, which is the head. Returns jjfsd, the root it served
/// before, and the operation.
async fn snapshot_whose_heads_sync_fails(
    harness: &Harness,
) -> (ScriptedJjfsd, Vec<u8>, jj_lib::op_store::OperationId) {
    harness.set_wc_files(&[("o", Content::File(b"o\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(harness).await;
    let old_root = jjfsd.root.clone();
    let (_syncs, _hook) = record_syncs(harness, Some(is_heads));
    let entry = written(&mut jjfsd, "a", b"a\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    answer_checkout(&mut jjfsd).await;
    let err = snapshot.await.unwrap_err();
    assert!(err.message.contains("writes stays"), "{err:?}");
    let pending = pending_operation(harness).expect("the record stays");
    assert_eq!(
        harness.repo().op_id(),
        &pending,
        "the operation is the head"
    );
    (jjfsd, old_root, pending)
}

/// After a failed heads sync, the next snapshot syncs the store and the
/// heads before it forgets the record, and publishes nothing again.
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_after_a_failed_heads_sync_syncs_before_the_record_goes() {
    let harness = Harness::new().await;
    let (mut jjfsd, _, operation) = snapshot_whose_heads_sync_fails(&harness).await;
    let (syncs, _hook) = record_syncs(&harness, None);
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 2, vec![]).await;
    snapshot.await.unwrap();
    assert_synced_then_forgot(&harness, &syncs, &operation);
}

/// After a failed heads sync, jjfsd attaches on the working copy's old tree
/// (as after a restart that lost the checkout), or on a third tree: the
/// attach drops the published record, after the store and heads syncs.
#[tokio::test(flavor = "multi_thread")]
async fn test_attach_elsewhere_syncs_before_a_published_record_goes() {
    for third in [false, true] {
        let harness = Harness::new().await;
        let (jjfsd, old_root, operation) = snapshot_whose_heads_sync_fails(&harness).await;
        drop(jjfsd);
        let root = if third {
            let store = harness.repo().store().clone();
            root_of(&crate::vfs::testutil::write_tree(
                &store,
                &[("z", Content::File(b"z\n"))],
            ))
        } else {
            old_root
        };
        let (syncs, _hook) = record_syncs(&harness, None);
        let _jjfsd = ScriptedJjfsd::try_attach_at(&harness, root).await.unwrap();
        assert_synced_then_forgot(&harness, &syncs, &operation);
    }
}

/// When jjfsd serves a third tree and the heads have diverged, loading the
/// head writes and publishes their merge: the store sync before the record
/// goes comes after it.
#[tokio::test(flavor = "multi_thread")]
async fn test_attach_elsewhere_syncs_after_a_merge_of_divergent_heads() {
    let harness = Harness::new().await;
    let (jjfsd, _, operation) = snapshot_whose_heads_sync_fails(&harness).await;
    drop(jjfsd);
    let repo = harness.repo();
    let loader = repo.loader().clone();
    let parent = loader
        .load_operation(&repo.operation().parent_ids()[0])
        .block_on()
        .unwrap();
    let other = loader
        .load_at(&parent)
        .block_on()
        .unwrap()
        .start_transaction()
        .write("another head")
        .block_on()
        .unwrap()
        .leave_unpublished();
    std::fs::write(heads_dir(&harness).join(other.op_id().hex()), b"").unwrap();
    let root = root_of(&crate::vfs::testutil::write_tree(
        repo.store(),
        &[("z", Content::File(b"z\n"))],
    ));
    let (syncs, _hook) = record_syncs(&harness, None);
    let _jjfsd = ScriptedJjfsd::try_attach_at(&harness, root).await.unwrap();
    let head = harness.repo();
    assert!(
        head.operation().parent_ids().contains(&operation),
        "the head merges the divergent heads"
    );
    assert_eq!(pending_root(&harness), None);
    let heads = syncs.heads_at_store.lock().unwrap().clone();
    assert!(
        heads
            .last()
            .is_some_and(|last| last.contains(&head.op_id().hex())),
        "{heads:?}"
    );
}

/// A settle that merges an unpublished snapshot with a moved head syncs the
/// store before the merged operation becomes a head, then the heads
/// directory before the record goes.
#[tokio::test(flavor = "multi_thread")]
async fn test_settle_by_a_merge_syncs_before_the_publish() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    pending_snapshot(
        &harness,
        &mut jjfsd,
        &[("a", Content::File(b"a\n")), ("b", Content::File(b"b\n"))],
        false,
    );
    move_at_in(&harness.backing, Elsewhere::Local, MoveAt::New);
    let (syncs, _hook) = record_syncs(&harness, None);
    snapshot_with_later_writes(&harness, &mut jjfsd, 1, vec![], false, None).await;
    assert_synced_before_the_publish(&harness, &syncs);
    assert_eq!(pending_root(&harness), None);
}

/// A failed store sync before a recovery publish publishes nothing and
/// keeps the record; the next snapshot merges the writes once.
#[tokio::test(flavor = "multi_thread")]
async fn test_failed_store_sync_before_a_recovery_publish_keeps_the_record() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let written = pending_snapshot(
        &harness,
        &mut jjfsd,
        &[("a", Content::File(b"a\n")), ("b", Content::File(b"b\n"))],
        false,
    );
    move_at_in(&harness.backing, Elsewhere::Local, MoveAt::New);
    let moved = harness.repo().op_id().clone();
    {
        let (_syncs, _hook) = record_syncs(&harness, Some(is_store));
        let snapshot = harness.snapshot();
        answer_snapshot(&mut jjfsd, 1, vec![]).await;
        let err = snapshot.await.unwrap_err();
        assert!(err.message.contains("injected sync failure"), "{err:?}");
    }
    assert_eq!(harness.repo().op_id(), &moved, "nothing was published");
    assert!(pending_root(&harness).is_some(), "the record stays");

    snapshot_with_later_writes(&harness, &mut jjfsd, 2, vec![], false, None).await;
    assert_eq!(pending_root(&harness), None);
    assert_eq!(
        files_of(&only_visible_of_change(&harness, &written)),
        ["a", "b"]
    );
}

/// After a failed sync of the record's directory (no checkout sent, jjfsd
/// still holds the write), the next snapshot records the write and the
/// record goes.
#[tokio::test(flavor = "multi_thread")]
async fn test_next_snapshot_after_a_failed_record_sync_records_the_writes() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("o", Content::File(b"o\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let entry = written(&mut jjfsd, "a", b"a\n").await;
    {
        let (_syncs, _hook) = record_syncs(&harness, Some(is_state_dir));
        let snapshot = harness.snapshot();
        answer_snapshot(&mut jjfsd, 1, vec![entry.clone()]).await;
        jjfsd.expect_no_request().await;
        snapshot.await.unwrap_err();
    }
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 2, vec![entry]).await;
    answer_checkout(&mut jjfsd).await;
    snapshot.await.unwrap();
    assert!(wc_value(&harness, "a").is_some());
    assert_eq!(pending_root(&harness), None);
}

/// A pending snapshot record whose checkout was never sent (its record's
/// directory sync failed), with jjfsd still attached, and the head before
/// it: nothing published.
async fn superseded_snapshot_record(
    harness: &Harness,
) -> (ScriptedJjfsd, jj_lib::op_store::OperationId) {
    harness.set_wc_files(&[("o", Content::File(b"o\n"))]);
    let root = ScriptedJjfsd::listed_root(harness).await;
    let mut jjfsd = ScriptedJjfsd::try_attach_as(harness, root, ONE)
        .await
        .unwrap();
    let before = harness.repo().op_id().clone();
    let entry = written(&mut jjfsd, "a", b"a\n").await;
    let (_syncs, _hook) = record_syncs(harness, Some(is_state_dir));
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry]).await;
    jjfsd.expect_no_request().await;
    snapshot.await.unwrap_err();
    assert!(pending_operation(harness).is_some());
    (jjfsd, before)
}

/// A superseded record whose writes jjfsd no longer holds (undone in the
/// mount) goes on a snapshot without entries, after the store and heads
/// syncs the gate asks for.
#[tokio::test(flavor = "multi_thread")]
async fn test_superseded_record_without_entries_goes_after_the_syncs() {
    let harness = Harness::new().await;
    let (mut jjfsd, before) = superseded_snapshot_record(&harness).await;
    let (syncs, _hook) = record_syncs(&harness, None);
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 2, vec![]).await;
    snapshot.await.unwrap();
    assert_eq!(
        syncs_of(&syncs)[..2],
        [
            Synced::Store { pending: true },
            Synced::Heads { pending: true }
        ]
    );
    assert_eq!(pending_root(&harness), None);
    assert_eq!(harness.repo().op_id(), &before, "nothing was published");
}

/// When the heads sync before such a record goes fails, the error doesn't
/// say the writes are published.
#[tokio::test(flavor = "multi_thread")]
async fn test_failed_heads_sync_on_an_unpublished_record_claims_no_publish() {
    let harness = Harness::new().await;
    let (mut jjfsd, before) = superseded_snapshot_record(&harness).await;
    let (syncs, _hook) = record_syncs(&harness, Some(is_heads));
    let snapshot = harness.snapshot();
    // The write was undone in the mount: jjfsd reports nothing.
    answer_snapshot(&mut jjfsd, 2, vec![]).await;
    let err = snapshot.await.unwrap_err();
    assert_eq!(harness.repo().op_id(), &before, "nothing was published");
    assert!(
        !err.message.contains("writes are published"),
        "{err:?} {:?}",
        syncs_of(&syncs)
    );
    assert!(pending_operation(&harness).is_some(), "the record stays");
}
