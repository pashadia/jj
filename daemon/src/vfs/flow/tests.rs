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
    jjfsd.root = harness.repo().store().empty_tree_id().to_bytes();
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![entry.clone()]).await;
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, "VFS_UNKNOWN_BASE", "{err:?}");
    assert!(err.message.contains("unknown tree"), "{err:?}");
    assert!(err.message.contains('b'), "{err:?}");
    assert!(err.message.contains("safe"), "{err:?}");
    assert!(!err.message.to_lowercase().contains("restart"), "{err:?}");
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
        jjfsd.expect_no_request().await;
        assert_eq!(harness.repo().op_id(), &before);
        assert_eq!(wc_value(&harness, "b"), None);
    }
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

/// jj-daemon stops while a jjfsd is attached.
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
            })),
        })
        .await
        .unwrap();
    let _inbound = client
        .control(tokio_stream::wrappers::ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();
    stop.send(()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(20), server)
        .await
        .expect("jj-daemon waited for jjfsd's stream")
        .unwrap()
        .unwrap();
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

/// A snapshot of `first` (path, content) whose checkout answer is lost;
/// then jjfsd attaches again with the old tree and reports `again` in its
/// first snapshot. Returns jjfsd once the mount is on `@`.
async fn reattach_on_the_old_tree(
    harness: &Harness,
    first: &[(&str, &[u8])],
    again: &[(&str, &[u8])],
) -> ScriptedJjfsd {
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let before = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(harness).await;
    let old_root = jjfsd.root.clone();
    let snapshot = harness.snapshot();
    let mut entries = vec![];
    for (path, content) in first {
        entries.push(written(&mut jjfsd, path, content).await);
    }
    answer_snapshot(&mut jjfsd, 1, entries).await;
    let ToJjfsd::CheckoutRequest(_) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    drop(jjfsd);
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, "VFS_CHECKOUT_UNCERTAIN", "{err:?}");

    let mut jjfsd = ScriptedJjfsd::try_attach_at(harness, old_root)
        .await
        .expect("the attach was refused");
    assert_eq!(harness.repo().op_id(), &before, "nothing is published yet");
    assert_eq!(pending_root(harness), None);
    let mut entries = vec![];
    for (path, content) in again {
        entries.push(written(&mut jjfsd, path, content).await);
    }
    answer_snapshot(&mut jjfsd, 2, entries).await;
    let checkout = answer_checkout(&mut jjfsd).await;
    assert_eq!(checkout.keep_entries_after_gen, Some(2));
    until_recorded_at_head(harness).await;
    assert_eq!(jjfsd.root, root_of(&harness.wc_commit().tree()));
    jjfsd
}

/// The same jjfsd attaches again with the old tree after a lost checkout
/// answer, and the file it wrote changed since. The newer write wins,
/// without a conflict with the snapshot's.
#[tokio::test(flavor = "multi_thread")]
async fn test_reattach_with_the_old_root_keeps_newer_writes() {
    let harness = Harness::new().await;
    let mut jjfsd = reattach_on_the_old_tree(&harness, &[("f", b"W\n")], &[("f", b"W2\n")]).await;
    let tree = harness.wc_commit().tree();
    assert_eq!(served_text(&tree, "f"), "W2\n");
    assert!(!tree.has_conflict());
    jjfsd.expect_no_request().await;
}

/// A fresh jjfsd attaches with the old tree after a lost checkout answer,
/// holding only some new writes: the snapshot's writes it doesn't report
/// again are kept, and its new ones win.
#[tokio::test(flavor = "multi_thread")]
async fn test_reattach_with_the_old_root_merges_partial_new_writes() {
    let harness = Harness::new().await;
    let mut jjfsd = reattach_on_the_old_tree(
        &harness,
        &[("f", b"W\n"), ("g", b"G1\n")],
        &[("g", b"G2\n"), ("h", b"H\n")],
    )
    .await;
    let tree = harness.wc_commit().tree();
    assert_eq!(served_text(&tree, "f"), "W\n");
    assert_eq!(served_text(&tree, "g"), "G2\n");
    assert_eq!(served_text(&tree, "h"), "H\n");
    assert_eq!(served_text(&tree, "a"), "a\n");
    jjfsd.expect_no_request().await;
}

/// The flattened root tree jjfsd serves for `tree`.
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
/// with a snapshot and a checkout that keeps later writes.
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
    assert_eq!(checkout.keep_entries_after_gen, Some(5));
    until_recorded_at_head(&harness).await;
    assert!(wc_value(&harness, "a").is_some(), "@ keeps its files");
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
    assert_eq!(checkout.keep_entries_after_gen, Some(3));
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
    assert_eq!(checkout.keep_entries_after_gen, Some(4));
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
        }))
        .await;
    answer_snapshot(&mut jjfsd, 2, vec![]).await;
    let checkout = answer_checkout(&mut jjfsd).await;
    assert_eq!(checkout.root_tree_id, root_of(&moved.tree()));
    assert_eq!(checkout.keep_entries_after_gen, Some(2));
    until_recorded_at_head(&harness).await;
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
            kind: crate::vfs::working_copy::PendingKind::Snapshot,
            operation_id: None,
            at_operation_id: None,
            root: root_of(&moved.tree()),
            tree: moved.tree(),
            commit_id: None,
            writes: None,
            transaction_id: None,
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
    let checkout = answer_checkout(&mut jjfsd).await;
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
    assert_eq!(checkout.keep_entries_after_gen, Some(6));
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
    let checkout = answer_checkout(&mut jjfsd).await;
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
    let checkout = answer_checkout(&mut jjfsd).await;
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
    let checkout = answer_checkout(&mut jjfsd).await;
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
    answer_checkout(&mut jjfsd).await;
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
    answer_checkout(&mut jjfsd).await;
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
            kind: crate::vfs::working_copy::PendingKind::Snapshot,
            operation_id: None,
            at_operation_id: Some(harness.repo().op_id().clone()),
            root: root_of(&moved.tree()),
            tree: moved.tree(),
            commit_id: Some(moved.id().clone()),
            writes: None,
            transaction_id: None,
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

/// A command's strict checkout whose answer is lost: the command's
/// operation is left unpublished and its result is uncertain (the publish
/// started); the re-attach with the new tree publishes it.
#[tokio::test(flavor = "multi_thread")]
async fn test_command_checkout_answer_lost_is_published_on_reattach() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let before = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let command = spawn_command(&harness, PublishFailure::None);
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    assert_eq!(request.keep_entries_after_gen, None);
    drop(jjfsd);
    let CommandOutcome {
        result,
        publishing,
        failed,
    } = command.await.unwrap();
    let err = result.unwrap_err();
    assert_eq!(err.reason, "VFS_CHECKOUT_UNCERTAIN", "{err:?}");
    assert_eq!(failed, None);
    assert!(
        publishing,
        "an uncertain checkout makes the result unresolved"
    );
    assert_eq!(harness.repo().op_id(), &before);
    assert_eq!(pending_root(&harness), Some(request.root_tree_id.clone()));

    let _jjfsd = ScriptedJjfsd::try_attach_at(&harness, request.root_tree_id.clone())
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
            kind: crate::vfs::working_copy::PendingKind::Snapshot,
            operation_id: Some(published),
            at_operation_id: None,
            root: root_of(&moved.tree()),
            tree: moved.tree(),
            commit_id: Some(moved.id().clone()),
            writes: None,
            transaction_id: None,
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
/// can't even be read, as after `jj util gc`). The record is dropped (and
/// logged) instead of failing every later snapshot, and the files jjfsd
/// shows, which the working copy now records, are the mount's writes: the
/// snapshot records them in `@`.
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
            kind: crate::vfs::working_copy::PendingKind::Snapshot,
            operation_id: Some(jj_lib::op_store::OperationId::new(vec![0xab; 64])),
            at_operation_id: None,
            root: root_of(&other),
            tree: other.clone(),
            commit_id: None,
            writes: None,
            transaction_id: None,
        },
    );
    // jjfsd applied that checkout.
    jjfsd.root = root_of(&other);
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 2, vec![]).await;
    let checkout = answer_checkout(&mut jjfsd).await;
    assert_eq!(checkout.root_tree_id, root_of(&other));
    assert_eq!(checkout.keep_entries_after_gen, Some(2));
    snapshot.await.unwrap();
    let repo = harness.repo();
    assert_eq!(repo.operation().parent_ids(), [head]);
    assert_eq!(
        repo.operation().metadata().description,
        "snapshot working copy"
    );
    assert_eq!(harness.wc_files(), ["x"]);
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

/// How [`spawn_command`]'s publish fails.
#[derive(Clone, Copy)]
enum PublishFailure {
    None,
    /// After the checkout, at the head update, before the operation
    /// becomes a head, this many times (the command's publish, then the
    /// publishes that settle it).
    BeforeHead(usize),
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
    let daemon = harness.daemon().clone();
    let workspace_ref = harness.workspace.clone();
    if let PublishFailure::BeforeHead(count) = failure {
        crate::publish::fail_head_updates(harness.repo().op_id().clone(), count);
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
            |workspace, operation| {
                super::check_out_before_publish(
                    &daemon,
                    workspace,
                    &invocation,
                    true,
                    operation,
                    None,
                    &mut vec![],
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

/// A command's publish fails after jjfsd checked its new `@` out, and the
/// operation didn't become a head. jj-daemon checks the old tree out on
/// jjfsd again and forgets the record: the command failed and changed
/// nothing, and the next snapshot doesn't publish it after all.
#[tokio::test(flavor = "multi_thread")]
async fn test_command_publish_failure_after_checkout_reverts_the_mount() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    harness.unique_head();
    let before = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let old_root = jjfsd.root.clone();
    let command = spawn_command(&harness, PublishFailure::BeforeHead(1));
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
        "the failed command was published"
    );
    assert!(wc_value(&harness, "a").is_some());
    jjfsd.expect_no_request().await;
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

/// A command's publish fails after the checkout, and jjfsd refuses the
/// checkout back to the old tree (a write came in meanwhile). The record
/// stays, and the next snapshot, whose base is the command's tree, settles
/// it by publishing the operation.
#[tokio::test(flavor = "multi_thread")]
async fn test_command_publish_failure_with_a_refused_revert_keeps_the_record() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    harness.unique_head();
    let before = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let command = spawn_command(&harness, PublishFailure::BeforeHead(1));
    let checkout = answer_checkout(&mut jjfsd).await;
    let ToJjfsd::CheckoutRequest(revert) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    jjfsd
        .send(FromJjfsd::Error(v1alpha::ControlError {
            request_id: revert.request_id,
            code: v1alpha::ControlErrorCode::Dirty.into(),
            message: "dirty".to_owned(),
        }))
        .await;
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
/// have done. The kind survives in the state file.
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
        writes: None,
        transaction_id: None,
    };
    let snapshot = super::dropped_message(&pending(PendingKind::Snapshot)).unwrap();
    assert!(snapshot.contains("before it restarted"), "{snapshot}");
    let command = super::dropped_message(&pending(PendingKind::Command)).unwrap();
    assert!(
        command.contains("the command failed and changed nothing"),
        "{command}"
    );
    assert!(!command.contains("restarted"), "{command}");

    record_pending(&harness, pending(PendingKind::Command));
    let workspace = harness.load_backing_workspace();
    let wc = workspace
        .working_copy()
        .downcast_ref::<crate::vfs::working_copy::VfsWorkingCopy>()
        .unwrap();
    assert_eq!(wc.pending().unwrap().kind, PendingKind::Command);

    // So do a snapshot's writes and a command's transaction.
    let empty = harness.repo().store().empty_merged_tree();
    record_pending(
        &harness,
        Pending {
            writes: Some(crate::vfs::working_copy::Writes {
                commit_id: harness.wc_commit().id().clone(),
                operation_id: harness.repo().op_id().clone(),
                from: empty.clone(),
                to: tree.clone(),
            }),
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
    assert_eq!(pending.transaction_id.as_deref(), Some("t-1"));
    let writes = pending.writes.as_ref().unwrap();
    assert_eq!(writes.commit_id, *harness.wc_commit().id());
    assert_eq!(writes.operation_id, *harness.repo().op_id());
    assert_eq!(writes.from.tree_ids(), empty.tree_ids());
    assert_eq!(writes.to.tree_ids(), tree.tree_ids());
}

/// The whole sequence: a command's publish fails after the checkout, a
/// write lands in the mount after `CheckoutDone`, so jjfsd refuses the
/// checkout back, and the next snapshot's publish of the command's
/// operation fails again; then the store recovers. jjfsd serves the
/// command's tree plus the write; the working copy records the command's
/// tree as the write's base. The snapshot succeeds and records only the
/// write in `@`, which keeps its files (the command didn't take effect),
/// and later snapshots work.
#[tokio::test(flavor = "multi_thread")]
async fn test_refused_revert_and_a_second_publish_failure_dont_wedge_the_mount() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    harness.unique_head();
    let before = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let command = spawn_command(&harness, PublishFailure::BeforeHead(2));
    let checkout = answer_checkout(&mut jjfsd).await;
    let ToJjfsd::CheckoutRequest(revert) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    jjfsd
        .send(FromJjfsd::Error(v1alpha::ControlError {
            request_id: revert.request_id,
            code: v1alpha::ControlErrorCode::Dirty.into(),
            message: "dirty".to_owned(),
        }))
        .await;
    let CommandOutcome { failed, .. } = command.await.unwrap();
    assert_eq!(failed, Some(super::FailedPublish::Unsettled));
    assert_eq!(pending_root(&harness), Some(checkout.root_tree_id.clone()));

    // The write, on the command's tree. The snapshot's publish of the
    // command's operation fails again.
    let entry = written(&mut jjfsd, "c", b"c\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 5, vec![entry]).await;
    let retire = answer_checkout(&mut jjfsd).await;
    assert_eq!(retire.keep_entries_after_gen, Some(5));
    let repo = snapshot.await.unwrap();
    assert_eq!(repo.operation().parent_ids(), [before]);
    assert_eq!(
        repo.operation().metadata().description,
        "snapshot working copy"
    );
    // `@` keeps `a`, which the command's tree doesn't have, and gets the
    // write.
    assert_eq!(harness.wc_files(), ["a", "c"]);
    assert_eq!(retire.root_tree_id, root_of(&harness.wc_commit().tree()));
    assert_eq!(pending_root(&harness), None);
    until_recorded_at_head(&harness).await;

    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 6, vec![]).await;
    assert_eq!(snapshot.await.unwrap().op_id(), repo.op_id());
    jjfsd.expect_no_request().await;
}

/// As above, without writes: the command's publish fails twice, and the
/// snapshot that settles it brings the mount back to `@`, which is as it
/// was. Nothing is recorded.
#[tokio::test(flavor = "multi_thread")]
async fn test_refused_revert_and_a_second_publish_failure_without_writes_follow_at() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    harness.unique_head();
    let before = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let old_root = jjfsd.root.clone();
    let command = spawn_command(&harness, PublishFailure::BeforeHead(2));
    answer_checkout(&mut jjfsd).await;
    let ToJjfsd::CheckoutRequest(revert) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    jjfsd
        .send(FromJjfsd::Error(v1alpha::ControlError {
            request_id: revert.request_id,
            code: v1alpha::ControlErrorCode::Dirty.into(),
            message: "dirty".to_owned(),
        }))
        .await;
    let CommandOutcome { failed, .. } = command.await.unwrap();
    assert_eq!(failed, Some(super::FailedPublish::Unsettled));

    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 5, vec![]).await;
    let follow = answer_checkout(&mut jjfsd).await;
    assert_eq!(follow.root_tree_id, old_root);
    assert_eq!(follow.keep_entries_after_gen, Some(5));
    assert_eq!(snapshot.await.unwrap().op_id(), &before);
    assert_eq!(harness.repo().op_id(), &before);
    assert_eq!(harness.wc_files(), ["a"]);
    assert_eq!(pending_root(&harness), None);
    until_recorded_at_head(&harness).await;

    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 6, vec![]).await;
    assert_eq!(snapshot.await.unwrap().op_id(), &before);
    jjfsd.expect_no_request().await;
}

/// Another mount moved `@` to an unrelated commit while this one wrote `b`:
/// the snapshot puts `b` into the old change and checks the new `@` out on
/// jjfsd, which retires `b` there. Its publish fails, and so does the retry
/// at the next snapshot. `b` exists then only in the unpublished operation,
/// so the working copy must keep it until it is recorded: the next snapshot
/// puts `b` into the old change, which keeps `a` and doesn't take `@`'s
/// files.
#[tokio::test(flavor = "multi_thread")]
async fn test_writes_into_a_left_change_survive_two_publish_failures() {
    let harness = Harness::new().await;
    let old = harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    harness.unique_head();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let other = edit_elsewhere(&harness);
    let head = harness.repo().op_id().clone();
    crate::publish::fail_head_updates(head.clone(), 2);
    let entry = written(&mut jjfsd, "b", b"b\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 2, vec![entry]).await;
    let checkout = answer_checkout(&mut jjfsd).await;
    assert_eq!(checkout.root_tree_id, root_of(&other.tree()));
    snapshot.await.unwrap_err();
    assert_eq!(harness.repo().op_id(), &head, "not published");

    // The retry fails too, and the working copy records what jjfsd serves;
    // the snapshot goes on to record what the mount holds.
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 3, vec![]).await;
    let retire = answer_checkout(&mut jjfsd).await;
    snapshot.await.unwrap();
    let [written_to] = &visible_of_change(&harness, &old)[..] else {
        panic!("the old change isn't visible once");
    };
    let written_to = harness.repo().store().get_commit(written_to).unwrap();
    assert_eq!(files_of(&written_to), ["a", "b"], "the write is kept");
    assert_eq!(harness.wc_commit().id(), other.id(), "@ is unchanged");
    assert_eq!(retire.root_tree_id, root_of(&other.tree()));
    until_recorded_at_head(&harness).await;
}

/// A command's publish fails after its checkout, and jjfsd refuses the
/// checkout back. Then another workspace moves `@` to an unrelated commit,
/// and the mount writes `c` on the command's tree. The next snapshot's
/// publish of the command's operation fails again, so the working copy
/// records the command's tree as the base of the mount's writes. `c`
/// belongs to the current `@` (the mount follows `@`): it is merged into
/// it, not into the change the command started from.
#[tokio::test(flavor = "multi_thread")]
async fn test_writes_on_a_failed_commands_tree_go_into_the_current_at() {
    let harness = Harness::new().await;
    let old = harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    harness.unique_head();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let command = spawn_command(&harness, PublishFailure::BeforeHead(2));
    answer_checkout(&mut jjfsd).await;
    refuse_as_dirty(&mut jjfsd).await;
    let CommandOutcome { failed, .. } = command.await.unwrap();
    assert_eq!(failed, Some(super::FailedPublish::Unsettled));

    let other = edit_elsewhere(&harness);
    let entry = written(&mut jjfsd, "c", b"c\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 3, vec![entry]).await;
    let retire = answer_checkout(&mut jjfsd).await;
    snapshot.await.unwrap();
    assert_eq!(harness.wc_commit().change_id(), other.change_id());
    assert_eq!(harness.wc_files(), ["c", "o"], "@ gets the write");
    assert_eq!(retire.root_tree_id, root_of(&harness.wc_commit().tree()));
    let [left] = &visible_of_change(&harness, &old)[..] else {
        panic!("the old change isn't visible once");
    };
    let left = harness.repo().store().get_commit(left).unwrap();
    assert_eq!(files_of(&left), ["a"], "the old change is untouched");
    until_recorded_at_head(&harness).await;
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
            writes: None,
            transaction_id: Some("t1".to_owned()),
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

/// The working copy keeps writes a snapshot couldn't publish, and jjfsd
/// reports no writes on a root that is neither the recorded tree nor `@`'s:
/// with nothing to lose, the snapshot brings the view to `@`, as without
/// kept writes, and keeps them; the next snapshot records them in `@`.
#[tokio::test(flavor = "multi_thread")]
async fn test_kept_writes_dont_stop_a_follow_from_an_unknown_base() {
    let harness = Harness::new().await;
    let old = harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    harness.unique_head();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let store = harness.repo().store().clone();
    // Kept as a settle whose publish failed keeps them: in jj-daemon's
    // working copy, through a mutation.
    let writes = crate::vfs::working_copy::Writes {
        commit_id: old.id().clone(),
        operation_id: harness.repo().op_id().clone(),
        from: old.tree(),
        to: crate::vfs::testutil::write_tree(
            &store,
            &[("a", Content::File(b"a\n")), ("b", Content::File(b"b\n"))],
        ),
    };
    {
        let cached = harness.cache_entry();
        let mut workspace = harness.daemon().workspaces.lock(&cached).unwrap();
        let mut locked = workspace.start_working_copy_mutation().block_on().unwrap();
        let operation_id = locked.locked_wc().old_operation_id().clone();
        super::vfs_locked(&mut locked).set_unrecorded(Some(writes));
        locked.finish(operation_id).block_on().unwrap();
    }
    let unknown = crate::vfs::testutil::write_tree(&store, &[("z", Content::File(b"z\n"))]);
    jjfsd.root = root_of(&unknown);
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 2, vec![]).await;
    let follow = answer_checkout(&mut jjfsd).await;
    snapshot.await.unwrap();
    assert_eq!(follow.root_tree_id, root_of(&old.tree()));
    assert_eq!(follow.keep_entries_after_gen, Some(2));

    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 3, vec![]).await;
    answer_checkout(&mut jjfsd).await;
    snapshot.await.unwrap();
    assert_eq!(
        harness.wc_files(),
        ["a", "b"],
        "the kept writes are recorded"
    );
    until_recorded_at_head(&harness).await;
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

/// jjfsd takes a snapshot, then crashes before it answers the checkout, and
/// a fresh jjfsd, which holds no writes, attaches again serving the
/// snapshot's tree (`applied`) or the tree before it. Either way the
/// snapshot's writes are published (on the snapshot's tree, its operation
/// itself; on the old one, in the snapshot after the attach, which
/// supersedes it), and the mount ends on its tree: the writes are not
/// stranded in an operation nobody publishes.
async fn stranded_snapshot_is_published_after_restart(applied: bool) {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let old_root = jjfsd.root.clone();
    let (snapshot, request) = snapshot_until_checkout(&harness, &mut jjfsd).await;
    // jjfsd exits without answering.
    drop(jjfsd);
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, "VFS_CHECKOUT_UNCERTAIN", "{err:?}");
    let stranded = pending_operation(&harness).expect("the snapshot's operation is pending");
    assert!(!super::is_published(
        &harness.repo().loader().clone(),
        &stranded
    ));

    // A fresh jjfsd: its gen counter starts over, and it holds no writes.
    let root = if applied {
        request.root_tree_id.clone()
    } else {
        old_root
    };
    let mut jjfsd = ScriptedJjfsd::try_attach_at(&harness, root)
        .await
        .expect("the attach was refused");
    if !applied {
        // The reconcile: a snapshot of nothing, then a checkout of `@`.
        answer_snapshot(&mut jjfsd, 1, vec![]).await;
        let checkout = answer_checkout(&mut jjfsd).await;
        assert_eq!(checkout.keep_entries_after_gen, Some(1));
    }
    until_recorded_at_head(&harness).await;
    if applied {
        assert!(super::is_published(
            &harness.repo().loader().clone(),
            &stranded
        ));
    }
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

#[tokio::test(flavor = "multi_thread")]
async fn test_stranded_snapshot_is_published_after_restart_on_its_tree() {
    stranded_snapshot_is_published_after_restart(true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_stranded_snapshot_is_published_after_restart_on_the_old_tree() {
    stranded_snapshot_is_published_after_restart(false).await;
}
