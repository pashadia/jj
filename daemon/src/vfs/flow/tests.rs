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

/// A snapshot of another tree than the working copy's is refused.
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_refuses_another_base() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let before = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let file = jjfsd.write_file(b"b\n").await;
    jjfsd.root = harness.repo().store().empty_tree_id().to_bytes();
    let snapshot = harness.snapshot();
    answer_snapshot(
        &mut jjfsd,
        1,
        vec![changed(
            "b",
            Kind::File(v1alpha::changed_entry::File {
                file_id: file,
                executable: false,
            }),
        )],
    )
    .await;
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, "VFS_BASE_MISMATCH", "{err:?}");
    assert_eq!(harness.repo().op_id(), &before);
    jjfsd.expect_no_request().await;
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

/// The checkout wasn't applied: jjfsd attaches again with the old tree, and
/// the snapshot is dropped, to be taken again.
#[tokio::test(flavor = "multi_thread")]
async fn test_reattach_with_the_old_root_drops_the_pending_checkout() {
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
    assert_eq!(pending_root(&harness), None);
    assert!(wc_value(&harness, "a").is_some());
    // The change is snapshotted again.
    let (snapshot, _request) = snapshot_until_checkout(&harness, &mut jjfsd).await;
    jjfsd.root = _request.root_tree_id.clone();
    jjfsd
        .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
            request_id: _request.request_id,
        }))
        .await;
    snapshot.await.unwrap();
    assert_eq!(wc_value(&harness, "a"), None);
}

/// A re-attach with a tree jj-daemon doesn't expect is refused.
#[tokio::test(flavor = "multi_thread")]
async fn test_reattach_with_an_unknown_root_is_refused() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let (snapshot, _request) = snapshot_until_checkout(&harness, &mut jjfsd).await;
    drop(jjfsd);
    snapshot.await.unwrap_err();
    let store = harness.repo().store().clone();
    let other = crate::vfs::testutil::write_tree(&store, &[("x", Content::File(b"x\n"))]);
    let other = other.tree_ids().as_resolved().unwrap().to_bytes();
    let status = ScriptedJjfsd::try_attach_at(&harness, other)
        .await
        .err()
        .expect("the attach was accepted");
    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    assert!(status.message().contains("Restart jjfsd"), "{status:?}");
}

/// A snapshot of another base is reported even without changes.
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_without_changes_checks_the_base() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    jjfsd.root = harness.repo().store().empty_tree_id().to_bytes();
    let snapshot = harness.snapshot();
    answer_snapshot(&mut jjfsd, 1, vec![]).await;
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, "VFS_BASE_MISMATCH", "{err:?}");
    assert!(err.message.contains("Restart jjfsd"), "{err:?}");
}

/// A stale working copy (`@` moved behind jjfsd's back) is reported with
/// how to recover: restarting jjfsd, which then serves `@`.
#[tokio::test(flavor = "multi_thread")]
async fn test_restarting_jjfsd_recovers_a_stale_working_copy() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let store = harness.repo().store().clone();
    harness.set_wc_tree_behind_jjfsd(crate::vfs::testutil::write_tree(
        &store,
        &[("b", Content::File(b"b\n"))],
    ));
    let snapshot = harness.snapshot();
    answer_snapshot(
        &mut jjfsd,
        1,
        vec![changed("a", Kind::Deleted(Default::default()))],
    )
    .await;
    let err = snapshot.await.unwrap_err();
    assert_eq!(err.reason, "VFS_STALE", "{err:?}");
    assert!(err.message.contains("Restart jjfsd"), "{err:?}");
    drop(jjfsd);

    // A restarted jjfsd serves what ListWorkspaces gives: `@`.
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let file = jjfsd.write_file(b"c\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(
        &mut jjfsd,
        1,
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

/// A command's strict checkout whose answer is lost: the command's
/// operation is left unpublished and its result is uncertain (the publish
/// started); the re-attach with the new tree publishes it.
#[tokio::test(flavor = "multi_thread")]
async fn test_command_checkout_answer_lost_is_published_on_reattach() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let before = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let daemon = harness.daemon().clone();
    let workspace_ref = harness.workspace.clone();
    let command = tokio::task::spawn_blocking(move || {
        let entry = crate::vfs::registry_entry(&daemon, &workspace_ref).unwrap();
        let invocation = crate::vfs::background_invocation(&daemon, &entry).unwrap();
        let cached = daemon.workspaces.get(&invocation).unwrap();
        let workspace = daemon.workspaces.lock(&cached).unwrap();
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
            &workspace,
            &invocation,
            |operation| {
                super::check_out_before_publish(&daemon, &workspace, &invocation, true, operation)
            },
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
