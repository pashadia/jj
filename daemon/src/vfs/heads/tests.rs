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

//! The head watcher, with a controllable clock.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use jj_lib::object_id::ObjectId as _;
use jj_lib::op_store::OperationId;
use jj_lib::repo::Repo as _;
use jjfsd_proto::v1alpha;
use jjfsd_proto::v1alpha::changed_entry::Kind;
use jjfsd_proto::v1alpha::control_from_daemon::Msg as ToJjfsd;
use jjfsd_proto::v1alpha::control_from_jjfsd::Msg as FromJjfsd;
use pollster::FutureExt as _;

use super::HEAD_POLL_INTERVAL;
use super::Observed;
use super::should_reconcile;
use crate::vfs::testutil::Content;
use crate::vfs::testutil::Harness;
use crate::vfs::testutil::ManualClock;
use crate::vfs::testutil::ScriptedJjfsd;
use crate::vfs::testutil::changed;
use crate::vfs::testutil::settle;
use crate::vfs::testutil::write_tree;

/// A harness whose head watcher polls on a manual clock.
async fn watched_harness() -> (Harness, Arc<ManualClock>) {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    harness
        .daemon()
        .vfs
        .heads
        .set(super::HeadPoll::Every(HEAD_POLL_INTERVAL));
    (harness, clock)
}

/// Answers a snapshot request with `entries`, and the checkout that follows
/// if `checkout`; returns that checkout.
async fn answer(
    jjfsd: &mut ScriptedJjfsd,
    entries: Vec<v1alpha::ChangedEntry>,
    checkout: bool,
) -> Option<v1alpha::CheckoutRequest> {
    let ToJjfsd::SnapshotRequest(request) = jjfsd.next_request().await else {
        panic!("expected a snapshot request");
    };
    jjfsd
        .send(FromJjfsd::SnapshotResult(v1alpha::SnapshotResult {
            request_id: request.request_id,
            snapshot_gen: 1,
            entries,
            base_root_tree_id: jjfsd.root.clone(),
        }))
        .await;
    if !checkout {
        return None;
    }
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    jjfsd.root = request.root_tree_id.clone();
    jjfsd
        .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
            request_id: request.request_id,
        }))
        .await;
    Some(request)
}

/// Advances the clock by one poll interval at a time, `polls` times,
/// checking that jj-daemon asks jjfsd for nothing.
async fn expect_quiet(clock: &ManualClock, jjfsd: &mut ScriptedJjfsd, polls: usize) {
    for _ in 0..polls {
        clock.advance(HEAD_POLL_INTERVAL);
        jjfsd.expect_no_request().await;
    }
}

/// Waits until `done`, for at most 60 s.
async fn wait_until(mut done: impl FnMut() -> bool) {
    for _ in 0..1200 {
        if done() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(done(), "timed out");
}

/// Advances the clock by one poll interval at a time until `done`, for at
/// most 60 s: a watcher that hasn't started waiting yet when the clock
/// moves waits from the new time, so one step may not be enough.
async fn advance_until(clock: &ManualClock, mut done: impl FnMut() -> bool) {
    for _ in 0..1200 {
        if done() {
            return;
        }
        clock.advance(HEAD_POLL_INTERVAL);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(done(), "timed out");
}

fn root_of(tree: &jj_lib::merged_tree::MergedTree) -> Vec<u8> {
    crate::vfs::flatten::flatten(tree)
        .block_on()
        .unwrap()
        .to_bytes()
}

/// Another machine moves `@` (here: a published operation behind jjfsd's
/// back); the idle mount gets `@`'s tree at the next poll, without a
/// command or a `WorkspaceDirty`, and then nothing more happens.
#[tokio::test(flavor = "multi_thread")]
async fn test_idle_mount_follows_another_machine() {
    let (harness, clock) = watched_harness().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let store = harness.repo().store().clone();
    let moved = write_tree(
        &store,
        &[("a", Content::File(b"a\n")), ("b", Content::File(b"b\n"))],
    );
    harness.set_wc_tree_behind_jjfsd(moved.clone());
    // No poll before the interval.
    jjfsd.expect_no_request().await;
    clock.advance(HEAD_POLL_INTERVAL);
    let checkout = answer(&mut jjfsd, vec![], true).await.unwrap();
    assert_eq!(checkout.root_tree_id, root_of(&moved));
    assert_eq!(checkout.keep_entries_after_gen, None, "a strict follow");
    // The working copy records the head: no loop.
    expect_quiet(&clock, &mut jjfsd, 10).await;
    let stats = harness.daemon().stats.snapshot();
    assert!(stats.head_polls >= 1, "{stats:?}");
    assert_eq!(stats.background_snapshots["follow"], 1, "{stats:?}");
}

/// An idle mount with no new operations asks jjfsd for nothing.
#[tokio::test(flavor = "multi_thread")]
async fn test_idle_mount_without_new_operations_is_quiet() {
    let (harness, clock) = watched_harness().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    expect_quiet(&clock, &mut jjfsd, 10).await;
}

/// The mount's own snapshots, a `WorkspaceDirty` one and a command's,
/// publish operations that don't wake the watcher.
#[tokio::test(flavor = "multi_thread")]
async fn test_own_snapshots_do_not_wake_the_watcher() {
    let (harness, clock) = watched_harness().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    jjfsd
        .send(FromJjfsd::WorkspaceDirty(v1alpha::WorkspaceDirty {
            workspace: Some(jjfsd.workspace.clone()),
            stopping: false,
        }))
        .await;
    settle(&harness, &clock, 1).await;
    answer(
        &mut jjfsd,
        vec![changed("a", Kind::Deleted(Default::default()))],
        true,
    )
    .await;
    wait_until(|| harness.wc_files().is_empty()).await;
    expect_quiet(&clock, &mut jjfsd, 5).await;

    // A command's snapshot.
    let file_id = jjfsd.write_file(b"c\n").await;
    let snapshot = harness.snapshot();
    answer(
        &mut jjfsd,
        vec![changed(
            "c",
            Kind::File(v1alpha::changed_entry::File {
                file_id,
                executable: false,
            }),
        )],
        true,
    )
    .await;
    snapshot.await.unwrap();
    assert_eq!(harness.wc_files(), ["c"]);
    expect_quiet(&clock, &mut jjfsd, 5).await;
}

/// The mount has writes no snapshot has seen when another machine's
/// change arrives: the watcher's snapshot merges them into the moved `@`,
/// and the mount shows both.
#[tokio::test(flavor = "multi_thread")]
async fn test_writes_merge_with_another_machines_change() {
    let (harness, clock) = watched_harness().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let store = harness.repo().store().clone();
    harness.set_wc_tree_behind_jjfsd(write_tree(
        &store,
        &[("a", Content::File(b"a\n")), ("b", Content::File(b"b\n"))],
    ));
    let file_id = jjfsd.write_file(b"c\n").await;
    clock.advance(HEAD_POLL_INTERVAL);
    let checkout = answer(
        &mut jjfsd,
        vec![changed(
            "c",
            Kind::File(v1alpha::changed_entry::File {
                file_id,
                executable: false,
            }),
        )],
        true,
    )
    .await
    .unwrap();
    // That checkout retires the write, keeping later ones on top of the
    // tree it was made on; then the mount follows `@`, strictly.
    assert_eq!(checkout.keep_entries_after_gen, Some(1));
    let ToJjfsd::CheckoutRequest(follow) = jjfsd.next_request().await else {
        panic!("expected the checkout of @");
    };
    assert_eq!(follow.keep_entries_after_gen, None);
    jjfsd.root = follow.root_tree_id.clone();
    jjfsd
        .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
            request_id: follow.request_id,
        }))
        .await;
    wait_until(|| harness.wc_files() == ["a", "b", "c"]).await;
    assert_eq!(follow.root_tree_id, root_of(&harness.wc_commit().tree()));
    expect_quiet(&clock, &mut jjfsd, 5).await;
}

/// The watcher ends when jjfsd detaches, when jjfsd attaches again (a new
/// one takes over), and when jj-daemon stops.
#[tokio::test(flavor = "multi_thread")]
async fn test_watcher_ends_with_the_session() {
    let (harness, _clock) = watched_harness().await;
    let heads = &harness.daemon().vfs.heads;
    assert_eq!(heads.running(), 0);
    let jjfsd = ScriptedJjfsd::attach(&harness).await;
    wait_until(|| heads.running() == 1).await;
    drop(jjfsd);
    wait_until(|| heads.running() == 0).await;

    let _first = ScriptedJjfsd::attach(&harness).await;
    wait_until(|| heads.running() == 1).await;
    let _second = ScriptedJjfsd::attach(&harness).await;
    // The first one's ends.
    tokio::time::sleep(Duration::from_millis(300)).await;
    wait_until(|| heads.running() == 1).await;

    harness.daemon().vfs.stopping.send_replace(true);
    wait_until(|| heads.running() == 0).await;
}

/// No watcher starts when watching is off.
#[tokio::test(flavor = "multi_thread")]
async fn test_no_watcher_when_off() {
    let harness = Harness::new().await;
    let _jjfsd = ScriptedJjfsd::attach(&harness).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(harness.daemon().vfs.heads.running(), 0);
}

/// A poll that fails (here: an unreadable working-copy state) is retried
/// with a growing delay, and the watcher goes on once it reads again.
#[tokio::test(flavor = "multi_thread")]
async fn test_failed_poll_backs_off() {
    let (harness, clock) = watched_harness().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let state = harness
        .backing
        .join(".jj")
        .join("working_copy")
        .join("vfs_state.toml");
    let good = std::fs::read_to_string(&state).unwrap();
    std::fs::write(&state, "not [ toml").unwrap();
    // Failures: after 1 s, then 2 s, then 4 s.
    expect_quiet(&clock, &mut jjfsd, 7).await;
    assert_eq!(harness.daemon().vfs.heads.running(), 1);
    std::fs::write(&state, good).unwrap();
    let store = harness.repo().store().clone();
    harness.set_wc_tree_behind_jjfsd(write_tree(&store, &[("b", Content::File(b"b\n"))]));
    // The next poll is 8 s after the last failure.
    clock.advance(Duration::from_secs(7));
    jjfsd.expect_no_request().await;
    clock.advance(Duration::from_secs(1));
    answer(&mut jjfsd, vec![], true).await;
}

/// A read of the operation heads that hangs (a server that doesn't
/// answer) holds no lock: a snapshot under the command lock, as commands
/// take it, runs meanwhile.
#[tokio::test(flavor = "multi_thread")]
async fn test_hung_head_read_does_not_block_commands() {
    let (harness, clock) = watched_harness().await;
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let hang = &harness.daemon().vfs.heads.hang;
    let _hold = hang.hold();
    advance_until(&clock, || hang.entered() == 1).await;
    jjfsd
        .send(FromJjfsd::WorkspaceDirty(v1alpha::WorkspaceDirty {
            workspace: Some(jjfsd.workspace.clone()),
            stopping: false,
        }))
        .await;
    settle(&harness, &clock, 1).await;
    answer(&mut jjfsd, vec![], false).await;
    // The command lock is free again.
    let lock = harness
        .daemon()
        .vfs
        .command_lock_of(&crate::vfs::key_of(&harness.workspace));
    wait_until(|| lock.try_lock().is_some()).await;
}

/// A read of the operation heads that hangs times out: the watcher goes on
/// without starting another read while that one hangs, and polls again
/// once it returns.
#[tokio::test(flavor = "multi_thread")]
async fn test_hung_head_read_times_out() {
    let (harness, clock) = watched_harness().await;
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let heads = &harness.daemon().vfs.heads;
    let hold = heads.hang.hold();
    advance_until(&clock, || heads.hang.entered() == 1).await;
    clock.advance(super::HEAD_POLL_TIMEOUT);
    for _ in 0..5 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        clock.advance(crate::vfs::throttle::MAX_RETRY);
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(heads.hang.entered(), 1);
    assert_eq!(heads.running(), 1);
    drop(hold);
    let store = harness.repo().store().clone();
    harness.set_wc_tree_behind_jjfsd(write_tree(&store, &[("b", Content::File(b"b\n"))]));
    advance_until(&clock, || heads.hang.entered() == 2).await;
    answer(&mut jjfsd, vec![], true).await;
}

/// A read of the operation heads hangs, and jjfsd detaches and attaches
/// again, over and over (reconnects during a store outage): the new
/// watchers never start another read while that one runs, so the hung
/// reads can't pile up in the blocking pool.
#[tokio::test(flavor = "multi_thread")]
async fn test_reattach_does_not_pile_up_hung_head_reads() {
    let (harness, clock) = watched_harness().await;
    let heads = &harness.daemon().vfs.heads;
    let hold = heads.hang.hold();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    advance_until(&clock, || heads.hang.entered() == 1).await;
    for attached in 1..=5 {
        drop(jjfsd);
        wait_until(|| heads.running() == 0).await;
        jjfsd = ScriptedJjfsd::attach(&harness).await;
        // The new watcher's first poll finds the read still running.
        advance_until(&clock, || {
            heads.hang.entered() > 1 || heads.skipped.load(Ordering::SeqCst) >= attached
        })
        .await;
        assert_eq!(heads.hang.entered(), 1);
    }
    drop(hold);
    // Once the read returns, the watcher polls again.
    let store = harness.repo().store().clone();
    harness.set_wc_tree_behind_jjfsd(write_tree(&store, &[("b", Content::File(b"b\n"))]));
    advance_until(&clock, || heads.hang.entered() == 2).await;
    answer(&mut jjfsd, vec![], true).await;
}

/// jj-daemon stops while a read of the operation heads hangs: the watcher
/// ends without waiting for it.
#[tokio::test(flavor = "multi_thread")]
async fn test_watcher_stops_while_a_head_read_hangs() {
    let (harness, clock) = watched_harness().await;
    let _jjfsd = ScriptedJjfsd::attach(&harness).await;
    let heads = &harness.daemon().vfs.heads;
    let _hold = heads.hang.hold();
    advance_until(&clock, || heads.hang.entered() == 1).await;
    harness.daemon().vfs.stopping.send_replace(true);
    wait_until(|| heads.running() == 0).await;
}

/// `HeadPoll::Auto` polls a local repository every second, and any other
/// operation-heads store (which may be a server) every 5 s.
#[test]
fn test_default_interval() {
    use jj_lib::simple_op_heads_store::SimpleOpHeadsStore;
    assert_eq!(
        super::default_interval(SimpleOpHeadsStore::NAME),
        Duration::from_secs(1)
    );
    assert_eq!(
        super::default_interval("cc_op_heads_store"),
        Duration::from_secs(5)
    );
}

fn op(byte: u8) -> OperationId {
    OperationId::new(vec![byte; 64])
}

/// The watcher acts when the heads are not just R's operation, once per
/// set of heads.
#[test]
fn test_should_reconcile() {
    let at = |heads: &[u8], recorded: u8| Observed {
        heads: heads.iter().copied().map(op).collect(),
        recorded: op(recorded),
    };
    assert!(!should_reconcile(&at(&[1], 1), None));
    assert!(should_reconcile(&at(&[2], 1), None));
    assert!(should_reconcile(&at(&[1, 2], 1), None));
    assert!(!should_reconcile(&at(&[2], 1), Some(&[op(2)])));
    assert!(should_reconcile(&at(&[3], 1), Some(&[op(2)])));
    assert!(!should_reconcile(&at(&[1, 2], 3), Some(&[op(1), op(2)])));
    // A publish caught half done, then completed: no new operation.
    assert!(!should_reconcile(&at(&[2], 1), Some(&[op(1), op(2)])));
    assert!(should_reconcile(&at(&[2, 3], 1), Some(&[op(1), op(2)])));
}

/// A poll catches another machine's publish half done: the simple
/// operation-heads store writes the new head before it removes the old one,
/// so the poll sees both. The next poll, while the follow that the first
/// one woke still waits for jjfsd (so R is still the old operation), sees
/// only the new head. That is no new operation: it doesn't wake the
/// snapshot task again.
#[tokio::test(flavor = "multi_thread")]
async fn test_heads_settling_during_a_follow_do_not_wake_again() {
    let (harness, clock) = watched_harness().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let old_head = harness.repo().op_id().clone();
    let store = harness.repo().store().clone();
    let moved = write_tree(
        &store,
        &[("a", Content::File(b"a\n")), ("b", Content::File(b"b\n"))],
    );
    harness.set_wc_tree_behind_jjfsd(moved.clone());
    // Mid-publish: the new head is written, the old one not removed yet.
    let old_head_file = harness
        .backing
        .join(".jj/repo/op_heads/heads")
        .join(old_head.hex());
    std::fs::write(&old_head_file, "").unwrap();
    clock.advance(HEAD_POLL_INTERVAL);
    // The follow asks for a snapshot; jjfsd doesn't answer yet.
    let ToJjfsd::SnapshotRequest(request) = jjfsd.next_request().await else {
        panic!("expected a snapshot request");
    };
    // The publish completes.
    std::fs::remove_file(&old_head_file).unwrap();
    // At least one whole poll while the follow waits: heads [new], R old.
    let heads = &harness.daemon().vfs.heads;
    let entered = heads.hang.entered();
    advance_until(&clock, || heads.hang.entered() >= entered + 2).await;
    jjfsd
        .send(FromJjfsd::SnapshotResult(v1alpha::SnapshotResult {
            request_id: request.request_id,
            snapshot_gen: 1,
            entries: vec![],
            base_root_tree_id: jjfsd.root.clone(),
        }))
        .await;
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    assert_eq!(request.root_tree_id, root_of(&moved));
    jjfsd.root = request.root_tree_id.clone();
    jjfsd
        .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
            request_id: request.request_id,
        }))
        .await;
    // One follow, one snapshot: nothing more.
    expect_quiet(&clock, &mut jjfsd, 10).await;
    assert_eq!(heads.woke.load(Ordering::SeqCst), 1, "one wake");
}

/// A command in the mount publishes an operation that keeps `@`'s tree
/// (say, `jj describe`), and a poll reads the heads before the command
/// moves R to it: R moves only when the working copy finishes, after the
/// publish. The snapshot that the poll wakes waits for the command lock; by
/// then the command has brought the working copy to the head, so it asks
/// jjfsd for nothing.
#[tokio::test(flavor = "multi_thread")]
async fn test_follow_woken_during_a_command_asks_nothing_after_it() {
    let (harness, clock) = watched_harness().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    // The command holds the command lock from start to end.
    let lock = harness
        .daemon()
        .vfs
        .command_lock_of(&crate::vfs::key_of(&harness.workspace));
    let (locked_tx, locked_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let command = std::thread::spawn(move || {
        let _command = crate::vfs::lock_command(&lock);
        locked_tx.send(()).unwrap();
        release_rx.recv().ok();
    });
    locked_rx.await.unwrap();
    // It publishes its operation...
    let described = harness.set_wc_tree_behind_jjfsd(harness.wc_commit().tree());
    // ... and a whole poll runs before the working copy records it.
    let heads = &harness.daemon().vfs.heads;
    let entered = heads.hang.entered();
    advance_until(&clock, || heads.hang.entered() >= entered + 2).await;
    assert_eq!(
        heads.woke.load(Ordering::SeqCst),
        1,
        "the poll woke the task"
    );
    jjfsd.expect_no_request().await;
    // The working copy finishes at the operation, as the command's does.
    let mut workspace = harness.load_backing_workspace();
    let mut locked = workspace.start_working_copy_mutation().block_on().unwrap();
    crate::vfs::flow::vfs_locked(&mut locked).set_commit_id(Some(described.id().clone()));
    locked
        .finish(harness.repo().op_id().clone())
        .block_on()
        .unwrap();
    release_tx.send(()).unwrap();
    command.join().unwrap();
    // The woken snapshot finds the working copy at the head, and leaves the
    // decision to the watcher's next poll.
    let key = crate::vfs::key_of(&harness.workspace);
    wait_until(|| harness.daemon().vfs.take_follow_skipped(&key)).await;
    expect_quiet(&clock, &mut jjfsd, 10).await;
    assert_eq!(heads.woke.load(Ordering::SeqCst), 1, "one wake");
    let snapshots = harness.daemon().stats.snapshot().background_snapshots;
    assert_eq!(snapshots["follow_settled"], 1, "{snapshots:?}");
    assert_eq!(snapshots["follow"], 0, "{snapshots:?}");
}

/// Sends jjfsd's `WorkspaceDirty`.
async fn dirty(jjfsd: &ScriptedJjfsd) {
    jjfsd
        .send(FromJjfsd::WorkspaceDirty(v1alpha::WorkspaceDirty {
            workspace: Some(jjfsd.workspace.clone()),
            stopping: false,
        }))
        .await;
}

/// The mount snapshotted less than 2 s ago when another machine's change
/// arrives: the watcher's follow doesn't wait for the throttle's 2 s mark,
/// and nothing more happens after it.
#[tokio::test(flavor = "multi_thread")]
async fn test_follow_does_not_wait_for_the_snapshot_interval() {
    let (harness, clock) = watched_harness().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    // A snapshot sets the throttle's mark.
    dirty(&jjfsd).await;
    settle(&harness, &clock, 1).await;
    answer(&mut jjfsd, vec![], false).await;
    // Let it finish before another machine moves `@`.
    jjfsd.expect_no_request().await;
    let store = harness.repo().store().clone();
    let moved = write_tree(
        &store,
        &[("a", Content::File(b"a\n")), ("b", Content::File(b"b\n"))],
    );
    harness.set_wc_tree_behind_jjfsd(moved.clone());
    // The next poll comes before the 2 s mark, and follows at once.
    clock.advance(HEAD_POLL_INTERVAL);
    assert!(HEAD_POLL_INTERVAL < crate::vfs::throttle::SNAPSHOT_INTERVAL);
    let checkout = answer(&mut jjfsd, vec![], true).await.unwrap();
    assert_eq!(checkout.root_tree_id, root_of(&moved));
    expect_quiet(&clock, &mut jjfsd, 10).await;
}

/// A follow while a `WorkspaceDirty` waits for the 2 s mark snapshots at
/// once, and that one snapshot covers the report too.
#[tokio::test(flavor = "multi_thread")]
async fn test_follow_cuts_a_dirty_wait_short() {
    let (harness, clock) = watched_harness().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    dirty(&jjfsd).await;
    settle(&harness, &clock, 1).await;
    answer(&mut jjfsd, vec![], false).await;
    // A report within 2 s waits.
    dirty(&jjfsd).await;
    harness.daemon().vfs.throttle.settles_started(2).await;
    jjfsd.expect_no_request().await;
    let store = harness.repo().store().clone();
    harness.set_wc_tree_behind_jjfsd(write_tree(&store, &[("b", Content::File(b"b\n"))]));
    clock.advance(HEAD_POLL_INTERVAL);
    answer(&mut jjfsd, vec![], true).await;
    // One snapshot for both.
    expect_quiet(&clock, &mut jjfsd, 10).await;
}

/// jjfsd's `WorkspaceDirty` right after a follow still waits for the 2 s
/// mark.
#[tokio::test(flavor = "multi_thread")]
async fn test_dirty_after_a_follow_still_waits_for_the_interval() {
    let (harness, clock) = watched_harness().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let store = harness.repo().store().clone();
    harness.set_wc_tree_behind_jjfsd(write_tree(
        &store,
        &[("a", Content::File(b"a\n")), ("b", Content::File(b"b\n"))],
    ));
    clock.advance(HEAD_POLL_INTERVAL);
    answer(&mut jjfsd, vec![], true).await;
    wait_until(|| harness.wc_files() == ["a", "b"]).await;
    dirty(&jjfsd).await;
    harness.daemon().vfs.throttle.settles_started(1).await;
    jjfsd.expect_no_request().await;
    clock.advance(Duration::from_millis(1900));
    jjfsd.expect_no_request().await;
    clock.advance(Duration::from_millis(100));
    answer(&mut jjfsd, vec![], false).await;
    expect_quiet(&clock, &mut jjfsd, 10).await;
}

/// The watcher's follow is refused (jjfsd answers `DIRTY` for a write that
/// never shows up in a snapshot, say one it undid). The watcher tries
/// again at the next poll, rather than leaving the mount behind `@` for as
/// long as the operation heads don't change.
#[tokio::test(flavor = "multi_thread")]
async fn test_skipped_follow_is_tried_again_at_the_next_poll() {
    let (harness, clock) = watched_harness().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let store = harness.repo().store().clone();
    let moved = write_tree(
        &store,
        &[("a", Content::File(b"a\n")), ("b", Content::File(b"b\n"))],
    );
    harness.set_wc_tree_behind_jjfsd(moved.clone());
    clock.advance(HEAD_POLL_INTERVAL);
    answer(&mut jjfsd, vec![], false).await;
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    jjfsd
        .send(FromJjfsd::Error(v1alpha::ControlError {
            request_id: request.request_id,
            code: v1alpha::ControlErrorCode::Dirty.into(),
            message: "dirty entries".to_owned(),
        }))
        .await;

    // The next poll follows again, and this time jjfsd applies it.
    jjfsd.expect_no_request().await;
    clock.advance(HEAD_POLL_INTERVAL);
    let checkout = answer(&mut jjfsd, vec![], true).await.unwrap();
    assert_eq!(checkout.root_tree_id, root_of(&moved));
    expect_quiet(&clock, &mut jjfsd, 10).await;
}
