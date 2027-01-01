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

//! Snapshots on `WorkspaceDirty`, with a controllable clock.

use std::time::Duration;

use jj_lib::repo::Repo as _;
use jjfsd_proto::v1alpha;
use jjfsd_proto::v1alpha::changed_entry::Kind;
use jjfsd_proto::v1alpha::control_from_daemon::Msg as ToJjfsd;
use jjfsd_proto::v1alpha::control_from_jjfsd::Msg as FromJjfsd;

use crate::vfs::flow::Cause;
use crate::vfs::testutil::Content;
use crate::vfs::testutil::FileReadFaults;
use crate::vfs::testutil::Harness;
use crate::vfs::testutil::ManualClock;
use crate::vfs::testutil::ScriptedJjfsd;
use crate::vfs::testutil::changed;
use crate::vfs::testutil::settle;

async fn dirty(jjfsd: &ScriptedJjfsd) {
    jjfsd
        .send(FromJjfsd::WorkspaceDirty(v1alpha::WorkspaceDirty {
            workspace: Some(jjfsd.workspace.clone()),
            stopping: false,
        }))
        .await;
}

/// jjfsd's report that it is stopping.
async fn dirty_stopping(jjfsd: &ScriptedJjfsd) {
    jjfsd
        .send(FromJjfsd::WorkspaceDirty(v1alpha::WorkspaceDirty {
            workspace: Some(jjfsd.workspace.clone()),
            stopping: true,
        }))
        .await;
}

/// Answers a snapshot request with `entries`, and the checkout that follows
/// if there are any.
async fn answer(jjfsd: &mut ScriptedJjfsd, entries: Vec<v1alpha::ChangedEntry>) {
    let ToJjfsd::SnapshotRequest(request) = jjfsd.next_request().await else {
        panic!("expected a snapshot request");
    };
    let any = !entries.is_empty();
    jjfsd
        .send(FromJjfsd::SnapshotResult(v1alpha::SnapshotResult {
            request_id: request.request_id,
            snapshot_gen: 1,
            entries,
            base_root_tree_id: jjfsd.root.clone(),
        }))
        .await;
    if any {
        let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
            panic!("expected a checkout request");
        };
        jjfsd.root = request.root_tree_id.clone();
        jjfsd
            .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
                request_id: request.request_id,
            }))
            .await;
    }
}

/// Checks that no snapshot is pending after the last one: moves the clock
/// past the 2 s mark and the settle delay twice, so that a report the task
/// takes late is covered too.
async fn expect_no_pending_snapshot(clock: &ManualClock, jjfsd: &mut ScriptedJjfsd) {
    for _ in 0..2 {
        clock.advance(Duration::from_millis(2500));
        jjfsd.expect_no_request().await;
    }
}

/// Waits until the last operation is a snapshot.
async fn snapshot_published(harness: &Harness) {
    for _ in 0..200 {
        if harness.repo().operation().metadata().description == "snapshot working copy" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        harness.repo().operation().metadata().description,
        "snapshot working copy"
    );
}

/// The first `WorkspaceDirty` snapshots after the settle delay, and its
/// changes become a commit.
#[tokio::test(flavor = "multi_thread")]
async fn test_dirty_snapshot_records_the_changes() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    dirty(&jjfsd).await;
    settle(&harness, &clock, 1).await;
    answer(
        &mut jjfsd,
        vec![changed("a", Kind::Deleted(Default::default()))],
    )
    .await;
    // The snapshot is published after the checkout; wait for it.
    snapshot_published(&harness).await;
    assert_eq!(harness.wc_files(), Vec::<String>::new());
}

/// A `WorkspaceDirty` snapshots 0.5 s after the task takes it, not before.
#[tokio::test(flavor = "multi_thread")]
async fn test_dirty_waits_for_the_settle_delay() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    dirty(&jjfsd).await;
    harness.daemon().vfs.throttle.settles_started(1).await;
    jjfsd.expect_no_request().await;
    clock.advance(Duration::from_millis(499));
    jjfsd.expect_no_request().await;
    clock.advance(Duration::from_millis(1));
    answer(&mut jjfsd, vec![]).await;
}

/// The task holds no lock during the settle delay: a command that arrives
/// meanwhile snapshots with the clock still. The task's report still makes
/// one snapshot, at the 2 s mark after the command's snapshot started, and
/// that snapshot records what jjfsd holds then.
#[tokio::test(flavor = "multi_thread")]
async fn test_command_during_the_settle_snapshots_itself() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    dirty(&jjfsd).await;
    harness.daemon().vfs.throttle.settles_started(1).await;
    clock.advance(Duration::from_millis(100));
    let command = harness.locked_snapshot();
    answer(&mut jjfsd, vec![]).await;
    jjfsd
        .race(command)
        .await
        .expect("a request before the command ended")
        .unwrap();
    clock.advance(Duration::from_millis(400));
    jjfsd.expect_no_request().await;
    clock.advance(Duration::from_millis(1599));
    jjfsd.expect_no_request().await;
    clock.advance(Duration::from_millis(1));
    answer(
        &mut jjfsd,
        vec![changed("a", Kind::Deleted(Default::default()))],
    )
    .await;
    snapshot_published(&harness).await;
    assert_eq!(harness.wc_files(), Vec::<String>::new());
    expect_no_pending_snapshot(&clock, &mut jjfsd).await;
}

/// Reports during the settle delay don't move its end.
#[tokio::test(flavor = "multi_thread")]
async fn test_repeated_reports_do_not_extend_the_settle() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let daemon = harness.daemon().clone();
    let key = crate::vfs::key_of(&harness.workspace);
    dirty(&jjfsd).await;
    daemon.vfs.throttle.settles_started(1).await;
    // The later reports reach the task before the clock moves on.
    for _ in 0..4 {
        clock.advance(Duration::from_millis(100));
        daemon.vfs.workspace_dirty(&daemon, &key);
    }
    jjfsd.expect_no_request().await;
    clock.advance(Duration::from_millis(100));
    // One snapshot for the five reports.
    answer(&mut jjfsd, vec![]).await;
    expect_no_pending_snapshot(&clock, &mut jjfsd).await;
}

/// A report taken shortly before the 2 s mark still waits for the settle
/// delay.
#[tokio::test(flavor = "multi_thread")]
async fn test_late_report_in_the_interval_still_settles() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let snapshot = harness.snapshot();
    answer(&mut jjfsd, vec![]).await;
    snapshot.await.unwrap();
    clock.advance(Duration::from_millis(1900));
    dirty(&jjfsd).await;
    harness.daemon().vfs.throttle.settles_started(1).await;
    clock.advance(Duration::from_millis(100));
    jjfsd.expect_no_request().await;
    clock.advance(Duration::from_millis(399));
    jjfsd.expect_no_request().await;
    clock.advance(Duration::from_millis(1));
    answer(&mut jjfsd, vec![]).await;
}

/// After a quick snapshot, the next report waits for the 2 s mark only:
/// the settle delay ends before it.
#[tokio::test(flavor = "multi_thread")]
async fn test_quick_snapshots_keep_the_interval() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    dirty(&jjfsd).await;
    settle(&harness, &clock, 1).await;
    answer(
        &mut jjfsd,
        vec![changed("a", Kind::Deleted(Default::default()))],
    )
    .await;
    dirty(&jjfsd).await;
    harness.daemon().vfs.throttle.settles_started(2).await;
    clock.advance(Duration::from_millis(1999));
    jjfsd.expect_no_request().await;
    clock.advance(Duration::from_millis(1));
    answer(&mut jjfsd, vec![]).await;
}

/// A report that arrives during a slow snapshot waits for that snapshot,
/// then for the settle delay: here 0.5 s after the snapshot ends, later
/// than the 2 s mark.
#[tokio::test(flavor = "multi_thread")]
async fn test_slow_snapshot_is_followed_after_the_settle() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    dirty(&jjfsd).await;
    settle(&harness, &clock, 1).await;
    let ToJjfsd::SnapshotRequest(slow) = jjfsd.next_request().await else {
        panic!("expected a snapshot request");
    };
    dirty(&jjfsd).await;
    clock.advance(Duration::from_millis(1800));
    jjfsd
        .send(FromJjfsd::SnapshotResult(v1alpha::SnapshotResult {
            request_id: slow.request_id,
            snapshot_gen: 1,
            entries: vec![],
            base_root_tree_id: jjfsd.root.clone(),
        }))
        .await;
    harness.daemon().vfs.throttle.settles_started(2).await;
    clock.advance(Duration::from_millis(499));
    jjfsd.expect_no_request().await;
    clock.advance(Duration::from_millis(1));
    answer(&mut jjfsd, vec![]).await;
}

/// A report that jjfsd is stopping ends the settle delay.
#[tokio::test(flavor = "multi_thread")]
async fn test_stopping_skips_the_settle() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    dirty(&jjfsd).await;
    harness.daemon().vfs.throttle.settles_started(1).await;
    jjfsd.expect_no_request().await;
    dirty_stopping(&jjfsd).await;
    answer(&mut jjfsd, vec![]).await;
}

/// A follow ends the settle delay, and a follow sent with a report while a
/// snapshot runs snapshots as soon as that one ends.
#[tokio::test(flavor = "multi_thread")]
async fn test_follow_cuts_the_settle_short() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let daemon = harness.daemon().clone();
    let key = crate::vfs::key_of(&harness.workspace);
    dirty(&jjfsd).await;
    daemon.vfs.throttle.settles_started(1).await;
    jjfsd.expect_no_request().await;
    daemon.vfs.workspace_follow(&daemon, &key);
    answer(&mut jjfsd, vec![]).await;

    clock.advance(Duration::from_secs(5));
    dirty(&jjfsd).await;
    settle(&harness, &clock, 2).await;
    let ToJjfsd::SnapshotRequest(running) = jjfsd.next_request().await else {
        panic!("expected a snapshot request");
    };
    dirty(&jjfsd).await;
    daemon.vfs.workspace_follow(&daemon, &key);
    jjfsd
        .send(FromJjfsd::SnapshotResult(v1alpha::SnapshotResult {
            request_id: running.request_id,
            snapshot_gen: 1,
            entries: vec![],
            base_root_tree_id: jjfsd.root.clone(),
        }))
        .await;
    // One snapshot for both, without waiting for the 2 s mark.
    answer(&mut jjfsd, vec![]).await;
    jjfsd.expect_no_request().await;
    expect_no_pending_snapshot(&clock, &mut jjfsd).await;
}

/// A `WorkspaceDirty` within 2 s of the last snapshot's start waits for the
/// 2 s mark; reports meanwhile make one snapshot.
#[tokio::test(flavor = "multi_thread")]
async fn test_dirty_waits_for_the_interval_and_coalesces() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    dirty(&jjfsd).await;
    settle(&harness, &clock, 1).await;
    answer(&mut jjfsd, vec![]).await;

    clock.advance(Duration::from_millis(500));
    dirty(&jjfsd).await;
    harness.daemon().vfs.throttle.settles_started(2).await;
    dirty(&jjfsd).await;
    jjfsd.expect_no_request().await;
    clock.advance(Duration::from_millis(1400));
    dirty(&jjfsd).await;
    jjfsd.expect_no_request().await;
    clock.advance(Duration::from_millis(100));
    answer(&mut jjfsd, vec![]).await;
    // One snapshot for the three reports.
    expect_no_pending_snapshot(&clock, &mut jjfsd).await;

    // A report 2 s or more after the last start waits for the settle
    // delay only.
    dirty(&jjfsd).await;
    settle(&harness, &clock, 3).await;
    answer(&mut jjfsd, vec![]).await;
}

/// A command's snapshot counts as the last snapshot too.
#[tokio::test(flavor = "multi_thread")]
async fn test_command_snapshot_moves_the_mark() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let snapshot = harness.snapshot();
    answer(&mut jjfsd, vec![]).await;
    snapshot.await.unwrap();
    clock.advance(Duration::from_secs(1));
    dirty(&jjfsd).await;
    harness.daemon().vfs.throttle.settles_started(1).await;
    jjfsd.expect_no_request().await;
    clock.advance(Duration::from_secs(1));
    answer(&mut jjfsd, vec![]).await;
}

/// The snapshots `WorkspaceDirty` causes wait for a running command.
#[tokio::test(flavor = "multi_thread")]
async fn test_dirty_snapshot_waits_for_commands() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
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
    dirty(&jjfsd).await;
    settle(&harness, &clock, 1).await;
    jjfsd.expect_no_request().await;
    release_tx.send(()).unwrap();
    holder.join().unwrap();
    answer(&mut jjfsd, vec![]).await;
    assert_eq!(harness.daemon().stats.snapshot().command_lock_waits, 1);
}

/// Answers a snapshot request with an error.
async fn fail_snapshot(jjfsd: &mut ScriptedJjfsd) {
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
}

/// A failed snapshot is retried after 2 s (the interval), 2 s, 4 s and so
/// on, until one succeeds; then nothing more happens until the next report.
#[tokio::test(flavor = "multi_thread")]
async fn test_failed_snapshot_is_retried_with_backoff() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    dirty(&jjfsd).await;
    settle(&harness, &clock, 1).await;
    fail_snapshot(&mut jjfsd).await;
    jjfsd.expect_no_request().await;
    // The first retry is due after 1 s, but the throttle's 2 s mark comes
    // first.
    clock.advance(Duration::from_secs(2));
    fail_snapshot(&mut jjfsd).await;
    // Then after 2 s.
    clock.advance(Duration::from_millis(1900));
    jjfsd.expect_no_request().await;
    clock.advance(Duration::from_millis(100));
    fail_snapshot(&mut jjfsd).await;
    // Then after 4 s.
    clock.advance(Duration::from_millis(3900));
    jjfsd.expect_no_request().await;
    clock.advance(Duration::from_millis(100));
    answer(&mut jjfsd, vec![]).await;
    clock.advance(Duration::from_secs(60));
    jjfsd.expect_no_request().await;
}

/// The retry delay doubles up to 30 s.
#[test]
fn test_backoff() {
    let delays: Vec<u64> = std::iter::successors(Some(super::FIRST_RETRY), |delay| {
        Some(super::next_retry(*delay))
    })
    .take(8)
    .map(|delay| delay.as_secs())
    .collect();
    assert_eq!(delays, [1, 2, 4, 8, 16, 30, 30, 30]);
}

/// A snapshot that fails before jjfsd is asked for anything (here: the
/// registry can't be read, `VFS_NOT_SERVED`) is retried, as jjfsd reports
/// no new write until a snapshot walk starts. The retry comes at the 2 s
/// mark after the attempt's own start, even when the last successful
/// snapshot started long before.
#[tokio::test(flavor = "multi_thread")]
async fn test_failure_before_start_waits_before_retrying() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    // One successful snapshot sets the mark.
    dirty(&jjfsd).await;
    settle(&harness, &clock, 1).await;
    answer(&mut jjfsd, vec![]).await;
    // A minute later, the registry becomes unreadable (say, a bad edit).
    clock.advance(Duration::from_secs(60));
    let registry = harness.daemon().registry_path.clone();
    let good = std::fs::read_to_string(&registry).unwrap();
    std::fs::write(&registry, "not [ toml").unwrap();
    dirty(&jjfsd).await;
    settle(&harness, &clock, 2).await;
    // Let the failure reach the throttle, then fix the registry.
    harness.daemon().vfs.throttle.failures_handled(1).await;
    std::fs::write(&registry, good).unwrap();
    // No time passes on the throttle's clock: no retry yet.
    let next = tokio::time::timeout(Duration::from_secs(2), jjfsd.next_request()).await;
    assert!(
        next.is_err(),
        "a retry ran although no time passed on the throttle's clock: {next:?}"
    );
    // The failed attempt counts toward the interval: the first retry
    // waits for the 2 s mark, not just the 1 s first delay.
    clock.advance(super::FIRST_RETRY);
    jjfsd.expect_no_request().await;
    clock.advance(super::SNAPSHOT_INTERVAL - super::FIRST_RETRY);
    answer(&mut jjfsd, vec![]).await;
}

/// A write on a working copy that another machine moved (`@` rewritten
/// behind jjfsd's back) isn't stuck: the snapshot jjfsd's report triggers
/// merges it into the current `@` at once, with no failure and no retry.
#[tokio::test(flavor = "multi_thread")]
async fn test_dirty_snapshot_merges_writes_on_a_moved_at() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let store = harness.repo().store().clone();
    harness.set_wc_tree_behind_jjfsd(crate::vfs::testutil::write_tree(
        &store,
        &[("a", Content::File(b"a\n")), ("b", Content::File(b"b\n"))],
    ));
    dirty(&jjfsd).await;
    settle(&harness, &clock, 1).await;
    answer(
        &mut jjfsd,
        vec![changed("a", Kind::Deleted(Default::default()))],
    )
    .await;
    // Then the strict checkout of `@`'s tree.
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    assert_eq!(request.keep_entries_after_gen, None);
    jjfsd.root = request.root_tree_id.clone();
    jjfsd
        .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
            request_id: request.request_id,
        }))
        .await;
    for _ in 0..200 {
        if harness.wc_files() == ["b"] {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(harness.wc_files(), ["b"]);
    // Nothing failed, so nothing is retried.
    clock.advance(Duration::from_secs(60));
    jjfsd.expect_no_request().await;
}

/// A follow that arrives while a failed snapshot's retry backs off doesn't
/// wait for the backoff, nor skip the interval: it snapshots 2 s after the
/// failed attempt's start, as a report would.
#[tokio::test(flavor = "multi_thread")]
async fn test_follow_during_backoff_waits_for_the_interval() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    dirty(&jjfsd).await;
    settle(&harness, &clock, 1).await;
    fail_snapshot(&mut jjfsd).await;
    jjfsd.expect_no_request().await;
    let daemon = harness.daemon().clone();
    daemon
        .vfs
        .workspace_follow(&daemon, &crate::vfs::key_of(&harness.workspace));
    // Neither the follow nor the 1 s retry runs before the 2 s mark.
    clock.advance(Duration::from_millis(1900));
    jjfsd.expect_no_request().await;
    clock.advance(Duration::from_millis(100));
    answer(&mut jjfsd, vec![]).await;
    clock.advance(Duration::from_secs(60));
    jjfsd.expect_no_request().await;
}

/// Answers a snapshot request with `entries` on a root tree jj-daemon
/// doesn't know, which no retry can fix.
async fn answer_on_unknown_base(jjfsd: &mut ScriptedJjfsd, entries: Vec<v1alpha::ChangedEntry>) {
    let ToJjfsd::SnapshotRequest(request) = jjfsd.next_request().await else {
        panic!("expected a snapshot request");
    };
    jjfsd
        .send(FromJjfsd::SnapshotResult(v1alpha::SnapshotResult {
            request_id: request.request_id,
            snapshot_gen: 1,
            entries,
            base_root_tree_id: vec![0xab; 20],
        }))
        .await;
}

/// A snapshot that fails in a way a retry can't fix (here: writes on a
/// tree jj-daemon doesn't know) isn't retried; the next report snapshots
/// again.
#[tokio::test(flavor = "multi_thread")]
async fn test_error_a_retry_cant_fix_waits_for_the_next_report() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    dirty(&jjfsd).await;
    settle(&harness, &clock, 1).await;
    answer_on_unknown_base(
        &mut jjfsd,
        vec![changed("a", Kind::Deleted(Default::default()))],
    )
    .await;
    for _ in 0..6 {
        clock.advance(Duration::from_secs(10));
        jjfsd.expect_no_request().await;
    }
    dirty(&jjfsd).await;
    settle(&harness, &clock, 2).await;
    answer(&mut jjfsd, vec![]).await;
}

/// A snapshot whose connection to jjfsd breaks isn't retried: jjfsd
/// attaches again and reports the workspace dirty again if it is.
#[tokio::test(flavor = "multi_thread")]
async fn test_broken_connection_waits_for_the_next_report() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    dirty(&jjfsd).await;
    settle(&harness, &clock, 1).await;
    let ToJjfsd::SnapshotRequest(_) = jjfsd.next_request().await else {
        panic!("expected a snapshot request");
    };
    drop(jjfsd);
    // Let the failure reach the throttle.
    harness.daemon().vfs.throttle.failures_handled(1).await;
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    for _ in 0..6 {
        clock.advance(Duration::from_secs(10));
        jjfsd.expect_no_request().await;
    }
    dirty(&jjfsd).await;
    settle(&harness, &clock, 2).await;
    answer(&mut jjfsd, vec![]).await;
}

/// During a retry's backoff, a report doesn't cut the backoff short: jjfsd
/// reports the workspace dirty again after each walk or upload it fails,
/// so a report that woke the task would repeat a failing snapshot every
/// 2 s. The retry covers the report.
#[tokio::test(flavor = "multi_thread")]
async fn test_dirty_during_backoff_waits_for_the_backoff() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    dirty(&jjfsd).await;
    settle(&harness, &clock, 1).await;
    fail_snapshot(&mut jjfsd).await;
    clock.advance(Duration::from_secs(2));
    fail_snapshot(&mut jjfsd).await;
    clock.advance(Duration::from_secs(2));
    fail_snapshot(&mut jjfsd).await;
    // The next retry is due in 4 s; a report 500 ms later, as jjfsd sends
    // after its failure, waits for the retry, not just for the 2 s mark.
    clock.advance(Duration::from_millis(500));
    dirty(&jjfsd).await;
    jjfsd.expect_no_request().await;
    clock.advance(Duration::from_millis(1500));
    jjfsd.expect_no_request().await;
    clock.advance(Duration::from_secs(2));
    answer(&mut jjfsd, vec![]).await;
    clock.advance(Duration::from_secs(60));
    jjfsd.expect_no_request().await;
}

/// During a retry's backoff, a follow wakes the task too, but waits for
/// the 2 s mark like a report: a failing workspace isn't snapshotted more
/// often than the interval.
#[tokio::test(flavor = "multi_thread")]
async fn test_follow_during_a_long_backoff_snapshots_at_the_interval() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    dirty(&jjfsd).await;
    settle(&harness, &clock, 1).await;
    fail_snapshot(&mut jjfsd).await;
    clock.advance(Duration::from_secs(2));
    fail_snapshot(&mut jjfsd).await;
    clock.advance(Duration::from_secs(2));
    fail_snapshot(&mut jjfsd).await;
    clock.advance(Duration::from_millis(500));
    let key = crate::vfs::key_of(&harness.workspace);
    harness
        .daemon()
        .vfs
        .throttle
        .workspace_follow(harness.daemon(), &key);
    jjfsd.expect_no_request().await;
    clock.advance(Duration::from_millis(1500));
    answer(&mut jjfsd, vec![]).await;
}

/// A snapshot task that panics is replaced by one that snapshots at the
/// 2 s mark without another report: jjfsd sends none for new writes until
/// a snapshot walk starts.
#[tokio::test(flavor = "multi_thread")]
async fn test_panicked_task_is_replaced_and_snapshots() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    let throttle = &harness.daemon().vfs.throttle;
    throttle.set_clock(clock.clone());
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    throttle.panic_on_next_wake();
    dirty(&jjfsd).await;
    throttle.failures_handled(1).await;
    // The new task's settle delay ends before the 2 s mark.
    throttle.settles_started(1).await;
    clock.advance(Duration::from_millis(1900));
    jjfsd.expect_no_request().await;
    clock.advance(Duration::from_millis(100));
    answer(&mut jjfsd, vec![]).await;
    clock.advance(Duration::from_secs(60));
    jjfsd.expect_no_request().await;
}

/// The failure log says each error once, until it changes or a snapshot
/// succeeds.
#[test]
fn test_failure_log_dedups() {
    let mut log = super::FailureLog::default();
    let error = |message: &str| crate::error::DaemonError::internal(message);
    assert!(log.failed(&error("upload failed")));
    assert!(!log.failed(&error("upload failed")));
    assert!(log.failed(&error("disk full")));
    assert!(!log.failed(&error("disk full")));
    assert!(log.succeeded());
    assert!(!log.succeeded());
    assert!(log.failed(&error("disk full")));
}

/// When jj-daemon stops, the final snapshot records jjfsd's writes at once,
/// though a report is waiting for the interval.
#[tokio::test(flavor = "multi_thread")]
async fn test_final_snapshot_skips_the_interval() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    dirty(&jjfsd).await;
    settle(&harness, &clock, 1).await;
    answer(&mut jjfsd, vec![]).await;
    clock.advance(Duration::from_millis(500));
    dirty(&jjfsd).await;
    jjfsd.expect_no_request().await;

    let stop = {
        let daemon = harness.daemon().clone();
        tokio::spawn(async move {
            super::final_snapshots(&daemon, Duration::from_secs(20)).await;
        })
    };
    answer(
        &mut jjfsd,
        vec![changed("a", Kind::Deleted(Default::default()))],
    )
    .await;
    tokio::time::timeout(Duration::from_secs(20), stop)
        .await
        .expect("the final snapshots didn't end")
        .unwrap();
    assert_eq!(
        harness.repo().operation().metadata().description,
        "snapshot working copy"
    );
    assert_eq!(harness.wc_files(), Vec::<String>::new());
    // The report waiting for the interval doesn't snapshot with the clock
    // still. This doesn't stop the task, as `serve` does after it.
    jjfsd.expect_no_request().await;
}

/// When jj-daemon stops, the final snapshot doesn't wait for a first
/// report's settle delay either.
#[tokio::test(flavor = "multi_thread")]
async fn test_final_snapshot_skips_the_settle() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    dirty(&jjfsd).await;
    harness.daemon().vfs.throttle.settles_started(1).await;
    jjfsd.expect_no_request().await;
    let stop = {
        let daemon = harness.daemon().clone();
        tokio::spawn(async move {
            super::final_snapshots(&daemon, Duration::from_secs(20)).await;
        })
    };
    answer(&mut jjfsd, vec![]).await;
    tokio::time::timeout(Duration::from_secs(20), stop)
        .await
        .expect("the final snapshots didn't end")
        .unwrap();
}

/// A jjfsd that attaches again while jj-daemon stops, which fails the
/// snapshot of its first session, gets a final snapshot too.
#[tokio::test(flavor = "multi_thread")]
async fn test_final_snapshots_cover_a_jjfsd_that_attaches_again() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut first = ScriptedJjfsd::attach(&harness).await;
    let stop = {
        let daemon = harness.daemon().clone();
        tokio::spawn(async move {
            super::final_snapshots(&daemon, Duration::from_secs(20)).await;
        })
    };
    let ToJjfsd::SnapshotRequest(_) = first.next_request().await else {
        panic!("expected a snapshot request");
    };
    let mut second = ScriptedJjfsd::attach(&harness).await;
    answer(
        &mut second,
        vec![changed("a", Kind::Deleted(Default::default()))],
    )
    .await;
    tokio::time::timeout(Duration::from_secs(20), stop)
        .await
        .expect("the final snapshots didn't end")
        .unwrap();
    assert_eq!(harness.wc_files(), Vec::<String>::new());
}

/// Runs the stop of jj-daemon as `serve` does: the final snapshots, then
/// the end of the `Control` streams.
fn stop_daemon(harness: &Harness) -> tokio::task::JoinHandle<()> {
    let daemon = harness.daemon().clone();
    tokio::spawn(async move {
        super::final_snapshots(&daemon, Duration::from_secs(20)).await;
        daemon.vfs.stopping.send_replace(true);
    })
}

async fn stopped(stop: tokio::task::JoinHandle<()>) {
    tokio::time::timeout(Duration::from_secs(10), stop)
        .await
        .expect("the stop didn't end")
        .unwrap();
}

/// jjfsd and jj-daemon stop at the same time, and a write lands after the
/// final snapshot's walk: jjfsd reports it with `stopping` and waits. The
/// streams stay open until a snapshot records it, also when the first one
/// for the report fails.
#[tokio::test(flavor = "multi_thread")]
async fn test_final_snapshots_wait_for_a_stopping_jjfsd() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let stop = stop_daemon(&harness);
    let ToJjfsd::SnapshotRequest(walked) = jjfsd.next_request().await else {
        panic!("expected a snapshot request");
    };
    dirty_stopping(&jjfsd).await;
    jjfsd
        .send(FromJjfsd::SnapshotResult(v1alpha::SnapshotResult {
            request_id: walked.request_id,
            snapshot_gen: 1,
            entries: vec![],
            base_root_tree_id: jjfsd.root.clone(),
        }))
        .await;
    fail_snapshot(&mut jjfsd).await;
    harness.daemon().vfs.throttle.failures_handled(1).await;
    assert!(!stop.is_finished(), "jjfsd still waits for a snapshot");
    clock.advance(Duration::from_secs(1));
    answer(
        &mut jjfsd,
        vec![changed("a", Kind::Deleted(Default::default()))],
    )
    .await;
    // jjfsd stays attached, as while a process still uses the mount.
    stopped(stop).await;
    assert_eq!(harness.wc_files(), Vec::<String>::new());
}

/// A stopping jjfsd that gives up and detaches doesn't hold jj-daemon's
/// stop any longer.
#[tokio::test(flavor = "multi_thread")]
async fn test_final_snapshots_end_when_a_stopping_jjfsd_detaches() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let stop = stop_daemon(&harness);
    let ToJjfsd::SnapshotRequest(walked) = jjfsd.next_request().await else {
        panic!("expected a snapshot request");
    };
    dirty_stopping(&jjfsd).await;
    jjfsd
        .send(FromJjfsd::SnapshotResult(v1alpha::SnapshotResult {
            request_id: walked.request_id,
            snapshot_gen: 1,
            entries: vec![],
            base_root_tree_id: jjfsd.root.clone(),
        }))
        .await;
    fail_snapshot(&mut jjfsd).await;
    harness.daemon().vfs.throttle.failures_handled(1).await;
    assert!(!stop.is_finished(), "jjfsd still waits for a snapshot");
    drop(jjfsd);
    stopped(stop).await;
}

/// A follow may succeed without asking jjfsd for its writes, so it never
/// covers a report that jjfsd is stopping: one can arrive after the task
/// chose to follow and before it counts the reports.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_follow_covers_no_stopping_report() {
    let harness = Harness::new().await;
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    dirty_stopping(&jjfsd).await;
    // The task's snapshot for the report: the report has arrived.
    let ToJjfsd::SnapshotRequest(_) = jjfsd.next_request().await else {
        panic!("expected a snapshot request");
    };
    let key = crate::vfs::key_of(&harness.workspace);
    let reported = |cause| {
        super::stopping_reported(harness.daemon(), &key, cause).map(|(_, received)| received)
    };
    assert_eq!(reported(Cause::Follow), None);
    assert_eq!(reported(Cause::Dirty), Some(1));
}

/// The final snapshots end without any workspace attached.
#[tokio::test(flavor = "multi_thread")]
async fn test_final_snapshots_without_jjfsd() {
    let harness = Harness::new().await;
    tokio::time::timeout(
        Duration::from_secs(5),
        super::final_snapshots(harness.daemon(), Duration::from_secs(20)),
    )
    .await
    .expect("the final snapshots didn't end");
}

/// A jjfsd that doesn't answer holds jj-daemon's stop only until the
/// timeout.
#[tokio::test(flavor = "multi_thread")]
async fn test_final_snapshots_give_up_after_the_timeout() {
    let harness = Harness::new().await;
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let stop = {
        let daemon = harness.daemon().clone();
        tokio::spawn(async move {
            super::final_snapshots(&daemon, Duration::from_millis(300)).await;
        })
    };
    let ToJjfsd::SnapshotRequest(_) = jjfsd.next_request().await else {
        panic!("expected a snapshot request");
    };
    tokio::time::timeout(Duration::from_secs(5), stop)
        .await
        .expect("the final snapshots didn't give up")
        .unwrap();
    // Detaching fails the abandoned snapshot, which frees its thread.
    drop(jjfsd);
}

/// A report that jjfsd is stopping snapshots at once, though the last
/// snapshot started less than 2 s ago.
#[tokio::test(flavor = "multi_thread")]
async fn test_stopping_skips_the_interval() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    dirty(&jjfsd).await;
    settle(&harness, &clock, 1).await;
    answer(&mut jjfsd, vec![]).await;
    clock.advance(Duration::from_millis(500));
    dirty(&jjfsd).await;
    jjfsd.expect_no_request().await;
    dirty_stopping(&jjfsd).await;
    answer(&mut jjfsd, vec![]).await;
    // That snapshot covered the report waiting for the interval.
    clock.advance(Duration::from_secs(5));
    jjfsd.expect_no_request().await;
}

/// A report that jjfsd is stopping snapshots at once also while a failed
/// snapshot's retry is pending: jjfsd's wait is shorter than the backoff.
#[tokio::test(flavor = "multi_thread")]
async fn test_stopping_skips_the_backoff() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    dirty(&jjfsd).await;
    settle(&harness, &clock, 1).await;
    fail_snapshot(&mut jjfsd).await;
    clock.advance(Duration::from_secs(2));
    fail_snapshot(&mut jjfsd).await;
    clock.advance(Duration::from_secs(2));
    fail_snapshot(&mut jjfsd).await;
    // The next retry is due in 4 s.
    clock.advance(Duration::from_millis(500));
    dirty_stopping(&jjfsd).await;
    answer(&mut jjfsd, vec![]).await;
    clock.advance(Duration::from_secs(60));
    jjfsd.expect_no_request().await;
}

/// While jjfsd is stopping, failed snapshots are tried again every second:
/// its reports don't make that faster, and no backoff makes it slower.
#[tokio::test(flavor = "multi_thread")]
async fn test_failures_while_stopping_retry_every_second() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    dirty_stopping(&jjfsd).await;
    fail_snapshot(&mut jjfsd).await;
    for report_again in [true, false, true, false] {
        if report_again {
            dirty_stopping(&jjfsd).await;
        }
        clock.advance(Duration::from_millis(900));
        jjfsd.expect_no_request().await;
        clock.advance(Duration::from_millis(100));
        fail_snapshot(&mut jjfsd).await;
    }
    clock.advance(Duration::from_secs(1));
    answer(&mut jjfsd, vec![]).await;
    clock.advance(Duration::from_secs(60));
    jjfsd.expect_no_request().await;
}

/// A jjfsd that attaches after the one that was stopping gets the usual
/// backoff.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_new_jjfsd_after_a_stopping_one_gets_the_backoff() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    let mut old = ScriptedJjfsd::attach(&harness).await;
    dirty_stopping(&old).await;
    fail_snapshot(&mut old).await;
    let mut new = ScriptedJjfsd::attach(&harness).await;
    // The retry waits for the interval again, then the backoff grows.
    clock.advance(Duration::from_secs(1));
    new.expect_no_request().await;
    clock.advance(Duration::from_secs(1));
    fail_snapshot(&mut new).await;
    clock.advance(Duration::from_secs(1));
    new.expect_no_request().await;
    clock.advance(Duration::from_secs(1));
    answer(&mut new, vec![]).await;
}

/// A stopping report that a replaced jjfsd left behind doesn't count for the
/// jjfsd attached after it: that one's failed snapshots get the usual
/// backoff, not a retry every second.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_stale_stopping_report_does_not_count_for_a_new_jjfsd() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    let mut old = ScriptedJjfsd::attach(&harness).await;
    dirty_stopping(&old).await;
    let ToJjfsd::SnapshotRequest(_) = old.next_request().await else {
        panic!("expected a snapshot request");
    };
    // Reported while that snapshot runs: the report waits for the task.
    dirty_stopping(&old).await;
    old.expect_no_request().await;
    // A new jjfsd attaches, and the old one goes, failing its snapshot.
    let mut new = ScriptedJjfsd::attach(&harness).await;
    drop(old);
    // The new jjfsd isn't stopping: its snapshot waits for the interval.
    clock.advance(Duration::from_secs(2));
    fail_snapshot(&mut new).await;
    clock.advance(Duration::from_secs(1));
    new.expect_no_request().await;
    clock.advance(Duration::from_secs(1));
    answer(&mut new, vec![]).await;
}

/// A harness on a manual clock whose conflicted `@` can't be read, with
/// jjfsd attached, and the file-read faults. The head watcher's snapshot
/// checks whether the working copy is settled, and that check fails with
/// `SERVER_UNAVAILABLE`.
async fn unreadable_conflict() -> (
    Harness,
    std::sync::Arc<ManualClock>,
    ScriptedJjfsd,
    std::sync::Arc<FileReadFaults>,
) {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    harness.set_conflicted_wc();
    let jjfsd = ScriptedJjfsd::attach(&harness).await;
    let faults = harness.make_file_reads_unreachable();
    (harness, clock, jjfsd, faults)
}

/// A head-watcher snapshot whose settled check fails (jj-server doesn't
/// answer for a conflicted `@`'s contents) is retried as the head
/// watcher's: the retries, and a follow while one is pending, check again,
/// rather than run a report's snapshot, whose reads of jj-server have no
/// deadline. The follow doesn't wait for the backoff. jjfsd is asked for
/// nothing.
#[tokio::test(flavor = "multi_thread")]
async fn test_retry_of_a_failed_settled_check_checks_again() {
    let (harness, clock, mut jjfsd, _faults) = unreadable_conflict().await;
    let daemon = harness.daemon().clone();
    let key = crate::vfs::key_of(&harness.workspace);
    daemon.vfs.workspace_follow(&daemon, &key);
    let throttle = &daemon.vfs.throttle;
    throttle.failures_handled(1).await;
    let checks = async {
        // Two retries: the next one is due 4 s after the second.
        clock.advance(Duration::from_secs(2));
        throttle.failures_handled(2).await;
        clock.advance(Duration::from_secs(2));
        throttle.failures_handled(3).await;
        // A follow snapshots at the 2 s mark, before the retry.
        daemon.vfs.workspace_follow(&daemon, &key);
        clock.advance(Duration::from_secs(2));
        throttle.failures_handled(4).await;
    };
    if let Err(request) = jjfsd.race(checks).await {
        panic!("a retry or follow asked jjfsd for a snapshot: {request:?}");
    }
}

/// A failed follow's retry waits from the attempt's end: a check that held
/// the locks until jj-server's deadline doesn't start again at once, and a
/// pending backoff counts from there too, not only the 2 s interval.
#[tokio::test(flavor = "multi_thread")]
async fn test_retry_waits_from_the_failed_attempts_end() {
    let (harness, clock, mut jjfsd, faults) = unreadable_conflict().await;
    let daemon = harness.daemon().clone();
    let key = crate::vfs::key_of(&harness.workspace);
    daemon.vfs.workspace_follow(&daemon, &key);
    let throttle = &daemon.vfs.throttle;
    let checks = async {
        throttle.failures_handled(1).await;
        clock.advance(Duration::from_secs(2));
        throttle.failures_handled(2).await;
        // The next retry's check takes 30 s; its retry is due 4 s after it.
        *faults.stall.lock().unwrap() = Some((clock.clone(), Duration::from_secs(30)));
        clock.advance(Duration::from_secs(2));
        throttle.failures_handled(3).await;
        clock.advance(Duration::from_secs(2));
        let early = tokio::time::timeout(Duration::from_millis(300), throttle.failures_handled(4));
        assert!(early.await.is_err(), "the retry started before its backoff");
        clock.advance(Duration::from_secs(2));
        throttle.failures_handled(4).await;
    };
    if let Err(request) = jjfsd.race(checks).await {
        panic!("a retry asked jjfsd for a snapshot: {request:?}");
    }
}

/// A report that arrives while a follow's retry is pending makes that retry
/// one report's snapshot, which asks jjfsd for its writes, and no other.
#[tokio::test(flavor = "multi_thread")]
async fn test_report_during_a_follow_retry_makes_one_report_snapshot() {
    let (harness, clock, mut jjfsd, _faults) = unreadable_conflict().await;
    let daemon = harness.daemon().clone();
    let key = crate::vfs::key_of(&harness.workspace);
    daemon.vfs.workspace_follow(&daemon, &key);
    daemon.vfs.throttle.failures_handled(1).await;
    daemon.vfs.workspace_dirty(&daemon, &key);
    jjfsd.expect_no_request().await;
    harness.make_file_reads_reachable();
    clock.advance(Duration::from_secs(2));
    answer(&mut jjfsd, vec![]).await;
    daemon.vfs.throttle.successes_handled(1).await;
    expect_no_pending_snapshot(&clock, &mut jjfsd).await;
}

/// Once jj-server answers again, a follow's retry finds the working copy
/// settled, and no retry follows.
#[tokio::test(flavor = "multi_thread")]
async fn test_follow_retry_settles_once_the_server_answers() {
    let (harness, clock, mut jjfsd, _faults) = unreadable_conflict().await;
    let daemon = harness.daemon().clone();
    let key = crate::vfs::key_of(&harness.workspace);
    daemon.vfs.workspace_follow(&daemon, &key);
    let throttle = &daemon.vfs.throttle;
    let checks = async {
        throttle.failures_handled(1).await;
        harness.make_file_reads_reachable();
        clock.advance(Duration::from_secs(2));
        throttle.successes_handled(1).await;
        clock.advance(Duration::from_secs(60));
        let again = tokio::time::timeout(Duration::from_millis(300), throttle.successes_handled(2));
        assert!(again.await.is_err(), "the retry ran again after it settled");
    };
    if let Err(request) = jjfsd.race(checks).await {
        panic!("the retry asked jjfsd for a snapshot: {request:?}");
    }
    let stats = daemon.stats.snapshot();
    assert_eq!(stats.background_snapshots["follow_settled"], 1, "{stats:?}");
    assert_eq!(stats.background_snapshots["follow"], 0, "{stats:?}");
}

/// When the head moves while jj-server doesn't answer, the follow's retry
/// follows it once jj-server answers again, without another wake.
#[tokio::test(flavor = "multi_thread")]
async fn test_follow_retry_follows_a_head_that_moved_meanwhile() {
    let (harness, clock, mut jjfsd, _faults) = unreadable_conflict().await;
    let daemon = harness.daemon().clone();
    let key = crate::vfs::key_of(&harness.workspace);
    daemon.vfs.workspace_follow(&daemon, &key);
    daemon.vfs.throttle.failures_handled(1).await;
    let moved = crate::vfs::testutil::write_tree(
        &harness.repo().store().clone(),
        &[("a", Content::File(b"a\n"))],
    );
    harness.set_wc_tree_behind_jjfsd(moved.clone());
    let moved_op = harness.repo().op_id().clone();
    harness.make_file_reads_reachable();
    clock.advance(Duration::from_secs(2));
    answer(&mut jjfsd, vec![]).await;
    let ToJjfsd::CheckoutRequest(checkout) = jjfsd.next_request().await else {
        panic!("expected the follow's checkout");
    };
    jjfsd
        .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
            request_id: checkout.request_id,
        }))
        .await;
    let moved_root = crate::vfs::flatten::flatten(&moved).await.unwrap();
    assert_eq!(
        checkout.root_tree_id,
        jj_lib::object_id::ObjectId::to_bytes(&moved_root)
    );
    daemon.vfs.throttle.successes_handled(1).await;
    let stats = daemon.stats.snapshot();
    assert_eq!(stats.background_snapshots["follow"], 1, "{stats:?}");
    let workspace = harness.load_backing_workspace();
    assert_eq!(workspace.working_copy().operation_id(), &moved_op);
}
