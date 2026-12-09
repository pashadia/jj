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

use crate::vfs::testutil::Content;
use crate::vfs::testutil::Harness;
use crate::vfs::testutil::ManualClock;
use crate::vfs::testutil::ScriptedJjfsd;
use crate::vfs::testutil::changed;

async fn dirty(jjfsd: &ScriptedJjfsd) {
    jjfsd
        .send(FromJjfsd::WorkspaceDirty(v1alpha::WorkspaceDirty {
            workspace: Some(jjfsd.workspace.clone()),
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

/// The first `WorkspaceDirty` snapshots at once, and its changes become a
/// commit.
#[tokio::test(flavor = "multi_thread")]
async fn test_dirty_snapshots_at_once() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    dirty(&jjfsd).await;
    answer(
        &mut jjfsd,
        vec![changed("a", Kind::Deleted(Default::default()))],
    )
    .await;
    // The snapshot is published after the checkout; wait for it.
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
    assert_eq!(harness.wc_files(), Vec::<String>::new());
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
    answer(&mut jjfsd, vec![]).await;

    clock.advance(Duration::from_millis(500));
    dirty(&jjfsd).await;
    dirty(&jjfsd).await;
    jjfsd.expect_no_request().await;
    clock.advance(Duration::from_millis(1400));
    dirty(&jjfsd).await;
    jjfsd.expect_no_request().await;
    clock.advance(Duration::from_millis(100));
    answer(&mut jjfsd, vec![]).await;
    // One snapshot for the three reports.
    jjfsd.expect_no_request().await;

    // A report 2 s or more after the last start snapshots at once.
    clock.advance(Duration::from_secs(5));
    dirty(&jjfsd).await;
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
    jjfsd.expect_no_request().await;
    release_tx.send(()).unwrap();
    holder.join().unwrap();
    answer(&mut jjfsd, vec![]).await;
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

/// A failed snapshot is retried after 1 s, 2 s, 4 s and so on, until one
/// succeeds; then nothing more happens until the next report.
#[tokio::test(flavor = "multi_thread")]
async fn test_failed_snapshot_is_retried_with_backoff() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    dirty(&jjfsd).await;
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

/// A snapshot that fails before it starts (here: the registry can't be
/// read) is retried after the backoff, timed from the attempt's own start,
/// even when the last successful snapshot started long before.
#[tokio::test(flavor = "multi_thread")]
async fn test_failure_before_start_waits_before_retrying() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    // One successful snapshot sets the mark.
    dirty(&jjfsd).await;
    answer(&mut jjfsd, vec![]).await;
    // A minute later, the registry becomes unreadable (say, a bad edit).
    clock.advance(Duration::from_secs(60));
    let registry = harness.daemon().registry_path.clone();
    let good = std::fs::read_to_string(&registry).unwrap();
    std::fs::write(&registry, "not [ toml").unwrap();
    dirty(&jjfsd).await;
    // Let the failure reach the throttle, then fix the registry.
    tokio::time::sleep(Duration::from_millis(300)).await;
    std::fs::write(&registry, good).unwrap();
    // No time passes on the throttle's clock: no retry yet.
    let next = tokio::time::timeout(Duration::from_secs(2), jjfsd.next_request()).await;
    assert!(
        next.is_err(),
        "a retry ran although no time passed on the throttle's clock: {next:?}"
    );
    // After the first retry delay, the retry reaches jjfsd.
    clock.advance(super::FIRST_RETRY);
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

/// A follow that arrives while a failed snapshot's retry backs off waits
/// for the backoff, but not for the 2 s mark after it.
#[tokio::test(flavor = "multi_thread")]
async fn test_follow_during_backoff_skips_the_interval_after_it() {
    let harness = Harness::new().await;
    let clock = ManualClock::new();
    harness.daemon().vfs.throttle.set_clock(clock.clone());
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    dirty(&jjfsd).await;
    fail_snapshot(&mut jjfsd).await;
    jjfsd.expect_no_request().await;
    let daemon = harness.daemon().clone();
    daemon
        .vfs
        .workspace_follow(&daemon, &crate::vfs::key_of(&harness.workspace));
    // The backoff holds the follow.
    clock.advance(Duration::from_millis(900));
    jjfsd.expect_no_request().await;
    // The retry is due after 1 s; the follow skips the 2 s mark.
    clock.advance(Duration::from_millis(100));
    answer(&mut jjfsd, vec![]).await;
    clock.advance(Duration::from_secs(60));
    jjfsd.expect_no_request().await;
}
