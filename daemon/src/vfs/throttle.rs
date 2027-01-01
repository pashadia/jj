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

//! Snapshots on `WorkspaceDirty`, at most one per workspace every
//! [`SNAPSHOT_INTERVAL`] and [`DIRTY_SETTLE`] after the report at the
//! earliest, and on the head watcher's follows, at once.
//!
//! When jjfsd reports that a workspace is dirty, jj-daemon snapshots it
//! `DIRTY_SETTLE` after the task takes the report, or `SNAPSHOT_INTERVAL`
//! after the workspace's last snapshot (a command's or one of these)
//! started, whichever is later. jjfsd reports only the first write after a
//! snapshot walk, so the settle delay lets the snapshot record the rest of
//! a burst. Reports that arrive meanwhile make one snapshot and don't move
//! the deadline. Under continuous writes, that is about one "snapshot
//! working copy" operation every `SNAPSHOT_INTERVAL`, or `DIRTY_SETTLE`
//! after the last one ends, if that is later. These snapshots take the
//! workspace's command lock, so they never run during a command; they don't
//! hold it while they wait, so a command that arrives meanwhile snapshots
//! the burst itself.
//!
//! A failed snapshot is retried with a delay that starts at 1 s and doubles
//! up to 30 s, timed from the failed attempt's start. Every attempt counts
//! toward the interval, so the first retry comes 2 s after the failed
//! attempt's start, then 2 s, 4 s and so on. The retry of a follow's
//! snapshot, and a follow while it is pending, are follows: they check
//! first whether the working copy is settled at the head. That check can
//! hold the locks until jj-server's 30 s deadline, as long as the longest
//! backoff, so after a failed follow the retry and the interval count from
//! the attempt's end instead, leaving commands a gap. While a retry is
//! pending, a report doesn't cut the backoff short: jjfsd reports the
//! workspace dirty again after each snapshot walk or upload it fails, so
//! the retry covers the report. A follow does wake the task, and it
//! snapshots at the 2 s mark (after the failed attempt's start, or a failed
//! follow's end) without waiting for the backoff. A failure a retry can't
//! fix isn't retried: when no jjfsd is attached any more (it reports the
//! workspace dirty again once it attaches, if it holds changes), or when
//! jjfsd's writes can't be recorded as they are (`VFS_UNKNOWN_BASE`,
//! `VFS_INVALID_SNAPSHOT`). In both cases jjfsd has started a snapshot walk
//! or will attach again, so it reports the next write, and the task waits
//! for that report. Every other failure, including any before a
//! `SnapshotRequest` reaches jjfsd (such as `VFS_NOT_SERVED`), is retried,
//! as jjfsd doesn't report writes again until a snapshot walk starts. Each
//! failure is logged once, with its reason, until it changes or a snapshot
//! succeeds. A task that panics is logged and replaced by one that
//! snapshots 2 s later.
//!
//! A `WorkspaceDirty` with `stopping` (jjfsd stops, and unmounts after a
//! short wait) snapshots at once, without waiting for the interval or the
//! settle delay, and also while a retry is pending, without waiting for the
//! backoff. If such a snapshot fails, the next one starts 1 s after it did,
//! however often that repeats: a retry still fits in jjfsd's wait, and a
//! store that fails at once isn't asked again and again without a pause.
//!
//! When jj-daemon stops, [`final_snapshots`] snapshots every workspace a
//! jjfsd is attached to, without waiting for the interval or a backoff,
//! before the `Control` streams end. If jjfsd is stopping too, jj-daemon
//! first waits for the snapshot its last report asks for.
//!
//! When the head watcher sees another machine's operation, the same task
//! snapshots (and so follows `@`) at once, without waiting for the interval
//! or the settle delay: those batch a burst of local writes, and a follow
//! has no reason to wait. A report waiting for either meanwhile is covered
//! by that snapshot. While a retry is pending, a follow waits for the 2 s
//! mark (see above; a report waits for the retry itself), so a failing
//! workspace isn't snapshotted more often than the interval allows. A
//! follow also waits while a command runs.
//!
//! The watcher wakes the task at most once per new set of operation heads,
//! so follows make at most one snapshot per head-poll interval (1 s by
//! default, at least 0.1 s). That bound is reached when two mounts of the
//! workspace are both written to: each follow snapshot publishes the
//! mount's writes, which wakes the other mount's watcher.

use std::collections::HashMap;
use std::collections::HashSet;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::time::Duration;
use std::time::Instant;

use tokio::sync::Notify;

use super::WorkspaceKey;
use super::flow::Cause;
use crate::error::DaemonError;
use crate::service::Daemon;

/// The shortest time between the start of a workspace's last snapshot and
/// that of a snapshot jjfsd's `WorkspaceDirty` causes. Follows don't wait
/// for it.
pub(crate) const SNAPSHOT_INTERVAL: Duration = Duration::from_secs(2);

/// How long after the task takes jjfsd's `WorkspaceDirty` the snapshot
/// waits at least, so that it records the rest of a burst of writes, which
/// jjfsd doesn't report. Later reports don't move this deadline. Follows
/// and `stopping` reports don't wait for it.
const DIRTY_SETTLE: Duration = Duration::from_millis(500);

/// How long after a failed snapshot's start to try again while jjfsd is
/// stopping. Doesn't grow.
const STOPPING_RETRY: Duration = Duration::from_secs(1);

/// The delay before the first retry of a failed snapshot.
pub(crate) const FIRST_RETRY: Duration = Duration::from_secs(1);

/// The longest delay between retries of a failed snapshot.
pub(crate) const MAX_RETRY: Duration = Duration::from_secs(30);

/// The delay after `delay` when a retry fails again.
pub(crate) fn next_retry(delay: Duration) -> Duration {
    (delay * 2).min(MAX_RETRY)
}

/// The time source of the throttle: tokio's timer, or a test's.
pub(crate) trait Clock: Send + Sync {
    /// The current time.
    fn now(&self) -> Instant;
    /// Completes at `deadline`.
    fn sleep_until(&self, deadline: Instant) -> Pin<Box<dyn Future<Output = ()> + Send>>;
}

/// The real clock.
pub(crate) struct TokioClock;

impl Clock for TokioClock {
    fn now(&self) -> Instant {
        Instant::now()
    }

    fn sleep_until(&self, deadline: Instant) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(tokio::time::sleep_until(deadline.into()))
    }
}

/// Per-workspace throttle state.
pub(crate) struct Throttle {
    clock: Mutex<Arc<dyn Clock>>,
    /// When each workspace's last snapshot started, or a failed follow
    /// ended.
    last_start: Mutex<HashMap<WorkspaceKey, Instant>>,
    /// The wake-ups of each workspace's snapshot task.
    wakes: Mutex<HashMap<WorkspaceKey, Arc<Wake>>>,
    /// Makes the next snapshot task that wakes panic, for tests.
    #[cfg(test)]
    panic_next: std::sync::atomic::AtomicBool,
    /// How many failed snapshots and panicked tasks the throttle has
    /// handled, for tests.
    #[cfg(test)]
    failures: tokio::sync::watch::Sender<u64>,
    /// How many snapshots the snapshot tasks have made, for tests.
    #[cfg(test)]
    successes: tokio::sync::watch::Sender<u64>,
    /// How many reports the snapshot tasks have taken and set a settle
    /// deadline for, for tests.
    #[cfg(test)]
    settles: tokio::sync::watch::Sender<u64>,
}

impl Default for Throttle {
    fn default() -> Self {
        Self {
            clock: Mutex::new(Arc::new(TokioClock)),
            last_start: Mutex::default(),
            wakes: Mutex::default(),
            #[cfg(test)]
            panic_next: Default::default(),
            #[cfg(test)]
            failures: tokio::sync::watch::Sender::new(0),
            #[cfg(test)]
            successes: tokio::sync::watch::Sender::new(0),
            #[cfg(test)]
            settles: tokio::sync::watch::Sender::new(0),
        }
    }
}

impl Throttle {
    /// Replaces the clock, before any snapshot.
    #[cfg(test)]
    pub(crate) fn set_clock(&self, clock: Arc<dyn Clock>) {
        *self.clock.lock().expect("clock lock") = clock;
    }

    /// Makes the next snapshot task that wakes panic.
    #[cfg(test)]
    pub(crate) fn panic_on_next_wake(&self) {
        self.panic_next
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Waits until the throttle has handled `count` failed snapshots and
    /// panicked tasks in all.
    #[cfg(test)]
    pub(crate) async fn failures_handled(&self, count: u64) {
        let mut failures = self.failures.subscribe();
        tokio::time::timeout(Duration::from_secs(20), failures.wait_for(|n| *n >= count))
            .await
            .expect("the failure didn't reach the throttle")
            .ok();
    }

    /// Waits until the snapshot tasks have made `count` snapshots in all.
    #[cfg(test)]
    pub(crate) async fn successes_handled(&self, count: u64) {
        let mut successes = self.successes.subscribe();
        tokio::time::timeout(Duration::from_secs(20), successes.wait_for(|n| *n >= count))
            .await
            .expect("the snapshot didn't succeed")
            .ok();
    }

    /// Waits until the snapshot tasks have taken `count` reports in all and
    /// set their settle deadlines.
    #[cfg(test)]
    pub(crate) async fn settles_started(&self, count: u64) {
        let mut settles = self.settles.subscribe();
        tokio::time::timeout(Duration::from_secs(20), settles.wait_for(|n| *n >= count))
            .await
            .expect("the report didn't reach the snapshot task")
            .ok();
    }

    /// The time source of the throttle and of the head watchers.
    pub(crate) fn clock(&self) -> Arc<dyn Clock> {
        self.clock.lock().expect("clock lock").clone()
    }

    /// Records that a snapshot of the workspace starts now (or that a failed
    /// follow ends), and returns now.
    pub(crate) fn snapshot_started(&self, key: &WorkspaceKey) -> Instant {
        let now = self.clock().now();
        self.last_start
            .lock()
            .expect("last start lock")
            .insert(key.clone(), now);
        now
    }

    fn last_start(&self, key: &WorkspaceKey) -> Option<Instant> {
        self.last_start
            .lock()
            .expect("last start lock")
            .get(key)
            .copied()
    }

    /// The wake-ups of the workspace's snapshot task, starting it on first
    /// use. Called on jj-daemon's runtime.
    fn wake(&self, daemon: &Arc<Daemon>, key: &WorkspaceKey) -> Arc<Wake> {
        let mut wakes = self.wakes.lock().expect("wakes lock");
        wakes
            .entry(key.clone())
            .or_insert_with(|| {
                let wake = Arc::new(Wake::default());
                tokio::spawn(snapshot_task(daemon.clone(), key.clone(), wake.clone()));
                wake
            })
            .clone()
    }

    /// jjfsd reports that the workspace is dirty: wakes the workspace's
    /// snapshot task, which waits for the settle delay and the interval.
    /// Called on jj-daemon's runtime.
    pub(crate) fn workspace_dirty(&self, daemon: &Arc<Daemon>, key: &WorkspaceKey) {
        // Stores a permit if the task isn't waiting: reports coalesce, and
        // none is lost.
        self.wake(daemon, key).dirty.notify_one();
    }

    /// jjfsd reports that the workspace is dirty and that it is stopping
    /// (`WorkspaceDirty.stopping`): it unmounts after a short wait, so the
    /// task snapshots at once, without waiting for the interval, the settle
    /// delay or a failed snapshot's backoff. `session` is the reporting
    /// jjfsd's session: the report counts only while that jjfsd is attached.
    /// Called on jj-daemon's runtime.
    pub(crate) fn workspace_stopping(
        &self,
        daemon: &Arc<Daemon>,
        key: &WorkspaceKey,
        session: u64,
    ) {
        let wake = self.wake(daemon, key);
        *wake.stopping_session.lock().expect("stopping session lock") = Some(session);
        wake.stopping.notify_one();
    }

    /// The head watcher saw an operation the working copy doesn't record:
    /// wakes the workspace's snapshot task, which snapshots (and follows
    /// `@`) without waiting for the interval or the settle delay. Called on
    /// jj-daemon's runtime.
    pub(crate) fn workspace_follow(&self, daemon: &Arc<Daemon>, key: &WorkspaceKey) {
        self.wake(daemon, key).follow.notify_one();
    }
}

/// The wake-ups of a workspace's snapshot task.
#[derive(Default)]
struct Wake {
    /// jjfsd's `WorkspaceDirty`: snapshot after the settle delay, throttled.
    dirty: Notify,
    /// The head watcher: snapshot at once.
    follow: Notify,
    /// jjfsd's `WorkspaceDirty` with `stopping`: snapshot at once, also
    /// while a retry is pending.
    stopping: Notify,
    /// The session of the jjfsd that reported `stopping` last. A permit of
    /// `stopping` can outlive that jjfsd: a jjfsd that attaches next isn't
    /// stopping.
    stopping_session: std::sync::Mutex<Option<u64>>,
}

impl Wake {
    /// Whether the jjfsd that reported `stopping` last is the one attached
    /// to `key` now.
    fn reporter_attached(&self, daemon: &Daemon, key: &WorkspaceKey) -> bool {
        let reporter = *self.stopping_session.lock().expect("stopping session lock");
        reporter.is_some() && reporter == daemon.vfs.sessions.session_id(key)
    }
}

/// Snapshots the workspace whenever it is dirty, after the settle delay and
/// throttled, and whenever the head watcher asks, at once.
async fn snapshot_task(daemon: Arc<Daemon>, key: WorkspaceKey, wake_ups: Arc<Wake>) {
    let _guard = TaskGuard {
        daemon: daemon.clone(),
        key: key.clone(),
        wake_ups: wake_ups.clone(),
    };
    let mut stopping = daemon.vfs.stopping.subscribe();
    // The delay before retrying a failed snapshot, when that attempt
    // started (a follow's: ended), and what it was for, if the last one
    // failed and a retry may help. A head watcher's retry, and a follow
    // while it is pending, check again whether the working copy is settled
    // (see `flow::background_snapshot`); a report that comes meanwhile
    // still makes the snapshot a report's.
    let mut retry: Option<(Duration, Instant, Cause)> = None;
    // If the last snapshot failed while jjfsd was stopping: when it started,
    // and jjfsd's session then. jjfsd is still stopping as long as it has
    // that session; on a new one, it says so again.
    let mut failed_stopping: Option<(Instant, Option<u64>)> = None;
    let mut log = FailureLog::default();
    loop {
        let retry_due = match retry {
            None => futures::future::Either::Left(std::future::pending()),
            Some((delay, start, _)) => futures::future::Either::Right(
                daemon.vfs.throttle.clock().sleep_until(start + delay),
            ),
        };
        // Whether to snapshot without waiting for the interval or the settle
        // delay: only for a follow, and not while a retry is pending, so that
        // a failing workspace isn't snapshotted more often than the interval
        // allows.
        let mut follow = false;
        // Whether jjfsd is stopping: that doesn't wait for the interval or
        // the settle delay either.
        let mut jjfsd_stops = false;
        // When a report that the task took lets the snapshot start.
        let mut settle_until: Option<Instant> = None;
        // Whether anything but the head watcher asked for this snapshot: a
        // report from jjfsd, or the retry of a snapshot that was not the
        // head watcher's alone.
        let mut dirty = tokio::select! {
            biased;
            // jj-daemon stops.
            _ = stopping.wait_for(|stopping| *stopping) => return,
            () = wake_ups.follow.notified() => {
                follow = retry.is_none();
                retry.is_some_and(|(_, _, cause)| cause == Cause::Dirty)
            }
            // jjfsd unmounts soon: no interval, no backoff.
            () = wake_ups.stopping.notified() => {
                jjfsd_stops = wake_ups.reporter_attached(&daemon, &key);
                true
            }
            // Not while a retry is pending: jjfsd reports the workspace
            // dirty again after each walk or upload it fails, which would
            // cut the backoff short. The retry covers the report.
            () = wake_ups.dirty.notified(), if retry.is_none() => {
                settle_until = Some(daemon.vfs.throttle.clock().now() + DIRTY_SETTLE);
                true
            }
            () = retry_due => {
                jjfsd_stops = failed_stopping
                    .is_some_and(|(_, session)| session == daemon.vfs.sessions.session_id(&key));
                retry.is_some_and(|(_, _, cause)| cause == Cause::Dirty)
            }
        };
        let throttle = &daemon.vfs.throttle;
        #[cfg(test)]
        if throttle
            .panic_next
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            panic!("the test asked the snapshot task to panic");
        }
        #[cfg(test)]
        if settle_until.is_some() {
            throttle.settles.send_modify(|settles| *settles += 1);
        }
        // The task holds no lock while it waits: a command's snapshot may
        // start meanwhile and move the mark. A follow ends the wait, unless
        // a retry is pending.
        while !follow
            && !jjfsd_stops
            && let Some(due) = throttle
                .last_start(&key)
                .map(|last| last + SNAPSHOT_INTERVAL)
                .max(settle_until)
        {
            let clock = throttle.clock();
            if clock.now() >= due {
                break;
            }
            tokio::select! {
                () = clock.sleep_until(due) => {}
                () = wake_ups.follow.notified(), if retry.is_none() => follow = true,
                () = wake_ups.stopping.notified() => {
                    jjfsd_stops = wake_ups.reporter_attached(&daemon, &key);
                }
            }
        }
        // jjfsd reports its writes again after each snapshot that fails.
        if jjfsd_stops && let Some((start, _)) = failed_stopping {
            throttle.clock().sleep_until(start + STOPPING_RETRY).await;
        }
        // This snapshot covers every report and follow until now.
        dirty |= futures::FutureExt::now_or_never(wake_ups.dirty.notified()).is_some();
        jjfsd_stops |= futures::FutureExt::now_or_never(wake_ups.stopping.notified()).is_some()
            && wake_ups.reporter_attached(&daemon, &key);
        dirty |= jjfsd_stops;
        futures::FutureExt::now_or_never(wake_ups.follow.notified());
        // A wake from the head watcher alone may come from a poll that a
        // command made stale; the snapshot checks the heads again.
        let cause = if dirty { Cause::Dirty } else { Cause::Follow };
        // The attempt counts toward the interval even if it fails before
        // `flow::snapshot` marks a start.
        let attempt_start = throttle.snapshot_started(&key);
        let session = daemon.vfs.sessions.session_id(&key);
        let reported = stopping_reported(&daemon, &key, cause);
        let snapshot = {
            let daemon = daemon.clone();
            let key = key.clone();
            // A trace of its own: no request asked for it.
            tokio::task::spawn_blocking(move || {
                tracing::info_span!("background snapshot")
                    .in_scope(|| super::flow::background_snapshot(&daemon, &key, cause))
            })
        };
        let result = match snapshot.await {
            Ok(result) => result,
            Err(err) => Err(DaemonError::internal(format!(
                "the snapshot panicked: {err}"
            ))),
        };
        let err = match result {
            Ok(()) => {
                if log.succeeded() {
                    eprintln!(
                        "jj-daemon: snapshotted workspace {} of repository {} again",
                        key.1, key.0
                    );
                }
                if let Some((session, received)) = reported {
                    session.stopping_covered(received);
                }
                retry = None;
                failed_stopping = None;
                #[cfg(test)]
                throttle.successes.send_modify(|successes| *successes += 1);
                continue;
            }
            Err(err) => err,
        };
        // A failed follow's interval and retry count from its end.
        let retry_from = if cause == Cause::Follow {
            throttle.snapshot_started(&key)
        } else {
            attempt_start
        };
        let helps = retry_helps(&daemon, &key, &err);
        if log.failed(&err) {
            let then = if helps && jjfsd_stops {
                "retrying every second while jjfsd stops"
            } else if helps {
                "retrying with backoff"
            } else {
                "waiting for jjfsd's next report"
            };
            eprintln!(
                "jj-daemon: cannot snapshot workspace {} of repository {}: {} ({}); {then}",
                key.1, key.0, err.message, err.reason
            );
        }
        retry = helps.then(|| {
            let delay = if jjfsd_stops {
                STOPPING_RETRY
            } else {
                retry.map_or(FIRST_RETRY, |(delay, _, _)| next_retry(delay))
            };
            (delay, retry_from, cause)
        });
        failed_stopping = jjfsd_stops.then_some((attempt_start, session));
        #[cfg(test)]
        throttle.failures.send_modify(|failures| *failures += 1);
    }
}

/// How long jj-daemon, when it stops, waits for the final snapshots of the
/// workspaces jjfsd serves before it ends the `Control` streams.
pub(crate) const FINAL_SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(20);

/// What becomes of the writes a stop leaves without a snapshot: jjfsd keeps
/// the mount when its `Control` stream ends, and reports the workspace dirty
/// again once it attaches to the next jj-daemon.
const WRITES_KEPT: &str = "writes since its last snapshot are not recorded yet: jjfsd keeps them, \
                           and the next jj-daemon records them, unless jjfsd stops first";

/// The workspace's session, with the number of its jjfsd's reports so far
/// that it is stopping: a snapshot for `cause` that starts now covers them.
/// `None` for a follow, which may succeed without asking jjfsd for its
/// writes: a report that came too late to be its cause wakes the task again.
fn stopping_reported(
    daemon: &Daemon,
    key: &WorkspaceKey,
    cause: Cause,
) -> Option<(Arc<super::control::Session>, u64)> {
    if cause == Cause::Follow {
        return None;
    }
    let session = daemon.vfs.sessions.current(key)?;
    let received = session.stopping_received();
    Some((session, received))
}

/// When jj-daemon stops, before the `Control` streams end: snapshots every
/// workspace a jjfsd is attached to, all at once, without waiting for the
/// interval or a retry's backoff. A write without a snapshot isn't lost when
/// jj-daemon stops alone: jjfsd keeps the mount and its writes, and the next
/// jj-daemon records them. But if jjfsd stops before that (logging out stops
/// both), they go to its `lost-*` directory. Then does the same for each
/// jjfsd that attached (again) meanwhile, and waits for one that is
/// attaching.
///
/// A jjfsd that is stopping too (`WorkspaceDirty` with `stopping`) waits for
/// one more snapshot, which the workspace's snapshot task makes: this waits
/// until a snapshot that started after its last report succeeds, or it
/// detaches. It doesn't wait for the detach itself, as a process that still
/// uses the mount can delay that for long. Reports without `stopping` aren't
/// waited for: continuous writes would hold up every stop.
///
/// Each snapshot waits for the workspace's command lock, so for a command or
/// snapshot in flight. `timeout` covers that wait too, since the lock's
/// holder may itself wait for a jjfsd that never answers. Gives up on the
/// snapshots still running after it; a failed or abandoned one is logged.
/// Called on jj-daemon's runtime.
pub(crate) async fn final_snapshots(daemon: &Arc<Daemon>, timeout: Duration) {
    let deadline = tokio::time::Instant::now() + timeout;
    let mut seen = HashSet::new();
    let mut attaching = daemon.vfs.sessions.subscribe_attaching();
    loop {
        // Read before the sessions: one that is done attaching is in them.
        let some_attaching = *attaching.borrow_and_update() > 0;
        let mut sessions = daemon.vfs.sessions.attached();
        sessions.retain(|session| seen.insert(session.clone()));
        if sessions.is_empty() {
            if !some_attaching {
                let owed = daemon.vfs.sessions.owed_stopping_snapshots();
                if owed.is_empty() {
                    return;
                }
                let settled = futures::future::join_all(
                    owed.iter().map(|(_, session)| session.stopping_settled()),
                );
                if tokio::time::timeout_at(deadline, settled).await.is_err() {
                    for (key, _) in daemon.vfs.sessions.owed_stopping_snapshots() {
                        eprintln!(
                            "jj-daemon: stopping without the last snapshot of workspace {} of \
                             repository {}, whose jjfsd is stopping too: writes since its last \
                             snapshot are not recorded, and the next jjfsd start moves them to \
                             its lost-* directory",
                            key.1, key.0
                        );
                    }
                    return;
                }
                continue;
            }
            let attached = attaching.wait_for(|count| *count == 0);
            if tokio::time::timeout_at(deadline, attached).await.is_err() {
                eprintln!(
                    "jj-daemon: stopping while a jjfsd is still attaching; writes it holds are \
                     not recorded yet: it keeps them, and the next jj-daemon records them, unless \
                     jjfsd stops first"
                );
                return;
            }
            continue;
        }
        let snapshots = sessions
            .into_iter()
            .map(|(key, _)| final_snapshot(daemon, key, deadline, timeout));
        futures::future::join_all(snapshots).await;
        if tokio::time::Instant::now() >= deadline {
            return;
        }
    }
}

/// One workspace's snapshot for [`final_snapshots`], until `deadline`,
/// which is `timeout` after the stop began.
async fn final_snapshot(
    daemon: &Arc<Daemon>,
    key: WorkspaceKey,
    deadline: tokio::time::Instant,
    timeout: Duration,
) {
    let reported = stopping_reported(daemon, &key, Cause::Dirty);
    let snapshot = {
        let daemon = daemon.clone();
        let key = key.clone();
        tokio::task::spawn_blocking(move || {
            super::flow::background_snapshot(&daemon, &key, Cause::Dirty)
        })
    };
    let failure = match tokio::time::timeout_at(deadline, snapshot).await {
        Ok(Ok(Ok(()))) => {
            if let Some((session, received)) = reported {
                session.stopping_covered(received);
            }
            return;
        }
        Ok(Ok(Err(err))) => format!("{} ({})", err.message, err.reason),
        Ok(Err(err)) => format!("the snapshot panicked: {err}"),
        Err(_) => format!(
            "no snapshot within {timeout:?}, because jjfsd didn't answer or a command in the \
             workspace ran longer"
        ),
    };
    eprintln!(
        "jj-daemon: stopping without a final snapshot of workspace {} of repository {}: \
         {failure}; {WRITES_KEPT}",
        key.1, key.0
    );
}

/// Whether to retry a snapshot that failed with `err` rather than wait for
/// jjfsd's next report. Waiting is safe only when jjfsd will report the
/// next write: when no jjfsd is attached any more (jjfsd reports the
/// workspace dirty again once it attaches, if it holds changes), and when
/// jjfsd's writes can't be recorded as they are, which is known only from
/// a snapshot result, so after jjfsd started a snapshot walk and re-armed
/// its report. jjfsd re-arms it at no other point, so a failure before the
/// walk (say, `VFS_NOT_SERVED` while the registry is being edited) is
/// retried.
fn retry_helps(daemon: &Daemon, key: &WorkspaceKey, err: &DaemonError) -> bool {
    if daemon.vfs.sessions.served_root(key).is_none() {
        return false;
    }
    !matches!(
        err.reason,
        "VFS_INVALID_SNAPSHOT" | super::flow::UNKNOWN_BASE
    )
}

/// What the snapshot task last logged, so that a failure that repeats is
/// logged once.
#[derive(Default)]
struct FailureLog {
    /// The reason and message of the last failure, while snapshots fail.
    last: Option<(&'static str, String)>,
}

impl FailureLog {
    /// Records a failure; whether to log it: not if it repeats the last.
    fn failed(&mut self, err: &DaemonError) -> bool {
        let failure = (err.reason, err.message.clone());
        if self.last.as_ref() == Some(&failure) {
            return false;
        }
        self.last = Some(failure);
        true
    }

    /// Records a success; whether to log it: only after failures.
    fn succeeded(&mut self) -> bool {
        self.last.take().is_some()
    }
}

/// Removes the snapshot task's wake-ups when the task ends, so that the
/// next report or follow starts a new task. After a panic, starts a new
/// task at once, which snapshots at the 2 s mark: the panic may have lost
/// a report, and jjfsd sends none for new writes until a snapshot walk
/// starts.
struct TaskGuard {
    daemon: Arc<Daemon>,
    key: WorkspaceKey,
    wake_ups: Arc<Wake>,
}

impl Drop for TaskGuard {
    fn drop(&mut self) {
        let panicked = std::thread::panicking();
        let throttle = &self.daemon.vfs.throttle;
        if panicked {
            eprintln!(
                "jj-daemon: the snapshot task of workspace {} of repository {} panicked; a new \
                 one snapshots in {SNAPSHOT_INTERVAL:?}",
                self.key.1, self.key.0
            );
            // The new task waits for the interval, so that a task that
            // keeps panicking doesn't spin.
            let now = throttle
                .clock
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .now();
            throttle
                .last_start
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(self.key.clone(), now);
        }
        let mut wakes = throttle
            .wakes
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if !wakes
            .get(&self.key)
            .is_some_and(|current| Arc::ptr_eq(current, &self.wake_ups))
        {
            return;
        }
        wakes.remove(&self.key);
        if panicked && tokio::runtime::Handle::try_current().is_ok() {
            let wake_ups = Arc::new(Wake::default());
            wake_ups.dirty.notify_one();
            tokio::spawn(snapshot_task(
                self.daemon.clone(),
                self.key.clone(),
                wake_ups.clone(),
            ));
            wakes.insert(self.key.clone(), wake_ups);
            #[cfg(test)]
            throttle.failures.send_modify(|failures| *failures += 1);
        }
    }
}

#[cfg(test)]
mod tests;
