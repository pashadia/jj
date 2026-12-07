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
//! [`SNAPSHOT_INTERVAL`], and on the head watcher's follows, at once.
//!
//! When jjfsd reports that a workspace is dirty, jj-daemon snapshots it at
//! once if the workspace's last snapshot (a command's or one of these)
//! started at least `SNAPSHOT_INTERVAL` ago, and otherwise when that much
//! time has passed. Reports that arrive meanwhile make one snapshot. A
//! failed snapshot is retried after 1 s, 2 s, 4 s and so on, up to 30 s
//! apart, until one succeeds. These
//! snapshots take the workspace's command lock, so they never run during a
//! command.
//!
//! When the head watcher sees another machine's operation, the same task
//! snapshots (and so follows `@`) at once, without waiting for the
//! interval: the interval batches a burst of local writes, and a follow
//! has no reason to wait. A report waiting for the interval meanwhile is
//! covered by that snapshot. A follow still waits while a failed snapshot's
//! retry backs off, and while a command runs.
//!
//! The watcher wakes the task at most once per new set of operation heads,
//! so follows make at most one snapshot per head-poll interval (1 s by
//! default, at least 0.1 s). That bound is reached when two mounts of the
//! workspace are both written to: each follow snapshot publishes the
//! mount's writes, which wakes the other mount's watcher.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use std::time::Instant;

use tokio::sync::Notify;

use super::WorkspaceKey;
use crate::service::Daemon;

/// The shortest time between the start of a workspace's last snapshot and
/// that of a snapshot jjfsd's `WorkspaceDirty` causes. Follows don't wait
/// for it.
pub(crate) const SNAPSHOT_INTERVAL: Duration = Duration::from_secs(2);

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
    /// When each workspace's last snapshot started.
    last_start: Mutex<HashMap<WorkspaceKey, Instant>>,
    /// The wake-ups of each workspace's snapshot task.
    wakes: Mutex<HashMap<WorkspaceKey, Arc<Wake>>>,
}

impl Default for Throttle {
    fn default() -> Self {
        Self {
            clock: Mutex::new(Arc::new(TokioClock)),
            last_start: Mutex::default(),
            wakes: Mutex::default(),
        }
    }
}

impl Throttle {
    /// Replaces the clock, before any snapshot.
    #[cfg(test)]
    pub(crate) fn set_clock(&self, clock: Arc<dyn Clock>) {
        *self.clock.lock().expect("clock lock") = clock;
    }

    /// The time source of the throttle and of the head watchers.
    pub(crate) fn clock(&self) -> Arc<dyn Clock> {
        self.clock.lock().expect("clock lock").clone()
    }

    /// Records that a snapshot of the workspace starts now.
    pub(crate) fn snapshot_started(&self, key: &WorkspaceKey) {
        let now = self.clock().now();
        self.last_start
            .lock()
            .expect("last start lock")
            .insert(key.clone(), now);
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
    /// snapshot task, which waits for the interval. Called on jj-daemon's
    /// runtime.
    pub(crate) fn workspace_dirty(&self, daemon: &Arc<Daemon>, key: &WorkspaceKey) {
        // Stores a permit if the task isn't waiting: reports coalesce, and
        // none is lost.
        self.wake(daemon, key).dirty.notify_one();
    }

    /// The head watcher saw an operation the working copy doesn't record:
    /// wakes the workspace's snapshot task, which snapshots (and follows
    /// `@`) without waiting for the interval. Called on jj-daemon's
    /// runtime.
    pub(crate) fn workspace_follow(&self, daemon: &Arc<Daemon>, key: &WorkspaceKey) {
        self.wake(daemon, key).follow.notify_one();
    }
}

/// The wake-ups of a workspace's snapshot task.
#[derive(Default)]
struct Wake {
    /// jjfsd's `WorkspaceDirty`: snapshot, throttled.
    dirty: Notify,
    /// The head watcher: snapshot at once.
    follow: Notify,
}

/// Snapshots the workspace whenever it is dirty, throttled, and whenever
/// the head watcher asks, at once.
async fn snapshot_task(daemon: Arc<Daemon>, key: WorkspaceKey, wake_ups: Arc<Wake>) {
    let mut stopping = daemon.vfs.stopping.subscribe();
    // The delay before retrying a failed snapshot, and when that attempt
    // started, if the last one failed.
    let mut retry: Option<(Duration, Instant)> = None;
    loop {
        let wake = match retry {
            None => futures::future::Either::Left(wake_ups.dirty.notified()),
            Some((delay, start)) => {
                // From the start of the failed attempt, which may have
                // failed before `flow::snapshot` marked a start.
                futures::future::Either::Right(
                    daemon.vfs.throttle.clock().sleep_until(start + delay),
                )
            }
        };
        // A follow doesn't cut a retry's backoff short.
        let mut follow = false;
        tokio::select! {
            () = wake => {}
            () = wake_ups.follow.notified(), if retry.is_none() => follow = true,
            // jj-daemon stops.
            _ = stopping.wait_for(|stopping| *stopping) => return,
        }
        let throttle = &daemon.vfs.throttle;
        // A command's snapshot may start meanwhile and move the mark; a
        // follow ends the wait.
        while !follow && let Some(last) = throttle.last_start(&key) {
            let due = last + SNAPSHOT_INTERVAL;
            let clock = throttle.clock();
            if clock.now() >= due {
                break;
            }
            tokio::select! {
                () = clock.sleep_until(due) => {}
                () = wake_ups.follow.notified() => follow = true,
            }
        }
        // This snapshot covers every report and follow until now.
        futures::FutureExt::now_or_never(wake_ups.dirty.notified());
        futures::FutureExt::now_or_never(wake_ups.follow.notified());
        let attempt_start = throttle.clock().now();
        let snapshot = {
            let daemon = daemon.clone();
            let key = key.clone();
            tokio::task::spawn_blocking(move || super::flow::background_snapshot(&daemon, &key))
        };
        let failure = match snapshot.await {
            Ok(Ok(())) => None,
            Ok(Err(err)) => Some(err.message),
            Err(err) => Some(format!("the snapshot panicked: {err}")),
        };
        retry = failure.map(|message| {
            let delay = retry.map_or(FIRST_RETRY, |(delay, _)| next_retry(delay));
            eprintln!(
                "jj-daemon: cannot snapshot workspace {} of repository {}: {message}; retrying in \
                 {delay:?}",
                key.1, key.0
            );
            (delay, attempt_start)
        });
    }
}

#[cfg(test)]
mod tests;
