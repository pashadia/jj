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
//! [`SNAPSHOT_INTERVAL`].
//!
//! When jjfsd reports that a workspace is dirty, jj-daemon snapshots it at
//! once if the workspace's last snapshot (a command's or one of these)
//! started at least `SNAPSHOT_INTERVAL` ago, and otherwise when that much
//! time has passed. Reports that arrive meanwhile make one snapshot. A
//! failed snapshot is retried after 1 s, 2 s, 4 s and so on, up to 30 s
//! apart, until one succeeds. These
//! snapshots take the workspace's command lock, so they never run during a
//! command.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use std::time::Instant;

use tokio::sync::Notify;

use super::WorkspaceKey;
use crate::service::Daemon;

/// The shortest time between the starts of two snapshots of a workspace
/// that jjfsd's `WorkspaceDirty` causes.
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
    /// The wake-up of each workspace's snapshot task.
    dirty: Mutex<HashMap<WorkspaceKey, Arc<Notify>>>,
}

impl Default for Throttle {
    fn default() -> Self {
        Self {
            clock: Mutex::new(Arc::new(TokioClock)),
            last_start: Mutex::default(),
            dirty: Mutex::default(),
        }
    }
}

impl Throttle {
    /// Replaces the clock, before any snapshot.
    #[cfg(test)]
    pub(crate) fn set_clock(&self, clock: Arc<dyn Clock>) {
        *self.clock.lock().expect("clock lock") = clock;
    }

    fn clock(&self) -> Arc<dyn Clock> {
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

    /// jjfsd reports that the workspace is dirty: wakes the workspace's
    /// snapshot task, starting it on first use. Called on jj-daemon's
    /// runtime.
    pub(crate) fn workspace_dirty(&self, daemon: &Arc<Daemon>, key: &WorkspaceKey) {
        let mut dirty = self.dirty.lock().expect("dirty lock");
        let notify = dirty.entry(key.clone()).or_insert_with(|| {
            let notify = Arc::new(Notify::new());
            tokio::spawn(snapshot_task(daemon.clone(), key.clone(), notify.clone()));
            notify
        });
        // Stores a permit if the task isn't waiting: reports coalesce, and
        // none is lost.
        notify.notify_one();
    }
}

/// Snapshots the workspace whenever it is dirty, throttled.
async fn snapshot_task(daemon: Arc<Daemon>, key: WorkspaceKey, dirty: Arc<Notify>) {
    let mut stopping = daemon.vfs.stopping.subscribe();
    // The delay before retrying a failed snapshot, and when that attempt
    // started, if the last one failed.
    let mut retry: Option<(Duration, Instant)> = None;
    // Whether the last snapshot failed because the working copy is stale:
    // then a report from jjfsd also wakes the task before the retry.
    let mut stale = false;
    loop {
        let wake = match retry {
            None => futures::future::Either::Left(dirty.notified()),
            Some((delay, start)) => {
                // From the start of the failed attempt, which may have
                // failed before `flow::snapshot` marked a start.
                futures::future::Either::Right(
                    daemon.vfs.throttle.clock().sleep_until(start + delay),
                )
            }
        };
        tokio::select! {
            () = wake => {}
            () = dirty.notified(), if stale => {}
            // jj-daemon stops.
            _ = stopping.wait_for(|stopping| *stopping) => return,
        }
        let throttle = &daemon.vfs.throttle;
        // A command's snapshot may start meanwhile and move the mark.
        while let Some(last) = throttle.last_start(&key) {
            let due = last + SNAPSHOT_INTERVAL;
            let clock = throttle.clock();
            if clock.now() >= due {
                break;
            }
            clock.sleep_until(due).await;
        }
        // This snapshot covers every report until now.
        futures::FutureExt::now_or_never(dirty.notified());
        let attempt_start = throttle.clock().now();
        let snapshot = {
            let daemon = daemon.clone();
            let key = key.clone();
            tokio::task::spawn_blocking(move || super::flow::background_snapshot(&daemon, &key))
        };
        let (failure, is_stale) = match snapshot.await {
            Ok(Ok(())) => (None, false),
            Ok(Err(err)) => (Some(err.message), err.reason == "VFS_STALE"),
            Err(err) => (Some(format!("the snapshot panicked: {err}")), false),
        };
        stale = is_stale;
        if is_stale && let Some(message) = failure {
            // Another machine moved `@`'s tree away from the one jjfsd
            // serves: retrying fails the same way until that changes (the
            // other machine undoes it, or this one fetches). So retry only
            // every 30 s, and at once on jjfsd's next `WorkspaceDirty` (a
            // later write: jjfsd re-arms its report at every snapshot walk).
            eprintln!(
                "jj-daemon: cannot snapshot workspace {} of repository {}: {message}; retrying in \
                 {MAX_RETRY:?} or at the next change",
                key.1, key.0
            );
            retry = Some((MAX_RETRY, attempt_start));
            continue;
        }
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
