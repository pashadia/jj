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

//! The head watcher: an attached mount follows operations that other
//! machines (or other mounts of the workspace) publish, without a command.
//!
//! While jjfsd is attached to a workspace, one task polls the repository's
//! operation heads ([`HeadPoll`]: by default every [`HEAD_POLL_INTERVAL`]
//! on a local repository, every [`REMOTE_HEAD_POLL_INTERVAL`] with any other
//! operation-heads store). A poll reads only the operation heads and then
//! the operation the working copy records (R's operation, from its state
//! file, which is replaced atomically): it loads no repository and takes no
//! lock, so a slow store never holds up a command. With jj-server, the
//! heads come from one read-only `GetOpHeads`: the poll neither asks
//! jj-server to reconcile divergent heads nor sends the writes a command in
//! this process has staged, and it doesn't wait for their flush.
//!
//! When the heads are not just R's operation, and one of them is not among
//! the heads it last acted on, the watcher wakes the workspace's snapshot
//! task, as jjfsd's `WorkspaceDirty` does ([`super::throttle`]) but without
//! waiting for the 2 s snapshot interval: under the command lock, that
//! snapshot records the mount's writes, merging them into the current `@`,
//! and checks `@`'s tree out on jjfsd. Its own operations, and a command's,
//! move R to the head, so they don't wake it again; heads it already acted
//! on (say, concurrent operations nothing merged) don't either, so an idle
//! mount never loops. A poll may be stale by the time the snapshot gets the
//! command lock (a command that was publishing has moved R to the head
//! since): a wake from the watcher alone then reads the heads again, and
//! asks jjfsd for nothing if the working copy is settled at the head (see
//! [`super::flow::background_snapshot`]).
//!
//! A poll that fails, or doesn't return within [`HEAD_POLL_TIMEOUT`], is
//! retried after twice the delay, up to [`super::throttle::MAX_RETRY`]; no
//! poll of a workspace starts while one that timed out still runs, even one
//! that an earlier session's watcher started, so that reconnects during a
//! store outage don't pile up blocking threads. The task ends when jjfsd
//! detaches (its session closes) or jj-daemon stops, without waiting for a
//! poll in flight.
//!
//! Without jj-server, the operation heads come from the repository's
//! `OpHeadsStore`. With jj-server, each poll is a call to the server, on the
//! process's pooled connection; a subscription from jj-server should replace
//! the polling. Divergent heads the poll sees are new heads, so it wakes the
//! snapshot task, which reads the heads through the store and loads the
//! repository at head, and so reconciles them as any command does.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use jj_lib::op_store::OperationId;
use jj_lib::repo::RepoLoader;
use jj_server_lib::op_heads_store::JjServerOpHeadsStore;
use jj_server_lib::util::JjServerConfig;
use pollster::FutureExt as _;

use super::WorkspaceKey;
use crate::service::Daemon;

/// How often an attached workspace's watcher reads the operation heads of
/// a local repository (the simple operation-heads store).
pub(crate) const HEAD_POLL_INTERVAL: Duration = Duration::from_secs(1);

/// How often it reads them from any other operation-heads store, where a
/// read may be a call to a server.
pub(crate) const REMOTE_HEAD_POLL_INTERVAL: Duration = Duration::from_secs(5);

/// How long a read of the operation heads may take before the watcher
/// gives up on it, and backs off.
pub(crate) const HEAD_POLL_TIMEOUT: Duration = Duration::from_secs(5);

/// How long a read of jj-server's operation heads may run before it gives
/// up on its own. The watcher stops waiting after [`HEAD_POLL_TIMEOUT`] and
/// backs off, but the read holds the workspace's one reading slot until it
/// ends; this bound frees the slot well before a frozen server's HTTP/2
/// keepalive would. Twice the poll's timeout, since the read may make two
/// attempts (the second directly, when jj-server-daemon's connection
/// failed).
pub(crate) const HEAD_READ_TIMEOUT: Duration = Duration::from_secs(2 * HEAD_POLL_TIMEOUT.as_secs());

/// How often the head watchers poll the operation heads.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum HeadPoll {
    /// No head watchers: a mount follows operations published elsewhere at
    /// its next command, snapshot or `jj workspace fetch`.
    Off,
    /// Every this long.
    Every(Duration),
    /// Every second on a local repository, every 5 s with any other
    /// operation-heads store.
    #[default]
    Auto,
}

/// The poll interval of `HeadPoll::Auto` with the operation-heads store
/// named `store_name`.
fn default_interval(store_name: &str) -> Duration {
    if store_name == jj_lib::simple_op_heads_store::SimpleOpHeadsStore::NAME {
        HEAD_POLL_INTERVAL
    } else {
        REMOTE_HEAD_POLL_INTERVAL
    }
}

/// The watchers' settings and bookkeeping.
#[derive(Default)]
pub(crate) struct Watchers {
    /// How often to poll.
    poll: Mutex<HeadPoll>,
    /// How many watcher tasks run.
    running: Arc<AtomicUsize>,
    /// Per workspace, whether a read of its operation heads runs. It
    /// outlives the watcher that started the read: a later session's
    /// watcher waits for it too.
    reading: Mutex<HashMap<WorkspaceKey, Arc<AtomicBool>>>,
    /// Makes reads of the operation heads hang, for tests.
    #[cfg(test)]
    pub(crate) hang: Hang,
    /// How many polls were skipped because a read still ran, for tests.
    #[cfg(test)]
    pub(crate) skipped: AtomicUsize,
    /// How many times the watchers woke a snapshot task, for tests.
    #[cfg(test)]
    pub(crate) woke: AtomicUsize,
}

/// Makes reads of the operation heads hang while held.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct Hang {
    hung: Mutex<bool>,
    released: std::sync::Condvar,
    entered: AtomicUsize,
}

#[cfg(test)]
impl Hang {
    /// Reads hang until the returned guard drops.
    pub(crate) fn hold(&self) -> impl Drop + '_ {
        struct Held<'a>(&'a Hang);
        impl Drop for Held<'_> {
            fn drop(&mut self) {
                *self.0.hung.lock().unwrap() = false;
                self.0.released.notify_all();
            }
        }
        *self.hung.lock().unwrap() = true;
        Held(self)
    }

    /// How many reads started.
    pub(crate) fn entered(&self) -> usize {
        self.entered.load(Ordering::SeqCst)
    }

    fn wait(&self) {
        self.entered.fetch_add(1, Ordering::SeqCst);
        let mut hung = self.hung.lock().unwrap();
        while *hung {
            hung = self.released.wait(hung).unwrap();
        }
    }
}

impl Watchers {
    /// Sets how often the watchers that start from now on poll.
    pub(crate) fn set(&self, poll: HeadPoll) {
        *self.poll.lock().expect("poll lock") = poll;
    }

    fn poll(&self) -> HeadPoll {
        *self.poll.lock().expect("poll lock")
    }

    /// The flag that tells whether a read of the operation heads of the
    /// workspace `key` runs.
    fn reading(&self, key: &WorkspaceKey) -> Arc<AtomicBool> {
        self.reading
            .lock()
            .expect("reading lock")
            .entry(key.clone())
            .or_default()
            .clone()
    }

    /// How many watcher tasks run.
    #[cfg(test)]
    pub(crate) fn running(&self) -> usize {
        self.running.load(Ordering::SeqCst)
    }
}

/// Counts a running watcher while it lives.
struct Running(Arc<AtomicUsize>);

impl Running {
    fn new(running: &Arc<AtomicUsize>) -> Self {
        running.fetch_add(1, Ordering::SeqCst);
        Self(running.clone())
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Holds a workspace's reading flag while a read of its operation heads
/// runs; it clears the flag when the read ends, panics, or never starts.
struct Reading(Arc<AtomicBool>);

impl Reading {
    /// Sets `flag`, unless a read already runs.
    fn start(flag: &Arc<AtomicBool>) -> Option<Self> {
        flag.compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .ok()
            .map(|_| Self(flag.clone()))
    }
}

impl Drop for Reading {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

/// Starts the watcher of the workspace `key`, whose jjfsd just attached,
/// unless watchers are off. It ends when `closed` becomes true (or its
/// session is dropped) or jj-daemon stops. Called on jj-daemon's runtime.
pub(crate) fn start(
    daemon: &Arc<Daemon>,
    key: &WorkspaceKey,
    closed: tokio::sync::watch::Receiver<bool>,
) {
    let interval = match daemon.vfs.heads.poll() {
        HeadPoll::Off => return,
        HeadPoll::Every(interval) => Some(interval),
        HeadPoll::Auto => None,
    };
    let running = Running::new(&daemon.vfs.heads.running);
    tokio::spawn(watch(
        daemon.clone(),
        key.clone(),
        closed,
        interval,
        running,
    ));
}

/// Where a workspace's watcher reads from, loaded on its first poll.
struct Source {
    repo_loader: RepoLoader,
    /// The backing workspace's working-copy state directory.
    state_path: std::path::PathBuf,
    /// The jj-server repository, if the operation heads are in one: they
    /// are read from it directly, not through the operation-heads store.
    server: Option<JjServerConfig>,
}

impl Source {
    fn load(daemon: &Daemon, key: &WorkspaceKey) -> Result<Self, String> {
        let workspace = jjfsd_proto::v1alpha::WorkspaceRef {
            repository_id: key.0.clone(),
            workspace_name: key.1.clone(),
        };
        let entry = super::registry_entry(daemon, &workspace)
            .map_err(|status| status.message().to_owned())?;
        let loaded =
            super::loaded(daemon, &workspace).map_err(|status| status.message().to_owned())?;
        Self::new(loaded.repo_loader.clone(), &entry.backing_root)
    }

    /// The source of the backing workspace at `backing_root`, whose
    /// repository `repo_loader` loads.
    fn new(repo_loader: RepoLoader, backing_root: &std::path::Path) -> Result<Self, String> {
        let server = if repo_loader.op_heads_store().name() == JjServerOpHeadsStore::name() {
            // Also in a workspace whose `.jj/repo` points to another one's.
            let store = backing_root.join(".jj").join("repo").join("store");
            let config = JjServerConfig::load_from_store(&store).map_err(|err| {
                format!("cannot read the jj-server configuration of the repository: {err}")
            })?;
            Some(config)
        } else {
            None
        };
        Ok(Self {
            repo_loader,
            state_path: backing_root.join(".jj").join("working_copy"),
            server,
        })
    }
}

/// What a poll saw.
#[derive(Debug, PartialEq, Eq)]
struct Observed {
    /// The operation heads, sorted.
    heads: Vec<OperationId>,
    /// The operation the working copy records (R's).
    recorded: OperationId,
}

/// Whether a poll that saw `observed` should wake the snapshot task, which
/// last acted on `acted_on`: when the heads are not just R's operation, and
/// one of them is new to the task. Heads that only lost some of those it
/// acted on are no new operation: the simple operation-heads store writes a
/// new head before it removes the old one, so a poll can catch a publish
/// half done and see both; the next poll, while the snapshot that the first
/// one woke hasn't moved R yet, sees only the new head, which that
/// snapshot loads already.
fn should_reconcile(observed: &Observed, acted_on: Option<&[OperationId]>) -> bool {
    observed.heads != [observed.recorded.clone()]
        && acted_on
            .is_none_or(|acted_on| observed.heads.iter().any(|head| !acted_on.contains(head)))
}

/// Reads the operation heads, then R's operation, loading `source` first
/// if there is none. Takes no lock. Call from a blocking thread.
///
/// R only moves to a head, so R read after the heads is never behind them
/// unless the heads moved too: the next poll sees that. A command or a
/// snapshot between the two reads can make R newer than the heads read,
/// which costs one snapshot that changes nothing.
fn poll(
    daemon: &Daemon,
    key: &WorkspaceKey,
    source: Option<Arc<Source>>,
) -> Result<(Arc<Source>, Observed), String> {
    let source = match source {
        Some(source) => source,
        None => Arc::new(Source::load(daemon, key)?),
    };
    #[cfg(test)]
    daemon.vfs.heads.hang.wait();
    daemon.stats.head_poll();
    let mut heads = match &source.server {
        Some(config) => crate::server::read_op_heads(config, HEAD_READ_TIMEOUT),
        None => source
            .repo_loader
            .op_heads_store()
            .get_op_heads()
            .block_on()
            .map_err(Into::into),
    }
    .map_err(|err| format!("cannot read the operation heads: {err}"))?;
    heads.sort();
    let recorded = super::working_copy::recorded_operation_id(&source.state_path)
        .map_err(|err| format!("{}: {}", err.message, err.err))?;
    Ok((source, Observed { heads, recorded }))
}

type PollTask = tokio::task::JoinHandle<Result<(Arc<Source>, Observed), String>>;

/// The watcher task of workspace `key`. `interval` is `None` for
/// `HeadPoll::Auto`, until the first poll tells which store it reads.
async fn watch(
    daemon: Arc<Daemon>,
    key: WorkspaceKey,
    mut closed: tokio::sync::watch::Receiver<bool>,
    mut interval: Option<Duration>,
    _running: Running,
) {
    let mut stopping = daemon.vfs.stopping.subscribe();
    let mut source: Option<Arc<Source>> = None;
    let mut acted_on: Option<Vec<OperationId>> = None;
    let mut delay = interval.unwrap_or(HEAD_POLL_INTERVAL);
    // Set while a read runs, even one that timed out or that an earlier
    // session's watcher started: no other one starts until it ends, so that
    // a hung server doesn't pile up threads.
    let reading = daemon.vfs.heads.reading(&key);
    loop {
        let clock = daemon.vfs.throttle.clock();
        let due = clock.now() + delay;
        tokio::select! {
            () = clock.sleep_until(due) => {}
            // jj-daemon stops.
            _ = stopping.wait_for(|stopping| *stopping) => return,
            // jjfsd detaches, or attaches again (a new watcher takes over).
            _ = closed.wait_for(|closed| *closed) => return,
        }
        let base = interval.unwrap_or(HEAD_POLL_INTERVAL);
        let backoff = |delay: Duration| (delay * 2).min(super::throttle::MAX_RETRY.max(base));
        let log = |message: &str, delay: Duration| {
            eprintln!(
                "jj-daemon: cannot watch the operation heads of workspace {} of repository {}: \
                 {message}; retrying in {delay:?}",
                key.1, key.0
            );
        };
        let Some(read) = Reading::start(&reading) else {
            #[cfg(test)]
            daemon.vfs.heads.skipped.fetch_add(1, Ordering::SeqCst);
            delay = backoff(delay);
            log(
                "the last read of the operation heads hasn't returned",
                delay,
            );
            continue;
        };
        let mut task: PollTask = {
            let daemon = daemon.clone();
            let key = key.clone();
            let source = source.take();
            tokio::task::spawn_blocking(move || {
                let _read = read;
                poll(&daemon, &key, source)
            })
        };
        let deadline = clock.now() + HEAD_POLL_TIMEOUT;
        // Never waits for the read when the watcher ends.
        let polled = tokio::select! {
            polled = &mut task => polled,
            // The read goes on, and `reading` stays set until it ends.
            () = clock.sleep_until(deadline) => {
                delay = backoff(delay);
                log(&format!("no answer within {HEAD_POLL_TIMEOUT:?}"), delay);
                continue;
            }
            _ = stopping.wait_for(|stopping| *stopping) => return,
            _ = closed.wait_for(|closed| *closed) => return,
        };
        match polled {
            Ok(Ok((polled_source, observed))) => {
                let interval = *interval.get_or_insert_with(|| {
                    default_interval(polled_source.repo_loader.op_heads_store().name())
                });
                source = Some(polled_source);
                delay = interval;
                // A watcher whose session closed meanwhile leaves it to the
                // next one.
                // A follow that was skipped is due again, for the same heads.
                if daemon.vfs.take_follow_skipped(&key) {
                    acted_on = None;
                }
                // Settled at the head: the heads acted on are history, and
                // must not hide one of them should it come back.
                if observed.heads == [observed.recorded.clone()] {
                    acted_on = None;
                }
                if !*closed.borrow() && should_reconcile(&observed, acted_on.as_deref()) {
                    acted_on = Some(observed.heads);
                    #[cfg(test)]
                    daemon.vfs.heads.woke.fetch_add(1, Ordering::SeqCst);
                    daemon.vfs.workspace_follow(&daemon, &key);
                }
            }
            failed => {
                // The source is loaded again: the registry or the workspace
                // may have changed.
                let message = match failed {
                    Ok(Err(message)) => message,
                    Err(err) => format!("the read panicked: {err}"),
                    Ok(Ok(_)) => unreachable!(),
                };
                delay = backoff(delay);
                log(&message, delay);
            }
        }
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod server_tests;
