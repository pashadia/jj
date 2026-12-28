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

//! jj-daemon's counters: file content read from the backend for jjfsd,
//! reads served from the content cache, the `VfsObjects` requests that
//! reached jj-daemon, and the calls it made to jj-server for them.
//!
//! The counters are always on and only grow, except
//! `stalled_calls_running`. `DebugService.GetStats`
//! (`jj-daemon debug stats`) reads them; a test reads them before and after
//! some work in a mount and takes the difference.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use jj_daemon_api::debug_v1alpha as debug;
use tonic::Request;
use tonic::Response;
use tonic::Status;

use crate::service::Services;
use crate::vfs::command_lock::CommandGuard;
use crate::vfs::command_lock::CommandLock;
use crate::vfs::command_lock::NotTaken;
use crate::vfs::command_lock::Wait;

/// How many paths [`Stats`] counts fetches (and, apart, cache hits) of one
/// by one. Those of other paths go to one shared counter, so that the map
/// stays small.
pub(crate) const MAX_FETCH_PATHS: usize = 10_000;

/// The `VfsObjects` methods and the content socket's requests, as
/// `vfs_requests` names them.
#[derive(Clone, Copy, Debug)]
pub(crate) enum VfsRequest {
    Hello,
    ListWorkspaces,
    ReadTree,
    StatFile,
    ReadFile,
    WriteFile,
    ReadSymlink,
    WriteSymlink,
    /// A request on the content socket, whatever its answer.
    OpenContent,
    /// Not a request: an `OpenContent` answered with a descriptor.
    ContentHandoff,
}

impl VfsRequest {
    const ALL: [Self; 10] = [
        Self::Hello,
        Self::ListWorkspaces,
        Self::ReadTree,
        Self::StatFile,
        Self::ReadFile,
        Self::WriteFile,
        Self::ReadSymlink,
        Self::WriteSymlink,
        Self::OpenContent,
        Self::ContentHandoff,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::Hello => "hello",
            Self::ListWorkspaces => "list_workspaces",
            Self::ReadTree => "read_tree",
            Self::StatFile => "stat_file",
            Self::ReadFile => "read_file",
            Self::WriteFile => "write_file",
            Self::ReadSymlink => "read_symlink",
            Self::WriteSymlink => "write_symlink",
            Self::OpenContent => "open_content",
            Self::ContentHandoff => "content_handoffs",
        }
    }
}

/// Operations asked of jj-server's client library, as `backend_ops` names
/// them. Not RPCs: the library answers staged objects itself, and a size
/// lookup may read several pages.
#[derive(Clone, Copy, Debug)]
pub(crate) enum BackendOp {
    /// A tree's file sizes.
    TreeSizes,
    /// A stream of a file's content.
    FileStream,
    /// A symlink's target.
    Symlink,
}

impl BackendOp {
    const ALL: [Self; 3] = [Self::TreeSizes, Self::FileStream, Self::Symlink];

    fn name(self) -> &'static str {
        match self {
            Self::TreeSizes => "tree_sizes",
            Self::FileStream => "file_streams",
            Self::Symlink => "symlinks",
        }
    }
}

/// How a request's wait for a file in the content cache ended, as
/// `demand_reads` names it.
#[derive(Clone, Copy, Debug)]
pub(crate) enum DemandRead {
    /// Already downloaded.
    Hit,
    /// Its download was running.
    Joined,
    /// The request started its download.
    Miss,
    /// The download failed.
    Failed,
    /// The requester went away first.
    Cancelled,
}

impl DemandRead {
    const ALL: [Self; 5] = [
        Self::Hit,
        Self::Joined,
        Self::Miss,
        Self::Failed,
        Self::Cancelled,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::Hit => "hit",
            Self::Joined => "joined",
            Self::Miss => "miss",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
}

/// What happened in the cache of `ReadTree` answers, as `tree_answers`
/// names it.
#[derive(Clone, Copy, Debug)]
pub(crate) enum TreeAnswer {
    Hit,
    Miss,
    Evicted,
}

impl TreeAnswer {
    const ALL: [Self; 3] = [Self::Hit, Self::Miss, Self::Evicted];

    fn name(self) -> &'static str {
        match self {
            Self::Hit => "hit",
            Self::Miss => "miss",
            Self::Evicted => "evicted",
        }
    }
}

/// How a claim that moves a workspace's record ended, as `publishes` names
/// it.
#[derive(Clone, Copy, Debug)]
pub(crate) enum ClaimEnd {
    Published,
    /// An earlier attempt whose answer was lost had published it.
    PublishedEarlier,
    MovedAtCheck,
    MovedAtPublish,
}

impl ClaimEnd {
    const ALL: [Self; 4] = [
        Self::Published,
        Self::PublishedEarlier,
        Self::MovedAtCheck,
        Self::MovedAtPublish,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::Published => "published",
            Self::PublishedEarlier => "published_earlier",
            Self::MovedAtCheck => "moved_at_check",
            Self::MovedAtPublish => "moved_at_publish",
        }
    }
}

/// Why jj-daemon took a snapshot on its own, as `background_snapshots`
/// names it.
#[derive(Clone, Copy, Debug)]
pub(crate) enum BackgroundSnapshot {
    Dirty,
    Follow,
    /// A follow that found the working copy at the head already.
    FollowSettled,
}

impl BackgroundSnapshot {
    const ALL: [Self; 3] = [Self::Dirty, Self::Follow, Self::FollowSettled];

    fn name(self) -> &'static str {
        match self {
            Self::Dirty => "dirty",
            Self::Follow => "follow",
            Self::FollowSettled => "follow_settled",
        }
    }
}

/// Counters of code that runs without a handle on its jj-daemon (claims and
/// repository loads), for the whole process: [`PROCESS`].
#[derive(Debug, Default)]
pub(crate) struct ProcessCounters {
    publishes: [AtomicU64; ClaimEnd::ALL.len()],
    ancestry_checks: AtomicU64,
    ancestry_operations_read: AtomicU64,
    head_loads: AtomicU64,
    head_merges: AtomicU64,
}

/// The process's [`ProcessCounters`]. Tests share it: they assert deltas
/// (after minus before, at least the expected count), never absolute values.
pub(crate) static PROCESS: ProcessCounters = ProcessCounters {
    publishes: [const { AtomicU64::new(0) }; ClaimEnd::ALL.len()],
    ancestry_checks: AtomicU64::new(0),
    ancestry_operations_read: AtomicU64::new(0),
    head_loads: AtomicU64::new(0),
    head_merges: AtomicU64::new(0),
};

impl ProcessCounters {
    /// Counts a claim that ended as `publish` says. A claim whose jj-server
    /// call failed is not counted.
    pub(crate) fn publish(&self, publish: ClaimEnd) {
        self.publishes[publish as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// Counts an ancestry walk of a claim's check that read `operations`.
    pub(crate) fn ancestry_check(&self, operations: u64) {
        self.ancestry_checks.fetch_add(1, Ordering::Relaxed);
        self.ancestry_operations_read
            .fetch_add(operations, Ordering::Relaxed);
    }

    /// Counts a repository load at the operation heads: for a command, a
    /// query or a snapshot, a reload of the head during a command, a snapshot
    /// or an attach, the load that records lost writes, and the load for a
    /// workspace's info.
    pub(crate) fn head_load(&self) {
        self.head_loads.fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        THREAD_HEADS.with(|heads| heads.set((heads.get().0 + 1, heads.get().1)));
    }

    /// Counts a merge of divergent operations: at a load counted by
    /// [`Self::head_load`], a fetch, or a snapshot or command whose head
    /// moved.
    pub(crate) fn head_merge(&self) {
        self.head_merges.fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        THREAD_HEADS.with(|heads| heads.set((heads.get().0, heads.get().1 + 1)));
    }
}

#[cfg(test)]
thread_local! {
    /// This thread's calls of [`ProcessCounters::head_load`] and
    /// [`ProcessCounters::head_merge`], for tests that count their own
    /// loads exactly while other tests load too.
    pub(crate) static THREAD_HEADS: std::cell::Cell<(u64, u64)> =
        const { std::cell::Cell::new((0, 0)) };
}

/// Reads of file content from the backend: how many, and how many bytes.
#[derive(Debug, Default)]
pub(crate) struct FetchCounter {
    count: AtomicU64,
    bytes: AtomicU64,
}

impl FetchCounter {
    /// Counts `bytes` more bytes read.
    pub(crate) fn add_bytes(&self, bytes: u64) {
        self.bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    fn counts(&self) -> debug::FetchCounts {
        debug::FetchCounts {
            count: self.count.load(Ordering::Relaxed),
            bytes: self.bytes.load(Ordering::Relaxed),
        }
    }
}

/// Counters by repo path, for at most `max_paths` paths, and one for the
/// paths beyond.
#[derive(Debug)]
struct PathCounters {
    by_path: Mutex<HashMap<String, Arc<FetchCounter>>>,
    max_paths: usize,
    other: Arc<FetchCounter>,
}

impl PathCounters {
    fn new(max_paths: usize) -> Self {
        Self {
            by_path: Mutex::default(),
            max_paths,
            other: Arc::default(),
        }
    }

    /// Counts one more for `repo_path`, and returns its counter.
    fn count(&self, repo_path: &str) -> Arc<FetchCounter> {
        let counter = {
            let mut by_path = self.by_path.lock().expect("path counters lock");
            match by_path.get(repo_path) {
                Some(counter) => counter.clone(),
                None if by_path.len() < self.max_paths => {
                    by_path.entry(repo_path.to_owned()).or_default().clone()
                }
                None => self.other.clone(),
            }
        };
        counter.count.fetch_add(1, Ordering::Relaxed);
        counter
    }

    /// The counts by path, and whether the map is full.
    fn snapshot(&self) -> (HashMap<String, debug::FetchCounts>, bool) {
        let by_path = self.by_path.lock().expect("path counters lock");
        (
            by_path
                .iter()
                .map(|(path, counter)| (path.clone(), counter.counts()))
                .collect(),
            by_path.len() >= self.max_paths,
        )
    }
}

/// jj-daemon's counters.
#[derive(Debug)]
pub(crate) struct Stats {
    /// Reads of file content from the backend.
    fetches: PathCounters,
    /// `ReadFile` requests served from a file already in the content cache.
    cache_hits: PathCounters,
    /// By [`VfsRequest`], in the order of [`VfsRequest::ALL`].
    vfs_requests: [AtomicU64; VfsRequest::ALL.len()],
    /// By [`BackendOp`], in the order of [`BackendOp::ALL`].
    backend_ops: [AtomicU64; BackendOp::ALL.len()],
    backend_op_failures: [AtomicU64; BackendOp::ALL.len()],
    /// By [`DemandRead`], in the order of [`DemandRead::ALL`].
    demand_reads: [AtomicU64; DemandRead::ALL.len()],
    demand_wait_micros: AtomicU64,
    demand_wait_max_micros: AtomicU64,
    stalled_calls_running: AtomicU64,
    stalled_calls_abandoned: AtomicU64,
    /// By [`TreeAnswer`], in the order of [`TreeAnswer::ALL`].
    tree_answers: [AtomicU64; TreeAnswer::ALL.len()],
    /// By [`BackgroundSnapshot`], in the order of [`BackgroundSnapshot::ALL`].
    background_snapshots: [AtomicU64; BackgroundSnapshot::ALL.len()],
    head_polls: AtomicU64,
    command_lock_waits: AtomicU64,
    command_lock_wait_micros: AtomicU64,
    command_lock_waiting: AtomicU64,
    requests_in_flight: AtomicU64,
    requests_in_flight_peak: AtomicU64,
    transactions_running: AtomicU64,
    transactions_running_peak: AtomicU64,
    /// Takes of a command lock that found it held and are about to wait for
    /// it, so that a test can wait for a waiter instead of sleeping.
    #[cfg(test)]
    pub(crate) command_lock_waiters: AtomicU64,
}

impl Default for Stats {
    fn default() -> Self {
        Self::with_max_paths(MAX_FETCH_PATHS)
    }
}

impl Stats {
    /// Counters that count fetches and cache hits of at most `max_paths`
    /// paths one by one.
    pub(crate) fn with_max_paths(max_paths: usize) -> Self {
        Self {
            fetches: PathCounters::new(max_paths),
            cache_hits: PathCounters::new(max_paths),
            vfs_requests: Default::default(),
            backend_ops: Default::default(),
            backend_op_failures: Default::default(),
            demand_reads: Default::default(),
            demand_wait_micros: AtomicU64::default(),
            demand_wait_max_micros: AtomicU64::default(),
            stalled_calls_running: AtomicU64::default(),
            stalled_calls_abandoned: AtomicU64::default(),
            tree_answers: Default::default(),
            background_snapshots: Default::default(),
            head_polls: AtomicU64::default(),
            command_lock_waits: AtomicU64::default(),
            command_lock_wait_micros: AtomicU64::default(),
            command_lock_waiting: AtomicU64::default(),
            requests_in_flight: AtomicU64::default(),
            requests_in_flight_peak: AtomicU64::default(),
            transactions_running: AtomicU64::default(),
            transactions_running_peak: AtomicU64::default(),
            #[cfg(test)]
            command_lock_waiters: AtomicU64::default(),
        }
    }

    /// Counts a `VfsObjects` request.
    pub(crate) fn vfs_request(&self, request: VfsRequest) {
        self.vfs_requests[request as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// Counts a snapshot jj-daemon starts on its own, once it holds the
    /// workspace's command lock and the lock of its loaded copy of the
    /// workspace, whether or not it succeeds then.
    pub(crate) fn background_snapshot(&self, snapshot: BackgroundSnapshot) {
        self.background_snapshots[snapshot as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// Counts a head watcher's read of the operation heads.
    pub(crate) fn head_poll(&self) {
        self.head_polls.fetch_add(1, Ordering::Relaxed);
    }

    /// Takes `lock`, a command lock, counting the wait if another holder
    /// made it wait. The wait is counted in `command_lock_waits` when it
    /// ends, and in `command_lock_waiting` while it lasts.
    pub(crate) fn lock_command<'a>(&self, lock: &'a CommandLock) -> CommandGuard<'a> {
        if let Some(guard) = lock.try_lock() {
            return guard;
        }
        let _wait = self.command_lock_wait();
        lock.lock()
    }

    /// [`Self::lock_command`], waiting at most `wait` and giving up when
    /// `gone` returns true ([`CommandLock::lock_within`]). A wait that gives
    /// up is counted too.
    pub(crate) fn lock_command_within<'a>(
        &self,
        lock: &'a CommandLock,
        wait: Wait,
        gone: &dyn Fn() -> bool,
    ) -> Result<CommandGuard<'a>, NotTaken> {
        if gone() {
            return Err(NotTaken::Gone);
        }
        if let Some(guard) = lock.try_lock() {
            return Ok(guard);
        }
        let _wait = self.command_lock_wait();
        lock.lock_within(wait, gone)
    }

    /// Counts a wait for a command lock, from now until the returned guard
    /// is dropped.
    fn command_lock_wait(&self) -> CommandLockWait<'_> {
        let started = Instant::now();
        self.command_lock_waiting.fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        self.command_lock_waiters.fetch_add(1, Ordering::SeqCst);
        CommandLockWait {
            stats: self,
            started,
        }
    }

    /// Counts a request in flight until the returned guard is dropped.
    pub(crate) fn request(&self) -> InFlight<'_> {
        let now = self.requests_in_flight.fetch_add(1, Ordering::Relaxed) + 1;
        self.requests_in_flight_peak
            .fetch_max(now, Ordering::Relaxed);
        InFlight(&self.requests_in_flight)
    }

    /// Counts a running `ExecuteTransaction` command until the returned guard
    /// is dropped.
    pub(crate) fn transaction(&self) -> InFlight<'_> {
        let now = self.transactions_running.fetch_add(1, Ordering::Relaxed) + 1;
        self.transactions_running_peak
            .fetch_max(now, Ordering::Relaxed);
        InFlight(&self.transactions_running)
    }

    /// Counts `count` events of `what` in the cache of `ReadTree` answers.
    pub(crate) fn tree_answers(&self, what: TreeAnswer, count: u64) {
        self.tree_answers[what as usize].fetch_add(count, Ordering::Relaxed);
    }

    /// Counts an operation asked of jj-server's client library.
    pub(crate) fn backend_op(&self, call: BackendOp) {
        self.backend_ops[call as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// Counts an operation of [`Self::backend_op`] that failed in the
    /// library or jj-server, or stalled.
    pub(crate) fn backend_op_failed(&self, call: BackendOp) {
        self.backend_op_failures[call as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// Starts timing a request's wait for a file in the content cache. It is
    /// counted once, when it ends.
    pub(crate) fn demand_wait(&self) -> DemandWait<'_> {
        DemandWait {
            stats: self,
            started: Instant::now(),
            ended: false,
        }
    }

    /// Counts a wait for a file in the content cache that ended as `read`
    /// says, after `wait`.
    fn demand_read(&self, read: DemandRead, wait: Duration) {
        self.demand_reads[read as usize].fetch_add(1, Ordering::Relaxed);
        let micros = u64::try_from(wait.as_micros()).unwrap_or(u64::MAX);
        self.demand_wait_micros.fetch_add(micros, Ordering::Relaxed);
        self.demand_wait_max_micros
            .fetch_max(micros, Ordering::Relaxed);
    }

    /// Counts a jj-server call that is still running after its download
    /// stalled, until the returned guard is dropped; [`StalledCall::abandon`]
    /// counts it as abandoned too.
    pub(crate) fn stalled_call(&self) -> StalledCall<'_> {
        self.stalled_calls_running.fetch_add(1, Ordering::Relaxed);
        StalledCall { stats: self }
    }

    /// Counts a read of the file at `repo_path` from the backend. The bytes
    /// go to the returned counter as they are read.
    pub(crate) fn fetch(&self, repo_path: &str) -> Arc<FetchCounter> {
        self.fetches.count(repo_path)
    }

    /// Counts a `ReadFile` of the file at `repo_path` served from the content
    /// cache. The bytes sent go to the returned counter.
    pub(crate) fn cache_hit(&self, repo_path: &str) -> Arc<FetchCounter> {
        self.cache_hits.count(repo_path)
    }

    /// The counters now.
    pub(crate) fn snapshot(&self) -> debug::GetStatsResponse {
        self.snapshot_with(&PROCESS)
    }

    /// The counters now, with `process` as the process's.
    fn snapshot_with(&self, process: &ProcessCounters) -> debug::GetStatsResponse {
        let (fetches, fetches_capped) = self.fetches.snapshot();
        let (cache_hits, hits_capped) = self.cache_hits.snapshot();
        let vfs_requests = VfsRequest::ALL
            .iter()
            .map(|request| {
                (
                    request.name().to_owned(),
                    self.vfs_requests[*request as usize].load(Ordering::Relaxed),
                )
            })
            .collect();
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        debug::GetStatsResponse {
            fetches,
            fetches_other: Some(self.fetches.other.counts()),
            vfs_requests,
            capped: fetches_capped || hits_capped,
            cache_hits,
            cache_hits_other: Some(self.cache_hits.other.counts()),
            backend_ops: by_name(BackendOp::ALL.map(BackendOp::name), &self.backend_ops),
            backend_op_failures: by_name(
                BackendOp::ALL.map(BackendOp::name),
                &self.backend_op_failures,
            ),
            demand_reads: by_name(DemandRead::ALL.map(DemandRead::name), &self.demand_reads),
            demand_wait_micros: load(&self.demand_wait_micros),
            demand_wait_max_micros: load(&self.demand_wait_max_micros),
            stalled_calls_running: load(&self.stalled_calls_running),
            stalled_calls_abandoned: load(&self.stalled_calls_abandoned),
            tree_answers: by_name(TreeAnswer::ALL.map(TreeAnswer::name), &self.tree_answers),
            publishes: by_name(ClaimEnd::ALL.map(ClaimEnd::name), &process.publishes),
            ancestry_checks: load(&process.ancestry_checks),
            ancestry_operations_read: load(&process.ancestry_operations_read),
            head_loads: load(&process.head_loads),
            head_merges: load(&process.head_merges),
            background_snapshots: by_name(
                BackgroundSnapshot::ALL.map(BackgroundSnapshot::name),
                &self.background_snapshots,
            ),
            head_polls: load(&self.head_polls),
            command_lock_waits: load(&self.command_lock_waits),
            command_lock_wait_micros: load(&self.command_lock_wait_micros),
            command_lock_waiting: load(&self.command_lock_waiting),
            requests_in_flight: load(&self.requests_in_flight),
            requests_in_flight_peak: load(&self.requests_in_flight_peak),
            transactions_running: load(&self.transactions_running),
            transactions_running_peak: load(&self.transactions_running_peak),
        }
    }
}

/// `counters` by `names`, in the same order.
fn by_name<const N: usize>(names: [&str; N], counters: &[AtomicU64; N]) -> HashMap<String, u64> {
    names
        .into_iter()
        .zip(counters)
        .map(|(name, counter)| (name.to_owned(), counter.load(Ordering::Relaxed)))
        .collect()
}

/// A request's wait for a file in the content cache, from
/// [`Stats::demand_wait`]: counted as [`DemandWait::end`] says, or as
/// cancelled if dropped first.
pub(crate) struct DemandWait<'a> {
    stats: &'a Stats,
    started: Instant,
    ended: bool,
}

impl DemandWait<'_> {
    /// Counts the wait as ended as `read` says.
    pub(crate) fn end(mut self, read: DemandRead) {
        self.ended = true;
        self.stats.demand_read(read, self.started.elapsed());
    }
}

impl Drop for DemandWait<'_> {
    fn drop(&mut self) {
        if !self.ended {
            self.stats
                .demand_read(DemandRead::Cancelled, self.started.elapsed());
        }
    }
}

/// One counted in a gauge, such as `requests_in_flight`, while this lives.
pub(crate) struct InFlight<'a>(&'a AtomicU64);

/// A wait for a command lock in progress ([`Stats::command_lock_wait`]).
struct CommandLockWait<'a> {
    stats: &'a Stats,
    started: Instant,
}

impl Drop for CommandLockWait<'_> {
    fn drop(&mut self) {
        let micros = u64::try_from(self.started.elapsed().as_micros()).unwrap_or(u64::MAX);
        self.stats
            .command_lock_waits
            .fetch_add(1, Ordering::Relaxed);
        self.stats
            .command_lock_wait_micros
            .fetch_add(micros, Ordering::Relaxed);
        self.stats
            .command_lock_waiting
            .fetch_sub(1, Ordering::Relaxed);
    }
}

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// A `tower` layer that counts the requests jj-daemon serves in
/// `requests_in_flight`, until their answer starts: a streamed answer until
/// its stream is set up, before its first message.
#[derive(Clone)]
pub(crate) struct InFlightLayer(pub Arc<crate::service::Daemon>);

impl<S> tower::Layer<S> for InFlightLayer {
    type Service = InFlightService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        InFlightService {
            inner,
            daemon: self.0.clone(),
        }
    }
}

#[derive(Clone)]
pub(crate) struct InFlightService<S> {
    inner: S,
    daemon: Arc<crate::service::Daemon>,
}

impl<S, R> tower::Service<R> for InFlightService<S>
where
    S: tower::Service<R>,
    S::Future: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future =
        std::pin::Pin<Box<dyn std::future::Future<Output = Result<S::Response, S::Error>> + Send>>;

    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: R) -> Self::Future {
        let daemon = self.daemon.clone();
        let answer = self.inner.call(request);
        Box::pin(async move {
            let _in_flight = daemon.stats.request();
            answer.await
        })
    }
}

/// A jj-server call counted in `stalled_calls_running` while this lives.
pub(crate) struct StalledCall<'a> {
    stats: &'a Stats,
}

impl StalledCall<'_> {
    /// Counts the call as abandoned: jj-daemon stops waiting for it.
    pub(crate) fn abandon(self) {
        self.stats
            .stalled_calls_abandoned
            .fetch_add(1, Ordering::Relaxed);
    }
}

impl Drop for StalledCall<'_> {
    fn drop(&mut self) {
        self.stats
            .stalled_calls_running
            .fetch_sub(1, Ordering::Relaxed);
    }
}

/// The `DebugService` server.
pub(crate) fn server(
    services: Services,
) -> debug::debug_service_server::DebugServiceServer<Services> {
    debug::debug_service_server::DebugServiceServer::new(services)
}

#[tonic::async_trait]
impl debug::debug_service_server::DebugService for Services {
    async fn get_stats(
        &self,
        _request: Request<debug::GetStatsRequest>,
    ) -> Result<Response<debug::GetStatsResponse>, Status> {
        Ok(Response::new(self.0.stats.snapshot()))
    }
}

/// `stats` as the JSON that `jj-daemon debug stats` prints, with keys in
/// order:
///
/// ```json
/// {"fetches": {"<path>": {"count": 1, "bytes": 10485760}},
///  "fetches_other": {"count": 0, "bytes": 0},
///  "cache_hits": {"<path>": {"count": 3, "bytes": 393216}},
///  "cache_hits_other": {"count": 0, "bytes": 0},
///  "capped": false,
///  "vfs_requests": {"hello": 1, "read_file": 1, ...},
///  "backend_ops": {"file_streams": 1, "symlinks": 0, "tree_sizes": 1},
///  "backend_op_failures": {"file_streams": 0, ...},
///  "demand_reads": {"cancelled": 0, "failed": 0, "hit": 3, ...},
///  "demand_wait_micros": 20125,
///  "demand_wait_max_micros": 20000,
///  "stalled_calls_running": 0,
///  "stalled_calls_abandoned": 0,
///  "tree_answers": {"evicted": 0, "hit": 5, "miss": 2},
///  "publishes": {"moved_at_check": 0, "published": 3, ...},
///  "ancestry_checks": 2, "ancestry_operations_read": 7,
///  "head_loads": 9, "head_merges": 1,
///  "background_snapshots": {"dirty": 4, "follow": 1, "follow_settled": 0},
///  "head_polls": 30,
///  "command_lock_waits": 1, "command_lock_wait_micros": 5000,
///  "command_lock_waiting": 0,
///  "requests_in_flight": 1, "requests_in_flight_peak": 6,
///  "transactions_running": 1, "transactions_running_peak": 2}
/// ```
///
/// `requests_in_flight` counts a request until its answer starts, the
/// `debug stats` request included. A streamed answer is counted only until
/// its stream is set up, before its first message: a `ReadFile` stream that
/// sends, or waits for a download, is not counted. Nor is a running
/// `ExecuteTransaction`: it returns its stream after `Accepted`, and the
/// command runs on a spawned task, counted in `transactions_running`.
pub fn stats_json(stats: &debug::GetStatsResponse) -> serde_json::Value {
    let counts = |counts: &debug::FetchCounts| serde_json::json!({"count": counts.count, "bytes": counts.bytes});
    let by_path = |map: &HashMap<String, debug::FetchCounts>| {
        map.iter()
            .map(|(path, fetch)| (path.clone(), counts(fetch)))
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    let sorted = |map: &HashMap<String, u64>| {
        map.clone()
            .into_iter()
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    serde_json::json!({
        "fetches": by_path(&stats.fetches),
        "fetches_other": counts(&stats.fetches_other.unwrap_or_default()),
        "cache_hits": by_path(&stats.cache_hits),
        "cache_hits_other": counts(&stats.cache_hits_other.unwrap_or_default()),
        "capped": stats.capped,
        "vfs_requests": sorted(&stats.vfs_requests),
        "backend_ops": sorted(&stats.backend_ops),
        "backend_op_failures": sorted(&stats.backend_op_failures),
        "demand_reads": sorted(&stats.demand_reads),
        "demand_wait_micros": stats.demand_wait_micros,
        "demand_wait_max_micros": stats.demand_wait_max_micros,
        "stalled_calls_running": stats.stalled_calls_running,
        "stalled_calls_abandoned": stats.stalled_calls_abandoned,
        "tree_answers": sorted(&stats.tree_answers),
        "publishes": sorted(&stats.publishes),
        "ancestry_checks": stats.ancestry_checks,
        "ancestry_operations_read": stats.ancestry_operations_read,
        "head_loads": stats.head_loads,
        "head_merges": stats.head_merges,
        "background_snapshots": sorted(&stats.background_snapshots),
        "head_polls": stats.head_polls,
        "command_lock_waits": stats.command_lock_waits,
        "command_lock_wait_micros": stats.command_lock_wait_micros,
        "command_lock_waiting": stats.command_lock_waiting,
        "requests_in_flight": stats.requests_in_flight,
        "requests_in_flight_peak": stats.requests_in_flight_peak,
        "transactions_running": stats.transactions_running,
        "transactions_running_peak": stats.transactions_running_peak,
    })
}

/// Asks the jj-daemon listening on `socket` for its counters
/// (`jj-daemon debug stats`).
///
/// # Errors
///
/// jj-daemon can't be reached, runs as another user, or doesn't serve
/// `DebugService`.
pub async fn get_stats(
    socket: &Path,
) -> Result<debug::GetStatsResponse, Box<dyn std::error::Error + Send + Sync>> {
    let socket = socket.to_owned();
    let channel = tonic::transport::Endpoint::from_static("http://jj-daemon.invalid")
        .connect_with_connector(tower::service_fn(move |_| {
            let socket = socket.clone();
            async move {
                // As jj does: only this user's jj-daemon is asked.
                let stream = jj_daemon_api::endpoint::connect_checked(&socket).await?;
                Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(stream))
            }
        }))
        .await?;
    Ok(
        debug::debug_service_client::DebugServiceClient::new(channel)
            .get_stats(debug::GetStatsRequest {})
            .await?
            .into_inner(),
    )
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[test]
    fn test_fetches_beyond_the_path_limit_are_counted_together() {
        let stats = Stats::with_max_paths(2);
        stats.fetch("a").add_bytes(1);
        stats.fetch("b").add_bytes(2);
        stats.fetch("c").add_bytes(4);
        stats.fetch("d").add_bytes(8);
        // A path counted one by one stays so.
        stats.fetch("a").add_bytes(16);
        let snapshot = stats.snapshot();
        assert!(snapshot.capped);
        assert_eq!(snapshot.fetches.len(), 2);
        assert_eq!(
            snapshot.fetches["a"],
            debug::FetchCounts {
                count: 2,
                bytes: 17
            }
        );
        assert_eq!(
            snapshot.fetches["b"],
            debug::FetchCounts { count: 1, bytes: 2 }
        );
        assert_eq!(
            snapshot.fetches_other,
            Some(debug::FetchCounts {
                count: 2,
                bytes: 12
            })
        );
    }

    #[test]
    fn test_capped_once_the_paths_are_full() {
        let stats = Stats::with_max_paths(2);
        stats.fetch("a");
        assert!(!stats.snapshot().capped);
        stats.fetch("b");
        assert!(stats.snapshot().capped, "the next new path has no room");
    }

    #[test]
    fn test_cache_hits_beyond_the_path_limit_are_counted_together() {
        let stats = Stats::with_max_paths(1);
        stats.cache_hit("a").add_bytes(1);
        stats.cache_hit("b").add_bytes(2);
        stats.cache_hit("a").add_bytes(4);
        let snapshot = stats.snapshot();
        assert!(snapshot.capped);
        assert_eq!(
            snapshot.cache_hits["a"],
            debug::FetchCounts { count: 2, bytes: 5 }
        );
        assert_eq!(
            snapshot.cache_hits_other,
            Some(debug::FetchCounts { count: 1, bytes: 2 })
        );
        // Hits don't fill the map of fetches.
        assert!(snapshot.fetches.is_empty());
        assert_eq!(snapshot.fetches_other, Some(debug::FetchCounts::default()));
    }

    #[test]
    fn test_vfs_requests_list_every_method() {
        let stats = Stats::default();
        stats.vfs_request(VfsRequest::ReadFile);
        stats.vfs_request(VfsRequest::ReadFile);
        stats.vfs_request(VfsRequest::StatFile);
        let requests = stats.snapshot().vfs_requests;
        assert_eq!(requests.len(), VfsRequest::ALL.len());
        assert_eq!(requests["read_file"], 2);
        assert_eq!(requests["stat_file"], 1);
        assert_eq!(requests["read_tree"], 0);
        assert_eq!(requests["hello"], 0);
    }

    #[test]
    fn test_stats_json() {
        let stats = Stats::default();
        stats.fetch("dir/big").add_bytes(10_485_760);
        stats.cache_hit("dir/big").add_bytes(20);
        stats.vfs_request(VfsRequest::ReadFile);
        stats.backend_op(BackendOp::FileStream);
        stats.demand_read(DemandRead::Miss, Duration::from_micros(1500));
        stats.tree_answers(TreeAnswer::Hit, 2);
        let json = stats_json(&stats.snapshot_with(&ProcessCounters::default()));
        assert_eq!(
            json,
            serde_json::json!({
                "fetches": {"dir/big": {"count": 1, "bytes": 10_485_760}},
                "fetches_other": {"count": 0, "bytes": 0},
                "cache_hits": {"dir/big": {"count": 1, "bytes": 20}},
                "cache_hits_other": {"count": 0, "bytes": 0},
                "capped": false,
                "vfs_requests": {
                    "hello": 0,
                    "list_workspaces": 0,
                    "read_tree": 0,
                    "stat_file": 0,
                    "read_file": 1,
                    "write_file": 0,
                    "read_symlink": 0,
                    "write_symlink": 0,
                    "open_content": 0,
                    "content_handoffs": 0,
                },
                "backend_ops": {"file_streams": 1, "symlinks": 0, "tree_sizes": 0},
                "backend_op_failures": {"file_streams": 0, "symlinks": 0, "tree_sizes": 0},
                "demand_reads": {"cancelled": 0, "failed": 0, "hit": 0, "joined": 0, "miss": 1},
                "demand_wait_micros": 1500,
                "demand_wait_max_micros": 1500,
                "stalled_calls_running": 0,
                "stalled_calls_abandoned": 0,
                "tree_answers": {"evicted": 0, "hit": 2, "miss": 0},
                "publishes": {
                    "moved_at_check": 0,
                    "moved_at_publish": 0,
                    "published": 0,
                    "published_earlier": 0,
                },
                "ancestry_checks": 0,
                "ancestry_operations_read": 0,
                "head_loads": 0,
                "head_merges": 0,
                "background_snapshots": {"dirty": 0, "follow": 0, "follow_settled": 0},
                "head_polls": 0,
                "command_lock_waits": 0,
                "command_lock_wait_micros": 0,
                "command_lock_waiting": 0,
                "requests_in_flight": 0,
                "requests_in_flight_peak": 0,
                "transactions_running": 0,
                "transactions_running_peak": 0,
            })
        );
    }

    #[test]
    fn test_backend_ops_and_failures_by_kind() {
        let stats = Stats::default();
        stats.backend_op(BackendOp::TreeSizes);
        stats.backend_op(BackendOp::FileStream);
        stats.backend_op(BackendOp::FileStream);
        stats.backend_op_failed(BackendOp::FileStream);
        stats.backend_op(BackendOp::Symlink);
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.backend_ops.len(), BackendOp::ALL.len());
        assert_eq!(snapshot.backend_ops["tree_sizes"], 1);
        assert_eq!(snapshot.backend_ops["file_streams"], 2);
        assert_eq!(snapshot.backend_ops["symlinks"], 1);
        assert_eq!(snapshot.backend_op_failures["file_streams"], 1);
        assert_eq!(snapshot.backend_op_failures["tree_sizes"], 0);
        assert_eq!(snapshot.backend_op_failures["symlinks"], 0);
    }

    #[test]
    fn test_demand_reads_sum_and_max_their_waits() {
        let stats = Stats::default();
        stats.demand_read(DemandRead::Hit, Duration::ZERO);
        stats.demand_read(DemandRead::Joined, Duration::from_millis(30));
        stats.demand_read(DemandRead::Miss, Duration::from_millis(20));
        stats.demand_read(DemandRead::Miss, Duration::from_millis(5));
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.demand_reads.len(), DemandRead::ALL.len());
        assert_eq!(snapshot.demand_reads["hit"], 1);
        assert_eq!(snapshot.demand_reads["joined"], 1);
        assert_eq!(snapshot.demand_reads["miss"], 2);
        assert_eq!(snapshot.demand_wait_micros, 55_000);
        assert_eq!(snapshot.demand_wait_max_micros, 30_000);
    }

    /// A wait is counted once: as it ended, or as cancelled if dropped.
    #[test]
    fn test_a_dropped_demand_wait_is_cancelled() {
        let stats = Stats::default();
        stats.demand_wait().end(DemandRead::Failed);
        drop(stats.demand_wait());
        let reads = stats.snapshot().demand_reads;
        assert_eq!(reads["failed"], 1);
        assert_eq!(reads["cancelled"], 1);
        assert_eq!(reads.values().sum::<u64>(), 2);
    }

    #[test]
    fn test_stalled_calls_run_until_dropped() {
        let stats = Stats::default();
        let returned = stats.stalled_call();
        let abandoned = stats.stalled_call();
        assert_eq!(stats.snapshot().stalled_calls_running, 2);
        drop(returned);
        abandoned.abandon();
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.stalled_calls_running, 0);
        assert_eq!(snapshot.stalled_calls_abandoned, 1);
    }

    #[test]
    fn test_process_counters() {
        let process = ProcessCounters::default();
        process.publish(ClaimEnd::Published);
        process.publish(ClaimEnd::Published);
        process.publish(ClaimEnd::MovedAtCheck);
        process.ancestry_check(3);
        process.ancestry_check(4);
        process.head_load();
        process.head_load();
        process.head_merge();
        let snapshot = Stats::default().snapshot_with(&process);
        assert_eq!(snapshot.publishes.len(), ClaimEnd::ALL.len());
        assert_eq!(snapshot.publishes["published"], 2);
        assert_eq!(snapshot.publishes["moved_at_check"], 1);
        assert_eq!(snapshot.publishes["published_earlier"], 0);
        assert_eq!(
            (snapshot.ancestry_checks, snapshot.ancestry_operations_read),
            (2, 7)
        );
        assert_eq!((snapshot.head_loads, snapshot.head_merges), (2, 1));
    }

    #[test]
    fn test_background_snapshots_and_head_polls() {
        let stats = Stats::default();
        stats.background_snapshot(BackgroundSnapshot::Dirty);
        stats.background_snapshot(BackgroundSnapshot::Follow);
        stats.background_snapshot(BackgroundSnapshot::Follow);
        stats.head_poll();
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.background_snapshots["dirty"], 1);
        assert_eq!(snapshot.background_snapshots["follow"], 2);
        assert_eq!(snapshot.background_snapshots["follow_settled"], 0);
        assert_eq!(snapshot.head_polls, 1);
    }

    /// Only a take that waited for another holder counts, with its wait.
    #[test]
    fn test_command_lock_waits() {
        let stats = Stats::default();
        let lock = CommandLock::default();
        drop(stats.lock_command(&lock));
        let snapshot = stats.snapshot();
        assert_eq!(
            (snapshot.command_lock_waits, snapshot.command_lock_waiting),
            (0, 0)
        );
        std::thread::scope(|scope| {
            let held = stats.lock_command(&lock);
            let waiter = scope.spawn(|| drop(stats.lock_command(&lock)));
            wait_for_command_lock_waiters(&stats, 1);
            // Raised before the count above, and the waiter still waits.
            assert_eq!(stats.snapshot().command_lock_waiting, 1);
            // The wait's clock runs from before the count above.
            std::thread::sleep(Duration::from_millis(50));
            drop(held);
            waiter.join().unwrap();
        });
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.command_lock_waits, 1);
        assert!(snapshot.command_lock_wait_micros >= 40_000);
        assert_eq!(snapshot.command_lock_waiting, 0);
    }

    /// A timed take that gives up counts its wait, and is no longer counted
    /// as waiting once it gave up.
    #[test]
    fn test_command_lock_wait_given_up() {
        let stats = Stats::default();
        let lock = CommandLock::default();
        let _held = lock.lock();
        let taken =
            stats.lock_command_within(&lock, Wait::fixed(Duration::from_millis(50)), &|| false);
        assert_eq!(taken.err(), Some(NotTaken::Busy));
        let snapshot = stats.snapshot();
        assert_eq!(
            (snapshot.command_lock_waits, snapshot.command_lock_waiting),
            (1, 0)
        );
        assert!(snapshot.command_lock_wait_micros >= 40_000);
    }

    /// The counters of the whole process ([`PROCESS`]); the others are 0.
    pub(crate) fn process_stats() -> debug::GetStatsResponse {
        Stats::default().snapshot_with(&PROCESS)
    }

    /// What `load` returns, and the head loads and merges it counted on this
    /// thread, from [`THREAD_HEADS`].
    pub(crate) fn thread_heads_of<T>(load: impl FnOnce() -> T) -> (T, (u64, u64)) {
        let (loads, merges) = THREAD_HEADS.with(std::cell::Cell::get);
        let loaded = load();
        let (loads_after, merges_after) = THREAD_HEADS.with(std::cell::Cell::get);
        (loaded, (loads_after - loads, merges_after - merges))
    }

    /// Waits until `count` takes of a command lock found it held, as a
    /// test's lock holder does before letting go.
    pub(crate) fn wait_for_command_lock_waiters(stats: &Stats, count: u64) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while stats.command_lock_waiters.load(Ordering::SeqCst) < count {
            assert!(Instant::now() < deadline, "no take waited for the lock");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// The peak keeps the most transactions that ran at once.
    #[test]
    fn test_transactions_running_and_their_peak() {
        let stats = Stats::default();
        let gauge = |stats: &Stats| {
            let snapshot = stats.snapshot();
            (
                snapshot.transactions_running,
                snapshot.transactions_running_peak,
            )
        };
        let overlapping = (stats.transaction(), stats.transaction());
        assert_eq!(gauge(&stats), (2, 2));
        drop(overlapping);
        let alone = stats.transaction();
        assert_eq!(gauge(&stats), (1, 2));
        drop(alone);
        assert_eq!(gauge(&stats), (0, 2));
    }

    #[test]
    fn test_requests_in_flight_and_their_peak() {
        let stats = Stats::default();
        let first = stats.request();
        let second = stats.request();
        drop(first);
        let third = stats.request();
        let snapshot = stats.snapshot();
        assert_eq!(
            (
                snapshot.requests_in_flight,
                snapshot.requests_in_flight_peak
            ),
            (2, 2)
        );
        drop((second, third));
        let snapshot = stats.snapshot();
        assert_eq!(
            (
                snapshot.requests_in_flight,
                snapshot.requests_in_flight_peak
            ),
            (0, 2)
        );
    }
}
