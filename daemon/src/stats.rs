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
//! reads served from the content cache, and the `VfsObjects` requests that
//! reached jj-daemon.
//!
//! The counters are always on and only grow. `DebugService.GetStats`
//! (`jj-daemon debug stats`) reads them; a test reads them before and after
//! some work in a mount and takes the difference.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use jj_daemon_api::debug_v1alpha as debug;
use tonic::Request;
use tonic::Response;
use tonic::Status;

use crate::service::Services;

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
        }
    }

    /// Counts a `VfsObjects` request.
    pub(crate) fn vfs_request(&self, request: VfsRequest) {
        self.vfs_requests[request as usize].fetch_add(1, Ordering::Relaxed);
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
        debug::GetStatsResponse {
            fetches,
            fetches_other: Some(self.fetches.other.counts()),
            vfs_requests,
            capped: fetches_capped || hits_capped,
            cache_hits,
            cache_hits_other: Some(self.cache_hits.other.counts()),
        }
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
///  "vfs_requests": {"hello": 1, "read_file": 1, ...}}
/// ```
pub fn stats_json(stats: &debug::GetStatsResponse) -> serde_json::Value {
    let counts = |counts: &debug::FetchCounts| serde_json::json!({"count": counts.count, "bytes": counts.bytes});
    let by_path = |map: &HashMap<String, debug::FetchCounts>| {
        map.iter()
            .map(|(path, fetch)| (path.clone(), counts(fetch)))
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    let vfs_requests: std::collections::BTreeMap<_, _> = stats.vfs_requests.iter().collect();
    serde_json::json!({
        "fetches": by_path(&stats.fetches),
        "fetches_other": counts(&stats.fetches_other.unwrap_or_default()),
        "cache_hits": by_path(&stats.cache_hits),
        "cache_hits_other": counts(&stats.cache_hits_other.unwrap_or_default()),
        "capped": stats.capped,
        "vfs_requests": vfs_requests,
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
mod tests {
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
        let json = stats_json(&stats.snapshot());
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
            })
        );
    }
}
