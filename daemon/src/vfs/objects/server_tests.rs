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

//! Sizes and file reads of a repository stored in jj-server, against a fake
//! jj-server that counts what it is asked: `ReadTree` and `StatFile` must
//! read no file, and a file is downloaded once into the content cache, from
//! which every range is read.

#![allow(
    clippy::result_large_err,
    reason = "the fake implements tonic's generated service trait, which fixes the error type"
)]

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use futures::StreamExt as _;
use gix::objs::WriteTo as _;
use jj_lib::backend::FileId;
use jj_lib::backend::SymlinkId;
use jj_lib::backend::TreeId;
use jj_lib::files::FileMergeHunkLevel;
use jj_lib::files::MergeOptions;
use jj_lib::merge::SameChange;
use jj_lib::object_id::ObjectId as _;
use jj_lib::repo_path::RepoPathBuf;
use jj_lib::signing::Signer;
use jj_lib::store::Store;
use jj_server_common::backend::backend_service_server::BackendService;
use jj_server_common::backend::backend_service_server::BackendServiceServer;
use jj_server_common::backend::*;
use jj_server_lib::backend::JjServerBackend;
use jj_server_lib::util::JjServerConfig;
use jjfsd_proto::v1alpha;
use pollster::FutureExt as _;
use tonic_jj_server::Request;
use tonic_jj_server::Response;
use tonic_jj_server::Status as ServerStatus;
use tonic_jj_server::Streaming;

use super::Sizes;
use super::Source;
use super::read_tree_entries;
use super::tests::add_workspace;
use super::tree_entries;
use crate::stats::Stats;
use crate::vfs::content_cache::ContentCache;
use crate::vfs::content_cache::ContentCacheOptions;
use crate::vfs::content_cache::State;
use crate::vfs::testutil::Harness;
use crate::vfs::testutil::changed;
use crate::vfs::testutil::closed_port;
use crate::vfs::testutil::reason_of;
use crate::vfs::working_copy::ApplyError;
use crate::vfs::working_copy::check_entries;

fn git_blob_id(content: &[u8]) -> Vec<u8> {
    gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, content)
        .unwrap()
        .as_bytes()
        .to_vec()
}

/// Content of a given length that doesn't repeat within 64 KiB.
fn content_of(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}

/// The entries of a tree of regular files, as jj-server sends them, and the
/// tree's id.
fn tree_of(files: &[(String, Vec<u8>)]) -> (Vec<TreeEntry>, Vec<u8>) {
    let mut entries: Vec<TreeEntry> = files
        .iter()
        .map(|(name, content)| TreeEntry {
            name: name.clone(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(File {
                    id: git_blob_id(content),
                    executable: false,
                    copy_id: vec![],
                    size_bytes: Some(content.len() as u64),
                })),
            }),
            // A canonical tree: git's own modes and order.
            raw_git_mode: None,
            raw_git_order: None,
        })
        .collect();
    entries.sort_by(|a, b| a.name.cmp(&b.name));
    let mut gix_entries: Vec<gix::objs::tree::Entry> = files
        .iter()
        .map(|(name, content)| gix::objs::tree::Entry {
            mode: gix::objs::tree::EntryKind::Blob.into(),
            filename: name.as_bytes().into(),
            oid: gix::ObjectId::try_from(git_blob_id(content).as_slice()).unwrap(),
        })
        .collect();
    gix_entries.sort();
    let mut buf = vec![];
    gix::objs::Tree {
        entries: gix_entries,
    }
    .write_to(&mut buf)
    .unwrap();
    let id = gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Tree, &buf)
        .unwrap()
        .as_bytes()
        .to_vec();
    (entries, id)
}

#[derive(Default)]
struct FakeServer {
    trees: HashMap<Vec<u8>, Vec<TreeEntry>>,
    files: HashMap<Vec<u8>, Vec<u8>>,
    symlinks: HashMap<Vec<u8>, String>,
    /// Answers every read with `UNAVAILABLE`, as a jj-server shutting down.
    down: AtomicBool,
    read_tree_calls: AtomicUsize,
    /// (offset, max_bytes) of each `ReadFile`.
    read_file_calls: Mutex<Vec<(u64, u64)>>,
    bytes_sent: AtomicUsize,
    /// How long each `ReadTree` takes.
    read_tree_delay: Duration,
    /// Added to the first `ReadTree` only.
    first_read_tree_delay: Duration,
    /// Holds each `ReadFile` until this many are running.
    read_file_barrier: Option<tokio::sync::Barrier>,
    /// How many `ReadFile` calls are running, and the most that ever were.
    reading: AtomicUsize,
    most_reading: AtomicUsize,
    /// The file whose `ReadFile` is answered late.
    slow_file: Option<Vec<u8>>,
    /// Sends the first chunk of a file, then nothing, without ending.
    stall_after_first_chunk: bool,
    /// How long it waits before each chunk.
    chunk_delay: Duration,
    /// Holds each `ReadFile` until it takes a permit.
    held: Option<Arc<tokio::sync::Semaphore>>,
    /// How many `ReadFile` streams were dropped.
    streams_dropped: Arc<AtomicUsize>,
}

/// Counts its drop.
struct DropCounter(Arc<AtomicUsize>);

impl Drop for DropCounter {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

fn unused<T>() -> Result<Response<T>, ServerStatus> {
    Err(ServerStatus::unimplemented("not used by these tests"))
}

impl FakeServer {
    fn check_up(&self) -> Result<(), ServerStatus> {
        if self.down.load(Ordering::SeqCst) {
            return Err(ServerStatus::unavailable("shutting down"));
        }
        Ok(())
    }
}

#[tonic_jj_server::async_trait]
impl BackendService for FakeServer {
    async fn register_project(
        &self,
        _: Request<RegisterProjectRequest>,
    ) -> Result<Response<RegisterProjectResponse>, ServerStatus> {
        unused()
    }
    async fn register_repository(
        &self,
        _: Request<RegisterRepositoryRequest>,
    ) -> Result<Response<RegisterRepositoryResponse>, ServerStatus> {
        unused()
    }
    async fn delete_repository(
        &self,
        _: Request<DeleteRepositoryRequest>,
    ) -> Result<Response<DeleteRepositoryResponse>, ServerStatus> {
        unused()
    }
    async fn read_commit(
        &self,
        _: Request<ReadCommitRequest>,
    ) -> Result<Response<ReadCommitResponse>, ServerStatus> {
        unused()
    }
    async fn write_commit(
        &self,
        _: Request<WriteCommitRequest>,
    ) -> Result<Response<WriteCommitResponse>, ServerStatus> {
        unused()
    }
    async fn list_commits(
        &self,
        _: Request<ListCommitsRequest>,
    ) -> Result<Response<ListCommitsResponse>, ServerStatus> {
        unused()
    }
    async fn resolve_commit_prefix(
        &self,
        _: Request<ResolveCommitPrefixRequest>,
    ) -> Result<Response<ResolveCommitPrefixResponse>, ServerStatus> {
        unused()
    }
    async fn resolve_change_prefix(
        &self,
        _: Request<ResolveChangePrefixRequest>,
    ) -> Result<Response<ResolveChangePrefixResponse>, ServerStatus> {
        unused()
    }
    async fn read_tree(
        &self,
        req: Request<ReadTreeRequest>,
    ) -> Result<Response<ReadTreeResponse>, ServerStatus> {
        self.check_up()?;
        if self.read_tree_calls.fetch_add(1, Ordering::SeqCst) == 0 {
            tokio::time::sleep(self.first_read_tree_delay).await;
        }
        tokio::time::sleep(self.read_tree_delay).await;
        let req = req.into_inner();
        let entries = self
            .trees
            .get(&req.tree_id)
            .ok_or_else(|| ServerStatus::not_found("no such tree"))?;
        Ok(Response::new(ReadTreeResponse {
            tree_id: req.tree_id,
            entries: entries.clone(),
            next_page_token: String::new(),
        }))
    }
    async fn write_tree(
        &self,
        _: Request<WriteTreeRequest>,
    ) -> Result<Response<WriteTreeResponse>, ServerStatus> {
        unused()
    }
    type ReadFileStream = Pin<
        Box<dyn futures::Stream<Item = Result<ReadFileResponse, ServerStatus>> + Send + 'static>,
    >;
    async fn read_file(
        &self,
        req: Request<ReadFileRequest>,
    ) -> Result<Response<Self::ReadFileStream>, ServerStatus> {
        self.check_up()?;
        let req = req.into_inner();
        self.read_file_calls
            .lock()
            .unwrap()
            .push((req.offset, req.max_bytes));
        let reading = self.reading.fetch_add(1, Ordering::SeqCst) + 1;
        self.most_reading.fetch_max(reading, Ordering::SeqCst);
        if let Some(barrier) = &self.read_file_barrier {
            barrier.wait().await;
        }
        if self.slow_file.as_ref() == Some(&req.file_id) {
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
        if let Some(held) = &self.held {
            held.acquire().await.unwrap().forget();
        }
        self.reading.fetch_sub(1, Ordering::SeqCst);
        let content = self
            .files
            .get(&req.file_id)
            .ok_or_else(|| ServerStatus::not_found("no such file"))?;
        let start = usize::try_from(req.offset).unwrap();
        if start > content.len() {
            return Err(ServerStatus::out_of_range(
                "offset past the end of the file",
            ));
        }
        let end = if req.max_bytes == 0 {
            content.len()
        } else {
            content
                .len()
                .min(start.saturating_add(usize::try_from(req.max_bytes).unwrap()))
        };
        self.bytes_sent.fetch_add(end - start, Ordering::SeqCst);
        let chunks: Vec<Result<ReadFileResponse, ServerStatus>> = content[start..end]
            .chunks(64 << 10)
            .map(|chunk| {
                Ok(ReadFileResponse {
                    chunk: chunk.to_vec(),
                })
            })
            .collect();
        let dropped = DropCounter(self.streams_dropped.clone());
        let counted = move |chunk| {
            let _ = &dropped;
            chunk
        };
        if !self.chunk_delay.is_zero() {
            let delay = self.chunk_delay;
            return Ok(Response::new(Box::pin(
                futures::stream::iter(chunks)
                    .then(move |chunk| async move {
                        tokio::time::sleep(delay).await;
                        chunk
                    })
                    .map(counted),
            )));
        }
        if self.stall_after_first_chunk {
            let first = futures::stream::iter(chunks.into_iter().take(1));
            return Ok(Response::new(Box::pin(
                first.chain(futures::stream::pending()).map(counted),
            )));
        }
        Ok(Response::new(Box::pin(
            futures::stream::iter(chunks).map(counted),
        )))
    }
    async fn write_file(
        &self,
        _: Request<WriteFileRequest>,
    ) -> Result<Response<WriteFileResponse>, ServerStatus> {
        unused()
    }
    async fn write_file_stream(
        &self,
        _: Request<Streaming<WriteFileChunk>>,
    ) -> Result<Response<WriteFileResponse>, ServerStatus> {
        unused()
    }
    async fn read_symlink(
        &self,
        req: Request<ReadSymlinkRequest>,
    ) -> Result<Response<ReadSymlinkResponse>, ServerStatus> {
        self.check_up()?;
        let target = self
            .symlinks
            .get(&req.into_inner().symlink_id)
            .ok_or_else(|| ServerStatus::not_found("no such symlink"))?;
        Ok(Response::new(ReadSymlinkResponse {
            target: target.clone(),
        }))
    }
    async fn write_symlink(
        &self,
        _: Request<WriteSymlinkRequest>,
    ) -> Result<Response<WriteSymlinkResponse>, ServerStatus> {
        unused()
    }
    async fn write_files(
        &self,
        _: Request<WriteFilesRequest>,
    ) -> Result<Response<WriteFilesResponse>, ServerStatus> {
        unused()
    }
    async fn batch_write(
        &self,
        _: Request<BatchWriteRequest>,
    ) -> Result<Response<BatchWriteResponse>, ServerStatus> {
        unused()
    }
}

/// A store on jj-server's backend, served by `fake`.
async fn store_on(fake: FakeServer) -> (Arc<Store>, Arc<FakeServer>) {
    store_of(fake, "proj-1", "repo-1").await
}

/// A store of the jj-server repository `repo_id` in `project_id`, served by
/// `fake`.
async fn store_of(
    fake: FakeServer,
    project_id: &str,
    repo_id: &str,
) -> (Arc<Store>, Arc<FakeServer>) {
    let fake = Arc::new(fake);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let incoming =
        tonic_jj_server::transport::server::TcpIncoming::from_listener(listener, true, None)
            .unwrap();
    tokio::spawn(
        tonic_jj_server::transport::Server::builder()
            .add_service(BackendServiceServer::from_arc(Arc::clone(&fake)))
            .serve_with_incoming(incoming),
    );
    (store_at(url, project_id, repo_id), fake)
}

/// A store of the jj-server repository `repo_id` in `project_id`, on the
/// jj-server at `url`.
fn store_at(url: String, project_id: &str, repo_id: &str) -> Arc<Store> {
    let backend = JjServerBackend::from_config(JjServerConfig {
        server_url: url,
        repo_id: repo_id.to_owned(),
        project_id: Some(project_id.to_owned()),
    });
    Store::new(
        Box::new(backend),
        Signer::new(None, vec![]),
        MergeOptions {
            hunk_level: FileMergeHunkLevel::Line,
            same_change: SameChange::Accept,
        },
    )
}

fn wide_tree(count: usize) -> Vec<(String, Vec<u8>)> {
    (0..count)
        .map(|i| (format!("f{i:04}"), content_of(1000 + i)))
        .collect()
}

/// `ls -l` of a directory: `ReadTree` gives every file's size, and no file
/// is read to learn it.
#[tokio::test(flavor = "multi_thread")]
async fn test_read_tree_of_a_server_tree_gives_sizes_without_reading_files() {
    let harness = Harness::new().await;
    let files = wide_tree(1000);
    let (entries, tree_id) = tree_of(&files);
    let (store, fake) = store_on(FakeServer {
        trees: HashMap::from([(tree_id.clone(), entries)]),
        ..FakeServer::default()
    })
    .await;
    let daemon = harness.daemon().clone();

    let entries = tokio::task::spawn_blocking(move || {
        let tree = store
            .get_tree(RepoPathBuf::root(), &TreeId::new(tree_id))
            .block_on()
            .unwrap();
        tree_entries(&daemon, &store, &tree, || true)
    })
    .await
    .unwrap();

    let sizes: Vec<Option<u64>> = entries
        .iter()
        .map(|entry| match &entry.kind {
            Some(v1alpha::tree_entry::Kind::File(file)) => file.size,
            other => panic!("not a file: {other:?}"),
        })
        .collect();
    let expected: Vec<Option<u64>> = files
        .iter()
        .map(|(_, content)| Some(content.len() as u64))
        .collect();
    assert_eq!(sizes, expected);
    assert!(fake.read_file_calls.lock().unwrap().is_empty());
}

/// `stat` of a file listed before: its size is known, so `StatFile` reads
/// nothing either, and listing the directory again asks for no sizes.
#[tokio::test(flavor = "multi_thread")]
async fn test_stat_file_after_read_tree_reads_no_file() {
    let harness = Harness::new().await;
    let files = vec![("big".to_owned(), content_of(10 << 20))];
    let (entries, tree_id) = tree_of(&files);
    let (store, fake) = store_on(FakeServer {
        trees: HashMap::from([(tree_id.clone(), entries)]),
        ..FakeServer::default()
    })
    .await;
    let daemon = harness.daemon().clone();
    let counts = Arc::clone(&fake);

    let (size, calls_after_first_listing, calls_after_second_listing) =
        tokio::task::spawn_blocking(move || {
            let tree = store
                .get_tree(RepoPathBuf::root(), &TreeId::new(tree_id))
                .block_on()
                .unwrap();
            tree_entries(&daemon, &store, &tree, || true);
            let after_first = counts.read_tree_calls.load(Ordering::SeqCst);
            tree_entries(&daemon, &store, &tree, || true);
            let after_second = counts.read_tree_calls.load(Ordering::SeqCst);
            let size = Sizes::new(&daemon, &store)
                .get(
                    &RepoPathBuf::from_internal_string("big").unwrap(),
                    &FileId::new(git_blob_id(&files[0].1)),
                )
                .unwrap();
            (size, after_first, after_second)
        })
        .await
        .unwrap();

    assert_eq!(size, 10 << 20);
    assert_eq!(calls_after_second_listing, calls_after_first_listing);
    assert!(fake.read_file_calls.lock().unwrap().is_empty());
}

/// A content cache in `dir`, which `harness`'s jj-daemon uses from now on,
/// with a stall timeout of `stall` and empty chunks every `tick`.
fn use_cache(
    harness: &Harness,
    dir: &std::path::Path,
    options: ContentCacheOptions,
    stall: Duration,
    tick: Duration,
) -> Arc<ContentCache> {
    let cache = Arc::new(
        ContentCache::open(dir.to_owned(), options)
            .unwrap()
            .with_timeouts(stall, tick),
    );
    harness.daemon().vfs.set_content_cache(Ok(cache.clone()));
    cache
}

/// A jj-daemon whose content cache is in a temporary directory, with a store
/// on `fake`.
struct Fixture {
    harness: Harness,
    dir: tempfile::TempDir,
    cache: Arc<ContentCache>,
    store: Arc<Store>,
    fake: Arc<FakeServer>,
}

const STALL: Duration = Duration::from_secs(60);
const TICK: Duration = Duration::from_secs(3);

impl Fixture {
    async fn new(fake: FakeServer) -> Self {
        Self::with(fake, ContentCacheOptions::default(), STALL, TICK).await
    }

    async fn with(
        fake: FakeServer,
        options: ContentCacheOptions,
        stall: Duration,
        tick: Duration,
    ) -> Self {
        let harness = Harness::new().await;
        let dir = tempfile::tempdir().unwrap();
        let cache = use_cache(&harness, &dir.path().join("cache"), options, stall, tick);
        let (store, fake) = store_on(fake).await;
        Self {
            harness,
            dir,
            cache,
            store,
            fake,
        }
    }

    /// Opens the cache again, as the next jj-daemon does.
    fn reopen(&mut self) {
        let scratch = use_cache(
            &self.harness,
            &self.dir.path().join("scratch"),
            ContentCacheOptions::default(),
            STALL,
            TICK,
        );
        let old = std::mem::replace(&mut self.cache, scratch);
        assert_eq!(Arc::strong_count(&old), 1, "the cache is still in use");
        drop(old);
        self.cache = use_cache(
            &self.harness,
            &self.dir.path().join("cache"),
            ContentCacheOptions::default(),
            STALL,
            TICK,
        );
    }

    fn source(&self, id: &FileId) -> Source {
        Source {
            daemon: self.harness.daemon().clone(),
            store: self.store.clone(),
            path: RepoPathBuf::from_internal_string("file").unwrap(),
            id: id.clone(),
        }
    }

    fn key(&self, id: &FileId) -> crate::vfs::content_cache::Key {
        (super::namespace_of(&self.store).unwrap(), id.clone())
    }

    fn calls(&self) -> usize {
        self.fake.read_file_calls.lock().unwrap().len()
    }

    /// The names in the cache's `tmp/`, and how many files are under its
    /// `files/`.
    fn files_on_disk(&self) -> (Vec<String>, usize) {
        let tmp = std::fs::read_dir(self.cache.root().join("tmp"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        (tmp, count_files(&self.cache.root().join("files")))
    }

    /// The fetches and cache hits of the path `file`, as (count, bytes).
    fn fetches_and_hits(&self) -> ((u64, u64), (u64, u64)) {
        let stats = self.harness.daemon().stats.snapshot();
        let counts = |map: &HashMap<String, jj_daemon_api::debug_v1alpha::FetchCounts>| {
            map.get("file")
                .map_or((0, 0), |counts| (counts.count, counts.bytes))
        };
        (counts(&stats.fetches), counts(&stats.cache_hits))
    }

    /// The demand reads, as (hit, joined, miss).
    fn demand_reads(&self) -> (u64, u64, u64) {
        let reads = self.harness.daemon().stats.snapshot().demand_reads;
        (reads["hit"], reads["joined"], reads["miss"])
    }
}

fn count_files(dir: &std::path::Path) -> usize {
    std::fs::read_dir(dir).map_or(0, |entries| {
        entries
            .map(|entry| {
                let entry = entry.unwrap();
                if entry.file_type().unwrap().is_dir() {
                    count_files(&entry.path())
                } else {
                    1
                }
            })
            .sum()
    })
}

/// The lengths of the files under `dir`, at any depth.
fn file_lengths(dir: &std::path::Path) -> Vec<u64> {
    std::fs::read_dir(dir).map_or(vec![], |entries| {
        entries
            .flat_map(|entry| {
                let entry = entry.unwrap();
                if entry.file_type().unwrap().is_dir() {
                    file_lengths(&entry.path())
                } else {
                    vec![entry.metadata().unwrap().len()]
                }
            })
            .collect()
    })
}

/// Starts a `ReadFile` of `source` as the handler does, and returns its
/// messages as they come.
async fn start_read(
    source: &Source,
    offset: u64,
    length: Option<u64>,
) -> tokio::sync::mpsc::Receiver<Result<v1alpha::ReadFileResponse, tonic::Status>> {
    let route = tokio::task::spawn_blocking({
        let source = source.clone();
        move || super::cache_route(&source)
    })
    .await
    .unwrap()
    .unwrap();
    let route = route.expect("a jj-server file goes through the cache");
    let (tx, rx) = tokio::sync::mpsc::channel(4);
    tokio::spawn(super::serve_cached(
        route,
        source.clone(),
        offset,
        length,
        tx,
    ));
    rx
}

/// Reads all a `ReadFile` request sends, without the empty chunks.
async fn read_through_daemon(
    source: &Source,
    offset: u64,
    length: Option<u64>,
) -> Result<Vec<u8>, tonic::Status> {
    let mut rx = start_read(source, offset, length).await;
    let mut content = vec![];
    while let Some(chunk) = rx.recv().await {
        let chunk: v1alpha::ReadFileResponse = chunk?;
        assert!(chunk.data.len() <= jjfsd_proto::MAX_CHUNK_BYTES);
        content.extend_from_slice(&chunk.data);
    }
    Ok(content)
}

/// [`read_through_daemon`] on a task of its own.
fn spawn_read(
    source: &Source,
    offset: u64,
    length: Option<u64>,
) -> tokio::task::JoinHandle<Result<Vec<u8>, tonic::Status>> {
    let source = source.clone();
    tokio::spawn(async move { read_through_daemon(&source, offset, length).await })
}

/// Waits up to 10 s for `done`.
async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !done() {
        assert!(tokio::time::Instant::now() < deadline, "{what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A fake jj-server with the one file `content`, and its id.
fn serving(content: &[u8]) -> (FakeServer, FileId) {
    let id = git_blob_id(content);
    let fake = FakeServer {
        files: HashMap::from([(id.clone(), content.to_vec())]),
        ..FakeServer::default()
    };
    (fake, FileId::new(id))
}

/// A semaphore with no permits, for [`FakeServer::held`].
fn held() -> Arc<tokio::sync::Semaphore> {
    Arc::new(tokio::sync::Semaphore::new(0))
}

/// A 10 MiB file read in 128 KiB requests is downloaded from jj-server
/// once, whole; every later range is read from the cached file.
#[tokio::test(flavor = "multi_thread")]
async fn test_ranged_reads_download_the_file_once() {
    let content = content_of(10 << 20);
    let (fake, id) = serving(&content);
    let fixture = Fixture::new(fake).await;
    let source = fixture.source(&id);

    let mut read = vec![];
    for offset in (0..content.len() as u64).step_by(128 << 10) {
        read.extend(
            read_through_daemon(&source, offset, Some(128 << 10))
                .await
                .unwrap(),
        );
    }

    assert_eq!(read, content);
    // With no size known, a read with a length past 512 MiB, which
    // jj-server-lib streams without holding it: jj-daemon checks the file.
    assert_eq!(
        *fixture.fake.read_file_calls.lock().unwrap(),
        [(0, u64::MAX)]
    );
    assert!(fixture.fake.bytes_sent.load(Ordering::SeqCst) <= 11 << 20);
    let len = content.len() as u64;
    assert_eq!(
        fixture.fetches_and_hits(),
        ((1, len), (79, len - (128 << 10)))
    );
    assert_eq!(fixture.files_on_disk(), (vec![], 1));
}

/// With the file's size known, the download is checked as it streams, and
/// a range starts the download as a whole read does.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_read_with_a_known_size_downloads_the_file() {
    let content = content_of(3 << 20);
    let (fake, id) = serving(&content);
    let fixture = Fixture::new(fake).await;
    fixture
        .harness
        .daemon()
        .vfs
        .cache_size(id.clone(), content.len() as u64);

    let read = read_through_daemon(&fixture.source(&id), 5, Some(10))
        .await
        .unwrap();

    assert_eq!(read, &content[5..15]);
    assert_eq!(*fixture.fake.read_file_calls.lock().unwrap(), [(0, 0)]);
}

/// Ranges at the start, in the middle and at the end; past the end (also
/// before the size is known) and of length 0, which send nothing.
#[tokio::test(flavor = "multi_thread")]
async fn test_ranges_of_a_cached_file() {
    let content = content_of(3 << 20);
    let len = content.len() as u64;
    let (fake, id) = serving(&content);
    let fixture = Fixture::new(fake).await;
    let source = fixture.source(&id);
    let read = |offset, length| read_through_daemon(&source, offset, length);
    let tail = &content[content.len() - 3..];

    // Past the end, with the size known only from the download.
    assert_eq!(read(len + 5, Some(1)).await.unwrap(), b"");
    assert_eq!(read(0, None).await.unwrap(), content);
    assert_eq!(read(0, Some(10)).await.unwrap(), &content[..10]);
    assert_eq!(
        read(1 << 20, Some(3)).await.unwrap(),
        &content[1 << 20..(1 << 20) + 3]
    );
    assert_eq!(read(len - 3, Some(100)).await.unwrap(), tail);
    assert_eq!(read(len - 3, None).await.unwrap(), tail);
    assert_eq!(read(len, None).await.unwrap(), b"");
    assert_eq!(read(len + 5, Some(1)).await.unwrap(), b"");
    assert_eq!(read(7, Some(0)).await.unwrap(), b"");
    assert_eq!(fixture.calls(), 1);
}

/// `StatFile`, `ReadFile`, `ReadSymlink` and `ReadTree` of `fixture`'s
/// store, as their handlers do them.
async fn reads(
    fixture: &Fixture,
    tree_id: &TreeId,
    file_id: &FileId,
    symlink_id: &SymlinkId,
) -> [(&'static str, Result<(), tonic::Status>); 4] {
    let source = fixture.source(file_id);
    let lookup = tokio::task::spawn_blocking({
        let source = source.clone();
        move || super::stat_lookup(&source)
    })
    .await
    .unwrap();
    let stat = match lookup {
        Ok(lookup) => super::stat_size(&source, lookup).await.map(drop),
        Err(status) => Err(status),
    };
    let file = read_through_daemon(&source, 0, None).await.map(drop);
    let (daemon, store) = (source.daemon, source.store);
    let (tree_id, symlink_id) = (tree_id.clone(), symlink_id.clone());
    let (symlink, tree) = tokio::task::spawn_blocking(move || {
        let path = RepoPathBuf::from_internal_string("link").unwrap();
        let symlink = super::read_symlink(&daemon, &store, &path, &symlink_id);
        let tree = read_tree_entries(
            &daemon,
            &store,
            RepoPathBuf::root(),
            &tree_id,
            super::READ_TREE_LOOKUP_BUDGET,
        );
        (symlink.map(drop), tree.map(drop))
    })
    .await
    .unwrap();
    [
        ("StatFile", stat),
        ("ReadFile", file),
        ("ReadSymlink", symlink.map_err(super::backend_status)),
        ("ReadTree", tree.map_err(super::backend_status)),
    ]
}

/// Asserts that `result` failed with `SERVER_UNAVAILABLE`.
fn assert_status_server_unavailable(result: Result<(), tonic::Status>, what: &str) {
    let status = result.expect_err(what);
    assert_eq!(
        status.code(),
        tonic::Code::Unavailable,
        "{what}: {status:?}"
    );
    assert_eq!(
        reason_of(&status),
        jj_daemon_api::reason::SERVER_UNAVAILABLE,
        "{what}"
    );
}

/// `ReadTree` through jj-daemon's gRPC service while jj-server refuses
/// connections: jjfsd gets `SERVER_UNAVAILABLE`, reason included.
#[tokio::test(flavor = "multi_thread")]
async fn test_read_tree_rpc_while_jj_server_refuses_is_server_unavailable() {
    let harness = Harness::new().await;
    let local = harness.repo().loader().clone();
    let refusing = jj_lib::repo::RepoLoader::new(
        local.settings().clone(),
        store_at(format!("http://{}", closed_port()), "proj-1", "repo-1"),
        local.workspace_store().clone(),
        local.op_store().clone(),
        local.op_heads_store().clone(),
        local.index_store().clone(),
        local.submodule_store().clone(),
    );
    // The harness's workspace as jj-daemon loads it, its store on jj-server.
    let workspace = &harness.workspace;
    add_workspace(
        &harness,
        &workspace.repository_id,
        &workspace.workspace_name,
        refusing,
        "default",
    );
    let result = harness
        .objects()
        .await
        .read_tree(v1alpha::ReadTreeRequest {
            workspace: Some(harness.workspace.clone()),
            repo_path: String::new(),
            tree_id: git_blob_id(b"any tree"),
            page_token: String::new(),
            page_size: 0,
        })
        .await;
    assert_status_server_unavailable(result.map(drop), "ReadTree");
}

/// While jj-server refuses connections or answers `UNAVAILABLE`, every read
/// fails with `UNAVAILABLE`, which jjfsd retries, and nothing of the failure
/// stays: the same reads succeed once jj-server is back.
#[tokio::test(flavor = "multi_thread")]
async fn test_reads_while_jj_server_is_down_are_unavailable() {
    let content = content_of(1000);
    let (entries, tree_id) = tree_of(&[("file".to_owned(), content.clone())]);
    let file_id = git_blob_id(&content);
    let symlink_id = git_blob_id(b"target");
    let mut fixture = Fixture::new(FakeServer {
        trees: HashMap::from([(tree_id.clone(), entries)]),
        files: HashMap::from([(file_id.clone(), content)]),
        symlinks: HashMap::from([(symlink_id.clone(), "target".to_owned())]),
        down: AtomicBool::new(true),
        ..FakeServer::default()
    })
    .await;
    let tree_id = TreeId::new(tree_id);
    let file_id = FileId::new(file_id);
    let symlink_id = SymlinkId::new(symlink_id);
    let reachable = fixture.store.clone();
    let refusing = store_at(format!("http://{}", closed_port()), "proj-1", "repo-1");
    for (down, store) in [
        ("refusing", refusing),
        ("answering UNAVAILABLE", reachable.clone()),
    ] {
        fixture.store = store;
        for (rpc, result) in reads(&fixture, &tree_id, &file_id, &symlink_id).await {
            assert_status_server_unavailable(result, &format!("{rpc} while jj-server is {down}"));
        }
        // The failed download's entry goes after its readers are woken; until
        // then a read gets the old error, by design, and jjfsd retries. So the
        // next phase, and the reads once jj-server is back, start afresh.
        until("the failed download's entry is gone", || {
            fixture.cache.entry(&fixture.key(&file_id)).is_none()
        })
        .await;
    }

    fixture.fake.down.store(false, Ordering::SeqCst);
    fixture.store = reachable;
    for (rpc, result) in reads(&fixture, &tree_id, &file_id, &symlink_id).await {
        result.unwrap_or_else(|status| panic!("{rpc} once jj-server is back: {status:?}"));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_read_of_a_missing_file_is_not_found() {
    let fixture = Fixture::new(FakeServer::default()).await;
    let id = FileId::new(git_blob_id(b"missing"));
    let err = read_through_daemon(&fixture.source(&id), 0, None)
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::NotFound, "{err}");
    // The entry goes after the reply.
    until("the entry is gone", || {
        fixture.cache.entry(&fixture.key(&id)).is_none()
    })
    .await;
    assert_eq!(fixture.files_on_disk(), (vec![], 0));
}

/// Content that doesn't hash to its id is never cached, with or without
/// the size known: the reader gets the error, and nothing is left.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_wrong_digest_caches_nothing() {
    for known_size in [false, true] {
        let content = content_of(200 << 10);
        let id = git_blob_id(b"other content");
        let fixture = Fixture::new(FakeServer {
            files: HashMap::from([(id.clone(), content.clone())]),
            ..FakeServer::default()
        })
        .await;
        let id = FileId::new(id);
        if known_size {
            fixture
                .harness
                .daemon()
                .vfs
                .cache_size(id.clone(), content.len() as u64);
        }
        let source = fixture.source(&id);

        let err = read_through_daemon(&source, 0, Some(10)).await.unwrap_err();

        assert!(err.message().contains("ReadFile"), "{known_size}: {err}");
        until("the entry is gone", || {
            fixture.cache.entry(&fixture.key(&id)).is_none()
        })
        .await;
        assert_eq!(fixture.files_on_disk(), (vec![], 0));
        // Not remembered as broken: the next read asks again.
        read_through_daemon(&source, 0, Some(10)).await.unwrap_err();
        assert_eq!(fixture.calls(), 2);
        // Two failed waits. With the size, jj-server-lib's check failed the
        // streams; without, jj-daemon checked the downloaded files.
        let stats = fixture.harness.daemon().stats.snapshot();
        assert_eq!(fixture.demand_reads(), (0, 0, 0));
        assert_eq!(stats.demand_reads["failed"], 2, "{known_size}");
        let failed_streams = if known_size { 2 } else { 0 };
        assert_eq!(
            stats.backend_op_failures["file_streams"], failed_streams,
            "{known_size}"
        );
    }
}

/// A cached file that can't be read (here: cut short) is removed and
/// downloaded again.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_broken_cached_file_is_downloaded_again() {
    use std::os::unix::fs::PermissionsExt as _;

    let content = content_of(1000);
    let (fake, id) = serving(&content);
    let fixture = Fixture::new(fake).await;
    let source = fixture.source(&id);
    read_through_daemon(&source, 0, None).await.unwrap();
    let path = fixture
        .cache
        .ensure(&fixture.key(&id), None, |_| panic!("no download"))
        .await
        .unwrap()
        .path
        .clone();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(10)
        .unwrap();

    assert_eq!(
        read_through_daemon(&source, 0, None).await.unwrap(),
        content
    );
    assert_eq!(fixture.calls(), 2);
}

/// A cached file that can't be opened for a reason that says nothing about
/// it (here: no permission; in production, out of descriptors) stays: the
/// read fails with `UNAVAILABLE`, and nothing is downloaded again.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_cached_file_that_cannot_be_opened_stays() {
    use std::os::unix::fs::PermissionsExt as _;

    if jj_daemon_api::endpoint::euid() == 0 {
        return; // root opens any file.
    }
    let content = content_of(1000);
    let (fake, id) = serving(&content);
    let fixture = Fixture::new(fake).await;
    let source = fixture.source(&id);
    read_through_daemon(&source, 0, None).await.unwrap();
    let path = fixture
        .cache
        .ensure(&fixture.key(&id), None, |_| panic!("no download"))
        .await
        .unwrap()
        .path
        .clone();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();

    let err = read_through_daemon(&source, 0, None).await.unwrap_err();

    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o400)).unwrap();
    assert_eq!(err.code(), tonic::Code::Unavailable, "{err}");
    assert!(path.exists());
    assert_eq!(fixture.calls(), 1);
}

/// The same file id in two jj-server repositories is two cached files:
/// each is downloaded from its own repository.
#[tokio::test(flavor = "multi_thread")]
async fn test_repositories_have_their_own_cached_files() {
    let content = content_of(1000);
    let (fake, id) = serving(&content);
    let (other_fake, _) = serving(&content);
    let fixture = Fixture::new(fake).await;
    let (other_store, other_fake) = store_of(other_fake, "proj-1", "repo-2").await;
    let other = Source {
        store: other_store,
        ..fixture.source(&id)
    };

    read_through_daemon(&fixture.source(&id), 0, None)
        .await
        .unwrap();
    assert_eq!(read_through_daemon(&other, 0, None).await.unwrap(), content);

    assert_eq!(fixture.calls(), 1);
    assert_eq!(other_fake.read_file_calls.lock().unwrap().len(), 1);
    assert_eq!(count_files(&fixture.cache.root().join("files")), 2);
}

/// Two reads of a file at once share one download.
#[tokio::test(flavor = "multi_thread")]
async fn test_concurrent_reads_share_one_download() {
    let content = content_of(1 << 20);
    let (fake, id) = serving(&content);
    let held = held();
    let fixture = Fixture::new(FakeServer {
        held: Some(held.clone()),
        ..fake
    })
    .await;
    let source = fixture.source(&id);
    let key = fixture.key(&id);

    let first = spawn_read(&source, 0, None);
    let second = spawn_read(&source, 10, Some(5));
    until("both reads wait", || {
        fixture.cache.entry(&key) == Some((State::Downloading, 2, false))
    })
    .await;
    held.add_permits(1);

    assert_eq!(first.await.unwrap().unwrap(), content);
    assert_eq!(second.await.unwrap().unwrap(), &content[10..15]);
    assert_eq!(fixture.calls(), 1);
    // Neither found the file ready: no hits.
    assert_eq!(fixture.fetches_and_hits().1, (0, 0));
    assert_eq!(fixture.demand_reads(), (0, 1, 1));
    read_through_daemon(&source, 0, Some(1)).await.unwrap();
    assert_eq!(fixture.demand_reads(), (1, 1, 1));
    let stats = fixture.harness.daemon().stats.snapshot();
    assert_eq!(stats.backend_ops["file_streams"], 1);
    assert_eq!(stats.backend_op_failures["file_streams"], 0);
}

/// A read that waits for a download that makes progress sends empty
/// chunks, so that jjfsd doesn't give up on it.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_waiting_read_sends_empty_chunks() {
    let content = content_of(20 << 16);
    let (fake, id) = serving(&content);
    let fixture = Fixture::with(
        FakeServer {
            chunk_delay: Duration::from_millis(50),
            ..fake
        },
        ContentCacheOptions::default(),
        STALL,
        Duration::from_millis(50),
    )
    .await;
    let mut rx = start_read(&fixture.source(&id), 0, None).await;

    for _ in 0..2 {
        assert_eq!(rx.recv().await.unwrap().unwrap().data, b"");
    }
    let mut read = vec![];
    while let Some(chunk) = rx.recv().await {
        read.extend(chunk.unwrap().data);
    }
    assert_eq!(read, content);
}

/// A download that writes at 2.9 s and 12.6 s, 9.7 s apart, keeps a read
/// going with the real tick: jjfsd, which gives each message 10 s, gets one
/// within 10 s of the last.
#[tokio::test(start_paused = true)]
async fn test_a_moving_download_gets_replies_within_jjfsds_deadline() {
    use std::sync::atomic::AtomicU64;

    let progress = Arc::new(AtomicU64::new(0));
    let wait = {
        let progress = progress.clone();
        async move {
            tokio::time::sleep(Duration::from_millis(2900)).await;
            progress.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(9700)).await;
            progress.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(9500)).await;
        }
    };
    let (tx, mut rx) = tokio::sync::mpsc::channel(4);
    let waiter = tokio::spawn(async move {
        super::wait_with_keepalive(
            wait,
            crate::vfs::content_cache::TICK,
            || progress.load(Ordering::SeqCst),
            &tx,
        )
        .await
    });

    let mut replies = 0;
    while let Some(reply) = tokio::time::timeout(Duration::from_secs(10), rx.recv())
        .await
        .expect("no reply for 10 s")
    {
        reply.unwrap();
        replies += 1;
    }
    assert!(waiter.await.unwrap().is_some());
    assert_eq!(replies, 2);
}

/// A download whose size is unknown fails once jj-server sends more than
/// the cap, rather than filling the disk.
#[tokio::test(flavor = "multi_thread")]
async fn test_an_unknown_size_download_stops_at_the_cap() {
    let content = content_of(1 << 20);
    let (fake, id) = serving(&content);
    let fixture = Fixture::new(fake).await;
    let cache = Arc::new(
        ContentCache::open(
            fixture.dir.path().join("capped"),
            ContentCacheOptions::default(),
        )
        .unwrap()
        .with_timeouts(STALL, TICK)
        .with_max_unknown_size(100 << 10),
    );
    fixture
        .harness
        .daemon()
        .vfs
        .set_content_cache(Ok(cache.clone()));

    let err = read_through_daemon(&fixture.source(&id), 0, None)
        .await
        .unwrap_err();

    assert!(err.message().contains("jj-daemon's limit"), "{err}");
    until("the entry is gone", || {
        cache.entry(&fixture.key(&id)).is_none()
    })
    .await;
}

/// While jj-server sends nothing, a waiting read sends no empty chunks
/// either, so that jjfsd's own deadline ends it.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_read_sends_no_empty_chunks_without_progress() {
    let content = content_of(1000);
    let (fake, id) = serving(&content);
    let held = held();
    let fixture = Fixture::with(
        FakeServer {
            held: Some(held.clone()),
            ..fake
        },
        ContentCacheOptions::default(),
        STALL,
        Duration::from_millis(50),
    )
    .await;
    let mut rx = start_read(&fixture.source(&id), 0, None).await;

    let waited = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await;

    assert!(waited.is_err(), "sent {waited:?}");
    held.add_permits(1);
}

/// A jj-server call that doesn't answer fails the read after the setup
/// stall timeout, well before the stall timeout for chunks.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_stalled_setup_fails_after_the_setup_stall_timeout() {
    let content = content_of(1000);
    let (fake, id) = serving(&content);
    let held = held();
    let fixture = Fixture::new(FakeServer {
        held: Some(held.clone()),
        ..fake
    })
    .await;
    let cache = Arc::new(
        ContentCache::open(
            fixture.dir.path().join("setup"),
            ContentCacheOptions::default(),
        )
        .unwrap()
        .with_timeouts(STALL, TICK)
        .with_setup_stall_timeout(Duration::from_millis(300)),
    );
    fixture.harness.daemon().vfs.set_content_cache(Ok(cache));

    let err = tokio::time::timeout(
        Duration::from_secs(5),
        read_through_daemon(&fixture.source(&id), 0, None),
    )
    .await
    .expect("still waiting 5 s after the setup stall timeout")
    .unwrap_err();

    assert_eq!(err.code(), tonic::Code::Unavailable, "{err}");
    assert!(err.message().contains("sent nothing"), "{err}");
    held.add_permits(1);
}

/// jjfsd gives up on a read while jj-server stalls: the download stops, its
/// file and entry go, and the call to jj-server ends.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_dropped_read_ends_while_jj_server_stalls() {
    let content = content_of(1 << 20);
    let (fake, id) = serving(&content);
    let fixture = Fixture::new(FakeServer {
        stall_after_first_chunk: true,
        ..fake
    })
    .await;
    // With the size known, a download stops when no reader is left.
    fixture
        .harness
        .daemon()
        .vfs
        .cache_size(id.clone(), content.len() as u64);
    let rx = start_read(&fixture.source(&id), 0, None).await;
    until("jj-server sent a chunk", || {
        fixture.fake.bytes_sent.load(Ordering::SeqCst) > 0
    })
    .await;

    drop(rx);

    let key = fixture.key(&id);
    tokio::time::timeout(Duration::from_secs(3), async {
        while fixture.cache.entry(&key).is_some()
            || !fixture.files_on_disk().0.is_empty()
            || fixture.fake.streams_dropped.load(Ordering::SeqCst) == 0
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the download still runs 3 s after jjfsd went away");
}

/// A reader that leaves while jj-server holds the setup stops the download:
/// a cancelled wait, neither a stall nor a failed file stream.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_reader_leaving_during_setup_is_not_a_stall() {
    let content = content_of(1000);
    let (fake, id) = serving(&content);
    let held = held();
    let fixture = Fixture::with(
        FakeServer {
            held: Some(held.clone()),
            ..fake
        },
        ContentCacheOptions::default(),
        Duration::from_secs(5),
        TICK,
    )
    .await;
    // With the size known, a download stops when no reader is left.
    fixture
        .harness
        .daemon()
        .vfs
        .cache_size(id.clone(), content.len() as u64);
    let key = fixture.key(&id);
    let rx = start_read(&fixture.source(&id), 0, None).await;
    until("the call started", || fixture.calls() == 1).await;

    drop(rx);

    until("the download stopped", || {
        fixture
            .cache
            .entry(&key)
            .is_some_and(|(state, ..)| state == State::Leaving)
    })
    .await;
    let stats = fixture.harness.daemon().stats.snapshot();
    assert_eq!(stats.stalled_calls_running, 0);
    assert_eq!(stats.demand_reads["cancelled"], 1);
    held.add_permits(1);
    until("the entry is gone", || fixture.cache.entry(&key).is_none()).await;
    let stats = fixture.harness.daemon().stats.snapshot();
    assert_eq!(stats.stalled_calls_abandoned, 0);
    assert_eq!(stats.backend_op_failures["file_streams"], 0);
}

/// jj-server holds its answer past the stall timeout: the readers get the
/// error then, but no second call for the file starts until the first one
/// returns, or for one more stall timeout at most. A reader that comes
/// meanwhile gets the error at once, rather than waiting past jjfsd's
/// deadline; one that comes after downloads afresh.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_stalled_setup_keeps_the_entry_one_more_stall_timeout() {
    let content = content_of(1000);
    let (fake, id) = serving(&content);
    let held = held();
    let stall = Duration::from_millis(400);
    let fixture = Fixture::with(
        FakeServer {
            held: Some(held.clone()),
            ..fake
        },
        ContentCacheOptions::default(),
        stall,
        TICK,
    )
    .await;
    let source = fixture.source(&id);
    let key = fixture.key(&id);

    let err = read_through_daemon(&source, 0, None).await.unwrap_err();
    let left = tokio::time::Instant::now();
    assert_eq!(err.code(), tonic::Code::Unavailable, "{err}");
    assert!(err.message().contains("sent nothing"), "{err}");
    assert_eq!(fixture.cache.entry(&key), Some((State::Leaving, 0, false)));
    let stalled = || {
        let stats = fixture.harness.daemon().stats.snapshot();
        (stats.stalled_calls_running, stats.stalled_calls_abandoned)
    };
    assert_eq!(stalled(), (1, 0));

    let err = read_through_daemon(&source, 0, None).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::Unavailable, "{err}");
    assert_eq!(fixture.calls(), 1, "a second call started");
    assert!(left.elapsed() < stall / 2, "waited {:?}", left.elapsed());

    until("the entry is gone", || fixture.cache.entry(&key).is_none()).await;
    assert!(left.elapsed() >= stall - Duration::from_millis(100));
    let next = spawn_read(&source, 0, None);
    until("the second call started", || fixture.calls() == 2).await;
    // The first call never returned: jj-daemon stopped waiting for it.
    assert_eq!(stalled(), (0, 1));
    held.add_permits(2);
    assert_eq!(next.await.unwrap().unwrap(), content);
    assert_eq!(fixture.calls(), 2);
    let stats = fixture.harness.daemon().stats.snapshot();
    assert_eq!(stats.backend_ops["file_streams"], 2);
    assert_eq!(stats.backend_op_failures["file_streams"], 1);
    assert_eq!(fixture.files_on_disk(), (vec![], 1));
}

/// `StatFile` of a file whose size is unknown downloads it. The download
/// runs to its end after the caller went away, and the next read is a hit.
#[tokio::test(flavor = "multi_thread")]
async fn test_stat_file_downloads_once_and_the_read_is_a_hit() {
    let content = content_of(300 << 10);
    let (fake, id) = serving(&content);
    let held = held();
    let fixture = Fixture::new(FakeServer {
        held: Some(held.clone()),
        ..fake
    })
    .await;
    let source = fixture.source(&id);

    let stat = tokio::spawn({
        let source = source.clone();
        async move {
            let lookup = tokio::task::spawn_blocking({
                let source = source.clone();
                move || super::stat_lookup(&source)
            })
            .await
            .unwrap()?;
            super::stat_size(&source, lookup).await
        }
    });
    until("the download started", || fixture.calls() == 1).await;
    stat.abort();
    assert!(stat.await.unwrap_err().is_cancelled());
    held.add_permits(1);
    let key = fixture.key(&id);
    until("the download ended", || {
        fixture.cache.entry(&key) == Some((State::Ready, 0, false))
    })
    .await;
    // The download learned the length, though its requester went away.
    assert_eq!(
        fixture.harness.daemon().vfs.sizes.learned(&id),
        Some(content.len() as u64)
    );

    assert_eq!(
        read_through_daemon(&source, 0, None).await.unwrap(),
        content
    );
    assert_eq!(fixture.calls(), 1);
    let len = content.len() as u64;
    assert_eq!(fixture.fetches_and_hits(), ((1, len), (1, len)));
}

/// A file that can't be written to disk fails the read with `UNAVAILABLE`,
/// leaves nothing, and the next read tries again.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_write_error_fails_the_read_and_leaves_nothing() {
    use std::os::unix::fs::PermissionsExt as _;

    let content = content_of(1000);
    let (fake, id) = serving(&content);
    let fixture = Fixture::new(fake).await;
    let source = fixture.source(&id);
    let tmp = fixture.cache.root().join("tmp");
    std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o500)).unwrap();

    let err = read_through_daemon(&source, 0, None).await.unwrap_err();

    std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o700)).unwrap();
    assert_eq!(err.code(), tonic::Code::Unavailable, "{err}");
    assert!(err.message().contains("tmp"), "{err}");
    // The entry goes after the reply.
    until("the entry is gone", || {
        fixture.cache.entry(&fixture.key(&id)).is_none()
    })
    .await;
    assert_eq!(fixture.files_on_disk(), (vec![], 0));
    assert_eq!(
        read_through_daemon(&source, 0, None).await.unwrap(),
        content
    );
}

/// A file that can't be renamed into the cache is served from its
/// temporary file to every reader that waited, after one download; it
/// stays, as the newest transient file, after they are done.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_rename_failure_serves_the_transient_file() {
    use std::os::unix::fs::PermissionsExt as _;

    let content = content_of(1000);
    let (fake, id) = serving(&content);
    let held = held();
    let fixture = Fixture::new(FakeServer {
        held: Some(held.clone()),
        ..fake
    })
    .await;
    let source = fixture.source(&id);
    let key = fixture.key(&id);
    let files = fixture.cache.root().join("files");
    std::fs::set_permissions(&files, std::fs::Permissions::from_mode(0o500)).unwrap();

    let first = spawn_read(&source, 0, None);
    let second = spawn_read(&source, 3, Some(4));
    until("both reads wait", || {
        fixture.cache.entry(&key) == Some((State::Downloading, 2, false))
    })
    .await;
    held.add_permits(1);
    let (first, second) = (first.await.unwrap(), second.await.unwrap());

    std::fs::set_permissions(&files, std::fs::Permissions::from_mode(0o700)).unwrap();
    assert_eq!(first.unwrap(), content);
    assert_eq!(second.unwrap(), &content[3..7]);
    assert_eq!(fixture.calls(), 1);
    assert_eq!(fixture.cache.entry(&key), Some((State::Ready, 0, true)));
    let (tmp, cached) = fixture.files_on_disk();
    assert_eq!((tmp.len(), cached), (1, 0));
}

/// With `--no-content-cache`, a file read in many ranges is still
/// downloaded once: the newest transient files stay between the reads, a
/// newer one next to it.
#[tokio::test(flavor = "multi_thread")]
async fn test_without_the_cache_ranges_of_a_file_make_one_download() {
    let content = content_of(10 << 20);
    let other = content_of(1000);
    let (fake, id) = serving(&content);
    let other_id = git_blob_id(&other);
    let mut files = fake.files.clone();
    files.insert(other_id.clone(), other.clone());
    let fixture = Fixture::with(
        FakeServer { files, ..fake },
        ContentCacheOptions {
            persistent: false,
            ..ContentCacheOptions::default()
        },
        STALL,
        TICK,
    )
    .await;
    let source = fixture.source(&id);

    let mut read = vec![];
    for offset in (0..content.len() as u64).step_by(128 << 10) {
        read.extend(
            read_through_daemon(&source, offset, Some(128 << 10))
                .await
                .unwrap(),
        );
    }

    assert_eq!(read, content);
    assert_eq!(fixture.calls(), 1);
    assert_eq!(
        fixture.cache.entry(&fixture.key(&id)),
        Some((State::Ready, 0, true))
    );
    assert_eq!(fixture.files_on_disk().1, 0);

    let other_id = FileId::new(other_id);
    assert_eq!(
        read_through_daemon(&fixture.source(&other_id), 0, None)
            .await
            .unwrap(),
        other
    );
    assert_eq!(
        fixture.cache.entry(&fixture.key(&id)),
        Some((State::Ready, 0, true))
    );
    assert_eq!(fixture.files_on_disk().0.len(), 2);
}

/// A jj-daemon that stopped cleanly leaves its cache to the next one: a
/// file it read is read again without jj-server, and `StatFile` finds its
/// size, with no size known otherwise.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_clean_stop_keeps_the_cache() {
    let content = content_of(1 << 20);
    let (fake, id) = serving(&content);
    let mut fixture = Fixture::new(fake).await;
    read_through_daemon(&fixture.source(&id), 0, None)
        .await
        .unwrap();
    fixture.cache.close();
    fixture.cache.finish(Duration::from_secs(5)).await;
    assert!(fixture.cache.root().join("clean").exists());

    // The next jj-daemon, with a jj-server that has no files.
    fixture.reopen();
    (fixture.store, fixture.fake) = store_on(FakeServer::default()).await;
    assert!(!fixture.cache.root().join("clean").exists());
    // The read learned the length; the next jj-daemon starts without it.
    fixture.harness.daemon().vfs.sizes.forget_learned(&id);
    assert_eq!(fixture.harness.daemon().vfs.cached_size(&id), None);
    let source = fixture.source(&id);

    let size = tokio::task::spawn_blocking({
        let source = source.clone();
        move || match super::stat_lookup(&source).unwrap() {
            super::StatLookup::Known(size) => size,
            super::StatLookup::Download(..) => panic!("no size"),
        }
    })
    .await
    .unwrap();
    assert_eq!(size, content.len() as u64);
    assert_eq!(
        read_through_daemon(&source, 0, None).await.unwrap(),
        content
    );
    assert_eq!(fixture.calls(), 0);
}

/// Without a clean stop, the next jj-daemon drops the cache.
#[tokio::test(flavor = "multi_thread")]
async fn test_without_a_clean_stop_the_cache_is_dropped() {
    let content = content_of(1000);
    let (fake, id) = serving(&content);
    let mut fixture = Fixture::new(fake).await;
    read_through_daemon(&fixture.source(&id), 0, None)
        .await
        .unwrap();
    assert_eq!(fixture.files_on_disk(), (vec![], 1));

    fixture.reopen();

    assert_eq!(fixture.files_on_disk(), (vec![], 0));
    read_through_daemon(&fixture.source(&id), 0, None)
        .await
        .unwrap();
    assert_eq!(fixture.calls(), 2);
}

/// Stopping fails a running download: its file is not published. A
/// download stopped while its jj-server call still runs can't publish, so
/// the cache is marked clean without waiting for the call.
#[tokio::test(flavor = "multi_thread")]
async fn test_stop_fails_a_running_download() {
    let content = content_of(1000);
    let (fake, id) = serving(&content);
    let held = held();
    let fixture = Fixture::new(FakeServer {
        held: Some(held.clone()),
        ..fake
    })
    .await;
    let source = fixture.source(&id);
    let key = fixture.key(&id);
    let read = spawn_read(&source, 0, None);
    until("the download started", || fixture.calls() == 1).await;

    fixture.cache.close();
    let err = read.await.unwrap().unwrap_err();
    assert_eq!(err.code(), tonic::Code::Unavailable, "{err}");
    // The call to jj-server is still held, and the entry leaving.
    assert_eq!(fixture.cache.entry(&key), Some((State::Leaving, 0, false)));
    fixture.cache.finish(Duration::from_millis(200)).await;
    assert!(fixture.cache.root().join("clean").exists());

    held.add_permits(1);
    until("the download is gone", || {
        fixture.cache.entry(&key).is_none()
    })
    .await;
    assert_eq!(fixture.files_on_disk(), (vec![], 0));
    let err = read_through_daemon(&source, 0, None).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::Unavailable, "{err}");
}

/// Sizes jj-server doesn't have (jj-server-daemon passes such entries on)
/// are asked for once per tree, not again on every listing.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_tree_without_server_sizes_is_asked_for_once() {
    let harness = Harness::new().await;
    let files = wide_tree(3);
    let (mut entries, tree_id) = tree_of(&files);
    for entry in &mut entries {
        if let Some(tree_value::Value::File(file)) =
            entry.value.as_mut().and_then(|value| value.value.as_mut())
        {
            file.size_bytes = None;
        }
    }
    let (store, fake) = store_on(FakeServer {
        trees: HashMap::from([(tree_id.clone(), entries)]),
        ..FakeServer::default()
    })
    .await;
    let daemon = harness.daemon().clone();
    let counts = Arc::clone(&fake);
    let (after_first, after_fourth) = tokio::task::spawn_blocking(move || {
        let tree = store
            .get_tree(RepoPathBuf::root(), &TreeId::new(tree_id))
            .block_on()
            .unwrap();
        tree_entries(&daemon, &store, &tree, || true);
        let after_first = counts.read_tree_calls.load(Ordering::SeqCst);
        for _ in 0..3 {
            tree_entries(&daemon, &store, &tree, || true);
        }
        (after_first, counts.read_tree_calls.load(Ordering::SeqCst))
    })
    .await
    .unwrap();
    assert_eq!(
        after_fourth, after_first,
        "every listing asked jj-server again"
    );
    let calls = harness.daemon().stats.snapshot().backend_ops;
    assert_eq!(calls["tree_sizes"], 1);
}

/// A slow jj-server doesn't hold `ReadTree` past its lookup budget: the
/// entries go out without sizes, and jjfsd asks with `StatFile`.
#[tokio::test(flavor = "multi_thread")]
async fn test_asking_for_sizes_stays_within_the_lookup_budget() {
    let harness = Harness::new().await;
    let files = wide_tree(3);
    let (entries, tree_id) = tree_of(&files);
    let (store, _fake) = store_on(FakeServer {
        trees: HashMap::from([(tree_id.clone(), entries)]),
        read_tree_delay: std::time::Duration::from_secs(4),
        ..FakeServer::default()
    })
    .await;
    let daemon = harness.daemon().clone();
    let (took, entries) = tokio::task::spawn_blocking(move || {
        // As the `read_tree` handler: the tree first, then the budget.
        let tree = store
            .get_tree(RepoPathBuf::root(), &TreeId::new(tree_id))
            .block_on()
            .unwrap();
        let start = std::time::Instant::now();
        let deadline = start + super::READ_TREE_LOOKUP_BUDGET;
        let entries = tree_entries(&daemon, &store, &tree, || {
            std::time::Instant::now() < deadline
        });
        (start.elapsed(), entries)
    })
    .await
    .unwrap();
    assert!(
        took < super::READ_TREE_LOOKUP_BUDGET + std::time::Duration::from_millis(500),
        "lookups took {took:?}, budget {:?}",
        super::READ_TREE_LOOKUP_BUDGET
    );
    assert_eq!(entries.len(), 3);
}

/// The entries of new files with `contents`, named `f0`, `f1` and so on.
fn new_files(contents: &[Vec<u8>]) -> Vec<v1alpha::ChangedEntry> {
    contents
        .iter()
        .enumerate()
        .map(|(i, content)| {
            changed(
                &format!("f{i}"),
                v1alpha::changed_entry::Kind::File(v1alpha::changed_entry::File {
                    file_id: git_blob_id(content),
                    executable: false,
                }),
            )
        })
        .collect()
}

/// A snapshot's files are looked up in jj-server as many at once as the store
/// allows, and no more: one at a time, a snapshot of many files would take a
/// round trip for each.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_snapshots_files_are_looked_up_in_parallel() {
    let limit = jj_server_lib::backend::CLIENT_BACKEND_CONCURRENCY;
    let contents: Vec<Vec<u8>> = (0..2 * limit).map(|i| content_of(1 + i)).collect();
    let (store, fake) = store_on(FakeServer {
        files: contents
            .iter()
            .map(|content| (git_blob_id(content), content.clone()))
            .collect(),
        read_file_barrier: Some(tokio::sync::Barrier::new(limit)),
        ..FakeServer::default()
    })
    .await;
    let entries = new_files(&contents);

    let stats = Stats::default();
    let checked = tokio::time::timeout(
        Duration::from_secs(30),
        check_entries(&store, &stats, &entries),
    )
    .await
    .expect("fewer lookups than the limit ran at once")
    .unwrap();

    let paths: Vec<&str> = checked
        .iter()
        .map(|(path, _)| path.as_internal_file_string())
        .collect();
    let expected: Vec<&str> = entries
        .iter()
        .map(|entry| entry.repo_path.as_str())
        .collect();
    assert_eq!(paths, expected);
    assert_eq!(fake.most_reading.load(Ordering::SeqCst), limit);
    assert_eq!(
        *fake.read_file_calls.lock().unwrap(),
        vec![(0, 1); 2 * limit],
        "one byte of each file, once"
    );
}

/// Of several files that jj-server doesn't have, the first entry's is
/// reported, even if the answer about a later one comes first.
#[tokio::test(flavor = "multi_thread")]
async fn test_the_first_missing_file_of_a_snapshot_is_reported() {
    let contents: Vec<Vec<u8>> = (1..4).map(content_of).collect();
    let (store, _fake) = store_on(FakeServer {
        files: HashMap::from([(git_blob_id(&contents[0]), contents[0].clone())]),
        slow_file: Some(git_blob_id(&contents[1])),
        ..FakeServer::default()
    })
    .await;

    let entries = new_files(&contents);
    let result = check_entries(&store, &Stats::default(), &entries).await;

    match result {
        Err(ApplyError::Invalid { path, message, .. }) => {
            assert_eq!(path, "f1");
            assert!(message.contains("names no object"), "{message}");
        }
        other => panic!("not refused: {other:?}"),
    }
}

/// What jjfsd receives on the content socket for `source`, served as
/// jj-daemon serves one request: the `pending` frames, then the terminal
/// reply with its descriptors.
async fn hand_over(
    source: &Source,
) -> (
    usize,
    v1alpha::open_content_response::Reply,
    Vec<std::os::fd::OwnedFd>,
) {
    let route = tokio::task::spawn_blocking({
        let source = source.clone();
        move || super::cache_route(&source)
    })
    .await
    .unwrap()
    .unwrap()
    .expect("a jj-server file goes through the cache");
    let (daemon_end, jjfsd_end) = tokio::net::UnixStream::pair().unwrap();
    let source = source.clone();
    let server = tokio::spawn(async move {
        let timeout = crate::vfs::content_socket::CALL_TIMEOUT;
        let opened = crate::vfs::content_socket::open(route, &source, &daemon_end, timeout)
            .await
            .unwrap();
        crate::vfs::content_socket::answer(&daemon_end, opened, &source.daemon, timeout)
            .await
            .unwrap();
    });
    let mut pending = 0;
    loop {
        let (reply, fds) = jjfsd_proto::content::read_frame::<v1alpha::OpenContentResponse>(
            &jjfsd_end,
            jjfsd_proto::content::MAX_RESPONSE_BYTES,
            1,
        )
        .await
        .unwrap();
        match reply.reply.unwrap() {
            v1alpha::open_content_response::Reply::Pending(_) => {
                assert!(fds.is_empty());
                pending += 1;
            }
            reply => {
                server.await.unwrap();
                return (pending, reply, fds);
            }
        }
    }
}

/// The descriptor of a `file` reply; panics on any other.
fn handed_file(
    (_, reply, fds): (
        usize,
        v1alpha::open_content_response::Reply,
        Vec<std::os::fd::OwnedFd>,
    ),
    size: usize,
) -> std::fs::File {
    assert_eq!(
        reply,
        v1alpha::open_content_response::Reply::File(v1alpha::OpenContentFile { size: size as u64 })
    );
    assert_eq!(fds.len(), 1);
    std::fs::File::from(fds.into_iter().next().unwrap())
}

fn read_whole(file: &std::fs::File, size: usize) -> Vec<u8> {
    use std::os::unix::fs::FileExt as _;
    let mut buffer = vec![0; size];
    file.read_exact_at(&mut buffer, 0).unwrap();
    buffer
}

/// The error of an `error` reply; panics on any other.
fn fetch_error(reply: &v1alpha::open_content_response::Reply) -> &v1alpha::OpenContentError {
    match reply {
        v1alpha::open_content_response::Reply::Error(error) => error,
        other => panic!("not an error reply: {other:?}"),
    }
}

fn is_use_read_file(reply: &v1alpha::open_content_response::Reply) -> bool {
    matches!(reply, v1alpha::open_content_response::Reply::UseReadFile(_))
}

/// A cached file is handed over read-only: its bytes are the file's, a
/// write through the descriptor fails, and the handoff is counted.
#[tokio::test(flavor = "multi_thread")]
async fn test_content_socket_hands_over_a_cached_file_read_only() {
    use std::io::Write as _;

    let content = content_of(5 << 20);
    let (fake, id) = serving(&content);
    let fixture = Fixture::new(fake).await;
    let source = fixture.source(&id);
    read_through_daemon(&source, 0, Some(1)).await.unwrap();

    let mut file = handed_file(hand_over(&source).await, content.len());

    assert_eq!(read_whole(&file, content.len()), content);
    assert!(file.write_all(b"x").is_err());
    assert_eq!(fixture.calls(), 1);
    let requests = fixture.harness.daemon().stats.snapshot().vfs_requests;
    assert_eq!(requests["content_handoffs"], 1);
}

/// A file not cached yet is downloaded once, with `pending` frames while
/// jjfsd waits and the download moves, then handed over.
#[tokio::test(flavor = "multi_thread")]
async fn test_content_socket_sends_pending_while_it_downloads() {
    let content = content_of(20 << 16);
    let (fake, id) = serving(&content);
    let fixture = Fixture::with(
        FakeServer {
            chunk_delay: Duration::from_millis(50),
            ..fake
        },
        ContentCacheOptions::default(),
        STALL,
        Duration::from_millis(50),
    )
    .await;
    let source = fixture.source(&id);
    let handed = hand_over(&source).await;
    assert!(handed.0 >= 2, "{} pending frames", handed.0);
    let file = handed_file(handed, content.len());
    assert_eq!(read_whole(&file, content.len()), content);
    assert_eq!(fixture.calls(), 1);
}

/// A download that doesn't move gets no `pending` frame: jjfsd gives up on
/// it as it would on a silent `ReadFile`.
#[tokio::test(flavor = "multi_thread")]
async fn test_content_socket_sends_no_pending_without_progress() {
    let content = content_of(1000);
    let (fake, id) = serving(&content);
    let held = held();
    let fixture = Fixture::with(
        FakeServer {
            held: Some(held.clone()),
            ..fake
        },
        ContentCacheOptions::default(),
        STALL,
        Duration::from_millis(50),
    )
    .await;
    let source = fixture.source(&id);
    let route = tokio::task::spawn_blocking({
        let source = source.clone();
        move || super::cache_route(&source)
    })
    .await
    .unwrap()
    .unwrap()
    .unwrap();
    let (daemon_end, jjfsd_end) = tokio::net::UnixStream::pair().unwrap();
    let wait = tokio::spawn(async move {
        let timeout = crate::vfs::content_socket::CALL_TIMEOUT;
        crate::vfs::content_socket::open(route, &source, &daemon_end, timeout).await
    });

    let frame = tokio::time::timeout(
        Duration::from_millis(500),
        jjfsd_proto::content::read_frame::<v1alpha::OpenContentResponse>(
            &jjfsd_end,
            jjfsd_proto::content::MAX_RESPONSE_BYTES,
            1,
        ),
    )
    .await;

    assert!(frame.is_err(), "sent {frame:?}");
    drop(jjfsd_end);
    wait.await.unwrap().ok();
    held.add_permits(1);
}

/// A file jj-server doesn't have, and any request while the cache closes,
/// get `error` with the status `ReadFile` would fail with: jjfsd fails the
/// read rather than wait again through `ReadFile`.
#[tokio::test(flavor = "multi_thread")]
async fn test_content_socket_answers_error_when_the_content_cannot_be_fetched() {
    let content = content_of(1000);
    let (fake, id) = serving(&content);
    let fixture = Fixture::new(fake).await;

    let missing = fixture.source(&FileId::new(git_blob_id(b"missing")));
    let (_, reply, fds) = hand_over(&missing).await;
    let error = fetch_error(&reply);
    assert_eq!(
        tonic::Code::from(error.code),
        tonic::Code::NotFound,
        "{error:?}"
    );
    assert!(fds.is_empty());
    assert_eq!(fixture.calls(), 1);

    fixture.cache.close();
    let (_, reply, fds) = hand_over(&fixture.source(&id)).await;
    let error = fetch_error(&reply);
    assert_eq!(
        tonic::Code::from(error.code),
        tonic::Code::Unavailable,
        "{error:?}"
    );
    assert!(fds.is_empty());
}

/// A cached file found at the start that its first check cannot open (here:
/// no permission; in production, out of descriptors) gets `use_read_file`:
/// its content was fetched, and `ReadFile` checks it again.
#[tokio::test(flavor = "multi_thread")]
async fn test_content_socket_answers_use_read_file_when_the_check_cannot_open_the_file() {
    use std::os::unix::fs::PermissionsExt as _;

    if jj_daemon_api::endpoint::euid() == 0 {
        return; // root opens any file.
    }
    let content = content_of(1000);
    let (fake, id) = serving(&content);
    let mut fixture = Fixture::new(fake).await;
    read_through_daemon(&fixture.source(&id), 0, None)
        .await
        .unwrap();
    let path = fixture
        .cache
        .ensure(&fixture.key(&id), None, |_| panic!("no download"))
        .await
        .unwrap()
        .path
        .clone();
    fixture.cache.close();
    fixture.cache.finish(Duration::from_secs(5)).await;
    fixture.reopen();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();

    let (_, reply, fds) = hand_over(&fixture.source(&id)).await;

    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o400)).unwrap();
    assert!(is_use_read_file(&reply), "{reply:?}");
    assert!(fds.is_empty());
    assert_eq!(fixture.calls(), 1);
}

/// A request for a workspace jj-daemon does not serve has no route:
/// `use_read_file`, and the request is counted, not as a handoff.
#[tokio::test(flavor = "multi_thread")]
async fn test_content_socket_without_a_route_answers_use_read_file() {
    let harness = Harness::new().await;
    let daemon = harness.daemon().clone();
    let (daemon_end, jjfsd_end) = tokio::net::UnixStream::pair().unwrap();
    let request = v1alpha::OpenContentRequest {
        workspace: Some(v1alpha::WorkspaceRef {
            repository_id: "nowhere".to_owned(),
            workspace_name: "none".to_owned(),
        }),
        repo_path: "file".to_owned(),
        file_id: vec![1; 20],
    };
    jjfsd_proto::content::write_frame(&jjfsd_end, &request, None)
        .await
        .unwrap();
    crate::vfs::content_socket::handle(&daemon_end, daemon.clone(), Duration::from_secs(10))
        .await
        .unwrap();
    let (reply, fds) = jjfsd_proto::content::read_frame::<v1alpha::OpenContentResponse>(
        &jjfsd_end,
        jjfsd_proto::content::MAX_RESPONSE_BYTES,
        1,
    )
    .await
    .unwrap();
    assert!(is_use_read_file(&reply.reply.unwrap()));
    assert!(fds.is_empty());
    let requests = daemon.stats.snapshot().vfs_requests;
    assert_eq!(requests["open_content"], 1);
    assert_eq!(requests["content_handoffs"], 0);
}

/// jjfsd closing the connection while the file downloads ends the wait, and
/// the wait's pin on the file goes with it.
#[tokio::test(flavor = "multi_thread")]
async fn test_content_socket_unpins_when_jjfsd_goes_away() {
    let content = content_of(1000);
    let (fake, id) = serving(&content);
    let held = held();
    // No `pending` frame in the test's time: only the close ends the wait.
    let fixture = Fixture::with(
        FakeServer {
            held: Some(held.clone()),
            ..fake
        },
        ContentCacheOptions::default(),
        STALL,
        Duration::from_secs(600),
    )
    .await;
    let source = fixture.source(&id);
    let key = fixture.key(&id);
    let route = tokio::task::spawn_blocking({
        let source = source.clone();
        move || super::cache_route(&source)
    })
    .await
    .unwrap()
    .unwrap()
    .unwrap();
    let (daemon_end, jjfsd_end) = tokio::net::UnixStream::pair().unwrap();
    let wait = tokio::spawn(async move {
        let timeout = crate::vfs::content_socket::CALL_TIMEOUT;
        crate::vfs::content_socket::open(route, &source, &daemon_end, timeout)
            .await
            .map(|opened| matches!(opened, Ok(Some(_))))
    });
    let pins = || fixture.cache.entry(&key).map_or(0, |(_, pins, _)| pins);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while pins() == 0 {
        assert!(tokio::time::Instant::now() < deadline, "never pinned");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    drop(jjfsd_end);
    let ended = tokio::time::timeout(Duration::from_secs(5), wait)
        .await
        .expect("the wait ends when jjfsd goes away")
        .unwrap();
    assert!(ended.is_err(), "{ended:?}");
    assert_eq!(pins(), 0);
    held.add_permits(1);
}

/// A FIFO in place of a cached file doesn't hold the open: the entry is
/// invalidated, and the file downloaded again and handed over.
#[tokio::test(flavor = "multi_thread")]
async fn test_content_socket_does_not_wait_on_a_fifo() {
    let content = content_of(1000);
    let (fake, id) = serving(&content);
    let fixture = Fixture::new(fake).await;
    let source = fixture.source(&id);
    read_through_daemon(&source, 0, None).await.unwrap();
    let cached = walk_files(&fixture.cache.root().join("files"));
    assert_eq!(cached.len(), 1);
    std::fs::remove_file(&cached[0]).unwrap();
    let made = std::process::Command::new("mkfifo")
        .arg(&cached[0])
        .status()
        .unwrap();
    assert!(made.success());

    let Ok(handed) = tokio::time::timeout(Duration::from_secs(10), hand_over(&source)).await else {
        // Let a stuck open return, so that the test fails rather than hangs.
        let fifo = cached[0].clone();
        std::thread::spawn(move || std::fs::OpenOptions::new().write(true).open(fifo));
        panic!("the open waited for a writer");
    };
    let file = handed_file(handed, content.len());
    assert_eq!(read_whole(&file, content.len()), content);
    assert_eq!(fixture.calls(), 2);
}

/// A client that sends nothing is closed at the deadline.
#[tokio::test(flavor = "multi_thread")]
async fn test_content_socket_closes_a_silent_client_at_the_deadline() {
    let harness = Harness::new().await;
    let (daemon_end, _jjfsd_end) = tokio::net::UnixStream::pair().unwrap();
    let started = tokio::time::Instant::now();
    let err = crate::vfs::content_socket::handle(
        &daemon_end,
        harness.daemon().clone(),
        Duration::from_millis(200),
    )
    .await
    .unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::TimedOut, "{err}");
    assert!(started.elapsed() < Duration::from_secs(2));
}

/// Out of descriptors, jj-daemon cannot open a cached file, which says
/// nothing about the file: the content socket answers `use_read_file` and
/// `ReadFile` fails with `UNAVAILABLE`, and both keep the entry.
#[tokio::test(flavor = "multi_thread")]
async fn test_out_of_descriptors_keeps_the_entry() {
    let content = content_of(1000);
    let (fake, id) = serving(&content);
    let fixture = Fixture::new(fake).await;
    let source = fixture.source(&id);
    let key = fixture.key(&id);
    read_through_daemon(&source, 0, None).await.unwrap();
    let path = fixture.cache.root().join("files");
    let cached = walk_files(&path);
    assert_eq!(cached.len(), 1);
    super::test_hooks::fail_open(&cached[0], Some(rustix::io::Errno::MFILE.raw_os_error()));

    let (_, reply, _) = hand_over(&source).await;
    assert!(is_use_read_file(&reply), "{reply:?}");
    assert_eq!(fixture.cache.entry(&key), Some((State::Ready, 0, false)));
    let err = read_through_daemon(&source, 0, None).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::Unavailable, "{err}");
    assert_eq!(fixture.cache.entry(&key), Some((State::Ready, 0, false)));
    assert_eq!(fixture.calls(), 1);

    super::test_hooks::fail_open(&cached[0], None);
}

/// Every file under `dir`.
fn walk_files(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut files = vec![];
    for entry in std::fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_dir() {
            files.extend(walk_files(&entry.path()));
        } else {
            files.push(entry.path());
        }
    }
    files
}

/// A cached file replaced by one of another length is not handed over: the
/// entry goes, the file is downloaded once more, and that one is handed
/// over.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_damaged_cached_file_is_downloaded_again() {
    let content = content_of(1000);
    let (fake, id) = serving(&content);
    let fixture = Fixture::new(fake).await;
    let source = fixture.source(&id);
    read_through_daemon(&source, 0, None).await.unwrap();
    let cached = walk_files(&fixture.cache.root().join("files"));
    // Cached files are read-only: replace it.
    std::fs::remove_file(&cached[0]).unwrap();
    std::fs::write(&cached[0], b"short").unwrap();

    let file = handed_file(hand_over(&source).await, content.len());

    assert_eq!(read_whole(&file, content.len()), content);
    assert_eq!(fixture.calls(), 2);
    // The handoff found the damaged file, then downloaded it again: one
    // wait, counted as it first ended.
    assert_eq!(fixture.demand_reads(), (1, 0, 1));
}

/// A file evicted after the handoff stays readable through the descriptor,
/// and leaves the cache's bytes.
#[tokio::test(flavor = "multi_thread")]
async fn test_an_evicted_file_stays_readable_through_its_descriptor() {
    let first = content_of(3000);
    let second: Vec<u8> = content_of(3000).into_iter().rev().collect();
    let (first_id, second_id) = (git_blob_id(&first), git_blob_id(&second));
    let fake = FakeServer {
        files: HashMap::from([
            (first_id.clone(), first.clone()),
            (second_id.clone(), second.clone()),
        ]),
        ..FakeServer::default()
    };
    let options = ContentCacheOptions {
        max_bytes: 4000,
        ..ContentCacheOptions::default()
    };
    let fixture = Fixture::with(fake, options, STALL, TICK).await;
    let first_id = FileId::new(first_id);
    let file = handed_file(hand_over(&fixture.source(&first_id)).await, first.len());
    assert_eq!(fixture.cache.used_bytes(), 3000);

    let second_source = fixture.source(&FileId::new(second_id));
    read_through_daemon(&second_source, 0, None).await.unwrap();

    assert_eq!(fixture.cache.entry(&fixture.key(&first_id)), None);
    assert_eq!(fixture.cache.used_bytes(), 3000);
    assert_eq!(read_whole(&file, first.len()), first);
}

/// Every way jj-daemon gets a file's content records its length as
/// learned: a `ReadFile` download, a descriptor handoff, a `StatFile`
/// download, and a later hit of the cached file.
#[tokio::test(flavor = "multi_thread")]
async fn test_content_reads_record_learned_lengths() {
    let contents = [content_of(1000), content_of(2000), content_of(3000)];
    let ids: Vec<FileId> = contents
        .iter()
        .map(|content| FileId::new(git_blob_id(content)))
        .collect();
    let fixture = Fixture::new(FakeServer {
        files: ids
            .iter()
            .zip(&contents)
            .map(|(id, content)| (id.as_bytes().to_vec(), content.clone()))
            .collect(),
        ..FakeServer::default()
    })
    .await;
    let sizes = &fixture.harness.daemon().vfs.sizes;
    let learned = |n: usize| sizes.learned(&ids[n]);

    read_through_daemon(&fixture.source(&ids[0]), 0, None)
        .await
        .unwrap();
    assert_eq!(learned(0), Some(1000));
    handed_file(hand_over(&fixture.source(&ids[1])).await, 2000);
    assert_eq!(learned(1), Some(2000));
    let source = fixture.source(&ids[2]);
    let lookup = tokio::task::spawn_blocking({
        let source = source.clone();
        move || super::stat_lookup(&source)
    })
    .await
    .unwrap()
    .unwrap();
    super::stat_size(&source, lookup).await.unwrap();
    assert_eq!(learned(2), Some(3000));

    // A hit learns the length again after the learned map lost it.
    sizes.forget_learned(&ids[0]);
    read_through_daemon(&fixture.source(&ids[0]), 0, Some(1))
        .await
        .unwrap();
    assert_eq!(learned(0), Some(1000));
}

/// A download that fails on a listed size while the write of its last chunk
/// may still run is retried into a file that holds only the retry's bytes:
/// the cached file has the file's length and content, and is not downloaded
/// a third time. Repeated, as the failed write is not always still running.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_retry_caches_only_the_retried_bytes() {
    for round in 0..20 {
        let content = content_of(1000);
        let (fake, id) = serving(&content);
        let fixture = Fixture::new(fake).await;
        let sizes = &fixture.harness.daemon().vfs.sizes;
        sizes.insert_tree_sizes(TreeId::new(vec![9; 20]), [(id.clone(), 1007)]);

        let read = read_through_daemon(&fixture.source(&id), 0, None).await;

        assert_eq!(read.unwrap(), content, "round {round}");
        let cached = walk_files(&fixture.cache.root().join("files"));
        assert_eq!(cached.len(), 1, "round {round}");
        assert_eq!(std::fs::read(&cached[0]).unwrap(), content, "round {round}");
        assert_eq!(fixture.calls(), 2, "round {round}");
    }
}

/// A wrong size from a listing doesn't make the file unreadable: the
/// download fails on the length, runs once more without the size, and the
/// real length is learned.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_wrong_listed_size_is_corrected_by_the_download() {
    for listed in [1007, 993] {
        let content = content_of(1000);
        let (fake, id) = serving(&content);
        let fixture = Fixture::new(fake).await;
        let sizes = &fixture.harness.daemon().vfs.sizes;
        sizes.insert_tree_sizes(TreeId::new(vec![9; 20]), [(id.clone(), listed)]);

        let read = read_through_daemon(&fixture.source(&id), 0, None).await;

        assert_eq!(read.unwrap(), content, "listed {listed}");
        assert_eq!(fixture.calls(), 2, "listed {listed}");
        assert_eq!(sizes.learned(&id), Some(1000));
        assert_eq!(sizes.get(&id), Some(1000));
    }
}

/// `ReadTree` of `tree_id` at `path` in `store`, through the cache of
/// answers, after jj-lib's tree cache was cleared.
async fn read_tree_at(
    daemon: &Arc<crate::service::Daemon>,
    store: &Arc<Store>,
    path: &str,
    tree_id: &[u8],
) -> Arc<Vec<v1alpha::TreeEntry>> {
    let (daemon, store, tree_id) = (daemon.clone(), store.clone(), TreeId::new(tree_id.to_vec()));
    let path = RepoPathBuf::from_internal_string(path).unwrap();
    tokio::task::spawn_blocking(move || {
        store.clear_caches();
        read_tree_entries(&daemon, &store, path, &tree_id, Duration::from_secs(10)).unwrap()
    })
    .await
    .unwrap()
}

/// [`read_tree_at`] the root.
async fn read_tree_uncached(
    daemon: &Arc<crate::service::Daemon>,
    store: &Arc<Store>,
    tree_id: &[u8],
) -> Arc<Vec<v1alpha::TreeEntry>> {
    read_tree_at(daemon, store, "", tree_id).await
}

/// The file sizes of `entries`.
fn sizes_of(entries: &[v1alpha::TreeEntry]) -> Vec<Option<u64>> {
    entries
        .iter()
        .map(|entry| match &entry.kind {
            Some(v1alpha::tree_entry::Kind::File(file)) => file.size,
            other => panic!("not a file: {other:?}"),
        })
        .collect()
}

/// A directory listed again is answered from jj-daemon's cache: no tree
/// read and no size call reach jj-server, even with jj-lib's cache empty,
/// and with nothing learned since, the answer is the one kept.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_second_read_tree_makes_no_server_call() {
    let harness = Harness::new().await;
    let (entries, tree_id) = tree_of(&wide_tree(3));
    let (store, fake) = store_on(FakeServer {
        trees: HashMap::from([(tree_id.clone(), entries)]),
        ..FakeServer::default()
    })
    .await;
    let daemon = harness.daemon().clone();

    let first = read_tree_uncached(&daemon, &store, &tree_id).await;
    let calls = fake.read_tree_calls.load(Ordering::SeqCst);
    assert!(calls > 0);
    let second = read_tree_uncached(&daemon, &store, &tree_id).await;
    assert_eq!(second, first);
    assert_eq!(fake.read_tree_calls.load(Ordering::SeqCst), calls);
    let answers = daemon.stats.snapshot().tree_answers;
    assert_eq!((answers["hit"], answers["miss"]), (1, 1));
    let third = read_tree_uncached(&daemon, &store, &tree_id).await;
    assert!(Arc::ptr_eq(&second, &third), "a hit copied the answer");
}

/// The same tree at two paths is read from jj-server once.
#[tokio::test(flavor = "multi_thread")]
async fn test_the_same_tree_at_two_paths_is_read_once() {
    let harness = Harness::new().await;
    let (entries, tree_id) = tree_of(&wide_tree(3));
    let (store, fake) = store_on(FakeServer {
        trees: HashMap::from([(tree_id.clone(), entries)]),
        ..FakeServer::default()
    })
    .await;
    let daemon = harness.daemon().clone();

    let first = read_tree_at(&daemon, &store, "a", &tree_id).await;
    let calls = fake.read_tree_calls.load(Ordering::SeqCst);
    let second = read_tree_at(&daemon, &store, "b/c", &tree_id).await;
    assert_eq!(second, first);
    assert_eq!(fake.read_tree_calls.load(Ordering::SeqCst), calls);
}

/// The same tree id in two jj-server repositories is read from each, and
/// each answer has the tree's sizes.
#[tokio::test(flavor = "multi_thread")]
async fn test_two_repositories_do_not_share_tree_answers() {
    let harness = Harness::new().await;
    let files = wide_tree(3);
    let (entries, tree_id) = tree_of(&files);
    let server = |entries| FakeServer {
        trees: HashMap::from([(tree_id.clone(), entries)]),
        ..FakeServer::default()
    };
    let (store_1, fake_1) = store_of(server(entries.clone()), "proj-1", "repo-1").await;
    let (store_2, fake_2) = store_of(server(entries), "proj-1", "repo-2").await;
    let daemon = harness.daemon().clone();
    let expected: Vec<Option<u64>> = files
        .iter()
        .map(|(_, content)| Some(content.len() as u64))
        .collect();

    let first = read_tree_uncached(&daemon, &store_1, &tree_id).await;
    let second = read_tree_uncached(&daemon, &store_2, &tree_id).await;
    assert!(fake_1.read_tree_calls.load(Ordering::SeqCst) > 0);
    assert!(fake_2.read_tree_calls.load(Ordering::SeqCst) > 0);
    assert_eq!(sizes_of(&first), expected);
    assert_eq!(sizes_of(&second), expected);
}

/// A tree listing one file with a wrong size (its real size plus 7), the
/// file's id and its real size.
fn tree_with_a_wrong_size() -> (Vec<TreeEntry>, Vec<u8>, FileId, u64) {
    let (mut entries, tree_id) = tree_of(&wide_tree(1));
    let Some(tree_value::Value::File(file)) = entries[0]
        .value
        .as_mut()
        .and_then(|value| value.value.as_mut())
    else {
        panic!("not a file");
    };
    let real = file.size_bytes.unwrap();
    file.size_bytes = Some(real + 7);
    let id = FileId::new(file.id.clone());
    (entries, tree_id, id, real)
}

/// A length learned from content that contradicts a cached answer's listed
/// size drops the answers: the next listing is made afresh, with the
/// learned length, and a later hit keeps it after the size cache lost it.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_contradicting_length_drops_the_tree_answers() {
    let harness = Harness::new().await;
    let (entries, tree_id, id, real) = tree_with_a_wrong_size();
    let (store, _fake) = store_on(FakeServer {
        trees: HashMap::from([(tree_id.clone(), entries)]),
        ..FakeServer::default()
    })
    .await;
    let daemon = harness.daemon().clone();

    let listed = read_tree_uncached(&daemon, &store, &tree_id).await;
    assert_eq!(sizes_of(&listed), [Some(real + 7)]);
    daemon.vfs.cache_size(id.clone(), real);
    let relisted = read_tree_uncached(&daemon, &store, &tree_id).await;
    assert_eq!(sizes_of(&relisted), [Some(real)]);
    assert_eq!(daemon.stats.snapshot().tree_answers["miss"], 2);

    daemon.vfs.sizes.forget_learned(&id);
    let cached = read_tree_uncached(&daemon, &store, &tree_id).await;
    assert_eq!(daemon.stats.snapshot().tree_answers["hit"], 1);
    assert_eq!(sizes_of(&cached), [Some(real)]);
}

/// A cached answer reports a length learned from content over the size
/// jj-server listed, also when the learned length agrees with no listed
/// size the size cache still holds.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_cached_tree_answer_reports_a_learned_length() {
    let harness = Harness::new().await;
    let (entries, tree_id, id, real) = tree_with_a_wrong_size();
    let (store, _fake) = store_on(FakeServer {
        trees: HashMap::from([(tree_id.clone(), entries)]),
        ..FakeServer::default()
    })
    .await;
    let daemon = harness.daemon().clone();

    let listed = read_tree_uncached(&daemon, &store, &tree_id).await;
    assert_eq!(sizes_of(&listed), [Some(real + 7)]);
    // The listed size went from the size cache: no contradiction is seen,
    // and the answer stays.
    daemon
        .vfs
        .sizes
        .insert_tree_sizes(TreeId::new(vec![9; 20]), [(id.clone(), real)]);
    daemon.vfs.cache_size(id, real);
    let cached = read_tree_uncached(&daemon, &store, &tree_id).await;
    assert_eq!(daemon.stats.snapshot().tree_answers["hit"], 1);
    assert_eq!(sizes_of(&cached), [Some(real)]);
}

/// The lookup budget starts once the tree is read: a slow tree read leaves
/// the sizes in the answer, which is kept.
#[tokio::test(flavor = "multi_thread")]
async fn test_the_lookup_budget_starts_after_the_tree_read() {
    let harness = Harness::new().await;
    let files = wide_tree(3);
    let (entries, tree_id) = tree_of(&files);
    let (store, _fake) = store_on(FakeServer {
        trees: HashMap::from([(tree_id.clone(), entries)]),
        first_read_tree_delay: Duration::from_millis(600),
        ..FakeServer::default()
    })
    .await;
    let daemon = harness.daemon().clone();

    let entries = tokio::task::spawn_blocking({
        let daemon = daemon.clone();
        move || {
            read_tree_entries(
                &daemon,
                &store,
                RepoPathBuf::root(),
                &TreeId::new(tree_id),
                Duration::from_millis(300),
            )
            .unwrap()
        }
    })
    .await
    .unwrap();
    let expected: Vec<Option<u64>> = files
        .iter()
        .map(|(_, content)| Some(content.len() as u64))
        .collect();
    assert_eq!(sizes_of(&entries), expected);
}

/// A fake jj-server with the files `contents`, and their ids.
fn serving_all(contents: &[&[u8]]) -> (FakeServer, Vec<FileId>) {
    let fake = FakeServer {
        files: contents
            .iter()
            .map(|content| (git_blob_id(content), content.to_vec()))
            .collect(),
        ..FakeServer::default()
    };
    let ids = contents
        .iter()
        .map(|content| FileId::new(git_blob_id(content)))
        .collect();
    (fake, ids)
}

/// A download that finds the disk full removes the least recently used
/// cached files, enough for the file's known size, and downloads it again.
/// The real disk has room before the download, so nothing is removed then:
/// as when another download takes the space first.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_full_disk_evicts_the_least_recently_used_file() {
    let (a, b, c) = (content_of(2000), content_of(1000), content_of(1500));
    let (fake, ids) = serving_all(&[&a, &b, &c]);
    let fixture = Fixture::new(fake).await;
    for (id, content) in [(&ids[0], &a), (&ids[1], &b)] {
        let read = read_through_daemon(&fixture.source(id), 0, None).await;
        assert_eq!(read.unwrap(), *content);
    }
    fixture.cache.set_disk_bytes(4000);
    let daemon = fixture.harness.daemon();
    daemon.vfs.cache_size(ids[2].clone(), c.len() as u64);

    let read = read_through_daemon(&fixture.source(&ids[2]), 0, None).await;

    assert_eq!(read.unwrap(), c);
    assert_eq!(fixture.cache.entry(&fixture.key(&ids[0])), None);
    assert_eq!(
        fixture.cache.entry(&fixture.key(&ids[1])),
        Some((State::Ready, 0, false))
    );
    assert_eq!(fixture.calls(), 4);
    assert_eq!(fixture.files_on_disk(), (vec![], 2));
}

/// With the file's size known and less free space on the disk, the download
/// removes the least recently used cached files before its first byte,
/// enough for the difference (not for the whole file), and downloads the
/// file once.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_nearly_full_disk_evicts_before_a_download_of_known_size() {
    let (a, b, c) = (content_of(1000), content_of(2000), content_of(1500));
    let (fake, ids) = serving_all(&[&a, &b, &c]);
    let fixture = Fixture::new(fake).await;
    for (id, content) in [(&ids[0], &a), (&ids[1], &b)] {
        let read = read_through_daemon(&fixture.source(id), 0, None).await;
        assert_eq!(read.unwrap(), *content);
    }
    // 500 bytes free for a file of 1500: removing `a` is enough, while
    // removing room for the whole file would take `b` too.
    fixture.cache.set_disk_bytes(3500);
    fixture.cache.set_disk_reports_free();
    let daemon = fixture.harness.daemon();
    daemon.vfs.cache_size(ids[2].clone(), c.len() as u64);
    let calls = fixture.calls();

    let read = read_through_daemon(&fixture.source(&ids[2]), 0, None).await;

    assert_eq!(read.unwrap(), c);
    assert_eq!(fixture.calls() - calls, 1);
    assert_eq!(fixture.cache.entry(&fixture.key(&ids[0])), None);
    assert_eq!(
        fixture.cache.entry(&fixture.key(&ids[1])),
        Some((State::Ready, 0, false))
    );
    assert_eq!(fixture.files_on_disk(), (vec![], 2));
}

/// A known size larger than every cached file could make room for (a wrong
/// listing, say) removes nothing before the download.
#[tokio::test(flavor = "multi_thread")]
async fn test_an_inflated_size_keeps_the_cache() {
    let (a, b, c) = (content_of(2000), content_of(1000), content_of(1500));
    let (fake, ids) = serving_all(&[&a, &b, &c]);
    let fixture = Fixture::new(fake).await;
    for (id, content) in [(&ids[0], &a), (&ids[1], &b)] {
        let read = read_through_daemon(&fixture.source(id), 0, None).await;
        assert_eq!(read.unwrap(), *content);
    }
    fixture.cache.set_disk_bytes(100_000);
    fixture.cache.set_disk_reports_free();
    let daemon = fixture.harness.daemon();
    daemon.vfs.cache_size(ids[2].clone(), 1 << 40);

    // The read fails on the length; only the cache matters here.
    read_through_daemon(&fixture.source(&ids[2]), 0, None)
        .await
        .ok();

    for id in &ids[..2] {
        assert_eq!(
            fixture.cache.entry(&fixture.key(id)),
            Some((State::Ready, 0, false))
        );
    }
}

/// Without the file's size, a full disk removes every cached file that no
/// request reads.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_full_disk_evicts_every_file_for_an_unknown_size() {
    let (a, b, c) = (content_of(2000), content_of(1000), content_of(1500));
    let (fake, ids) = serving_all(&[&a, &b, &c]);
    let fixture = Fixture::new(fake).await;
    for (id, content) in [(&ids[0], &a), (&ids[1], &b)] {
        let read = read_through_daemon(&fixture.source(id), 0, None).await;
        assert_eq!(read.unwrap(), *content);
    }
    fixture.cache.set_disk_bytes(4000);

    let read = read_through_daemon(&fixture.source(&ids[2]), 0, None).await;

    assert_eq!(read.unwrap(), c);
    assert_eq!(fixture.cache.entry(&fixture.key(&ids[0])), None);
    assert_eq!(fixture.cache.entry(&fixture.key(&ids[1])), None);
    assert_eq!(fixture.calls(), 4);
    assert_eq!(fixture.files_on_disk(), (vec![], 1));
}

/// A full disk after some chunks were written: the retry starts the
/// temporary file over, so the published file has the file's length, not
/// the first try's bytes in front of it.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_full_disk_mid_file_retries_from_the_start() {
    // 64 KiB chunks: the second chunk of `c` passes the disk, after the
    // first was written; with `a` removed, the whole of `c` fits.
    let (a, c) = (content_of(150 << 10), content_of(200 << 10));
    let (fake, ids) = serving_all(&[&a, &c]);
    let fixture = Fixture::new(fake).await;
    let read = read_through_daemon(&fixture.source(&ids[0]), 0, None).await;
    assert_eq!(read.unwrap(), a);
    fixture.cache.set_disk_bytes(250 << 10);
    let daemon = fixture.harness.daemon();
    daemon.vfs.cache_size(ids[1].clone(), c.len() as u64);

    let read = read_through_daemon(&fixture.source(&ids[1]), 0, None).await;

    assert_eq!(read.unwrap(), c);
    assert_eq!(fixture.cache.entry(&fixture.key(&ids[0])), None);
    assert_eq!(fixture.calls(), 3);
    assert_eq!(
        file_lengths(&fixture.cache.root().join("files")),
        [c.len() as u64]
    );
}

/// With nothing to remove (the one cached file is being read), a full disk
/// fails the read with `UNAVAILABLE` after one download, and leaves no
/// temporary file.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_full_disk_with_nothing_to_evict_fails_once() {
    let (a, c) = (content_of(1000), content_of(1001));
    let (fake, ids) = serving_all(&[&a, &c]);
    let fixture = Fixture::new(fake).await;
    let read = read_through_daemon(&fixture.source(&ids[0]), 0, None).await;
    assert_eq!(read.unwrap(), a);
    let pinned = fixture
        .cache
        .ensure(&fixture.key(&ids[0]), None, |_| unreachable!("cached"))
        .await
        .unwrap();
    fixture.cache.set_disk_bytes(1500);

    let err = read_through_daemon(&fixture.source(&ids[1]), 0, None)
        .await
        .unwrap_err();

    assert_eq!(err.code(), tonic::Code::Unavailable, "{err}");
    assert!(err.message().contains("no cached file"), "{err}");
    assert_eq!(fixture.calls(), 2);
    // The temporary file, then the entry, go after the reply.
    until("the entry is gone", || {
        fixture.cache.entry(&fixture.key(&ids[1])).is_none()
    })
    .await;
    assert_eq!(fixture.files_on_disk(), (vec![], 1));
    drop(pinned);
    let read = read_through_daemon(&fixture.source(&ids[0]), 0, None).await;
    assert_eq!(read.unwrap(), a);
    assert_eq!(fixture.calls(), 2);

    // Once space frees, the file that failed downloads, and stays cached:
    // the full disk didn't stick to it.
    fixture.cache.set_disk_bytes(u64::MAX);
    let read = read_through_daemon(&fixture.source(&ids[1]), 0, None).await;
    assert_eq!(read.unwrap(), c);
    let calls = fixture.calls();
    let read = read_through_daemon(&fixture.source(&ids[1]), 0, None).await;
    assert_eq!(read.unwrap(), c);
    assert_eq!(fixture.calls(), calls);
}

/// A full disk quota is a full disk: the download removes cached files.
#[test]
fn test_a_full_quota_is_a_full_disk() {
    assert!(super::disk_full(&std::io::ErrorKind::QuotaExceeded.into()));
    assert!(super::disk_full(&std::io::ErrorKind::StorageFull.into()));
    assert!(!super::disk_full(
        &std::io::ErrorKind::PermissionDenied.into()
    ));
}

/// With no cached file to remove but something in `trash/`, a full disk
/// empties the trash and downloads once more.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_full_disk_retries_after_emptying_the_trash() {
    let (a, c) = (content_of(1000), content_of(1001));
    let (fake, ids) = serving_all(&[&a, &c]);
    let fixture = Fixture::new(fake).await;
    let read = read_through_daemon(&fixture.source(&ids[0]), 0, None).await;
    assert_eq!(read.unwrap(), a);
    let pinned = fixture
        .cache
        .ensure(&fixture.key(&ids[0]), None, |_| unreachable!("cached"))
        .await
        .unwrap();
    let trash = fixture.cache.root().join("trash");
    until("the start emptied the trash", || {
        fixture.cache.trash_emptied_at_start()
    })
    .await;
    std::fs::create_dir(trash.join("old")).unwrap();
    fixture.cache.set_disk_bytes(1500);

    let err = read_through_daemon(&fixture.source(&ids[1]), 0, None)
        .await
        .unwrap_err();

    // The test's disk doesn't count the trash: the second try is full too.
    assert!(err.message().contains("and the trash"), "{err}");
    assert_eq!(fixture.calls(), 3);
    drop(pinned);
}

/// jjfsd going away while the content cache opens ends its connection.
#[tokio::test(flavor = "multi_thread")]
async fn test_content_socket_ends_when_jjfsd_goes_away_during_the_open() {
    let harness = Harness::new().await;
    let daemon = harness.daemon().clone();
    daemon.vfs.content_cache.send_replace(None);
    let (daemon_end, jjfsd_end) = tokio::net::UnixStream::pair().unwrap();
    let request = v1alpha::OpenContentRequest {
        workspace: Some(harness.workspace.clone()),
        repo_path: "file".to_owned(),
        file_id: vec![1; 20],
    };
    jjfsd_proto::content::write_frame(&jjfsd_end, &request, None)
        .await
        .unwrap();
    let handle = tokio::spawn(async move {
        crate::vfs::content_socket::handle(&daemon_end, daemon, Duration::from_secs(10)).await
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!handle.is_finished());

    drop(jjfsd_end);

    let ended = tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("the connection ends when jjfsd goes away")
        .unwrap();
    assert_eq!(
        ended.unwrap_err().kind(),
        std::io::ErrorKind::ConnectionAborted
    );
}
