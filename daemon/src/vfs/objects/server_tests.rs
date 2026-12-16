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
//! read no file, and a ranged read must fetch only its range.

#![allow(
    clippy::result_large_err,
    reason = "the fake implements tonic's generated service trait, which fixes the error type"
)]

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use futures::StreamExt as _;
use gix::objs::WriteTo as _;
use jj_lib::backend::FileId;
use jj_lib::backend::TreeId;
use jj_lib::files::FileMergeHunkLevel;
use jj_lib::files::MergeOptions;
use jj_lib::merge::SameChange;
use jj_lib::repo_path::RepoPath;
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
use super::send_server_range;
use super::tree_entries;
use crate::stats::Stats;
use crate::vfs::testutil::Harness;
use crate::vfs::testutil::changed;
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
    read_tree_calls: AtomicUsize,
    /// (offset, max_bytes) of each `ReadFile`.
    read_file_calls: Mutex<Vec<(u64, u64)>>,
    bytes_sent: AtomicUsize,
    /// How long each `ReadTree` takes.
    read_tree_delay: Duration,
    /// Holds each `ReadFile` until this many are running.
    read_file_barrier: Option<tokio::sync::Barrier>,
    /// How many `ReadFile` calls are running, and the most that ever were.
    reading: AtomicUsize,
    most_reading: AtomicUsize,
    /// The file whose `ReadFile` is answered late.
    slow_file: Option<Vec<u8>>,
    /// Sends the first chunk of a file, then nothing, without ending.
    stall_after_first_chunk: bool,
}

fn unused<T>() -> Result<Response<T>, ServerStatus> {
    Err(ServerStatus::unimplemented("not used by these tests"))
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
        self.read_tree_calls.fetch_add(1, Ordering::SeqCst);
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
        if self.stall_after_first_chunk {
            use futures::StreamExt as _;
            let first = futures::stream::iter(chunks.into_iter().take(1));
            return Ok(Response::new(Box::pin(
                first.chain(futures::stream::pending()),
            )));
        }
        Ok(Response::new(Box::pin(futures::stream::iter(chunks))))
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
        _: Request<ReadSymlinkRequest>,
    ) -> Result<Response<ReadSymlinkResponse>, ServerStatus> {
        unused()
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
    let backend = JjServerBackend::from_config(JjServerConfig {
        server_url: url,
        repo_id: "repo-1".to_owned(),
        project_id: Some("proj-1".to_owned()),
    });
    let store = Store::new(
        Box::new(backend),
        Signer::new(None, vec![]),
        MergeOptions {
            hunk_level: FileMergeHunkLevel::Line,
            same_change: SameChange::Accept,
        },
    );
    (store, fake)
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

/// Reads all a `ReadFile` request sends.
async fn read_through_daemon(
    store: &Store,
    id: &FileId,
    offset: u64,
    length: Option<u64>,
) -> Result<Vec<u8>, tonic::Status> {
    let server = store.backend_impl::<JjServerBackend>().unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::channel(4);
    let sending = send_server_range(server, RepoPath::root(), id, offset, length, tx);
    let receiving = async {
        let mut content = vec![];
        while let Some(chunk) = rx.recv().await {
            let chunk: v1alpha::ReadFileResponse = chunk?;
            assert!(chunk.data.len() <= jjfsd_proto::MAX_CHUNK_BYTES);
            content.extend_from_slice(&chunk.data);
        }
        Ok::<_, tonic::Status>(content)
    };
    let (sent, received) = tokio::join!(sending, receiving);
    sent?;
    received
}

/// A 10 MiB file read in 128 KiB requests costs about 10 MiB from jj-server,
/// not a download from the start of the file for each request.
#[tokio::test(flavor = "multi_thread")]
async fn test_ranged_reads_fetch_only_their_ranges() {
    let content = content_of(10 << 20);
    let id = git_blob_id(&content);
    let (store, fake) = store_on(FakeServer {
        files: HashMap::from([(id.clone(), content.clone())]),
        ..FakeServer::default()
    })
    .await;
    let id = FileId::new(id);

    let mut read = vec![];
    for offset in (0..content.len() as u64).step_by(128 << 10) {
        read.extend(
            read_through_daemon(&store, &id, offset, Some(128 << 10))
                .await
                .unwrap(),
        );
    }

    assert_eq!(read, content);
    assert_eq!(fake.read_file_calls.lock().unwrap().len(), 80);
    assert!(fake.bytes_sent.load(Ordering::SeqCst) <= 11 << 20);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_whole_read_fetches_the_file_once() {
    let content = content_of(3 << 20);
    let id = git_blob_id(&content);
    let (store, fake) = store_on(FakeServer {
        files: HashMap::from([(id.clone(), content.clone())]),
        ..FakeServer::default()
    })
    .await;

    let read = read_through_daemon(&store, &FileId::new(id), 0, None)
        .await
        .unwrap();

    assert_eq!(read, content);
    assert_eq!(*fake.read_file_calls.lock().unwrap(), [(0, 0)]);
}

/// A whole read with the file's size known is checked as it streams, and
/// sends all of the file.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_whole_read_with_a_known_size_sends_the_file() {
    let content = content_of(3 << 20);
    let id = git_blob_id(&content);
    let (store, fake) = store_on(FakeServer {
        files: HashMap::from([(id.clone(), content.clone())]),
        ..FakeServer::default()
    })
    .await;
    let server = store.backend_impl::<JjServerBackend>().unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::channel(4);
    let id = FileId::new(id);
    let size = Some(content.len() as u64);
    let sending =
        super::send_server_range_counted(server, RepoPath::root(), &id, 0, None, size, tx, None);
    let receiving = async {
        let mut read = vec![];
        while let Some(chunk) = rx.recv().await {
            read.extend_from_slice(&chunk.unwrap().data);
        }
        read
    };
    let (sent, read) = tokio::join!(sending, receiving);
    sent.unwrap();

    assert_eq!(read, content);
    assert_eq!(*fake.read_file_calls.lock().unwrap(), [(0, 0)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_read_of_a_missing_file_is_not_found() {
    let (store, _fake) = store_on(FakeServer::default()).await;
    let err = read_through_daemon(&store, &FileId::new(git_blob_id(b"missing")), 0, None)
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::NotFound, "{err}");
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

/// jjfsd gives up on a read (its deadline) while jj-server sends nothing:
/// the read ends, instead of waiting for jj-server indefinitely.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_dropped_read_ends_while_jj_server_stalls() {
    let content = content_of(1 << 20);
    let id = git_blob_id(&content);
    let (store, _fake) = store_on(FakeServer {
        files: HashMap::from([(id.clone(), content)]),
        stall_after_first_chunk: true,
        ..FakeServer::default()
    })
    .await;
    let (tx, mut rx) = tokio::sync::mpsc::channel(4);
    let task = tokio::spawn(async move {
        let server = store.backend_impl::<JjServerBackend>().unwrap();
        send_server_range(server, RepoPath::root(), &FileId::new(id), 0, None, tx).await
    });
    let first = rx.recv().await.unwrap().unwrap();
    assert_eq!(first.data.len(), 64 << 10);
    drop(rx);
    tokio::time::timeout(std::time::Duration::from_secs(3), task)
        .await
        .expect("the read still runs 3 s after jjfsd went away")
        .unwrap()
        .unwrap();
}

fn chunk(n: usize) -> Result<Vec<u8>, jj_lib::backend::BackendError> {
    Ok(vec![0; n])
}

/// jj-server's 64 KiB chunks that are ready go out together, in messages of
/// up to `MAX_CHUNK_BYTES`.
#[tokio::test]
async fn test_ready_chunks_are_merged_up_to_the_message_limit() {
    let chunks = futures::stream::iter((0..48).map(|_| chunk(64 << 10)));
    let merged: Vec<usize> = super::coalesce(chunks)
        .map(|chunk| chunk.unwrap().len())
        .collect()
        .await;
    assert_eq!(merged, [1 << 20; 3]);
}

/// A chunk goes out as soon as no more is ready: jjfsd gets the first bytes
/// without waiting for a full message.
#[tokio::test]
async fn test_a_chunk_goes_out_when_no_more_is_ready() {
    let (tx, rx) = futures::channel::mpsc::unbounded();
    let mut merged = Box::pin(super::coalesce(rx));
    tx.unbounded_send(chunk(64 << 10)).unwrap();
    tx.unbounded_send(chunk(64 << 10)).unwrap();
    let first = tokio::time::timeout(std::time::Duration::from_secs(5), merged.next())
        .await
        .expect("waited for more chunks")
        .unwrap()
        .unwrap();
    assert_eq!(first.len(), 128 << 10);
    tx.unbounded_send(chunk(10)).unwrap();
    drop(tx);
    assert_eq!(merged.next().await.unwrap().unwrap().len(), 10);
    assert!(merged.next().await.is_none());
}

/// An error after some chunks comes after them.
#[tokio::test]
async fn test_an_error_comes_after_the_chunks_before_it() {
    let chunks = futures::stream::iter([
        chunk(10),
        Err(jj_lib::backend::BackendError::Other("lost".into())),
    ]);
    let merged: Vec<_> = super::coalesce(chunks).collect().await;
    assert_eq!(merged.len(), 2);
    assert_eq!(merged[0].as_ref().unwrap().len(), 10);
    assert!(merged[1].is_err());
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
