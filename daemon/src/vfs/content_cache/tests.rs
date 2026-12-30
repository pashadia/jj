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

//! The cache's entries and directory, with downloads that write a given
//! content at once. Reads through `ReadFile` are tested with a fake jj-server
//! in `objects/server_tests.rs`.

use std::io::Write as _;
use std::sync::atomic::AtomicUsize;

use super::*;

fn open(dir: &Path) -> Arc<ContentCache> {
    Arc::new(ContentCache::open(dir.to_owned(), ContentCacheOptions::default()).unwrap())
}

fn key(namespace: &str, n: u8) -> Key {
    (namespace.to_owned(), FileId::new(vec![n; 20]))
}

/// The key of `content`, with its real id, in `namespace`.
fn key_of(namespace: &str, content: &[u8]) -> Key {
    let id =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, content).unwrap();
    (namespace.to_owned(), FileId::new(id.as_bytes().to_vec()))
}

/// Opens a cache and waits until the start's thread has emptied `trash/`, so
/// that a test can change `trash/` without racing it.
async fn open_settled(dir: &Path) -> Arc<ContentCache> {
    let cache = open(dir);
    until("the start emptied the trash", || {
        cache.trash_emptied_at_start()
    })
    .await;
    cache
}

/// Waits up to 5 s for `done`: files are removed on the blocking pool.
async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !done() {
        assert!(tokio::time::Instant::now() < deadline, "{what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A `start` that downloads `content` at once, and counts its downloads.
fn writes<'a>(content: &'a [u8], starts: &'a AtomicUsize) -> impl Fn(Download) + 'a {
    move |mut download| {
        starts.fetch_add(1, Ordering::SeqCst);
        let mut file = download.create_file().unwrap();
        file.write_all(content).unwrap();
        download.finish(Ok(content.len() as u64));
    }
}

/// A cached file found at the start that can't be opened for its check, for
/// a reason that says nothing about it (here: no permission; in production,
/// out of descriptors), stays unchecked: the read fails with `UNAVAILABLE`,
/// and a later read checks it.
#[tokio::test]
async fn test_a_check_that_cannot_open_the_file_leaves_it() {
    if jj_daemon_api::endpoint::euid() == 0 {
        return; // root opens any file.
    }
    let dir = tempfile::tempdir().unwrap();
    let starts = AtomicUsize::new(0);
    let abc = key_of("a", b"abc");
    let path = {
        let cache = open(dir.path());
        let path = cache
            .ensure(&abc, None, writes(b"abc", &starts))
            .await
            .unwrap()
            .path
            .clone();
        cache.close();
        cache.finish(Duration::from_secs(5)).await;
        path
    };
    let cache = open(dir.path());
    fs::set_permissions(&path, fs::Permissions::from_mode(0o000)).unwrap();

    let failed = tokio::time::timeout(
        Duration::from_secs(5),
        cache.ensure(&abc, None, writes(b"abc", &starts)),
    )
    .await
    .expect("the read ends");

    fs::set_permissions(&path, fs::Permissions::from_mode(0o400)).unwrap();
    let err = failed.err().expect("the read fails");
    assert_eq!(err.code(), tonic::Code::Unavailable, "{err}");
    assert!(path.exists());
    assert_eq!(starts.load(Ordering::SeqCst), 1);
    let ready = tokio::time::timeout(
        Duration::from_secs(5),
        cache.ensure(&abc, None, writes(b"abc", &starts)),
    )
    .await
    .expect("the read ends")
    .unwrap();
    assert!(ready.hit);
    assert_eq!(starts.load(Ordering::SeqCst), 1);
}

/// The same file id in two namespaces is two files.
#[tokio::test]
async fn test_namespaces_are_apart() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open(dir.path());
    let starts = AtomicUsize::new(0);
    let a = cache
        .ensure(&key("a", 1), None, writes(b"aa", &starts))
        .await
        .unwrap();
    let b = cache
        .ensure(&key("b", 1), None, writes(b"bb", &starts))
        .await
        .unwrap();
    assert_eq!(starts.load(Ordering::SeqCst), 2);
    assert_ne!(a.path, b.path);
    assert_eq!(fs::read(&a.path).unwrap(), b"aa");
    assert_eq!(fs::read(&b.path).unwrap(), b"bb");
    assert_ne!(namespace("jj-server\0p\0r"), namespace("git\0/r"));
}

/// A request that finds the file ready is a hit, and pins it.
#[tokio::test]
async fn test_a_ready_file_is_a_hit() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open(dir.path());
    let starts = AtomicUsize::new(0);
    let first = cache
        .ensure(&key("a", 1), None, writes(b"x", &starts))
        .await
        .unwrap();
    assert!(!first.hit);
    let second = cache
        .ensure(&key("a", 1), None, writes(b"x", &starts))
        .await
        .unwrap();
    assert!(second.hit);
    assert_eq!(cache.entry(&key("a", 1)), Some((State::Ready, 2, false)));
    drop((first, second));
    assert_eq!(cache.entry(&key("a", 1)), Some((State::Ready, 0, false)));
    assert_eq!(starts.load(Ordering::SeqCst), 1);
}

/// Of two requests that find the same file broken, one removes it; the
/// other, late, leaves alone the file downloaded meanwhile.
#[tokio::test]
async fn test_a_late_invalidate_leaves_the_new_file() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open(dir.path());
    let starts = AtomicUsize::new(0);
    let key = key("a", 1);
    let first = cache
        .ensure(&key, None, writes(b"x", &starts))
        .await
        .unwrap();
    let second = cache
        .ensure(&key, None, writes(b"x", &starts))
        .await
        .unwrap();

    cache.invalidate(&first);
    until("the entry is gone", || cache.entry(&key).is_none()).await;
    assert!(!second.path.exists());
    let fresh = cache
        .ensure(&key, None, writes(b"y", &starts))
        .await
        .unwrap();
    cache.invalidate(&second);

    assert_eq!(fresh.path, second.path, "the same name");
    assert_eq!(fs::read(&fresh.path).unwrap(), b"y");
    assert_eq!(cache.entry(&key), Some((State::Ready, 1, false)));
    assert_eq!(starts.load(Ordering::SeqCst), 2);
}

/// A download dropped without `finish` fails its waiters and leaves nothing.
#[tokio::test]
async fn test_a_dropped_download_fails_its_waiters() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open(dir.path());
    let err = cache
        .ensure(&key("a", 1), Some(1), |mut download| {
            download.create_file().unwrap();
        })
        .await
        .err()
        .unwrap();
    assert_eq!(err.code(), tonic::Code::Internal, "{err}");
    assert_eq!(cache.entry(&key("a", 1)), None);
    assert_eq!(fs::read_dir(dir.path().join("tmp")).unwrap().count(), 0);
}

/// After `close`, nothing new is downloaded.
#[tokio::test]
async fn test_no_download_starts_after_close() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open(dir.path());
    cache.close();
    let starts = AtomicUsize::new(0);
    let err = cache
        .ensure(&key("a", 1), None, writes(b"x", &starts))
        .await
        .err()
        .unwrap();
    assert_eq!(err.code(), tonic::Code::Unavailable);
    assert_eq!(starts.load(Ordering::SeqCst), 0);
}

/// At a start after a clean stop: cached files are found; files whose name
/// or length is wrong are deleted; symlinks are left alone and not
/// followed; `tmp/` is emptied.
#[tokio::test]
async fn test_start_finds_the_cached_files() {
    let dir = tempfile::tempdir().unwrap();
    let starts = AtomicUsize::new(0);
    let abc = key_of("a", b"abc");
    let (good, ready) = {
        let cache = open(dir.path());
        let ready = cache
            .ensure(&abc, None, writes(b"abc", &starts))
            .await
            .unwrap();
        let path = ready.path.clone();
        drop(ready);
        cache.close();
        cache.finish(Duration::from_secs(5)).await;
        (path, cache.entry(&abc))
    };
    assert_eq!(ready, Some((State::Ready, 0, false)));
    let shard = good.parent().unwrap();
    let id = FileId::new(vec![2; 20]);
    let wrong_length = shard.join(format!("{}-10", id.hex()));
    fs::write(&wrong_length, b"short").unwrap();
    let bad_name = shard.join("not-a-file-name");
    fs::write(&bad_name, b"x").unwrap();
    let outside = dir.path().join("outside");
    fs::write(&outside, b"xyz").unwrap();
    let link = shard.join(format!("{}-3", FileId::new(vec![3; 20]).hex()));
    std::os::unix::fs::symlink(&outside, &link).unwrap();
    fs::write(dir.path().join("tmp").join("left-over"), b"x").unwrap();

    let cache = open(dir.path());

    assert_eq!(cache.entry(&abc), Some((State::Ready, 0, false)));
    assert_eq!(cache.size_of(&abc), Some(3));
    assert_eq!(cache.entry(&(abc.0.clone(), id)), None);
    assert!(good.exists());
    assert!(!wrong_length.exists());
    assert!(!bad_name.exists());
    assert!(link.symlink_metadata().is_ok());
    assert!(outside.exists());
    assert_eq!(fs::read_dir(dir.path().join("tmp")).unwrap().count(), 0);
    let hit = cache
        .ensure(&abc, None, writes(b"abc", &starts))
        .await
        .unwrap();
    assert!(hit.hit);
    assert_eq!(starts.load(Ordering::SeqCst), 1);
}

/// A cached file found at the start is checked against its id at its first
/// read: one changed since (same length) is downloaded again. Cached files
/// are read-only.
#[tokio::test]
async fn test_a_changed_cached_file_is_downloaded_again() {
    let dir = tempfile::tempdir().unwrap();
    let starts = AtomicUsize::new(0);
    let abc = key_of("a", b"abc");
    let path = {
        let cache = open(dir.path());
        let ready = cache
            .ensure(&abc, None, writes(b"abc", &starts))
            .await
            .unwrap();
        let path = ready.path.clone();
        drop(ready);
        cache.close();
        cache.finish(Duration::from_secs(5)).await;
        path
    };
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o400
    );
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    fs::write(&path, b"xyz").unwrap();

    let cache = open(dir.path());
    let ready = cache
        .ensure(&abc, None, writes(b"abc", &starts))
        .await
        .unwrap();

    assert!(!ready.hit);
    assert_eq!(fs::read(&ready.path).unwrap(), b"abc");
    assert_eq!(starts.load(Ordering::SeqCst), 2);
    drop(ready);
    // Checked once: the next read is a hit.
    assert!(
        cache
            .ensure(&abc, None, writes(b"abc", &starts))
            .await
            .unwrap()
            .hit
    );
    assert_eq!(starts.load(Ordering::SeqCst), 2);
}

/// A start without the `clean` mark drops every cached file.
#[tokio::test]
async fn test_start_without_the_mark_drops_the_files() {
    let dir = tempfile::tempdir().unwrap();
    let starts = AtomicUsize::new(0);
    let path = {
        let cache = open(dir.path());
        cache
            .ensure(&key("a", 1), None, writes(b"abc", &starts))
            .await
            .unwrap()
            .path
    };
    assert!(path.exists());

    let cache = open(dir.path());

    assert!(!path.exists());
    assert_eq!(cache.entry(&key("a", 1)), None);
}

/// A cache directory that can't be used (here: another jj-daemon's) gives
/// a cache that keeps no files, in a temporary directory that goes with it.
#[tokio::test]
async fn test_an_unusable_directory_falls_back_to_a_temporary_cache() {
    let dir = tempfile::tempdir().unwrap();
    let _other = open(dir.path());
    let cache = Arc::new(
        ContentCache::open_or_fallback(dir.path().to_owned(), ContentCacheOptions::default())
            .unwrap(),
    );
    let root = cache.root().to_owned();
    assert!(!root.starts_with(dir.path()), "{}", root.display());
    let starts = AtomicUsize::new(0);
    let x = key_of("a", b"x");

    let ready = cache.ensure(&x, None, writes(b"x", &starts)).await.unwrap();

    assert_eq!(fs::read(&ready.path).unwrap(), b"x");
    assert_eq!(cache.entry(&x), Some((State::Ready, 1, true)));
    drop(ready);
    cache.close();
    drop(cache);
    until("the temporary directory is gone", || !root.exists()).await;
}

/// One jj-daemon at a time uses a cache directory.
#[test]
fn test_the_directory_is_locked() {
    let dir = tempfile::tempdir().unwrap();
    let _cache = open(dir.path());
    let err = ContentCache::open(dir.path().to_owned(), ContentCacheOptions::default())
        .err()
        .unwrap();
    assert_eq!(err.kind(), io::ErrorKind::ResourceBusy, "{err}");
}

/// The directory is made owner-only, and a symlink in its place is refused.
#[test]
fn test_the_directory_is_owner_only() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("cache");
    fs::create_dir(&root).unwrap();
    fs::set_permissions(&root, fs::Permissions::from_mode(0o755)).unwrap();
    drop(open(&root));
    assert_eq!(
        fs::metadata(&root).unwrap().permissions().mode() & 0o777,
        0o700
    );
    let link = dir.path().join("link");
    std::os::unix::fs::symlink(&root, &link).unwrap();
    let err = ContentCache::open(link, ContentCacheOptions::default())
        .err()
        .unwrap();
    assert_eq!(err.kind(), io::ErrorKind::PermissionDenied, "{err}");
}

fn capture(slot: &Arc<Mutex<Option<Download>>>) -> impl Fn(Download) + use<> {
    let slot = slot.clone();
    move |download| *slot.lock().unwrap() = Some(download)
}

/// A request that comes after the download decided to stop (its last pin
/// dropped) does not join it: it waits for the entry to go, then downloads
/// afresh.
#[tokio::test]
async fn test_a_request_never_joins_a_stopping_download() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open(dir.path());
    let k = key("a", 1);
    let slot = Arc::new(Mutex::new(None));
    {
        let first = cache.ensure(&k, Some(1), capture(&slot));
        let mut first = std::pin::pin!(first);
        assert!(futures::poll!(first.as_mut()).is_pending());
    }
    let mut download = slot.lock().unwrap().take().unwrap();
    download.create_file().unwrap();
    let status = download.stopping().expect("no pin left: stop");
    assert_eq!(cache.entry(&k), Some((State::Leaving, 0, false)));
    let starts = AtomicUsize::new(0);
    let second = cache.ensure(&k, Some(1), writes(b"x", &starts));
    let mut second = std::pin::pin!(second);
    assert!(futures::poll!(second.as_mut()).is_pending());
    download.finish(Err(status));
    let ready = second.await.unwrap();
    assert!(!ready.hit);
    assert_eq!(starts.load(Ordering::SeqCst), 1);
}

/// `close` ends the wait of a request for a leaving entry (a download
/// whose setup still runs).
#[tokio::test]
async fn test_close_ends_a_wait_for_a_leaving_entry() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open(dir.path());
    let k = key("a", 1);
    let slot = Arc::new(Mutex::new(None));
    let first = cache.ensure(&k, Some(1), capture(&slot));
    let mut first = std::pin::pin!(first);
    assert!(futures::poll!(first.as_mut()).is_pending());
    let mut download = slot.lock().unwrap().take().unwrap();
    // As a download does when no request waits for it any more.
    download.leave(Status::cancelled("no request waits"));
    assert!(first.await.is_err());
    let second = cache.ensure(&k, Some(1), |_download| {});
    let mut second = std::pin::pin!(second);
    assert!(futures::poll!(second.as_mut()).is_pending());
    cache.close();
    let second = tokio::time::timeout(Duration::from_secs(5), second)
        .await
        .expect("still waiting 5 s after close");
    assert_eq!(second.err().unwrap().code(), tonic::Code::Unavailable);
    assert!(
        cache.ensure(&k, Some(1), |_download| {}).await.is_err(),
        "a request after close"
    );
    drop(download);
}

/// `close` removes the newest transient file once nothing reads it.
#[tokio::test]
async fn test_close_removes_the_newest_transient_file() {
    let dir = tempfile::tempdir().unwrap();
    let options = ContentCacheOptions {
        persistent: false,
        ..ContentCacheOptions::default()
    };
    let cache = Arc::new(ContentCache::open(dir.path().to_owned(), options).unwrap());
    let starts = AtomicUsize::new(0);
    let ready = cache
        .ensure(&key("a", 1), None, writes(b"x", &starts))
        .await
        .unwrap();
    let path = ready.path.clone();
    drop(ready);
    assert!(path.exists(), "the newest transient file is kept");
    cache.close();
    until("the file is gone", || !path.exists()).await;
    until("the entry is gone", || cache.entry(&key("a", 1)).is_none()).await;
}

/// Without the cache, readers that take turns on two files download each
/// once: a few newest transient files stay between their reads.
#[tokio::test]
async fn test_interleaved_reads_keep_their_transient_files() {
    let dir = tempfile::tempdir().unwrap();
    let options = ContentCacheOptions {
        persistent: false,
        ..ContentCacheOptions::default()
    };
    let cache = Arc::new(ContentCache::open(dir.path().to_owned(), options).unwrap());
    let starts = AtomicUsize::new(0);
    let (a, b) = (key_of("a", b"a"), key_of("a", b"b"));

    for _ in 0..3 {
        drop(cache.ensure(&a, None, writes(b"a", &starts)).await.unwrap());
        drop(cache.ensure(&b, None, writes(b"b", &starts)).await.unwrap());
    }

    assert_eq!(starts.load(Ordering::SeqCst), 2);
    // Only the newest few stay.
    for n in 0..KEPT_TRANSIENTS {
        let content = [n as u8 + 10];
        drop(
            cache
                .ensure(&key_of("a", &content), None, writes(&content, &starts))
                .await
                .unwrap(),
        );
    }
    assert_eq!(cache.entry(&a), None);
    assert_eq!(
        fs::read_dir(dir.path().join("tmp")).unwrap().count(),
        KEPT_TRANSIENTS
    );
}

/// Concurrent first reads of a file found at the start check it once; the
/// others wait for that check.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_concurrent_first_reads_check_the_file_once() {
    let dir = tempfile::tempdir().unwrap();
    let content: Vec<u8> = (0..32 << 20).map(|i: u32| (i % 251) as u8).collect();
    let k = key_of("a", &content);
    {
        let cache = open(dir.path());
        let starts = AtomicUsize::new(0);
        drop(
            cache
                .ensure(&k, None, writes(&content, &starts))
                .await
                .unwrap(),
        );
        cache.close();
        cache.finish(Duration::from_secs(5)).await;
    }
    let cache = open(dir.path());

    let reads: Vec<_> = (0..4)
        .map(|_| {
            let cache = cache.clone();
            let k = k.clone();
            tokio::spawn(async move {
                cache
                    .ensure(&k, None, |_| panic!("no download"))
                    .await
                    .map(|ready| ready.hit)
            })
        })
        .collect();
    for read in reads {
        assert!(read.await.unwrap().unwrap());
    }

    assert_eq!(cache.progress(&k), content.len() as u64, "bytes hashed");
}

/// The first-read check of a cached file stops when the cache closes: it
/// leaves the file unchecked (not removed), and lets go of the cache.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_first_read_check_stops_when_the_cache_closes() {
    let dir = tempfile::tempdir().unwrap();
    let content: Vec<u8> = (0..256 << 20).map(|i: u32| (i % 251) as u8).collect();
    let k = key_of("a", &content);
    let path = {
        let cache = open(dir.path());
        let starts = AtomicUsize::new(0);
        let ready = cache
            .ensure(&k, None, writes(&content, &starts))
            .await
            .unwrap();
        let path = ready.path.clone();
        drop(ready);
        cache.close();
        cache.finish(Duration::from_secs(5)).await;
        path
    };
    let cache = open(dir.path());
    let read = tokio::spawn({
        let cache = cache.clone();
        let k = k.clone();
        async move {
            cache
                .ensure(&k, None, |_| panic!("no download"))
                .await
                .err()
        }
    });
    until("the check started", || cache.progress(&k) > 0).await;

    cache.close();

    assert!(read.await.unwrap().is_some());
    until("the check let go of the cache", || {
        Arc::strong_count(&cache) == 1
    })
    .await;
    assert!(cache.progress(&k) < content.len() as u64, "hashed it all");
    assert!(path.exists());
}

/// Checking a downloaded file stops when the cache closes, so that a slow
/// check doesn't hold up the stop.
#[tokio::test]
async fn test_a_file_check_stops_when_the_cache_closes() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open(dir.path());
    let k = key_of("a", b"abc");
    let slot = Arc::new(Mutex::new(None));
    let first = cache.ensure(&k, None, capture(&slot));
    let mut first = std::pin::pin!(first);
    assert!(futures::poll!(first.as_mut()).is_pending());
    let mut download = slot.lock().unwrap().take().unwrap();
    download.create_file().unwrap().write_all(b"abc").unwrap();

    cache.close();

    let err = download.check_file(3).unwrap_err();
    assert_eq!(err.code(), tonic::Code::Unavailable, "{err}");
}

/// A symlink in place of `files` is removed, not followed.
#[tokio::test]
async fn test_a_symlink_in_place_of_files_is_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("cache");
    let cache = open(&root);
    cache.close();
    cache.finish(Duration::from_secs(1)).await;
    drop(cache);
    let elsewhere = dir.path().join("elsewhere");
    let shard = elsewhere.join(namespace("a")).join("01");
    fs::create_dir_all(&shard).unwrap();
    let name = format!("{}-1", "01".repeat(20));
    fs::write(shard.join(&name), b"x").unwrap();
    fs::remove_dir(root.join("files")).unwrap();
    std::os::unix::fs::symlink(&elsewhere, root.join("files")).unwrap();

    let cache = open(&root);
    assert!(fs::symlink_metadata(root.join("files")).unwrap().is_dir());
    assert_eq!(
        cache.entry(&(namespace("a"), FileId::new(vec![1; 20]))),
        None
    );
    assert!(shard.join(&name).exists());
}

fn open_within(dir: &Path, max_bytes: u64) -> Arc<ContentCache> {
    let options = ContentCacheOptions {
        max_bytes,
        ..ContentCacheOptions::default()
    };
    Arc::new(ContentCache::open(dir.to_owned(), options).unwrap())
}

/// The cache's used and reserved bytes. The lock is released before an
/// assertion can fail: a pin dropped while unwinding takes it.
fn bytes(cache: &ContentCache) -> (u64, u64) {
    let inner = cache.lock();
    (inner.used, inner.reserved)
}

/// `key`'s file with `content`, downloaded if the cache doesn't have it.
async fn fetch(cache: &Arc<ContentCache>, key: &Key, content: &[u8]) -> Ready {
    let starts = AtomicUsize::new(0);
    cache
        .ensure(key, None, writes(content, &starts))
        .await
        .unwrap()
}

/// To make room, the least recently used file goes; a hit counts as a use.
#[tokio::test]
async fn test_the_least_recently_used_file_goes() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open_within(dir.path(), 3);
    let mut paths = Vec::new();
    for n in 1..=3 {
        paths.push(fetch(&cache, &key("a", n), b"x").await.path.clone());
    }
    assert!(fetch(&cache, &key("a", 1), b"x").await.hit);

    drop(fetch(&cache, &key("a", 4), b"x").await);

    assert_eq!(cache.entry(&key("a", 2)), None);
    assert!(!paths[1].exists());
    for n in [1, 3, 4] {
        assert_eq!(cache.entry(&key("a", n)), Some((State::Ready, 0, false)));
    }
    assert_eq!(bytes(&cache).0, 3);
    let published = cache.lock().published.contains(&paths[1]);
    assert!(!published, "an evicted file is not synced at stop");
}

/// A file that a request reads stays; if only such files could make room,
/// the new file is transient.
#[tokio::test]
async fn test_a_pinned_file_stays() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open_within(dir.path(), 2);
    let a = fetch(&cache, &key("a", 1), b"x").await;
    drop(fetch(&cache, &key("a", 2), b"x").await);

    let c = fetch(&cache, &key("a", 3), b"x").await;
    assert_eq!(cache.entry(&key("a", 2)), None);
    assert!(a.path.exists());

    let d = fetch(&cache, &key("a", 4), b"x").await;
    assert_eq!(cache.entry(&key("a", 4)), Some((State::Ready, 1, true)));
    assert!(a.path.exists() && c.path.exists() && d.path.exists());
    assert_eq!(bytes(&cache).0, 2);
}

/// A download in progress is never picked to make room.
#[tokio::test]
async fn test_a_download_is_not_picked() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open_within(dir.path(), 1);
    let slot = Arc::new(Mutex::new(None));
    let k = key("a", 1);
    {
        // No known size: the download goes on without a request.
        let first = cache.ensure(&k, None, capture(&slot));
        let mut first = std::pin::pin!(first);
        assert!(futures::poll!(first.as_mut()).is_pending());
    }
    drop(fetch(&cache, &key("a", 2), b"x").await);
    drop(fetch(&cache, &key("a", 3), b"x").await);

    assert_eq!(
        cache.entry(&key("a", 1)),
        Some((State::Downloading, 0, false))
    );
    assert_eq!(cache.entry(&key("a", 2)), None);
    assert_eq!(cache.entry(&key("a", 3)), Some((State::Ready, 0, false)));
    drop(slot.lock().unwrap().take());
}

/// Two files that each fit alone, published at once: the second one's room
/// counts the first one's reservation.
#[tokio::test]
async fn test_two_publishers_stay_within_the_budget() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open_within(dir.path(), 3);
    let old = fetch(&cache, &key("a", 1), b"xx").await.path.clone();

    let first = cache.make_room(2).unwrap();
    assert!(first.is_some());
    assert!(!old.exists());
    assert!(cache.make_room(2).unwrap().is_none());
    drop(first);
    assert!(cache.make_room(2).unwrap().is_some());
}

/// A rename that fails releases the file's reservation: the file is
/// transient, and the next file has the whole budget.
#[tokio::test]
async fn test_a_failed_rename_releases_its_reservation() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open_within(dir.path(), 2);
    // A file in place of the namespace's directory.
    fs::write(dir.path().join("files").join("a"), b"").unwrap();

    let ready = fetch(&cache, &key("a", 1), b"xx").await;
    assert_eq!(cache.entry(&key("a", 1)), Some((State::Ready, 1, true)));
    assert_eq!(fs::read(&ready.path).unwrap(), b"xx");
    assert_eq!(bytes(&cache).1, 0);

    drop(fetch(&cache, &key("b", 1), b"yy").await);
    assert_eq!(cache.entry(&key("b", 1)), Some((State::Ready, 0, false)));
}

/// A file over the budget is transient and leaves the cached files alone;
/// newer such files replace it as one of the kept transient files.
#[tokio::test]
async fn test_a_file_over_the_budget_is_transient() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open_within(dir.path(), 1);
    drop(fetch(&cache, &key("a", 1), b"x").await);

    let first = fetch(&cache, &key("a", 2), b"yy").await.path.clone();
    assert_eq!(cache.entry(&key("a", 2)), Some((State::Ready, 0, true)));
    assert!(first.exists(), "the newest transient files are kept");
    assert_eq!(cache.entry(&key("a", 1)), Some((State::Ready, 0, false)));

    let newest = 2 + KEPT_TRANSIENTS as u8;
    for n in 3..=newest {
        drop(fetch(&cache, &key("a", n), b"zz").await);
    }
    assert_eq!(cache.entry(&key("a", 2)), None);
    assert!(!first.exists());
    assert_eq!(
        cache.entry(&key("a", newest)),
        Some((State::Ready, 0, true))
    );
    assert_eq!(bytes(&cache).0, 1);
}

/// A start with a smaller budget than the cached files removes the least
/// recently written files until the rest fit.
#[tokio::test]
async fn test_start_trims_to_the_budget() {
    let dir = tempfile::tempdir().unwrap();
    {
        let cache = open(dir.path());
        let epoch = std::time::SystemTime::UNIX_EPOCH;
        // Written in the order 2, 3, 1.
        for (n, secs) in [(1, 3), (2, 1), (3, 2)] {
            let path = fetch(&cache, &key("a", n), b"x").await.path.clone();
            // Cached files are read-only; their owner may still set times.
            fs::File::open(path)
                .unwrap()
                .set_modified(epoch + Duration::from_secs(secs))
                .unwrap();
        }
        cache.close();
        cache.finish(Duration::from_secs(5)).await;
    }

    let cache = open_within(dir.path(), 2);

    assert_eq!(cache.entry(&key("a", 2)), None);
    assert_eq!(cache.entry(&key("a", 1)), Some((State::Ready, 0, false)));
    assert_eq!(cache.entry(&key("a", 3)), Some((State::Ready, 0, false)));
    assert_eq!(bytes(&cache).0, 2);
    let files: usize = fs::read_dir(dir.path().join("files").join("a"))
        .unwrap()
        .map(|shard| fs::read_dir(shard.unwrap().path()).unwrap().count())
        .sum();
    assert_eq!(files, 2);
}

/// A start whose trim cannot remove the cached files still opens, with
/// their bytes counted.
#[tokio::test]
async fn test_start_opens_when_the_trim_cannot_remove_files() {
    if jj_daemon_api::endpoint::euid() == 0 {
        return; // root removes files from read-only directories.
    }
    let dir = tempfile::tempdir().unwrap();
    let mut paths = vec![];
    {
        let cache = open(dir.path());
        for n in [1, 2] {
            paths.push(fetch(&cache, &key("a", n), b"x").await.path.clone());
        }
        cache.close();
        cache.finish(Duration::from_secs(5)).await;
    }
    let mode = |mode| {
        for path in &paths {
            let shard = path.parent().unwrap();
            fs::set_permissions(shard, fs::Permissions::from_mode(mode)).unwrap();
        }
    };
    mode(0o500);

    let opened = ContentCache::open(
        dir.path().to_owned(),
        ContentCacheOptions {
            max_bytes: 1,
            ..ContentCacheOptions::default()
        },
    );

    mode(0o700);
    let cache = opened.unwrap();
    assert!(paths.iter().all(|path| path.exists()));
    assert_eq!(bytes(&cache), (2, 0));
}

/// A cached file that cannot be removed stays counted: the new file is
/// transient.
#[tokio::test]
async fn test_a_file_that_cannot_be_removed_stays_counted() {
    if jj_daemon_api::endpoint::euid() == 0 {
        return; // root removes files from read-only directories.
    }
    let dir = tempfile::tempdir().unwrap();
    let cache = open_within(dir.path(), 1);
    let old = fetch(&cache, &key("a", 1), b"x").await.path.clone();
    let shard = old.parent().unwrap();
    fs::set_permissions(shard, fs::Permissions::from_mode(0o500)).unwrap();

    drop(fetch(&cache, &key("a", 2), b"y").await);

    fs::set_permissions(shard, fs::Permissions::from_mode(0o700)).unwrap();
    assert!(old.exists());
    assert_eq!(cache.entry(&key("a", 1)), None);
    assert_eq!(cache.entry(&key("a", 2)), Some((State::Ready, 0, true)));
    assert_eq!(bytes(&cache), (1, 0));
}

/// An invalidated cached file that cannot be deleted stays counted.
#[tokio::test]
async fn test_an_invalidated_file_that_cannot_be_deleted_stays_counted() {
    if jj_daemon_api::endpoint::euid() == 0 {
        return; // root removes files from read-only directories.
    }
    let dir = tempfile::tempdir().unwrap();
    let cache = open_within(dir.path(), 10);
    let ready = fetch(&cache, &key("a", 1), b"x").await;
    let path = ready.path.clone();
    let shard = path.parent().unwrap();
    fs::set_permissions(shard, fs::Permissions::from_mode(0o500)).unwrap();

    cache.invalidate(&ready);
    drop(ready);
    until("the entry is gone", || cache.entry(&key("a", 1)).is_none()).await;

    fs::set_permissions(shard, fs::Permissions::from_mode(0o700)).unwrap();
    assert!(path.exists());
    assert_eq!(bytes(&cache), (1, 0));
}

/// A published file's reservation becomes used bytes in one step: the next
/// publisher, which fits beside it, removes nothing.
#[tokio::test]
async fn test_a_published_reservation_is_not_counted_twice() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open_within(dir.path(), 10);
    let old = fetch(&cache, &key("a", 1), b"xxxx").await.path.clone();

    let first = cache.make_room(3).unwrap().unwrap();
    first.into_used(&mut cache.lock());
    assert_eq!(bytes(&cache), (7, 0));
    let second = cache.make_room(3).unwrap();

    assert!(second.is_some());
    assert!(old.exists());
    assert_eq!(cache.entry(&key("a", 1)), Some((State::Ready, 0, false)));
}

/// A full disk removes only the files it deletes from the count: a cached
/// file that cannot be deleted stays counted, and is not reported freed. A
/// download removes files for a full disk once.
#[tokio::test]
async fn test_a_full_disk_does_not_count_a_file_it_cannot_delete() {
    if jj_daemon_api::endpoint::euid() == 0 {
        return; // root removes files from read-only directories.
    }
    let dir = tempfile::tempdir().unwrap();
    let cache = open(dir.path());
    let a = fetch(&cache, &key("a", 1), b"xx").await.path.clone();
    let b = fetch(&cache, &key("a", 2), b"yyy").await.path.clone();
    let shard = a.parent().unwrap();
    fs::set_permissions(shard, fs::Permissions::from_mode(0o500)).unwrap();

    let (freed, _) = cache.evict_for_full_disk(None);

    fs::set_permissions(shard, fs::Permissions::from_mode(0o700)).unwrap();
    assert_eq!(freed, 3);
    assert!(a.exists());
    assert!(!b.exists());
    assert_eq!(bytes(&cache), (2, 0));

    drop(fetch(&cache, &key("a", 3), b"z").await);
    let slot = Arc::new(Mutex::new(None));
    let k = key("a", 4);
    {
        let read = cache.ensure(&k, Some(1), capture(&slot));
        let mut read = std::pin::pin!(read);
        assert!(futures::poll!(read.as_mut()).is_pending());
    }
    let mut download = slot.lock().unwrap().take().unwrap();
    assert_eq!(download.evict_for_full_disk()().0, 1);
    drop(fetch(&cache, &key("a", 5), b"w").await);
    assert_eq!(download.evict_for_full_disk()().0, 0);
    assert_eq!(cache.entry(&key("a", 5)), Some((State::Ready, 0, false)));
}

/// A cached file that was already gone frees nothing on a full disk.
#[tokio::test]
async fn test_a_full_disk_does_not_count_a_file_already_gone() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open(dir.path());
    let a = fetch(&cache, &key("a", 1), b"xx").await.path.clone();
    drop(fetch(&cache, &key("a", 2), b"yyy").await);
    fs::remove_file(&a).unwrap();

    assert_eq!(cache.evict_for_full_disk(None).0, 3);
}

/// An eviction that runs after the cache closed (it was queued on the
/// blocking pool before) removes nothing.
#[tokio::test]
async fn test_a_full_disk_after_close_removes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open(dir.path());
    let a = fetch(&cache, &key("a", 1), b"xx").await.path.clone();
    let slot = Arc::new(Mutex::new(None));
    let k = key("a", 2);
    {
        let read = cache.ensure(&k, Some(1), capture(&slot));
        let mut read = std::pin::pin!(read);
        assert!(futures::poll!(read.as_mut()).is_pending());
    }
    let mut download = slot.lock().unwrap().take().unwrap();
    let evict = download.evict_for_full_disk();

    cache.close();

    assert_eq!(evict(), (0, false));
    assert!(a.exists());
    assert_eq!(cache.entry(&key("a", 1)), Some((State::Ready, 0, false)));
}

/// A download of known `size` of `key` that waits, its request dropped.
async fn waiting_download(cache: &Arc<ContentCache>, key: &Key, size: u64) -> Download {
    let slot = Arc::new(Mutex::new(None));
    {
        let read = cache.ensure(key, Some(size), capture(&slot));
        let mut read = std::pin::pin!(read);
        assert!(futures::poll!(read.as_mut()).is_pending());
    }
    slot.lock().unwrap().take().unwrap()
}

/// Before a download of known size, the free space counts out what the other
/// downloads in flight have yet to write: with 2000 bytes free and two
/// downloads of 1500, a cached file goes.
#[tokio::test]
async fn test_making_space_counts_the_other_downloads() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open(dir.path());
    let a = fetch(&cache, &key("a", 1), &[b'x'; 1200])
        .await
        .path
        .clone();
    cache.set_disk_bytes(3200);
    cache.set_disk_reports_free();
    let first = waiting_download(&cache, &key("a", 2), 1500).await;
    let _second = waiting_download(&cache, &key("a", 3), 1500).await;

    first.make_space()();

    assert!(!a.exists());
    assert_eq!(cache.entry(&key("a", 1)), None);
}

/// The other downloads count only what they have yet to write: with 700
/// bytes free and another download of 1500 that wrote 1400, a download of
/// 1500 is short by 900, so both cached files (800, then 200) go.
#[tokio::test]
async fn test_making_space_counts_what_the_other_downloads_have_yet_to_write() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open(dir.path());
    let a = fetch(&cache, &key("a", 1), &[b'x'; 800]).await.path.clone();
    let b = fetch(&cache, &key("a", 2), &[b'y'; 200]).await.path.clone();
    cache.set_disk_bytes(1700);
    cache.set_disk_reports_free();
    let first = waiting_download(&cache, &key("a", 3), 1500).await;
    first.add_progress(1400);
    let second = waiting_download(&cache, &key("a", 4), 1500).await;

    second.make_space()();

    assert!(!a.exists() && !b.exists());
    drop(first);
}

/// If the cached files can't cover the other downloads too, they still make
/// room for this one: with 700 bytes free and another download of 1500 yet
/// to write, a download of 1500 removes the 800 bytes it is short by.
#[tokio::test]
async fn test_making_space_without_room_for_the_others_makes_room_for_one() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open(dir.path());
    let a = fetch(&cache, &key("a", 1), &[b'x'; 800]).await.path.clone();
    let b = fetch(&cache, &key("a", 2), &[b'y'; 200]).await.path.clone();
    cache.set_disk_bytes(1700);
    cache.set_disk_reports_free();
    let _first = waiting_download(&cache, &key("a", 3), 1500).await;
    let second = waiting_download(&cache, &key("a", 4), 1500).await;

    second.make_space()();

    assert!(!a.exists());
    assert!(b.exists());
}

/// Downloads that make room at once remove the shortfall once: with no room
/// and 8 downloads of 1000 bytes, 8 of the 64 cached files go.
#[tokio::test(flavor = "multi_thread")]
async fn test_making_space_at_once_removes_the_shortfall_once() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open(dir.path());
    for n in 0..64 {
        drop(fetch(&cache, &key("a", n), &[b'x'; 1000]).await);
    }
    cache.set_disk_bytes(64_000);
    cache.set_disk_reports_free();
    let mut downloads = vec![];
    for n in 100..108 {
        downloads.push(waiting_download(&cache, &key("a", n), 1000).await);
    }
    let start = std::sync::Barrier::new(downloads.len());
    std::thread::scope(|scope| {
        for download in &downloads {
            let make_space = download.make_space();
            let start = &start;
            scope.spawn(move || {
                start.wait();
                make_space();
            });
        }
    });
    assert_eq!(bytes(&cache).0, 56_000);
}

/// A file in use doesn't count as one that can go: with 1000 bytes of it
/// pinned, 200 bytes of another and no room, a download of 700 removes
/// nothing, since the 200 bytes wouldn't be enough.
#[tokio::test]
async fn test_making_space_counts_out_files_in_use() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open(dir.path());
    let _in_use = fetch(&cache, &key("a", 1), &[b'x'; 1000]).await;
    let b = fetch(&cache, &key("a", 2), &[b'y'; 200]).await.path.clone();
    cache.set_disk_bytes(1200);
    cache.set_disk_reports_free();

    waiting_download(&cache, &key("a", 3), 700)
        .await
        .make_space()();

    assert!(b.exists());
}

/// A shortfall of exactly what the cached files hold removes them all.
#[tokio::test]
async fn test_making_space_for_exactly_the_cached_files() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open(dir.path());
    drop(fetch(&cache, &key("a", 1), b"xx").await);
    drop(fetch(&cache, &key("a", 2), b"yyy").await);
    // 1 byte free for a file of 6: short by the 5 cached bytes.
    cache.set_disk_bytes(6);
    cache.set_disk_reports_free();

    waiting_download(&cache, &key("a", 3), 6).await.make_space()();

    assert_eq!(bytes(&cache), (0, 0));
}

/// Making room before a download leaves `trash/` alone: it doesn't wait for
/// the start's thread to empty it, which can take seconds while every other
/// download of known size waits for this one.
#[tokio::test]
async fn test_making_space_does_not_wait_for_the_trash() {
    let dir = tempfile::tempdir().unwrap();
    let trash = dir.path().join("trash");
    let cache = open(dir.path());
    until("the start emptied the trash", || {
        cache.trash_emptied_at_start()
    })
    .await;
    let a = fetch(&cache, &key("a", 1), &[b'x'; 1000])
        .await
        .path
        .clone();
    fs::create_dir_all(trash.join("old")).unwrap();
    fs::write(trash.join("old/x"), b"x").unwrap();
    // 500 bytes free for a download of 1000.
    cache.set_disk_bytes(1500);
    cache.set_disk_reports_free();
    let make_space = waiting_download(&cache, &key("a", 2), 1000)
        .await
        .make_space();
    // Stands in for the start's thread, still emptying the trash.
    let emptying = cache.emptying_trash.clone();
    let held = emptying.lock().unwrap();
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let thread = std::thread::spawn(move || {
        make_space();
        done_tx.send(()).unwrap();
    });

    let done = done_rx.recv_timeout(Duration::from_secs(5));

    drop(held);
    thread.join().unwrap();
    assert!(done.is_ok(), "making space waited for the trash");
    assert!(!a.exists());
    assert!(trash.join("old/x").exists());
}

/// If removing files gave no space back (they are still open), the next
/// download removes none for the same shortfall; once the space grows, a
/// download makes room again.
#[tokio::test]
async fn test_making_space_that_gave_no_space_back_removes_no_more() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open(dir.path());
    for n in 0..4 {
        drop(fetch(&cache, &key("a", n), &[b'x'; 1000]).await);
    }
    // No room, and removed files keep their bytes.
    cache.set_disk_bytes(4000);
    cache.set_disk_reports_free();
    cache.set_disk_keeps_removed();

    waiting_download(&cache, &key("a", 10), 1000)
        .await
        .make_space()();
    assert_eq!(bytes(&cache).0, 3000);
    waiting_download(&cache, &key("a", 11), 1000)
        .await
        .make_space()();
    assert_eq!(bytes(&cache).0, 3000);

    cache.add_disk_free(500);
    waiting_download(&cache, &key("a", 12), 1000)
        .await
        .make_space()();
    assert_eq!(bytes(&cache).0, 2000);
}

/// The sizes the downloads in flight count, and how many times making space
/// looked at the entries.
fn in_flight(cache: &ContentCache) -> (u64, usize) {
    (
        cache.in_flight.load(Ordering::Relaxed),
        cache.scans.load(Ordering::Relaxed),
    )
}

/// `download` writes `content` and finishes.
fn write_and_finish(mut download: Download, content: &[u8]) {
    download.create_file().unwrap().write_all(content).unwrap();
    download.finish(Ok(content.len() as u64));
}

/// A download of known size counts its size until it ends, however it ends;
/// one of unknown size counts nothing.
/// A download that sees room clears what an earlier one that gave no space
/// back left: once the disk fills up again, downloads make room again.
#[tokio::test]
async fn test_room_in_between_ends_the_stuck_state() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open(dir.path());
    for n in 0..4 {
        drop(fetch(&cache, &key("a", n), &[b'x'; 1000]).await);
    }
    cache.set_disk_bytes(4000);
    cache.set_disk_reports_free();
    cache.set_disk_keeps_removed();
    waiting_download(&cache, &key("a", 10), 1000)
        .await
        .make_space()();
    assert_eq!(bytes(&cache).0, 3000);
    // Plenty of room, and a download that sees it.
    cache.add_disk_free(10_000);
    waiting_download(&cache, &key("a", 11), 1000)
        .await
        .make_space()();
    assert_eq!(bytes(&cache).0, 3000);
    // The disk is full again: a download makes room again.
    cache.disk_free_kept.store(0, Ordering::Relaxed);
    waiting_download(&cache, &key("a", 12), 1000)
        .await
        .make_space()();
    assert_eq!(bytes(&cache).0, 2000);
}

#[tokio::test]
async fn test_the_downloads_in_flight_count_until_they_end() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open_within(dir.path(), 10);
    let unknown = Arc::new(Mutex::new(None));
    {
        let k = key("a", 0);
        let read = cache.ensure(&k, None, capture(&unknown));
        let mut read = std::pin::pin!(read);
        assert!(futures::poll!(read.as_mut()).is_pending());
    }
    assert_eq!(in_flight(&cache).0, 0);
    drop(unknown);

    // Published, and kept as a transient file (over the budget of 10).
    let cached = waiting_download(&cache, &key("a", 1), 3).await;
    let transient = waiting_download(&cache, &key("a", 2), 11).await;
    assert_eq!(in_flight(&cache).0, 14);
    write_and_finish(cached, b"xyz");
    assert_eq!(in_flight(&cache).0, 11);
    write_and_finish(transient, &[b'y'; 11]);
    assert_eq!(
        cache.entry(&key("a", 2)).map(|entry| entry.0),
        Some(State::Ready)
    );
    assert_eq!(in_flight(&cache).0, 0);

    // Failed, stopped for want of readers, dropped.
    let failed = waiting_download(&cache, &key("a", 3), 5).await;
    let stopped = waiting_download(&cache, &key("a", 4), 6).await;
    let dropped = waiting_download(&cache, &key("a", 5), 7).await;
    assert_eq!(in_flight(&cache).0, 18);
    failed.finish(Err(Status::internal("failed")));
    assert_eq!(in_flight(&cache).0, 13);
    let status = stopped.stopping().expect("no pin left: stop");
    assert_eq!(in_flight(&cache).0, 13);
    stopped.finish(Err(status));
    assert_eq!(in_flight(&cache).0, 7);
    drop(dropped);
    assert_eq!(in_flight(&cache).0, 0);

    // The cache closed: counted until the download ends.
    let closed = waiting_download(&cache, &key("a", 6), 4).await;
    cache.close();
    assert_eq!(in_flight(&cache).0, 4);
    drop(closed);
    assert_eq!(in_flight(&cache).0, 0);
}

/// A download that forgets its size (it was wrong) no longer counts it, then
/// or when it ends.
#[tokio::test]
async fn test_a_forgotten_size_no_longer_counts() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open(dir.path());
    let first = waiting_download(&cache, &key("a", 1), 5).await;
    let mut second = waiting_download(&cache, &key("a", 2), 3).await;
    assert_eq!(in_flight(&cache).0, 8);
    second.forget_size();
    assert_eq!(in_flight(&cache).0, 5);
    second.forget_size();
    drop(second);
    assert_eq!(in_flight(&cache).0, 5);
    drop(first);
    assert_eq!(in_flight(&cache).0, 0);
}

/// A download that fits in the free space with all the downloads in flight
/// doesn't look at the entries; one byte less and it does.
#[tokio::test]
async fn test_making_space_with_room_skips_the_entries() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open(dir.path());
    cache.set_disk_reports_free();
    let download = waiting_download(&cache, &key("a", 1), 1000).await;

    // Its own size counts twice: once in flight.
    cache.set_disk_bytes(2000);
    download.make_space()();
    assert_eq!(in_flight(&cache), (1000, 0));
    cache.set_disk_bytes(1999);
    download.make_space()();
    assert_eq!(in_flight(&cache), (1000, 1));
}

/// The other downloads count in full: with 2500 bytes free, room for twice
/// this download of 1000 but not with another of 2000, it looks at the
/// entries.
#[tokio::test]
async fn test_making_space_counts_the_other_downloads_in_flight() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open(dir.path());
    cache.set_disk_bytes(2500);
    cache.set_disk_reports_free();
    let _other = waiting_download(&cache, &key("a", 1), 2000).await;
    let download = waiting_download(&cache, &key("a", 2), 1000).await;

    download.make_space()();

    assert_eq!(in_flight(&cache).1, 1);
}

/// A download that ended, or forgot its size, no longer counts: with 3000
/// bytes free, a download of 1000 after one of 2000 doesn't look at the
/// entries.
#[tokio::test]
async fn test_making_space_skips_the_downloads_that_ended() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open(dir.path());
    cache.set_disk_bytes(3000);
    cache.set_disk_reports_free();
    drop(waiting_download(&cache, &key("a", 1), 2000).await);
    let mut forgot = waiting_download(&cache, &key("a", 2), 2000).await;
    forgot.forget_size();

    waiting_download(&cache, &key("a", 3), 1000)
        .await
        .make_space()();

    assert_eq!(in_flight(&cache).1, 0);
}

/// Making space for a download that has ended since: it no longer counts,
/// and the free space decides.
#[tokio::test]
async fn test_making_space_after_the_download_ended() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open(dir.path());
    cache.set_disk_reports_free();
    let download = waiting_download(&cache, &key("a", 1), 1000).await;
    let (fits, short) = (download.make_space(), download.make_space());
    drop(download);

    cache.set_disk_bytes(1000);
    fits();
    assert_eq!(in_flight(&cache), (0, 0));
    cache.set_disk_bytes(999);
    short();
    assert_eq!(in_flight(&cache), (0, 1));
}

/// Sizes that add up past `u64::MAX` (a listing's, not checked) leave
/// out the one that overflows, and from then on making space always looks
/// at the entries.
#[tokio::test]
async fn test_overflowing_sizes_turn_off_the_skip() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open(dir.path());
    cache.set_disk_reports_free();
    let huge = waiting_download(&cache, &key("a", 1), u64::MAX - 10).await;
    let over = waiting_download(&cache, &key("a", 2), 100).await;
    assert_eq!(in_flight(&cache).0, u64::MAX - 10);
    drop(over);
    assert_eq!(in_flight(&cache).0, u64::MAX - 10);
    drop(huge);
    assert_eq!(in_flight(&cache).0, 0);

    // The whole disk is free.
    cache.set_disk_bytes(u64::MAX);
    let download = waiting_download(&cache, &key("a", 3), 1).await;
    download.make_space()();

    assert_eq!(in_flight(&cache), (1, 1));
}

/// A download whose `finish` panics keeps its size counted: its entry may
/// still be `Downloading`.
#[tokio::test]
async fn test_a_panic_in_finish_keeps_the_size_counted() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open(dir.path());
    let download = waiting_download(&cache, &key("a", 1), 5).await;

    // No file written: `publish` panics.
    let finished = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        download.finish(Ok(5));
    }));

    assert!(finished.is_err());
    assert_eq!(in_flight(&cache).0, 5);
}

/// A download dropped while other code panics (a bug in the download task,
/// which tokio catches) still fails and removes its entry: its size no
/// longer counts.
#[tokio::test]
async fn test_a_panic_in_the_download_task_releases_the_size() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open(dir.path());
    let download = waiting_download(&cache, &key("a", 1), 1_000_000).await;
    let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _download = download;
        panic!("a bug in the download task");
    }));
    assert!(caught.is_err());
    assert_eq!(cache.entry(&key("a", 1)), None, "the entry is gone");
    assert_eq!(
        in_flight(&cache).0,
        0,
        "the size of a removed entry still counts"
    );
}

/// After a download task panicked, a download that fits in the free space
/// doesn't look at the entries: with 10,000 bytes free, one of 1000 skips.
#[tokio::test]
async fn test_making_space_after_a_panicked_task_skips_the_entries() {
    let dir = tempfile::tempdir().unwrap();
    let cache = open(dir.path());
    cache.set_disk_reports_free();
    cache.set_disk_bytes(10_000);
    let download = waiting_download(&cache, &key("a", 1), 1_000_000).await;
    let task = tokio::spawn(async move {
        let _download = download;
        panic!("a bug in the download task");
    });
    assert!(task.await.unwrap_err().is_panic());
    assert_eq!(cache.entry(&key("a", 1)), None);

    waiting_download(&cache, &key("a", 2), 1000)
        .await
        .make_space()();

    assert_eq!(in_flight(&cache), (0, 0), "no size left counted");
}

/// The entries of `dir`.
fn names(dir: &Path) -> Vec<std::ffi::OsString> {
    fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect()
}

/// A start without the mark doesn't delete the old files: it moves them
/// aside. Here they couldn't be deleted at all (a directory with no
/// permissions), yet the cache opens, empty.
#[tokio::test]
async fn test_a_crash_start_does_not_wait_for_the_old_files() {
    if jj_daemon_api::endpoint::euid() == 0 {
        return; // root removes anything.
    }
    let dir = tempfile::tempdir().unwrap();
    drop(open(dir.path()));
    let locked = dir.path().join("files/ns/01");
    fs::create_dir_all(locked.join("sub")).unwrap();
    fs::set_permissions(&locked, fs::Permissions::from_mode(0o000)).unwrap();

    let opened = ContentCache::open(dir.path().to_owned(), ContentCacheOptions::default());

    // Wherever it is now, so that the temporary directory can go.
    for name in names(&dir.path().join("trash")) {
        let moved = dir.path().join("trash").join(name).join("ns/01");
        fs::set_permissions(&moved, fs::Permissions::from_mode(0o700)).ok();
    }
    fs::set_permissions(&locked, fs::Permissions::from_mode(0o700)).ok();
    opened.unwrap();
    assert!(names(&dir.path().join("files")).is_empty());
}

/// Every start empties `trash/`: the files a start without the mark
/// dropped, and what an earlier jj-daemon left there.
#[tokio::test]
async fn test_the_trash_is_emptied() {
    let dir = tempfile::tempdir().unwrap();
    let trash = dir.path().join("trash");
    drop(fetch(&open_settled(dir.path()).await, &key("a", 1), b"x").await);
    fs::create_dir_all(trash.join("old")).unwrap();
    fs::write(trash.join("old/x"), b"x").unwrap();

    let cache = open(dir.path());
    until("the trash is empty", || names(&trash).is_empty()).await;
    assert_eq!(cache.entry(&key("a", 1)), None);
    drop(fetch(&cache, &key("a", 2), b"y").await);
    cache.close();
    cache.finish(Duration::from_secs(5)).await;
    drop(cache);
    fs::create_dir_all(trash.join("old")).unwrap();
    fs::write(trash.join("old/x"), b"x").unwrap();

    let cache = open(dir.path());
    until("the trash is empty again", || names(&trash).is_empty()).await;
    assert_eq!(cache.entry(&key("a", 2)), Some((State::Ready, 0, false)));
}

/// A symlink in place of `trash` is removed, not followed.
#[tokio::test]
async fn test_a_symlink_in_place_of_trash_is_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("cache");
    // The first open empties `trash/` on its own thread: let it finish, so it
    // cannot list `elsewhere` through the symlink made below.
    drop(open_settled(&root).await);
    let elsewhere = dir.path().join("elsewhere");
    fs::create_dir(&elsewhere).unwrap();
    fs::write(elsewhere.join("x"), b"x").unwrap();
    fs::remove_dir(root.join("trash")).unwrap();
    std::os::unix::fs::symlink(&elsewhere, root.join("trash")).unwrap();

    let _cache = open(&root);

    assert!(fs::symlink_metadata(root.join("trash")).unwrap().is_dir());
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(elsewhere.join("x").exists());
}

/// A full disk empties `trash/` too: after a crash, the dropped files may be
/// what fills it.
#[tokio::test]
async fn test_a_full_disk_empties_the_trash() {
    let dir = tempfile::tempdir().unwrap();
    let trash = dir.path().join("trash");
    let cache = open(dir.path());
    until("the start emptied the trash", || {
        cache.trash_emptied_at_start()
    })
    .await;
    fs::create_dir_all(trash.join("old")).unwrap();
    fs::write(trash.join("old/x"), b"x").unwrap();

    assert_eq!(cache.evict_for_full_disk(None), (0, true));

    assert!(names(&trash).is_empty());
    assert_eq!(cache.evict_for_full_disk(None), (0, false));
}

/// A `trash/` that cannot be created (here: an immutable file in its place;
/// in production, say, no inodes left) doesn't stop the cache from opening:
/// a clean start keeps its files, and a start without the mark deletes them
/// in place.
#[tokio::test]
async fn test_a_cache_opens_without_a_trash() {
    let dir = tempfile::tempdir().unwrap();
    let a = {
        let cache = open(dir.path());
        let a = fetch(&cache, &key("a", 1), b"x").await.path.clone();
        cache.close();
        cache.finish(Duration::from_secs(5)).await;
        a
    };
    let trash = dir.path().join("trash");
    fs::remove_dir(&trash).unwrap();
    fs::write(&trash, b"").unwrap();
    let chflags = |flag: &str| {
        std::process::Command::new("chflags")
            .arg(flag)
            .arg(&trash)
            .status()
            .is_ok_and(|status| status.success())
    };
    if !chflags("uchg") {
        return; // No user-settable immutable flag (Linux).
    }

    let clean = ContentCache::open(dir.path().to_owned(), ContentCacheOptions::default());
    let clean_entry = clean.as_ref().ok().map(|cache| cache.entry(&key("a", 1)));
    drop(clean);
    let crashed = ContentCache::open(dir.path().to_owned(), ContentCacheOptions::default());
    let crashed_files = crashed.as_ref().ok().map(|_| a.exists());
    drop(crashed);

    chflags("nouchg");
    assert_eq!(clean_entry, Some(Some((State::Ready, 0, false))));
    assert_eq!(crashed_files, Some(false));
}

/// A trash that held anything gets the download one more try, even if an
/// entry stays: its tree may have freed space before the entry that stays.
#[tokio::test]
async fn test_a_full_disk_retries_for_any_trash() {
    if jj_daemon_api::endpoint::euid() == 0 {
        return; // root removes files from read-only directories.
    }
    let dir = tempfile::tempdir().unwrap();
    let trash = dir.path().join("trash");
    let cache = open(dir.path());
    until("the start emptied the trash", || {
        cache.trash_emptied_at_start()
    })
    .await;
    fs::create_dir_all(trash.join("old")).unwrap();
    fs::write(trash.join("old/x"), b"x").unwrap();
    fs::set_permissions(trash.join("old"), fs::Permissions::from_mode(0o500)).unwrap();

    let evicted = cache.evict_for_full_disk(None);

    fs::set_permissions(trash.join("old"), fs::Permissions::from_mode(0o700)).unwrap();
    assert_eq!(evicted, (0, true));
}

/// A full disk that waits for the start's thread, which removes the trash
/// meanwhile, tries again: the space came back while it waited.
#[tokio::test]
async fn test_a_full_disk_that_waits_for_the_start_thread_retries() {
    let dir = tempfile::tempdir().unwrap();
    let trash = dir.path().join("trash");
    let cache = open(dir.path());
    until("the start emptied the trash", || {
        cache.trash_emptied_at_start()
    })
    .await;
    fs::create_dir_all(trash.join("old")).unwrap();
    fs::write(trash.join("old/x"), b"x").unwrap();
    // Stands in for the start's thread, still removing the trash.
    let held = cache.emptying_trash.clone();
    let (locked_tx, locked_rx) = std::sync::mpsc::channel();
    let start_thread = std::thread::spawn({
        let trash = trash.clone();
        move || {
            let _emptying = held.lock().unwrap();
            locked_tx.send(()).unwrap();
            std::thread::sleep(Duration::from_millis(200));
            fs::remove_dir_all(trash.join("old")).unwrap();
        }
    });
    locked_rx.recv().unwrap();

    let evicted = cache.evict_for_full_disk(None);

    start_thread.join().unwrap();
    assert_eq!(evicted, (0, true));
}

/// A `trash` that is a symlink the start can't replace (here: immutable) is
/// never used: the files of a start without the mark are deleted in place,
/// and a full disk doesn't empty what the link points to.
#[tokio::test]
async fn test_a_symlink_trash_that_stays_is_not_used() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("cache");
    // Let the first start empty `trash/` before it becomes a symlink, so its
    // thread cannot delete `canary` through it.
    let a = fetch(&open_settled(&root).await, &key("a", 1), b"x")
        .await
        .path
        .clone();
    let elsewhere = dir.path().join("elsewhere");
    fs::create_dir(&elsewhere).unwrap();
    fs::write(elsewhere.join("canary"), b"x").unwrap();
    let trash = root.join("trash");
    fs::remove_dir(&trash).unwrap();
    std::os::unix::fs::symlink(&elsewhere, &trash).unwrap();
    let chflags = |flag: &str| {
        std::process::Command::new("chflags")
            .args(["-h", flag])
            .arg(&trash)
            .status()
            .is_ok_and(|status| status.success())
    };
    if !chflags("uchg") {
        return; // No user-settable immutable flag (Linux).
    }

    let cache = ContentCache::open(root.clone(), ContentCacheOptions::default());
    let evicted = cache
        .as_ref()
        .ok()
        .map(|cache| cache.evict_for_full_disk(None));
    drop(cache);

    chflags("nouchg");
    assert_eq!(evicted, Some((0, false)));
    assert!(!a.exists());
    assert_eq!(names(&elsewhere), ["canary"]);
}
