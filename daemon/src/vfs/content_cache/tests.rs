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
