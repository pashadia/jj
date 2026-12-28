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

//! jj-daemon's content cache: whole files, downloaded once and verified
//! against their ids, kept on local disk. `ReadFile` serves any range of a
//! file from here ([`super::objects`]).
//!
//! The cache directory holds:
//!
//! * `lock`: locked while a jj-daemon uses the directory.
//! * `clean`: written at a clean stop, after every file published in that
//!   session was synced. Files are renamed into place without a sync, so at
//!   a start without the mark `files/` is dropped.
//! * `files/<namespace>/<xx>/<file id in hex>-<size>`: cached files. `<xx>`
//!   is the id's first byte.
//! * `tmp/`: downloads in progress, and transient files. Emptied at every
//!   start.
//! * `trash/`: `files/` trees that a start dropped, which a thread removes
//!   in the background: a start doesn't wait for them. Emptied at every
//!   start.
//!
//! An entry is `Downloading` (owned by its download; requests join it),
//! `Ready` (a file exists; requests pin it while they read it) or
//! `Leaving` (being removed: nobody joins it, and a request that finds it
//! waits until it is gone, then starts over). Rules:
//!
//! * Every state change is under the one mutex. No file-system call is.
//! * Exactly one owner moves an entry to `Leaving` and cleans it up: the
//!   download for `Downloading`; whoever makes the `Ready -> Leaving` change
//!   for `Ready`. Until its owner is done, a `Leaving` entry keeps its place
//!   in the map.
//! * A pin counts a request from its lookup to the end of its reply.
//! * A download resolves its waiters exactly once: ready, or an error.
//! * A request acts on an entry only if the map still holds that entry.
//! * After [`ContentCache::close`], nothing is published and no download
//!   starts.
//!
//! A file downloaded in this session is trusted: a jj-server file was
//! checked against its id as it came in, and a Git file comes from the local
//! repository. A file found at the start is checked against its id once, at
//! its first read, and downloaded again if it doesn't match. Published files
//! are read-only.
//!
//! A verified file that is not cached (with `--no-content-cache`, or when
//! the rename into `files/` fails) is *transient*: it stays in `tmp/`, is
//! served like a cached file, and is deleted after its last reader, except
//! the [`KEPT_TRANSIENTS`] newest ones, which stay until newer ones replace
//! them or the cache closes. jjfsd reads a file in many requests with no pin
//! between them, and several readers may take turns: without them, each
//! request would download the whole file again.
//!
//! The cached files stay within a byte budget. To publish a file, its
//! download removes the least recently used cached files that no request
//! pins, then reserves the file's bytes until its rename ends. A file that
//! cannot fit is transient. A start removes files over the budget.
//!
//! A download that finds the disk full removes cached files that no request
//! pins, least recently used first, and starts over once. A download whose
//! size is known removes them before its first byte, if the disk has less
//! free space than the file needs.

use std::collections::HashSet;
use std::collections::VecDeque;
use std::fs;
use std::io;
use std::num::NonZeroUsize;
use std::os::unix::fs::DirBuilderExt as _;
use std::os::unix::fs::MetadataExt as _;
use std::os::unix::fs::OpenOptionsExt as _;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use clru::CLruCache;
use jj_lib::backend::FileId;
use jj_lib::object_id::ObjectId as _;
use tokio::sync::Notify;
use tokio::sync::watch;
use tonic::Status;

/// How long a download may wait for each chunk from the backend before it
/// fails.
const STALL_TIMEOUT: Duration = Duration::from_secs(60);

/// How long a jj-server download may wait for the call to answer before it
/// fails, and how long its entry then waits for the call to end. Readers
/// get no empty chunks meanwhile, and jjfsd gives a read 10 s.
const SETUP_STALL_TIMEOUT: Duration = Duration::from_secs(10);

/// How often a request that waits for a download sends an empty chunk, if
/// the download made progress since the last one. jjfsd gives each message
/// 10 s, so a download whose bytes come less than 10 s apart must be
/// answered within well under 10 s of each: at most one tick late.
pub(crate) const TICK: Duration = Duration::from_millis(250);

/// The most a jj-server download whose size is unknown may write: it is
/// checked against its id only at the end.
const MAX_UNKNOWN_SIZE: u64 = 16 << 30;

/// How many of the newest transient files stay after their last reader.
const KEPT_TRANSIENTS: usize = 4;

/// How jj-daemon caches file content.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ContentCacheOptions {
    /// Whether downloaded files are kept for later reads and across
    /// restarts. Without it every file is transient: downloaded for one
    /// read, and kept only while it is one of the few newest such files.
    pub persistent: bool,
    /// Files on the Git backend of at least this size go through the cache;
    /// smaller ones are read from the store for each request. `None`: none
    /// do. jj-server files always go through the cache.
    pub min_local_bytes: Option<u64>,
    /// How many bytes the cached files may take together.
    pub max_bytes: u64,
}

impl ContentCacheOptions {
    /// The default `min_local_bytes`: 128 KiB.
    pub const DEFAULT_MIN_LOCAL_BYTES: u64 = 128 << 10;
    /// The default `max_bytes`: 10 GiB.
    pub const DEFAULT_MAX_BYTES: u64 = 10 << 30;
}

impl Default for ContentCacheOptions {
    fn default() -> Self {
        Self {
            persistent: true,
            min_local_bytes: Some(Self::DEFAULT_MIN_LOCAL_BYTES),
            max_bytes: Self::DEFAULT_MAX_BYTES,
        }
    }
}

/// A file in the cache: the backing repository's namespace (see
/// [`namespace`]) and the file's id.
pub(crate) type Key = (String, FileId);

/// The namespace of a backing repository named `name`: a hex SHA-1, so that
/// it can name a directory.
pub(crate) fn namespace(name: &str) -> String {
    gix::objs::compute_hash(
        gix::hash::Kind::Sha1,
        gix::objs::Kind::Blob,
        name.as_bytes(),
    )
    .expect("hashing a short string")
    .to_hex()
    .to_string()
}

/// The state of an entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum State {
    Downloading,
    Ready,
    Leaving,
}

/// How a download ended: the file and its size, or the error.
type Outcome = Result<(PathBuf, u64), Status>;

/// The part of an entry that lives outside the mutex: its identity, and how
/// it signals.
struct Shared {
    /// Set once, when the download ends.
    outcome: watch::Sender<Option<Outcome>>,
    /// Set when the entry leaves the map.
    gone: watch::Sender<bool>,
    /// Wakes the download: its last pin dropped, or the cache closes.
    wake: Notify,
    /// The bytes downloaded, or checked against the id, so far.
    progress: AtomicU64,
    /// Set when the check of a `Ready` entry's file found at the start ends.
    checked: watch::Sender<bool>,
}

impl Shared {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            outcome: watch::Sender::new(None),
            gone: watch::Sender::new(false),
            wake: Notify::new(),
            progress: AtomicU64::new(0),
            checked: watch::Sender::new(false),
        })
    }

    /// Waits for the download's outcome.
    async fn outcome(&self) -> Outcome {
        self.outcome
            .subscribe()
            .wait_for(Option::is_some)
            .await
            .expect("the sender lives in `self`")
            .clone()
            .expect("waited for an outcome")
    }

    /// Waits until the entry has left the map.
    async fn gone(&self) {
        self.gone
            .subscribe()
            .wait_for(|gone| *gone)
            .await
            .expect("the sender lives in `self`");
    }
}

/// An entry, under the mutex.
struct Slot {
    shared: Arc<Shared>,
    state: State,
    size: Option<u64>,
    pins: usize,
    /// A `Ready` file that is not cached: see the module documentation.
    transient: bool,
    /// The file of a `Ready` entry.
    path: PathBuf,
    /// Whether the file of a `Ready` entry was checked against its id in
    /// this session.
    verified: bool,
    /// Whether a request checks the file of an unverified `Ready` entry:
    /// the others wait for that check.
    checking: bool,
    /// Whether the download stops when no pin is left. A download started
    /// without a known size runs to its end: `StatFile` waits for it with
    /// no empty chunks, so jjfsd may give up, and its retry then finds the
    /// file.
    stop_unpinned: bool,
}

impl Slot {
    /// The bytes this entry counts in `Inner::used`: its size if it has a
    /// cached file, `Ready` or `Leaving`.
    fn cached_bytes(&self) -> u64 {
        if self.transient || self.path.as_os_str().is_empty() {
            0
        } else {
            self.size.unwrap_or(0)
        }
    }
}

/// The removals that make room for a file: each entry's key, signals and
/// file.
type Victims = Vec<(Key, Arc<Shared>, PathBuf)>;

struct Inner {
    /// Least recently used last. It never evicts by itself.
    entries: CLruCache<Key, Slot>,
    /// The bytes of the cached files: see [`Slot::cached_bytes`].
    used: u64,
    /// The bytes of the files being renamed into `files/`.
    reserved: u64,
    closing: bool,
    /// The newest transient entries, oldest first, kept after their last
    /// reader.
    newest_transients: VecDeque<(Key, Arc<Shared>)>,
    /// The files published in this session, which a clean stop syncs.
    published: HashSet<PathBuf>,
}

impl Inner {
    /// The entry of `key`, if it is still the one `shared` belongs to.
    fn slot_mut(&mut self, key: &Key, shared: &Arc<Shared>) -> Option<&mut Slot> {
        self.entries
            .peek_mut(key)
            .filter(|slot| Arc::ptr_eq(&slot.shared, shared))
    }

    fn is_newest_transient(&self, shared: &Arc<Shared>) -> bool {
        self.newest_transients
            .iter()
            .any(|(_, newest)| Arc::ptr_eq(newest, shared))
    }

    /// Makes `key`'s entry `Leaving` if it is still `shared`'s, `Ready` and
    /// read by no request; returns what to remove.
    fn leave_if_unread(
        &mut self,
        key: Key,
        shared: Arc<Shared>,
    ) -> Option<(Key, Arc<Shared>, PathBuf)> {
        let slot = self.slot_mut(&key, &shared)?;
        (slot.state == State::Ready && slot.pins == 0).then(|| {
            slot.state = State::Leaving;
            (key, shared, slot.path.clone())
        })
    }

    /// Whether `size` more bytes fit in `budget`.
    fn fits(&self, size: u64, budget: u64) -> bool {
        self.used + self.reserved + size <= budget
    }

    /// Picks the least recently used cached files that no request pins,
    /// enough for `size` more bytes to fit in `budget`, and makes them
    /// `Leaving`: the caller removes them. `None` if they are not enough.
    fn pick(&mut self, size: u64, budget: u64) -> Option<Victims> {
        if size > budget {
            return None;
        }
        let mut over = (self.used + self.reserved + size).saturating_sub(budget);
        let mut keys = Vec::new();
        for (key, slot) in self.entries.iter().rev() {
            if over == 0 {
                break;
            }
            if slot.state == State::Ready && slot.pins == 0 && !slot.transient {
                over = over.saturating_sub(slot.cached_bytes());
                keys.push(key.clone());
            }
        }
        if over > 0 {
            return None;
        }
        let victims = keys
            .into_iter()
            .map(|key| {
                let slot = self.entries.peek_mut(&key).expect("just found");
                slot.state = State::Leaving;
                (key, slot.shared.clone(), slot.path.clone())
            })
            .collect();
        Some(victims)
    }
}

/// The content cache of one jj-daemon.
pub(crate) struct ContentCache {
    root: PathBuf,
    persistent: bool,
    min_local_bytes: Option<u64>,
    max_bytes: u64,
    stall_timeout: Duration,
    setup_stall_timeout: Duration,
    tick: Duration,
    max_unknown_size: u64,
    next_tmp: AtomicU64,
    inner: Mutex<Inner>,
    /// Set by [`Self::close`]: wakes the requests that wait for a leaving
    /// entry.
    closed: watch::Sender<bool>,
    /// Held while this jj-daemon uses `root`.
    _lock: fs::File,
    /// The temporary directory `root` is in, for a fallback cache: removed
    /// with the cache.
    scratch: Option<tempfile::TempDir>,
    /// Held while `trash/` is emptied; true once the start's thread has
    /// emptied it.
    emptying_trash: Arc<Mutex<bool>>,
    /// Whether `trash/` is a directory the start made sure of.
    has_trash: bool,
    /// Held by [`Self::make_space`] from its look at the free space to the
    /// end of its eviction, so that downloads that start together don't each
    /// remove files for the same shortfall. Taken before `inner`, never
    /// while it is held. Holds the free space read after the last eviction
    /// that removed files but gave no space back (removed files still open
    /// keep their bytes): until the free space grows past it, the next
    /// downloads don't remove files for the same shortfall again.
    making_space: Mutex<Option<u64>>,
    /// The sizes of the downloads of known size that haven't ended, which
    /// [`Self::make_space`] compares with the free space before it takes
    /// `making_space` and `inner`. Each size is added when its `Downloading`
    /// entry is created, under `inner`, and taken back by its [`Download`]
    /// once the entry no longer counts it (see [`Download::release_size`]),
    /// so it is never less than the sizes of the `Downloading` entries. A
    /// panic in [`Download::finish`] leaves its size counted for good.
    in_flight: AtomicU64,
    /// Set for good when a size could not be added to `in_flight` without
    /// overflowing (that size is then not added): `make_space` then always
    /// looks at the entries.
    in_flight_overflowed: AtomicBool,
    /// How many times [`Self::make_space`] went on to look at the entries.
    #[cfg(test)]
    scans: std::sync::atomic::AtomicUsize,
    /// How many bytes the disk holds for the cached files and a download,
    /// for tests of a full disk: see [`Download::test_disk`].
    #[cfg(test)]
    disk_bytes: AtomicU64,
    /// For tests, if not `u64::MAX`: the test disk's free bytes, which
    /// removing files doesn't change, as for removed files still open.
    #[cfg(test)]
    disk_free_kept: AtomicU64,
    /// Whether [`Self::free_bytes`] gives the free bytes of the test's disk
    /// (see `disk_bytes`) rather than of the real one.
    #[cfg(test)]
    disk_reports_free: AtomicBool,
}

/// A file ready to be read, pinned until this is dropped.
pub(crate) struct Ready {
    pin: Pin,
    pub path: PathBuf,
    pub size: u64,
    /// Whether the request found the file ready, rather than waiting for its
    /// download.
    pub hit: bool,
    /// Whether the request waited for a download that was already running.
    pub joined: bool,
}

/// The bytes of a file being renamed into `files/`, counted in
/// `Inner::reserved` until this is dropped.
struct Reservation<'a> {
    cache: &'a ContentCache,
    size: u64,
}

impl Reservation<'_> {
    /// Moves the reserved bytes into `inner.used`, in the critical section
    /// that makes the file cached: a publisher never sees them twice.
    fn into_used(self, inner: &mut Inner) {
        inner.reserved -= self.size;
        inner.used += self.size;
        std::mem::forget(self);
    }
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        self.cache.lock().reserved -= self.size;
    }
}

/// One request's pin on an entry. Dropping it unpins.
struct Pin {
    cache: Arc<ContentCache>,
    key: Key,
    shared: Arc<Shared>,
}

impl Drop for Pin {
    fn drop(&mut self) {
        let leaving = {
            let mut inner = self.cache.lock();
            let newest = inner.is_newest_transient(&self.shared);
            let Some(slot) = inner.slot_mut(&self.key, &self.shared) else {
                return;
            };
            slot.pins -= 1;
            if slot.pins > 0 {
                return;
            }
            match slot.state {
                State::Downloading if slot.stop_unpinned => {
                    self.shared.wake.notify_one();
                    None
                }
                State::Ready if slot.transient && !newest => {
                    slot.state = State::Leaving;
                    Some(slot.path.clone())
                }
                _ => None,
            }
        };
        if let Some(path) = leaving {
            self.cache
                .remove_leaving(self.key.clone(), self.shared.clone(), path);
        }
    }
}

impl ContentCache {
    /// Opens the cache in `root`, creating it if needed: owner-only, and
    /// locked against another jj-daemon. Drops the cached files unless the
    /// last jj-daemon stopped cleanly and `options` keep files, empties
    /// `tmp/`, finds the cached files and removes those over the budget.
    pub(crate) fn open(root: PathBuf, options: ContentCacheOptions) -> io::Result<Self> {
        crate::ledger::create_dir(&root)?;
        let metadata = fs::symlink_metadata(&root)?;
        if !metadata.is_dir() || metadata.uid() != jj_daemon_api::endpoint::euid() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!(
                    "{}: the content cache must be a directory (not a symlink) owned by this user",
                    root.display()
                ),
            ));
        }
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700))?;
        let lock = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(root.join("lock"))?;
        match jj_daemon_api::endpoint::try_lock_with_wait(&lock) {
            Ok(()) => {}
            Err(fs::TryLockError::WouldBlock) => {
                return Err(io::Error::new(
                    io::ErrorKind::ResourceBusy,
                    format!(
                        "Another jj-daemon is using the content cache in {}",
                        root.display()
                    ),
                ));
            }
            Err(fs::TryLockError::Error(err)) => return Err(err),
        }
        let files = root.join("files");
        let clean = root.join("clean");
        let trash = root.join("trash");
        // Without a trash (say, no inodes left, or a symlink in its place
        // that can't be removed), files are deleted in place, as before
        // there was one, and nothing ever goes into or out of `trash`.
        let has_trash = real_dir(&trash).is_ok();
        // Without `persistent`, earlier files are not used either.
        if !clean.try_exists()? || !options.persistent {
            if has_trash {
                drop_files(&files, &trash)?;
            } else {
                remove_dir_all(&files)?;
            }
        }
        let emptying_trash = Arc::new(Mutex::new(false));
        if has_trash {
            empty_trash(trash, emptying_trash.clone());
        }
        // From now on, a jj-daemon that doesn't stop cleanly leaves no mark.
        match fs::remove_file(&clean) {
            Err(err) if err.kind() != io::ErrorKind::NotFound => return Err(err),
            _ => fs::File::open(&root)?.sync_all()?,
        }
        remove_dir_all(&root.join("tmp"))?;
        real_dir(&root.join("tmp"))?;
        real_dir(&files)?;
        let mut entries = walk(&files)?;
        let mut used: u64 = entries.iter().map(|(_, slot)| slot.cached_bytes()).sum();
        while used > options.max_bytes
            && let Some((_, slot)) = entries.pop_back()
        {
            match fs::remove_file(&slot.path) {
                Err(err) if err.kind() != io::ErrorKind::NotFound => {
                    // As at run time: the file stays on disk, and its bytes
                    // stay counted until the next start.
                    eprintln!(
                        "jj-daemon: cannot remove {} from the content cache ({err}); its {} bytes \
                         stay counted until the next start",
                        slot.path.display(),
                        slot.cached_bytes()
                    );
                }
                _ => used -= slot.cached_bytes(),
            }
        }
        Ok(Self {
            root,
            persistent: options.persistent,
            min_local_bytes: options.min_local_bytes,
            max_bytes: options.max_bytes,
            stall_timeout: STALL_TIMEOUT,
            setup_stall_timeout: SETUP_STALL_TIMEOUT,
            tick: TICK,
            max_unknown_size: MAX_UNKNOWN_SIZE,
            next_tmp: AtomicU64::new(0),
            inner: Mutex::new(Inner {
                entries,
                used,
                reserved: 0,
                closing: false,
                newest_transients: VecDeque::new(),
                published: HashSet::new(),
            }),
            closed: watch::Sender::new(false),
            _lock: lock,
            scratch: None,
            emptying_trash,
            has_trash,
            making_space: Mutex::new(None),
            in_flight: AtomicU64::new(0),
            in_flight_overflowed: AtomicBool::new(false),
            #[cfg(test)]
            scans: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            disk_bytes: AtomicU64::new(u64::MAX),
            #[cfg(test)]
            disk_reports_free: AtomicBool::new(false),
            #[cfg(test)]
            disk_free_kept: AtomicU64::new(u64::MAX),
        })
    }

    /// Opens the cache in `root`. If that fails, falls back to a cache that
    /// keeps no files across restarts, in a new private temporary directory, so that
    /// jj-server files can still be read; says so once. `Err` with why only
    /// if neither can be opened.
    pub(crate) fn open_or_fallback(
        root: PathBuf,
        options: ContentCacheOptions,
    ) -> Result<Self, String> {
        let err = match Self::open(root.clone(), options) {
            Ok(cache) => return Ok(cache),
            Err(err) => err,
        };
        let fallback = tempfile::Builder::new()
            .prefix("jj-daemon-content-cache-")
            .tempdir()
            .and_then(|scratch| {
                let options = ContentCacheOptions {
                    persistent: false,
                    ..options
                };
                let mut cache = Self::open(scratch.path().to_owned(), options)?;
                cache.scratch = Some(scratch);
                Ok(cache)
            });
        match fallback {
            Ok(cache) => {
                eprintln!(
                    "jj-daemon: cannot use the content cache in {} ({err}); using a temporary one \
                     in {}, which keeps no files across restarts",
                    root.display(),
                    cache.root.display()
                );
                Ok(cache)
            }
            Err(fallback_err) => {
                let why = format!(
                    "cannot use the content cache in {} ({err}), nor a temporary one \
                     ({fallback_err})",
                    root.display()
                );
                eprintln!("jj-daemon: {why}");
                Err(why)
            }
        }
    }

    /// With other timeouts than [`STALL_TIMEOUT`] and [`TICK`]; the setup
    /// stall timeout is at most `stall_timeout`.
    #[cfg(test)]
    pub(crate) fn with_timeouts(mut self, stall_timeout: Duration, tick: Duration) -> Self {
        self.stall_timeout = stall_timeout;
        self.setup_stall_timeout = SETUP_STALL_TIMEOUT.min(stall_timeout);
        self.tick = tick;
        self
    }

    /// Whether [`Self::close`] ran.
    #[cfg(test)]
    pub(crate) fn is_closed(&self) -> bool {
        *self.closed.borrow()
    }

    /// With another cap than [`MAX_UNKNOWN_SIZE`].
    #[cfg(test)]
    pub(crate) fn with_max_unknown_size(mut self, bytes: u64) -> Self {
        self.max_unknown_size = bytes;
        self
    }

    /// With another timeout than [`SETUP_STALL_TIMEOUT`].
    #[cfg(test)]
    pub(crate) fn with_setup_stall_timeout(mut self, timeout: Duration) -> Self {
        self.setup_stall_timeout = timeout;
        self
    }

    /// Makes the disk full once the cached files and a download's bytes
    /// pass `bytes`.
    #[cfg(test)]
    pub(crate) fn set_disk_bytes(&self, bytes: u64) {
        self.disk_bytes.store(bytes, Ordering::Relaxed);
    }

    /// Makes the free space seen before a download that of the test's disk
    /// (see [`Self::set_disk_bytes`]), not the real disk's.
    #[cfg(test)]
    pub(crate) fn set_disk_reports_free(&self) {
        self.disk_reports_free.store(true, Ordering::Relaxed);
    }

    /// Makes the test's free space stay where it is when files are
    /// removed, as for removed files still open.
    #[cfg(test)]
    pub(crate) fn set_disk_keeps_removed(&self) {
        let disk = self.disk_bytes.load(Ordering::Relaxed);
        let free = disk.saturating_sub(self.lock().used);
        self.disk_free_kept.store(free, Ordering::Relaxed);
    }

    /// Gives the test disk `bytes` more free space, as when files still open
    /// are closed: see [`Self::set_disk_keeps_removed`].
    #[cfg(test)]
    pub(crate) fn add_disk_free(&self, bytes: u64) {
        self.disk_free_kept.fetch_add(bytes, Ordering::Relaxed);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().expect("content cache lock")
    }

    /// How often a request that waits for a download sends an empty chunk.
    pub(crate) fn tick(&self) -> Duration {
        self.tick
    }

    /// The progress of `key`'s entry: bytes downloaded or checked. A
    /// request sends an empty chunk only if this grew.
    pub(crate) fn progress(&self, key: &Key) -> u64 {
        self.lock()
            .entries
            .get(key)
            .map_or(0, |slot| slot.shared.progress.load(Ordering::Relaxed))
    }

    /// Whether a file of `size` bytes on the Git backend goes through the
    /// cache.
    pub(crate) fn caches_local(&self, size: u64) -> bool {
        self.min_local_bytes.is_some_and(|min| size >= min)
    }

    /// The size of `key`'s file, if the cache has or is downloading it with
    /// a known size.
    pub(crate) fn size_of(&self, key: &Key) -> Option<u64> {
        self.lock()
            .entries
            .peek(key)
            .filter(|slot| slot.state != State::Leaving)
            .and_then(|slot| slot.size)
    }

    /// The state, pins and transience of `key`'s entry.
    #[cfg(test)]
    pub(crate) fn entry(&self, key: &Key) -> Option<(State, usize, bool)> {
        self.lock()
            .entries
            .peek(key)
            .map(|slot| (slot.state, slot.pins, slot.transient))
    }

    /// The bytes of the published files.
    #[cfg(test)]
    pub(crate) fn used_bytes(&self) -> u64 {
        self.lock().used
    }

    /// Whether the start's thread has emptied `trash/`.
    #[cfg(test)]
    pub(crate) fn trash_emptied_at_start(&self) -> bool {
        *self.emptying_trash.lock().expect("trash lock")
    }

    /// The cache's directory.
    #[cfg(test)]
    pub(crate) fn root(&self) -> &Path {
        &self.root
    }

    /// Where `key`'s file of `size` bytes is cached.
    fn file_path(&self, key: &Key, size: u64) -> PathBuf {
        let (namespace, id) = key;
        let hex = id.hex();
        self.root
            .join("files")
            .join(namespace)
            .join(&hex[..2])
            .join(format!("{hex}-{size}"))
    }

    /// The message of the `UNAVAILABLE` from [`Self::ensure`] when the check
    /// of a cached file could not open it: the file stays, unchecked, for a
    /// later request to check.
    pub(crate) const UNCHECKED: &str = "cannot open a file of the content cache to check it";

    /// A verified local file of `key`, pinned. If the cache has none, a
    /// download starts with `start`, which must call [`Download::finish`];
    /// `known_size` is the file's size, if known. Waits for the download, if
    /// one runs; dropping the future unpins.
    pub(crate) async fn ensure(
        self: &Arc<Self>,
        key: &Key,
        known_size: Option<u64>,
        start: impl Fn(Download),
    ) -> Result<Ready, Status> {
        enum Step {
            Hit(Pin, PathBuf, u64),
            /// The entry is ready but unverified: wait for its check, which
            /// this request starts if it holds the file and size.
            Check(Pin, Option<(PathBuf, u64)>),
            Join(Pin),
            Start(Pin, Download),
            /// The entry is leaving.
            WaitGone(Arc<Shared>),
        }
        loop {
            let step = {
                let mut inner = self.lock();
                let closing = inner.closing;
                // A lookup makes the entry the most recently used.
                match inner.entries.get_mut(key) {
                    Some(slot) if slot.state == State::Leaving => {
                        if closing {
                            return Err(Status::unavailable("jj-daemon is stopping"));
                        }
                        // A download that failed (for example, its jj-server
                        // call stalled) fails this request too, at once:
                        // its call may run for one more setup stall
                        // timeout, past jjfsd's deadline. Only one that
                        // stopped for want of readers is waited for.
                        if let Some(Err(status)) = &*slot.shared.outcome.borrow()
                            && status.code() != tonic::Code::Cancelled
                        {
                            return Err(status.clone());
                        }
                        Step::WaitGone(slot.shared.clone())
                    }
                    Some(slot) => {
                        slot.pins += 1;
                        let pin = self.pin(key, &slot.shared);
                        match (slot.state, slot.size) {
                            (State::Ready, Some(size)) if slot.verified => {
                                Step::Hit(pin, slot.path.clone(), size)
                            }
                            (State::Ready, Some(size)) => {
                                let start = (!slot.checking).then(|| {
                                    slot.checking = true;
                                    slot.shared.checked.send_replace(false);
                                    (slot.path.clone(), size)
                                });
                                Step::Check(pin, start)
                            }
                            _ => Step::Join(pin),
                        }
                    }
                    None if closing => {
                        return Err(Status::unavailable("jj-daemon is stopping"));
                    }
                    None => {
                        let shared = Shared::new();
                        inner.entries.put(
                            key.clone(),
                            Slot {
                                shared: shared.clone(),
                                state: State::Downloading,
                                size: known_size,
                                pins: 1,
                                transient: false,
                                path: PathBuf::new(),
                                verified: false,
                                checking: false,
                                stop_unpinned: known_size.is_some(),
                            },
                        );
                        let download = Download {
                            cache: self.clone(),
                            key: key.clone(),
                            shared: shared.clone(),
                            size: known_size,
                            counted: known_size.filter(|&size| self.count_in_flight(size)),
                            tmp: None,
                            left: AtomicBool::new(false),
                            evicted: false,
                            finished: false,
                        };
                        Step::Start(self.pin(key, &shared), download)
                    }
                }
            };
            let joined = matches!(step, Step::Join(_));
            let pin = match step {
                Step::Check(pin, start) => {
                    if let Some((path, size)) = start {
                        self.start_check(&pin, path, size);
                    }
                    let mut closed = self.closed.subscribe();
                    let mut checked = pin.shared.checked.subscribe();
                    tokio::select! {
                        _ = checked.wait_for(|checked| *checked) => {}
                        _ = closed.wait_for(|closed| *closed) => {
                            return Err(Status::unavailable("jj-daemon is stopping"));
                        }
                    }
                    // Verified, or gone: the next turn finds out which. Else
                    // the check could not open the file.
                    let unchecked = self.lock().slot_mut(key, &pin.shared).is_some_and(|slot| {
                        slot.state == State::Ready && !slot.verified && !slot.checking
                    });
                    if unchecked {
                        return Err(Status::unavailable(Self::UNCHECKED));
                    }
                    continue;
                }
                Step::Hit(pin, path, size) => {
                    return Ok(Ready {
                        pin,
                        path,
                        size,
                        hit: true,
                        joined: false,
                    });
                }
                Step::WaitGone(shared) => {
                    let mut closed = self.closed.subscribe();
                    tokio::select! {
                        () = shared.gone() => {}
                        _ = closed.wait_for(|closed| *closed) => {}
                    }
                    continue;
                }
                Step::Join(pin) => pin,
                Step::Start(pin, download) => {
                    start(download);
                    pin
                }
            };
            let (path, size) = pin.shared.outcome().await?;
            return Ok(Ready {
                pin,
                path,
                size,
                hit: false,
                joined,
            });
        }
    }

    /// Makes room for a cached file of `size` bytes and reserves it: removes
    /// the least recently used files that no request pins, if that is
    /// enough. `None` if the file cannot fit or nothing is cached; an error
    /// if the cache closes.
    fn make_room(&self, size: u64) -> Result<Option<Reservation<'_>>, Status> {
        let victims = {
            let mut inner = self.lock();
            if inner.closing {
                return Err(Status::unavailable("jj-daemon is stopping"));
            }
            if !self.persistent {
                return Ok(None);
            }
            inner.pick(size, self.max_bytes)
        };
        let Some(victims) = victims else {
            return Ok(None);
        };
        for (key, shared, path) in victims {
            self.delete_and_remove(&key, &shared, &path);
        }
        let mut inner = self.lock();
        if !inner.fits(size, self.max_bytes) {
            return Ok(None);
        }
        inner.reserved += size;
        Ok(Some(Reservation { cache: self, size }))
    }

    /// Removes cached files that no request pins, least recently used first,
    /// for a download that found the disk full: until `bytes` are freed, or
    /// every one if `None`. Returns the bytes of the files deleted: one that
    /// stays on disk stays counted, and one already gone frees nothing.
    /// Then empties `trash/`, or waits for the start's thread to: returns
    /// whether it held anything too. After [`Self::close`], removes nothing.
    /// Blocks.
    fn evict_for_full_disk(&self, bytes: Option<u64>) -> (u64, bool) {
        let why = "the disk is full";
        let freed = self.evict(bytes, why);
        let trash = self.root.join("trash");
        // A trash that held anything may have freed space, whoever removed
        // it, even if some of it stays: worth one more try.
        let trashed = self.has_trash
            && fs::read_dir(&trash).is_ok_and(|mut entries| entries.next().is_some());
        if trashed {
            let _emptying = self.emptying_trash.lock().expect("trash lock");
            let removed = empty_trash_now(&trash);
            if removed > 0 {
                eprintln!(
                    "jj-daemon: {why}; removed {removed} entries from the content cache's trash"
                );
            }
        }
        (freed, trashed)
    }

    /// Removes cached files as [`Self::evict_for_full_disk`] does, logging
    /// `why`, but leaves `trash/` alone. Returns the bytes of the files
    /// deleted. Blocks.
    fn evict(&self, bytes: Option<u64>, why: &str) -> u64 {
        let victims: Vec<_> = {
            let mut inner = self.lock();
            if inner.closing {
                return 0;
            }
            let mut picked = 0;
            let mut keys = Vec::new();
            for (key, slot) in inner.entries.iter().rev() {
                if bytes.is_some_and(|bytes| picked >= bytes) {
                    break;
                }
                if slot.state == State::Ready && slot.pins == 0 && !slot.transient {
                    picked += slot.cached_bytes();
                    keys.push(key.clone());
                }
            }
            keys.into_iter()
                .map(|key| {
                    let slot = inner.entries.peek_mut(&key).expect("just found");
                    slot.state = State::Leaving;
                    let bytes = slot.cached_bytes();
                    (key, slot.shared.clone(), slot.path.clone(), bytes)
                })
                .collect()
        };
        let (mut files, mut freed) = (0, 0);
        for (key, shared, path, bytes) in victims {
            if self.delete_and_remove(&key, &shared, &path) {
                files += 1;
                freed += bytes;
            }
        }
        if files > 0 {
            eprintln!(
                "jj-daemon: {why}; removed {files} files ({freed} bytes) from the content cache"
            );
        }
        freed
    }

    /// Adds a new download's `size` to `in_flight`; false if that would
    /// overflow, which turns off the shortcut of [`Self::make_space`].
    fn count_in_flight(&self, size: u64) -> bool {
        let added = self
            .in_flight
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                n.checked_add(size)
            })
            .is_ok();
        if !added {
            self.in_flight_overflowed.store(true, Ordering::Relaxed);
        }
        added
    }

    /// The bytes free for this user on the disk of `tmp/`. Blocks.
    fn free_bytes(&self) -> io::Result<u64> {
        #[cfg(test)]
        if self.disk_reports_free.load(Ordering::Relaxed) {
            let disk = self.disk_bytes.load(Ordering::Relaxed);
            let kept = self.disk_free_kept.load(Ordering::Relaxed);
            if kept != u64::MAX {
                return Ok(kept);
            }
            return Ok(disk.saturating_sub(self.lock().used));
        }
        let stat = rustix::fs::statvfs(self.root.join("tmp"))?;
        Ok(stat.f_bavail.saturating_mul(stat.f_frsize))
    }

    /// Before a download of `size` bytes: if the disk has less free space,
    /// removes cached files as for a full disk (see
    /// [`Self::evict_for_full_disk`]), enough for the difference, so that the
    /// download doesn't fail near its end and start over. The free space
    /// also counts out what the other downloads of known size have yet to
    /// write (their size less their progress), which the disk doesn't show
    /// yet; if the cached files can't cover that too, it removes enough for
    /// this download alone. Removes nothing if the free space can't be read,
    /// or if removing every file it could wouldn't be enough even for this
    /// download: the size may be a listing's, not checked against the
    /// content, and a file that can't fit anyway shouldn't empty the cache.
    /// A full disk is then found by the download's writes, as for a file
    /// whose size is unknown. One download at a time does this, so that the
    /// next sees the space the previous one made. If removing files gave no
    /// space back (they are still open), the next downloads remove nothing
    /// until the free space grows. Leaves `trash/` alone: emptying it, or
    /// waiting for the start's thread to, can take seconds, and every other
    /// download of known size would wait for it here; the full-disk retry
    /// still empties it. Blocks.
    ///
    /// If the free space covers this download and the full sizes of all the
    /// downloads in flight (this one included, as it may have ended since),
    /// none of the above would remove anything: it returns at once, without
    /// waiting for `making_space` or taking `inner`. If `making_space` is
    /// free and holds less than the free space, it clears it first, as the
    /// look at the entries would. The free space is read before the sizes,
    /// as before the look at the entries: a download that ends in between
    /// no longer counts, and what it wrote after the read is in neither
    /// number (the full-disk retry covers that); one that starts later is
    /// seen by neither.
    fn make_space(&self, key: &Key, size: u64) {
        let Ok(free) = self.free_bytes() else {
            return;
        };
        let in_flight = self.in_flight.load(Ordering::Relaxed);
        if !self.in_flight_overflowed.load(Ordering::Relaxed)
            && size
                .checked_add(in_flight)
                .is_some_and(|needed| free >= needed)
        {
            if let Ok(mut stuck_at) = self.making_space.try_lock()
                && stuck_at.is_some_and(|stuck| free > stuck)
            {
                *stuck_at = None;
            }
            return;
        }
        #[cfg(test)]
        self.scans.fetch_add(1, Ordering::Relaxed);
        let mut stuck_at = self.making_space.lock().expect("making space lock");
        let Ok(free) = self.free_bytes() else {
            return;
        };
        if stuck_at.is_some_and(|stuck| free <= stuck) {
            return;
        }
        *stuck_at = None;
        let (mut evictable, mut others) = (0u64, 0u64);
        for (other, slot) in &self.lock().entries {
            if slot.state == State::Ready && slot.pins == 0 && !slot.transient {
                evictable += slot.cached_bytes();
            } else if slot.state == State::Downloading && other != key {
                let written = slot.shared.progress.load(Ordering::Relaxed);
                others = others.saturating_add(slot.size.unwrap_or(0).saturating_sub(written));
            }
        }
        let with_others = size.saturating_add(others).saturating_sub(free);
        let short = if with_others <= evictable {
            with_others
        } else {
            size.saturating_sub(free)
        };
        if short > 0 && short <= evictable {
            let freed = self.evict(
                Some(short),
                &format!("not enough free space for a download of {size} bytes"),
            );
            if freed > 0
                && let Ok(after) = self.free_bytes()
                && after <= free
            {
                *stuck_at = Some(after);
            }
        }
    }

    fn pin(self: &Arc<Self>, key: &Key, shared: &Arc<Shared>) -> Pin {
        Pin {
            cache: self.clone(),
            key: key.clone(),
            shared: shared.clone(),
        }
    }

    /// Checks the file at `path`, of `pin`'s entry, against its id, on the
    /// blocking pool, whether or not the request still waits. Marks the
    /// entry verified if it matches and is still `Ready`; removes the file
    /// and the entry if it doesn't match. Then wakes the requests that wait.
    fn start_check(self: &Arc<Self>, pin: &Pin, path: PathBuf, size: u64) {
        let cache = self.clone();
        let (key, shared) = (pin.key.clone(), pin.shared.clone());
        tokio::task::spawn_blocking(move || {
            let closed = || *cache.closed.borrow();
            let matches = file_matches(&path, &key.1, size, &shared.progress, &closed);
            let leaving = {
                let mut inner = cache.lock();
                let leaving = match inner.slot_mut(&key, &shared) {
                    Some(slot) if slot.state == State::Ready => {
                        slot.checking = false;
                        if let Err(err) = &matches
                            && !matches!(
                                err.kind(),
                                io::ErrorKind::NotFound | io::ErrorKind::InvalidData
                            )
                        {
                            // Stopped at close, or an error that says nothing
                            // about the file (out of descriptors, say): left
                            // unchecked.
                            if err.kind() != io::ErrorKind::Interrupted {
                                eprintln!(
                                    "jj-daemon: cannot check {} of the content cache ({err})",
                                    path.display()
                                );
                            }
                            false
                        } else if matches.as_ref().is_ok_and(|matches| *matches) {
                            slot.verified = true;
                            false
                        } else {
                            slot.state = State::Leaving;
                            true
                        }
                    }
                    // Invalidated meanwhile.
                    _ => false,
                };
                // Under the lock that cleared `checking`: a request that
                // starts the next check takes the lock after this, so its
                // `send_replace(false)` can't be overwritten by this `true`.
                shared.checked.send_replace(true);
                leaving
            };
            if leaving {
                let why = matches.map_or_else(|err| err.to_string(), |_| "wrong content".into());
                eprintln!(
                    "jj-daemon: {} of the content cache doesn't match its id ({why}); downloading \
                     it again",
                    path.display()
                );
                cache.delete_and_remove(&key, &shared, &path);
            }
        });
    }

    /// Removes the file of `ready`, which could not be read, if it is still
    /// the entry's file. Of several requests that find the same file broken,
    /// one removes it.
    pub(crate) fn invalidate(self: &Arc<Self>, ready: &Ready) {
        self.invalidate_pin(&ready.pin);
    }

    fn invalidate_pin(self: &Arc<Self>, pin: &Pin) {
        let Pin { key, shared, .. } = pin;
        let path = {
            let mut inner = self.lock();
            let path = match inner.slot_mut(key, shared) {
                Some(slot) if slot.state == State::Ready => {
                    slot.state = State::Leaving;
                    slot.path.clone()
                }
                _ => return,
            };
            // It no longer counts as one of the newest transient files.
            inner
                .newest_transients
                .retain(|(_, newest)| !Arc::ptr_eq(newest, shared));
            path
        };
        self.remove_leaving(key.clone(), shared.clone(), path);
    }

    /// Deletes `path`, the file of `key`'s leaving entry, then removes the
    /// entry: on the blocking pool if on a runtime, so that no async worker
    /// waits for the file system.
    fn remove_leaving(self: &Arc<Self>, key: Key, shared: Arc<Shared>, path: PathBuf) {
        let cache = self.clone();
        let remove = move || {
            cache.delete_and_remove(&key, &shared, &path);
        };
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => drop(runtime.spawn_blocking(remove)),
            Err(_) => remove(),
        }
    }

    /// Deletes `path`, the file of `key`'s leaving entry, then removes the
    /// entry. A file that stays on disk keeps its bytes in the budget until
    /// the next start. Returns whether this call deleted the file.
    fn delete_and_remove(&self, key: &Key, shared: &Arc<Shared>, path: &Path) -> bool {
        let deleted = fs::remove_file(path);
        if let Err(err) = &deleted
            && err.kind() != io::ErrorKind::NotFound
        {
            let mut inner = self.lock();
            if let Some(slot) = inner.slot_mut(key, shared) {
                let bytes = slot.cached_bytes();
                // `remove` subtracts them.
                inner.used += bytes;
                eprintln!(
                    "jj-daemon: cannot remove {} from the content cache ({err}); its {bytes} \
                     bytes stay counted until the next start",
                    path.display()
                );
            }
        }
        self.remove(key, shared);
        deleted.is_ok()
    }

    /// Removes the leaving entry of `key`, if it is still `shared`'s, and
    /// tells everyone who waits on it.
    fn remove(&self, key: &Key, shared: &Arc<Shared>) {
        {
            let mut inner = self.lock();
            if inner.slot_mut(key, shared).is_some() {
                let slot = inner.entries.pop(key).expect("just found");
                inner.used -= slot.cached_bytes();
                inner.published.remove(&slot.path);
            }
            inner
                .newest_transients
                .retain(|(_, newest)| !Arc::ptr_eq(newest, shared));
        }
        shared.gone.send_replace(true);
    }

    /// Stops publishing, and stops every download: their waiters get an
    /// error, as do the requests that wait for a leaving entry, so that
    /// their requests end.
    /// The newest transient files go too, if no request reads them (else
    /// with their last reader).
    pub(crate) fn close(self: &Arc<Self>) {
        let newest: Vec<_> = {
            let mut inner = self.lock();
            inner.closing = true;
            for (_, slot) in &inner.entries {
                if slot.state == State::Downloading {
                    slot.shared.wake.notify_one();
                }
            }
            std::mem::take(&mut inner.newest_transients)
                .into_iter()
                .filter_map(|(key, shared)| inner.leave_if_unread(key, shared))
                .collect()
        };
        self.closed.send_replace(true);
        for (key, shared, path) in newest {
            self.remove_leaving(key, shared, path);
        }
    }

    /// After [`Self::close`]: waits at most `drain` for the downloads that
    /// may still publish to end, then syncs the files published in this
    /// session and writes the `clean` mark, so that the next start keeps the
    /// cache. If the wait runs out or a sync fails, writes no mark. A
    /// download that left (its entry is `Leaving`) never publishes, so it
    /// isn't waited for, even if its jj-server call still runs; nor is the
    /// removal of a file, which the next start checks or drops anyway.
    pub(crate) async fn finish(&self, drain: Duration) {
        let deadline = tokio::time::Instant::now() + drain;
        loop {
            let busy = self
                .lock()
                .entries
                .iter()
                .any(|(_, slot)| slot.state == State::Downloading);
            if !busy {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                eprintln!(
                    "jj-daemon: downloads into the content cache did not end within {} s; the \
                     next start drops the cache",
                    drain.as_secs_f64()
                );
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let published: Vec<PathBuf> = {
            let inner = self.lock();
            inner
                .entries
                .iter()
                .filter(|(_, slot)| {
                    slot.state == State::Ready
                        && !slot.transient
                        && inner.published.contains(&slot.path)
                })
                .map(|(_, slot)| slot.path.clone())
                .collect()
        };
        let root = self.root.clone();
        let marked = tokio::task::spawn_blocking(move || {
            for path in published {
                match fs::File::open(path) {
                    Ok(file) => file.sync_data()?,
                    // Removed since the listing (invalidated): nothing to sync.
                    Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                    Err(err) => return Err(err),
                }
            }
            let clean = root.join("clean");
            let marked = fs::File::create(&clean)
                .and_then(|mark| mark.sync_all())
                .and_then(|()| fs::File::open(&root)?.sync_all());
            if marked.is_err() {
                fs::remove_file(&clean).ok();
            }
            marked
        })
        .await
        .unwrap_or_else(|err| Err(io::Error::other(err)));
        if let Err(err) = marked {
            eprintln!(
                "jj-daemon: cannot mark the content cache in {} clean ({err}); the next start \
                 drops it",
                self.root.display()
            );
        }
    }
}

/// The download of one entry, which owns it until [`Self::finish`]. Dropped
/// without it, it fails its waiters and removes the entry.
pub(crate) struct Download {
    cache: Arc<ContentCache>,
    key: Key,
    shared: Arc<Shared>,
    size: Option<u64>,
    /// The size this download added to [`ContentCache::in_flight`], until
    /// [`Self::release_size`] takes it back.
    counted: Option<u64>,
    /// The temporary file, once created, until the entry takes it.
    tmp: Option<PathBuf>,
    /// Whether the entry is `Leaving` and its waiters were told. Atomic, as
    /// [`Self::stopping`] sets it through a shared reference.
    left: AtomicBool,
    /// Whether the download removed cached files for a full disk.
    evicted: bool,
    finished: bool,
}

impl Download {
    /// The file's size, if known before the download.
    pub(crate) fn size(&self) -> Option<u64> {
        self.size
    }

    /// Forgets the size known before the download, for one more try without
    /// it: the size was wrong.
    pub(crate) fn forget_size(&mut self) {
        self.size = None;
        if let Some(slot) = self.cache.lock().slot_mut(&self.key, &self.shared) {
            slot.size = None;
        }
        self.release_size();
    }

    /// Takes the size this download counted back from
    /// [`ContentCache::in_flight`], once its entry no longer counts it.
    fn release_size(&mut self) {
        if let Some(size) = self.counted.take() {
            self.cache.in_flight.fetch_sub(size, Ordering::Relaxed);
        }
    }

    /// How long the download may wait for each chunk from the backend.
    pub(crate) fn stall_timeout(&self) -> Duration {
        self.cache.stall_timeout
    }

    /// The most bytes the download may write: its size if known, else a
    /// cap.
    pub(crate) fn max_size(&self) -> u64 {
        self.size.unwrap_or(self.cache.max_unknown_size)
    }

    /// How long a jj-server download may wait for the call to answer.
    pub(crate) fn setup_stall_timeout(&self) -> Duration {
        self.cache.setup_stall_timeout
    }

    /// Checks the downloaded file, of `size` bytes, against its id (on the
    /// blocking pool): for a download whose size was unknown, which the
    /// backend didn't check.
    pub(crate) fn check_file(&self, size: u64) -> Result<(), Status> {
        let tmp = self
            .tmp
            .as_deref()
            .expect("a finished download wrote a file");
        let closed = || *self.cache.closed.borrow();
        match file_matches(tmp, &self.key.1, size, &self.shared.progress, &closed) {
            Ok(true) => Ok(()),
            Err(err) if err.kind() == io::ErrorKind::Interrupted => {
                Err(Status::unavailable("jj-daemon is stopping"))
            }
            Ok(false) => Err(Status::internal(format!(
                "ReadFile: the {size} bytes jj-server sent don't hash to {}",
                self.key.1.hex()
            ))),
            Err(err) => Err(Status::unavailable(format!(
                "cannot read the content cache's temporary file {}: {err}",
                tmp.display()
            ))),
        }
    }

    /// Counts `bytes` more downloaded.
    pub(crate) fn add_progress(&self, bytes: u64) {
        self.shared.progress.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Creates the temporary file to download into.
    pub(crate) fn create_file(&mut self) -> Result<fs::File, Status> {
        let n = self.cache.next_tmp.fetch_add(1, Ordering::Relaxed);
        let path = self.cache.root.join("tmp").join(n.to_string());
        let file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
            .map_err(|err| write_error(&path, &err))?;
        self.tmp = Some(path);
        Ok(file)
    }

    /// The error for a failed write to the temporary file.
    pub(crate) fn write_error(&self, err: &io::Error) -> Status {
        write_error(self.tmp.as_deref().unwrap_or(Path::new("")), err)
    }

    /// What removes cached files for this download, which found the disk
    /// full (see [`ContentCache::evict_for_full_disk`]), to run on the
    /// blocking pool: enough for the whole file if its size is known, else
    /// every one. Only once per download: later, it removes nothing.
    pub(crate) fn evict_for_full_disk(&mut self) -> impl FnOnce() -> (u64, bool) + Send + use<> {
        let first = !std::mem::replace(&mut self.evicted, true);
        let (cache, size) = (self.cache.clone(), self.size);
        move || {
            if first {
                cache.evict_for_full_disk(size)
            } else {
                (0, false)
            }
        }
    }

    /// What removes cached files before the download starts, if its size is
    /// known and the disk has less free space (see
    /// [`ContentCache::make_space`]), to run on the blocking pool. Another
    /// download may take the space first: a full disk then still removes
    /// files once (see [`Self::evict_for_full_disk`]).
    pub(crate) fn make_space(&self) -> impl FnOnce() + Send + use<> {
        let (cache, key, size) = (self.cache.clone(), self.key.clone(), self.size);
        move || {
            if let Some(size) = size {
                cache.make_space(&key, size);
            }
        }
    }

    /// For tests: a full disk if the cached files and the download's
    /// `written` bytes pass the bytes set with
    /// [`ContentCache::set_disk_bytes`].
    #[cfg(test)]
    pub(crate) fn test_disk(&self, written: u64) -> io::Result<()> {
        if self.cache.lock().used + written > self.cache.disk_bytes.load(Ordering::Relaxed) {
            return Err(io::ErrorKind::StorageFull.into());
        }
        Ok(())
    }

    /// Why the download must stop, if it must: the cache closes, or no
    /// request waits for it any more (if it stops then). If so, the entry
    /// is `Leaving` from the same critical section on, so that no request
    /// joins a download that stops, and its waiters get the status.
    pub(crate) fn stopping(&self) -> Option<Status> {
        let status = {
            let mut inner = self.cache.lock();
            let closing = inner.closing;
            let slot = inner.slot_mut(&self.key, &self.shared)?;
            if slot.state != State::Downloading {
                return None;
            }
            let status = if closing {
                Status::unavailable("jj-daemon is stopping")
            } else if slot.stop_unpinned && slot.pins == 0 {
                Status::cancelled("no request waits for the file any more")
            } else {
                return None;
            };
            slot.state = State::Leaving;
            self.left.store(true, Ordering::Release);
            // In the same critical section: a request that finds the entry
            // `Leaving` finds the outcome too.
            self.shared.outcome.send_replace(Some(Err(status.clone())));
            status
        };
        Some(status)
    }

    /// Completes when the download must stop, with why.
    pub(crate) async fn stopped(&self) -> Status {
        loop {
            self.shared.wake.notified().await;
            if let Some(status) = self.stopping() {
                return status;
            }
        }
    }

    /// Makes the entry `Leaving` and fails its waiters with `status`, before
    /// the download cleans up: nobody joins it from now on, and nobody
    /// starts another download of it until it is removed.
    pub(crate) fn leave(&mut self, status: Status) {
        if self.left.swap(true, Ordering::AcqRel) {
            return;
        }
        let mut inner = self.cache.lock();
        if let Some(slot) = inner.slot_mut(&self.key, &self.shared) {
            slot.state = State::Leaving;
        }
        // In the same critical section: a request that finds the entry
        // `Leaving` finds the outcome too.
        self.shared.outcome.send_replace(Some(Err(status)));
    }

    /// Ends the download: with the size of the verified file written, it
    /// publishes the file (or keeps it as a transient file); with an error,
    /// it fails the waiters, deletes the file and removes the entry.
    pub(crate) fn finish(mut self, result: Result<u64, Status>) {
        self.finished = true;
        if let Err(status) = result.and_then(|size| self.publish(size)) {
            self.fail(status);
        }
    }

    fn fail(&mut self, status: Status) {
        // Readers get the error before the file is deleted.
        self.leave(status);
        if let Some(tmp) = self.tmp.take() {
            fs::remove_file(tmp).ok();
        }
        self.cache.remove(&self.key, &self.shared);
    }

    fn publish(&mut self, size: u64) -> Result<(), Status> {
        let tmp = self.tmp.clone().expect("a finished download wrote a file");
        if self.left.load(Ordering::Acquire) {
            return Err(Status::aborted("the download was stopped"));
        }
        fs::set_permissions(&tmp, fs::Permissions::from_mode(0o400))
            .map_err(|err| self.write_error(&err))?;
        let cache = self.cache.clone();
        let mut reservation = cache.make_room(size)?;
        let cached = if reservation.is_some() {
            let path = cache.file_path(&self.key, size);
            let renamed = fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(path.parent().expect("a file in a directory"))
                .and_then(|()| fs::rename(&tmp, &path));
            match renamed {
                Ok(()) => Some(path),
                Err(err) => {
                    eprintln!(
                        "jj-daemon: cannot add {} to the content cache ({err}); it is served from \
                         {} until it is no longer needed",
                        path.display(),
                        tmp.display()
                    );
                    None
                }
            }
        } else {
            None
        };
        // The entry owns the file from now on.
        self.tmp = None;
        let transient = cached.is_none();
        let path = cached.unwrap_or(tmp);
        let replaced = {
            let mut inner = self.cache.lock();
            if inner.closing {
                // Closed since the check above. A file renamed into `files/`
                // must be gone before the entry stops being `Downloading`,
                // which `ContentCache::finish` waits for.
                drop(inner);
                fs::remove_file(&path).ok();
                return Err(Status::unavailable("jj-daemon is stopping"));
            }
            let slot = inner
                .slot_mut(&self.key, &self.shared)
                .expect("a download owns its entry");
            slot.state = State::Ready;
            slot.size = Some(size);
            slot.path = path.clone();
            slot.transient = transient;
            slot.verified = true;
            if transient {
                inner
                    .newest_transients
                    .push_back((self.key.clone(), self.shared.clone()));
                if inner.newest_transients.len() > KEPT_TRANSIENTS {
                    let (key, shared) = inner.newest_transients.pop_front().expect("not empty");
                    inner.leave_if_unread(key, shared)
                } else {
                    None
                }
            } else {
                reservation
                    .take()
                    .expect("a cached file had room")
                    .into_used(&mut inner);
                inner.published.insert(path.clone());
                None
            }
        };
        self.shared.outcome.send_replace(Some(Ok((path, size))));
        if let Some((key, shared, path)) = replaced {
            fs::remove_file(path).ok();
            self.cache.remove(&key, &shared);
        }
        Ok(())
    }
}

impl Drop for Download {
    fn drop(&mut self) {
        if !self.finished {
            self.fail(Status::internal(
                "the download of the file ended unexpectedly",
            ));
        }
        // A panic in `finish` (in `publish`, say) may leave the entry
        // `Downloading`: its size then stays counted, so that `make_space`
        // looks at the entries rather than skip them. Unfinished, the entry
        // was just removed, whatever panicked.
        if !self.finished || !std::thread::panicking() {
            self.release_size();
        }
    }
}

fn write_error(path: &Path, err: &io::Error) -> Status {
    Status::unavailable(format!(
        "cannot write the content cache's temporary file {}: {err}",
        path.display()
    ))
}

/// Makes `dir` a directory (mode 0700) if it isn't one. Anything else in its
/// place, a symlink included, is removed, never followed.
fn real_dir(dir: &Path) -> io::Result<()> {
    match fs::symlink_metadata(dir) {
        Ok(metadata) if metadata.is_dir() => return Ok(()),
        Ok(_) => fs::remove_file(dir)?,
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(err),
    }
    fs::DirBuilder::new().mode(0o700).create(dir)
}

/// Removes `dir` and what it holds, if it exists.
fn remove_dir_all(dir: &Path) -> io::Result<()> {
    match fs::remove_dir_all(dir) {
        Err(err) if err.kind() != io::ErrorKind::NotFound => Err(err),
        _ => Ok(()),
    }
}

/// Drops `files`: renames it into `trash`, under a new name, for
/// [`empty_trash`] to remove. If the rename fails (`trash` is missing, say),
/// removes it in place.
fn drop_files(files: &Path, trash: &Path) -> io::Result<()> {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let name = trash.join(format!("{}-{nanos}", std::process::id()));
    fs::rename(files, name).or_else(|_| remove_dir_all(files))
}

/// Removes what `trash` holds, never `trash` itself, on a thread of its own
/// that holds `emptying` meanwhile: the trees that this start dropped, and
/// those an earlier jj-daemon left when it stopped first.
fn empty_trash(trash: PathBuf, emptying: Arc<Mutex<bool>>) {
    let empty = move || {
        let mut emptied = emptying.lock().expect("trash lock");
        empty_trash_now(&trash);
        *emptied = true;
    };
    // Without the thread, the next start tries again.
    std::thread::Builder::new()
        .name("content-cache-trash".to_owned())
        .spawn(empty)
        .ok();
}

/// Removes what `trash` holds, never `trash` itself. Blocks. Returns how
/// many of its entries it removed.
fn empty_trash_now(trash: &Path) -> usize {
    let Ok(entries) = fs::read_dir(trash) else {
        return 0;
    };
    let mut removed_entries = 0;
    for entry in entries.flatten() {
        let path = entry.path();
        let removed = match entry.file_type() {
            Ok(kind) if kind.is_dir() => fs::remove_dir_all(&path),
            _ => fs::remove_file(&path),
        };
        if let Err(err) = removed {
            eprintln!(
                "jj-daemon: cannot remove {} from the content cache's trash ({err}); the next \
                 start tries again",
                path.display()
            );
        } else {
            removed_entries += 1;
        }
    }
    removed_entries
}

/// The `Ready` entries of the files under `files`, without following
/// symlinks. A file whose name doesn't parse, whose length differs from the
/// size in its name, or whose id has a file already is deleted. Anything
/// that is not a regular file or a directory is left alone.
fn walk(files: &Path) -> io::Result<CLruCache<Key, Slot>> {
    let mut entries = CLruCache::new(NonZeroUsize::MAX);
    let mut modified = Vec::new();
    for namespace in fs::read_dir(files)? {
        let namespace = namespace?;
        let Some(name) = namespace.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if !namespace.file_type()?.is_dir() {
            continue;
        }
        for shard in fs::read_dir(namespace.path())? {
            let shard = shard?;
            if !shard.file_type()?.is_dir() {
                continue;
            }
            for file in fs::read_dir(shard.path())? {
                let file = file?;
                if !file.file_type()?.is_file() {
                    continue;
                }
                let path = file.path();
                let metadata = file.metadata().ok();
                let parsed = parse_file_name(&file.file_name()).filter(|(id, size)| {
                    metadata
                        .as_ref()
                        .is_some_and(|metadata| metadata.len() == *size)
                        && !entries.contains(&(name.clone(), id.clone()))
                });
                let Some((id, size)) = parsed else {
                    match fs::remove_file(&path) {
                        // Gone meanwhile.
                        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                        removed => removed?,
                    }
                    continue;
                };
                // Without a time, the file is the least recently written.
                let written = metadata
                    .and_then(|metadata| metadata.modified().ok())
                    .unwrap_or(std::time::SystemTime::UNIX_EPOCH);
                modified.push((written, (name.clone(), id.clone())));
                entries.put(
                    (name.clone(), id),
                    Slot {
                        shared: Shared::new(),
                        state: State::Ready,
                        size: Some(size),
                        pins: 0,
                        transient: false,
                        path,
                        verified: false,
                        checking: false,
                        stop_unpinned: false,
                    },
                );
            }
        }
    }
    // Least recently written last: a file's use time does not survive a
    // restart.
    modified.sort();
    for (_, key) in modified {
        entries.get(&key);
    }
    Ok(entries)
}

/// Whether the file at `path` has `size` bytes and hashes to `id`, as a
/// Git blob. Adds the bytes it reads to `progress`. Ends with an
/// `Interrupted` error as soon as `stop` says so, and an `InvalidData` one
/// if a read fails. Blocks.
fn file_matches(
    path: &Path,
    id: &FileId,
    size: u64,
    progress: &AtomicU64,
    stop: &dyn Fn() -> bool,
) -> io::Result<bool> {
    use std::io::Read as _;

    let mut file = fs::File::open(path)?;
    if file.metadata()?.len() != size {
        return Ok(false);
    }
    let mut hasher = gix::hash::hasher(gix::hash::Kind::Sha1);
    hasher.update(&gix::objs::encode::loose_header(
        gix::objs::Kind::Blob,
        size,
    ));
    let mut buffer = vec![0; 1 << 20];
    let mut read = 0u64;
    loop {
        if stop() {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "jj-daemon is stopping",
            ));
        }
        let n = match file.read(&mut buffer) {
            // `Interrupted` from here on means `stop`.
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            read => read.map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?,
        };
        if n == 0 {
            break;
        }
        hasher.update(&buffer[..n]);
        read += n as u64;
        progress.fetch_add(n as u64, Ordering::Relaxed);
    }
    let digest = hasher.try_finalize().map_err(io::Error::other)?;
    Ok(read == size && digest.as_bytes() == id.as_bytes())
}

/// The id and size in a cached file's name, `<id in hex>-<size>`.
fn parse_file_name(name: &std::ffi::OsStr) -> Option<(FileId, u64)> {
    let (hex, size) = name.to_str()?.rsplit_once('-')?;
    Some((FileId::try_from_hex(hex)?, size.parse().ok()?))
}

#[cfg(test)]
mod tests;
