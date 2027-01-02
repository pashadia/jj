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

//! The content socket: hands jjfsd an open, read-only descriptor of a file
//! in the [`content_cache`](super::content_cache), so that it reads a large
//! file with `pread` instead of one `ReadFile` per range. The protocol is in
//! jjfsd.proto ("Content socket").
//!
//! * **Endpoint.** jj-daemon's socket path, symlinks resolved, with
//!   `.content` appended, under its own [`endpoint::lock`]. An existing entry
//!   there is replaced only if it is a socket. Optional: if it cannot be set
//!   up, jj-daemon says so once and jjfsd reads every file with `ReadFile`.
//! * **Connections.** Peer UID checked as on the gRPC socket; at most
//!   [`MAX_CONNECTIONS`] at once, more are closed at accept. One request per
//!   connection, each frame under [`CALL_TIMEOUT`].
//! * **Answer.** The calls `ReadFile` makes: the route, then `ensure`, with a
//!   `pending` frame at each tick in which the download moved. A failed
//!   `ensure` of a jj-server file is `error` with its status, which jjfsd
//!   fails the read with: `ReadFile` would fail the same way after waiting
//!   for a second download. Every failure that `ReadFile` can get past is
//!   `use_read_file`: any on a local Git file, which `ReadFile` reads from
//!   Git, a check that could not open a cached file, which `ReadFile` makes
//!   again, and any failure outside `ensure`. A file that can't be opened is
//!   invalidated and asked for once more, unless the error says nothing about
//!   the file (a lack of descriptors, say).
//! * **Lifetime.** jj-daemon keeps nothing: the pin ends once the file is
//!   open, and the descriptor keeps the bytes readable after an eviction,
//!   outside the cache's byte budget, until jjfsd closes it.
//! * **Blocking work** (the lock, the open, an invalidation) runs off the
//!   runtime's threads, as `ReadFile`'s does.

use std::io;
use std::os::fd::AsFd as _;
use std::os::unix::fs::FileTypeExt as _;
use std::os::unix::fs::MetadataExt as _;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use jj_daemon_api::endpoint;
use jj_lib::backend::FileId;
use jj_server_lib::backend::JjServerBackend;
use jjfsd_proto::content;
use jjfsd_proto::v1alpha;
use jjfsd_proto::v1alpha::open_content_response::Reply;
use tokio::net::UnixListener;
use tokio::net::UnixStream;

use super::blocking;
use super::content_cache::ContentCache;
use super::objects;
use super::objects::Route;
use super::objects::Source;
use crate::service::Daemon;
use crate::stats::VfsRequest;

/// The deadline of each read and write of a frame, as jjfsd's call deadline.
pub(crate) const CALL_TIMEOUT: Duration = Duration::from_secs(10);

/// How many connections are served at once.
pub(crate) const MAX_CONNECTIONS: usize = 64;

/// The bound content socket, removed when dropped, before its lock is let
/// go, if the path still names that socket (its device and inode).
pub(crate) struct Endpoint {
    path: PathBuf,
    identity: (u64, u64),
    _lock: std::fs::File,
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        let ours = std::fs::symlink_metadata(&self.path).is_ok_and(|metadata| {
            metadata.file_type().is_socket() && (metadata.dev(), metadata.ino()) == self.identity
        });
        if ours {
            std::fs::remove_file(&self.path).ok();
        }
    }
}

/// Binds the content socket of the jj-daemon listening at `socket`, off the
/// runtime's threads (taking the lock may wait).
///
/// # Errors
///
/// Another entry that is not a socket has the name (left alone), the lock is
/// taken, the path is too long for a socket, or another I/O error.
pub(crate) async fn bind(socket: &Path) -> io::Result<(UnixListener, Endpoint)> {
    let socket = socket.to_owned();
    let (listener, endpoint) = tokio::task::spawn_blocking(move || bind_blocking(&socket))
        .await
        .map_err(io::Error::other)??;
    listener.set_nonblocking(true)?;
    Ok((UnixListener::from_std(listener)?, endpoint))
}

fn bind_blocking(socket: &Path) -> io::Result<(std::os::unix::net::UnixListener, Endpoint)> {
    let path = content::socket_path(&std::fs::canonicalize(socket)?);
    let lock = endpoint::lock(&path)?;
    match std::fs::symlink_metadata(&path) {
        Ok(metadata) if metadata.file_type().is_socket() => std::fs::remove_file(&path)?,
        Ok(_) => {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("{} exists and is not a socket; left alone", path.display()),
            ));
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(err),
    }
    let listener = std::os::unix::net::UnixListener::bind(&path)?;
    let metadata = std::fs::symlink_metadata(&path)?;
    let identity = (metadata.dev(), metadata.ino());
    Ok((
        listener,
        Endpoint {
            path,
            identity,
            _lock: lock,
        },
    ))
}

/// Serves the content socket until jj-daemon stops; then ends every
/// connection.
pub(crate) async fn serve(listener: UnixListener, daemon: Arc<Daemon>) {
    let permits = Arc::new(tokio::sync::Semaphore::new(MAX_CONNECTIONS));
    let mut stopping = daemon.vfs.stopping.subscribe();
    let mut connections = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            // The guard `wait_for` returns is not `Send`: drop it at once.
            _ = async { stopping.wait_for(|stopping| *stopping).await.map(drop) } => break,
            Some(_) = connections.join_next(), if !connections.is_empty() => {}
            accepted = listener.accept() => {
                let Ok((stream, _)) = accepted else {
                    // Out of descriptors, say: don't spin.
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                };
                // Dropping the stream closes it.
                if endpoint::check_peer(&stream).is_err() {
                    continue;
                }
                let Ok(permit) = permits.clone().try_acquire_owned() else {
                    continue;
                };
                let daemon = daemon.clone();
                connections.spawn(async move {
                    handle(&stream, daemon, CALL_TIMEOUT).await.ok();
                    drop(permit);
                });
            }
        }
    }
}

/// Serves the one request of a connection, each frame within `timeout`.
pub(super) async fn handle(
    stream: &UnixStream,
    daemon: Arc<Daemon>,
    timeout: Duration,
) -> io::Result<()> {
    // A request carries no descriptor: the reader refuses one as it comes.
    let (request, _) = within(
        timeout,
        content::read_frame::<v1alpha::OpenContentRequest>(stream, content::MAX_REQUEST_BYTES, 0),
    )
    .await?;
    daemon.stats.vfs_request(VfsRequest::OpenContent);
    let first = blocking({
        let daemon = daemon.clone();
        move || {
            let path = objects::parse_repo_path(&request.repo_path)?;
            let id = FileId::new(objects::required_id(request.file_id, "file_id")?);
            let store = objects::store_of(&daemon, request.workspace.as_ref())?;
            let source = Source {
                daemon,
                store,
                path,
                id,
            };
            let route = objects::route_now(&source)?;
            Ok((source, route))
        }
    })
    .await;
    let routed = match first {
        Ok((source, Some(route))) => Ok((source, route)),
        // A file whose route may need the content cache, while it opens.
        // jjfsd may go away meanwhile: its connection then ends here.
        Ok((source, None)) => {
            tokio::select! {
                () = daemon.vfs.content_cache_opened() => {}
                () = peer_gone(stream) => {
                    return Err(io::Error::new(io::ErrorKind::ConnectionAborted, "jjfsd went away"));
                }
            }
            blocking(move || {
                let route = objects::cache_route(&source)?;
                Ok((source, route))
            })
            .await
        }
        Err(status) => Err(status),
    };
    let opened = match routed {
        Ok((source, Some(route))) => open(route, &source, stream, timeout).await?,
        _ => Ok(None),
    };
    answer(stream, opened, &daemon, timeout).await
}

/// Sends the terminal reply: `file` with the descriptor, `use_read_file`,
/// or `error` when the content could not be fetched.
pub(super) async fn answer(
    stream: &UnixStream,
    opened: Result<Option<(std::fs::File, u64)>, tonic::Status>,
    daemon: &Daemon,
    timeout: Duration,
) -> io::Result<()> {
    let (file, size) = match opened {
        Ok(Some(opened)) => opened,
        Ok(None) => {
            let reply = reply(Reply::UseReadFile(v1alpha::OpenContentUseReadFile {}));
            return within(timeout, content::write_frame(stream, &reply, None)).await;
        }
        Err(status) => {
            let mut message = status.message();
            if message.len() > content::MAX_ERROR_MESSAGE_BYTES {
                let end = message.floor_char_boundary(content::MAX_ERROR_MESSAGE_BYTES);
                message = &message[..end];
            }
            let reply = reply(Reply::Error(v1alpha::OpenContentError {
                code: status.code() as i32,
                message: message.to_owned(),
            }));
            return within(timeout, content::write_frame(stream, &reply, None)).await;
        }
    };
    let reply = reply(Reply::File(v1alpha::OpenContentFile { size }));
    within(
        timeout,
        content::write_frame(stream, &reply, Some(file.as_fd())),
    )
    .await?;
    daemon.stats.vfs_request(VfsRequest::ContentHandoff);
    Ok(())
}

fn reply(reply: Reply) -> v1alpha::OpenContentResponse {
    v1alpha::OpenContentResponse { reply: Some(reply) }
}

/// The cached file of `source`, open read-only, and its size: waits for it
/// as `ReadFile` does, sending `pending` at each tick in which the download
/// moved. `None` when it cannot be handed over; the status of `ensure` when
/// the content could not be fetched.
pub(super) async fn open(
    route: Route,
    source: &Source,
    stream: &UnixStream,
    timeout: Duration,
) -> io::Result<Result<Option<(std::fs::File, u64)>, tonic::Status>> {
    let Route {
        cache,
        key,
        known_size,
    } = route;
    let mut retried = false;
    loop {
        let ready = {
            // Counted once per request, not again when it retries.
            let ensure = objects::ensure_on_demand(source, &cache, &key, known_size, !retried);
            let mut ensure = std::pin::pin!(ensure);
            let mut tick =
                tokio::time::interval_at(tokio::time::Instant::now() + cache.tick(), cache.tick());
            let mut last = cache.progress(&key);
            loop {
                tokio::select! {
                    ready = &mut ensure => break ready,
                    // jjfsd closed the connection (or sent more than its
                    // request): dropping `ensure` unpins.
                    () = peer_gone(stream) => {
                        return Err(io::Error::new(
                            io::ErrorKind::ConnectionAborted,
                            "jjfsd went away",
                        ));
                    }
                    // Only a download that moves gets `pending`, as in
                    // `ReadFile`: jjfsd gives up on one that doesn't. A new
                    // entry (after a failed check) starts again from zero.
                    _ = tick.tick() => {
                        let now = cache.progress(&key);
                        let moved = now > last;
                        last = now;
                        if !moved {
                            continue;
                        }
                        let pending = reply(Reply::Pending(v1alpha::OpenContentPending {}));
                        within(timeout, content::write_frame(stream, &pending, None)).await?;
                    }
                }
            }
        };
        let ready = match ready {
            Ok(ready) => ready,
            // `ReadFile` serves a local Git file from Git when the cache
            // can't give it (a full disk, say), and checks a cached file
            // again: no descriptor, but nothing that fails the read.
            Err(_) if source.store.backend_impl::<JjServerBackend>().is_none() => {
                return Ok(Ok(None));
            }
            Err(status) if status.message() == ContentCache::UNCHECKED => return Ok(Ok(None)),
            // `ReadFile` would fail with the same status, after waiting for
            // the content again.
            Err(status) => return Ok(Err(status)),
        };
        // `ready` pins the file until the open is done.
        let opened = tokio::task::spawn_blocking({
            let cache = cache.clone();
            move || match objects::open_cached(&ready.path, ready.size) {
                Ok(file) => Opened::File(file, ready.size),
                Err(err) if !objects::is_broken(&err) => Opened::Not,
                Err(err) => {
                    if !retried {
                        eprintln!(
                            "jj-daemon: cannot open {} of the content cache ({err}); downloading \
                             it again",
                            ready.path.display()
                        );
                    }
                    cache.invalidate(&ready);
                    Opened::Invalidated
                }
            }
        })
        .await
        .map_err(io::Error::other)?;
        match opened {
            Opened::File(file, size) => return Ok(Ok(Some((file, size)))),
            Opened::Invalidated if !retried => retried = true,
            Opened::Not | Opened::Invalidated => return Ok(Ok(None)),
        }
    }
}

/// What came of opening a cached file.
enum Opened {
    File(std::fs::File, u64),
    /// Not opened; the entry stays.
    Not,
    /// Not opened, and the entry was invalidated.
    Invalidated,
}

/// Returns once jjfsd closed its end of `stream`, or sent more than its
/// request.
async fn peer_gone(stream: &UnixStream) {
    let mut byte = [0; 1];
    loop {
        if stream.readable().await.is_err() {
            return;
        }
        // Readiness can be left over from the request's last read: peek.
        let peeked = stream.try_io(tokio::io::Interest::READABLE, || {
            Ok(rustix::net::recv(
                stream.as_fd(),
                &mut byte,
                rustix::net::RecvFlags::PEEK,
            )?)
        });
        if !matches!(peeked, Err(err) if err.kind() == io::ErrorKind::WouldBlock) {
            return;
        }
    }
}

/// `io` under `timeout`; a missed deadline is `TimedOut`.
async fn within<T>(timeout: Duration, io: impl Future<Output = io::Result<T>>) -> io::Result<T> {
    tokio::time::timeout(timeout, io)
        .await
        .unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into()))
}
