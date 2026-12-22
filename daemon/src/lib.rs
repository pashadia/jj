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

//! `jj-daemon`: the per-user daemon that runs jj commands for jj-daemon
//! workspaces.
//!
//! jj (the CLI) parses the command line in a jj-daemon workspace and sends
//! typed `jj.daemon.v1alpha` requests over a Unix socket; jj-daemon runs them
//! with jj-lib and renders the output with jj-cli's templater. One jj-daemon
//! serves all of a user's workspaces. jj never starts it: running it is a
//! deployment matter.
//!
//! Ported from the jj-cli-daemon prototype. Its Git colocation, automatic
//! start and drain-on-upgrade are left out: jj-daemon workspaces aren't
//! colocated with Git, jj never starts jj-daemon, and jj doesn't drain an
//! older jj-daemon to hand over to a newer one.

pub mod registry;
pub mod stats;
pub mod telemetry;
pub mod workspace_add;

pub use ledger::carry_over as ledger_carry_over;
pub use ledger::dir_for_registry as ledger_dir_for_registry;

mod engine;
mod error;
mod fs_util;
mod invocation;
mod ledger;
mod publish;
mod query;
mod server;
mod service;
mod vfs;

use std::path::PathBuf;
use std::sync::Arc;

use jj_daemon_api::endpoint;
use jj_daemon_api::v1alpha::invocation_service_server::InvocationServiceServer;
use jj_daemon_api::v1alpha::lifecycle_service_server::LifecycleServiceServer;
use jj_daemon_api::v1alpha::query_service_server::QueryServiceServer;
use jj_daemon_api::v1alpha::transaction_service_server::TransactionServiceServer;
use tokio::net::UnixListener;
use tokio::sync::Notify;
use tokio_stream::StreamExt as _;
use tokio_stream::wrappers::UnixListenerStream;

use crate::service::Daemon;
use crate::service::Services;
pub use crate::vfs::content_cache::ContentCacheOptions;
pub use crate::vfs::heads::HeadPoll;
pub use crate::vfs::objects::UploadLimits;

/// How jj-daemon serves, beyond where. Start from the default and set what
/// differs with the `with_` methods: options may be added.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ServeOptions {
    /// How often each attached VFS workspace polls the repository's
    /// operation heads.
    pub head_poll: HeadPoll,
    /// The limits on jjfsd's `WriteFile` uploads.
    pub uploads: UploadLimits,
    /// How file content is cached for jjfsd's reads.
    pub content_cache: ContentCacheOptions,
}

impl ServeOptions {
    /// With how often to poll the operation heads.
    #[must_use]
    pub fn with_head_poll(self, head_poll: HeadPoll) -> Self {
        Self { head_poll, ..self }
    }

    /// With limits on uploads.
    #[must_use]
    pub fn with_uploads(self, uploads: UploadLimits) -> Self {
        Self { uploads, ..self }
    }

    /// With how file content is cached.
    #[must_use]
    pub fn with_content_cache(self, content_cache: ContentCacheOptions) -> Self {
        Self {
            content_cache,
            ..self
        }
    }
}

/// How long a stopping jj-daemon waits for downloads into the content cache
/// to end before it gives up on marking the cache clean.
const CONTENT_CACHE_DRAIN: std::time::Duration = std::time::Duration::from_secs(5);

/// How long a stop waits for the content cache to open, to close it and
/// mark it clean: a stop during a long walk, or on a hung file system, goes
/// on without it, and the next start may drop the cached files (see
/// `VfsState::stop`).
const CONTENT_CACHE_OPEN_AT_STOP: std::time::Duration = std::time::Duration::from_secs(10);

/// Serves requests on `socket_path` for the workspaces registered in
/// `registry_path`, until `stop` completes or a client drains jj-daemon.
/// Transaction records go to `ledger_dir`, or without it to the directory
/// for `registry_path` (see [`ledger_dir_for_registry`]): this user's state
/// directory for the default registry, else next to the registry.
///
/// # Errors
///
/// Another jj-daemon serves on the socket or uses the transaction records
/// directory, the socket can't be prepared or bound, or the server fails.
pub async fn serve(
    socket_path: PathBuf,
    registry_path: PathBuf,
    ledger_dir: Option<PathBuf>,
    stop: impl Future<Output = ()> + Send + 'static,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    serve_with_head_poll(socket_path, registry_path, ledger_dir, HeadPoll::Auto, stop).await
}

/// [`serve`], with how often each attached VFS workspace polls the
/// repository's operation heads to follow operations published elsewhere.
///
/// # Errors
///
/// As for [`serve`].
pub async fn serve_with_head_poll(
    socket_path: PathBuf,
    registry_path: PathBuf,
    ledger_dir: Option<PathBuf>,
    head_poll: HeadPoll,
    stop: impl Future<Output = ()> + Send + 'static,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let options = ServeOptions::default().with_head_poll(head_poll);
    serve_with_options(socket_path, registry_path, ledger_dir, options, stop).await
}

/// [`serve`], with [`ServeOptions`].
///
/// # Errors
///
/// As for [`serve`].
pub async fn serve_with_options(
    socket_path: PathBuf,
    registry_path: PathBuf,
    ledger_dir: Option<PathBuf>,
    options: ServeOptions,
    stop: impl Future<Output = ()> + Send + 'static,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // The programs a command starts (e.g. gpg to sign) get the client's
    // forwarded environment, and those of jj-daemon's own work in a VFS
    // workspace (a background snapshot, a fetch) the latest client's, or
    // before the first client the variables of jj-daemon's own that a client
    // may forward; any other, an empty one. Never the rest of jj-daemon's
    // own, which may hold its credentials.
    jj_lib::subprocess_env::isolate();
    let shutdown = Arc::new(Notify::new());
    let ledger_dir = ledger_dir.unwrap_or_else(|| ledger::dir_for_registry(&registry_path));
    let listening = format!(
        "jj-daemon: listening on {} (pid {}), workspaces in {}, transactions in {}",
        socket_path.display(),
        std::process::id(),
        registry_path.display(),
        ledger_dir.display()
    );
    // Taking either lock may wait up to two seconds (see
    // `endpoint::try_lock_with_wait`), so take them off the runtime's
    // threads.
    let cache_dir = ledger::content_cache_dir_for_registry(&registry_path);
    let (socket_lock, daemon) = tokio::task::spawn_blocking({
        let socket_path = socket_path.clone();
        let shutdown = shutdown.clone();
        move || -> std::io::Result<_> {
            // Held until the socket is removed: a jj-daemon that serves on
            // this socket already, whatever its ledger, keeps it.
            let socket_lock = endpoint::lock(&socket_path)?;
            // Before the socket: a jj-daemon that may not start mustn't
            // replace another one's socket.
            let daemon = Daemon::new(shutdown, ledger_dir, registry_path)?;
            Ok((socket_lock, daemon))
        }
    })
    .await??;
    daemon.vfs.heads.set(options.head_poll);
    daemon.vfs.set_upload_limits(options.uploads);
    endpoint::prepare(&socket_path)?;
    let listener = UnixListener::bind(&socket_path)?;
    // Optional: without it, jjfsd reads every file with `ReadFile`.
    let content_socket = vfs::content_socket::bind(&socket_path)
        .await
        .inspect_err(|err| {
            eprintln!(
                "jj-daemon: no content socket next to {} ({err}); jjfsd reads files through \
                 ReadFile only",
                socket_path.display()
            );
        })
        .ok();
    // Only now: a jj-daemon that refused to start never says it listens.
    eprintln!("{listening}");
    // Owner-only: drop connections from other users.
    let incoming = UnixListenerStream::new(listener).filter(|stream| match stream {
        Ok(stream) => endpoint::check_peer(stream).is_ok(),
        Err(_) => true,
    });
    let services = Services(Arc::new(daemon));
    // After the bind: the open walks every cached file, which may take
    // seconds, and jj waits only one second for a starting jj-daemon. Only
    // the content calls wait for it. Without any cache, jj-daemon still
    // serves everything but jj-server files' content.
    services
        .0
        .vfs
        .set_min_local_bytes(options.content_cache.min_local_bytes);
    let opening = services.0.clone();
    tokio::spawn(async move {
        let cache = tokio::task::spawn_blocking(move || {
            vfs::content_cache::ContentCache::open_or_fallback(cache_dir, options.content_cache)
                .map(Arc::new)
        })
        .await
        .unwrap_or_else(|err| Err(format!("the content cache failed to open ({err})")));
        opening.vfs.set_content_cache(cache);
    });
    // Ends when jj-daemon starts to stop (`vfs.stopping`).
    let (content_task, content_endpoint) = match content_socket {
        Some((listener, endpoint)) => (
            Some(tokio::spawn(vfs::content_socket::serve(
                listener,
                services.0.clone(),
            ))),
            Some(endpoint),
        ),
        None => (None, None),
    };
    let stopping = services.0.clone();
    let stopped = services.0.clone();
    let stop = async move {
        tokio::select! {
            () = shutdown.notified() => {},
            () = stop => {},
        }
        // First record what each jjfsd holds, while the server still serves
        // its uploads. jjfsd keeps its mount after its `Control` stream ends,
        // and the next jj-daemon records the rest, but only if jjfsd doesn't
        // stop before that.
        vfs::throttle::final_snapshots(&stopping, vfs::throttle::FINAL_SNAPSHOT_TIMEOUT).await;
        // Fail the reads that wait for downloads, so that they end, and
        // jjfsd's long-lived `Control` streams, which a graceful shutdown
        // would otherwise wait for. A stop during the open waits for it, so
        // that the cache is marked clean, but not for long.
        stopping.vfs.stop(CONTENT_CACHE_OPEN_AT_STOP).await;
    };
    tonic::transport::Server::builder()
        // Each request in a span, of the caller's trace if it sends one.
        .layer(telemetry::TraceLayer)
        // Requests in flight, for `jj-daemon debug stats`.
        .layer(stats::InFlightLayer(services.0.clone()))
        .add_service(
            LifecycleServiceServer::new(services.clone())
                .max_decoding_message_size(jj_daemon_api::MAX_MESSAGE_SIZE),
        )
        .add_service(
            InvocationServiceServer::new(services.clone())
                .max_decoding_message_size(jj_daemon_api::MAX_MESSAGE_SIZE),
        )
        .add_service(
            QueryServiceServer::new(services.clone())
                .max_decoding_message_size(jj_daemon_api::MAX_MESSAGE_SIZE),
        )
        .add_service(
            TransactionServiceServer::new(services.clone())
                .max_decoding_message_size(jj_daemon_api::MAX_MESSAGE_SIZE),
        )
        .add_service(vfs::fetch::server(services.clone()))
        // jj.daemon.debug.v1alpha, for `jj-daemon debug`.
        .add_service(stats::server(services.clone()))
        // jjfsd.v1alpha, for jjfsd.
        .add_service(vfs::objects::server(services.clone()))
        .add_service(vfs::control::server(services))
        .serve_with_incoming_shutdown(incoming, stop)
        .await?;
    if let Some(task) = content_task {
        task.abort();
    }
    if let Ok(cache) = stopped.vfs.content_cache() {
        cache.finish(CONTENT_CACHE_DRAIN).await;
    }
    // Removes the content socket, then lets its lock go.
    drop(content_endpoint);
    std::fs::remove_file(&socket_path).ok();
    drop(socket_lock);
    Ok(())
}
