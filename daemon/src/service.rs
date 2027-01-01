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

//! gRPC services. Every request runs its jj work on a blocking thread
//! (jj-lib futures are `!Send`); tokio only does I/O.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::time::Duration;
use std::time::Instant;

use jj_cli::template_builder::with_local_tz_offset;
use jj_daemon_api::capability;
use jj_daemon_api::reason;
use jj_daemon_api::v1alpha;
use jj_daemon_api::v1alpha::invocation_service_server::InvocationService;
use jj_daemon_api::v1alpha::lifecycle_service_server::LifecycleService;
use jj_daemon_api::v1alpha::query_service_server::QueryService;
use jj_daemon_api::v1alpha::transaction_service_server::TransactionService;
use jj_lib::backend::CommitId;
use jj_lib::commit::Commit;
use jj_lib::object_id::ObjectId as _;
use jj_lib::ref_name::WorkspaceNameBuf;
use jj_lib::repo::Repo as _;
use pollster::FutureExt as _;
use tokio::sync::Notify;
use tokio_stream::StreamExt as _;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Request;
use tonic::Response;
use tonic::Status;
use tonic::Streaming;
use tracing::Instrument as _;

use crate::engine;
use crate::engine::Revsets;
use crate::engine::WorkspaceCache;
use crate::error::DaemonError;
use crate::invocation;
use crate::invocation::Invocation;
use crate::ledger::Ledger;
use crate::ledger::Lookup;
use crate::publish;
use crate::query;
use crate::query::Render;
use crate::vfs::command_lock::CommandGuard;
use crate::vfs::command_lock::CommandLock;
use crate::vfs::command_lock::NotTaken;
use crate::vfs::command_lock::Wait;
use crate::vfs::fetch::LOCK_WAIT;

/// Interaction answers have this long before the transaction is cancelled.
const INTERACTION_TIMEOUT: Duration = Duration::from_secs(900);

/// How long a query or transaction in a VFS workspace waits for the commands
/// and snapshots before it: as long as fetch, not counting the time a command
/// before it waits on the user's editor, and at most that editor's
/// [`INTERACTION_TIMEOUT`] more. jj sets no deadline on `RunQuery` and
/// `ExecuteTransaction`, so this bounds a command queued behind one that
/// hangs (on jj-server, jjfsd or a signing program).
const COMMAND_LOCK_WAIT: Wait = Wait {
    budget: LOCK_WAIT,
    ceiling: Duration::from_secs(INTERACTION_TIMEOUT.as_secs() + LOCK_WAIT.as_secs()),
};

/// The client's answer to an interaction request, or why there is none.
type InteractionReply = Result<v1alpha::InteractionResult, DaemonError>;

/// What phase A hands to the rest of a request.
type PhaseA = (
    Arc<engine::WorkspaceEntry>,
    Arc<jj_lib::repo::ReadonlyRepo>,
    WorkspaceNameBuf,
    Revsets,
    Vec<String>,
);

/// Shared daemon state.
pub struct Daemon {
    pub(crate) instance: String,
    next_id: AtomicU64,
    invocations: Mutex<HashMap<String, Arc<Invocation>>>,
    pub(crate) workspaces: WorkspaceCache,
    pub(crate) ledger: Ledger,
    active: AtomicUsize,
    pub(crate) shutdown: Arc<Notify>,
    /// The workspace registry file.
    pub(crate) registry_path: PathBuf,
    /// The VFS protocol's state.
    pub(crate) vfs: crate::vfs::VfsState,
    /// Counters of fetches and VFS requests, for `jj-daemon debug stats`.
    pub(crate) stats: crate::stats::Stats,
    /// Makes the next transaction panic right after it publishes.
    #[cfg(test)]
    panic_after_publish: std::sync::atomic::AtomicBool,
    /// Makes the next transaction's publish return an error after the
    /// operation became a head.
    #[cfg(test)]
    fail_after_head_update: std::sync::atomic::AtomicBool,
    /// Makes the next transaction's publish error, if it fails, say what
    /// jj-server answers when another machine moved the workspace's record.
    #[cfg(test)]
    fail_as_moved_on_server: std::sync::atomic::AtomicBool,
    /// Runs once at the start of the next transaction's work, on its
    /// blocking thread.
    #[cfg(test)]
    pause_work: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl Daemon {
    /// Creates the daemon state for a jj-daemon that keeps its transaction
    /// records in `ledger_dir`.
    ///
    /// # Errors
    ///
    /// The ledger can't be opened: another jj-daemon uses `ledger_dir`, or
    /// the directory can't be created.
    pub fn new(
        shutdown: Arc<Notify>,
        ledger_dir: PathBuf,
        registry_path: PathBuf,
    ) -> std::io::Result<Self> {
        Ok(Self {
            instance: format!(
                "{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| d.as_millis())
            ),
            next_id: AtomicU64::new(1),
            invocations: Mutex::new(HashMap::new()),
            workspaces: WorkspaceCache::default(),
            ledger: Ledger::new(ledger_dir)?,
            active: AtomicUsize::new(0),
            shutdown,
            registry_path,
            vfs: crate::vfs::VfsState::default(),
            stats: crate::stats::Stats::default(),
            #[cfg(test)]
            panic_after_publish: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            fail_after_head_update: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            fail_as_moved_on_server: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            pause_work: Mutex::new(None),
        })
    }

    /// The name of this instance's invocation number `id`. It includes the
    /// instance, so a name from before a restart never matches.
    fn invocation_name(&self, id: u64) -> String {
        format!("invocations/{}.{id}", self.instance)
    }

    /// The error for an invocation `name` that isn't (or is no longer)
    /// leased: `INVOCATION_EXPIRED` if another instance issued it or its lease
    /// expired, so the client resolves it again; `INVOCATION_NOT_FOUND` if
    /// this instance never issued it.
    fn unknown_invocation(&self, name: &str) -> DaemonError {
        let issued_here = name
            .strip_prefix("invocations/")
            .and_then(|rest| rest.rsplit_once('.'))
            .and_then(|(instance, id)| Some((instance, id.parse::<u64>().ok()?)));
        match issued_here {
            Some((instance, id))
                if instance == self.instance && id >= self.next_id.load(Ordering::SeqCst) =>
            {
                DaemonError::not_found("INVOCATION_NOT_FOUND", format!("Unknown invocation {name}"))
            }
            Some(_) => DaemonError::not_found(
                reason::INVOCATION_EXPIRED,
                format!("Invocation {name} has expired; resolve it again"),
            ),
            None => {
                DaemonError::invalid("INVOCATION_NAME", format!("Invalid invocation name {name}"))
            }
        }
    }

    /// The invocation `name`, which must be for `workspace`.
    ///
    /// An unknown invocation is from before a restart of this jj-daemon, or
    /// its lease expired: the client resolves it again.
    fn invocation(
        &self,
        name: &str,
        workspace: Option<&v1alpha::WorkspaceRef>,
    ) -> Result<Arc<Invocation>, DaemonError> {
        let invocation = self
            .invocations
            .lock()
            .expect("map lock")
            .get(name)
            .cloned()
            .ok_or_else(|| self.unknown_invocation(name))?;
        if workspace != Some(&invocation.workspace) {
            return Err(DaemonError::invalid(
                reason::WORKSPACE_MISMATCH,
                format!(
                    "The request is not for the workspace of invocation {name} (workspace {} of \
                     repository {})",
                    invocation.workspace.workspace_name, invocation.workspace.repository_id
                ),
            ));
        }
        Ok(invocation)
    }
}

/// Shared handle used by the tonic services.
#[derive(Clone)]
pub struct Services(pub Arc<Daemon>);

fn render_of(options: Option<&v1alpha::RenderOptions>) -> Render {
    let color = match options.map(|o| o.color()) {
        Some(v1alpha::ColorMode::Always) => "always",
        Some(v1alpha::ColorMode::Debug) => "debug",
        _ => "never",
    };
    Render {
        color,
        width: options.map_or(0, |o| o.terminal_width),
    }
}

/// The first offset past what jiff accepts (±25:59:59): stock jj renders
/// any offset beyond in UTC, and so does this one.
const OUT_OF_RANGE_TZ_OFFSET_MINUTES: i32 = 26 * 60;

/// The client's time zone for `.local()` timestamps, if it gave one;
/// otherwise `.local()` uses jj-daemon's own. Offsets jiff rejects render in
/// UTC, as in stock jj; they are clamped so that converting them to seconds
/// can't overflow.
fn local_tz_offset_of(options: Option<&v1alpha::RenderOptions>) -> Option<i32> {
    options
        .and_then(|o| o.local_tz_offset_minutes)
        .map(|offset| {
            offset.clamp(
                -OUT_OF_RANGE_TZ_OFFSET_MINUTES,
                OUT_OF_RANGE_TZ_OFFSET_MINUTES,
            )
        })
}

async fn blocking<T: Send + 'static>(
    _daemon: &Arc<Daemon>,
    _root: Option<std::path::PathBuf>,
    work: impl FnOnce() -> Result<T, DaemonError> + Send + 'static,
) -> Result<T, Status> {
    match tokio::task::spawn_blocking(crate::telemetry::in_current_span(work)).await {
        Ok(result) => result.map_err(Status::from),
        Err(join_error) => {
            // A panic while holding a workspace mutex poisons it, and the
            // next `WorkspaceCache::lock` evicts exactly that entry; other
            // entries stay valid.
            Err(Status::internal(format!("request panicked: {join_error}")))
        }
    }
}

/// The capabilities jj-daemon advertises in `CheckCompatibility`: one for
/// each request variant added to `v1alpha` since its first release, so that
/// a newer client doesn't send this jj-daemon what it can't run.
const DAEMON_CAPABILITIES: &[&str] = &[
    capability::EDIT_TEXT,
    capability::REVISION_SET_REVSETS,
    capability::WORKSPACE_FETCH,
    capability::TRANSACTION_COMMIT,
    capability::DESCRIPTION_TRAILERS,
    capability::FILE_UNTRACK,
    capability::ENVIRONMENT_PROGRAMS,
];

#[tonic::async_trait]
impl LifecycleService for Services {
    async fn check_compatibility(
        &self,
        request: Request<v1alpha::CheckCompatibilityRequest>,
    ) -> Result<Response<v1alpha::CheckCompatibilityResponse>, Status> {
        let request = request.into_inner();
        if !request
            .protocol_versions
            .iter()
            .any(|v| v == jj_daemon_api::PROTOCOL_VERSION)
        {
            return Err(Status::failed_precondition(
                "INCOMPATIBLE_CLIENT: no common protocol version",
            ));
        }
        Ok(Response::new(v1alpha::CheckCompatibilityResponse {
            protocol_version: jj_daemon_api::PROTOCOL_VERSION.to_owned(),
            jj_version: env!("CARGO_PKG_VERSION").to_owned(),
            action_catalog_version: jj_daemon_api::ACTION_CATALOG_VERSION,
            daemon_capabilities: DAEMON_CAPABILITIES.iter().map(|&c| c.to_owned()).collect(),
            daemon_instance: self.0.instance.clone(),
        }))
    }

    async fn get_daemon_status(
        &self,
        _request: Request<v1alpha::GetDaemonStatusRequest>,
    ) -> Result<Response<v1alpha::DaemonStatus>, Status> {
        Ok(Response::new(v1alpha::DaemonStatus {
            ready: true,
            tracked_repository_count: i32::try_from(self.0.workspaces.len()).unwrap_or(i32::MAX),
            active_transaction_count: i32::try_from(self.0.active.load(Ordering::SeqCst))
                .unwrap_or(i32::MAX),
        }))
    }

    async fn drain_daemon(
        &self,
        request: Request<v1alpha::DrainDaemonRequest>,
    ) -> Result<Response<v1alpha::DrainDaemonResponse>, Status> {
        let request = request.into_inner();
        if !request.expected_daemon_instance.is_empty()
            && request.expected_daemon_instance != self.0.instance
        {
            return Err(Status::failed_precondition("instance mismatch"));
        }
        let active = self.0.active.load(Ordering::SeqCst);
        if active > 0 {
            return Ok(Response::new(v1alpha::DrainDaemonResponse {
                drained: false,
                blocking_transactions: vec![format!("{active} active transaction(s)")],
            }));
        }
        self.0.shutdown.notify_waiters();
        Ok(Response::new(v1alpha::DrainDaemonResponse {
            drained: true,
            blocking_transactions: vec![],
        }))
    }
}

#[tonic::async_trait]
impl InvocationService for Services {
    async fn resolve_invocation(
        &self,
        request: Request<v1alpha::ResolveInvocationRequest>,
    ) -> Result<Response<v1alpha::Invocation>, Status> {
        let daemon = self.0.clone();
        let name = daemon.invocation_name(daemon.next_id.fetch_add(1, Ordering::SeqCst));
        let request = request.into_inner();
        let environment = request.environment.clone();
        let registry_path = daemon.registry_path.clone();
        let (invocation, wire) = blocking(&daemon, None, move || {
            invocation::resolve(&request, name, &registry_path)
        })
        .await?;
        // jj-daemon's own work for jjfsd uses the environment of the latest
        // command in a VFS workspace: one jj-daemon serves one user.
        if invocation.vfs {
            daemon.vfs.set_environment(environment);
        }
        let mut map = daemon.invocations.lock().expect("map lock");
        // Leases: drop invocations older than 10 minutes.
        map.retain(|_, inv| inv.created.elapsed() < Duration::from_secs(600));
        map.insert(wire.name.clone(), Arc::new(invocation));
        Ok(Response::new(wire))
    }
}

/// Snapshot (per policy) under the workspace lock; returns the base repo, the
/// workspace name, and the revset environment.
fn phase_a(
    daemon: &Daemon,
    invocation: &Invocation,
    policy: v1alpha::SnapshotPolicy,
    held: &mut crate::vfs::HeldNotices,
) -> Result<PhaseA, DaemonError> {
    let entry = daemon.workspaces.get(invocation)?;
    let mut workspace = daemon.workspaces.lock(&entry)?;
    let revsets = Revsets::new(&workspace, invocation)?;
    let (repo, notices) = if policy == v1alpha::SnapshotPolicy::Skip {
        let mut notices = Vec::new();
        let repo = engine::load_repo_reporting(&workspace, invocation, &mut notices)?;
        (repo, notices)
    } else {
        let (repo, info) = engine::snapshot(daemon, &mut workspace, invocation, &revsets, held)?;
        (repo, info.notices)
    };
    let name = workspace.workspace_name().to_owned();
    drop(workspace);
    Ok((entry, repo, name, revsets, notices))
}

#[tonic::async_trait]
impl QueryService for Services {
    type RunQueryStream = ReceiverStream<Result<v1alpha::RunQueryResponse, Status>>;

    async fn run_query(
        &self,
        request: Request<Streaming<v1alpha::RunQueryRequest>>,
    ) -> Result<Response<Self::RunQueryStream>, Status> {
        let mut inbound = request.into_inner();
        let first = inbound
            .next()
            .await
            .ok_or_else(|| Status::invalid_argument("empty stream"))??;
        let Some(v1alpha::run_query_request::Message::Query(query)) = first.message else {
            return Err(Status::invalid_argument("first message must be a query"));
        };
        let daemon = self.0.clone();
        let invocation = daemon
            .invocation(&query.invocation, query.workspace.as_ref())
            .map_err(Status::from)?;
        let root = invocation.workspace_root.clone();
        // Nothing is sent on it. It is dropped with this future, which tonic
        // drops when the client goes away: a query still waiting for its
        // workspace's command lock then stops waiting. The end of the
        // inbound stream says nothing, as jj sends only the query.
        let (_client_waits, client) = std::sync::mpsc::channel::<()>();
        let (notices, bytes) = blocking(&daemon.clone(), Some(root), move || {
            let gone = || {
                matches!(
                    client.try_recv(),
                    Err(std::sync::mpsc::TryRecvError::Disconnected)
                )
            };
            // The notices its snapshot handed it, which this request owns.
            let mut held = crate::vfs::HeldNotices::default();
            let result = invocation
                .with_environment(|| run_query(&daemon, &invocation, &query, &mut held, &gone));
            daemon.vfs.command_ended(held, result.is_ok());
            result
        })
        .await?;
        let chunks = rendered_chunks(bytes);
        let (tx, rx) = tokio::sync::mpsc::channel(notices.len() + chunks.len());
        for message in notices {
            tx.send(Ok(v1alpha::RunQueryResponse {
                payload: Some(v1alpha::run_query_response::Payload::Diagnostic(
                    v1alpha::Diagnostic {
                        reason: "SNAPSHOT_NOTICE".to_owned(),
                        message,
                        hints: vec![],
                    },
                )),
            }))
            .await
            .map_err(|_| Status::cancelled("client went away"))?;
        }
        for chunk in chunks {
            tx.send(Ok(v1alpha::RunQueryResponse {
                payload: Some(v1alpha::run_query_response::Payload::Rendered(chunk)),
            }))
            .await
            .map_err(|_| Status::cancelled("client went away"))?;
        }
        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

/// The most rendered bytes in one `RunQueryResponse`: well below gRPC's
/// default 4 MiB message limit, which the client keeps.
const MAX_RENDERED_CHUNK: usize = 1024 * 1024;

/// Rendered output in messages of at most [`MAX_RENDERED_CHUNK`] bytes; the
/// client writes them out in order. Empty output is still one message.
fn rendered_chunks(bytes: Vec<u8>) -> Vec<Vec<u8>> {
    if bytes.len() <= MAX_RENDERED_CHUNK {
        return vec![bytes];
    }
    bytes
        .chunks(MAX_RENDERED_CHUNK)
        .map(<[u8]>::to_vec)
        .collect()
}

/// Refuses to tell one workspace about another's transaction.
fn check_recorded_workspace(
    recorded: &v1alpha::WorkspaceRef,
    requested: &v1alpha::WorkspaceRef,
) -> Result<(), Status> {
    if recorded == requested {
        Ok(())
    } else {
        Err(DaemonError::invalid(
            reason::WORKSPACE_MISMATCH,
            "The transaction belongs to another workspace",
        )
        .into())
    }
}

/// What a begin of transaction `name` in `workspace` answers when the ledger
/// already knows the transaction: `None` if it doesn't, and the transaction
/// runs now.
fn known_result(
    known: Lookup,
    workspace: &v1alpha::WorkspaceRef,
    name: &str,
) -> Result<Option<v1alpha::TransactionResult>, Status> {
    match known {
        Lookup::Unknown => Ok(None),
        // Check the workspace first: another workspace mustn't learn whether
        // the transaction is running.
        Lookup::Running(recorded) => {
            check_recorded_workspace(&recorded, workspace)?;
            Err(DaemonError::new(
                tonic::Code::Aborted,
                reason::TRANSACTION_RUNNING,
                "A transaction with this id is running",
            )
            .into())
        }
        Lookup::Unresolved(recorded) => {
            check_recorded_workspace(&recorded, workspace)?;
            Ok(Some(unresolved_result(name)))
        }
        Lookup::Done(recorded, result) => {
            check_recorded_workspace(&recorded, workspace)?;
            Ok(Some(*result))
        }
    }
}

/// The result of a transaction that was running when jj-daemon stopped.
fn unresolved_result(name: &str) -> v1alpha::TransactionResult {
    v1alpha::TransactionResult {
        transaction: Some(v1alpha::Transaction {
            name: name.to_owned(),
            state: v1alpha::TransactionState::Unresolved.into(),
            operation_ids: vec![],
            error: Some(
                DaemonError {
                    code: tonic::Code::Unknown,
                    reason: reason::TRANSACTION_UNRESOLVED,
                    message: "jj-daemon stopped while it ran the command; it may or may not have \
                              been applied"
                        .to_owned(),
                    sources: vec![],
                    hints: vec![],
                    formatted_hints: vec![],
                    kind: None,
                }
                .to_rpc_status(),
            ),
        }),
        ..Default::default()
    }
}

fn run_query(
    daemon: &Daemon,
    invocation: &Invocation,
    query: &v1alpha::Query,
    held: &mut crate::vfs::HeldNotices,
    gone: &dyn Fn() -> bool,
) -> Result<(Vec<String>, Vec<u8>), DaemonError> {
    if query.snapshot_policy() == v1alpha::SnapshotPolicy::RecoverStale {
        // jj-daemon keeps the working copy current itself, so a jj-daemon
        // workspace is never stale.
        return Err(DaemonError::unimplemented(
            "jj-daemon workspaces are never stale; `jj workspace update-stale` is not needed",
        ));
    }
    // A VFS workspace runs one command or snapshot at a time. Only a
    // snapshot needs jjfsd.
    let command_lock = crate::vfs::command_lock(daemon, invocation);
    let _command = command_lock
        .as_deref()
        .map(|lock| {
            lock_for_command(
                daemon,
                invocation,
                lock,
                query.snapshot_policy() != v1alpha::SnapshotPolicy::Skip,
                gone,
            )
        })
        .transpose()?;
    let (_entry, repo, name, revsets, mut notices) =
        phase_a(daemon, invocation, query.snapshot_policy(), held)?;
    // The snapshot and merge notices are status lines, which stock jj drops
    // with `--quiet` (`ui.quiet`). Warnings stay.
    if invocation.settings.get_bool("ui.quiet").unwrap_or(false) {
        notices.retain(|notice| notice.starts_with(crate::vfs::flow::WARNING));
    }
    if let Some(v1alpha::query::Kind::File(file)) = &query.kind {
        if !matches!(
            file.operation,
            Some(v1alpha::file_query::Operation::Show(_))
        ) {
            return Err(DaemonError::unimplemented(
                "Only `jj file show` is supported among the file commands",
            ));
        }
        let (bytes, warnings) = query::render_file_show(&repo, &revsets, file)?;
        notices.extend(warnings);
        return Ok((notices, bytes));
    }
    with_local_tz_offset(local_tz_offset_of(query.render.as_ref()), || {
        render_query(&repo, &name, &revsets, invocation, query)
    })
    .map(|bytes| (notices, bytes))
}

/// Takes `lock`, the command lock of the invocation's workspace, waiting at
/// most [`COMMAND_LOCK_WAIT`] for it in all, and giving up when `gone`
/// returns true (the client went away). A command that `snapshots` first
/// waits briefly for jjfsd's session while jjfsd attaches again
/// ([`crate::vfs::control::Sessions::wait_for_session`]), without the lock,
/// which the attach needs; and again if the session left while it waited
/// for the lock: [`crate::vfs::control::SESSION_WAIT`] in all, not counting
/// the time on the lock. Before the
/// lock is taken, nothing has changed, so a command that gives up can run
/// again. Call from a blocking thread of jj-daemon's runtime.
fn lock_for_command<'a>(
    daemon: &Daemon,
    invocation: &Invocation,
    lock: &'a CommandLock,
    snapshots: bool,
    gone: &dyn Fn() -> bool,
) -> Result<CommandGuard<'a>, DaemonError> {
    let wait = daemon
        .vfs
        .command_lock_wait
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .unwrap_or(COMMAND_LOCK_WAIT);
    let key = crate::vfs::flow::key_of_invocation(invocation);
    let started = Instant::now();
    let not_taken = |not_taken| match not_taken {
        NotTaken::Busy => {
            let waited = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
            crate::vfs::busy(
                &key,
                Duration::from_millis(waited),
                "Run the command again once they finish.",
            )
        }
        // No one gets this answer.
        NotTaken::Gone => DaemonError::new(
            tonic::Code::Cancelled,
            "CLIENT_GONE",
            "The client went away while the command waited for the commands and snapshots before \
             it",
        ),
    };
    if !snapshots {
        return daemon
            .stats
            .lock_command_within(lock, wait, gone)
            .map_err(not_taken);
    }
    let sessions = &daemon.vfs.sessions;
    // Only the waits for jjfsd count against the session wait, and only the
    // takes of the lock against `wait`: a command queued behind a long one
    // still waits for jjfsd when it gets the lock.
    let mut session_left = sessions.session_wait();
    let mut locked = Duration::ZERO;
    loop {
        let waiting = Instant::now();
        sessions.wait_for_session(&key, waiting + session_left, gone);
        session_left = session_left.saturating_sub(waiting.elapsed());
        let taking = Instant::now();
        let rest = Wait {
            budget: wait.budget.saturating_sub(locked),
            ceiling: wait.ceiling.saturating_sub(locked),
        };
        let guard = daemon
            .stats
            .lock_command_within(lock, rest, gone)
            .map_err(&not_taken)?;
        locked += taking.elapsed();
        // Checked under the command lock, which comes before the session
        // maps in the lock order.
        if session_left.is_zero() || !sessions.reattaching(&key) {
            return Ok(guard);
        }
        // The session left while the command waited for the lock: the
        // attach that brings the new one needs it.
        drop(guard);
    }
}

/// jj's diff format flags for a `DiffQuery` (parsed daemon-side by jj's own
/// `DiffFormatArgs`).
fn diff_flags(diff: &v1alpha::DiffQuery) -> Vec<String> {
    let mut flags: Vec<String> = diff
        .formats()
        .filter_map(|f| match f {
            v1alpha::DiffFormat::Summary => Some("--summary"),
            v1alpha::DiffFormat::Stat => Some("--stat"),
            v1alpha::DiffFormat::Types => Some("--types"),
            v1alpha::DiffFormat::NameOnly => Some("--name-only"),
            v1alpha::DiffFormat::Git => Some("--git"),
            v1alpha::DiffFormat::ColorWords => Some("--color-words"),
            _ => None,
        })
        .map(str::to_owned)
        .collect();
    if diff.context_lines >= 0 {
        flags.push(format!("--context={}", diff.context_lines));
    }
    flags
}

fn render_query(
    repo: &Arc<jj_lib::repo::ReadonlyRepo>,
    name: &WorkspaceNameBuf,
    revsets: &Revsets,
    invocation: &Invocation,
    query: &v1alpha::Query,
) -> Result<Vec<u8>, DaemonError> {
    let render = render_of(query.render.as_ref());
    match &query.kind {
        Some(v1alpha::query::Kind::Log(log)) if log.show => {
            let text = match log.revisions.as_ref().and_then(|r| r.selector.as_ref()) {
                Some(v1alpha::revision_set::Selector::Revset(text)) => text.clone(),
                _ => "@".to_owned(),
            };
            let template = query
                .render
                .as_ref()
                .map(|o| o.template.as_str())
                .filter(|t| !t.is_empty());
            let flags = log.patch.as_ref().map(diff_flags);
            query::render_show(
                repo,
                revsets,
                invocation,
                &render,
                &text,
                template,
                flags.as_deref(),
                log.reversed,
            )
        }
        Some(v1alpha::query::Kind::Log(log)) => {
            let revisions = match log.revisions.as_ref().and_then(|r| r.selector.as_ref()) {
                Some(v1alpha::revision_set::Selector::Revset(text)) => vec![text.clone()],
                _ => vec![],
            };
            let options = query.render.clone().unwrap_or_default();
            let args = query::LogArgs {
                revisions,
                template: (!options.template.is_empty()).then(|| options.template.clone()),
                limit: (log.limit > 0).then(|| usize::try_from(log.limit).unwrap_or(usize::MAX)),
                no_graph: !options.graph,
                reversed: log.reversed,
            };
            query::render_log(
                repo,
                revsets,
                &invocation.config,
                &invocation.settings,
                &render,
                &args,
            )
        }
        Some(v1alpha::query::Kind::Status(_)) => query::render_status(
            repo,
            revsets,
            &invocation.config,
            &invocation.settings,
            &render,
            name,
        ),
        Some(v1alpha::query::Kind::OperationLog(op_log)) => {
            let options = query.render.as_ref();
            let template = options
                .map(|o| o.template.as_str())
                .filter(|t| !t.is_empty());
            query::render_op_log(
                repo,
                invocation,
                &render,
                (op_log.limit > 0).then(|| usize::try_from(op_log.limit).unwrap_or(usize::MAX)),
                template,
                options.is_none_or(|o| o.graph),
            )
        }
        Some(v1alpha::query::Kind::Diff(diff)) => {
            let commit_of = |tree: Option<&v1alpha::TreeRef>| -> Result<Commit, DaemonError> {
                match tree.and_then(|t| t.source.as_ref()) {
                    Some(v1alpha::tree_ref::Source::CommitTree(v1alpha::CommitSelector {
                        selector: Some(v1alpha::commit_selector::Selector::Revset(text)),
                    })) => revsets.single(repo.as_ref(), text),
                    _ => Err(DaemonError::unimplemented(
                        "diff source must be a commit revset in the demo",
                    )),
                }
            };
            let to = commit_of(diff.destination.as_ref())?;
            let (from_tree, pairs) = if diff.source.is_some() {
                let from = commit_of(diff.source.as_ref())?;
                (from.tree(), vec![(from.id().clone(), to.id().clone())])
            } else {
                let parents = to.parents().block_on().map_err(DaemonError::internal)?;
                let tree = jj_lib::rewrite::merge_commit_trees(repo.as_ref(), &parents)
                    .block_on()
                    .map_err(DaemonError::internal)?;
                (
                    tree,
                    parents
                        .iter()
                        .map(|p| (p.id().clone(), to.id().clone()))
                        .collect(),
                )
            };
            let flags = diff_flags(diff);
            query::render_diff(
                repo,
                revsets,
                invocation,
                &render,
                (&from_tree, &to.tree()),
                &pairs,
                &flags,
            )
        }
        _ => Err(DaemonError::unimplemented(
            "query kind not implemented in the demo daemon",
        )),
    }
}

#[tonic::async_trait]
impl TransactionService for Services {
    type ExecuteTransactionStream =
        ReceiverStream<Result<v1alpha::ExecuteTransactionResponse, Status>>;

    async fn execute_transaction(
        &self,
        request: Request<Streaming<v1alpha::ExecuteTransactionRequest>>,
    ) -> Result<Response<Self::ExecuteTransactionStream>, Status> {
        let mut inbound = request.into_inner();
        let first = inbound
            .next()
            .await
            .ok_or_else(|| Status::invalid_argument("empty stream"))??;
        let Some(v1alpha::execute_transaction_request::Message::Begin(spec)) = first.message else {
            return Err(Status::invalid_argument("first message must be begin"));
        };
        let daemon = self.0.clone();
        let invocation = daemon
            .invocation(&spec.invocation, spec.workspace.as_ref())
            .map_err(Status::from)?;
        let name = format!("transactions/{}", spec.transaction_id);
        let workspace = invocation.workspace.clone();
        // A transaction runs at most once: a repeated begin gets what the
        // ledger knows instead.
        let known = daemon
            .ledger
            .begin(&spec.transaction_id, &workspace)
            .map_err(Status::from)?;
        let known_result = known_result(known, &workspace, &name)?;
        if let Some(result) = known_result {
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            tx.send(Ok(v1alpha::ExecuteTransactionResponse {
                message: Some(v1alpha::execute_transaction_response::Message::Result(
                    result,
                )),
            }))
            .await
            .ok();
            return Ok(Response::new(ReceiverStream::new(rx)));
        }
        let (out_tx, out_rx) = tokio::sync::mpsc::channel(16);
        out_tx
            .send(Ok(v1alpha::ExecuteTransactionResponse {
                message: Some(v1alpha::execute_transaction_response::Message::Accepted(
                    v1alpha::Transaction {
                        name: name.clone(),
                        state: v1alpha::TransactionState::Running.into(),
                        operation_ids: vec![],
                        error: None,
                    },
                )),
            }))
            .await
            .ok();
        // Interaction answers flow from the inbound stream to the blocking
        // thread through a std channel.
        let (answer_tx, answer_rx) = mpsc::channel::<v1alpha::InteractionResult>();
        tokio::spawn(async move {
            while let Some(Ok(message)) = inbound.next().await {
                if let Some(v1alpha::execute_transaction_request::Message::InteractionResult(
                    result,
                )) = message.message
                    && answer_tx.send(result).is_err()
                {
                    break;
                }
            }
        });
        let running = run_transaction(
            daemon,
            invocation,
            spec,
            workspace,
            out_tx.clone(),
            answer_rx,
        );
        tokio::spawn(
            async move {
                let result = running.await;
                out_tx
                    .send(Ok(v1alpha::ExecuteTransactionResponse {
                        message: Some(v1alpha::execute_transaction_response::Message::Result(
                            result,
                        )),
                    }))
                    .await
                    .ok();
            }
            // In the request's span, which so ends with the transaction.
            .instrument(tracing::Span::current()),
        );
        Ok(Response::new(ReceiverStream::new(out_rx)))
    }

    async fn get_transaction(
        &self,
        request: Request<v1alpha::GetTransactionRequest>,
    ) -> Result<Response<v1alpha::Transaction>, Status> {
        let request = request.into_inner();
        let name = request.name;
        let id = name.strip_prefix("transactions/").unwrap_or(&name);
        let workspace = request
            .workspace
            .ok_or_else(|| Status::invalid_argument("workspace is required"))?;
        let transaction = match self.0.ledger.lookup(id).map_err(Status::from)? {
            Lookup::Unknown => {
                return Err(DaemonError::not_found(
                    reason::TRANSACTION_NOT_FOUND,
                    format!("jj-daemon has no record of {name}"),
                )
                .into());
            }
            // Check the workspace first: another workspace mustn't learn
            // whether the transaction is running.
            Lookup::Running(recorded) => {
                check_recorded_workspace(&recorded, &workspace)?;
                v1alpha::Transaction {
                    name,
                    state: v1alpha::TransactionState::Running.into(),
                    operation_ids: vec![],
                    error: None,
                }
            }
            Lookup::Unresolved(recorded) => {
                check_recorded_workspace(&recorded, &workspace)?;
                unresolved_result(&name).transaction.unwrap_or_default()
            }
            Lookup::Done(recorded, result) => {
                check_recorded_workspace(&recorded, &workspace)?;
                result.transaction.unwrap_or_default()
            }
        };
        Ok(Response::new(transaction))
    }

    async fn cancel_transaction(
        &self,
        _request: Request<v1alpha::CancelTransactionRequest>,
    ) -> Result<Response<v1alpha::Transaction>, Status> {
        Err(Status::unimplemented(
            "cancellation: close the stream instead (demo daemon)",
        ))
    }
}

/// How far a transaction got with publishing its operation. If its work
/// panics, this decides what the result says.
#[derive(Debug, Default)]
enum Progress {
    /// Not published: nothing was applied.
    #[default]
    NotPublished,
    /// Publishing now: the operation may or may not be in the operation log.
    Publishing,
    /// Published.
    Published {
        operation_ids: Vec<Vec<u8>>,
        outcome: v1alpha::IntegrationOutcome,
    },
}

/// Runs the transaction `spec`, which the ledger began, on a blocking thread;
/// records its result in the ledger and returns it. The transaction counts as
/// active from the call until its result is recorded, so that a drain doesn't
/// stop jj-daemon while the result is being written.
fn run_transaction(
    daemon: Arc<Daemon>,
    invocation: Arc<Invocation>,
    spec: v1alpha::TransactionSpec,
    workspace: v1alpha::WorkspaceRef,
    out: tokio::sync::mpsc::Sender<Result<v1alpha::ExecuteTransactionResponse, Status>>,
    answers: mpsc::Receiver<v1alpha::InteractionResult>,
) -> impl Future<Output = v1alpha::TransactionResult> {
    daemon.active.fetch_add(1, Ordering::SeqCst);
    async move {
        // Counted until the result is recorded. This future runs on a task
        // that is never aborted, so it is dropped only when the runtime shuts
        // down; if that happens while it awaits the blocking work, the gauge
        // goes down while the work may still run, `active` stays raised, and
        // the ledger has no result for the transaction.
        let running = daemon.stats.transaction();
        let name = format!("transactions/{}", spec.transaction_id);
        let transaction_id = spec.transaction_id.clone();
        let progress = Arc::new(Mutex::new(Progress::default()));
        let work = {
            let daemon = daemon.clone();
            let progress = progress.clone();
            move || {
                #[cfg(test)]
                {
                    let pause = daemon.pause_work.lock().unwrap().take();
                    if let Some(pause) = pause {
                        pause();
                    }
                }
                let mut interact = |request: v1alpha::InteractionRequest| -> InteractionReply {
                    let message =
                        v1alpha::execute_transaction_response::Message::Interaction(request);
                    out.blocking_send(Ok(v1alpha::ExecuteTransactionResponse {
                        message: Some(message),
                    }))
                    .map_err(|_| {
                        DaemonError::precondition("INTERACTION_CANCELLED", "client went away")
                    })?;
                    answers.recv_timeout(INTERACTION_TIMEOUT).map_err(|_| {
                        DaemonError::precondition("INTERACTION_DEADLINE", "no answer from client")
                    })
                };
                // The notices its snapshot handed it, which this request
                // owns.
                let mut held = crate::vfs::HeldNotices::default();
                let result =
                    with_local_tz_offset(local_tz_offset_of(spec.report_render.as_ref()), || {
                        invocation.with_environment(|| {
                            execute(
                                &daemon,
                                &invocation,
                                &spec,
                                &progress,
                                &mut interact,
                                &mut held,
                            )
                        })
                    });
                daemon.vfs.command_ended(held, result.is_ok());
                result
            }
        };
        let outcome = tokio::task::spawn_blocking(crate::telemetry::in_current_span(work)).await;
        let progress = std::mem::take(
            &mut *progress
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        let result = finished_result(&name, outcome, progress);
        let (result, written) = daemon.ledger.finish(&transaction_id, &workspace, result);
        drop(running);
        daemon.active.fetch_sub(1, Ordering::SeqCst);
        if let Err(err) = written {
            // The client still gets the result, and so does a later
            // GetTransaction to this jj-daemon, but not after a restart.
            eprintln!("jj-daemon: cannot record transaction {transaction_id}: {err}");
        }
        result
    }
}

/// The result of transaction `name`, from what its work returned and how far
/// it got with publishing.
///
/// Once the operation is published, nothing may turn the result into a
/// failure: a client that retried would run the command twice. So a panic
/// or an error after the publish leaves the transaction
/// `SUCCEEDED_WITH_ERRORS`, with the operation ids, and a panic or an error
/// during the publish leaves it `UNRESOLVED`: the operation may already be a
/// head.
fn finished_result(
    name: &str,
    outcome: Result<Result<v1alpha::TransactionResult, DaemonError>, tokio::task::JoinError>,
    progress: Progress,
) -> v1alpha::TransactionResult {
    let (err, cause) = match outcome {
        Ok(Ok(mut result)) => {
            if let Some(transaction) = result.transaction.as_mut() {
                transaction.name = name.to_owned();
            }
            return result;
        }
        Ok(Err(err)) => {
            let cause = err.message.clone();
            (err, cause)
        }
        // A panic while holding a workspace mutex poisons it, and the next
        // `WorkspaceCache::lock` evicts exactly that entry; other entries stay
        // valid.
        Err(join_error) => (
            DaemonError::internal(format!("request panicked: {join_error}")),
            join_error.to_string(),
        ),
    };
    match progress {
        // Nothing was published.
        Progress::NotPublished => v1alpha::TransactionResult {
            integration_outcome: v1alpha::IntegrationOutcome::Unspecified.into(),
            transaction: Some(v1alpha::Transaction {
                name: name.to_owned(),
                state: v1alpha::TransactionState::Failed.into(),
                operation_ids: vec![],
                error: Some(err.to_rpc_status()),
            }),
            step_outputs: vec![],
            report: None,
        },
        Progress::Publishing => {
            let mut result = unresolved_result(name);
            if let Some(transaction) = result.transaction.as_mut() {
                transaction.error = Some(
                    DaemonError {
                        code: tonic::Code::Unknown,
                        reason: reason::TRANSACTION_UNRESOLVED,
                        message: format!(
                            "jj-daemon failed while it published the operation ({cause}); it may \
                             or may not have been applied"
                        ),
                        ..err
                    }
                    .to_rpc_status(),
                );
            }
            result
        }
        Progress::Published {
            operation_ids,
            outcome,
        } => v1alpha::TransactionResult {
            integration_outcome: outcome.into(),
            transaction: Some(v1alpha::Transaction {
                name: name.to_owned(),
                state: v1alpha::TransactionState::SucceededWithErrors.into(),
                operation_ids,
                error: Some(
                    DaemonError {
                        message: format!(
                            "The operation was published, but jj-daemon failed after publishing \
                             it: {cause}"
                        ),
                        ..err
                    }
                    .to_rpc_status(),
                ),
            }),
            step_outputs: vec![],
            report: None,
        },
    }
}

/// Resolved value of a step.
#[derive(Clone, Default)]
struct StepValue {
    commit: Option<CommitId>,
    commits: Vec<CommitId>,
}

struct Context<'a> {
    base: &'a Arc<jj_lib::repo::ReadonlyRepo>,
    revsets: &'a Revsets,
    outputs: &'a [StepValue],
}

impl Context<'_> {
    fn commit(&self, selector: Option<&v1alpha::CommitSelector>) -> Result<Commit, DaemonError> {
        let selector = selector
            .and_then(|s| s.selector.as_ref())
            .ok_or_else(|| DaemonError::invalid("SELECTOR_REQUIRED", "commit selector required"))?;
        match selector {
            v1alpha::commit_selector::Selector::Revset(text) => {
                self.revsets.single(self.base.as_ref(), text)
            }
            v1alpha::commit_selector::Selector::CommitId(bytes) => self
                .base
                .store()
                .get_commit(&CommitId::new(bytes.clone()))
                .map_err(DaemonError::internal),
            v1alpha::commit_selector::Selector::StepOutput(output) => {
                let id = self.step_commit(output)?;
                self.base
                    .store()
                    .get_commit(&id)
                    .map_err(DaemonError::internal)
            }
        }
    }

    fn step_commit(&self, output: &v1alpha::StepOutputRef) -> Result<CommitId, DaemonError> {
        let index = usize::try_from(output.step_index).map_err(DaemonError::internal)?;
        self.outputs
            .get(index)
            .and_then(|value| value.commit.clone())
            .ok_or_else(|| {
                DaemonError::invalid("STEP_OUTPUT", format!("step {index} produced no commit"))
            })
    }

    fn commits(&self, set: Option<&v1alpha::RevisionSet>) -> Result<Vec<Commit>, DaemonError> {
        let selector = set
            .and_then(|s| s.selector.as_ref())
            .ok_or_else(|| DaemonError::invalid("SELECTOR_REQUIRED", "revision set required"))?;
        let ids: Vec<CommitId> = match selector {
            v1alpha::revision_set::Selector::Revset(text) => {
                self.revsets.evaluate(self.base.as_ref(), text)?
            }
            v1alpha::revision_set::Selector::CommitIds(list) => list
                .commit_ids
                .iter()
                .map(|b| CommitId::new(b.clone()))
                .collect(),
            v1alpha::revision_set::Selector::StepOutput(output) => vec![self.step_commit(output)?],
            v1alpha::revision_set::Selector::Revsets(list) => {
                // jj-cli's `resolve_revsets_ordered`.
                let mut ids = indexmap::IndexSet::new();
                for text in &list.revsets {
                    ids.extend(self.revsets.evaluate(self.base.as_ref(), text)?);
                }
                ids.into_iter().collect()
            }
        };
        ids.iter()
            .map(|id| {
                self.base
                    .store()
                    .get_commit(id)
                    .map_err(DaemonError::internal)
            })
            .collect()
    }

    /// The commits of `set`, as new parents: like stock jj
    /// (`compute_commit_location`), at least one, or a user error. jj-lib
    /// asserts that a commit has parents. Send `Revsets` to keep the order
    /// of the arguments, as stock jj does.
    fn parents(&self, set: Option<&v1alpha::RevisionSet>) -> Result<Vec<Commit>, DaemonError> {
        let parents = self.commits(set)?;
        if parents.is_empty() {
            return Err(DaemonError::invalid(
                "NO_PARENTS",
                "No revisions found to use as parent",
            ));
        }
        Ok(parents)
    }
}

/// jj-cli's `join_message_paragraphs` (complete each paragraph's newline,
/// blank line between paragraphs).
fn join_paragraphs(paragraphs: &[String]) -> String {
    paragraphs
        .iter()
        .map(|p| {
            if p.is_empty() || p.ends_with('\n') {
                p.clone()
            } else {
                format!("{p}\n")
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// The description a step sets. `draft` renders the text the editor opens
/// with, if the description comes from the editor.
fn description(
    spec: Option<&v1alpha::DescriptionSpec>,
    draft: &dyn Fn() -> Result<String, DaemonError>,
    step_index: i32,
    interact: &mut dyn FnMut(v1alpha::InteractionRequest) -> InteractionReply,
) -> Result<Option<String>, DaemonError> {
    let Some(source) = spec.and_then(|s| s.source.as_ref()) else {
        return Ok(None);
    };
    Ok(Some(match source {
        v1alpha::description_spec::Source::Keep(_) => return Ok(None),
        v1alpha::description_spec::Source::MessageParagraphs(p) => join_paragraphs(&p.paragraphs),
        v1alpha::description_spec::Source::Exact(text) => text.clone(),
        v1alpha::description_spec::Source::Editor(editor) => {
            let mut initial = String::new();
            if !editor.intro.is_empty() {
                initial = format!("JJ: {}\n", editor.intro);
            }
            initial.push_str(&draft()?);
            let answer = interact(v1alpha::InteractionRequest {
                interaction_id: format!("edit-{step_index}"),
                step_index,
                kind: Some(v1alpha::interaction_request::Kind::EditText(
                    v1alpha::EditText {
                        initial_text: initial,
                        file_name_hint: "description.jjdescription".to_owned(),
                    },
                )),
            })?;
            match answer.result {
                Some(v1alpha::interaction_result::Result::Text(text)) => {
                    jj_cli::description_util::cleanup_description_lines(text.lines())
                }
                _ => {
                    return Err(DaemonError::precondition(
                        "INTERACTION_CANCELLED",
                        "editor was aborted",
                    ));
                }
            }
        }
        _ => {
            return Err(DaemonError::unimplemented(
                "description source not implemented in the demo daemon",
            ));
        }
    }))
}

/// Whether the description comes from the editor.
fn is_editor(spec: Option<&v1alpha::DescriptionSpec>) -> bool {
    matches!(
        spec.and_then(|s| s.source.as_ref()),
        Some(v1alpha::description_spec::Source::Editor(_))
    )
}

/// The description a step sets without the editor (`-m` or exact text).
fn preset_description(spec: Option<&v1alpha::DescriptionSpec>) -> Option<String> {
    match spec.and_then(|s| s.source.as_ref())? {
        v1alpha::description_spec::Source::MessageParagraphs(p) => {
            Some(join_paragraphs(&p.paragraphs))
        }
        v1alpha::description_spec::Source::Exact(text) => Some(text.clone()),
        _ => None,
    }
}

/// Adds the trailers of `templates.commit_trailers` to the description
/// `builder` holds, as stock jj commit, describe and new do: if `spec` asks
/// for them, and the description isn't empty or the editor opens next (the
/// first trailer would become the subject, and an undescribed commit can be
/// discarded).
fn add_trailers(
    templates: &query::CommitTemplates<'_>,
    spec: Option<&v1alpha::DescriptionSpec>,
    builder: &mut jj_lib::commit_builder::DetachedCommitBuilder,
) -> Result<(), DaemonError> {
    let Some(spec) = spec.filter(|spec| spec.add_trailers) else {
        return Ok(());
    };
    if !is_editor(Some(spec)) && builder.description().is_empty() {
        return Ok(());
    }
    let temp = builder
        .write_hidden()
        .block_on()
        .map_err(DaemonError::internal)?;
    if let Some(text) = templates.add_trailers(&temp)? {
        builder.set_description(text);
    }
    Ok(())
}

fn names_symbol(names: &[String]) -> String {
    names.join(", ")
}

/// Executes one transaction: phase A (snapshot, locked), phase B (steps, no
/// lock, may interact), phase C (publish + working-copy update, locked).
#[expect(clippy::too_many_lines)]
fn execute(
    daemon: &Arc<Daemon>,
    invocation: &Invocation,
    spec: &v1alpha::TransactionSpec,
    progress: &Mutex<Progress>,
    interact: &mut dyn FnMut(v1alpha::InteractionRequest) -> InteractionReply,
    held: &mut crate::vfs::HeldNotices,
) -> Result<v1alpha::TransactionResult, DaemonError> {
    let kind = spec.command();
    if kind == v1alpha::CommandKind::Custom
        && engine::RESERVED_PREFIXES
            .iter()
            .any(|p| spec.custom_description.starts_with(p))
    {
        return Err(DaemonError::invalid(
            "RESERVED_DESCRIPTION",
            "custom description uses a reserved prefix",
        ));
    }
    // A VFS workspace runs one command or snapshot at a time, from the
    // snapshot to the publish. Only a command that snapshots needs jjfsd;
    // one that doesn't never checks out either. A command that gives up
    // waiting returns before phase A, with nothing published.
    let command_lock = crate::vfs::command_lock(daemon, invocation);
    let command = command_lock
        .as_deref()
        // A transaction outlives its client's connection: jj reconnects and
        // asks for its result under the same id.
        .map(|lock| {
            lock_for_command(
                daemon,
                invocation,
                lock,
                spec.snapshot_policy() != v1alpha::SnapshotPolicy::Skip,
                &|| false,
            )
        })
        .transpose()?;
    // While the user edits a description, the commands waiting for the lock
    // don't count the time against their wait.
    let mut interact_marked = |request: v1alpha::InteractionRequest| {
        let _interacting = matches!(
            request.kind,
            Some(v1alpha::interaction_request::Kind::EditText(_))
        )
        .then(|| command.as_ref().map(CommandGuard::interacting))
        .flatten();
        interact(request)
    };
    let interact: &mut dyn FnMut(v1alpha::InteractionRequest) -> InteractionReply =
        &mut interact_marked;
    // Phase A.
    let (entry, base, ws_name, revsets, notices) =
        phase_a(daemon, invocation, spec.snapshot_policy(), held)?;
    if !spec.expected_operation_id.is_empty()
        && spec.expected_operation_id != base.op_id().as_bytes()
    {
        return Err(DaemonError::new(
            tonic::Code::Aborted,
            "HEAD_MOVED",
            "The repository changed since it was observed",
        ));
    }
    let old_wc: Option<CommitId> = base.view().get_wc_commit_id(&ws_name).cloned();
    if kind == v1alpha::CommandKind::Commit && old_wc.is_none() {
        return Err(DaemonError::precondition(
            "NO_WORKING_COPY",
            "This command requires a working copy",
        ));
    }
    // Stock jj commit reads `experimental-advance-branches` before it opens
    // the editor, so an invalid pattern fails first.
    // Command status lines, rendered like jj-cli does: against the base repo
    // (abandon, undo) or the transaction's repo (bookmarks). The warnings of
    // the advance-bookmarks patterns come first, as in stock jj.
    let mut base_lines: Vec<query::ReportLine> = Vec::new();
    let commit_advance_matcher = if kind == v1alpha::CommandKind::Commit {
        Some(engine::advance_bookmarks_matcher(
            &invocation.settings,
            &mut base_lines,
        )?)
    } else {
        None
    };
    // The templates of the commits the steps write, parsed once for all.
    let templates_cell = std::cell::OnceCell::new();
    let commit_templates =
        query::CommitTemplates::new(&base, &revsets, &invocation.config, &templates_cell);
    // Phase B.
    let mut tx = engine::start_transaction(&base, invocation, &ws_name);
    let mut outputs: Vec<StepValue> = Vec::with_capacity(spec.steps.len());
    let mut description_subject: Vec<CommitId> = Vec::new();
    let mut bookmark_desc: Option<String> = None;
    let mut undo_parent: Option<String> = None;
    let mut rebase_desc: Option<String> = None;
    // Commands that stop early without a transaction (e.g. "No revisions to
    // rebase.") print no "Nothing changed." line, as in jj.
    let mut early_exit = false;
    let mut tx_lines: Vec<query::ReportLine> = Vec::new();
    // `jj file untrack`: the files jjfsd keeps on disk at the checkout of the
    // new `@`, and whether the command reports the working copy (stock's
    // doesn't).
    let mut keep_paths: Vec<String> = Vec::new();
    let mut untracked = false;
    for (index, step) in spec.steps.iter().enumerate() {
        let step_index = i32::try_from(index).map_err(DaemonError::internal)?;
        let context = Context {
            base: &base,
            revsets: &revsets,
            outputs: &outputs,
        };
        let action = step
            .action
            .as_ref()
            .and_then(|a| a.action.as_ref())
            .ok_or_else(|| DaemonError::invalid("ACTION_REQUIRED", "step without action"))?;
        let value = match action {
            v1alpha::action::Action::Rewrite(rewrite) => {
                let commits = context.commits(rewrite.commits.as_ref())?;
                // As `jj describe` does: no transaction, and no "Nothing
                // changed."
                if commits.is_empty() && kind == v1alpha::CommandKind::Describe {
                    base_lines.push(query::ReportLine::Text(
                        "No revisions to describe.".to_owned(),
                    ));
                    early_exit = true;
                }
                if kind != v1alpha::CommandKind::Commit && !spec.ignore_immutable {
                    revsets.check_rewritable(
                        base.as_ref(),
                        &commits.iter().map(|c| c.id().clone()).collect::<Vec<_>>(),
                    )?;
                }
                let mut value = StepValue::default();
                let spec_description = rewrite.description.as_ref();
                // As stock jj describe: a broken trailers template fails
                // even when no description gets trailers (`-m ""`).
                if kind == v1alpha::CommandKind::Describe
                    && !commits.is_empty()
                    && spec_description.is_some_and(|spec| spec.add_trailers)
                {
                    commit_templates.check_trailers()?;
                }
                let from_editor = is_editor(spec_description);
                for commit in &commits {
                    description_subject.push(commit.id().clone());
                    // As stock jj describe and commit: the new description,
                    // then the trailers, then the editor, which opens on a
                    // hidden commit with that description.
                    let mut builder = tx.repo_mut().rewrite_commit(commit).block_on().detach();
                    if let Some(text) = preset_description(spec_description) {
                        builder.set_description(text);
                    }
                    add_trailers(&commit_templates, spec_description, &mut builder)?;
                    let draft = || {
                        let temp = builder
                            .write_hidden()
                            .block_on()
                            .map_err(DaemonError::internal)?;
                        query::render_draft_description(&base, &revsets, &invocation.config, &temp)
                    };
                    let edited = description(spec_description, &draft, step_index, interact)?;
                    let new_description = if from_editor {
                        edited.unwrap_or_default()
                    } else {
                        builder.description().to_owned()
                    };
                    // As stock jj commit, after the editor.
                    if kind == v1alpha::CommandKind::Commit
                        && from_editor
                        && new_description.is_empty()
                    {
                        base_lines.push(query::ReportLine::Hint(
                            "The commit message was left empty.\nIf this was not intentional, run \
                             `jj undo` to restore the previous state.\nOr run `jj desc @-` to add \
                             a description to the parent commit."
                                .to_owned(),
                        ));
                    }
                    // As stock jj describe: a commit whose description doesn't
                    // change isn't rewritten (descriptions are all this step
                    // changes so far).
                    if !rewrite.force_rewrite && new_description == commit.description() {
                        value.commits.push(commit.id().clone());
                        value.commit.get_or_insert(commit.id().clone());
                        continue;
                    }
                    builder.set_description(new_description);
                    let new_commit = builder
                        .write(tx.repo_mut())
                        .block_on()
                        .map_err(DaemonError::internal)?;
                    value.commits.push(new_commit.id().clone());
                    value.commit.get_or_insert(new_commit.id().clone());
                }
                value
            }
            v1alpha::action::Action::NewCommit(new_commit) => {
                let location = new_commit.location.clone().unwrap_or_default();
                if location.insert_after.is_some() || location.insert_before.is_some() {
                    return Err(DaemonError::unimplemented(
                        "new -A/-B is not in the demo daemon",
                    ));
                }
                let parents = if location.onto.is_some() {
                    context.parents(location.onto.as_ref())?
                } else {
                    vec![context.commit(Some(&v1alpha::CommitSelector {
                        selector: Some(v1alpha::commit_selector::Selector::Revset("@".to_owned())),
                    }))?]
                };
                let mut_repo = tx.repo_mut();
                let tree = match new_commit.tree.as_ref().and_then(|t| t.source.as_ref()) {
                    Some(v1alpha::tree_ref::Source::CommitTree(selector)) => {
                        context.commit(Some(selector))?.tree()
                    }
                    _ => {
                        // Parents produced by earlier steps live in the tx.
                        let parent_commits: Vec<Commit> = parents
                            .iter()
                            .map(|p| {
                                mut_repo
                                    .store()
                                    .get_commit(p.id())
                                    .map_err(DaemonError::internal)
                            })
                            .collect::<Result<_, _>>()?;
                        engine::merged_parent_tree(mut_repo, &parent_commits)?
                    }
                };
                // A new commit has nothing to show in the editor yet.
                let draft = || {
                    Ok(
                        "JJ: Lines starting with \"JJ:\" (like this one) will be removed.\n"
                            .to_owned(),
                    )
                };
                let spec_description = new_commit.description.as_ref();
                // One builder, as in stock jj new: the trailers see the
                // change id the commit gets.
                let mut builder = tx
                    .repo_mut()
                    .new_commit(parents.iter().map(|p| p.id().clone()).collect(), tree)
                    .detach();
                if let Some(text) = preset_description(spec_description) {
                    builder.set_description(text);
                }
                add_trailers(&commit_templates, spec_description, &mut builder)?;
                let edited = description(spec_description, &draft, step_index, interact)?;
                if is_editor(spec_description) {
                    builder.set_description(edited.unwrap_or_default());
                }
                // Without a description, as stock jj new without -m:
                // `templates.new_description`, then the trailers. Whatever
                // the command, for a client that sends an empty description
                // where it wants none (as jj commit for its new `@`). An
                // older client's jj commit sends none, so for it only jj new
                // gets the template.
                if spec_description.is_none()
                    && (spec.uniform_default_description || kind == v1alpha::CommandKind::New)
                {
                    let temp = builder
                        .write_hidden()
                        .block_on()
                        .map_err(DaemonError::internal)?;
                    if let Some(text) = commit_templates.render_new_description(&temp)? {
                        builder.set_description(text);
                        add_trailers(
                            &commit_templates,
                            Some(&v1alpha::DescriptionSpec {
                                add_trailers: true,
                                ..Default::default()
                            }),
                            &mut builder,
                        )?;
                    }
                }
                let commit = builder
                    .write(tx.repo_mut())
                    .block_on()
                    .map_err(DaemonError::internal)?;
                StepValue {
                    commit: Some(commit.id().clone()),
                    commits: vec![commit.id().clone()],
                }
            }
            v1alpha::action::Action::SetWorkingCopy(set_wc) => {
                let target = context.commit(set_wc.commit.as_ref())?;
                if kind == v1alpha::CommandKind::Edit && !spec.ignore_immutable {
                    revsets.check_rewritable(base.as_ref(), std::slice::from_ref(target.id()))?;
                }
                // As `jj edit` does: no transaction, and no "Nothing changed."
                let already_editing = kind == v1alpha::CommandKind::Edit
                    && matches!(
                        set_wc.workspaces,
                        None | Some(v1alpha::set_working_copy_action::Workspaces::Current(_))
                    )
                    && old_wc.as_ref() == Some(target.id());
                if already_editing {
                    base_lines.push(query::ReportLine::Text(
                        "Already editing that commit.".to_owned(),
                    ));
                    early_exit = true;
                }
                description_subject.push(target.id().clone());
                let target = tx
                    .repo_mut()
                    .store()
                    .get_commit(target.id())
                    .map_err(DaemonError::internal)?;
                let names: Vec<WorkspaceNameBuf> = match &set_wc.workspaces {
                    Some(v1alpha::set_working_copy_action::Workspaces::AllEditing(selector)) => {
                        let edited = context.commit(Some(selector))?;
                        base.view().workspaces_for_wc_commit_id(edited.id())
                    }
                    Some(v1alpha::set_working_copy_action::Workspaces::Named(name)) => {
                        vec![name.as_str().into()]
                    }
                    _ => vec![ws_name.clone()],
                };
                let names = if already_editing { vec![] } else { names };
                for name in names {
                    if set_wc.mode() == v1alpha::WorkingCopyMode::CheckOut {
                        tx.repo_mut()
                            .check_out(name, &target)
                            .block_on()
                            .map_err(DaemonError::internal)?;
                    } else {
                        engine::edit_workspace(tx.repo_mut(), name, &target)?;
                    }
                }
                StepValue::default()
            }
            v1alpha::action::Action::SetTracking(tracking) => {
                // Only `jj file untrack`, only in a VFS workspace: jjfsd must
                // keep the files on disk (see `vfs::untrack`).
                if tracking.track {
                    return Err(DaemonError::unimplemented(
                        "jj file track is not in the demo daemon",
                    ));
                }
                if !invocation.vfs {
                    return Err(DaemonError::unimplemented(
                        "jj file untrack runs only in a VFS workspace",
                    ));
                }
                // Without a checkout of this command no keep list reaches
                // jjfsd, and the next command's ordinary checkout would delete
                // the file. Like stock jj, refuse before anything changes
                // (`--at-op` first: it implies `--ignore-working-copy`).
                if !matches!(invocation.at_operation.as_deref(), None | Some("@")) {
                    return Err(untrack_needs_working_copy("Don't use --at-op."));
                }
                if spec.snapshot_policy() == v1alpha::SnapshotPolicy::Skip {
                    return Err(untrack_needs_working_copy(
                        "Don't use --ignore-working-copy.",
                    ));
                }
                // Standalone, as the proto says.
                if spec.steps.len() != 1 {
                    return Err(DaemonError::invalid(
                        "STANDALONE_ACTION",
                        "set_tracking must be the only step",
                    ));
                }
                // An older jjfsd would ignore `keep_paths` and delete the files.
                let key = crate::vfs::flow::key_of_invocation(invocation);
                let keeps = daemon
                    .vfs
                    .sessions
                    .keeps_paths(&key)
                    .map_err(crate::vfs::flow::control_error)?;
                if !keeps {
                    return Err(DaemonError {
                        hints: vec![
                            "Upgrade jjfsd and restart the mount, then run the command again. \
                             Nothing was changed."
                                .to_owned(),
                        ],
                        ..DaemonError::precondition(
                            "VFS_KEEP_UNSUPPORTED",
                            "jjfsd is too old to keep untracked files on disk, so `jj file \
                             untrack` would delete them.",
                        )
                    });
                }
                let Some(wc_id) = old_wc.clone() else {
                    return Err(DaemonError::precondition(
                        "NO_WORKING_COPY",
                        "This command requires a working copy",
                    ));
                };
                if !spec.ignore_immutable {
                    revsets.check_rewritable(base.as_ref(), std::slice::from_ref(&wc_id))?;
                }
                let wc_commit = base
                    .store()
                    .get_commit(&wc_id)
                    .map_err(DaemonError::internal)?;
                let outcome = crate::vfs::untrack::untrack(
                    daemon,
                    &crate::vfs::flow::key_of_invocation(invocation),
                    &revsets,
                    &wc_commit,
                    &tracking.fileset,
                )?;
                if !outcome.unmatched.is_empty() {
                    base_lines.push(query::ReportLine::Warning(format!(
                        "No matching entries for paths: {}",
                        outcome.unmatched.join(", ")
                    )));
                }
                match outcome.tree {
                    None => {
                        // Nothing tracked matched: nothing to change.
                        early_exit = true;
                        StepValue::default()
                    }
                    Some(new_tree) => {
                        let new_commit = tx
                            .repo_mut()
                            .rewrite_commit(&wc_commit)
                            .block_on()
                            .set_tree(new_tree)
                            .write()
                            .block_on()
                            .map_err(DaemonError::internal)?;
                        keep_paths = outcome.keep_paths;
                        untracked = true;
                        StepValue {
                            commit: Some(new_commit.id().clone()),
                            commits: vec![new_commit.id().clone()],
                        }
                    }
                }
            }
            v1alpha::action::Action::SetRef(set_ref) => {
                if set_ref.kind() != v1alpha::RefKind::Bookmark {
                    return Err(DaemonError::unimplemented(
                        "only bookmarks in the demo daemon",
                    ));
                }
                match &set_ref.target {
                    Some(v1alpha::set_ref_action::Target::Commit(selector)) => {
                        let target = context.commit(Some(selector))?;
                        let (mut created, mut moved) = (0_usize, 0_usize);
                        for name in &set_ref.names {
                            let old = tx
                                .repo()
                                .view()
                                .get_local_bookmark(name.as_str().as_ref())
                                .clone();
                            if old.is_absent() {
                                created += 1;
                            } else if set_ref.require_new {
                                return Err(DaemonError::precondition(
                                    "BOOKMARK_EXISTS",
                                    format!(
                                        "Bookmark already exists: {name}\nHint: Use `jj bookmark \
                                         set` to update it."
                                    ),
                                ));
                            } else if old.as_normal() != Some(target.id()) {
                                moved += 1;
                                let forward = match old.as_normal() {
                                    Some(old_id) => base
                                        .index()
                                        .is_ancestor(old_id, target.id())
                                        .block_on()
                                        .map_err(DaemonError::internal)?,
                                    None => true,
                                };
                                if !forward && !set_ref.allow_backwards {
                                    return Err(DaemonError::precondition(
                                        "BOOKMARK_BACKWARDS",
                                        format!(
                                            "Refusing to move bookmark backwards or sideways: \
                                             {name}\nHint: Use --allow-backwards to allow it."
                                        ),
                                    ));
                                }
                            }
                            engine::set_bookmark(tx.repo_mut(), name, Some(target.id()));
                        }
                        if target
                            .is_discardable(base.index())
                            .block_on()
                            .map_err(DaemonError::internal)?
                        {
                            base_lines.push(query::ReportLine::Warning(
                                "Target revision is empty.".to_owned(),
                            ));
                        }
                        if created > 0 {
                            tx_lines.push(query::ReportLine::Commit {
                                prefix: format!("Created {created} bookmarks pointing to "),
                                commit: target.clone(),
                            });
                        }
                        if moved > 0 {
                            tx_lines.push(query::ReportLine::Commit {
                                prefix: format!("Moved {moved} bookmarks to "),
                                commit: target.clone(),
                            });
                        }
                        let verb = if set_ref.require_new {
                            "create"
                        } else {
                            "point"
                        };
                        bookmark_desc = Some(if set_ref.require_new {
                            format!(
                                "{verb} bookmark {} pointing to commit {}",
                                names_symbol(&set_ref.names),
                                target.id().hex()
                            )
                        } else {
                            format!(
                                "{verb} bookmark {} to commit {}",
                                names_symbol(&set_ref.names),
                                target.id().hex()
                            )
                        });
                    }
                    Some(v1alpha::set_ref_action::Target::Delete(_)) => {
                        let mut deleted = 0_usize;
                        for name in &set_ref.names {
                            if tx
                                .repo()
                                .view()
                                .get_local_bookmark(name.as_str().as_ref())
                                .is_absent()
                            {
                                return Err(DaemonError::not_found(
                                    "BOOKMARK_NOT_FOUND",
                                    format!("No such bookmark: {name}"),
                                ));
                            }
                            engine::set_bookmark(tx.repo_mut(), name, None);
                            deleted += 1;
                        }
                        base_lines.push(query::ReportLine::Text(format!(
                            "Deleted {deleted} bookmarks."
                        )));
                        bookmark_desc =
                            Some(format!("delete bookmark {}", names_symbol(&set_ref.names)));
                    }
                    _ => {
                        return Err(DaemonError::unimplemented(
                            "bookmark forget in the demo daemon",
                        ));
                    }
                }
                StepValue::default()
            }
            v1alpha::action::Action::AdvanceBookmarks(advance) => {
                // jj-cli's get_advanceable_bookmarks and advance_bookmarks:
                // the bookmarks `experimental-advance-branches` enables, on
                // the `from` commits before the transaction.
                let loaded;
                let matcher = match &commit_advance_matcher {
                    Some(matcher) => matcher.as_ref(),
                    None => {
                        loaded = engine::advance_bookmarks_matcher(
                            &invocation.settings,
                            &mut base_lines,
                        )?;
                        loaded.as_ref()
                    }
                };
                if let Some(matcher) = matcher {
                    let to = context.commit(advance.to.as_ref())?;
                    let mut advanceable = Vec::new();
                    for from in context.commits(advance.from.as_ref())? {
                        for (name, _) in base.view().local_bookmarks_for_commit(from.id()) {
                            if matcher.is_match(name.as_str()) {
                                advanceable.push((name.to_owned(), from.id().clone()));
                            }
                        }
                    }
                    for (name, old) in advanceable {
                        tx.repo_mut()
                            .merge_local_bookmark(
                                &name,
                                &jj_lib::op_store::RefTarget::normal(old),
                                &jj_lib::op_store::RefTarget::normal(to.id().clone()),
                            )
                            .block_on()
                            .map_err(DaemonError::internal)?;
                    }
                }
                StepValue::default()
            }
            v1alpha::action::Action::Abandon(abandon) => {
                let commits = context.commits(abandon.commits.as_ref())?;
                if !spec.ignore_immutable {
                    revsets.check_rewritable(
                        base.as_ref(),
                        &commits.iter().map(|c| c.id().clone()).collect::<Vec<_>>(),
                    )?;
                }
                let to_abandon: std::collections::HashSet<CommitId> =
                    commits.iter().map(|c| c.id().clone()).collect();
                description_subject.extend(commits.iter().map(|c| c.id().clone()));
                let options = jj_lib::rewrite::RewriteRefsOptions {
                    delete_abandoned_bookmarks: !abandon.retain_bookmarks,
                };
                let mut num_rebased = 0_usize;
                tx.repo_mut()
                    .transform_descendants_with_options(
                        commits.iter().map(|c| c.id().clone()).collect(),
                        &jj_lib::revset::RevsetExpression::none(),
                        &HashMap::new(),
                        &options,
                        async |rewriter| {
                            if to_abandon.contains(rewriter.old_commit().id()) {
                                rewriter.abandon();
                            } else {
                                rewriter.rebase().await?.write().await?;
                                num_rebased += 1;
                            }
                            Ok(())
                        },
                    )
                    .block_on()
                    .map_err(DaemonError::internal)?;
                let deleted: Vec<String> = jj_lib::refs::diff_named_ref_targets(
                    base.view().local_bookmarks(),
                    tx.repo().view().local_bookmarks(),
                )
                .filter(|(_, (_old, new))| new.is_absent())
                .map(|(name, _)| name.as_symbol().to_string())
                .collect();
                base_lines.push(query::ReportLine::Text(format!(
                    "Abandoned {} commits:",
                    commits.len()
                )));
                for commit in commits.iter().take(10) {
                    base_lines.push(query::ReportLine::Commit {
                        prefix: "  ".to_owned(),
                        commit: commit.clone(),
                    });
                }
                if commits.len() > 10 {
                    base_lines.push(query::ReportLine::Text("  ...".to_owned()));
                }
                if !deleted.is_empty() {
                    base_lines.push(query::ReportLine::Text(format!(
                        "Deleted bookmarks: {}",
                        deleted.join(", ")
                    )));
                }
                if num_rebased > 0 {
                    base_lines.push(query::ReportLine::Text(format!(
                        "Rebased {num_rebased} descendant commits onto parents of abandoned \
                         commits."
                    )));
                }
                StepValue::default()
            }
            v1alpha::action::Action::MoveCommits(mv) => {
                use jj_lib::rewrite::MoveCommitsTarget;
                let location = mv.location.clone().unwrap_or_default();
                if location.insert_after.is_some()
                    || location.insert_before.is_some()
                    || location.onto.is_none()
                {
                    return Err(DaemonError::unimplemented(
                        "rebase -A/-B is not in the demo daemon",
                    ));
                }
                let hexes =
                    |ids: &[CommitId]| ids.iter().map(CommitId::hex).collect::<Vec<_>>().join("|");
                let short = |id: &CommitId| id.hex()[..12].to_owned();
                let destination = || -> Result<Vec<CommitId>, DaemonError> {
                    Ok(context
                        .parents(location.onto.as_ref())?
                        .iter()
                        .map(|c| c.id().clone())
                        .collect())
                };
                let ids_of =
                    |set: Option<&v1alpha::RevisionSet>| -> Result<Vec<CommitId>, DaemonError> {
                        Ok(context
                            .commits(set)?
                            .iter()
                            .map(|c| c.id().clone())
                            .collect())
                    };
                // rebase.rs check_rebase_destinations.
                let check_destinations =
                    |roots: &[CommitId], new_parent_ids: &[CommitId]| -> Result<(), DaemonError> {
                        for root in roots {
                            for parent in new_parent_ids {
                                if parent == root {
                                    return Err(DaemonError::invalid(
                                        "REBASE_ONTO_ITSELF",
                                        format!("Cannot rebase {} onto itself", short(root)),
                                    ));
                                }
                                if base
                                    .index()
                                    .is_ancestor(root, parent)
                                    .block_on()
                                    .map_err(DaemonError::internal)?
                                {
                                    return Err(DaemonError::invalid(
                                        "REBASE_ONTO_DESCENDANT",
                                        format!(
                                            "Cannot rebase {} onto descendant {}",
                                            short(root),
                                            short(parent)
                                        ),
                                    ));
                                }
                            }
                        }
                        Ok(())
                    };
                // As rebase.rs plan_rebase_revisions, plan_rebase_source and
                // plan_rebase_branch: the commits to move, then the
                // destination, so that their errors come in that order.
                let (target, new_parent_ids) = match &mv.target {
                    Some(v1alpha::move_commits_action::Target::Revisions(set)) => {
                        let ids = ids_of(Some(set))?;
                        if !spec.ignore_immutable {
                            revsets.check_rewritable(base.as_ref(), &ids)?;
                        }
                        let new_parent_ids = destination()?;
                        if let Some(id) = ids.iter().find(|id| new_parent_ids.contains(id)) {
                            return Err(DaemonError::invalid(
                                "REBASE_ONTO_ITSELF",
                                format!("Cannot rebase {} onto itself", short(id)),
                            ));
                        }
                        (MoveCommitsTarget::Commits(ids), new_parent_ids)
                    }
                    Some(v1alpha::move_commits_action::Target::Sources(set)) => {
                        let ids = ids_of(Some(set))?;
                        if !spec.ignore_immutable {
                            revsets.check_rewritable(base.as_ref(), &ids)?;
                        }
                        let new_parent_ids = destination()?;
                        check_destinations(&ids, &new_parent_ids)?;
                        (MoveCommitsTarget::Roots(ids), new_parent_ids)
                    }
                    Some(v1alpha::move_commits_action::Target::Branches(set)) => {
                        let branch = ids_of(Some(set))?;
                        let new_parent_ids = destination()?;
                        let roots = revsets.evaluate(
                            base.as_ref(),
                            &format!("roots(({})..({}))", hexes(&new_parent_ids), hexes(&branch)),
                        )?;
                        if !spec.ignore_immutable {
                            revsets.check_rewritable(base.as_ref(), &roots)?;
                        }
                        check_destinations(&roots, &new_parent_ids)?;
                        (MoveCommitsTarget::Roots(roots), new_parent_ids)
                    }
                    None => {
                        return Err(DaemonError::invalid(
                            "TARGET_REQUIRED",
                            "rebase needs -r, -s or -b",
                        ));
                    }
                };
                let target_ids = match &target {
                    MoveCommitsTarget::Commits(ids) | MoveCommitsTarget::Roots(ids) => ids.clone(),
                };
                if target_ids.is_empty() {
                    base_lines.push(query::ReportLine::Text(
                        "No revisions to rebase.".to_owned(),
                    ));
                    early_exit = true;
                } else {
                    let loc = jj_lib::rewrite::MoveCommitsLocation {
                        new_parent_ids: new_parent_ids.clone(),
                        new_child_ids: vec![],
                        target: target.clone(),
                    };
                    let mut computed = jj_lib::rewrite::compute_move_commits(tx.repo(), &loc)
                        .block_on()
                        .map_err(DaemonError::internal)?;
                    if !mv.keep_divergent {
                        let divergent = jj_lib::rewrite::find_duplicate_divergent_commits(
                            tx.repo(),
                            &loc.new_parent_ids,
                            &loc.target,
                        )
                        .block_on()
                        .map_err(DaemonError::internal)?;
                        computed.record_to_abandon(divergent.iter().map(|c| c.id().clone()));
                        if !divergent.is_empty() {
                            base_lines.push(query::ReportLine::Text(format!(
                                "Abandoned {} divergent commits that were already present in the \
                                 destination:",
                                divergent.len()
                            )));
                            for commit in divergent.iter().take(10) {
                                base_lines.push(query::ReportLine::Commit {
                                    prefix: "  ".to_owned(),
                                    commit: commit.clone(),
                                });
                            }
                        }
                    }
                    let options = jj_lib::rewrite::RebaseOptions {
                        empty: if mv.skip_emptied {
                            jj_lib::rewrite::EmptyBehavior::AbandonNewlyEmpty
                        } else {
                            jj_lib::rewrite::EmptyBehavior::Keep
                        },
                        rewrite_refs: jj_lib::rewrite::RewriteRefsOptions {
                            delete_abandoned_bookmarks: false,
                        },
                        simplify_ancestor_merge: mv.simplify_parents,
                    };
                    let stats = computed
                        .apply(tx.repo_mut(), &options)
                        .block_on()
                        .map_err(DaemonError::internal)?;
                    // rebase.rs print_move_commits_stats.
                    let mut line = |text: String| base_lines.push(query::ReportLine::Text(text));
                    if stats.num_skipped_rebases > 0 {
                        line(format!(
                            "Skipped rebase of {} commits that were already in place.",
                            stats.num_skipped_rebases
                        ));
                    }
                    if stats.num_rebased_targets > 0 {
                        line(format!(
                            "Rebased {} commits to destination.",
                            stats.num_rebased_targets
                        ));
                    }
                    if stats.num_rebased_descendants > 0 {
                        line(format!(
                            "Rebased {} descendant commits.",
                            stats.num_rebased_descendants
                        ));
                    }
                    if stats.num_abandoned_empty > 0 {
                        line(format!(
                            "Abandoned {} newly emptied commits.",
                            stats.num_abandoned_empty
                        ));
                    }
                }
                // rebase.rs tx_description.
                rebase_desc = Some(match &target {
                    MoveCommitsTarget::Commits(ids) => match &ids[..] {
                        [] => format!("rebase {} commits", ids.len()),
                        [id] => format!("rebase commit {}", id.hex()),
                        [first, others @ ..] => {
                            format!("rebase commit {} and {} more", first.hex(), others.len())
                        }
                    },
                    MoveCommitsTarget::Roots(ids) => match &ids[..] {
                        [id] => format!("rebase commit {} and descendants", id.hex()),
                        _ => format!("rebase {} commits and their descendants", ids.len()),
                    },
                });
                StepValue::default()
            }
            v1alpha::action::Action::OperationRestore(restore) => {
                match &restore.target {
                    Some(v1alpha::operation_restore_action::Target::Undo(_)) => {
                        let (target, parent) = engine::undo_targets(&base)?;
                        // undo.rs: refuse to undo another workspace's operation.
                        if !restore.allow_cross_workspace
                            && let Some(op_ws) = &target.metadata().workspace_name
                            && op_ws != &ws_name
                        {
                            return Err(DaemonError::precondition(
                                "CROSS_WORKSPACE_UNDO",
                                format!(
                                    "Refusing to undo operation {} because it was performed in \
                                     workspace {}\nHint: Use `--allow-cross-workspace` to undo it \
                                     anyway, or use `jj op revert` to revert a specific operation",
                                    &target.id().hex()[..12],
                                    op_ws.as_symbol()
                                ),
                            ));
                        }
                        if target.metadata().description.starts_with("push ") {
                            base_lines.push(query::ReportLine::Warning(
                                "Undoing a push operation often leads to conflicted bookmarks."
                                    .to_owned(),
                            ));
                            base_lines.push(query::ReportLine::Hint(
                                "To avoid this, run `jj redo` now.".to_owned(),
                            ));
                        }
                        if target
                            .metadata()
                            .description
                            .starts_with("remove workspace")
                        {
                            base_lines.push(query::ReportLine::Warning(
                                "Undoing a workspace removal restores the workspace, but does not \
                                 restore the workspace directory."
                                    .to_owned(),
                            ));
                            base_lines.push(query::ReportLine::Hint(
                                "Run `jj workspace forget` then `jj workspace add` to recreate \
                                 the directory."
                                    .to_owned(),
                            ));
                        }
                        base_lines.push(query::ReportLine::Operation {
                            prefix: "Undid operation: ".to_owned(),
                            operation: target.clone(),
                        });
                        base_lines.push(query::ReportLine::Operation {
                            prefix: "Restored to operation: ".to_owned(),
                            operation: parent.clone(),
                        });
                        let parent_view =
                            parent.view().block_on().map_err(DaemonError::internal)?;
                        let new_view = engine::view_restored_for_undo(
                            parent_view.store_view(),
                            base.view().store_view(),
                        );
                        tx.repo_mut().set_view(new_view);
                        undo_parent = Some(parent.id().hex());
                    }
                    _ => return Err(DaemonError::unimplemented("only undo in the demo daemon")),
                }
                StepValue::default()
            }
            _ => {
                return Err(DaemonError::unimplemented(
                    "action not implemented in the demo daemon",
                ));
            }
        };
        outputs.push(value);
    }
    let first_subject = || {
        description_subject
            .first()
            .map(CommitId::hex)
            .unwrap_or_default()
    };
    let more = |verb: &str| {
        let n = description_subject.len();
        if n > 1 {
            format!("{verb} {} and {} more", first_subject(), n - 1)
        } else {
            format!("{verb} {}", first_subject())
        }
    };
    let op_description = match kind {
        v1alpha::CommandKind::Commit => format!(
            "commit {}",
            old_wc.as_ref().map(CommitId::hex).unwrap_or_default()
        ),
        v1alpha::CommandKind::Describe => more("describe commit"),
        v1alpha::CommandKind::New => "new empty commit".to_owned(),
        v1alpha::CommandKind::Edit => format!("edit commit {}", first_subject()),
        v1alpha::CommandKind::Abandon => more("abandon commit"),
        v1alpha::CommandKind::Bookmark => bookmark_desc.unwrap_or_else(|| "bookmark".to_owned()),
        v1alpha::CommandKind::Rebase => rebase_desc.unwrap_or_default(),
        v1alpha::CommandKind::Undo => format!(
            "{}{}",
            engine::UNDO_OP_DESC_PREFIX,
            undo_parent.unwrap_or_default()
        ),
        v1alpha::CommandKind::Custom => spec.custom_description.clone(),
        // As stock `jj file untrack` describes its operation.
        v1alpha::CommandKind::File => "untrack paths".to_owned(),
        _ => {
            return Err(DaemonError::unimplemented(
                "command kind not implemented in the demo daemon",
            ));
        }
    };
    let report_render = render_of(spec.report_render.as_ref());
    // With `--quiet` (`ui.quiet`), jj prints the warnings of the report but
    // none of its status messages.
    let quiet = invocation.settings.get_bool("ui.quiet").unwrap_or(false);
    let audible = |lines: Vec<query::ReportLine>| -> Vec<query::ReportLine> {
        if quiet {
            lines
                .into_iter()
                .filter(|line| {
                    matches!(
                        line,
                        query::ReportLine::Warning(_) | query::ReportLine::WarningDetail(_)
                    )
                })
                .collect()
        } else {
            lines
        }
    };
    let base_lines = audible(base_lines);
    let tx_lines = audible(tx_lines);
    let notices: Vec<String> = if quiet {
        // Status lines go; warnings (writes that left `@`) stay.
        notices
            .into_iter()
            .filter(|notice| notice.starts_with(crate::vfs::flow::WARNING))
            .collect()
    } else {
        notices
    };
    let mut rendered: Vec<u8> = notices
        .iter()
        .flat_map(|n| format!("{n}\n").into_bytes())
        .collect();
    rendered.extend(query::render_report_lines(
        &base,
        &revsets,
        invocation,
        &report_render,
        &base_lines,
    )?);
    if !tx.repo().has_changes() {
        if !early_exit && !quiet {
            rendered.extend_from_slice(b"Nothing changed.\n");
        }
        return Ok(v1alpha::TransactionResult {
            // Nothing was published, so there is no outcome to report.
            integration_outcome: v1alpha::IntegrationOutcome::Unspecified.into(),
            transaction: Some(v1alpha::Transaction {
                name: String::new(),
                state: v1alpha::TransactionState::Succeeded.into(),
                operation_ids: vec![],
                error: None,
            }),
            step_outputs: vec![],
            report: Some(v1alpha::RepoChangeReport {
                rendered,
                ..Default::default()
            }),
        });
    }
    // Stock jj resolves the immutable set here (rebase_mutable_descendants),
    // and fails with a config error if a symbol doesn't resolve.
    revsets.check_immutable_heads(tx.base_repo().as_ref(), spec.ignore_immutable)?;
    let rebased = tx
        .repo_mut()
        .rebase_descendants()
        .block_on()
        .map_err(DaemonError::internal)?;
    if spec.end() == v1alpha::TransactionEnd::DryRun
        || spec.end() == v1alpha::TransactionEnd::Discard
    {
        return Ok(v1alpha::TransactionResult::default());
    }
    // Phase C.
    // WorkingCopyBecameImmutable (jj-cli finish_transaction): never leave @
    // on an immutable commit; start a new one on top of it.
    let mut became_immutable = false;
    if let Some(wc_id) = tx.repo().view().get_wc_commit_id(&ws_name).cloned()
        && revsets.became_immutable(tx.repo(), &wc_id, spec.ignore_immutable)?
    {
        let wc = tx
            .repo()
            .store()
            .get_commit(&wc_id)
            .map_err(DaemonError::internal)?;
        let new_wc = tx
            .repo_mut()
            .new_commit(vec![wc_id], wc.tree())
            .write()
            .block_on()
            .map_err(DaemonError::internal)?;
        tx.repo_mut()
            .set_wc_commit(ws_name.clone(), new_wc.id().clone())
            .map_err(DaemonError::internal)?;
        became_immutable = true;
    }
    let mut workspace = daemon.workspaces.lock(&entry)?;
    let set_progress = |value: Progress| {
        *progress
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = value;
    };
    // Stock jj updates and reports the working copy only at the head
    // operation (no `--at-op`, or `--at-op=@`) and without
    // `--ignore-working-copy`.
    let may_update_working_copy = matches!(invocation.at_operation.as_deref(), None | Some("@"))
        && spec.snapshot_policy() != v1alpha::SnapshotPolicy::Skip;
    // In jj-server, an operation that moves the workspace's `@` (in the
    // working copy, or only in the view, as with `--ignore-working-copy`)
    // first moves the workspace's record there: it must be at an operation
    // this one builds on.
    let moves_wc = tx.base_repo().view().get_wc_commit_id(&ws_name)
        != tx.repo().view().get_wc_commit_id(&ws_name);
    let claim = if may_update_working_copy || moves_wc {
        crate::server::Claim::of(&workspace, &invocation.settings)?
    } else {
        None
    };
    // The operation, once `before_publish` let it be published, and the
    // notices of a snapshot it took.
    let mut ready = None;
    let mut late_notices = vec![];
    let published = publish::publish(
        tx,
        &op_description,
        &mut workspace,
        invocation,
        claim.as_ref(),
        // A VFS workspace checks the new `@` out on jjfsd before publishing.
        |workspace, operation| {
            crate::vfs::flow::check_out_before_publish(
                daemon,
                workspace,
                invocation,
                may_update_working_copy,
                operation,
                Some(spec.transaction_id.as_str()).filter(|id| !id.is_empty()),
                &mut late_notices,
                held,
                &keep_paths,
            )?;
            ready = Some(operation.id().clone());
            Ok(())
        },
        || {
            // A settlement recorded while the command was running (a retried
            // snapshot dropped a refused checkout's record) is about
            // another checkout: this publish decides the result.
            if let Some(id) = Some(spec.transaction_id.as_str()).filter(|id| !id.is_empty()) {
                daemon.ledger.discard_settled(id);
            }
            set_progress(Progress::Publishing);
        },
    );
    // As if updating the operation heads failed after it added the new head.
    #[cfg(test)]
    let published = if daemon.fail_after_head_update.swap(false, Ordering::SeqCst) {
        published.and_then(|_| {
            Err(DaemonError::internal(
                "test failure after the operation heads were updated",
            ))
        })
    } else {
        published
    };
    #[cfg(test)]
    let published = if daemon.fail_as_moved_on_server.swap(false, Ordering::SeqCst) {
        published.map_err(|err| DaemonError {
            reason: crate::server::WORKSPACE_MOVED_ON_SERVER,
            ..err
        })
    } else {
        published
    };
    let published = match published {
        Ok(published) => published,
        // The publish failed after jjfsd may have checked the new `@` out:
        // bring the mount and the working copy back in line, and say whether
        // the command was applied.
        Err(err) => {
            let Some(operation_id) = ready else {
                return Err(err);
            };
            let failed = crate::vfs::flow::settle_failed_publish(
                daemon,
                &mut workspace,
                invocation,
                &operation_id,
                &err,
            );
            match failed {
                crate::vfs::flow::FailedPublish::Applied => set_progress(Progress::Published {
                    operation_ids: vec![operation_id.as_bytes().to_vec()],
                    outcome: v1alpha::IntegrationOutcome::Accepted,
                }),
                crate::vfs::flow::FailedPublish::Reverted => set_progress(Progress::NotPublished),
                crate::vfs::flow::FailedPublish::Untouched => {}
                // Nothing else settles an idle mount's record: wake the
                // snapshot task, which retries with a backoff.
                crate::vfs::flow::FailedPublish::Unsettled => {
                    daemon
                        .vfs
                        .workspace_follow(daemon, &crate::vfs::flow::key_of_invocation(invocation));
                }
            }
            return Err(failed.error(err));
        }
    };
    set_progress(Progress::Published {
        operation_ids: published.operation_ids.clone(),
        outcome: published.outcome,
    });
    #[cfg(test)]
    if daemon.panic_after_publish.swap(false, Ordering::SeqCst) {
        panic!("test panic after publish");
    }
    // As stock jj prints when it merges concurrent operations.
    for notice in late_notices
        .iter()
        .chain(&published.notices)
        .filter(|_| !quiet)
    {
        rendered.extend_from_slice(notice.as_bytes());
        rendered.push(b'\n');
    }
    let head = published.repo.clone();
    let checkout = if may_update_working_copy {
        engine::update_working_copy(&mut workspace, &base, &head)
    } else {
        Ok(None)
    };
    drop(workspace);
    // From here on the operation is published: nothing may turn the result
    // into a failure (a retry would run the command twice). Errors become
    // SUCCEEDED_WITH_ERRORS with the operation id kept.
    let stats = checkout.as_ref().ok().and_then(Option::as_ref);
    let report = (|| -> Result<Vec<u8>, DaemonError> {
        let mut out =
            query::render_report_lines(&head, &revsets, invocation, &report_render, &tx_lines)?;
        if became_immutable {
            out.extend(query::render_report_lines(
                &head,
                &revsets,
                invocation,
                &report_render,
                &[query::ReportLine::Warning(
                    "The working-copy commit became immutable; a new commit has been created on \
                     top of it."
                        .to_owned(),
                )],
            )?);
        }
        if quiet {
            return Ok(out);
        }
        if rebased > 0 {
            out.extend_from_slice(format!("Rebased {rebased} descendant commits.\n").as_bytes());
        }
        // Stock's untrack prints no working-copy report.
        if may_update_working_copy && !untracked {
            out.extend(query::render_wc_report(
                &head,
                &revsets,
                &invocation.config,
                &invocation.settings,
                &report_render,
                old_wc.as_ref(),
                &ws_name,
                stats,
            )?);
        }
        out.extend(query::render_conflict_report(
            &base,
            &head,
            &revsets,
            invocation,
            &report_render,
            old_wc.as_ref(),
            &ws_name,
        )?);
        Ok(out)
    })();
    let error = match (checkout, report) {
        (Ok(_), Ok(report)) => {
            rendered.extend(report);
            None
        }
        (Err(err), report) => {
            // Checkout failed (e.g. a concurrent checkout): still show the report.
            if let Ok(report) = report {
                rendered.extend(report);
            }
            Some(err)
        }
        (Ok(_), Err(err)) => Some(err),
    };
    let (state, error) = match error {
        None => (v1alpha::TransactionState::Succeeded, None),
        Some(err) => (
            v1alpha::TransactionState::SucceededWithErrors,
            Some(err.to_rpc_status()),
        ),
    };
    Ok(v1alpha::TransactionResult {
        integration_outcome: published.outcome.into(),
        transaction: Some(v1alpha::Transaction {
            name: String::new(),
            state: state.into(),
            operation_ids: published.operation_ids.clone(),
            error,
        }),
        step_outputs: outputs
            .iter()
            .enumerate()
            .map(|(i, v)| v1alpha::StepOutput {
                step_index: i32::try_from(i).unwrap_or(i32::MAX),
                commit_id: v
                    .commit
                    .as_ref()
                    .map(|c| c.as_bytes().to_vec())
                    .unwrap_or_default(),
                rewrites: vec![],
                tree_id: vec![],
            })
            .collect(),
        report: Some(v1alpha::RepoChangeReport {
            working_copy_commit_id: head
                .view()
                .get_wc_commit_id(&ws_name)
                .map(|c| c.as_bytes().to_vec())
                .unwrap_or_default(),
            rebased_descendant_count: i32::try_from(rebased).unwrap_or(i32::MAX),
            new_conflicted_commit_ids: vec![],
            rendered,
            events: vec![],
        }),
    })
}

/// Stock jj's refusal of a command that must update the working copy.
fn untrack_needs_working_copy(hint: &str) -> DaemonError {
    DaemonError {
        hints: vec![hint.to_owned()],
        ..DaemonError::precondition(
            "WORKING_COPY_NOT_WRITABLE",
            "This command must be able to update the working copy.",
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_local_tz_offset_of() {
        let with = |offset| v1alpha::RenderOptions {
            local_tz_offset_minutes: offset,
            ..Default::default()
        };
        assert_eq!(local_tz_offset_of(None), None);
        assert_eq!(local_tz_offset_of(Some(&with(None))), None);
        assert_eq!(local_tz_offset_of(Some(&with(Some(0)))), Some(0));
        assert_eq!(local_tz_offset_of(Some(&with(Some(137)))), Some(137));
        assert_eq!(local_tz_offset_of(Some(&with(Some(-1080)))), Some(-1080));
        assert_eq!(local_tz_offset_of(Some(&with(Some(1200)))), Some(1200));
        assert_eq!(local_tz_offset_of(Some(&with(Some(-1559)))), Some(-1559));
        assert_eq!(local_tz_offset_of(Some(&with(Some(99999)))), Some(1560));
        assert_eq!(local_tz_offset_of(Some(&with(Some(i32::MIN)))), Some(-1560));
    }

    #[test]
    fn test_rendered_chunks() {
        assert_eq!(rendered_chunks(vec![]), vec![Vec::<u8>::new()]);
        assert_eq!(rendered_chunks(b"abc".to_vec()), vec![b"abc".to_vec()]);
        let big: Vec<u8> = (0..2 * MAX_RENDERED_CHUNK + 5).map(|i| i as u8).collect();
        let chunks = rendered_chunks(big.clone());
        assert_eq!(
            chunks.iter().map(Vec::len).collect::<Vec<_>>(),
            [MAX_RENDERED_CHUNK, MAX_RENDERED_CHUNK, 5]
        );
        assert_eq!(chunks.concat(), big);
    }

    #[test]
    fn test_unknown_invocation_reasons() {
        let temp_dir = tempfile::tempdir().unwrap();
        let daemon = Daemon::new(
            Arc::new(Notify::new()),
            temp_dir.path().join("transactions"),
            PathBuf::from("/nonexistent/workspaces.toml"),
        )
        .unwrap();
        let issued = daemon.invocation_name(daemon.next_id.fetch_add(1, Ordering::SeqCst));
        let reason_of = |name: &str| daemon.unknown_invocation(name).reason;
        // Issued by this instance, lease gone: resolve again.
        assert_eq!(reason_of(&issued), reason::INVOCATION_EXPIRED);
        // Issued before a restart.
        assert_eq!(reason_of("invocations/1-2.1"), reason::INVOCATION_EXPIRED);
        // Never issued by this instance.
        let future = daemon.invocation_name(1000);
        assert_eq!(reason_of(&future), "INVOCATION_NOT_FOUND");
        assert_eq!(reason_of("garbage"), "INVOCATION_NAME");
    }

    #[test]
    fn test_running_transaction_of_another_workspace() {
        let temp_dir = tempfile::tempdir().unwrap();
        let daemon = Daemon::new(
            Arc::new(Notify::new()),
            temp_dir.path().join("transactions"),
            temp_dir.path().join("workspaces.toml"),
        )
        .unwrap();
        let workspace = |name: &str| v1alpha::WorkspaceRef {
            repository_id: "repo-1".to_owned(),
            workspace_name: name.to_owned(),
        };
        let (mine, other) = (workspace("default"), workspace("other"));
        assert_eq!(daemon.ledger.begin("t1", &mine).unwrap(), Lookup::Unknown);
        let is_mismatch = |status: &Status| {
            status.code() == tonic::Code::InvalidArgument
                && status.message() == "The transaction belongs to another workspace"
        };

        // A repeated begin from another workspace.
        let known = daemon.ledger.begin("t1", &other).unwrap();
        let status = known_result(known, &other, "transactions/t1").unwrap_err();
        assert!(is_mismatch(&status), "{status:?}");
        // From the same workspace, it is running.
        let known = daemon.ledger.begin("t1", &mine).unwrap();
        let status = known_result(known, &mine, "transactions/t1").unwrap_err();
        assert_eq!(status.code(), tonic::Code::Aborted, "{status:?}");
        assert_eq!(reason_of(&status), reason::TRANSACTION_RUNNING);

        // GetTransaction.
        let services = Services(Arc::new(daemon));
        let get = |workspace: &v1alpha::WorkspaceRef| {
            services
                .get_transaction(Request::new(v1alpha::GetTransactionRequest {
                    name: "transactions/t1".to_owned(),
                    workspace: Some(workspace.clone()),
                }))
                .block_on()
        };
        let status = get(&other).unwrap_err();
        assert!(is_mismatch(&status), "{status:?}");
        let transaction = get(&mine).unwrap().into_inner();
        assert_eq!(transaction.state(), v1alpha::TransactionState::Running);
    }

    #[test]
    fn test_recorded_transaction_of_another_workspace() {
        let temp_dir = tempfile::tempdir().unwrap();
        let transactions = temp_dir.path().join("transactions");
        let new_daemon = || {
            Daemon::new(
                Arc::new(Notify::new()),
                transactions.clone(),
                temp_dir.path().join("workspaces.toml"),
            )
            .unwrap()
        };
        let workspace = |name: &str| v1alpha::WorkspaceRef {
            repository_id: "repo-1".to_owned(),
            workspace_name: name.to_owned(),
        };
        let (mine, other) = (workspace("default"), workspace("other"));
        let done = v1alpha::TransactionResult {
            transaction: Some(v1alpha::Transaction {
                name: "transactions/done".to_owned(),
                state: v1alpha::TransactionState::Succeeded.into(),
                operation_ids: vec![vec![1, 2, 3]],
                error: None,
            }),
            integration_outcome: v1alpha::IntegrationOutcome::Accepted.into(),
            ..Default::default()
        };
        // "unresolved" was running when jj-daemon stopped.
        let daemon = new_daemon();
        daemon.ledger.begin("done", &mine).unwrap();
        daemon.ledger.finish("done", &mine, done.clone()).1.unwrap();
        daemon.ledger.begin("unresolved", &mine).unwrap();
        drop(daemon);
        let daemon = new_daemon();
        let is_mismatch = |status: &Status| {
            status.code() == tonic::Code::InvalidArgument
                && status.message() == "The transaction belongs to another workspace"
        };

        for id in ["done", "unresolved"] {
            let name = format!("transactions/{id}");
            // A repeated begin from another workspace learns nothing.
            let known = daemon.ledger.begin(id, &other).unwrap();
            let status = known_result(known, &other, &name).unwrap_err();
            assert!(is_mismatch(&status), "{id}: {status:?}");
            // From the same workspace, it gets the recorded result.
            let known = daemon.ledger.begin(id, &mine).unwrap();
            let result = known_result(known, &mine, &name).unwrap().unwrap();
            if id == "done" {
                assert_eq!(result, done);
            } else {
                assert_eq!(
                    result.transaction.unwrap().state(),
                    v1alpha::TransactionState::Unresolved
                );
            }
        }

        // GetTransaction.
        let services = Services(Arc::new(daemon));
        let get = |id: &str, workspace: &v1alpha::WorkspaceRef| {
            services
                .get_transaction(Request::new(v1alpha::GetTransactionRequest {
                    name: format!("transactions/{id}"),
                    workspace: Some(workspace.clone()),
                }))
                .block_on()
        };
        for id in ["done", "unresolved"] {
            let status = get(id, &other).unwrap_err();
            assert!(is_mismatch(&status), "{id}: {status:?}");
        }
        assert_eq!(
            get("done", &mine).unwrap().into_inner(),
            done.transaction.unwrap()
        );
        assert_eq!(
            get("unresolved", &mine).unwrap().into_inner().state(),
            v1alpha::TransactionState::Unresolved
        );
    }

    #[tokio::test]
    async fn test_invocation_of_another_workspace() {
        let served = Served::new();
        let name = served.invocation_name().await;
        let other = v1alpha::WorkspaceRef {
            repository_id: "repo-1".to_owned(),
            workspace_name: "other".to_owned(),
        };
        let daemon = &served.services.0;
        for workspace in [Some(&other), None] {
            let err = daemon.invocation(&name, workspace).unwrap_err();
            assert_eq!(err.reason, reason::WORKSPACE_MISMATCH);
        }
        daemon.invocation(&name, Some(&served.workspace)).unwrap();
    }

    #[test]
    fn test_failed_begin_is_not_found() {
        let temp_dir = tempfile::tempdir().unwrap();
        let daemon = Daemon::new(
            Arc::new(Notify::new()),
            temp_dir.path().join("transactions"),
            temp_dir.path().join("workspaces.toml"),
        )
        .unwrap();
        let workspace = v1alpha::WorkspaceRef {
            repository_id: "repo-1".to_owned(),
            workspace_name: "default".to_owned(),
        };
        // The record is renamed into place, then the directory sync fails.
        crate::ledger::FAIL_DIR_SYNC.set(true);
        assert!(daemon.ledger.begin("t1", &workspace).is_err());
        let status = Services(Arc::new(daemon))
            .get_transaction(Request::new(v1alpha::GetTransactionRequest {
                name: "transactions/t1".to_owned(),
                workspace: Some(workspace),
            }))
            .block_on()
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::NotFound, "{status:?}");
    }

    #[test]
    fn test_unknown_transaction_has_no_record() {
        use prost::Message as _;
        let temp_dir = tempfile::tempdir().unwrap();
        let daemon = Daemon::new(
            Arc::new(Notify::new()),
            temp_dir.path().join("transactions"),
            temp_dir.path().join("workspaces.toml"),
        )
        .unwrap();
        let status = Services(Arc::new(daemon))
            .get_transaction(Request::new(v1alpha::GetTransactionRequest {
                name: "transactions/t1".to_owned(),
                workspace: Some(v1alpha::WorkspaceRef {
                    repository_id: "repo-1".to_owned(),
                    workspace_name: "default".to_owned(),
                }),
            }))
            .block_on()
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::NotFound);
        // Not "it wasn't applied": a record removed after the retention
        // period reads the same.
        assert_eq!(
            status.message(),
            "jj-daemon has no record of transactions/t1"
        );
        let details = jj_daemon_api::protos::google::rpc::Status::decode(status.details()).unwrap();
        let info = jj_daemon_api::protos::google::rpc::ErrorInfo::decode(
            details.details[0].value.as_slice(),
        )
        .unwrap();
        assert_eq!(info.reason, reason::TRANSACTION_NOT_FOUND);
    }

    /// A jj-daemon serving one workspace, `default` of repository `repo-1`,
    /// backed by a new repository.
    struct Served {
        temp_dir: tempfile::TempDir,
        services: Services,
        workspace: v1alpha::WorkspaceRef,
    }

    impl Served {
        fn new() -> Self {
            use jj_lib::config::ConfigLayer;
            use jj_lib::config::ConfigSource;
            use jj_lib::config::StackedConfig;
            use jj_lib::ref_name::WorkspaceName;
            use jj_lib::settings::UserSettings;
            use jj_lib::workspace::Workspace;

            let temp_dir = tempfile::tempdir().unwrap();
            let backing = temp_dir.path().join("backing");
            std::fs::create_dir(&backing).unwrap();
            let mut config = StackedConfig::with_defaults();
            config.add_layer(
                ConfigLayer::parse(
                    ConfigSource::User,
                    r#"
                    user.name = "Test User"
                    user.email = "test.user@example.com"
                    "#,
                )
                .unwrap(),
            );
            let settings = UserSettings::from_config_and_home_dir(config, None).unwrap();
            Workspace::init_simple(&settings, &backing, WorkspaceName::DEFAULT)
                .block_on()
                .unwrap();
            let registry_path = temp_dir.path().join("workspaces.toml");
            crate::registry::add(
                &registry_path,
                &crate::registry::Entry {
                    repository_id: "repo-1".to_owned(),
                    workspace_name: "default".to_owned(),
                    backing_root: backing.clone(),
                    client_root: backing,
                    kind: crate::registry::Kind::Local,
                },
            )
            .unwrap();
            let daemon = Daemon::new(
                Arc::new(Notify::new()),
                temp_dir.path().join("transactions"),
                registry_path,
            )
            .unwrap();
            Self {
                temp_dir,
                services: Services(Arc::new(daemon)),
                workspace: v1alpha::WorkspaceRef {
                    repository_id: "repo-1".to_owned(),
                    workspace_name: "default".to_owned(),
                },
            }
        }

        /// Resolves an invocation, with only the test's user configuration.
        async fn invocation(&self) -> Arc<Invocation> {
            let name = self.invocation_name().await;
            self.services
                .0
                .invocation(&name, Some(&self.workspace))
                .unwrap()
        }

        /// Resolves an invocation and returns its name.
        async fn invocation_name(&self) -> String {
            use std::os::unix::ffi::OsStrExt as _;
            let cwd = self.temp_dir.path().join("backing");
            let environment = [
                ("HOME", self.temp_dir.path().join("home")),
                ("JJ_CONFIG", self.temp_dir.path().join("config.toml")),
            ]
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value.to_str().unwrap().to_owned()))
            .collect();
            let wire = self
                .services
                .resolve_invocation(Request::new(v1alpha::ResolveInvocationRequest {
                    cwd: Some(v1alpha::NativePath {
                        encoding: Some(v1alpha::native_path::Encoding::UnixBytes(
                            cwd.as_os_str().as_bytes().to_vec(),
                        )),
                    }),
                    environment,
                    workspace: Some(self.workspace.clone()),
                    ..Default::default()
                }))
                .await
                .unwrap()
                .into_inner();
            wire.name
        }

        /// The spec of transaction `id` with `steps`, in `invocation`.
        fn spec(
            &self,
            invocation: &Arc<Invocation>,
            id: &str,
            command: v1alpha::CommandKind,
            steps: Vec<v1alpha::action::Action>,
        ) -> v1alpha::TransactionSpec {
            v1alpha::TransactionSpec {
                invocation: invocation_name(&self.services.0, invocation),
                workspace: Some(self.workspace.clone()),
                transaction_id: id.to_owned(),
                command: command.into(),
                integration: v1alpha::IntegrationPolicy::Publish.into(),
                end: v1alpha::TransactionEnd::Finish.into(),
                steps: steps
                    .into_iter()
                    .map(|action| v1alpha::Step {
                        label: String::new(),
                        action: Some(v1alpha::Action {
                            action: Some(action),
                        }),
                    })
                    .collect(),
                ..Default::default()
            }
        }

        /// Begins transaction `id` with `steps` in the ledger, runs it and
        /// returns its result.
        async fn run(
            &self,
            id: &str,
            command: v1alpha::CommandKind,
            steps: Vec<v1alpha::action::Action>,
        ) -> v1alpha::TransactionResult {
            self.run_with(id, command, steps, |_| {}).await
        }

        /// [`Self::run`], with the spec changed by `edit` first.
        async fn run_with(
            &self,
            id: &str,
            command: v1alpha::CommandKind,
            steps: Vec<v1alpha::action::Action>,
            edit: impl FnOnce(&mut v1alpha::TransactionSpec),
        ) -> v1alpha::TransactionResult {
            let invocation = self.invocation().await;
            let mut spec = self.spec(&invocation, id, command, steps);
            edit(&mut spec);
            let daemon = &self.services.0;
            assert_eq!(
                daemon.ledger.begin(id, &self.workspace).unwrap(),
                Lookup::Unknown
            );
            let (out, _out_rx) = tokio::sync::mpsc::channel(16);
            let (_answer_tx, answers) = mpsc::channel();
            run_transaction(
                daemon.clone(),
                invocation,
                spec,
                self.workspace.clone(),
                out,
                answers,
            )
            .await
        }

        /// GetTransaction for `id`, from the served workspace.
        async fn get(&self, id: &str) -> v1alpha::Transaction {
            self.services
                .get_transaction(Request::new(v1alpha::GetTransactionRequest {
                    name: format!("transactions/{id}"),
                    workspace: Some(self.workspace.clone()),
                }))
                .await
                .unwrap()
                .into_inner()
        }
    }

    /// The reason in the `ErrorInfo` of `status`.
    fn reason_of(status: &Status) -> String {
        use jj_daemon_api::protos::google::rpc;
        use prost::Message as _;
        let details = rpc::Status::decode(status.details()).unwrap();
        let info = details
            .details
            .iter()
            .find(|any| any.type_url == "type.googleapis.com/google.rpc.ErrorInfo")
            .unwrap();
        rpc::ErrorInfo::decode(info.value.as_slice())
            .unwrap()
            .reason
    }

    /// An ExecuteTransaction request stream that sends `begin` and ends.
    fn begin_request(
        spec: v1alpha::TransactionSpec,
    ) -> Request<Streaming<v1alpha::ExecuteTransactionRequest>> {
        let messages = tokio_stream::iter([Ok(v1alpha::ExecuteTransactionRequest {
            message: Some(v1alpha::execute_transaction_request::Message::Begin(spec)),
        })]);
        let body = tonic::codec::EncodeBody::new_client(
            tonic_prost::ProstEncoder::default(),
            messages,
            None,
            None,
        );
        Request::new(Streaming::new_request(
            tonic_prost::ProstDecoder::default(),
            body,
            None,
            None,
        ))
    }

    /// The result an ExecuteTransaction response stream ends with.
    async fn result_of(
        responses: &mut ReceiverStream<Result<v1alpha::ExecuteTransactionResponse, Status>>,
    ) -> v1alpha::TransactionResult {
        while let Some(response) = responses.next().await {
            if let Some(v1alpha::execute_transaction_response::Message::Result(result)) =
                response.unwrap().message
            {
                return result;
            }
        }
        panic!("the stream ended without a result");
    }

    /// The name the daemon leases `invocation` under.
    fn invocation_name(daemon: &Daemon, invocation: &Arc<Invocation>) -> String {
        let map = daemon.invocations.lock().unwrap();
        map.iter()
            .find(|(_, leased)| Arc::ptr_eq(leased, invocation))
            .map(|(name, _)| name.clone())
            .unwrap()
    }

    /// `jj new`: a new commit on `@`.
    /// The report of each transaction: a new commit, a bookmark on it
    /// (empty, so with a warning), and abandoning it.
    async fn reports(served: &Served) -> Vec<String> {
        let bookmark = v1alpha::action::Action::SetRef(v1alpha::SetRefAction {
            kind: v1alpha::RefKind::Bookmark.into(),
            names: vec!["b".to_owned()],
            target: Some(v1alpha::set_ref_action::Target::Commit(
                v1alpha::CommitSelector {
                    selector: Some(v1alpha::commit_selector::Selector::Revset("@".to_owned())),
                },
            )),
            ..Default::default()
        });
        let abandon = v1alpha::action::Action::Abandon(v1alpha::AbandonAction {
            commits: Some(v1alpha::RevisionSet {
                selector: Some(v1alpha::revision_set::Selector::Revset("@".to_owned())),
            }),
            ..Default::default()
        });
        let mut reports = Vec::new();
        for (id, command, steps) in [
            ("t1", v1alpha::CommandKind::New, new_commit()),
            ("t2", v1alpha::CommandKind::Bookmark, vec![bookmark]),
            ("t3", v1alpha::CommandKind::Abandon, vec![abandon]),
        ] {
            let result = served.run(id, command, steps).await;
            assert_eq!(
                result.transaction.as_ref().unwrap().state(),
                v1alpha::TransactionState::Succeeded,
                "{result:?}"
            );
            reports.push(String::from_utf8(result.report.unwrap_or_default().rendered).unwrap());
        }
        reports
    }

    /// A diff format that stock jj refuses with a CLI or a config error comes
    /// back with that kind, as INVALID_ARGUMENT, not as an internal error.
    #[tokio::test]
    async fn test_diff_format_errors_keep_their_kind() {
        use jj_daemon_api::error_kind;

        use crate::error::ErrorKind;
        for (config, kind) in [
            // A tool that can't format diffs: a CLI error in stock jj.
            (
                "ui.diff-formatter = \"nodiff\"\nmerge-tools.nodiff.diff-args = []\n",
                error_kind::CLI,
            ),
            // An unknown built-in format: a config error.
            ("ui.diff-formatter = \":nosuch\"\n", error_kind::CONFIG),
        ] {
            let served = Served::new();
            std::fs::write(served.temp_dir.path().join("config.toml"), config).unwrap();
            let invocation = served.invocation().await;
            let query = v1alpha::Query {
                invocation: invocation_name(&served.services.0, &invocation),
                workspace: Some(served.workspace.clone()),
                kind: Some(v1alpha::query::Kind::Diff(v1alpha::DiffQuery {
                    destination: Some(v1alpha::TreeRef {
                        source: Some(v1alpha::tree_ref::Source::CommitTree(
                            v1alpha::CommitSelector {
                                selector: Some(v1alpha::commit_selector::Selector::Revset(
                                    "@".to_owned(),
                                )),
                            },
                        )),
                    }),
                    context_lines: -1,
                    ..Default::default()
                })),
                ..Default::default()
            };
            let daemon = served.services.0.clone();
            let err = tokio::task::spawn_blocking(move || {
                let mut held = crate::vfs::HeldNotices::default();
                run_query(&daemon, &invocation, &query, &mut held, &|| false)
            })
            .await
            .unwrap()
            .unwrap_err();
            assert_eq!(err.code, tonic::Code::InvalidArgument, "{err:?}");
            assert_eq!(err.kind.map(ErrorKind::as_str), Some(kind), "{err:?}");
        }
    }

    #[tokio::test]
    async fn test_quiet_keeps_only_warnings() {
        let served = Served::new();
        let loud = reports(&served).await;
        let served = Served::new();
        std::fs::write(
            served.temp_dir.path().join("config.toml"),
            "ui.quiet = true\n",
        )
        .unwrap();
        let quiet = reports(&served).await;
        // Without --quiet: the status lines of the transaction and of what it
        // was based on, and the working-copy report.
        assert!(
            loud[1].contains("\nCreated 1 bookmarks pointing to "),
            "{loud:?}"
        );
        assert!(loud[2].starts_with("Abandoned 1 commits:\n"), "{loud:?}");
        assert!(
            loud[2].contains("\nRebased 1 descendant commits"),
            "{loud:?}"
        );
        assert!(loud[2].contains("\nWorking copy  (@) now at: "), "{loud:?}");
        // With it, only the warnings.
        assert_eq!(quiet, ["", "Warning: Target revision is empty.\n", ""]);
    }

    fn new_commit() -> Vec<v1alpha::action::Action> {
        vec![v1alpha::action::Action::NewCommit(
            v1alpha::NewCommitAction::default(),
        )]
    }

    /// The description of the commit that step `step` of `result` output.
    fn output_description(
        served: &Served,
        result: &v1alpha::TransactionResult,
        step: usize,
    ) -> String {
        use jj_lib::default_backend_factories::default_backend_factories;
        use jj_lib::default_backend_factories::default_working_copy_factories;
        use jj_lib::default_backend_factories::default_workspace_loader_factory;
        use jj_lib::repo::Repo as _;

        let settings = jj_lib::settings::UserSettings::from_config_and_home_dir(
            jj_lib::config::StackedConfig::with_defaults(),
            None,
        )
        .unwrap();
        let workspace = default_workspace_loader_factory()
            .create(&served.temp_dir.path().join("backing"))
            .unwrap()
            .load(
                &settings,
                &default_backend_factories(),
                &default_working_copy_factories(),
            )
            .unwrap();
        let repo = workspace.load_at_head().block_on().unwrap();
        let id = CommitId::new(result.step_outputs[step].commit_id.clone());
        repo.store()
            .get_commit(&id)
            .unwrap()
            .description()
            .to_owned()
    }

    /// A new commit without a description gets `templates.new_description`,
    /// as daemon.proto says, whatever the command kind, from a client that
    /// sets `uniform_default_description`; one with an explicit description
    /// keeps it. From an older client, which doesn't set it, only a NEW
    /// transaction gets it: its jj commit sends no description for the new
    /// `@` and must leave it undescribed.
    #[tokio::test]
    async fn test_new_commit_default_description() {
        use v1alpha::CommandKind::Commit;
        use v1alpha::CommandKind::Custom;
        use v1alpha::CommandKind::New;
        let served = Served::new();
        std::fs::write(
            served.temp_dir.path().join("config.toml"),
            "templates.new_description = '\"started\"'\n",
        )
        .unwrap();
        let explicit = vec![v1alpha::action::Action::NewCommit(
            v1alpha::NewCommitAction {
                description: Some(v1alpha::DescriptionSpec {
                    source: Some(v1alpha::description_spec::Source::Exact(String::new())),
                    add_trailers: false,
                }),
                ..Default::default()
            },
        )];
        for (id, uniform, kind, steps, expected) in [
            ("t1", true, New, new_commit(), "started\n"),
            ("t2", true, Custom, new_commit(), "started\n"),
            ("t3", true, New, explicit.clone(), ""),
            ("t4", true, Custom, explicit.clone(), ""),
            ("t5", false, New, new_commit(), "started\n"),
            ("t6", false, Commit, new_commit(), ""),
            ("t7", false, Custom, new_commit(), ""),
            ("t8", false, Custom, explicit, ""),
        ] {
            let result = served
                .run_with(id, kind, steps, |spec| {
                    spec.uniform_default_description = uniform;
                })
                .await;
            assert_eq!(
                result.transaction.as_ref().unwrap().state(),
                v1alpha::TransactionState::Succeeded,
                "{result:?}"
            );
            assert_eq!(
                output_description(&served, &result, 0),
                expected,
                "{id} ({kind:?}, uniform: {uniform})"
            );
        }
    }

    /// "Already editing that commit." is about the invocation's workspace:
    /// an edit step that moves another workspace to this one's @ still runs.
    #[tokio::test]
    async fn test_edit_of_another_workspace_is_not_already_editing() {
        let served = Served::new();
        let edit = |workspaces| {
            vec![v1alpha::action::Action::SetWorkingCopy(
                v1alpha::SetWorkingCopyAction {
                    commit: Some(v1alpha::CommitSelector {
                        selector: Some(v1alpha::commit_selector::Selector::Revset("@".to_owned())),
                    }),
                    mode: v1alpha::WorkingCopyMode::Edit.into(),
                    workspaces,
                },
            )]
        };
        // This workspace already edits @: no operation.
        let result = served
            .run(
                "t1",
                v1alpha::CommandKind::Edit,
                edit(Some(v1alpha::set_working_copy_action::Workspaces::Current(
                    v1alpha::Selected {},
                ))),
            )
            .await;
        let transaction = result.transaction.as_ref().unwrap();
        assert_eq!(transaction.state(), v1alpha::TransactionState::Succeeded);
        assert!(transaction.operation_ids.is_empty());
        // Another workspace moves to it: an operation.
        let result = served
            .run(
                "t2",
                v1alpha::CommandKind::Edit,
                edit(Some(v1alpha::set_working_copy_action::Workspaces::Named(
                    "other".to_owned(),
                ))),
            )
            .await;
        let transaction = result.transaction.as_ref().unwrap();
        assert_eq!(transaction.state(), v1alpha::TransactionState::Succeeded);
        assert_eq!(transaction.operation_ids.len(), 1, "{result:?}");
    }

    /// A destination revset that matches nothing is a user error, as in
    /// stock jj (`compute_commit_location`), for `jj new` and `jj rebase`
    /// alike: neither may reach jj-lib with no parents.
    #[tokio::test]
    async fn test_no_parents_is_a_user_error() {
        let served = Served::new();
        let onto = || {
            Some(v1alpha::Location {
                onto: Some(v1alpha::RevisionSet {
                    selector: Some(v1alpha::revision_set::Selector::Revset("none()".to_owned())),
                }),
                ..Default::default()
            })
        };
        let new = v1alpha::action::Action::NewCommit(v1alpha::NewCommitAction {
            location: onto(),
            ..Default::default()
        });
        let rebase = v1alpha::action::Action::MoveCommits(v1alpha::MoveCommitsAction {
            location: onto(),
            target: Some(v1alpha::move_commits_action::Target::Revisions(
                v1alpha::RevisionSet {
                    selector: Some(v1alpha::revision_set::Selector::Revset("@".to_owned())),
                },
            )),
            ..Default::default()
        });
        for (id, command, action) in [
            ("t1", v1alpha::CommandKind::New, new),
            ("t2", v1alpha::CommandKind::Rebase, rebase),
        ] {
            let result = served.run(id, command, vec![action]).await;
            let transaction = result.transaction.as_ref().unwrap();
            assert_eq!(
                transaction.state(),
                v1alpha::TransactionState::Failed,
                "{result:?}"
            );
            let error = transaction.error.as_ref().unwrap();
            assert_eq!(error.message, "No revisions found to use as parent");
            assert_eq!(error.code, i32::from(tonic::Code::InvalidArgument));
        }
    }

    /// As stock jj's `plan_rebase_revisions`, `plan_rebase_source` and
    /// `plan_rebase_branch`: the commits to rebase are resolved before the
    /// destination, so their error comes first.
    #[tokio::test]
    async fn test_rebase_resolves_the_target_first() {
        let served = Served::new();
        let revset = |text: &str| v1alpha::RevisionSet {
            selector: Some(v1alpha::revision_set::Selector::Revset(text.to_owned())),
        };
        for (id, target) in [
            (
                "t1",
                v1alpha::move_commits_action::Target::Revisions(revset("nonexistent")),
            ),
            (
                "t2",
                v1alpha::move_commits_action::Target::Sources(revset("nonexistent")),
            ),
            (
                "t3",
                v1alpha::move_commits_action::Target::Branches(revset("nonexistent")),
            ),
        ] {
            let rebase = v1alpha::action::Action::MoveCommits(v1alpha::MoveCommitsAction {
                location: Some(v1alpha::Location {
                    onto: Some(revset("none()")),
                    ..Default::default()
                }),
                target: Some(target),
                ..Default::default()
            });
            let result = served
                .run(id, v1alpha::CommandKind::Rebase, vec![rebase])
                .await;
            let transaction = result.transaction.as_ref().unwrap();
            assert_eq!(transaction.state(), v1alpha::TransactionState::Failed);
            let message = &transaction.error.as_ref().unwrap().message;
            assert!(message.contains("`nonexistent`"), "{message}");
        }
    }

    #[tokio::test]
    async fn test_panic_after_publish_is_not_failed() {
        let served = Served::new();
        served
            .services
            .0
            .panic_after_publish
            .store(true, Ordering::SeqCst);
        let result = served
            .run("t1", v1alpha::CommandKind::New, new_commit())
            .await;
        let transaction = result.transaction.as_ref().unwrap();
        assert_eq!(
            transaction.state(),
            v1alpha::TransactionState::SucceededWithErrors
        );
        assert_eq!(
            result.integration_outcome(),
            v1alpha::IntegrationOutcome::Accepted
        );
        // The published operation is the repository's head.
        let invocation = served.invocation().await;
        let head = {
            let workspaces = &served.services.0.workspaces;
            // The panic poisoned the cached workspace: the first lock evicts
            // it, and the next get reloads it.
            let poisoned = workspaces.get(&invocation).unwrap();
            assert!(workspaces.lock(&poisoned).is_err());
            let entry = workspaces.get(&invocation).unwrap();
            let workspace = workspaces.lock(&entry).unwrap();
            engine::load_repo_reporting(&workspace, &invocation, &mut vec![]).unwrap()
        };
        assert_eq!(
            transaction.operation_ids,
            vec![head.op_id().as_bytes().to_vec()]
        );
        let error = transaction.error.as_ref().unwrap();
        assert!(error.message.contains("was published"), "{}", error.message);
        // With its details, as a failed transaction's error.
        let info = error
            .details
            .iter()
            .find(|detail| detail.type_url == "type.googleapis.com/google.rpc.ErrorInfo")
            .map(|detail| {
                <jj_daemon_api::protos::google::rpc::ErrorInfo as prost::Message>::decode(
                    detail.value.as_slice(),
                )
                .unwrap()
            })
            .unwrap();
        assert_eq!(info.reason, "INTERNAL");
        // The ledger recorded the same.
        assert_eq!(
            served.services.0.ledger.lookup("t1").unwrap(),
            Lookup::Done(served.workspace.clone(), Box::new(result.clone()))
        );
        assert_eq!(&served.get("t1").await, transaction);
    }

    #[tokio::test]
    async fn test_panic_during_publish_is_unresolved() {
        let join_error = tokio::spawn(async { panic!("test panic") })
            .await
            .unwrap_err();
        let result = finished_result("transactions/t1", Err(join_error), Progress::Publishing);
        let transaction = result.transaction.unwrap();
        assert_eq!(transaction.state(), v1alpha::TransactionState::Unresolved);
        assert!(transaction.operation_ids.is_empty());
    }

    #[tokio::test]
    async fn test_panic_before_publish_is_failed() {
        let join_error = tokio::spawn(async { panic!("test panic") })
            .await
            .unwrap_err();
        let result = finished_result("transactions/t1", Err(join_error), Progress::NotPublished);
        let transaction = result.transaction.unwrap();
        assert_eq!(transaction.state(), v1alpha::TransactionState::Failed);
    }

    #[test]
    fn test_error_during_publish_is_unresolved() {
        let err = DaemonError::internal("cannot remove an old operation head");
        let result = finished_result("transactions/t1", Ok(Err(err)), Progress::Publishing);
        let transaction = result.transaction.unwrap();
        assert_eq!(transaction.state(), v1alpha::TransactionState::Unresolved);
        assert!(transaction.operation_ids.is_empty());
        let message = &transaction.error.as_ref().unwrap().message;
        assert!(
            message.contains("cannot remove an old operation head"),
            "{message}"
        );
    }

    #[test]
    fn test_error_before_publish_is_failed() {
        let err = DaemonError::internal("cannot write the operation");
        let result = finished_result("transactions/t1", Ok(Err(err)), Progress::NotPublished);
        let transaction = result.transaction.unwrap();
        assert_eq!(transaction.state(), v1alpha::TransactionState::Failed);
        assert_eq!(
            transaction.error.unwrap().message,
            "cannot write the operation"
        );
    }

    /// How [`edit_with_a_failed_publish`]'s publish fails.
    #[derive(Clone, Copy)]
    enum EditFailure {
        /// At the head update, before the operation becomes a head.
        BeforeHead,
        /// After the operation became a head.
        AfterHead,
        /// As `BeforeHead`, with the error jj-server answers when another
        /// machine moved the workspace's record.
        MovedOnServer,
    }

    /// Runs transaction `t1`, `jj edit` of a commit with another tree, in a
    /// VFS workspace whose publish fails (`failure`) after jjfsd checked the
    /// new `@` out; jjfsd answers the checkouts. Returns jjfsd, the old root,
    /// the new one, the result, and the head operation before the command.
    async fn edit_with_a_failed_publish(
        harness: &crate::vfs::testutil::Harness,
        failure: EditFailure,
    ) -> (
        crate::vfs::testutil::ScriptedJjfsd,
        Vec<u8>,
        Vec<u8>,
        v1alpha::TransactionResult,
        jj_lib::op_store::OperationId,
    ) {
        use jjfsd_proto::v1alpha::control_from_daemon::Msg as ToJjfsd;
        use jjfsd_proto::v1alpha::control_from_jjfsd::Msg as FromJjfsd;

        use crate::vfs::testutil::Content;
        use crate::vfs::testutil::ScriptedJjfsd;

        harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
        // A commit `other` beside `@`, which also makes the head unique.
        let repo = harness.repo();
        let mut tx = repo.start_transaction();
        let tree = crate::vfs::testutil::write_tree(repo.store(), &[("b", Content::File(b"b\n"))]);
        tx.repo_mut()
            .new_commit(vec![repo.store().root_commit_id().clone()], tree)
            .set_description(format!("other {}", harness.backing.display()))
            .write()
            .block_on()
            .unwrap();
        tx.commit("test: other").block_on().unwrap();
        let before = harness.repo().op_id().clone();
        let mut jjfsd = ScriptedJjfsd::attach(harness).await;
        let old_root = jjfsd.root.clone();
        let daemon = harness.daemon().clone();
        let entry = crate::vfs::registry_entry(&daemon, &harness.workspace).unwrap();
        let invocation = Arc::new(crate::vfs::background_invocation(&daemon, &entry).unwrap());
        let workspace = v1alpha::WorkspaceRef {
            repository_id: harness.workspace.repository_id.clone(),
            workspace_name: harness.workspace.workspace_name.clone(),
        };
        let spec = v1alpha::TransactionSpec {
            workspace: Some(workspace.clone()),
            transaction_id: "t1".to_owned(),
            command: v1alpha::CommandKind::Edit.into(),
            integration: v1alpha::IntegrationPolicy::Publish.into(),
            end: v1alpha::TransactionEnd::Finish.into(),
            // `jj edit` of another commit, with another tree.
            steps: vec![v1alpha::Step {
                label: String::new(),
                action: Some(v1alpha::Action {
                    action: Some(v1alpha::action::Action::SetWorkingCopy(
                        v1alpha::SetWorkingCopyAction {
                            commit: Some(v1alpha::CommitSelector {
                                selector: Some(v1alpha::commit_selector::Selector::Revset(
                                    r#"description(substring:"other /")"#.to_owned(),
                                )),
                            }),
                            mode: v1alpha::WorkingCopyMode::Edit.into(),
                            workspaces: Some(
                                v1alpha::set_working_copy_action::Workspaces::Current(
                                    v1alpha::Selected {},
                                ),
                            ),
                        },
                    )),
                }),
            }],
            ..Default::default()
        };
        assert_eq!(
            daemon.ledger.begin("t1", &workspace).unwrap(),
            Lookup::Unknown
        );
        match failure {
            EditFailure::BeforeHead => crate::publish::fail_head_updates(before.clone(), 1),
            EditFailure::AfterHead => daemon.fail_after_head_update.store(true, Ordering::SeqCst),
            EditFailure::MovedOnServer => {
                crate::publish::fail_head_updates(before.clone(), 1);
                daemon.fail_as_moved_on_server.store(true, Ordering::SeqCst);
            }
        }
        let (out, _out_rx) = tokio::sync::mpsc::channel(16);
        let (_answer_tx, answers) = mpsc::channel();
        let run = tokio::spawn(run_transaction(
            daemon.clone(),
            invocation,
            spec,
            workspace,
            out,
            answers,
        ));
        // The command's snapshot: nothing changed.
        let ToJjfsd::SnapshotRequest(request) = jjfsd.next_request().await else {
            panic!("expected a snapshot request");
        };
        jjfsd
            .send(FromJjfsd::SnapshotResult(
                jjfsd_proto::v1alpha::SnapshotResult {
                    request_id: request.request_id,
                    snapshot_gen: 1,
                    entries: vec![],
                    base_root_tree_id: old_root.clone(),
                },
            ))
            .await;
        // The strict checkout of the new `@`.
        let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
            panic!("expected a checkout request");
        };
        assert_ne!(request.root_tree_id, old_root);
        let new_root = request.root_tree_id.clone();
        jjfsd
            .send(FromJjfsd::CheckoutDone(
                jjfsd_proto::v1alpha::CheckoutDone {
                    request_id: request.request_id,
                },
            ))
            .await;
        jjfsd.root = new_root.clone();
        if matches!(failure, EditFailure::MovedOnServer) {
            // Refused as moved: the old tree is checked out again.
            let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
                panic!("expected a checkout request back");
            };
            assert_eq!(request.root_tree_id, old_root);
            jjfsd
                .send(FromJjfsd::CheckoutDone(
                    jjfsd_proto::v1alpha::CheckoutDone {
                        request_id: request.request_id,
                    },
                ))
                .await;
            jjfsd.root = old_root.clone();
        }
        let result = run.await.unwrap();
        (jjfsd, old_root, new_root, result, before)
    }

    /// `jj edit` in a VFS workspace whose publish fails at the head update,
    /// after jjfsd checked the new `@` out: the failure doesn't say that the
    /// operation didn't become a head, so the record stays, the mount keeps
    /// the new tree, and the transaction is unresolved, not failed.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_vfs_publish_failure_after_checkout_is_unresolved() {
        let harness = crate::vfs::testutil::Harness::new().await;
        let (mut jjfsd, _, _, result, before) =
            edit_with_a_failed_publish(&harness, EditFailure::BeforeHead).await;
        let transaction = result.transaction.unwrap();
        assert_eq!(transaction.state(), v1alpha::TransactionState::Unresolved);
        let message = &transaction.error.as_ref().unwrap().message;
        assert!(message.contains("couldn't settle"), "{message}");
        // Nothing was published, and no checkout back: jj-daemon wakes the
        // snapshot task instead, which settles the record.
        assert_eq!(harness.repo().op_id(), &before);
        let jjfsd_proto::v1alpha::control_from_daemon::Msg::SnapshotRequest(_) =
            jjfsd.next_request().await
        else {
            panic!("expected the woken snapshot task's request, not a checkout");
        };
    }

    /// The publish fails and can't be settled, and the mount stays idle:
    /// nothing else would settle the ledger's unresolved record, so jj-daemon
    /// wakes the snapshot task, whose snapshot publishes the operation after
    /// all.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_unsettled_publish_wakes_the_snapshot_task() {
        let harness = crate::vfs::testutil::Harness::new().await;
        let (mut jjfsd, _, new_root, result, _) =
            edit_with_a_failed_publish(&harness, EditFailure::BeforeHead).await;
        assert_eq!(
            result.transaction.unwrap().state(),
            v1alpha::TransactionState::Unresolved
        );
        answer_woken_snapshot(&mut jjfsd, new_root).await;
        wait_for_ledger_state(
            harness.daemon(),
            v1alpha::TransactionState::SucceededWithErrors,
        )
        .await;
    }

    /// Answers the snapshot request of the snapshot task that jj-daemon
    /// woke, with no changes on top of `base`.
    async fn answer_woken_snapshot(jjfsd: &mut crate::vfs::testutil::ScriptedJjfsd, base: Vec<u8>) {
        let jjfsd_proto::v1alpha::control_from_daemon::Msg::SnapshotRequest(request) =
            jjfsd.next_request().await
        else {
            panic!("expected a snapshot request");
        };
        jjfsd
            .send(
                jjfsd_proto::v1alpha::control_from_jjfsd::Msg::SnapshotResult(
                    jjfsd_proto::v1alpha::SnapshotResult {
                        request_id: request.request_id,
                        snapshot_gen: 2,
                        entries: vec![],
                        base_root_tree_id: base,
                    },
                ),
            )
            .await;
    }

    /// Waits until the ledger records `t1` as done, in `state`.
    async fn wait_for_ledger_state(daemon: &Daemon, state: v1alpha::TransactionState) {
        for _ in 0..200 {
            if let Lookup::Done(_, result) = daemon.ledger.lookup("t1").unwrap()
                && result.transaction.unwrap().state() == state
            {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        panic!("the ledger doesn't record t1 as {state:?}");
    }

    /// The publish fails after the operation became a head: the command was
    /// applied, and its result says so, with its operation, and an error.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_vfs_failure_after_the_head_update_is_succeeded_with_errors() {
        let harness = crate::vfs::testutil::Harness::new().await;
        let (mut jjfsd, _, _, result, _) =
            edit_with_a_failed_publish(&harness, EditFailure::AfterHead).await;
        let transaction = result.transaction.unwrap();
        assert_eq!(
            transaction.state(),
            v1alpha::TransactionState::SucceededWithErrors
        );
        let repo = harness.repo();
        assert!(
            repo.operation()
                .metadata()
                .description
                .starts_with("edit commit")
        );
        assert_eq!(
            transaction.operation_ids,
            [repo.op_id().as_bytes().to_vec()]
        );
        jjfsd.expect_no_request().await;
    }

    /// The publish is refused as moved by jj-server: the old tree is checked
    /// out again, and the command failed and changed nothing.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_vfs_command_refused_as_moved_is_failed() {
        let harness = crate::vfs::testutil::Harness::new().await;
        let (mut jjfsd, _, _, result, _) =
            edit_with_a_failed_publish(&harness, EditFailure::MovedOnServer).await;
        let transaction = result.transaction.unwrap();
        assert_eq!(transaction.state(), v1alpha::TransactionState::Failed);
        assert!(transaction.operation_ids.is_empty());
        let message = &transaction.error.as_ref().unwrap().message;
        assert!(message.contains("changed nothing"), "{message}");
        assert_eq!(
            harness.repo().operation().metadata().description,
            "test: other"
        );
        jjfsd.expect_no_request().await;
    }

    /// The state the ledger records for `t1`.
    fn ledger_state(daemon: &Daemon) -> (v1alpha::TransactionState, Vec<Vec<u8>>) {
        let Lookup::Done(_, result) = daemon.ledger.lookup("t1").unwrap() else {
            panic!("t1 isn't done");
        };
        let transaction = result.transaction.unwrap();
        (transaction.state(), transaction.operation_ids)
    }

    /// A transaction left unresolved by a failed publish, whose operation a later snapshot publishes after all: the
    /// ledger then records it as applied, with its operation.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_unresolved_vfs_command_published_later_is_succeeded() {
        let harness = crate::vfs::testutil::Harness::new().await;
        let (mut jjfsd, _, new_root, _, _) =
            edit_with_a_failed_publish(&harness, EditFailure::BeforeHead).await;
        // The woken snapshot task's snapshot settles the record.
        answer_woken_snapshot(&mut jjfsd, new_root).await;
        wait_for_ledger_state(
            harness.daemon(),
            v1alpha::TransactionState::SucceededWithErrors,
        )
        .await;
        let repo = harness.repo();
        assert!(
            repo.operation()
                .metadata()
                .description
                .starts_with("edit commit")
        );
        let (state, operation_ids) = ledger_state(harness.daemon());
        assert_eq!(state, v1alpha::TransactionState::SucceededWithErrors);
        assert_eq!(operation_ids, [repo.op_id().as_bytes().to_vec()]);
    }

    /// As above, but jjfsd attaches again with the old tree: the command's
    /// operation is dropped, and the ledger records the transaction as
    /// failed.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_unresolved_vfs_command_dropped_later_is_failed() {
        let harness = crate::vfs::testutil::Harness::new().await;
        let (jjfsd, old_root, _, _, _) =
            edit_with_a_failed_publish(&harness, EditFailure::BeforeHead).await;
        drop(jjfsd);
        let _jjfsd = crate::vfs::testutil::ScriptedJjfsd::try_attach_at(&harness, old_root)
            .await
            .unwrap();
        let (state, operation_ids) = ledger_state(harness.daemon());
        assert_eq!(state, v1alpha::TransactionState::Failed);
        assert!(operation_ids.is_empty());
    }

    /// The publish returns an error after the operation became a head, as
    /// when removing the old heads fails: the transaction is unresolved, not
    /// failed, so a client doesn't run it again.
    #[tokio::test]
    async fn test_failed_head_update_is_unresolved() {
        let served = Served::new();
        let head_op = async || {
            let invocation = served.invocation().await;
            let workspaces = &served.services.0.workspaces;
            let entry = workspaces.get(&invocation).unwrap();
            let workspace = workspaces.lock(&entry).unwrap();
            engine::load_repo_reporting(&workspace, &invocation, &mut vec![])
                .unwrap()
                .op_id()
                .clone()
        };
        let before = head_op().await;
        served
            .services
            .0
            .fail_after_head_update
            .store(true, Ordering::SeqCst);
        let result = served
            .run("t1", v1alpha::CommandKind::New, new_commit())
            .await;
        let transaction = result.transaction.as_ref().unwrap();
        assert_eq!(transaction.state(), v1alpha::TransactionState::Unresolved);
        assert!(transaction.operation_ids.is_empty());
        // The operation was published all the same.
        assert_ne!(head_op().await, before);
        // GetTransaction answers the same.
        assert_eq!(&served.get("t1").await, transaction);
    }

    /// A drain while the result is being written reports the transaction as
    /// active: jj-daemon mustn't stop before the result is recorded.
    #[tokio::test]
    async fn test_drain_waits_for_the_recorded_result() {
        let served = Served::new();
        let services = served.services.clone();
        let during_finish = Arc::new(Mutex::new(None));
        let seen = during_finish.clone();
        *served.services.0.ledger.pause_finish.lock().unwrap() = Some(Box::new(move || {
            let drained = services
                .drain_daemon(Request::new(v1alpha::DrainDaemonRequest::default()))
                .block_on()
                .unwrap()
                .into_inner()
                .drained;
            *seen.lock().unwrap() = Some(drained);
        }));
        let result = served
            .run("t1", v1alpha::CommandKind::New, new_commit())
            .await;
        assert_eq!(
            result.transaction.as_ref().unwrap().state(),
            v1alpha::TransactionState::Succeeded
        );
        // While the result was being written, the transaction was active.
        assert_eq!(*during_finish.lock().unwrap(), Some(false));
        // Once it is written, jj-daemon drains.
        assert_eq!(
            served.services.0.ledger.lookup("t1").unwrap(),
            Lookup::Done(served.workspace.clone(), Box::new(result))
        );
        let drained = served
            .services
            .drain_daemon(Request::new(v1alpha::DrainDaemonRequest::default()))
            .await
            .unwrap()
            .into_inner()
            .drained;
        assert!(drained);
    }

    /// The same begin, sent again while the transaction runs, is refused
    /// with TRANSACTION_RUNNING; sent after it finished, it gets the stored
    /// result. The transaction runs once.
    #[tokio::test]
    async fn test_repeated_begin() {
        let served = Served::new();
        let services = &served.services;
        let invocation = served.invocation().await;
        let spec = served.spec(&invocation, "t1", v1alpha::CommandKind::New, new_commit());
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (resume_tx, resume_rx) = mpsc::channel::<()>();
        *services.0.pause_work.lock().unwrap() = Some(Box::new(move || {
            started_tx.send(()).ok();
            resume_rx.recv().ok();
        }));

        let mut first = services
            .execute_transaction(begin_request(spec.clone()))
            .await
            .unwrap()
            .into_inner();
        started_rx.await.unwrap();
        // The first is running: the same begin is refused.
        let status = services
            .execute_transaction(begin_request(spec.clone()))
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::Aborted, "{status:?}");
        assert_eq!(reason_of(&status), reason::TRANSACTION_RUNNING);

        resume_tx.send(()).unwrap();
        let result = result_of(&mut first).await;
        let transaction = result.transaction.as_ref().unwrap();
        assert_eq!(transaction.state(), v1alpha::TransactionState::Succeeded);
        assert_eq!(transaction.operation_ids.len(), 1);
        // Finished: the same begin gets the stored result, and nothing runs.
        let mut again = services
            .execute_transaction(begin_request(spec))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(result_of(&mut again).await, result);
        assert_eq!(services.0.active.load(Ordering::SeqCst), 0);
    }

    /// A transaction counts as running after its handler returned, while its
    /// result is recorded, and no longer once the result is sent.
    #[tokio::test]
    async fn test_running_transactions_are_counted() {
        let served = Served::new();
        let services = &served.services;
        let invocation = served.invocation().await;
        let spec = served.spec(&invocation, "t1", v1alpha::CommandKind::New, new_commit());
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (resume_tx, resume_rx) = mpsc::channel::<()>();
        *services.0.pause_work.lock().unwrap() = Some(Box::new(move || {
            started_tx.send(()).ok();
            resume_rx.recv().ok();
        }));
        let while_finishing = Arc::new(Mutex::new(None));
        let seen = while_finishing.clone();
        let daemon = services.0.clone();
        *services.0.ledger.pause_finish.lock().unwrap() = Some(Box::new(move || {
            *seen.lock().unwrap() = Some(daemon.stats.snapshot().transactions_running);
        }));
        let running = |snapshot: jj_daemon_api::debug_v1alpha::GetStatsResponse| {
            (
                snapshot.transactions_running,
                snapshot.transactions_running_peak,
            )
        };
        let deadline = Duration::from_secs(60);

        let mut stream = services
            .execute_transaction(begin_request(spec))
            .await
            .unwrap()
            .into_inner();
        tokio::time::timeout(deadline, started_rx)
            .await
            .expect("the transaction's work didn't start within 60 s")
            .unwrap();
        // The handler has returned; the command runs.
        assert_eq!(running(services.0.stats.snapshot()), (1, 1));

        resume_tx.send(()).unwrap();
        let result = tokio::time::timeout(deadline, result_of(&mut stream))
            .await
            .expect("no result within 60 s");
        assert_eq!(
            result.transaction.as_ref().unwrap().state(),
            v1alpha::TransactionState::Succeeded
        );
        assert_eq!(*while_finishing.lock().unwrap(), Some(1));
        // The result is sent after the transaction's future returned.
        assert_eq!(running(services.0.stats.snapshot()), (0, 1));
    }

    #[tokio::test]
    async fn test_stored_failure_keeps_details() {
        let served = Served::new();
        // A revset that doesn't parse: the error has a reason, a cause and a
        // hint.
        let describe = v1alpha::action::Action::Rewrite(v1alpha::RewriteAction {
            commits: Some(v1alpha::RevisionSet {
                selector: Some(v1alpha::revision_set::Selector::Revset("x(".to_owned())),
            }),
            ..Default::default()
        });
        let result = served
            .run("t1", v1alpha::CommandKind::Describe, vec![describe])
            .await;
        let live = result.transaction.as_ref().unwrap();
        assert_eq!(live.state(), v1alpha::TransactionState::Failed);
        let error = live.error.as_ref().unwrap();
        let type_urls: Vec<&str> = error
            .details
            .iter()
            .map(|any| any.type_url.as_str())
            .collect();
        assert_eq!(
            type_urls,
            [
                "type.googleapis.com/google.rpc.ErrorInfo",
                "type.googleapis.com/jj.daemon.v1alpha.ErrorSources",
                "type.googleapis.com/google.rpc.Help",
            ]
        );
        // GetTransaction and a repeated begin answer with the same details.
        assert_eq!(&served.get("t1").await, live);
        let known = served
            .services
            .0
            .ledger
            .begin("t1", &served.workspace)
            .unwrap();
        assert_eq!(
            known,
            Lookup::Done(served.workspace.clone(), Box::new(result))
        );
    }

    #[test]
    fn test_unresolved_result_has_reason() {
        use prost::Message as _;
        let error = unresolved_result("transactions/t1")
            .transaction
            .unwrap()
            .error
            .unwrap();
        let [info] = &error.details[..] else {
            panic!("{error:?}");
        };
        let info =
            jj_daemon_api::protos::google::rpc::ErrorInfo::decode(info.value.as_slice()).unwrap();
        assert_eq!(info.reason, reason::TRANSACTION_UNRESOLVED);
    }

    /// A query, a command and an attach that find a VFS workspace's command
    /// lock held wait for it, and each wait is counted.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_command_lock_waits_are_counted() {
        let harness = crate::vfs::testutil::Harness::new().await;
        let jjfsd = crate::vfs::testutil::ScriptedJjfsd::attach(&harness).await;
        let daemon = harness.daemon().clone();
        let entry = crate::vfs::registry_entry(&daemon, &harness.workspace).unwrap();
        // Fails right after the lock, at the load: nothing reaches jjfsd.
        let invocation = Arc::new(Invocation {
            at_operation: Some("nonexistent".to_owned()),
            ..crate::vfs::background_invocation(&daemon, &entry).unwrap()
        });
        let calls: [Box<dyn FnOnce() + Send>; 3] = [
            Box::new({
                let (daemon, invocation) = (daemon.clone(), invocation.clone());
                move || {
                    let query = v1alpha::Query {
                        snapshot_policy: v1alpha::SnapshotPolicy::Skip.into(),
                        ..Default::default()
                    };
                    run_query(
                        &daemon,
                        &invocation,
                        &query,
                        &mut Default::default(),
                        &|| false,
                    )
                    .unwrap_err();
                }
            }),
            Box::new({
                let (daemon, invocation) = (daemon.clone(), invocation.clone());
                move || {
                    let spec = v1alpha::TransactionSpec {
                        snapshot_policy: v1alpha::SnapshotPolicy::Skip.into(),
                        ..Default::default()
                    };
                    execute(
                        &daemon,
                        &invocation,
                        &spec,
                        &Mutex::default(),
                        &mut |_| unreachable!(),
                        &mut Default::default(),
                    )
                    .unwrap_err();
                }
            }),
            Box::new({
                let (daemon, workspace, root) = (
                    daemon.clone(),
                    harness.workspace.clone(),
                    jjfsd.root.clone(),
                );
                move || {
                    crate::vfs::flow::reconcile_attach(&daemon, &workspace, &root, "", &|| true)
                        .unwrap();
                }
            }),
        ];
        let lock = daemon
            .vfs
            .command_lock_of(&crate::vfs::key_of(&harness.workspace));
        tokio::task::spawn_blocking(move || {
            for (waits, call) in (1..).zip(calls) {
                let held = lock.lock();
                let waiter = std::thread::spawn(call);
                crate::stats::tests::wait_for_command_lock_waiters(&daemon.stats, waits);
                drop(held);
                waiter.join().unwrap();
                assert_eq!(daemon.stats.snapshot().command_lock_waits, waits);
            }
        })
        .await
        .unwrap();
    }

    /// A query and a transaction that find a VFS workspace's command lock
    /// held for longer than they wait give up with VFS_BUSY, before their
    /// snapshot. The transaction's failure is recorded: a retry under the
    /// same id gets it.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_commands_give_up_waiting_for_the_lock() {
        let harness = crate::vfs::testutil::Harness::new().await;
        let mut jjfsd = crate::vfs::testutil::ScriptedJjfsd::attach(&harness).await;
        let daemon = harness.daemon().clone();
        *daemon.vfs.command_lock_wait.lock().unwrap() =
            Some(Wait::fixed(Duration::from_millis(200)));
        let entry = crate::vfs::registry_entry(&daemon, &harness.workspace).unwrap();
        let invocation = Arc::new(crate::vfs::background_invocation(&daemon, &entry).unwrap());
        let lock = daemon
            .vfs
            .command_lock_of(&crate::vfs::key_of(&harness.workspace));
        // Let go when the test ends, also when it fails.
        let held = lock.lock();
        let is_busy = |err: &DaemonError| {
            err.reason == "VFS_BUSY"
                && err.code == tonic::Code::FailedPrecondition
                && err.hints == ["Run the command again once they finish."]
        };

        let query = tokio::task::spawn_blocking({
            let (daemon, invocation) = (daemon.clone(), invocation.clone());
            move || {
                let query = v1alpha::Query {
                    snapshot_policy: v1alpha::SnapshotPolicy::Auto.into(),
                    ..Default::default()
                };
                run_query(
                    &daemon,
                    &invocation,
                    &query,
                    &mut Default::default(),
                    &|| false,
                )
            }
        });
        let err = tokio::time::timeout(Duration::from_secs(10), query)
            .await
            .expect("the query waits for the lock without a bound")
            .unwrap()
            .unwrap_err();
        assert!(is_busy(&err), "{err:?}");

        let spec = v1alpha::TransactionSpec {
            transaction_id: "busy".to_owned(),
            snapshot_policy: v1alpha::SnapshotPolicy::Auto.into(),
            ..Default::default()
        };
        let workspace = v1alpha::WorkspaceRef {
            repository_id: harness.workspace.repository_id.clone(),
            workspace_name: harness.workspace.workspace_name.clone(),
        };
        assert_eq!(
            daemon.ledger.begin("busy", &workspace).unwrap(),
            Lookup::Unknown
        );
        let (out, _out_rx) = tokio::sync::mpsc::channel(16);
        let (_answer_tx, answers) = mpsc::channel();
        let result = tokio::time::timeout(
            Duration::from_secs(10),
            run_transaction(
                daemon.clone(),
                invocation,
                spec,
                workspace.clone(),
                out,
                answers,
            ),
        )
        .await
        .expect("the transaction waits for the lock without a bound");
        let transaction = result.transaction.clone().unwrap();
        assert_eq!(transaction.state(), v1alpha::TransactionState::Failed);
        let error = transaction.error.unwrap();
        assert_eq!(error.code, tonic::Code::FailedPrecondition as i32);
        let info = error
            .details
            .iter()
            .find(|any| any.type_url == "type.googleapis.com/google.rpc.ErrorInfo")
            .unwrap();
        let info = <jj_daemon_api::protos::google::rpc::ErrorInfo as prost::Message>::decode(
            info.value.as_slice(),
        )
        .unwrap();
        assert_eq!(info.reason, "VFS_BUSY");
        let Lookup::Done(_, recorded) = daemon.ledger.begin("busy", &workspace).unwrap() else {
            panic!("the transaction's result is not recorded");
        };
        assert_eq!(*recorded, result);
        jjfsd.expect_no_request().await;
        drop(held);
    }

    /// While a transaction waits on the user's editor, a query waiting for
    /// the lock doesn't count that time: it waits longer than its budget and
    /// runs once the transaction ends. The edit's end (here an error) ends
    /// the mark.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_editor_time_is_not_counted_against_waiters() {
        let harness = crate::vfs::testutil::Harness::new().await;
        let _jjfsd = crate::vfs::testutil::ScriptedJjfsd::attach(&harness).await;
        let daemon = harness.daemon().clone();
        let budget = Duration::from_millis(200);
        *daemon.vfs.command_lock_wait.lock().unwrap() = Some(Wait {
            budget,
            ceiling: Duration::from_secs(30),
        });
        let entry = crate::vfs::registry_entry(&daemon, &harness.workspace).unwrap();
        let invocation = Arc::new(crate::vfs::background_invocation(&daemon, &entry).unwrap());
        // The query fails right after the lock, at the load.
        let query_invocation = Arc::new(Invocation {
            at_operation: Some("nonexistent".to_owned()),
            ..crate::vfs::background_invocation(&daemon, &entry).unwrap()
        });
        let lock = daemon
            .vfs
            .command_lock_of(&crate::vfs::key_of(&harness.workspace));
        let spec = v1alpha::TransactionSpec {
            command: v1alpha::CommandKind::New.into(),
            snapshot_policy: v1alpha::SnapshotPolicy::Skip.into(),
            steps: vec![v1alpha::Step {
                label: String::new(),
                action: Some(v1alpha::Action {
                    action: Some(v1alpha::action::Action::NewCommit(
                        v1alpha::NewCommitAction {
                            description: Some(v1alpha::DescriptionSpec {
                                source: Some(v1alpha::description_spec::Source::Editor(
                                    Default::default(),
                                )),
                                add_trailers: false,
                            }),
                            ..Default::default()
                        },
                    )),
                }),
            }],
            ..Default::default()
        };
        let work = tokio::task::spawn_blocking(move || {
            let mut query = None;
            let mut interacting = None;
            let err = execute(
                &daemon,
                &invocation,
                &spec,
                &Mutex::default(),
                &mut |_| {
                    interacting = Some(lock.is_interacting());
                    query = Some(std::thread::spawn({
                        let (daemon, invocation) = (daemon.clone(), query_invocation.clone());
                        move || {
                            let query = v1alpha::Query {
                                snapshot_policy: v1alpha::SnapshotPolicy::Skip.into(),
                                ..Default::default()
                            };
                            run_query(
                                &daemon,
                                &invocation,
                                &query,
                                &mut Default::default(),
                                &|| false,
                            )
                            .unwrap_err()
                        }
                    }));
                    crate::stats::tests::wait_for_command_lock_waiters(&daemon.stats, 1);
                    std::thread::sleep(3 * budget);
                    Err(DaemonError::precondition(
                        "INTERACTION_CANCELLED",
                        "editor was aborted",
                    ))
                },
                &mut Default::default(),
            )
            .unwrap_err();
            let query = query.map(|query| query.join().unwrap());
            (err, interacting, lock.is_interacting(), query)
        });
        let (err, interacting, interacting_after, query) =
            tokio::time::timeout(Duration::from_secs(20), work)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(err.reason, "INTERACTION_CANCELLED", "{err:?}");
        assert_eq!(interacting, Some(true));
        assert!(!interacting_after);
        // It got the lock and failed at the load.
        let query = query.unwrap();
        assert_ne!(query.reason, "VFS_BUSY", "{query:?}");
    }

    /// A RunQuery request stream that sends `query` and ends, as jj's does.
    fn query_request(query: v1alpha::Query) -> Request<Streaming<v1alpha::RunQueryRequest>> {
        let messages = tokio_stream::iter([Ok(v1alpha::RunQueryRequest {
            message: Some(v1alpha::run_query_request::Message::Query(query)),
        })]);
        let body = tonic::codec::EncodeBody::new_client(
            tonic_prost::ProstEncoder::default(),
            messages,
            None,
            None,
        );
        Request::new(Streaming::new_request(
            tonic_prost::ProstDecoder::default(),
            body,
            None,
            None,
        ))
    }

    /// The command lock of the harness's VFS workspace.
    fn workspace_command_lock(harness: &crate::vfs::testutil::Harness) -> Arc<CommandLock> {
        harness
            .daemon()
            .vfs
            .command_lock_of(&crate::vfs::key_of(&harness.workspace))
    }

    /// Starts a query in the harness's VFS workspace: its daemon and the
    /// query's RunQuery handler (on a task of its own). `at_operation` is the
    /// query's invocation's. Call with [`workspace_command_lock`] held, so
    /// that the query waits for it whatever the handler's task does first.
    async fn queued_query(
        harness: &crate::vfs::testutil::Harness,
        at_operation: Option<&str>,
        snapshot_policy: v1alpha::SnapshotPolicy,
    ) -> (Arc<Daemon>, tokio::task::JoinHandle<Result<(), Status>>) {
        let daemon = harness.daemon().clone();
        let entry = crate::vfs::registry_entry(&daemon, &harness.workspace).unwrap();
        let invocation = Arc::new(Invocation {
            at_operation: at_operation.map(str::to_owned),
            ..crate::vfs::background_invocation(&daemon, &entry).unwrap()
        });
        daemon
            .invocations
            .lock()
            .unwrap()
            .insert("queued".to_owned(), invocation.clone());
        let query = v1alpha::Query {
            invocation: "queued".to_owned(),
            workspace: Some(invocation.workspace.clone()),
            snapshot_policy: snapshot_policy.into(),
            ..Default::default()
        };
        let services = Services(daemon.clone());
        let handler =
            tokio::spawn(async move { services.run_query(query_request(query)).await.map(drop) });
        (daemon, handler)
    }

    /// Waits until `count` takes of a command lock found it held.
    async fn command_lock_waiters(daemon: &Arc<Daemon>, count: u64) {
        let daemon = daemon.clone();
        tokio::task::spawn_blocking(move || {
            crate::stats::tests::wait_for_command_lock_waiters(&daemon.stats, count);
        })
        .await
        .unwrap();
    }

    /// A query waiting for the command lock stops waiting when its client
    /// goes away (tonic drops the handler), before the holder lets go, and
    /// never runs.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_queued_query_stops_when_its_client_goes_away() {
        let harness = crate::vfs::testutil::Harness::new().await;
        let mut jjfsd = crate::vfs::testutil::ScriptedJjfsd::attach(&harness).await;
        let lock = workspace_command_lock(&harness);
        // Let go when the test ends, also when it fails.
        let held = lock.lock();
        let (daemon, handler) = queued_query(&harness, None, v1alpha::SnapshotPolicy::Auto).await;
        command_lock_waiters(&daemon, 1).await;
        assert_eq!(daemon.stats.snapshot().command_lock_waiting, 1);

        handler.abort();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while daemon.stats.snapshot().command_lock_waiting != 0 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the query still waits for the lock"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(daemon.stats.snapshot().command_lock_waits, 1);
        drop(held);
        // It never takes the lock, so it never snapshots.
        jjfsd.expect_no_request().await;
        assert!(lock.try_lock().is_some());
    }

    /// The end of a query's request stream, right after the query, doesn't
    /// mean its client went away: the queued query runs once the lock is
    /// let go.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_queued_query_runs_after_its_stream_ended() {
        let harness = crate::vfs::testutil::Harness::new().await;
        let _jjfsd = crate::vfs::testutil::ScriptedJjfsd::attach(&harness).await;
        // Fails right after the lock, at the load.
        let lock = workspace_command_lock(&harness);
        let held = lock.lock();
        let (daemon, handler) =
            queued_query(&harness, Some("nonexistent"), v1alpha::SnapshotPolicy::Skip).await;
        command_lock_waiters(&daemon, 1).await;
        // Longer than a waiting take takes to notice its client is gone.
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(daemon.stats.snapshot().command_lock_waiting, 1);
        drop(held);
        let status = tokio::time::timeout(Duration::from_secs(10), handler)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert_ne!(status.code(), tonic::Code::Cancelled, "{status:?}");
        assert_ne!(reason_of(&status), "CLIENT_GONE", "{status:?}");
        assert_ne!(reason_of(&status), "VFS_BUSY", "{status:?}");
    }

    /// Runs `jj status` (a query that snapshots) in the harness's VFS
    /// workspace, on a blocking thread.
    fn vfs_status(
        harness: &crate::vfs::testutil::Harness,
    ) -> tokio::task::JoinHandle<Result<(), DaemonError>> {
        vfs_status_with(harness, v1alpha::SnapshotPolicy::Auto)
    }

    /// [`vfs_status`] with the snapshot policy `policy`.
    fn vfs_status_with(
        harness: &crate::vfs::testutil::Harness,
        policy: v1alpha::SnapshotPolicy,
    ) -> tokio::task::JoinHandle<Result<(), DaemonError>> {
        let daemon = harness.daemon().clone();
        let entry = crate::vfs::registry_entry(&daemon, &harness.workspace).unwrap();
        let invocation = crate::vfs::background_invocation(&daemon, &entry).unwrap();
        tokio::task::spawn_blocking(move || {
            let query = v1alpha::Query {
                kind: Some(v1alpha::query::Kind::Status(Default::default())),
                snapshot_policy: policy.into(),
                ..Default::default()
            };
            let mut held = crate::vfs::HeldNotices::default();
            let result = run_query(&daemon, &invocation, &query, &mut held, &|| false).map(drop);
            daemon.vfs.command_ended(held, result.is_ok());
            result
        })
    }

    /// Runs a transaction with an empty spec in the harness's VFS workspace,
    /// on a blocking thread: it snapshots, then fails as not implemented.
    fn vfs_transaction(
        harness: &crate::vfs::testutil::Harness,
    ) -> tokio::task::JoinHandle<Result<(), DaemonError>> {
        let daemon = harness.daemon().clone();
        let entry = crate::vfs::registry_entry(&daemon, &harness.workspace).unwrap();
        let invocation = crate::vfs::background_invocation(&daemon, &entry).unwrap();
        tokio::task::spawn_blocking(move || {
            let spec = v1alpha::TransactionSpec {
                snapshot_policy: v1alpha::SnapshotPolicy::Auto.into(),
                ..Default::default()
            };
            let mut held = crate::vfs::HeldNotices::default();
            let result = execute(
                &daemon,
                &invocation,
                &spec,
                &Mutex::default(),
                &mut |_| unreachable!(),
                &mut held,
            )
            .map(drop);
            daemon.vfs.command_ended(held, result.is_ok());
            result
        })
    }

    /// Checks that `query` is still running a while after it started:
    /// waiting for jjfsd's session, not failed.
    async fn expect_waiting(query: &mut tokio::task::JoinHandle<Result<(), DaemonError>>) {
        tokio::time::sleep(Duration::from_millis(300)).await;
        if query.is_finished() {
            panic!(
                "the query didn't wait for jjfsd: {:?}",
                query.await.unwrap()
            );
        }
    }

    /// Answers the next request, which must be a snapshot request, with no
    /// changes on top of `jjfsd`'s root.
    async fn answer_snapshot(jjfsd: &mut crate::vfs::testutil::ScriptedJjfsd) {
        let jjfsd_proto::v1alpha::control_from_daemon::Msg::SnapshotRequest(request) =
            jjfsd.next_request().await
        else {
            panic!("expected a snapshot request");
        };
        jjfsd
            .send(
                jjfsd_proto::v1alpha::control_from_jjfsd::Msg::SnapshotResult(
                    jjfsd_proto::v1alpha::SnapshotResult {
                        request_id: request.request_id,
                        snapshot_gen: 1,
                        entries: vec![],
                        base_root_tree_id: jjfsd.root.clone(),
                    },
                ),
            )
            .await;
    }

    /// Drops `jjfsd`, as when its stream breaks, and waits until jj-daemon
    /// has dropped its session.
    async fn break_stream(
        harness: &crate::vfs::testutil::Harness,
        jjfsd: crate::vfs::testutil::ScriptedJjfsd,
    ) {
        drop(jjfsd);
        let key = crate::vfs::key_of(&harness.workspace);
        tokio::time::timeout(Duration::from_secs(10), async {
            while harness.daemon().vfs.sessions.session_id(&key).is_some() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the session outlived its stream");
    }

    /// A command that starts after jjfsd's stream broke, before jjfsd
    /// attaches again, waits for the new session instead of failing.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_command_waits_for_reattach_after_a_broken_stream() {
        let harness = crate::vfs::testutil::Harness::new().await;
        let jjfsd = crate::vfs::testutil::ScriptedJjfsd::attach(&harness).await;
        let root = jjfsd.root.clone();
        break_stream(&harness, jjfsd).await;
        let mut query = vfs_status(&harness);
        expect_waiting(&mut query).await;
        let mut jjfsd = crate::vfs::testutil::ScriptedJjfsd::try_attach_at(&harness, root)
            .await
            .unwrap();
        answer_snapshot(&mut jjfsd).await;
        query.await.unwrap().unwrap();
    }

    /// The same for a transaction.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_transaction_waits_for_reattach_after_a_broken_stream() {
        let harness = crate::vfs::testutil::Harness::new().await;
        let jjfsd = crate::vfs::testutil::ScriptedJjfsd::attach(&harness).await;
        let root = jjfsd.root.clone();
        break_stream(&harness, jjfsd).await;
        let mut transaction = vfs_transaction(&harness);
        expect_waiting(&mut transaction).await;
        let mut jjfsd = crate::vfs::testutil::ScriptedJjfsd::try_attach_at(&harness, root)
            .await
            .unwrap();
        answer_snapshot(&mut jjfsd).await;
        // Past the snapshot, the empty spec's command kind is refused.
        let err = transaction.await.unwrap().unwrap_err();
        assert_eq!(err.reason, "ACTION_NOT_IMPLEMENTED", "{err:?}");
    }

    /// A command that starts while jjfsd attaches again, held at `point`
    /// (the old session closed, the new one not in), waits for the new
    /// session instead of failing.
    /// Without `old_session`, the attach is jjfsd's first one.
    async fn command_during_attach(point: crate::vfs::control::AttachPoint, old_session: bool) {
        let harness = crate::vfs::testutil::Harness::new().await;
        let old = if old_session {
            Some(crate::vfs::testutil::ScriptedJjfsd::attach(&harness).await)
        } else {
            None
        };
        let root = crate::vfs::testutil::ScriptedJjfsd::listed_root(&harness).await;
        let (reached_tx, reached) = tokio::sync::oneshot::channel();
        let (release, release_rx) = mpsc::channel::<()>();
        let mut reached_tx = Some(reached_tx);
        *harness.daemon().vfs.sessions.attach_pause.lock().unwrap() = Some(Box::new(move |at| {
            if at == point
                && let Some(tx) = reached_tx.take()
            {
                tx.send(()).unwrap();
                release_rx.recv().unwrap();
            }
        }));
        let mut attach = std::pin::pin!(crate::vfs::testutil::ScriptedJjfsd::try_attach_at(
            &harness,
            root.clone()
        ));
        tokio::select! {
            _ = &mut attach => panic!("the attach wasn't held"),
            reached = reached => reached.unwrap(),
        }
        let key = crate::vfs::key_of(&harness.workspace);
        assert_eq!(harness.daemon().vfs.sessions.session_id(&key), None);
        let mut query = vfs_status(&harness);
        tokio::select! {
            _ = &mut attach => panic!("the attach wasn't held"),
            () = expect_waiting(&mut query) => {}
        }
        release.send(()).unwrap();
        let mut jjfsd = tokio::time::timeout(Duration::from_secs(20), attach)
            .await
            .expect("the attach didn't end")
            .unwrap();
        answer_snapshot(&mut jjfsd).await;
        query.await.unwrap().unwrap();
        drop(old);
    }

    /// Window: the attach closed the old session and waits for the command
    /// lock for its reconcile.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_command_waits_for_attach_before_its_reconcile() {
        command_during_attach(crate::vfs::control::AttachPoint::BeforeReconcile, true).await;
    }

    /// The same for jjfsd's first attach (say, after jj-daemon restarted):
    /// no session ended, but an attach is in progress.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_command_waits_for_a_first_attach() {
        command_during_attach(crate::vfs::control::AttachPoint::BeforeReconcile, false).await;
    }

    /// Window: the reconcile released the command lock, and the new session
    /// isn't in yet.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_command_waits_for_attach_after_its_reconcile() {
        command_during_attach(crate::vfs::control::AttachPoint::BeforeInstall, true).await;
    }

    /// jjfsd doesn't come back: the command waits as long as the bound, no
    /// longer, then fails with `VFS_NOT_ATTACHED` and says what to do.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_command_wait_for_session_is_bounded() {
        let harness = crate::vfs::testutil::Harness::new().await;
        let wait = Duration::from_millis(800);
        harness.daemon().vfs.sessions.set_session_wait(wait);
        let jjfsd = crate::vfs::testutil::ScriptedJjfsd::attach(&harness).await;
        break_stream(&harness, jjfsd).await;
        let start = std::time::Instant::now();
        let err = tokio::time::timeout(Duration::from_secs(20), vfs_status(&harness))
            .await
            .expect("the wait isn't bounded")
            .unwrap()
            .unwrap_err();
        let elapsed = start.elapsed();
        assert_eq!(err.reason, "VFS_NOT_ATTACHED", "{err:?}");
        assert!(
            err.hints.iter().any(|hint| hint.contains("reconnects")),
            "{err:?}"
        );
        assert!(
            elapsed >= wait,
            "failed after {elapsed:?}, before the bound"
        );
        assert!(elapsed < wait + Duration::from_secs(5), "{elapsed:?}");
    }

    /// A workspace jjfsd never attached to, long after jj-daemon started,
    /// fails at once, as before.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_command_without_any_session_fails_at_once() {
        let harness = crate::vfs::testutil::Harness::new().await;
        let sessions = &harness.daemon().vfs.sessions;
        sessions.set_session_wait(Duration::from_secs(30));
        sessions.set_started(std::time::Instant::now() - Duration::from_secs(60));
        let start = std::time::Instant::now();
        let err = tokio::time::timeout(Duration::from_secs(20), vfs_status(&harness))
            .await
            .expect("the command waited")
            .unwrap()
            .unwrap_err();
        assert_eq!(err.reason, "VFS_NOT_ATTACHED", "{err:?}");
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "{:?}",
            start.elapsed()
        );
    }

    /// Attaches a jjfsd to the harness's workspace, which jj-server refuses
    /// as unauthenticated.
    async fn refused_attach(harness: &crate::vfs::testutil::Harness) {
        // The attach fails before it looks at the root.
        let err = crate::vfs::testutil::ScriptedJjfsd::try_attach_at(harness, vec![0; 20])
            .await
            .err()
            .expect("jj-server accepted a missing token");
        assert_eq!(err.code(), tonic::Code::Unauthenticated, "{err:?}");
    }

    /// jj-server refuses jjfsd's attach, as jj-daemon has no valid token: a
    /// command then fails with that refusal and its hints, without waiting
    /// for jjfsd to attach, not with `VFS_NOT_ATTACHED`.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
    async fn test_command_after_a_refused_attach_fails_with_the_refusal() {
        let mut harness = crate::vfs::testutil::Harness::new_server().await;
        harness.refuse_tokens();
        refused_attach(&harness).await;
        // A command that waited for jjfsd would time out.
        let sessions = &harness.daemon().vfs.sessions;
        sessions.set_session_wait(Duration::from_secs(60));
        sessions.set_started(std::time::Instant::now());
        let err = tokio::time::timeout(Duration::from_secs(20), vfs_status(&harness))
            .await
            .expect("the command waited for jjfsd")
            .unwrap()
            .unwrap_err();
        assert_eq!(
            err.reason,
            jj_daemon_api::reason::SERVER_AUTH_FAILED,
            "{err:?}"
        );
        for hint in ["JJ_SERVER_CLIENT_AUTH_TOKEN_FILE", "jjfsd's last attach"] {
            assert!(err.hints.iter().any(|h| h.contains(hint)), "{err:?}");
        }
    }

    /// Once jj-server accepts the token again, jjfsd's next attach gets its
    /// session, and a command after that session ends waits for jjfsd and
    /// fails as not attached, not with the old refusal.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
    async fn test_refusal_ends_with_an_accepted_attach() {
        let mut harness = crate::vfs::testutil::Harness::new_server().await;
        harness.refuse_tokens();
        refused_attach(&harness).await;
        harness.accept_tokens();
        let jjfsd = crate::vfs::testutil::ScriptedJjfsd::attach(&harness).await;
        break_stream(&harness, jjfsd).await;
        harness
            .daemon()
            .vfs
            .sessions
            .set_session_wait(Duration::from_millis(500));
        let err = tokio::time::timeout(Duration::from_secs(20), vfs_status(&harness))
            .await
            .expect("the command hung")
            .unwrap()
            .unwrap_err();
        assert_eq!(err.reason, "VFS_NOT_ATTACHED", "{err:?}");
    }

    /// A command that found the session, then queued on the command lock
    /// while jjfsd's stream broke, waits for the new session too.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_queued_command_waits_for_reattach() {
        let harness = crate::vfs::testutil::Harness::new().await;
        let jjfsd = crate::vfs::testutil::ScriptedJjfsd::attach(&harness).await;
        let root = jjfsd.root.clone();
        let daemon = harness.daemon().clone();
        let lock = daemon
            .vfs
            .command_lock_of(&crate::vfs::key_of(&harness.workspace));
        let (locked_tx, locked_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let holder = tokio::task::spawn_blocking(move || {
            let _held = lock.lock();
            locked_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        });
        locked_rx.await.unwrap();
        let mut query = vfs_status(&harness);
        {
            let daemon = daemon.clone();
            tokio::task::spawn_blocking(move || {
                crate::stats::tests::wait_for_command_lock_waiters(&daemon.stats, 1);
            })
            .await
            .unwrap();
        }
        break_stream(&harness, jjfsd).await;
        release_tx.send(()).unwrap();
        holder.await.unwrap();
        expect_waiting(&mut query).await;
        let mut jjfsd = crate::vfs::testutil::ScriptedJjfsd::try_attach_at(&harness, root)
            .await
            .unwrap();
        answer_snapshot(&mut jjfsd).await;
        query.await.unwrap().unwrap();
    }

    /// The first command after jj-daemon restarted, before jjfsd attached to
    /// the new jj-daemon, waits for that attach.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_command_after_a_restart_waits_for_the_attach() {
        let mut harness = crate::vfs::testutil::Harness::new().await;
        let jjfsd = crate::vfs::testutil::ScriptedJjfsd::attach(&harness).await;
        let root = jjfsd.root.clone();
        drop(jjfsd);
        harness.restart_daemon().await;
        let mut query = vfs_status(&harness);
        expect_waiting(&mut query).await;
        let mut jjfsd = crate::vfs::testutil::ScriptedJjfsd::try_attach_at(&harness, root)
            .await
            .unwrap();
        answer_snapshot(&mut jjfsd).await;
        query.await.unwrap().unwrap();
    }

    /// A query that doesn't snapshot doesn't wait for jjfsd.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_query_without_snapshot_does_not_wait() {
        let harness = crate::vfs::testutil::Harness::new().await;
        harness
            .daemon()
            .vfs
            .sessions
            .set_session_wait(Duration::from_secs(30));
        let jjfsd = crate::vfs::testutil::ScriptedJjfsd::attach(&harness).await;
        break_stream(&harness, jjfsd).await;
        let start = std::time::Instant::now();
        tokio::time::timeout(
            Duration::from_secs(20),
            vfs_status_with(&harness, v1alpha::SnapshotPolicy::Skip),
        )
        .await
        .expect("the query waited")
        .unwrap()
        .unwrap();
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "{:?}",
            start.elapsed()
        );
    }

    /// A command that queued on the lock and waits again after getting it
    /// waits for the rest of its one session wait, not for a new one; the
    /// time on the lock doesn't count.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_wait_budget_is_per_command() {
        let harness = crate::vfs::testutil::Harness::new().await;
        let wait = Duration::from_secs(2);
        let daemon = harness.daemon().clone();
        daemon.vfs.sessions.set_session_wait(wait);
        let jjfsd = crate::vfs::testutil::ScriptedJjfsd::attach(&harness).await;
        let lock = daemon
            .vfs
            .command_lock_of(&crate::vfs::key_of(&harness.workspace));
        let (locked_tx, locked_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let holder = tokio::task::spawn_blocking(move || {
            let _held = lock.lock();
            locked_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        });
        locked_rx.await.unwrap();
        let start = std::time::Instant::now();
        let query = vfs_status(&harness);
        {
            let daemon = daemon.clone();
            tokio::task::spawn_blocking(move || {
                crate::stats::tests::wait_for_command_lock_waiters(&daemon.stats, 1);
            })
            .await
            .unwrap();
        }
        break_stream(&harness, jjfsd).await;
        // Released after 1.2 s on the lock: the command waits for jjfsd, for
        // the rest of the same 2 s (all of it, as it found the session at
        // first).
        let locked = Duration::from_millis(1200);
        tokio::time::sleep_until((start + locked).into()).await;
        release_tx.send(()).unwrap();
        holder.await.unwrap();
        let err = tokio::time::timeout(Duration::from_secs(20), query)
            .await
            .expect("the wait isn't bounded")
            .unwrap()
            .unwrap_err();
        let elapsed = start.elapsed();
        assert_eq!(err.reason, "VFS_NOT_ATTACHED", "{err:?}");
        assert!(
            elapsed >= locked + wait,
            "failed after {elapsed:?}, before the session wait ended"
        );
        assert!(
            elapsed < locked + wait + Duration::from_millis(800),
            "waited {elapsed:?}: more than one session wait"
        );
    }

    /// [`vfs_status`], with a client that goes away once `gone` is set.
    fn vfs_status_until_gone(
        harness: &crate::vfs::testutil::Harness,
        gone: Arc<std::sync::atomic::AtomicBool>,
    ) -> tokio::task::JoinHandle<Result<(), DaemonError>> {
        let daemon = harness.daemon().clone();
        let entry = crate::vfs::registry_entry(&daemon, &harness.workspace).unwrap();
        let invocation = crate::vfs::background_invocation(&daemon, &entry).unwrap();
        tokio::task::spawn_blocking(move || {
            let query = v1alpha::Query {
                kind: Some(v1alpha::query::Kind::Status(Default::default())),
                snapshot_policy: v1alpha::SnapshotPolicy::Auto.into(),
                ..Default::default()
            };
            let mut held = crate::vfs::HeldNotices::default();
            let result = run_query(&daemon, &invocation, &query, &mut held, &|| {
                gone.load(Ordering::SeqCst)
            })
            .map(drop);
            daemon.vfs.command_ended(held, result.is_ok());
            result
        })
    }

    /// A command that queued on the lock for longer than the session wait,
    /// then found jjfsd reconnecting, still waits for the new session: the
    /// time on the lock doesn't count against the session wait.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_lock_wait_does_not_count_against_the_session_wait() {
        let harness = crate::vfs::testutil::Harness::new().await;
        let jjfsd = crate::vfs::testutil::ScriptedJjfsd::attach(&harness).await;
        let root = jjfsd.root.clone();
        let daemon = harness.daemon().clone();
        daemon.vfs.sessions.set_session_wait(Duration::from_secs(1));
        let lock = daemon
            .vfs
            .command_lock_of(&crate::vfs::key_of(&harness.workspace));
        let (locked_tx, locked_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let holder = tokio::task::spawn_blocking(move || {
            let _held = lock.lock();
            locked_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        });
        locked_rx.await.unwrap();
        let mut query = vfs_status(&harness);
        {
            let daemon = daemon.clone();
            tokio::task::spawn_blocking(move || {
                crate::stats::tests::wait_for_command_lock_waiters(&daemon.stats, 1);
            })
            .await
            .unwrap();
        }
        // Longer on the lock than the whole session wait.
        tokio::time::sleep(Duration::from_millis(1500)).await;
        break_stream(&harness, jjfsd).await;
        release_tx.send(()).unwrap();
        holder.await.unwrap();
        expect_waiting(&mut query).await;
        let mut jjfsd = crate::vfs::testutil::ScriptedJjfsd::try_attach_at(&harness, root)
            .await
            .unwrap();
        answer_snapshot(&mut jjfsd).await;
        query.await.unwrap().unwrap();
    }

    /// A command waiting for jjfsd's session stops waiting when its client
    /// goes away, long before the session wait ends.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_wait_for_the_session_ends_when_the_client_is_gone() {
        let harness = crate::vfs::testutil::Harness::new().await;
        harness
            .daemon()
            .vfs
            .sessions
            .set_session_wait(Duration::from_secs(30));
        let jjfsd = crate::vfs::testutil::ScriptedJjfsd::attach(&harness).await;
        break_stream(&harness, jjfsd).await;
        let gone = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut query = vfs_status_until_gone(&harness, gone.clone());
        expect_waiting(&mut query).await;
        gone.store(true, Ordering::SeqCst);
        let err = tokio::time::timeout(Duration::from_secs(5), query)
            .await
            .expect("the query kept waiting for jjfsd after its client went away")
            .unwrap()
            .unwrap_err();
        assert_eq!(err.reason, "CLIENT_GONE", "{err:?}");
    }

    /// A command that gets the lock, then waits for jjfsd again, waits for
    /// the lock again only for the rest of its one lock wait.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_lock_wait_is_per_command() {
        let harness = crate::vfs::testutil::Harness::new().await;
        let jjfsd = crate::vfs::testutil::ScriptedJjfsd::attach(&harness).await;
        let daemon = harness.daemon().clone();
        daemon.vfs.sessions.set_session_wait(Duration::from_secs(1));
        *daemon.vfs.command_lock_wait.lock().unwrap() = Some(Wait::fixed(Duration::from_secs(2)));
        let lock = daemon
            .vfs
            .command_lock_of(&crate::vfs::key_of(&harness.workspace));
        let (locked_tx, locked_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let holder = tokio::task::spawn_blocking({
            let lock = lock.clone();
            move || {
                let _held = lock.lock();
                locked_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            }
        });
        locked_rx.await.unwrap();
        let start = std::time::Instant::now();
        let query = vfs_status(&harness);
        {
            let daemon = daemon.clone();
            tokio::task::spawn_blocking(move || {
                crate::stats::tests::wait_for_command_lock_waiters(&daemon.stats, 1);
            })
            .await
            .unwrap();
        }
        // 1.5 s of the 2 s lock wait spent; the query takes the lock, finds
        // the session gone, and lets go to wait for it (1 s).
        tokio::time::sleep_until((start + Duration::from_millis(1500)).into()).await;
        break_stream(&harness, jjfsd).await;
        release_tx.send(()).unwrap();
        holder.await.unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        // Taken again while it waits for jjfsd: it then has 0.5 s left.
        let (locked_tx, locked_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let holder = tokio::task::spawn_blocking(move || {
            let _held = lock.lock();
            locked_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        });
        locked_rx.await.unwrap();
        let err = tokio::time::timeout(Duration::from_secs(20), query)
            .await
            .expect("the wait isn't bounded")
            .unwrap()
            .unwrap_err();
        let elapsed = start.elapsed();
        release_tx.send(()).unwrap();
        holder.await.unwrap();
        assert_eq!(err.reason, "VFS_BUSY", "{err:?}");
        // 1.5 s on the lock, 1 s for jjfsd, 0.5 s on the lock: 3 s, where a
        // new lock wait would end at 4.5 s.
        assert!(
            elapsed < Duration::from_millis(3700),
            "failed after {elapsed:?}: a new lock wait"
        );
    }
}
