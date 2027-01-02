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

//! The `VfsControl` service: the `Control` stream jjfsd opens once per
//! workspace, over which jj-daemon asks it to snapshot and to check out.
//!
//! jj-daemon tracks the attached jjfsd of each workspace (a later attach
//! replaces an earlier one) and sends it one request at a time. The first
//! message it sends on a stream is `Settings` (`super::settings`), the reply
//! to the attach, before any request. Before each snapshot request it checks
//! whether the settings changed since the last ones it sent on the stream, and
//! if so sends them again first: in the same queue, under the same lock as the
//! request, so that nothing can overtake them, and a snapshot never goes out
//! with stale excludes. If the check fails, the request is not sent.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use jjfsd_proto::v1alpha;
use jjfsd_proto::v1alpha::control_from_daemon::Msg as ToJjfsd;
use jjfsd_proto::v1alpha::control_from_jjfsd::Msg as FromJjfsd;
use jjfsd_proto::v1alpha::vfs_control_server::VfsControl;
use jjfsd_proto::v1alpha::vfs_control_server::VfsControlServer;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio_stream::StreamExt as _;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Request;
use tonic::Response;
use tonic::Status;
use tonic::Streaming;

use super::WorkspaceKey;
use super::blocking;
use super::key_of;
use super::registry_entry;
use super::required_workspace;
use crate::error::DaemonError;
use crate::service::Daemon;
use crate::service::Services;

/// How long jj-daemon waits for a `SnapshotResult`: jjfsd uploads every
/// dirty file before it answers.
pub(crate) const SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(300);

/// How long jj-daemon waits for `CheckoutDone`.
pub(crate) const CHECKOUT_TIMEOUT: Duration = Duration::from_secs(120);

/// How long a command waits in all for jjfsd's session while jjfsd attaches
/// again ([`Sessions::wait_for_session`]), and how long after a session ended
/// (or jj-daemon started) it does: longer than jjfsd's longest pause between
/// attempts (2 s) plus a reconcile. The jj CLI sets no deadline on a query or
/// transaction it sent, so this is the most the waits for jjfsd add to a
/// command, on top of its wait for the command lock; they end early when the
/// client goes away.
pub(crate) const SESSION_WAIT: Duration = Duration::from_secs(3);

/// How often [`Sessions::wait_for_session`] checks whether its client went
/// away, as the command lock's timed take does.
const GONE_POLL: Duration = Duration::from_millis(100);

/// The `VfsControl` server, with the protocol's message size limit.
pub(crate) fn server(services: Services) -> VfsControlServer<Services> {
    VfsControlServer::new(services)
        .max_decoding_message_size(jjfsd_proto::MAX_MESSAGE_BYTES)
        .max_encoding_message_size(jjfsd_proto::MAX_MESSAGE_BYTES)
}

/// jjfsd's answer to a request.
#[derive(Debug)]
enum Answer {
    Snapshot(v1alpha::SnapshotResult),
    CheckoutDone,
    Error(v1alpha::ControlError),
}

/// Why a request to jjfsd failed.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ControlFailure {
    /// No jjfsd is attached to the workspace.
    #[error("jjfsd is not attached to this workspace; is its mount running?")]
    NotAttached,
    /// jjfsd holds changes newer than a checkout allows.
    #[error("files changed during the command; retry ({0})")]
    Dirty(String),
    /// jjfsd answered with an error.
    #[error("jjfsd failed: {0}")]
    Failed(String),
    /// The stream broke before jjfsd answered.
    #[error("the connection to jjfsd broke before it answered")]
    Broken,
    /// jjfsd didn't answer in time.
    #[error("jjfsd didn't answer within {0:?}")]
    Timeout(Duration),
    /// The request didn't go out in time: jjfsd hasn't read the earlier
    /// ones. Nothing was sent.
    #[error("jjfsd didn't take the request within {0:?}; it hasn't read the earlier ones")]
    Busy(Duration),
    /// jjfsd answered with the wrong message.
    #[error("jjfsd answered a {0} request with another message")]
    Unexpected(&'static str),
    /// The settings to send before a snapshot could not be read (an excludes
    /// file that cannot be read). Nothing was sent.
    #[error("{0}")]
    Settings(String),
    /// No jjfsd is attached because jj-server refused its latest attach
    /// ([`Sessions::attach_failed`]): the command fails with that refusal.
    #[error("{0}")]
    AttachRefused(Box<DaemonError>),
}

impl ControlFailure {
    /// Whether jjfsd may have carried out the request anyway: the answer
    /// was lost, late or garbled.
    pub(crate) fn is_uncertain(&self) -> bool {
        matches!(self, Self::Broken | Self::Timeout(_) | Self::Unexpected(_))
    }
}

/// An attached jjfsd.
pub(crate) struct Session {
    id: u64,
    outbound: mpsc::Sender<Result<v1alpha::ControlFromDaemon, Status>>,
    /// The request waiting for its answer.
    pending: Mutex<Option<(u64, oneshot::Sender<Answer>)>>,
    /// Held while a request waits for its answer: one request at a time.
    one_at_a_time: tokio::sync::Mutex<()>,
    /// Becomes true when jj-daemon drops the session: its stream ends.
    closed: tokio::sync::watch::Sender<bool>,
    /// The root tree jjfsd serves: from its attach, then from each checkout
    /// it applied.
    root: Mutex<Vec<u8>>,
    /// The jjfsd process's instance id, from its attach: empty if it sent
    /// none (a jjfsd older than the field).
    instance_id: String,
    /// What jjfsd said it can do, from its attach (`ControlAttach.capabilities`):
    /// empty from a jjfsd older than the field.
    capabilities: Vec<String>,
    /// The settings last sent on this stream, with what is needed to tell
    /// whether the next ones differ. Changed only under `one_at_a_time`.
    sent: Mutex<super::settings::Sent>,
    /// jjfsd's reports that it is stopping, and how many of them a snapshot
    /// covered.
    stopping_reports: tokio::sync::watch::Sender<StoppingReports>,
}

/// See [`Session::stopping_reports`].
#[derive(Clone, Copy, Default)]
struct StoppingReports {
    received: u64,
    covered: u64,
}

/// The `ControlAttach.capabilities` name of a jjfsd that keeps the files of
/// `CheckoutRequest.keep_paths`.
pub(crate) const KEEP_PATHS: &str = "checkout.keep_paths";

/// Where the settings sent before a request come from.
type SettingsSource<'a> = (&'a Daemon, &'a v1alpha::WorkspaceRef);

impl Session {
    /// Counts a `WorkspaceDirty` with `stopping`.
    fn stopping_reported(&self) {
        self.stopping_reports
            .send_modify(|reports| reports.received += 1);
    }

    /// How many `WorkspaceDirty` with `stopping` arrived so far: read it
    /// before a snapshot, for [`Self::stopping_covered`] after it.
    pub(crate) fn stopping_received(&self) -> u64 {
        self.stopping_reports.borrow().received
    }

    /// A snapshot that started after the first `received` reports succeeded.
    pub(crate) fn stopping_covered(&self, received: u64) {
        self.stopping_reports
            .send_modify(|reports| reports.covered = reports.covered.max(received));
    }

    /// Whether jjfsd reported on this session that it is stopping (an
    /// unmount).
    fn reported_stopping(&self) -> bool {
        self.stopping_reports.borrow().received > 0
    }

    fn owes_stopping_snapshot(&self) -> bool {
        let reports = *self.stopping_reports.borrow();
        reports.covered < reports.received
    }

    /// Waits until a snapshot covered every report that jjfsd is stopping,
    /// or the session ended.
    pub(crate) async fn stopping_settled(&self) {
        let mut closed = self.closed.subscribe();
        let mut reports = self.stopping_reports.subscribe();
        tokio::select! {
            _ = reports.wait_for(|reports| reports.covered >= reports.received) => {}
            _ = closed.wait_for(|closed| *closed) => {}
        }
    }

    async fn request(
        &self,
        request_id: u64,
        message: ToJjfsd,
        timeout: Duration,
    ) -> Result<Answer, ControlFailure> {
        self.request_after_settings(request_id, message, timeout, None)
            .await
    }

    /// Waits for room in the queue to jjfsd, but not past `deadline` or a
    /// close (a re-attach closes the session and waits for the request in
    /// flight). Nothing went out when it fails, and the pending request is
    /// cleared.
    async fn reserve(
        &self,
        request_id: u64,
        closed: &mut tokio::sync::watch::Receiver<bool>,
        deadline: tokio::time::Instant,
        timeout: Duration,
    ) -> Result<mpsc::Permit<'_, Result<v1alpha::ControlFromDaemon, Status>>, ControlFailure> {
        let permit = tokio::select! {
            permit = self.outbound.reserve() => permit,
            _ = closed.wait_for(|closed| *closed) => {
                self.take_pending(request_id);
                return Err(ControlFailure::NotAttached);
            }
            () = tokio::time::sleep_until(deadline) => {
                self.take_pending(request_id);
                return Err(ControlFailure::Busy(timeout));
            }
        };
        permit.map_err(|_| {
            self.take_pending(request_id);
            ControlFailure::Broken
        })
    }

    /// [`Self::request`], first sending `Settings` if the ones from
    /// `settings` differ from the last sent. They go in the same queue and
    /// under the same lock, so no request can come between them and this one.
    async fn request_after_settings(
        &self,
        request_id: u64,
        message: ToJjfsd,
        timeout: Duration,
        settings: Option<SettingsSource<'_>>,
    ) -> Result<Answer, ControlFailure> {
        let _one = self.one_at_a_time.lock().await;
        let (tx, rx) = oneshot::channel();
        let mut closed = self.closed.subscribe();
        *self.pending.lock().expect("pending lock") = Some((request_id, tx));
        // The caller may have taken the session just before jj-daemon closed
        // it, which clears the pending request first: checked after setting
        // it, so that a close either clears it or is seen here. Nothing went
        // out yet.
        if *closed.borrow_and_update() {
            self.take_pending(request_id);
            return Err(ControlFailure::NotAttached);
        }
        let deadline = tokio::time::Instant::now() + timeout;
        if let Some((daemon, workspace)) = settings {
            // Reads the disk (stats, files, the git configuration) on this
            // thread. `snapshot` runs on a blocking thread and drives this
            // future there (`block_on`), so no runtime worker waits on the
            // disk; moving it to another thread would add a hop under the
            // lock for nothing.
            let last = self.sent.lock().expect("sent lock").clone();
            let (resend, new) = match super::settings::check(daemon, workspace, &last) {
                Ok(checked) => checked,
                Err(status) => {
                    self.take_pending(request_id);
                    return Err(ControlFailure::Settings(status.message().to_owned()));
                }
            };
            if let Some(resend) = resend {
                let permit = self
                    .reserve(request_id, &mut closed, deadline, timeout)
                    .await?;
                permit.send(Ok(v1alpha::ControlFromDaemon {
                    msg: Some(ToJjfsd::Settings(resend)),
                    ..Default::default()
                }));
            }
            *self.sent.lock().expect("sent lock") = new;
        }
        // Unanswered requests may fill the queue to jjfsd: wait for room.
        // Nothing went out yet.
        let permit = self
            .reserve(request_id, &mut closed, deadline, timeout)
            .await?;
        permit.send(Ok(v1alpha::ControlFromDaemon {
            msg: Some(message),
            // jjfsd's work for the request joins the caller's trace.
            trace_context: crate::telemetry::current_trace_context(),
        }));
        tokio::select! {
            // An answer that came before the close counts.
            biased;
            answer = rx => answer.map_err(|_| ControlFailure::Broken),
            // No answer comes on a closed session. jjfsd may have received
            // the request, so the outcome is unknown.
            _ = closed.wait_for(|closed| *closed) => {
                self.take_pending(request_id);
                Err(ControlFailure::Broken)
            }
            () = tokio::time::sleep_until(deadline) => {
                self.take_pending(request_id);
                Err(ControlFailure::Timeout(timeout))
            }
        }
    }

    /// Clears the pending request if it is still `request_id`'s.
    fn take_pending(&self, request_id: u64) {
        let mut pending = self.pending.lock().expect("pending lock");
        if pending.as_ref().is_some_and(|(id, _)| *id == request_id) {
            pending.take();
        }
    }

    fn answer(&self, request_id: u64, answer: Answer) {
        let mut pending = self.pending.lock().expect("pending lock");
        if pending.as_ref().is_some_and(|(id, _)| *id == request_id) {
            let (_, tx) = pending.take().expect("checked above");
            tx.send(answer).ok();
        } else {
            eprintln!("jj-daemon: jjfsd answered request {request_id}, which isn't pending");
        }
    }
}

/// The attached jjfsd of every workspace.
pub(crate) struct Sessions {
    sessions: Mutex<HashMap<WorkspaceKey, Arc<Session>>>,
    next_session: AtomicU64,
    next_request: AtomicU64,
    checkout_timeout: Mutex<Duration>,
    /// How many jjfsds are attaching: their old session is closed, and the
    /// new one isn't in `sessions` yet.
    attaching: tokio::sync::watch::Sender<usize>,
    /// Each workspace's latest attach and the refusal of the last one.
    /// Lock order: a command lock, then this, then `sessions`, then `ended`.
    attaches: Mutex<Attaches>,
    next_attach: AtomicU64,
    /// When each workspace's session last left `sessions` with none in its
    /// place: until [`SESSION_WAIT`] after that, a command waits for jjfsd
    /// to attach again. Written under the `sessions` lock, so that a command
    /// that finds no session finds this.
    ended: Mutex<HashMap<WorkspaceKey, Instant>>,
    /// When jj-daemon started: a workspace with no entry in `ended` counts
    /// as ended then, since its jjfsd attaches to the new jj-daemon by
    /// itself. A `Mutex` only so that tests can move it.
    started: Mutex<Instant>,
    /// [`SESSION_WAIT`], unless a test changed it.
    session_wait: Mutex<Duration>,
    /// Runs on an attach's blocking thread at each [`AttachPoint`]: a test
    /// holds the attach there.
    #[cfg(test)]
    pub(crate) attach_pause: Mutex<Option<AttachPause>>,
    /// Holds one thread at a [`RacePoint`], with its locks, once.
    #[cfg(test)]
    race_hold: Mutex<Option<RaceHold>>,
    /// The lines [`Sessions::log`] wrote.
    #[cfg(test)]
    logged: Mutex<Vec<String>>,
}

/// Where [`Sessions::race_hold`] holds a thread: between two steps that
/// must happen under one lock.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RacePoint {
    /// A failed attach checked that it is the latest, and hasn't recorded
    /// its failure.
    Checked,
    /// An attach's session is in, and its refusal not yet removed.
    Installed,
    /// An attach is the latest, and hasn't dropped the old session.
    Registered,
}

/// See [`Sessions::race_hold`].
#[cfg(test)]
struct RaceHold {
    point: RacePoint,
    reached: std::sync::mpsc::Sender<()>,
    release: std::sync::mpsc::Receiver<()>,
}

/// See [`Sessions::attaches`].
#[derive(Default)]
struct Attaches {
    /// The id of each workspace's latest attach still in progress. Only
    /// that attach may reconcile and get the session: an older one was
    /// superseded, and a given-up one has no entry.
    latest: HashMap<WorkspaceKey, u64>,
    /// jj-server's refusal of the token (`UNAUTHENTICATED`) in each
    /// workspace's last attach to end as the latest: jjfsd keeps failing to
    /// attach until the token is fixed, so a command that finds no session
    /// fails with this instead of waiting for one. With the id of that
    /// attach. The next latest attach that ends otherwise (a session is in,
    /// or it fails for another reason) removes it, and so does an attach
    /// that started after it was counted and failed before being counted
    /// ([`Sessions::attach_failed_early`]).
    refused: HashMap<WorkspaceKey, (u64, DaemonError)>,
}

/// Where an attach runs [`Sessions::attach_pause`].
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AttachPoint {
    /// The old session is closed; the reconcile hasn't taken the command
    /// lock.
    BeforeReconcile,
    /// The reconcile released the command lock; the session isn't in yet.
    BeforeInstall,
}

/// See [`Sessions::attach_pause`].
#[cfg(test)]
pub(crate) type AttachPause = Box<dyn FnMut(AttachPoint) + Send>;

impl Default for Sessions {
    fn default() -> Self {
        Self {
            sessions: Mutex::default(),
            next_session: AtomicU64::default(),
            next_request: AtomicU64::default(),
            checkout_timeout: Mutex::new(CHECKOUT_TIMEOUT),
            attaching: tokio::sync::watch::Sender::default(),
            attaches: Mutex::default(),
            next_attach: AtomicU64::default(),
            ended: Mutex::default(),
            started: Mutex::new(Instant::now()),
            session_wait: Mutex::new(SESSION_WAIT),
            #[cfg(test)]
            attach_pause: Mutex::default(),
            #[cfg(test)]
            race_hold: Mutex::default(),
            #[cfg(test)]
            logged: Mutex::default(),
        }
    }
}

/// See [`Sessions::attaching`].
struct AttachingGuard<'a> {
    sessions: &'a Sessions,
    key: WorkspaceKey,
    id: u64,
}

impl Drop for AttachingGuard<'_> {
    fn drop(&mut self) {
        // An attach that ends, done or given up, is no longer the latest.
        // A poisoned lock is taken: panicking here, maybe while unwinding,
        // would abort the process.
        let mut attaches = self
            .sessions
            .attaches
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if attaches.latest.get(&self.key) == Some(&self.id) {
            attaches.latest.remove(&self.key);
        }
        drop(attaches);
        self.sessions.attaching.send_modify(|count| *count -= 1);
    }
}

impl Sessions {
    /// Installs the session of the attach `attaching`, replacing the
    /// workspace's old one, unless a newer attach superseded it: then
    /// returns `None` and changes nothing.
    fn attach(
        &self,
        attaching: &AttachingGuard<'_>,
        outbound: mpsc::Sender<Result<v1alpha::ControlFromDaemon, Status>>,
        root: Vec<u8>,
        instance_id: String,
        capabilities: Vec<String>,
        sent: super::settings::Sent,
    ) -> Option<Arc<Session>> {
        // Held until the session is in: a newer attach cannot start in
        // between.
        let mut attaches = self.attaches.lock().expect("attach lock");
        if attaches.latest.get(&attaching.key) != Some(&attaching.id) {
            return None;
        }
        let session = Arc::new(Session {
            id: self.next_session.fetch_add(1, Ordering::SeqCst),
            outbound,
            pending: Mutex::new(None),
            one_at_a_time: tokio::sync::Mutex::new(()),
            closed: tokio::sync::watch::Sender::new(false),
            root: Mutex::new(root),
            instance_id,
            capabilities,
            sent: Mutex::new(sent),
            stopping_reports: tokio::sync::watch::Sender::default(),
        });
        // A new attach replaces the old stream.
        let mut sessions = self.sessions.lock().expect("sessions lock");
        let old = sessions.insert(attaching.key.clone(), session.clone());
        self.ended
            .lock()
            .expect("ended lock")
            .remove(&attaching.key);
        drop(sessions);
        #[cfg(test)]
        self.hold(RacePoint::Installed);
        attaches.refused.remove(&attaching.key);
        drop(attaches);
        if let Some(old) = old {
            Self::close_session(&old);
        }
        Some(session)
    }

    /// Records the failure `err` of attach `id` of `key`, if it is still
    /// the latest (see [`Attaches::refused`]). A refusal of the token is
    /// logged when the one before was not.
    fn attach_failed(&self, key: &WorkspaceKey, id: u64, err: &DaemonError) {
        let mut attaches = self.attaches.lock().expect("attach lock");
        if attaches.latest.get(key) != Some(&id) {
            return;
        }
        #[cfg(test)]
        self.hold(RacePoint::Checked);
        let Some(refused) = token_refusal(err) else {
            attaches.refused.remove(key);
            return;
        };
        let line = format!(
            "jj-daemon: jjfsd's attach to workspace {} of repository {} failed: {}",
            key.1, key.0, refused.message
        );
        let new = attaches
            .refused
            .insert(key.clone(), (id, refused))
            .is_none();
        drop(attaches);
        if new {
            self.log(line);
        }
    }

    /// A number for an attach that may fail before it is counted
    /// ([`Self::attaching`]), ordered with the ids of attaches.
    fn attempt(&self) -> u64 {
        self.next_attach.fetch_add(1, Ordering::SeqCst)
    }

    /// The attach `attempt` of `key` failed before it was counted (its
    /// workspace or settings could not be read): that failure replaces a
    /// refusal kept from an attach that started before it, unless another
    /// attach is in progress, whose end says more.
    fn attach_failed_early(&self, key: &WorkspaceKey, attempt: u64) {
        let mut attaches = self.attaches.lock().expect("attach lock");
        if !attaches.latest.contains_key(key)
            && attaches
                .refused
                .get(key)
                .is_some_and(|(id, _)| *id < attempt)
        {
            attaches.refused.remove(key);
        }
    }

    /// Writes a line to jj-daemon's log (stderr).
    fn log(&self, line: String) {
        eprintln!("{line}");
        #[cfg(test)]
        self.logged.lock().expect("log lock").push(line);
    }

    /// Drops the workspace's session, if any: its requests in flight fail,
    /// and its stream ends.
    fn close(&self, key: &WorkspaceKey) {
        let old = self.remove_session(key);
        if let Some(old) = old {
            Self::close_session(&old);
        }
    }

    /// Removes the workspace's session from `sessions`, recording its end,
    /// and returns it, to close once no lock is held.
    fn remove_session(&self, key: &WorkspaceKey) -> Option<Arc<Session>> {
        let mut sessions = self.sessions.lock().expect("sessions lock");
        let old = sessions.remove(key);
        if old.is_some() {
            self.record_end(key);
        }
        old
    }

    /// Records that the workspace's session left `sessions`. Call with the
    /// `sessions` lock held.
    fn record_end(&self, key: &WorkspaceKey) {
        self.ended
            .lock()
            .expect("ended lock")
            .insert(key.clone(), Instant::now());
    }

    fn close_session(session: &Session) {
        session.pending.lock().expect("pending lock").take();
        session.closed.send_replace(true);
    }

    fn detach(&self, key: &WorkspaceKey, session: &Session) {
        let mut sessions = self.sessions.lock().expect("sessions lock");
        if sessions
            .get(key)
            .is_some_and(|current| current.id == session.id)
        {
            sessions.remove(key);
            // After an unmount, jjfsd doesn't attach again. jjfsd reports
            // stopping only in a dirty message, when writes are left to
            // snapshot, so a clean unmount still records an end: commands
            // within the next 3 s wait for nothing.
            if !session.reported_stopping() {
                self.record_end(key);
            }
        }
        drop(sessions);
        Self::close_session(session);
    }

    /// Counts a jjfsd as attaching to `key` until the guard is dropped,
    /// makes it the workspace's latest attach, superseding any other in
    /// progress, and drops the workspace's session: its requests in flight
    /// fail, and its stream ends. Both under one lock, so that an attach
    /// that a newer one superseded can't drop the newer one's session.
    fn attaching(&self, key: &WorkspaceKey) -> AttachingGuard<'_> {
        self.attaching.send_modify(|count| *count += 1);
        // Under the lock: the latest attach is also the one with the
        // highest id.
        let mut attaches = self.attaches.lock().expect("attach lock");
        let id = self.next_attach.fetch_add(1, Ordering::SeqCst);
        attaches.latest.insert(key.clone(), id);
        #[cfg(test)]
        self.hold(RacePoint::Registered);
        let old = self.remove_session(key);
        drop(attaches);
        if let Some(old) = old {
            Self::close_session(&old);
        }
        AttachingGuard {
            sessions: self,
            key: key.clone(),
            id,
        }
    }

    /// Whether attach `id` is still the latest of the workspace `key`, and
    /// still in progress.
    fn is_latest_attach(&self, key: &WorkspaceKey, id: u64) -> bool {
        self.attaches.lock().expect("attach lock").latest.get(key) == Some(&id)
    }

    /// The deadline of a command's wait for jjfsd's session, starting now.
    #[cfg(test)]
    pub(crate) fn session_deadline(&self) -> Instant {
        Instant::now() + self.session_wait()
    }

    /// Waits for the session of `key` while [`Self::reattaching`] says it
    /// may come soon. Returns when the session is in, when it may no longer
    /// come soon, or at `deadline`; the caller then goes on as before, and
    /// fails if there is still no session.
    ///
    /// Also returns once `gone` returns true (the client went away; checked
    /// every [`GONE_POLL`]). Holds no lock while it waits and changes
    /// nothing, so a caller that goes away leaves only this wait, which ends
    /// by `deadline`. Call from a blocking thread of jj-daemon's runtime (the
    /// wait runs on its handle), without the command lock: the attach needs
    /// it.
    pub(crate) fn wait_for_session(
        &self,
        key: &WorkspaceKey,
        deadline: Instant,
        gone: &dyn Fn() -> bool,
    ) {
        // Subscribed before the check: an attach that starts or ends after
        // it wakes the wait.
        let mut attaching = self.attaching.subscribe();
        // Checked before entering the runtime: most commands find their
        // session, or none to wait for.
        if gone() || !self.reattaching(key) {
            return;
        }
        let left = deadline.saturating_duration_since(Instant::now());
        block_on(tokio::time::timeout(left, async {
            let mut poll = tokio::time::interval(GONE_POLL);
            loop {
                tokio::select! {
                    changed = attaching.changed() => {
                        if changed.is_err() || !self.reattaching(key) {
                            break;
                        }
                    }
                    _ = poll.tick() => {
                        if gone() {
                            break;
                        }
                    }
                }
            }
        }))
        .ok();
    }

    /// Whether `key` has no session but may get one soon: an attach is in
    /// progress, or the session ended (or, if it never had one, jj-daemon
    /// started) less than [`SESSION_WAIT`] ago, and jj-server didn't refuse
    /// its last attach. Reads the attaches and the session under their
    /// locks together, then `ended`, which is written under the `sessions`
    /// lock.
    pub(crate) fn reattaching(&self, key: &WorkspaceKey) -> bool {
        let attaches = self.attaches.lock().expect("attach lock");
        let sessions = self.sessions.lock().expect("sessions lock");
        if sessions.contains_key(key) {
            return false;
        }
        drop(sessions);
        if attaches.latest.contains_key(key) {
            return true;
        }
        if attaches.refused.contains_key(key) {
            return false;
        }
        drop(attaches);
        let ended = self.ended.lock().expect("ended lock").get(key).copied();
        let ended = ended.unwrap_or_else(|| *self.started.lock().expect("started lock"));
        ended.elapsed() < self.session_wait()
    }

    /// The number of jjfsds that are attaching, to wait for.
    pub(crate) fn subscribe_attaching(&self) -> tokio::sync::watch::Receiver<usize> {
        self.attaching.subscribe()
    }

    /// The id of the session of the jjfsd attached to the workspace.
    pub(crate) fn session_id(&self, key: &WorkspaceKey) -> Option<u64> {
        let sessions = self.sessions.lock().expect("sessions lock");
        sessions.get(key).map(|session| session.id)
    }

    /// The workspaces a jjfsd is attached to, each with the id of its
    /// session: a jjfsd that attaches again gets a new one.
    pub(crate) fn attached(&self) -> Vec<(WorkspaceKey, u64)> {
        self.sessions
            .lock()
            .expect("sessions lock")
            .iter()
            .map(|(key, session)| (key.clone(), session.id))
            .collect()
    }

    /// The session of the jjfsd attached to the workspace.
    pub(crate) fn current(&self, key: &WorkspaceKey) -> Option<Arc<Session>> {
        self.session(key).ok()
    }

    /// The attached sessions whose jjfsd reported that it is stopping, with
    /// no snapshot since.
    pub(crate) fn owed_stopping_snapshots(&self) -> Vec<(WorkspaceKey, Arc<Session>)> {
        self.sessions
            .lock()
            .expect("sessions lock")
            .iter()
            .filter(|(_, session)| session.owes_stopping_snapshot())
            .map(|(key, session)| (key.clone(), session.clone()))
            .collect()
    }

    /// The root tree the workspace's jjfsd serves, if one is attached.
    pub(crate) fn served_root(&self, key: &WorkspaceKey) -> Option<Vec<u8>> {
        let session = self.session(key).ok()?;
        Some(session.root.lock().expect("root lock").clone())
    }

    /// Whether the workspace's attached jjfsd keeps the files of
    /// `CheckoutRequest.keep_paths` ([`KEEP_PATHS`]); an older one would ignore
    /// the field and delete them.
    pub(crate) fn keeps_paths(&self, key: &WorkspaceKey) -> Result<bool, ControlFailure> {
        Ok(self
            .session(key)?
            .capabilities
            .iter()
            .any(|name| name == KEEP_PATHS))
    }

    pub(crate) fn session(&self, key: &WorkspaceKey) -> Result<Arc<Session>, ControlFailure> {
        let session = self
            .sessions
            .lock()
            .expect("sessions lock")
            .get(key)
            .cloned();
        if let Some(session) = session {
            return Ok(session);
        }
        // Again with the attaches, whose refusal an attach that gets the
        // session removes under both locks.
        let attaches = self.attaches.lock().expect("attach lock");
        let session = self
            .sessions
            .lock()
            .expect("sessions lock")
            .get(key)
            .cloned();
        match (session, attaches.refused.get(key)) {
            (Some(session), _) => Ok(session),
            (None, Some((_, refused))) => {
                Err(ControlFailure::AttachRefused(Box::new(refused.clone())))
            }
            (None, None) => Err(ControlFailure::NotAttached),
        }
    }

    /// Shortens the checkout timeout, for tests.
    #[cfg(test)]
    pub(crate) fn set_checkout_timeout(&self, timeout: Duration) {
        *self.checkout_timeout.lock().expect("timeout lock") = timeout;
    }

    /// Shortens or lengthens [`SESSION_WAIT`], for tests.
    #[cfg(test)]
    pub(crate) fn set_session_wait(&self, wait: Duration) {
        *self.session_wait.lock().expect("wait lock") = wait;
    }

    /// Moves jj-daemon's start, for tests.
    #[cfg(test)]
    pub(crate) fn set_started(&self, started: Instant) {
        *self.started.lock().expect("started lock") = started;
    }

    /// How long a command waits in all for jjfsd's session:
    /// [`SESSION_WAIT`], unless a test changed it.
    pub(crate) fn session_wait(&self) -> Duration {
        *self.session_wait.lock().expect("wait lock")
    }

    #[cfg(test)]
    fn pause(&self, point: AttachPoint) {
        if let Some(hook) = self.attach_pause.lock().expect("hook lock").as_mut() {
            hook(point);
        }
    }

    /// Holds this thread at `point` if a test asked for it there
    /// ([`Self::hold_at`]), once: says it got there, then waits for the
    /// release.
    #[cfg(test)]
    fn hold(&self, point: RacePoint) {
        let mut held = self.race_hold.lock().expect("hold lock");
        if held.as_ref().is_none_or(|hold| hold.point != point) {
            return;
        }
        let hold = held.take().expect("checked above");
        drop(held);
        hold.reached.send(()).ok();
        // A deadline, so that a test that failed before its release can't
        // hang here.
        hold.release.recv_timeout(Duration::from_secs(10)).ok();
    }

    /// Makes the next thread that reaches `point` wait there: returns a
    /// receiver that gets a message when it does, and the sender that
    /// releases it.
    #[cfg(test)]
    fn hold_at(
        &self,
        point: RacePoint,
    ) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
        let (reached, reached_rx) = std::sync::mpsc::channel();
        let (release_tx, release) = std::sync::mpsc::channel();
        *self.race_hold.lock().expect("hold lock") = Some(RaceHold {
            point,
            reached,
            release,
        });
        (reached_rx, release_tx)
    }

    /// Keeps `err` as the refusal of `key`'s last attach, as when jj-server
    /// refused it.
    #[cfg(test)]
    pub(crate) fn seed_refusal(&self, key: &WorkspaceKey, err: &DaemonError) {
        let attaching = self.attaching(key);
        self.attach_failed(key, attaching.id, err);
    }

    fn checkout_timeout(&self) -> Duration {
        *self.checkout_timeout.lock().expect("timeout lock")
    }

    fn next_request_id(&self) -> u64 {
        self.next_request.fetch_add(1, Ordering::SeqCst) + 1
    }
}

/// The error to keep for an attach that failed with `err`, if jj-server
/// refused the token: jj-daemon's own message and hints, jj-server's status
/// code, and what that means for jjfsd. jj-server's message, details and
/// metadata stay out: this error is logged, and may be shown long after.
fn token_refusal(err: &DaemonError) -> Option<DaemonError> {
    if err.reason != jj_daemon_api::reason::SERVER_AUTH_FAILED
        || err.code != tonic::Code::Unauthenticated
    {
        return None;
    }
    let mut hints = err.hints.clone();
    hints.push(
        "jj-server refused jjfsd's last attach of this workspace for this reason. This error \
         shows until jjfsd attaches again: a running jjfsd retries by itself, backing off to \
         every 30 s."
            .to_owned(),
    );
    Some(DaemonError {
        sources: vec!["jj-server answered Unauthenticated".to_owned()],
        hints,
        ..DaemonError::new(err.code, err.reason, &err.message)
    })
}

fn workspace_ref(key: &WorkspaceKey) -> v1alpha::WorkspaceRef {
    v1alpha::WorkspaceRef {
        repository_id: key.0.clone(),
        workspace_name: key.1.clone(),
    }
}

/// Runs `future` from a blocking thread of jj-daemon's runtime.
fn block_on<T>(future: impl Future<Output = T>) -> T {
    tokio::runtime::Handle::current().block_on(future)
}

/// Asks the workspace's jjfsd for a snapshot, and returns it with the
/// instance id of the jjfsd that answered, if it sent one. Call from a
/// blocking thread.
pub(crate) fn snapshot(
    daemon: &Daemon,
    key: &WorkspaceKey,
) -> Result<(v1alpha::SnapshotResult, Option<String>), ControlFailure> {
    let _span = tracing::info_span!("jjfsd snapshot").entered();
    let sessions = &daemon.vfs.sessions;
    let session = sessions.session(key)?;
    let request_id = sessions.next_request_id();
    let message = ToJjfsd::SnapshotRequest(v1alpha::SnapshotRequest {
        request_id,
        workspace: Some(workspace_ref(key)),
    });
    let workspace = workspace_ref(key);
    let result = match block_on(session.request_after_settings(
        request_id,
        message,
        SNAPSHOT_TIMEOUT,
        Some((daemon, &workspace)),
    )) {
        Ok(Answer::Snapshot(result)) => Ok((
            result,
            (!session.instance_id.is_empty()).then(|| session.instance_id.clone()),
        )),
        Ok(Answer::Error(error)) => Err(ControlFailure::Failed(error.message)),
        Ok(Answer::CheckoutDone) => Err(ControlFailure::Unexpected("snapshot")),
        Err(err) => Err(err),
    };
    close_if_uncertain(sessions, key, &session, &result);
    result
}

/// Asks the workspace's jjfsd to serve `root_tree_id`. With
/// `keep_entries_after_gen`, jjfsd retires the dirty entries a snapshot
/// saw; without it, jjfsd refuses if it holds any dirty entry. Call from a
/// blocking thread.
pub(crate) fn checkout(
    daemon: &Daemon,
    key: &WorkspaceKey,
    root_tree_id: Vec<u8>,
    keep_entries_after_gen: Option<u64>,
) -> Result<(), ControlFailure> {
    checkout_keeping(daemon, key, root_tree_id, keep_entries_after_gen, &[])
}

/// [`checkout`] that also asks jjfsd to keep the files at `keep_paths` on
/// disk as overlay entries, although the new tree no longer has them (set only
/// by `jj file untrack`; see `CheckoutRequest.keep_paths`). Every other
/// checkout passes none, so jjfsd deletes such files as before.
pub(crate) fn checkout_keeping(
    daemon: &Daemon,
    key: &WorkspaceKey,
    root_tree_id: Vec<u8>,
    keep_entries_after_gen: Option<u64>,
    keep_paths: &[String],
) -> Result<(), ControlFailure> {
    let _span = tracing::info_span!("jjfsd checkout").entered();
    let sessions = &daemon.vfs.sessions;
    let session = sessions.session(key)?;
    // Never to a jjfsd that would ignore the field and delete the files.
    if !keep_paths.is_empty() && !session.capabilities.iter().any(|name| name == KEEP_PATHS) {
        return Err(ControlFailure::Failed(
            "jjfsd cannot keep files across a checkout".to_owned(),
        ));
    }
    let request_id = sessions.next_request_id();
    let message = ToJjfsd::CheckoutRequest(v1alpha::CheckoutRequest {
        request_id,
        workspace: Some(workspace_ref(key)),
        root_tree_id: root_tree_id.clone(),
        keep_entries_after_gen,
        keep_paths: keep_paths.to_vec(),
    });
    let timeout = sessions.checkout_timeout();
    let result = match block_on(session.request(request_id, message, timeout)) {
        Ok(Answer::CheckoutDone) => {
            *session.root.lock().expect("root lock") = root_tree_id;
            Ok(())
        }
        Ok(Answer::Error(error)) if error.code() == v1alpha::ControlErrorCode::Dirty => {
            Err(ControlFailure::Dirty(error.message))
        }
        Ok(Answer::Error(error)) => Err(ControlFailure::Failed(error.message)),
        Ok(Answer::Snapshot(_)) => Err(ControlFailure::Unexpected("checkout")),
        Err(err) => Err(err),
    };
    close_if_uncertain(sessions, key, &session, &result);
    result
}

/// Drops the workspace's session, so that jjfsd attaches again: after a
/// snapshot's checkout that jjfsd answered with an error, which may follow a
/// partial retire, the next attach says which instance id jjfsd holds now.
/// Call from a blocking thread, with the workspace's command lock, so that
/// no newer session can be the one dropped.
pub(crate) fn detach(daemon: &Daemon, key: &WorkspaceKey) {
    daemon.vfs.sessions.close(key);
}

/// Drops the session after an answer that leaves jjfsd's state unknown, so
/// that a re-attach, which says which tree jjfsd serves, is the only way on.
fn close_if_uncertain<T>(
    sessions: &Sessions,
    key: &WorkspaceKey,
    session: &Session,
    result: &Result<T, ControlFailure>,
) {
    if let Err(err) = result
        && err.is_uncertain()
    {
        let mut current = sessions.sessions.lock().expect("sessions lock");
        if current
            .get(key)
            .is_some_and(|current| current.id == session.id)
        {
            current.remove(key);
            sessions.record_end(key);
        }
        drop(current);
        Sessions::close_session(session);
    }
}

#[tonic::async_trait]
impl VfsControl for Services {
    type ControlStream = std::pin::Pin<
        Box<dyn tokio_stream::Stream<Item = Result<v1alpha::ControlFromDaemon, Status>> + Send>,
    >;

    async fn control(
        &self,
        request: Request<Streaming<v1alpha::ControlFromJjfsd>>,
    ) -> Result<Response<Self::ControlStream>, Status> {
        let mut inbound = request.into_inner();
        let Some(FromJjfsd::Attach(attach)) = inbound
            .next()
            .await
            .transpose()?
            .and_then(|message| message.msg)
        else {
            return Err(Status::invalid_argument(
                "the first Control message must be ControlAttach",
            ));
        };
        let workspace = required_workspace(attach.workspace.as_ref())?.clone();
        let daemon = self.0.clone();
        let key = key_of(&workspace);
        // Before the checks below, so that their failure can't clear the
        // refusal of an attach counted after they started.
        let attempt = daemon.vfs.sessions.attempt();
        {
            let daemon = daemon.clone();
            let workspace = workspace.clone();
            blocking(move || registry_entry(&daemon, &workspace).map(drop)).await
        }
        .inspect_err(|_| daemon.vfs.sessions.attach_failed_early(&key, attempt))?;
        // Read before the old session is touched: a failure here refuses the
        // attach and leaves everything as it was. An ignore file that cannot
        // be read, or a git configuration that does not parse, is not one: the
        // settings leave that out, with a warning.
        let sent = {
            let daemon = daemon.clone();
            let workspace = workspace.clone();
            blocking(move || super::settings::read(&daemon, &workspace)).await
        }
        .inspect_err(|_| daemon.vfs.sessions.attach_failed_early(&key, attempt))?;
        // Counted as attaching as the old session closes, so that a stop
        // always sees one of the two sessions or this. The old stream's
        // requests are void from now on, and no request goes out until
        // jjfsd's tree is reconciled with the working copy.
        let attaching = daemon.vfs.sessions.attaching(&key);
        // Whether jjfsd's view lags `@`: a snapshot (which never checks out
        // over jjfsd's writes) then brings it there once the session is
        // attached.
        let lags = {
            let daemon = daemon.clone();
            let workspace = workspace.clone();
            let root = attach.root_tree_id.clone();
            let instance_id = attach.instance_id.clone();
            let key = key.clone();
            let id = attaching.id;
            // Given up here (the call dropped), the reconcile still runs on
            // its blocking thread; the dropped guard makes it give up as it
            // takes the command lock.
            blocking(move || {
                #[cfg(test)]
                daemon.vfs.sessions.pause(AttachPoint::BeforeReconcile);
                let lags = super::flow::reconcile_attach(
                    &daemon,
                    &workspace,
                    &root,
                    &instance_id,
                    &|| daemon.vfs.sessions.is_latest_attach(&key, id),
                )
                .map_err(|err| {
                    daemon.vfs.sessions.attach_failed(&key, id, &err);
                    Status::from(err)
                });
                #[cfg(test)]
                daemon.vfs.sessions.pause(AttachPoint::BeforeInstall);
                lags
            })
            .await?
        };
        let (outbound, rx) = mpsc::channel(16);
        // The reply to the attach goes first, in a channel that nothing else
        // can write to yet, so that no request can overtake it.
        outbound
            .try_send(Ok(v1alpha::ControlFromDaemon {
                msg: Some(ToJjfsd::Settings(sent.settings().clone())),
                ..Default::default()
            }))
            .expect("a new channel has room");
        let Some(session) = daemon.vfs.sessions.attach(
            &attaching,
            outbound,
            attach.root_tree_id,
            attach.instance_id,
            attach.capabilities,
            sent,
        ) else {
            return Err(crate::error::DaemonError::new(
                tonic::Code::Aborted,
                "VFS_ATTACH_SUPERSEDED",
                "a newer attach of the workspace superseded this one",
            )
            .into());
        };
        drop(attaching);
        let mut reader_closed = session.closed.subscribe();
        let session_closed = session.closed.subscribe();
        let mut reader_stopping = daemon.vfs.stopping.subscribe();
        if lags {
            daemon.vfs.workspace_dirty(&daemon, &key);
        }
        // The mount follows operations published elsewhere until it detaches.
        super::heads::start(&daemon, &key, session.closed.subscribe());
        tokio::spawn(async move {
            loop {
                // Stop reading when jj-daemon stops: dropping the request
                // stream ends the call.
                let message = tokio::select! {
                    message = inbound.next() => message,
                    _ = reader_stopping.wait_for(|stopping| *stopping) => None,
                    _ = reader_closed.wait_for(|closed| *closed) => None,
                };
                let Some(Ok(message)) = message else {
                    break;
                };
                match message.msg {
                    Some(FromJjfsd::WorkspaceDirty(dirty)) if dirty.stopping => {
                        session.stopping_reported();
                        daemon
                            .vfs
                            .throttle
                            .workspace_stopping(&daemon, &key, session.id);
                    }
                    Some(FromJjfsd::WorkspaceDirty(_)) => daemon.vfs.workspace_dirty(&daemon, &key),
                    Some(FromJjfsd::SnapshotResult(result)) => {
                        session.answer(result.request_id, Answer::Snapshot(result));
                    }
                    Some(FromJjfsd::CheckoutDone(done)) => {
                        session.answer(done.request_id, Answer::CheckoutDone);
                    }
                    Some(FromJjfsd::Error(error)) => {
                        session.answer(error.request_id, Answer::Error(error));
                    }
                    Some(FromJjfsd::Attach(_)) | None => {
                        eprintln!("jj-daemon: ignoring an unexpected Control message from jjfsd");
                    }
                }
            }
            daemon.vfs.sessions.detach(&key, &session);
        });
        // The stream ends when jj-daemon stops or drops the session.
        let mut stopping = self.0.vfs.stopping.subscribe();
        let mut closed = session_closed;
        let stream = futures::StreamExt::take_until(ReceiverStream::new(rx), async move {
            tokio::select! {
                _ = stopping.wait_for(|stopping| *stopping) => {}
                _ = closed.wait_for(|closed| *closed) => {}
            }
        });
        Ok(Response::new(Box::pin(stream)))
    }
}

#[cfg(test)]
mod tests;
