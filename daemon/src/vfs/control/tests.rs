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

//! Requests on a session that jj-daemon closes around them.

use std::time::Duration;

use jjfsd_proto::v1alpha;
use tokio::sync::mpsc;

use super::ControlFailure;
use super::Session;
use super::Sessions;
use super::ToJjfsd;
use crate::error::DaemonError;
use crate::vfs::testutil::token_refused;

/// Long enough that a request waiting for it fails the test.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

/// How long a request may take to fail on a closed session.
const FAST: Duration = Duration::from_secs(5);

type Outbound = mpsc::Receiver<Result<v1alpha::ControlFromDaemon, tonic::Status>>;

/// A session whose stream the test reads.
fn session() -> (Session, Outbound) {
    session_with_queue(16)
}

/// A session whose outbound queue holds `capacity` messages.
fn session_with_queue(capacity: usize) -> (Session, Outbound) {
    let (outbound, rx) = mpsc::channel(capacity);
    let session = Session {
        id: 0,
        outbound,
        pending: Default::default(),
        one_at_a_time: Default::default(),
        closed: tokio::sync::watch::Sender::new(false),
        root: Default::default(),
        instance_id: String::new(),
        capabilities: vec![],
        sent: Default::default(),
        stopping_reports: tokio::sync::watch::Sender::default(),
    };
    (session, rx)
}

fn snapshot_request(request_id: u64) -> ToJjfsd {
    ToJjfsd::SnapshotRequest(v1alpha::SnapshotRequest {
        request_id,
        workspace: None,
    })
}

/// A request that took the session before jj-daemon closed it fails at
/// once, without sending anything: nothing answers on a closed session.
#[tokio::test]
async fn test_request_on_a_closed_session_fails_at_once() {
    let (session, mut rx) = session();
    Sessions::close_session(&session);
    let result = tokio::time::timeout(
        FAST,
        session.request(1, snapshot_request(1), REQUEST_TIMEOUT),
    )
    .await
    .expect("the request waited on a closed session");
    assert!(
        matches!(result, Err(ControlFailure::NotAttached)),
        "{result:?}"
    );
    assert!(rx.try_recv().is_err(), "a request went out");
    assert!(session.pending.lock().unwrap().is_none());
}

/// A request sent just as jj-daemon closes the session (it cleared the
/// pending request before this one set it) fails at once. jjfsd may have
/// received it, so the failure is an uncertain one.
#[tokio::test]
async fn test_request_closed_while_waiting_fails_at_once() {
    let (session, mut rx) = session();
    let request = session.request(1, snapshot_request(1), REQUEST_TIMEOUT);
    let close = async {
        // The request went out and waits for its answer.
        rx.recv().await.expect("the request went out").unwrap();
        // What the race leaves: the session closed, with the request still
        // pending.
        assert!(session.pending.lock().unwrap().is_some());
        session.closed.send_replace(true);
    };
    let (result, ()) = tokio::time::timeout(FAST, async { tokio::join!(request, close) })
        .await
        .expect("the request waited on a closed session");
    let err = result.unwrap_err();
    assert!(matches!(err, ControlFailure::Broken), "{err:?}");
    assert!(err.is_uncertain());
    assert!(session.pending.lock().unwrap().is_none());
}

/// An answer that came before the session closed still counts.
#[tokio::test]
async fn test_answer_before_close_counts() {
    let (session, mut rx) = session();
    let request = session.request(1, snapshot_request(1), REQUEST_TIMEOUT);
    let answer = async {
        rx.recv().await.expect("the request went out").unwrap();
        session.answer(1, super::Answer::CheckoutDone);
        session.closed.send_replace(true);
    };
    let (result, ()) = tokio::time::timeout(FAST, async { tokio::join!(request, answer) })
        .await
        .expect("the request waited");
    assert!(
        matches!(result, Ok(super::Answer::CheckoutDone)),
        "{result:?}"
    );
}

/// The message a request sends to jjfsd carries the trace context of the
/// span the request is made in, and none outside a trace.
#[tokio::test]
async fn test_request_carries_the_current_spans_context() {
    use opentelemetry::trace::TraceContextExt as _;
    use opentelemetry::trace::TracerProvider as _;
    use tracing::Instrument as _;
    use tracing_opentelemetry::OpenTelemetrySpanExt as _;
    use tracing_subscriber::layer::SubscriberExt as _;

    /// The trace context of the message that a request sends.
    async fn sent_context() -> std::collections::HashMap<String, String> {
        let (session, mut rx) = session();
        let request = session.request(1, snapshot_request(1), REQUEST_TIMEOUT);
        let answer = async {
            let message = rx.recv().await.expect("the request went out").unwrap();
            session.answer(1, super::Answer::CheckoutDone);
            message.trace_context
        };
        let (result, context) = tokio::time::timeout(FAST, async { tokio::join!(request, answer) })
            .await
            .expect("the request waited");
        result.unwrap();
        context
    }

    let _serial = crate::telemetry::tests::one_async_subscriber_at_a_time().await;
    let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder().build();
    let _subscriber = tracing::subscriber::set_default(
        tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test"))),
    );
    assert!(sent_context().await.is_empty());

    let span = tracing::info_span!("jjfsd snapshot");
    let expected = span.context().span().span_context().clone();
    let context = sent_context().instrument(span).await;
    assert_eq!(
        context.get("traceparent").map(String::as_str),
        Some(format!("00-{}-{}-01", expected.trace_id(), expected.span_id()).as_str())
    );
}

/// Fills the outbound queue, as requests that jjfsd never read do.
async fn fill_queue(session: &Session) {
    while session.outbound.capacity() > 0 {
        session
            .outbound
            .send(Ok(v1alpha::ControlFromDaemon {
                msg: Some(snapshot_request(0)),
                ..Default::default()
            }))
            .await
            .unwrap();
    }
}

/// A request waiting for room in a full outbound queue fails at once when
/// jj-daemon closes the session, so that a re-attach doesn't wait for it.
/// Nothing went out.
#[tokio::test]
async fn test_request_on_a_full_queue_fails_when_closed() {
    let (session, mut rx) = session_with_queue(1);
    fill_queue(&session).await;
    let request = session.request(1, snapshot_request(1), REQUEST_TIMEOUT);
    let close = async {
        // Let the request reach the full queue.
        tokio::time::sleep(Duration::from_millis(100)).await;
        Sessions::close_session(&session);
    };
    let (result, ()) = tokio::time::timeout(FAST, async { tokio::join!(request, close) })
        .await
        .expect("the request waited for room on a closed session");
    assert!(
        matches!(result, Err(ControlFailure::NotAttached)),
        "{result:?}"
    );
    assert!(session.pending.lock().unwrap().is_none());
    // Only what filled the queue is in it.
    rx.try_recv().expect("the queue was full").unwrap();
    assert!(rx.try_recv().is_err(), "the request went out");
}

/// A request waiting for room in a full outbound queue fails at its
/// deadline and clears its pending slot. Nothing went out, so the failure
/// is a certain one.
#[tokio::test]
async fn test_request_on_a_full_queue_times_out() {
    let (session, _rx) = session_with_queue(1);
    fill_queue(&session).await;
    let timeout = Duration::from_millis(200);
    let result = tokio::time::timeout(FAST, session.request(1, snapshot_request(1), timeout))
        .await
        .expect("the request waited past its deadline");
    let err = result.unwrap_err();
    assert!(matches!(err, ControlFailure::Busy(_)), "{err:?}");
    assert!(!err.is_uncertain());
    assert!(session.pending.lock().unwrap().is_none());
}

/// Only the workspace's latest attach gets the session: an older one,
/// superseded after its reconcile, changes nothing.
#[test]
fn test_superseded_attach_gets_no_session() {
    let sessions = Sessions::default();
    let key = ("repo".to_owned(), "default".to_owned());
    let older = sessions.attaching(&key);
    let newer = sessions.attaching(&key);
    let attach = |attaching| {
        let (outbound, _rx) = mpsc::channel(1);
        sessions.attach(
            attaching,
            outbound,
            vec![],
            String::new(),
            vec![],
            Default::default(),
        )
    };
    assert!(!sessions.is_latest_attach(&key, older.id));
    assert!(attach(&older).is_none());
    assert_eq!(sessions.session_id(&key), None);
    let session = attach(&newer).expect("the latest attach gets the session");
    assert_eq!(sessions.session_id(&key), Some(session.id));
    let newer_id = newer.id;
    drop(newer);
    assert!(!sessions.is_latest_attach(&key, newer_id));
}

/// An older attach that ends (jjfsd gave it up, or its reconcile failed)
/// after a newer one started leaves the newer one the latest: it still
/// reconciles and gets the session.
#[test]
fn test_older_attach_ending_keeps_newer_latest() {
    let sessions = Sessions::default();
    let key = ("repo".to_owned(), "default".to_owned());
    let older = sessions.attaching(&key);
    let newer = sessions.attaching(&key);
    drop(older);
    assert!(sessions.is_latest_attach(&key, newer.id));
    let (outbound, _rx) = mpsc::channel(1);
    let session = sessions
        .attach(
            &newer,
            outbound,
            vec![],
            String::new(),
            vec![],
            Default::default(),
        )
        .expect("the latest attach gets the session");
    assert_eq!(sessions.session_id(&key), Some(session.id));
}

/// Attaches of different workspaces never supersede each other.
#[test]
fn test_attaches_of_other_workspaces_are_independent() {
    let sessions = Sessions::default();
    let one = ("repo".to_owned(), "one".to_owned());
    let two = ("repo".to_owned(), "two".to_owned());
    let first = sessions.attaching(&one);
    let second = sessions.attaching(&two);
    assert!(sessions.is_latest_attach(&one, first.id));
    assert!(sessions.is_latest_attach(&two, second.id));
    drop(second);
    assert!(sessions.is_latest_attach(&one, first.id));
}

/// Attaches a session to `key`, as an attach that got through does.
fn attach_session(sessions: &Sessions, key: &super::WorkspaceKey) -> std::sync::Arc<Session> {
    let attaching = sessions.attaching(key);
    install(sessions, &attaching).expect("the latest attach gets the session")
}

/// Installs the session of `attaching`, unless a newer attach superseded it.
fn install(
    sessions: &Sessions,
    attaching: &super::AttachingGuard<'_>,
) -> Option<std::sync::Arc<Session>> {
    let (outbound, _rx) = mpsc::channel(1);
    sessions.attach(
        attaching,
        outbound,
        vec![],
        String::new(),
        vec![],
        Default::default(),
    )
}

/// Sessions of a jj-daemon that started long ago.
fn sessions_started_long_ago() -> Sessions {
    let sessions = Sessions::default();
    sessions.set_session_wait(Duration::from_secs(60));
    sessions.set_started(std::time::Instant::now() - Duration::from_secs(600));
    sessions
}

/// Each way a session leaves with none in its place starts the wait for
/// jjfsd's next attach; a workspace that never had one, long after
/// jj-daemon started, has none.
#[test]
fn test_every_session_end_starts_the_wait() {
    let key = ("repo".to_owned(), "default".to_owned());
    for end in ["close", "detach", "uncertain"] {
        let sessions = sessions_started_long_ago();
        assert!(!sessions.reattaching(&key));
        let session = attach_session(&sessions, &key);
        assert!(!sessions.reattaching(&key));
        match end {
            "close" => sessions.close(&key),
            "detach" => sessions.detach(&key, &session),
            _ => super::close_if_uncertain(
                &sessions,
                &key,
                &session,
                &Err::<(), _>(ControlFailure::Broken),
            ),
        }
        assert_eq!(sessions.session_id(&key), None, "{end}");
        assert!(sessions.reattaching(&key), "{end}");
        // Ended longer ago than the wait: nothing to wait for.
        sessions.set_session_wait(Duration::ZERO);
        assert!(!sessions.reattaching(&key), "{end}");
    }
}

/// Right after jj-daemon started, a workspace with no session may get one
/// soon: its jjfsd attaches to the new jj-daemon by itself.
#[test]
fn test_start_starts_the_wait() {
    let sessions = Sessions::default();
    sessions.set_session_wait(Duration::from_secs(60));
    assert!(sessions.reattaching(&("repo".to_owned(), "default".to_owned())));
}

/// A session whose jjfsd reported that it is stopping (an unmount) ends
/// without a wait: that jjfsd doesn't attach again.
#[test]
fn test_unmount_does_not_start_the_wait() {
    let sessions = sessions_started_long_ago();
    let key = ("repo".to_owned(), "default".to_owned());
    let session = attach_session(&sessions, &key);
    session.stopping_reported();
    sessions.detach(&key, &session);
    assert_eq!(sessions.session_id(&key), None);
    assert!(!sessions.reattaching(&key));
}

/// A new session drops the workspace's record of the old one's end.
#[test]
fn test_new_session_drops_the_end() {
    let sessions = Sessions::default();
    let key = ("repo".to_owned(), "default".to_owned());
    attach_session(&sessions, &key);
    sessions.close(&key);
    assert!(sessions.ended.lock().unwrap().contains_key(&key));
    attach_session(&sessions, &key);
    assert!(!sessions.ended.lock().unwrap().contains_key(&key));
}

/// A command waiting for one workspace's session goes on when that
/// workspace's jjfsd attaches, not when another workspace's does.
#[tokio::test(flavor = "multi_thread")]
async fn test_wait_for_session_ends_on_its_own_workspace() {
    let sessions = std::sync::Arc::new(Sessions::default());
    sessions.set_session_wait(Duration::from_secs(30));
    let key = ("repo".to_owned(), "default".to_owned());
    let other = ("repo".to_owned(), "other".to_owned());
    attach_session(&sessions, &key);
    sessions.close(&key);
    let waiter = tokio::task::spawn_blocking({
        let sessions = sessions.clone();
        let key = key.clone();
        move || sessions.wait_for_session(&key, sessions.session_deadline(), &|| false)
    });
    attach_session(&sessions, &other);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !waiter.is_finished(),
        "another workspace's attach ended the wait"
    );
    attach_session(&sessions, &key);
    tokio::time::timeout(FAST, waiter)
        .await
        .expect("the attach didn't end the wait")
        .unwrap();
}

/// Whether a command on `key` fails with a kept refusal of the token.
fn fails_refused(sessions: &Sessions, key: &super::WorkspaceKey) -> bool {
    matches!(sessions.session(key), Err(ControlFailure::AttachRefused(_)))
}

fn key(name: &str) -> super::WorkspaceKey {
    ("repo".to_owned(), name.to_owned())
}

/// A refused attach is kept: a command fails with it, without waiting, and
/// with jj-server's code. Another workspace is unaffected. A refusal of the
/// storage (`PERMISSION_DENIED`), which no token fixes, is not kept.
#[test]
fn test_refused_attach_is_kept_for_its_workspace() {
    let sessions = Sessions::default();
    sessions.set_session_wait(Duration::from_secs(60));
    sessions.seed_refusal(&key("a"), &token_refused());
    let Err(ControlFailure::AttachRefused(err)) = sessions.session(&key("a")) else {
        panic!("the refusal wasn't kept");
    };
    assert_eq!(err.reason, jj_daemon_api::reason::SERVER_AUTH_FAILED);
    assert_eq!(err.sources, ["jj-server answered Unauthenticated"]);
    for hint in [
        "JJ_SERVER_CLIENT_AUTH_TOKEN_FILE",
        "until jjfsd attaches again",
    ] {
        assert!(err.hints.iter().any(|h| h.contains(hint)), "{err:?}");
    }
    assert!(!sessions.reattaching(&key("a")));
    assert!(matches!(
        sessions.session(&key("b")),
        Err(ControlFailure::NotAttached)
    ));
    assert!(sessions.reattaching(&key("b")));

    let denied = DaemonError::auth_refused(&tonic_jj_server::Status::permission_denied("storage"))
        .expect("a refusal");
    sessions.seed_refusal(&key("c"), &denied);
    assert!(matches!(
        sessions.session(&key("c")),
        Err(ControlFailure::NotAttached)
    ));
}

/// Nothing jj-server sent beyond its status code (its message, details and
/// metadata, which could echo a credential) is in the kept error or the
/// log.
#[test]
fn test_kept_refusal_has_nothing_of_the_server_but_its_code() {
    use prost::Message as _;
    let mut metadata = tonic_jj_server::metadata::MetadataMap::new();
    metadata.insert("x-echo", "SENTINEL-3".parse().unwrap());
    let status = tonic_jj_server::Status::with_details_and_metadata(
        tonic_jj_server::Code::Unauthenticated,
        "bad token SENTINEL-1",
        b"SENTINEL-2".to_vec().into(),
        metadata,
    );
    let read = jj_lib::op_heads_store::OpHeadsStoreError::Read(Box::new(status));
    let sessions = Sessions::default();
    sessions.seed_refusal(&key("a"), &DaemonError::from_store_error(&read));
    let Err(ControlFailure::AttachRefused(err)) = sessions.session(&key("a")) else {
        panic!("the refusal wasn't kept");
    };
    let sent = err.to_rpc_status().encode_to_vec();
    let logged = sessions.logged.lock().unwrap();
    assert_eq!(logged.len(), 1);
    let logged = logged.join("\n");
    for sentinel in ["SENTINEL-1", "SENTINEL-2", "SENTINEL-3"] {
        assert!(
            !String::from_utf8_lossy(&sent).contains(sentinel),
            "{err:?}"
        );
        assert!(!format!("{err:?}").contains(sentinel), "{err:?}");
        assert!(!logged.contains(sentinel), "{logged}");
    }
}

/// An attach that a newer one superseded records nothing when it fails,
/// whether the newer one got its session or was refused itself; an attach
/// given up (its guard dropped) records nothing either.
#[test]
fn test_only_the_latest_attach_records_its_failure() {
    let sessions = Sessions::default();
    let old = sessions.attaching(&key("a"));
    let new = sessions.attaching(&key("a"));
    let session = install(&sessions, &new).expect("the latest attach gets the session");
    sessions.attach_failed(&key("a"), old.id, &token_refused());
    drop((old, new));
    sessions.close(&key("a"));
    assert!(!fails_refused(&sessions, &key("a")));
    drop(session);

    // The newer attach is refused; the older one's end doesn't clear that.
    let old = sessions.attaching(&key("a"));
    let new = sessions.attaching(&key("a"));
    sessions.attach_failed(&key("a"), new.id, &token_refused());
    assert!(install(&sessions, &old).is_none());
    sessions.attach_failed(&key("a"), old.id, &DaemonError::internal("superseded"));
    drop((old, new));
    assert!(fails_refused(&sessions, &key("a")));

    let sessions = Sessions::default();
    let given_up = sessions.attaching(&key("a"));
    let id = given_up.id;
    drop(given_up);
    sessions.attach_failed(&key("a"), id, &token_refused());
    assert!(!fails_refused(&sessions, &key("a")));
}

/// The next latest attach that ends otherwise forgets the refusal: one that
/// fails for another reason, one that started later and fails before it is
/// counted (unless another is in progress), and one that gets its session,
/// which then ends as any session does.
#[test]
fn test_a_later_attach_forgets_the_refusal() {
    let sessions = sessions_started_long_ago();
    sessions.seed_refusal(&key("a"), &token_refused());
    let attaching = sessions.attaching(&key("a"));
    sessions.attach_failed(&key("a"), attaching.id, &DaemonError::internal("other"));
    drop(attaching);
    assert!(!fails_refused(&sessions, &key("a")));

    sessions.seed_refusal(&key("a"), &token_refused());
    let in_progress = sessions.attaching(&key("a"));
    sessions.attach_failed_early(&key("a"), sessions.attempt());
    drop(in_progress);
    assert!(fails_refused(&sessions, &key("a")));
    sessions.attach_failed_early(&key("a"), sessions.attempt());
    assert!(!fails_refused(&sessions, &key("a")));

    sessions.seed_refusal(&key("a"), &token_refused());
    let session = attach_session(&sessions, &key("a"));
    sessions.detach(&key("a"), &session);
    assert!(matches!(
        sessions.session(&key("a")),
        Err(ControlFailure::NotAttached)
    ));
    assert!(sessions.reattaching(&key("a")));
}

/// An attach that started before a refused one, and fails its checks only
/// after that one ended, doesn't clear the newer refusal.
#[test]
fn test_a_slow_early_failure_keeps_a_newer_refusal() {
    let sessions = Sessions::default();
    let slow = sessions.attempt();
    sessions.seed_refusal(&key("a"), &token_refused());
    sessions.attach_failed_early(&key("a"), slow);
    assert!(fails_refused(&sessions, &key("a")));
}

/// A series of refusals is logged once; a refusal after a session was in
/// is logged again.
#[test]
fn test_a_series_of_refusals_is_logged_once() {
    let sessions = Sessions::default();
    sessions.seed_refusal(&key("a"), &token_refused());
    sessions.seed_refusal(&key("a"), &token_refused());
    attach_session(&sessions, &key("a"));
    sessions.seed_refusal(&key("a"), &token_refused());
    assert_eq!(sessions.logged.lock().unwrap().len(), 2);
}

/// Runs `held` on a thread until it reaches `point`, checks that it holds
/// the attach lock there, then runs `other` on another thread and lets
/// `held` go on: `other`, which needs that lock, runs after `held` however
/// the threads are scheduled.
fn race(
    sessions: &Sessions,
    point: super::RacePoint,
    held: impl FnOnce() + Send,
    other: impl FnOnce() + Send,
) {
    let (reached, release) = sessions.hold_at(point);
    std::thread::scope(|scope| {
        let held = scope.spawn(held);
        reached.recv_timeout(FAST).expect("never reached the point");
        assert!(
            sessions.attaches.try_lock().is_err(),
            "the attach lock is free at {point:?}"
        );
        let other = scope.spawn(other);
        release.send(()).unwrap();
        held.join().unwrap();
        other.join().unwrap();
    });
}

/// A failed attach checks that it is the latest and records its refusal
/// under one lock: a newer attach that gets its session in between isn't
/// left with the old refusal.
#[test]
fn test_a_refusal_is_recorded_under_the_latest_check() {
    let sessions = sessions_started_long_ago();
    let old = sessions.attaching(&key("a"));
    let id = old.id;
    race(
        &sessions,
        super::RacePoint::Checked,
        || sessions.attach_failed(&key("a"), id, &token_refused()),
        || {
            let new = sessions.attaching(&key("a"));
            install(&sessions, &new).expect("the latest attach gets the session");
        },
    );
    drop(old);
    assert!(sessions.session_id(&key("a")).is_some());
    sessions.close(&key("a"));
    assert!(!fails_refused(&sessions, &key("a")));
}

/// An attach puts its session in and clears the refusal under one lock: a
/// newer attach refused in between keeps its refusal.
#[test]
fn test_a_session_clears_the_refusal_under_the_same_lock() {
    let sessions = Sessions::default();
    let old = sessions.attaching(&key("a"));
    race(
        &sessions,
        super::RacePoint::Installed,
        || {
            install(&sessions, &old);
        },
        || sessions.seed_refusal(&key("a"), &token_refused()),
    );
    drop(old);
    assert!(fails_refused(&sessions, &key("a")));
}

/// An attach becomes the latest and drops the old session under one lock:
/// it can't drop the session of a newer attach that got in between.
#[test]
fn test_an_attach_drops_the_old_session_under_the_same_lock() {
    let sessions = Sessions::default();
    race(
        &sessions,
        super::RacePoint::Registered,
        || drop(sessions.attaching(&key("a"))),
        || {
            attach_session(&sessions, &key("a"));
        },
    );
    assert!(sessions.session_id(&key("a")).is_some());
}
