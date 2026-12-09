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

//! jj-server unavailable with the mount up. The mount reads `README.md`,
//! and looks up `src/lib.rs` and `docs/guide.md` with `stat` (their
//! directories' trees are then loaded, their content is not), so that what
//! follows needs content only. Then jj-server is killed, and while it is
//! down:
//!
//! * a save of `src/lib.rs` returns success within [`CALL_TIMEOUT`], and
//!   the mount serves the saved bytes;
//! * `README.md`, read before the stop, still reads with its bytes (the
//!   kernel's page cache may serve it; the check is that it does not fail
//!   or hang);
//! * `docs/guide.md`, never read before, returns within [`UNCACHED_BOUND`]
//!   (jjfsd's deadline for a jj-daemon call and 5 s), not a hang. It may
//!   fail with any error except ENOENT and ENOTDIR (the file exists), or
//!   succeed with exactly its fixture bytes (jj-daemon may have fetched or
//!   cached them); wrong bytes are red. Which happened, with the errno, is
//!   printed.
//!
//! jj-server stays down at least [`DOWNTIME`] after the save returned,
//! longer than one throttle window ([`SNAPSHOT_INTERVAL`]), then starts
//! again on the same port with the same store. Within [`LANDING_WAIT`] the
//! backend's newest working-copy commit must hold the saved bytes, differ
//! from the one before the stop in `src/lib.rs` only, and come from
//! operations in one line of history on top of the head before the stop.
//! While polling, an observer call that fails (jj-server just restarted)
//! is retried until that deadline; each call gets the time left (at least
//! [`POLL_MIN`]), and an observation that ends after the deadline does not
//! count. If no observation succeeds in the whole wait, the test fails as
//! a harness error, not a red. The mount then serves the saved bytes and
//! `docs/guide.md`'s fixture bytes.
//!
//! Only the server backend has a jj-server, so this test has no local
//! variant. Its stack keeps jj-server's store in SQLite
//! ([`Stack::start_restartable`]): a memory store would not survive the
//! restart. The server backend is known red today, as every flow test,
//! because jj-daemon cannot load a workspace from jj-server: the test
//! fails at the stack's start, after jj-server has started with its SQLite
//! store and the fixture is imported. Every step after that runs once
//! jj-daemon can; none is skipped.

use std::time::Duration;
use std::time::Instant;

use jj_acceptance::Backend;
use jj_acceptance::Stack;
use jj_acceptance::check;
use jj_acceptance::check_eq;
use jj_acceptance::expect_red;
use jj_acceptance::fixture;
use jj_acceptance::red;
use jj_acceptance::red::loud;
use jj_acceptance::run_test;
use jj_acceptance::stack::Process;
use jj_acceptance::stack::SERVER_RED_EXPECTED;
use jj_acceptance::stack::SERVER_RED_REASON;
use jj_acceptance::stack::SNAPSHOT_INTERVAL;

const TEST: &str = "jj_server_unavailable";
/// Read before the stop.
const CACHED: &str = fixture::paths::README;
/// Never read before the stop.
const UNCACHED: &str = fixture::paths::GUIDE;
/// Saved while jj-server is down.
const SAVED_PATH: &str = fixture::paths::LIB;
const SAVED: &str = "pub fn answer() -> u32 {\n    44\n}\n";
/// jjfsd's deadline for a call to jj-daemon (`CALL_TIMEOUT` in jj-vfs's
/// `crates/jjfsd/src/cas_grpc.rs` at the pin); for `ReadFile` it is an
/// idle deadline: for the response and for each chunk. jj-daemon has no
/// deadline of its own for jj-server yet.
const JJFSD_CALL_DEADLINE: Duration = Duration::from_secs(10);
/// An uncached read must return within this.
const UNCACHED_BOUND: Duration = JJFSD_CALL_DEADLINE.saturating_add(Duration::from_secs(5));
/// Every other call in the mount must return within this, like a command
/// in the mount.
const CALL_TIMEOUT: Duration = Duration::from_secs(30);
/// jj-server stays down at least this long after the save returned: two
/// throttle intervals.
const DOWNTIME: Duration = SNAPSHOT_INTERVAL.saturating_mul(2);
/// For the pending snapshot to land once jj-server is back.
const LANDING_WAIT: Duration = Duration::from_secs(30);
/// The least time an observer call gets near the deadline.
const POLL_MIN: Duration = Duration::from_millis(500);
/// How many observer errors the harness error shows: the first ones and
/// the latest.
const ERRORS_KEPT: usize = 4;

#[test]
fn server() {
    run_test(TEST, "server", Backend::Server.needs(), || {
        expect_red(SERVER_RED_REASON, SERVER_RED_EXPECTED, body);
    });
}

fn body() {
    let mut stack = Stack::start_restartable(Backend::Server);
    let manifest = fixture::manifest();
    check_read(&stack, CACHED, &manifest[CACHED].sha256, "before the stop");
    for path in [SAVED_PATH, UNCACHED] {
        let full = stack.mount.join(path);
        match bounded(CALL_TIMEOUT, move || std::fs::symlink_metadata(full)) {
            None => red(format!(
                "stat {path} before the stop did not return within {CALL_TIMEOUT:?}"
            )),
            Some(Err(err)) => red(format!(
                "stat {path} before the stop failed: {}",
                describe(&err)
            )),
            Some(Ok(_)) => {}
        }
    }
    let before_op = stack.head_operation();
    let before_commit = stack.working_copy_commit(&before_op);

    stack.kill(Process::JjServer);
    loud(&format!("{TEST}: jj-server killed"));

    // The save.
    let path = stack.mount.join(SAVED_PATH);
    let started = Instant::now();
    match bounded(CALL_TIMEOUT, move || std::fs::write(path, SAVED)) {
        None => red(format!(
            "saving {SAVED_PATH} with jj-server down did not return within {CALL_TIMEOUT:?}"
        )),
        Some(Err(err)) => red(format!(
            "saving {SAVED_PATH} with jj-server down failed: {}",
            describe(&err)
        )),
        Some(Ok(())) => {}
    }
    let saved = Instant::now();
    loud(&format!(
        "{TEST}: saved {SAVED_PATH} with jj-server down in {:?}",
        started.elapsed()
    ));
    check_read(
        &stack,
        SAVED_PATH,
        &fixture::sha256_hex(SAVED.as_bytes()),
        "after its save with jj-server down",
    );

    // A cached read and an uncached one. The cached one may come from the
    // kernel's page cache; it must not fail or hang.
    check_read(
        &stack,
        CACHED,
        &manifest[CACHED].sha256,
        "with jj-server down",
    );
    let path = stack.mount.join(UNCACHED);
    let started = Instant::now();
    let result = bounded(UNCACHED_BOUND, move || std::fs::read(path));
    let elapsed = started.elapsed();
    match result {
        None => red(format!(
            "reading {UNCACHED}, never read before, with jj-server down did not return within \
             {UNCACHED_BOUND:?} (jjfsd's deadline of {JJFSD_CALL_DEADLINE:?} and 5 s)"
        )),
        Some(Ok(bytes)) => {
            check_eq!(
                fixture::sha256_hex(&bytes),
                manifest[UNCACHED].sha256,
                "SHA-256 of {UNCACHED}, never read before, read with jj-server down"
            );
            loud(&format!(
                "{TEST}: reading {UNCACHED} with jj-server down returned its fixture bytes after \
                 {elapsed:?} (fetched or cached before the stop)"
            ));
        }
        Some(Err(err)) if matches!(err.raw_os_error(), Some(libc::ENOENT | libc::ENOTDIR)) => {
            red(format!(
                "reading {UNCACHED}, never read before, with jj-server down failed as if it did \
                 not exist: {}",
                describe(&err)
            ))
        }
        Some(Err(err)) => loud(&format!(
            "{TEST}: reading {UNCACHED} with jj-server down failed after {elapsed:?}: {}",
            describe(&err)
        )),
    }

    // Down for longer than one throttle window after the save, then back.
    std::thread::sleep(DOWNTIME.saturating_sub(saved.elapsed()));
    let down_after_save = saved.elapsed();
    stack.restart(Process::JjServer);
    let restarted = Instant::now();
    loud(&format!(
        "{TEST}: jj-server started again {down_after_save:?} after the save"
    ));

    // Each observer call gets the time left (at least POLL_MIN); an
    // observation that ends after the deadline does not count.
    let deadline = restarted + LANDING_WAIT;
    let left = || {
        deadline
            .saturating_duration_since(Instant::now())
            .max(POLL_MIN)
    };
    let mut last = None;
    let mut errors = Vec::new();
    let mut failures = 0_usize;
    let mut landed = None;
    while landed.is_none() && Instant::now() < deadline {
        let observed = stack.try_head_operation(left()).and_then(|head| {
            let commit = stack.try_working_copy_commit(&head, left())?;
            let bytes = stack.try_file_at(&commit, SAVED_PATH, left())?;
            Ok((head, commit, bytes))
        });
        // An observation that ends after the deadline counts for nothing.
        if Instant::now() > deadline {
            break;
        }
        match observed {
            Ok((head, commit, bytes)) => {
                if bytes == SAVED.as_bytes() {
                    landed = Some((head.clone(), commit.clone()));
                }
                last = Some(format!(
                    "the newest working-copy commit {commit} at operation {head} has {:?}",
                    String::from_utf8_lossy(&bytes)
                ));
            }
            Err(err) => {
                // The first errors and the latest one, not hundreds.
                failures += 1;
                if errors.len() < ERRORS_KEPT {
                    errors.push(err);
                } else {
                    errors[ERRORS_KEPT - 1] = err;
                }
            }
        }
        if landed.is_none() {
            std::thread::sleep(Duration::from_millis(50));
        }
    }
    let Some(last) = last else {
        panic!(
            "the observer never read the backend within {LANDING_WAIT:?} of jj-server's restart; \
             {failures} errors, the first and the latest:\n{}",
            errors.join("\n")
        );
    };
    let Some((head, commit)) = landed else {
        red(format!(
            "no snapshot with the bytes of {SAVED_PATH}, saved while jj-server was down, within \
             {LANDING_WAIT:?} of its restart; last: {last}"
        ))
    };
    loud(&format!(
        "{TEST}: the save landed {:?} after jj-server's restart",
        restarted.elapsed()
    ));
    check_eq!(
        stack.diff_summary(&before_commit, &commit),
        format!("M {SAVED_PATH}\n"),
        "the snapshot's tree must differ from the one before the stop in {SAVED_PATH} only"
    );
    let operations = stack.operations_since(&before_op, &head);
    check!(
        !operations.is_empty(),
        "the snapshot's operation {head} is the head before the stop"
    );
    check_read(
        &stack,
        SAVED_PATH,
        &fixture::sha256_hex(SAVED.as_bytes()),
        "after jj-server's restart",
    );
    check_read(
        &stack,
        UNCACHED,
        &manifest[UNCACHED].sha256,
        "after jj-server's restart",
    );
}

/// Reads `path` in the mount within [`CALL_TIMEOUT`]: it must succeed with
/// content of SHA-256 `sha256`.
fn check_read(stack: &Stack, path: &str, sha256: &str, when: &str) {
    let full = stack.mount.join(path);
    let started = Instant::now();
    let bytes = match bounded(CALL_TIMEOUT, move || std::fs::read(full)) {
        None => red(format!(
            "reading {path} {when} did not return within {CALL_TIMEOUT:?}"
        )),
        Some(Err(err)) => red(format!("reading {path} {when} failed: {}", describe(&err))),
        Some(Ok(bytes)) => bytes,
    };
    loud(&format!(
        "{TEST}: read {path} {when} in {:?}",
        started.elapsed()
    ));
    check_eq!(
        fixture::sha256_hex(&bytes),
        sha256,
        "SHA-256 of {path} read {when}"
    );
}

/// Runs `call`, a system call in the mount, on its own thread: `None` if it
/// has not returned within `timeout`. A thread left blocked in the mount
/// returns when teardown stops jjfsd.
fn bounded<T: Send + 'static>(
    timeout: Duration,
    call: impl FnOnce() -> T + Send + 'static,
) -> Option<T> {
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::spawn(move || sender.send(call()));
    receiver.recv_timeout(timeout).ok()
}

/// An I/O error with its errno.
fn describe(err: &std::io::Error) -> String {
    match err.raw_os_error() {
        Some(errno) => format!("{err} (errno {errno})"),
        None => err.to_string(),
    }
}
