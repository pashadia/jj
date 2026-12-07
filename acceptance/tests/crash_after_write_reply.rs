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

//! A crash after a write's reply loses nothing. A save of `src/lib.rs`
//! gets its reply, and before any snapshot can see it, jjfsd or jj-daemon
//! is killed with SIGKILL and started again. The saved bytes must then be
//! in the mount and, in exactly one new operation, in the backend.
//!
//! The save must come before any snapshot: jj-daemon snapshots on jjfsd's
//! dirty report at once if the workspace's last snapshot started at least
//! [`SNAPSHOT_INTERVAL`] ago, and otherwise when that interval has passed.
//! So the test first waits a quiet [`QUIET_WINDOW`], takes `t0`, and runs a
//! clean `jj status` in the mount, whose snapshot starts after `t0`; no
//! other snapshot can then start before `t0` + [`SNAPSHOT_INTERVAL`]. The
//! save and the kill must be done before `t0` + [`KILL_BY`], and the head
//! must still be the one after `jj status`; otherwise the test stops with
//! a harness error. The time from `t0` to the kill is printed.
//!
//! * `jjfsd`: jjfsd is killed. After two intervals the head must still be
//!   the same (a harness precondition: jj-daemon's delayed snapshot found
//!   no jjfsd). Then jjfsd starts again on the same state directory, is
//!   killed again as soon as the restarted mount serves files (its `.jj`
//!   marker shows) and before any jj command there, whose snapshot would
//!   settle the recovery, and starts a third time. What jjfsd does before
//!   it mounts (`Overlay::new` today, a replay in future) is not
//!   interrupted, and a fixed jjfsd's recovery may still finish before
//!   the kill. The contract: the mount serves the
//!   saved bytes; within [`RESTART_WAIT`] there is exactly one operation
//!   since the head, holding the saved bytes with only `src/lib.rs`
//!   changed; no operation follows in a quiet window. Then
//!   newer bytes are saved and snapshotted, and jjfsd is killed and
//!   started again: the mount and `@` keep the newer bytes, and no
//!   operation follows (a replay of stale writes would revert them).
//! * `daemon`: jj-daemon is killed. While it is down, the mount serves the
//!   saved bytes. jjfsd keeps its dirty state and reports it again to the
//!   new jj-daemon, which snapshots at once: within [`DAEMON_WAIT`] the
//!   newest working-copy commit holds the bytes with only `src/lib.rs`
//!   changed, in exactly one operation since the head; the mount still
//!   serves them. No spurious operation after a restart: another restart
//!   of jj-daemon makes no operation and changes nothing in the mount.
//!
//! jj-daemon retries a failed snapshot without end, so a fixed wait could
//! end while one is still due. So jj-daemon's log may hold no "cannot
//! snapshot workspace" line written in a window in which jjfsd is
//! attached, where any failure is a real one (a retry still pending from
//! while jjfsd was down runs then too): in `jjfsd`, from the save's
//! snapshot to the end of the quiet window, and from the return of the
//! final restart to the end of its wait; in `daemon`, from the first
//! restart to the second, and from the second to the end of its wait.
//! jjfsd's kill and restart after the newer bytes, from the kill call to
//! the restart's return, must take at most jj-daemon's first retry delay
//! (1 s; it is printed), else the test stops with a harness error: a
//! slower one could leave failures, and a grown backoff, before the
//! window.
//!
//! Known red at the pin: `jjfsd` only, for [`LOST_MARK`], which only the
//! check of the mount after the restarts reports, when the mount serves
//! the fixture's bytes; jjfsd has no write-ahead log. Before it reports
//! that, the check gathers the evidence, which must hold: jjfsd moved the
//! old staging files to one `lost-<unix seconds>/` directory in its state
//! directory, one of them with the saved bytes, and logged
//! [`LEFT_WRITES`] (quoted in the red, without colour escapes). A fixed
//! jjfsd need not leave either. Any other failure fails the test. The
//! server variants are known red for their backend only.

use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;
use std::time::Instant;

use jj_acceptance::Backend;
use jj_acceptance::Stack;
use jj_acceptance::check;
use jj_acceptance::check_eq;
use jj_acceptance::expect_red;
use jj_acceptance::fixture;
use jj_acceptance::launch;
use jj_acceptance::process::poll_until;
use jj_acceptance::red;
use jj_acceptance::red::loud;
use jj_acceptance::run_test;
use jj_acceptance::stack::Process;
use jj_acceptance::stack::SERVER_RED_EXPECTED;
use jj_acceptance::stack::SERVER_RED_REASON;
use jj_acceptance::stack::SNAPSHOT_INTERVAL;

const TEST: &str = "crash_after_write_reply";
/// The file the test saves, and its new bytes.
const SAVED: &str = fixture::paths::LIB;
const SAVED_BYTES: &str = "pub fn answer() -> u32 {\n    4242 // saved before the crash\n}\n";
/// Bytes saved after the recovery, which a later restart must keep.
const NEWER_BYTES: &str = "pub fn answer() -> u32 {\n    4343 // saved after the recovery\n}\n";
/// Long enough for a snapshot that the throttle delayed to start and land.
const QUIET_WINDOW: Duration = SNAPSHOT_INTERVAL.saturating_add(Duration::from_secs(3));
/// After `t0`, the save and the kill must be done by this time: the
/// interval, less a margin for jj-daemon's own start of the next snapshot.
const KILL_BY: Duration = SNAPSHOT_INTERVAL.saturating_sub(Duration::from_millis(500));
/// Two intervals and margin: any snapshot delayed by the throttle has
/// started by then.
const TWO_INTERVALS: Duration = SNAPSHOT_INTERVAL
    .saturating_mul(2)
    .saturating_add(Duration::from_millis(500));
/// For a snapshot of a save to land.
const SNAPSHOT_WAIT: Duration = Duration::from_secs(10);
/// For the snapshot after a jjfsd restart to land. A snapshot that fails
/// while jjfsd is down is retried after 1 s, then after twice the last
/// delay up to a cap of 30 s, without end (`FIRST_RETRY`, `MAX_RETRY` and
/// `next_retry` in jj-daemon's `daemon/src/vfs/throttle.rs` at the pin).
/// 20 s covers the first four retries (1 + 2 + 4 + 8 s) and margin; a
/// snapshot that still fails then is caught by [`check_no_failed_snapshot`].
const RESTART_WAIT: Duration = Duration::from_secs(20);
/// For the snapshot after a jj-daemon restart to land: jjfsd reconnects
/// with a backoff of up to 2 s.
const DAEMON_WAIT: Duration = Duration::from_secs(15);

/// jj-daemon's delay before it retries a failed snapshot the first time
/// (`FIRST_RETRY` in `daemon/src/vfs/throttle.rs` at the pin).
const FIRST_RETRY: Duration = Duration::from_secs(1);

/// jj-daemon's log, and the start of its line for a failed snapshot, which
/// it retries (`daemon/src/vfs/throttle.rs` at the pin).
const DAEMON_LOG: &str = "jj-daemon.log";
const FAILED_SNAPSHOT: &str = "cannot snapshot workspace";

/// jjfsd's warning when it finds an earlier jjfsd's staging files
/// (`crates/jjfsd/src/overlay.rs` at the pin).
const LEFT_WRITES: &str = "an earlier jjfsd left writes no snapshot saw";
/// What only the check of the mount after jjfsd's restart reports when the
/// mount serves the fixture's bytes.
const LOST_MARK: &str = "the restarted mount lost a write replied to before jjfsd's SIGKILL";
const LOST_REASON: &str = "jjfsd has no write-ahead log: a write replied to before a SIGKILL is \
                           not in the restarted mount or any snapshot (pending in jjfsd)";

#[test]
fn jjfsd_local() {
    run_test(
        &format!("{TEST}::jjfsd"),
        "local",
        Backend::Local.needs(),
        || {
            jjfsd_case(Backend::Local);
        },
    );
}

#[test]
fn jjfsd_server() {
    run_test(
        &format!("{TEST}::jjfsd"),
        "server",
        Backend::Server.needs(),
        || {
            expect_red(SERVER_RED_REASON, SERVER_RED_EXPECTED, || {
                jjfsd_case(Backend::Server);
            });
        },
    );
}

#[test]
fn daemon_local() {
    run_test(
        &format!("{TEST}::daemon"),
        "local",
        Backend::Local.needs(),
        || {
            daemon_case(Backend::Local);
        },
    );
}

#[test]
fn daemon_server() {
    run_test(
        &format!("{TEST}::daemon"),
        "server",
        Backend::Server.needs(),
        || {
            expect_red(SERVER_RED_REASON, SERVER_RED_EXPECTED, || {
                daemon_case(Backend::Server);
            });
        },
    );
}

/// Starts the stack, saves [`SAVED`] before any snapshot can see it, and
/// kills `process`. Returns the stack and the head before the save.
fn save_then_kill(backend: Backend, process: Process) -> (Stack, String) {
    let mut stack = Stack::start(backend);
    std::thread::sleep(QUIET_WINDOW);

    let t0 = Instant::now();
    let status = stack.jj(&["status"]).no_timeout();
    check!(
        status.success(),
        "jj status in the mount before the save: {}",
        status.describe()
    );
    let after_status = t0.elapsed();
    let head = stack.head_operation();
    stack.sh_ok(&format!("printf '%s' '{SAVED_BYTES}' > {SAVED}"));
    stack.kill(process);
    let killed = t0.elapsed();
    loud(&format!(
        "{TEST}: from t0, jj status returned after {after_status:?}; {process:?} was killed after \
         {killed:?}"
    ));
    assert!(
        killed < KILL_BY,
        "too slow: {process:?} was killed {killed:?} after t0 (jj status took {after_status:?}), \
         not within {KILL_BY:?}, so a snapshot may have seen the save"
    );
    let now = stack.head_operation();
    assert_eq!(
        now, head,
        "a snapshot came before the kill of {process:?}: the head moved from {head}"
    );
    (stack, head)
}

/// The mount's [`SAVED`].
fn saved_in_mount(stack: &Stack) -> String {
    stack.sh_ok(&format!("cat {SAVED}"))
}

/// `M <SAVED>`: the change of a commit that only saved [`SAVED`].
fn only_saved() -> String {
    format!("M {SAVED}")
}

/// Whether the working-copy commit at `op` holds [`SAVED_BYTES`] with
/// only [`SAVED`] changed against `base`.
fn holds_save(stack: &Stack, op: &str, base: &str) -> bool {
    let commit = stack.working_copy_commit(op);
    stack
        .try_file_at(&commit, SAVED, launch::COMMAND_TIMEOUT)
        .is_ok_and(|bytes| bytes == SAVED_BYTES.as_bytes())
        && stack.diff_summary(base, &commit).trim() == only_saved()
}

/// The `lost-*` directories in jjfsd's state directory.
fn lost_dirs(stack: &Stack) -> Vec<PathBuf> {
    let Ok(entries) = std::fs::read_dir(stack.jjfsd_state()) else {
        return Vec::new();
    };
    let mut dirs: Vec<PathBuf> = entries
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| {
            path.is_dir()
                && path
                    .file_name()
                    .is_some_and(|name| name.to_string_lossy().starts_with("lost-"))
        })
        .collect();
    dirs.sort();
    dirs
}

/// The regular files under `dir`, recursively.
fn files_under(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let mut dirs = vec![dir.to_owned()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                dirs.push(path);
            } else if path.is_file() {
                files.push(path);
            }
        }
    }
    files
}

/// jjfsd's [`LEFT_WRITES`] line in its log.
fn left_writes_line(stack: &Stack) -> Option<String> {
    launch::log_tail(&stack.ctx, "jjfsd.log", 10_000)
        .lines()
        .find(|line| line.contains(LEFT_WRITES))
        .map(str::to_owned)
}

/// The length of jj-daemon's log now, from which
/// [`check_no_failed_snapshot`] reads.
fn daemon_log_len(stack: &Stack) -> u64 {
    std::fs::metadata(stack.ctx.logs.join(DAEMON_LOG)).map_or(0, |meta| meta.len())
}

/// Fails if jj-daemon logged a failed snapshot after byte `from` of its log
/// (see [`daemon_log_len`]): a fixed wait may end while a failing snapshot
/// is still due to be retried. `step` names the restart.
fn check_no_failed_snapshot(stack: &Stack, from: u64, step: &str) {
    let log = std::fs::read(stack.ctx.logs.join(DAEMON_LOG)).unwrap_or_default();
    let start = usize::try_from(from).unwrap_or(usize::MAX).min(log.len());
    let after = String::from_utf8_lossy(&log[start..]);
    let failed = after.lines().find(|line| line.contains(FAILED_SNAPSHOT));
    check!(
        failed.is_none(),
        "jj-daemon logged a failed snapshot after {step}: {}",
        strip_ansi(failed.unwrap_or_default())
    );
}

/// Kills jjfsd and restarts it ([`Stack::restart`]); prints and returns
/// the time from the kill call to the restart's return. `after_kill` runs
/// right after the kill.
fn timed_jjfsd_kill_and_restart(stack: &mut Stack, after_kill: impl FnOnce()) -> Duration {
    let start = Instant::now();
    stack.kill(Process::Jjfsd);
    after_kill();
    stack.restart(Process::Jjfsd);
    let took = start.elapsed();
    loud(&format!("{TEST}: jjfsd's kill and restart took {took:?}"));
    took
}

fn jjfsd_case(backend: Backend) {
    let (mut stack, h0) = save_then_kill(backend, Process::Jjfsd);
    let base = stack.working_copy_commit(&h0);

    // jj-daemon's delayed snapshot, if any, finds no jjfsd.
    std::thread::sleep(TWO_INTERVALS);
    let now = stack.head_operation();
    assert_eq!(
        now, h0,
        "the head moved from {h0} while jjfsd was down: a snapshot saw the save"
    );

    // A start, a crash as soon as the restarted mount serves files (no jj
    // command has run there), and another start. What jjfsd does before
    // it mounts is not interrupted; a fixed jjfsd's recovery may still
    // finish before the kill.
    stack.restart_jjfsd_unsettled();
    let marker_seen = Instant::now();
    timed_jjfsd_kill_and_restart(&mut stack, || {
        loud(&format!(
            "{TEST}: jjfsd was killed {:?} after its restarted mount showed the .jj marker",
            marker_seen.elapsed()
        ));
    });

    // The contract: nothing is lost. Only the fixture's bytes in the
    // mount are the known red.
    expect_red(LOST_REASON, LOST_MARK, || {
        nothing_lost(&mut stack, &h0, &base);
    });
}

/// The evidence that the restarted jjfsd lost the save, which the red
/// quotes: one `lost-*` directory with a staging file that holds the saved
/// bytes, and jjfsd's [`LEFT_WRITES`] line, returned without colour
/// escapes.
fn lost_save_evidence(stack: &Stack) -> String {
    let lost = lost_dirs(stack);
    check_eq!(
        lost.len(),
        1,
        "lost-* directories in jjfsd's state directory {} after the restarts: {lost:?}",
        stack.jjfsd_state().display()
    );
    let kept = files_under(&lost[0].join("staging"))
        .into_iter()
        .any(|file| std::fs::read(file).is_ok_and(|bytes| bytes == SAVED_BYTES.as_bytes()));
    check!(
        kept,
        "no staging file in {} holds the saved bytes; its files: {:?}",
        lost[0].display(),
        files_under(&lost[0])
    );
    let line = left_writes_line(stack);
    check!(
        line.is_some(),
        "jjfsd.log after the restarts has no line with {LEFT_WRITES:?}"
    );
    strip_ansi(&line.unwrap())
}

/// `text` without ANSI escape sequences (`ESC [ ... letter`).
fn strip_ansi(text: &str) -> String {
    let mut out = String::new();
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        if c == '\u{1b}' {
            for c in chars.by_ref() {
                if c.is_ascii_alphabetic() {
                    break;
                }
            }
        } else {
            out.push(c);
        }
    }
    out
}

/// The contract after jjfsd's restarts, from the mount on.
fn nothing_lost(stack: &mut Stack, h0: &str, base: &str) {
    let seen = saved_in_mount(stack);
    if fixture::sha256_hex(seen.as_bytes()) == fixture::manifest()[SAVED].sha256 {
        let line = lost_save_evidence(stack);
        red(format!(
            "{LOST_MARK}: the mount serves the fixture's {SAVED}; jjfsd logged: {line}"
        ));
    }
    check_eq!(
        seen,
        SAVED_BYTES,
        "{SAVED} in the mount after jjfsd's restarts"
    );

    // Exactly one operation since the head, and it holds the save.
    let mut ops = Vec::new();
    let mut head = String::new();
    let landed = poll_until(RESTART_WAIT, || {
        head = stack.head_operation();
        ops = stack.operations_since(h0, &head);
        ops.len() == 1 && holds_save(stack, &head, base)
    });
    check!(
        landed,
        "within {RESTART_WAIT:?} after jjfsd's restarts, the operations since {h0} must be one \
         whose working-copy commit holds the save with only {SAVED} changed; they are {ops:?}, \
         and the head {head}'s working-copy commit changes:\n{}",
        stack.changes_in(&stack.working_copy_commit(&head))
    );
    // From here on jjfsd stays attached, so a pending retry of an earlier
    // failure runs against an attached jjfsd, where any failure is a real
    // one.
    let log_from = daemon_log_len(stack);
    std::thread::sleep(TWO_INTERVALS);
    check_eq!(
        stack.head_operation(),
        head,
        "the head after a quiet window: no operation may follow the save's"
    );
    check_no_failed_snapshot(
        stack,
        log_from,
        "the save's snapshot after jjfsd's restarts",
    );

    // Newer bytes, snapshotted, survive another crash; nothing replays.
    stack.sh_ok(&format!("printf '%s' '{NEWER_BYTES}' > {SAVED}"));
    let mut h2 = String::new();
    let landed = poll_until(SNAPSHOT_WAIT, || {
        h2 = stack.head_operation();
        stack
            .try_file_at(
                &stack.working_copy_commit(&h2),
                SAVED,
                launch::COMMAND_TIMEOUT,
            )
            .is_ok_and(|bytes| bytes == NEWER_BYTES.as_bytes())
    });
    check!(
        landed,
        "the newer bytes of {SAVED} are not in the backend within {SNAPSHOT_WAIT:?}"
    );
    let took = timed_jjfsd_kill_and_restart(stack, || {});
    // Failures while jjfsd was down are expected; from here on it is
    // attached. A dirty report during the newer bytes' snapshot can leave
    // a permit for one more attempt, which may fail while jjfsd is dead.
    // A kill and restart within jj-daemon's first retry delay leave at most
    // one failure before this point, whose retry falls in the wait.
    assert!(
        took <= FIRST_RETRY,
        "slow restart: jjfsd's kill and restart took {took:?}, so a failed snapshot's retry may \
         be pending past the check"
    );
    let log_from = daemon_log_len(stack);
    std::thread::sleep(TWO_INTERVALS);
    check_eq!(
        saved_in_mount(stack),
        NEWER_BYTES,
        "{SAVED} in the mount after a kill and restart of jjfsd that followed the newer bytes' \
         snapshot"
    );
    check_eq!(
        stack.head_operation(),
        h2,
        "the head after that restart and {TWO_INTERVALS:?}: no operation may follow the newer \
         bytes' snapshot"
    );
    check_no_failed_snapshot(
        stack,
        log_from,
        "jjfsd's restart after the newer bytes' snapshot",
    );
}

fn daemon_case(backend: Backend) {
    let (mut stack, h0) = save_then_kill(backend, Process::JjDaemon);
    let base = stack.working_copy_commit(&h0);

    check_eq!(
        saved_in_mount(&stack),
        SAVED_BYTES,
        "{SAVED} in the mount while jj-daemon is down"
    );

    let first_restart = daemon_log_len(&stack);
    stack.restart(Process::JjDaemon);
    let mut ops = Vec::new();
    let landed = poll_until(DAEMON_WAIT, || {
        let head = stack.head_operation();
        ops = stack.operations_since(&h0, &head);
        ops.len() == 1 && holds_save(&stack, &ops[0], &base)
    });
    check!(
        landed,
        "within {DAEMON_WAIT:?} after jj-daemon's restart, the operations since {h0} must be one \
         whose working-copy commit holds the save with only {SAVED} changed; they are {ops:?}"
    );
    check_eq!(
        saved_in_mount(&stack),
        SAVED_BYTES,
        "{SAVED} in the mount after jj-daemon's restart"
    );

    check_no_failed_snapshot(&stack, first_restart, "jj-daemon's first restart");

    // No spurious operation after a restart.
    let h1 = ops[0].clone();
    let log_from = daemon_log_len(&stack);
    stack.restart(Process::JjDaemon);
    std::thread::sleep(TWO_INTERVALS);
    check_eq!(
        stack.head_operation(),
        h1,
        "the head after another restart of jj-daemon and a quiet window"
    );
    check_eq!(
        saved_in_mount(&stack),
        SAVED_BYTES,
        "{SAVED} in the mount after another restart of jj-daemon"
    );
    check_no_failed_snapshot(&stack, log_from, "jj-daemon's last restart");
}
