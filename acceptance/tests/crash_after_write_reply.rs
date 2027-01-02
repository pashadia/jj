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
//! in the mount and, in exactly one new operation, in the backend. Every
//! read-back of written bytes, in the mount or in a commit, compares their
//! SHA-256.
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
//! * `jjfsd_sigterm`: jjfsd is stopped with SIGTERM instead, sent before
//!   any snapshot can see the save (the head is checked right before it,
//!   and jjfsd must log that it waits for writes no snapshot has seen, else
//!   a harness error). It must exit with status 0 (3 means it left changes
//!   behind) within [`SHUTDOWN_GRACE`]. After a restart the mount serves
//!   the saved bytes, and the save lands once (see below).
//! * `promoted`: `.gitignore` ignores `build/`, and `build/out.txt` is
//!   written; after its snapshot and a quiet window, the working-copy
//!   commit must not track it. Then, before any snapshot can see it, it is
//!   moved to `src/out.txt` and jjfsd is killed and started again: the
//!   mount must serve `src/out.txt` with its bytes, and it lands once as
//!   the only change (`A src/out.txt`; `build/out.txt` in no commit).
//! * `untracked`: `notes.txt` is written and snapshotted, `.gitignore`
//!   ignores it, and `jj file untrack notes.txt` runs in the mount: it must
//!   succeed and leave the file out of the working-copy commit. After a
//!   kill and restart of jjfsd the mount must still serve it with its
//!   bytes, no operation may follow (it stays out of every commit), and a
//!   second restart changes nothing.
//! * `disk_full`: jjfsd's state directory, where it stages writes, is on a
//!   small filesystem of its own (`$JJ_ACCEPTANCE_SMALL_FS/<backend>`;
//!   without the variable the test skips). As in `jjfsd`, before any
//!   snapshot can see them: a save, a fill of that filesystem, a write of
//!   a new file (with fsync) that must fail in the write or the fsync with
//!   ENOSPC or EIO while the filesystem has no room for one more page, and
//!   the removal of that file; the head must not have moved by then. The
//!   mount must still serve the save, and the save lands once.
//!
//! "Lands once", in `jjfsd_sigterm`, `promoted`, `disk_full` and the end of
//! `jjfsd`: within [`RESTART_WAIT`] there is exactly one operation since
//! the head before the change, holding the bytes with only that file
//! changed, and none follows in a quiet window; then jjfsd is killed and
//! started again, and the head and the mount's bytes stay the same.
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
//! jjfsd need not leave either. Also known red: `promoted`, for
//! [`PROMOTED_LOST`] (no write-ahead log): only a missing `src/out.txt` is
//! the known loss; any other failure there, such as [`TRACKS_IGNORED`],
//! fails the test.

use std::io::Write as _;
use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;
use std::time::Instant;

use jj_acceptance::Backend;
use jj_acceptance::Need;
use jj_acceptance::Stack;
use jj_acceptance::check;
use jj_acceptance::check_eq;
use jj_acceptance::expect_red;
use jj_acceptance::fixture;
use jj_acceptance::launch;
use jj_acceptance::process::poll_until;
use jj_acceptance::red;
use jj_acceptance::red::SMALL_FS;
use jj_acceptance::red::loud;
use jj_acceptance::run_test;
use jj_acceptance::stack::Process;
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

/// For jjfsd to exit after SIGTERM: its `--shutdown-wait` (5 s at the pin),
/// extended up to three times while a snapshot or checkout runs, and margin.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(20);
/// jjfsd's line on stderr when a signal finds writes no snapshot has seen, as
/// `settle_before_unmount` in `crates/jjfsd/src/main.rs` prints it at the pin.
const UNSETTLED_AT_SIGNAL: &str = "that no snapshot has seen; signal again to unmount at once";
/// The same line from `crates/jjfsd/src/settling.rs` on jj-vfs `main`, where a
/// count follows (`… check out 3 changes; …`). Without a count it only means
/// the count failed, and jjfsd's other waiting lines mean every write is in a
/// snapshot.
const UNSETTLED_AT_SIGNAL_COUNTED: &str = "for jj-daemon to snapshot and check out ";

/// Whether jjfsd's `log` says a signal found writes that no snapshot has seen.
fn unsettled_at_signal(log: &str) -> bool {
    log.contains(UNSETTLED_AT_SIGNAL)
        || log
            .match_indices(UNSETTLED_AT_SIGNAL_COUNTED)
            .any(|(at, line)| log[at + line.len()..].starts_with(|c: char| c.is_ascii_digit()))
}

/// Needs no stack: it checks [`unsettled_at_signal`] against the lines both
/// jjfsd versions print.
#[test]
fn unsettled_at_signal_needs_unsnapshotted_writes() {
    let wait = "jjfsd: waiting up to 5s for jj-daemon to";
    assert!(unsettled_at_signal(&format!(
        "jjfsd: 1 write {UNSETTLED_AT_SIGNAL}\n"
    )));
    assert!(unsettled_at_signal(&format!(
        "{wait} snapshot and check out 1 change; signal again to unmount without waiting\n"
    )));
    assert!(unsettled_at_signal(&format!(
        "{wait} snapshot and check out 12 changes; signal again to unmount without waiting\n"
    )));
    // The count failed: no proof of an unsnapshotted write.
    assert!(!unsettled_at_signal(&format!(
        "{wait} snapshot and check out changes; signal again to unmount without waiting\n"
    )));
    // Every write is in a snapshot already.
    assert!(!unsettled_at_signal(&format!(
        "{wait} finish recording the last snapshot; signal again to unmount without waiting\n"
    )));
    assert!(!unsettled_at_signal(""));
}

/// `promoted`: the ignore rule, the ignored file, and the tracked path it
/// moves to.
const IGNORE_RULES: &str = "build/\n";
const IGNORED: &str = "build/out.txt";
const PROMOTED: &str = "src/out.txt";
const PROMOTED_BYTES: &str = "built, then moved to a tracked path\n";
const TRACKS_IGNORED: &str = "jj-daemon's snapshot tracks a file that .gitignore ignores";
const PROMOTED_LOST: &str =
    "the restarted mount lost a file moved to a tracked path before jjfsd's SIGKILL";
const PROMOTED_LOST_REASON: &str =
    "jjfsd has no write-ahead log: a change made before a SIGKILL is not in the restarted mount";

/// `untracked`: the file `jj file untrack` keeps on disk as ignored.
const UNTRACKED: &str = "notes.txt";
const UNTRACKED_BYTES: &str = "kept on disk by jj file untrack\n";

const UNTRACKED_LOST: &str =
    "the restarted mount lost a file untracked with jj file untrack before jjfsd's SIGKILL";

/// `disk_full`: the file written once jjfsd's state directory is full.
const AFTER_FULL: &str = "after-full.bin";
/// The largest filesystem `disk_full` fills, so that a variable pointing at
/// a real disk stops the test instead of filling the disk.
const SMALL_FS_MAX: u64 = 256 * 1024 * 1024;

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
            jjfsd_case(Backend::Server);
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
            daemon_case(Backend::Server);
        },
    );
}

#[test]
fn jjfsd_sigterm_local() {
    run_test(
        &format!("{TEST}::jjfsd_sigterm"),
        "local",
        Backend::Local.needs(),
        || jjfsd_sigterm_case(Backend::Local),
    );
}

#[test]
fn jjfsd_sigterm_server() {
    run_test(
        &format!("{TEST}::jjfsd_sigterm"),
        "server",
        Backend::Server.needs(),
        || jjfsd_sigterm_case(Backend::Server),
    );
}

#[test]
fn promoted_local() {
    run_test(
        &format!("{TEST}::promoted"),
        "local",
        Backend::Local.needs(),
        || promoted_case(Backend::Local),
    );
}

#[test]
fn promoted_server() {
    run_test(
        &format!("{TEST}::promoted"),
        "server",
        Backend::Server.needs(),
        || promoted_case(Backend::Server),
    );
}

#[test]
fn untracked_local() {
    run_test(
        &format!("{TEST}::untracked"),
        "local",
        Backend::Local.needs(),
        || untracked_case(Backend::Local),
    );
}

#[test]
fn untracked_server() {
    run_test(
        &format!("{TEST}::untracked"),
        "server",
        Backend::Server.needs(),
        || untracked_case(Backend::Server),
    );
}

#[test]
fn disk_full_local() {
    run_test(
        &format!("{TEST}::disk_full"),
        "local",
        &[Backend::Local.needs(), &[Need::SmallFs]].concat(),
        || disk_full_case(Backend::Local),
    );
}

#[test]
fn disk_full_server() {
    run_test(
        &format!("{TEST}::disk_full"),
        "server",
        &[Backend::Server.needs(), &[Need::SmallFs]].concat(),
        || disk_full_case(Backend::Server),
    );
}

/// Starts the stack, saves [`SAVED`] before any snapshot can see it, and
/// kills `process`. Returns the stack and the head before the save.
fn save_then_kill(backend: Backend, process: Process) -> (Stack, String) {
    let mut stack = Stack::start(backend);
    let head = change_then_kill(&mut stack, &save_script(), process);
    (stack, head)
}

/// The script that saves [`SAVED_BYTES`] to [`SAVED`].
fn save_script() -> String {
    format!("printf '%s' '{SAVED_BYTES}' > {SAVED}")
}

/// Runs `change` in the mount and then `stop` before any snapshot can see
/// the change: `stop`, given the head before the change, must send its
/// signal before [`KILL_BY`] and return when it sent it. Returns that head and `t0`, from which
/// [`KILL_BY`] counts.
fn change_then_stop(
    stack: &mut Stack,
    change: &str,
    stop: impl FnOnce(&mut Stack, &str) -> Instant,
) -> (String, Instant) {
    std::thread::sleep(QUIET_WINDOW);

    let t0 = Instant::now();
    let status = stack.jj(&["status"]).no_timeout();
    check!(
        status.success(),
        "jj status in the mount before the change: {}",
        status.describe()
    );
    let after_status = t0.elapsed();
    let head = stack.head_operation();
    stack.sh_ok(change);
    let signalled = stop(stack, &head).duration_since(t0);
    loud(&format!(
        "{TEST}: from t0, jj status returned after {after_status:?}; the stop signal was sent \
         after {signalled:?}"
    ));
    assert!(
        signalled < KILL_BY,
        "too slow: the stop signal was sent {signalled:?} after t0 (jj status took \
         {after_status:?}), not within {KILL_BY:?}, so a snapshot may have seen the change"
    );
    (head, t0)
}

/// [`change_then_stop`] with a SIGKILL of `process`, checking that no
/// snapshot came before it.
fn change_then_kill(stack: &mut Stack, change: &str, process: Process) -> String {
    let (head, _) = change_then_stop(stack, change, |stack, _| {
        stack.kill(process);
        Instant::now()
    });
    let now = stack.head_operation();
    assert_eq!(
        now, head,
        "a snapshot came before the kill of {process:?}: the head moved from {head}"
    );
    head
}

/// The SHA-256 of `text`.
fn sha256(text: &str) -> String {
    fixture::sha256_hex(text.as_bytes())
}

/// The SHA-256 of the mount's `path`, read back with `cat`.
fn sha256_in_mount(stack: &Stack, path: &str) -> String {
    sha256(&stack.sh_ok(&format!("cat {path}")))
}

/// Whether `commit` holds `path` with the bytes of `text`, by SHA-256.
fn holds_bytes(stack: &Stack, commit: &str, path: &str, text: &str) -> bool {
    stack
        .try_file_at(commit, path, launch::COMMAND_TIMEOUT)
        .is_ok_and(|bytes| fixture::sha256_hex(&bytes) == sha256(text))
}

/// Whether `commit`'s tree has an entry at `path`.
fn tracks(stack: &Stack, commit: &str, path: &str) -> bool {
    let entry = format!("{path}|");
    stack
        .tree_entries(commit)
        .iter()
        .any(|line| line.starts_with(&entry))
}

/// `M <SAVED>`: the change of a commit that only saved [`SAVED`].
fn only_saved() -> String {
    format!("M {SAVED}")
}

/// Whether the working-copy commit at `op` holds [`SAVED_BYTES`] with
/// only [`SAVED`] changed against `base`.
fn holds_save(stack: &Stack, op: &str, base: &str) -> bool {
    let commit = stack.working_copy_commit(op);
    holds_bytes(stack, &commit, SAVED, SAVED_BYTES)
        && stack.diff_summary(base, &commit).trim() == only_saved()
}

/// Exactly once: within [`RESTART_WAIT`] the operations since `h0` are
/// one, whose working-copy commit holds `path` with the bytes of `text` and
/// changes against `base` exactly `change` (`jj diff --summary`, such as
/// `M src/lib.rs`); then no operation follows in a quiet window, and
/// jj-daemon logs no failed snapshot in it. `step` names what came before.
/// Returns the head.
fn lands_once(
    stack: &Stack,
    h0: &str,
    base: &str,
    path: &str,
    text: &str,
    change: &str,
    step: &str,
) -> String {
    let mut ops = Vec::new();
    let mut head = String::new();
    let landed = poll_until(RESTART_WAIT, || {
        head = stack.head_operation();
        ops = stack.operations_since(h0, &head);
        let commit = stack.working_copy_commit(&head);
        ops.len() == 1
            && holds_bytes(stack, &commit, path, text)
            && stack.diff_summary(base, &commit).trim() == change
    });
    check!(
        landed,
        "within {RESTART_WAIT:?} after {step}, the operations since {h0} must be one whose \
         working-copy commit holds {path} with its bytes and changes only {change:?}; they are \
         {ops:?}, and the head {head}'s working-copy commit changes:\n{}",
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
        "the head after a quiet window: no operation may follow the one after {step}"
    );
    check_no_failed_snapshot(stack, log_from, &format!("the snapshot after {step}"));
    head
}

/// A replay changes nothing: jjfsd is killed and started again after
/// `step`, and after a quiet window the head is still `head` and the mount
/// serves `path` with the bytes of `text`.
fn survives_restart(stack: &mut Stack, head: &str, path: &str, text: &str, step: &str) {
    let took = timed_jjfsd_kill_and_restart(stack, || {});
    // Failures while jjfsd was down are expected; from here on it is
    // attached. A dirty report during the last snapshot can leave a permit
    // for one more attempt, which may fail while jjfsd is dead. A kill and
    // restart within jj-daemon's first retry delay leave at most one
    // failure before this point, whose retry falls in the wait.
    assert!(
        took <= FIRST_RETRY,
        "slow restart: jjfsd's kill and restart took {took:?}, so a failed snapshot's retry may \
         be pending past the check"
    );
    let log_from = daemon_log_len(stack);
    std::thread::sleep(TWO_INTERVALS);
    check_eq!(
        sha256_in_mount(stack, path),
        sha256(text),
        "SHA-256 of {path} in the mount after a kill and restart of jjfsd that followed {step}"
    );
    check_eq!(
        stack.head_operation(),
        head,
        "the head after that restart and {TWO_INTERVALS:?}: no operation may follow {step}"
    );
    check_no_failed_snapshot(stack, log_from, &format!("jjfsd's restart after {step}"));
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
    let seen = sha256_in_mount(stack, SAVED);
    if seen == fixture::manifest()[SAVED].sha256 {
        let line = lost_save_evidence(stack);
        red(format!(
            "{LOST_MARK}: the mount serves the fixture's {SAVED}; jjfsd logged: {line}"
        ));
    }
    check_eq!(
        seen,
        sha256(SAVED_BYTES),
        "SHA-256 of {SAVED} in the mount after jjfsd's restarts"
    );

    lands_once(
        stack,
        h0,
        base,
        SAVED,
        SAVED_BYTES,
        &only_saved(),
        "jjfsd's restarts",
    );

    // Newer bytes, snapshotted, survive another crash; nothing replays.
    stack.sh_ok(&format!("printf '%s' '{NEWER_BYTES}' > {SAVED}"));
    let mut h2 = String::new();
    let landed = poll_until(SNAPSHOT_WAIT, || {
        h2 = stack.head_operation();
        holds_bytes(stack, &stack.working_copy_commit(&h2), SAVED, NEWER_BYTES)
    });
    check!(
        landed,
        "the newer bytes of {SAVED} are not in the backend within {SNAPSHOT_WAIT:?}"
    );
    survives_restart(stack, &h2, SAVED, NEWER_BYTES, "the newer bytes' snapshot");
}

fn daemon_case(backend: Backend) {
    let (mut stack, h0) = save_then_kill(backend, Process::JjDaemon);
    let base = stack.working_copy_commit(&h0);

    check_eq!(
        sha256_in_mount(&stack, SAVED),
        sha256(SAVED_BYTES),
        "SHA-256 of {SAVED} in the mount while jj-daemon is down"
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
        sha256_in_mount(&stack, SAVED),
        sha256(SAVED_BYTES),
        "SHA-256 of {SAVED} in the mount after jj-daemon's restart"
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
        sha256_in_mount(&stack, SAVED),
        sha256(SAVED_BYTES),
        "SHA-256 of {SAVED} in the mount after another restart of jj-daemon"
    );
    check_no_failed_snapshot(&stack, log_from, "jj-daemon's last restart");
}

fn jjfsd_sigterm_case(backend: Backend) {
    let mut stack = Stack::start(backend);
    let (h0, _) = change_then_stop(&mut stack, &save_script(), |stack, h0| {
        let now = stack.head_operation();
        assert_eq!(
            now, h0,
            "a snapshot came before jjfsd's SIGTERM: the head moved from {h0}"
        );
        // `stop` sends SIGTERM first thing.
        let signalled = Instant::now();
        let status = stack.stop(Process::Jjfsd, SHUTDOWN_GRACE);
        let log = std::fs::read_to_string(stack.jjfsd_log()).unwrap_or_default();
        assert!(
            unsettled_at_signal(&log),
            "jjfsd's log has no line with {UNSETTLED_AT_SIGNAL:?} or \
             {UNSETTLED_AT_SIGNAL_COUNTED:?} and a count: it had no unsnapshotted write at the \
             SIGTERM, so the case tests nothing"
        );
        check!(
            status.success(),
            "jjfsd's exit after SIGTERM with a write no snapshot saw: {status} (status 3: it left \
             changes behind; a signal: it did not exit within {SHUTDOWN_GRACE:?})"
        );
        signalled
    });
    let base = stack.working_copy_commit(&h0);
    stack.restart(Process::Jjfsd);
    check_eq!(
        sha256_in_mount(&stack, SAVED),
        sha256(SAVED_BYTES),
        "SHA-256 of {SAVED} in the mount after jjfsd's SIGTERM and restart"
    );
    let head = lands_once(
        &stack,
        &h0,
        &base,
        SAVED,
        SAVED_BYTES,
        &only_saved(),
        "jjfsd's SIGTERM and restart",
    );
    survives_restart(&mut stack, &head, SAVED, SAVED_BYTES, "the save's snapshot");
}

fn promoted_case(backend: Backend) {
    let mut stack = Stack::start(backend);
    expect_red(PROMOTED_LOST_REASON, PROMOTED_LOST, || {
        promoted_not_lost(&mut stack);
    });
}

/// An ignored file stays out of the snapshots; moved to a tracked path, it
/// survives a SIGKILL of jjfsd before the next snapshot.
fn promoted_not_lost(stack: &mut Stack) {
    stack.sh_ok(&format!(
        "printf '%s' '{IGNORE_RULES}' > .gitignore && mkdir build && printf '%s' \
         '{PROMOTED_BYTES}' > {IGNORED}"
    ));
    let landed = poll_until(SNAPSHOT_WAIT, || {
        tracks(
            stack,
            &stack.working_copy_commit(&stack.head_operation()),
            ".gitignore",
        )
    });
    check!(
        landed,
        ".gitignore is not in the backend within {SNAPSHOT_WAIT:?}"
    );
    std::thread::sleep(QUIET_WINDOW);
    let head = stack.head_operation();
    check!(
        !tracks(stack, &stack.working_copy_commit(&head), IGNORED),
        "{TRACKS_IGNORED}: {IGNORED} is in the working-copy commit at {head}"
    );

    let h0 = change_then_kill(stack, &format!("mv {IGNORED} {PROMOTED}"), Process::Jjfsd);
    let base = stack.working_copy_commit(&h0);
    stack.restart(Process::Jjfsd);
    check_not_gone(stack, PROMOTED, PROMOTED_BYTES, PROMOTED_LOST);
    // Only `A src/out.txt`: `build/out.txt` is in no commit, as the base
    // does not track it.
    let head = lands_once(
        stack,
        &h0,
        &base,
        PROMOTED,
        PROMOTED_BYTES,
        &format!("A {PROMOTED}"),
        "the move and jjfsd's restart",
    );
    survives_restart(
        stack,
        &head,
        PROMOTED,
        PROMOTED_BYTES,
        "the move's snapshot",
    );
}

/// After jjfsd's restart the mount serves `path` with the bytes of `text`.
/// Only a missing file is the known loss `lost` (no write-ahead log); any
/// other failure fails for another reason.
fn check_not_gone(stack: &Stack, path: &str, text: &str, lost: &str) {
    let read = stack
        .sh(&format!("cat {path}"), launch::COMMAND_TIMEOUT)
        .no_timeout();
    if !read.success() && read.stderr_str().contains("No such file or directory") {
        red(format!("{lost}: {}", read.describe()));
    }
    check!(
        read.success() && sha256(&read.stdout_str()) == sha256(text),
        "SHA-256 of {path} in the mount after jjfsd's restart: {}",
        read.describe()
    );
}

fn untracked_case(backend: Backend) {
    let mut stack = Stack::start(backend);
    untracked_not_lost(&mut stack);
}

/// A tracked file that `jj file untrack` turns into an ignored one stays on
/// disk through a SIGKILL of jjfsd.
fn untracked_not_lost(stack: &mut Stack) {
    stack.sh_ok(&format!("printf '%s' '{UNTRACKED_BYTES}' > {UNTRACKED}"));
    let landed = poll_until(SNAPSHOT_WAIT, || {
        let commit = stack.working_copy_commit(&stack.head_operation());
        holds_bytes(stack, &commit, UNTRACKED, UNTRACKED_BYTES)
    });
    check!(
        landed,
        "{UNTRACKED} is not in the backend within {SNAPSHOT_WAIT:?}"
    );
    stack.sh_ok(&format!("printf '%s\\n' '{UNTRACKED}' > .gitignore"));
    let landed = poll_until(SNAPSHOT_WAIT, || {
        tracks(
            stack,
            &stack.working_copy_commit(&stack.head_operation()),
            ".gitignore",
        )
    });
    check!(
        landed,
        ".gitignore is not in the backend within {SNAPSHOT_WAIT:?}"
    );
    let untrack = stack.jj(&["file", "untrack", UNTRACKED]).no_timeout();
    check!(
        untrack.success(),
        "jj file untrack {UNTRACKED} in the mount: {}",
        untrack.describe()
    );
    let head = stack.head_operation();
    check!(
        !tracks(stack, &stack.working_copy_commit(&head), UNTRACKED),
        "{UNTRACKED} is still in the working-copy commit at {head} after jj file untrack"
    );

    stack.kill(Process::Jjfsd);
    stack.restart(Process::Jjfsd);
    check_not_gone(stack, UNTRACKED, UNTRACKED_BYTES, UNTRACKED_LOST);
    // The restarted jjfsd must not report it again: no operation follows.
    std::thread::sleep(TWO_INTERVALS);
    check_eq!(
        stack.head_operation(),
        head,
        "the head after jjfsd's restart and a quiet window: no operation may follow jj file \
         untrack"
    );
    survives_restart(
        stack,
        &head,
        UNTRACKED,
        UNTRACKED_BYTES,
        "jjfsd's first restart",
    );
}

/// jjfsd's state directory on a small filesystem of its own, filled after
/// a save: a further write fails with an error, and the save stays in the
/// mount and lands in the next snapshot.
fn disk_full_case(backend: Backend) {
    let small_fs = PathBuf::from(std::env::var_os(SMALL_FS).unwrap()).join(backend.name());
    // Declared before the stack, so dropped after its teardown.
    let dir = tempfile::tempdir_in(&small_fs)
        .unwrap_or_else(|err| panic!("cannot make a directory in {}: {err}", small_fs.display()));
    let mut stack = Stack::start_with_jjfsd_state(backend, dir.path().join("jjfsd-state"));
    let (h0, t0) = change_then_stop(&mut stack, &save_script(), |stack, _| {
        fill(&dir.path().join("filler"));
        let write = stack
            .sh(
                &format!("dd if=/dev/zero of={AFTER_FULL} bs=64k count=16 conv=fsync"),
                launch::COMMAND_TIMEOUT,
            )
            .no_timeout();
        let stderr = write.stderr_str();
        check!(
            !write.success()
                // Not an open error, which dd reports with "open". The wording
                // of a write or fsync error differs between GNU dd and the
                // uutils dd on CI's runner ("IO error: ...").
                && !stderr.contains("open")
                && (stderr.contains("No space left on device")
                    || stderr.contains("Input/output error")),
            "a write (or fsync) of {AFTER_FULL} with jjfsd's state directory full must fail with \
             ENOSPC or EIO: {}",
            write.describe()
        );
        // The failure is the full state filesystem's: it still has no
        // room for one more page.
        let probe = dir.path().join("probe");
        let room = std::fs::write(&probe, [0; 4096]);
        std::fs::remove_file(&probe).ok();
        assert!(
            room.as_ref()
                .is_err_and(|err| err.raw_os_error() == Some(libc::ENOSPC)),
            "the state filesystem had room after the failed write: {room:?}"
        );
        // Removed at once, so that the next snapshot changes only the save.
        stack.sh_ok(&format!("rm {AFTER_FULL}"));
        Instant::now()
    });
    let elapsed = t0.elapsed();
    loud(&format!(
        "{TEST}: from t0, the save, fill, failed write, probe and removal took {elapsed:?} (bound \
         {KILL_BY:?})"
    ));
    assert!(
        elapsed < KILL_BY,
        "too slow: the save, fill, failed write and removal took until {elapsed:?} after t0, not \
         within {KILL_BY:?}, so a snapshot may have seen them"
    );
    // The head only moves forward: unmoved now, it did not move after the
    // save or the fill either.
    let now = stack.head_operation();
    assert_eq!(
        now, h0,
        "a snapshot came before the failed write was done: the head moved from {h0}"
    );
    check_eq!(
        sha256_in_mount(&stack, SAVED),
        sha256(SAVED_BYTES),
        "SHA-256 of {SAVED} in the mount after the failed write"
    );
    let base = stack.working_copy_commit(&h0);
    let head = lands_once(
        &stack,
        &h0,
        &base,
        SAVED,
        SAVED_BYTES,
        &only_saved(),
        "the failed write",
    );
    survives_restart(
        &mut stack,
        &head,
        SAVED,
        SAVED_BYTES,
        "the save's snapshot on a full state filesystem",
    );
}

/// Writes zeros to `path` until its filesystem is full (ENOSPC). Stops
/// with a harness error after [`SMALL_FS_MAX`] bytes.
fn fill(path: &Path) {
    let mut file = std::fs::File::create(path).unwrap();
    let chunk = vec![0; 64 * 1024];
    let mut written = 0;
    while written <= SMALL_FS_MAX {
        match file.write(&chunk) {
            Ok(n) => written += u64::try_from(n).unwrap(),
            Err(err) if err.raw_os_error() == Some(libc::ENOSPC) => return,
            Err(err) => panic!("cannot fill {}: {err}", path.display()),
        }
    }
    drop(file);
    std::fs::remove_file(path).unwrap();
    panic!(
        "{} is not full after {SMALL_FS_MAX} bytes; {SMALL_FS} must name small filesystems, which \
         the test fills",
        path.display()
    );
}
