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

//! A mount follows another mount's change without a command. Two
//! jj-daemons, A and B, serve the same workspace (see
//! `Stack::start_second`); B's jj-daemon follows operations made elsewhere
//! at its default interval (fork PR #55).
//!
//! B reads `src/lib.rs`, lists `src/` and stats a file that does not exist
//! yet. The test records the head and waits up to [`follow_bound`] for B's
//! working copy to record it (a harness error otherwise, since a B on an
//! older operation would seem to have followed at once). Then A runs `jj
//! status`, the head and B's record must still be that head (a harness
//! error otherwise), A edits `src/lib.rs` and creates that file, and the
//! test reads the head until it moves. The `jj status` starts a snapshot
//! in A, so jj-daemon's throttle, which snapshots at once only when the
//! last snapshot started 2 s or more ago, defers the snapshot of the
//! writes until both are done: they land as one operation. The writes
//! must end within [`WRITES_BY`] of the start of `jj status` (a harness
//! error otherwise). Then, with no jj command run in B (only
//! `cat` there), by [`follow_bound`] after that read B must serve A's
//! bytes and the new file, and B's working copy (`vfs_state.toml` in B's
//! backing workspace, read whole each time) must record an operation after
//! the recorded head. The test polls both in one loop and keeps the time
//! and state at which each first held; each must be found holding by a
//! check that ended by that deadline, or the test fails with a RED. A
//! check that ends after the deadline and finds its condition holding is
//! a harness error: the test cannot tell whether B was in time.
//!
//! Only then does the test check A's snapshot, so that no other observer
//! command runs between the head read and B's probes: the working-copy
//! commit at the head must have both of A's files with A's bytes, every
//! operation since the recorded head must change the working-copy
//! commit's tree, so an operation B writes while it follows is not taken
//! for A's, and there must be exactly one such operation; two mean the
//! throttle snapshotted the first write alone, and the test stops with a
//! harness error, since its clock may then have started at the first. The
//! results of B's checks are reported after this: the operation and `@`
//! B's working copy recorded by the deadline must be that head and its
//! working-copy commit. After a further [`quiet_window`], the operations
//! since the recorded head must still be A's snapshot: following writes no
//! operation.
//!
//! The bound: jj-daemon reads the operation heads every second on a local
//! repository and every 5 s with any other operation-heads store
//! (`stack::HEAD_POLL_LOCAL`, `stack::HEAD_POLL_OTHER`); a poll that sees
//! a new head snapshots B's mount at once and checks `@`'s tree out on
//! jjfsd, which takes tens of milliseconds here. [`MARGIN`] covers that
//! and a loaded machine. The clock starts right after the head read that
//! first shows a new head; A's snapshot lands at most one round of that
//! polling (one `jj op log` and 50 ms) earlier. If the deadline has passed
//! before B's first probe, the test stops with a harness error rather
//! than blame B. The time B took is printed.
//!
//! B's first stat of the new file leaves a negative entry in the kernel,
//! which jjfsd gives a 1 s timeout; the test reads the file with `cat`,
//! which meets that entry only within the timeout. The file contents B read
//! before are cached by the kernel, so `cat` checks that following
//! invalidated them.

use std::path::Path;
use std::time::Duration;
use std::time::Instant;

use jj_acceptance::Backend;
use jj_acceptance::Stack;
use jj_acceptance::check;
use jj_acceptance::check_eq;
use jj_acceptance::fixture;
use jj_acceptance::launch;
use jj_acceptance::process::poll_until;
use jj_acceptance::red::measure;
use jj_acceptance::run_test;
use jj_acceptance::stack::SNAPSHOT_INTERVAL;
use jj_acceptance::stack::VfsState;

const TEST: &str = "head_watcher";
/// The file A edits, and the one it creates in the same directory.
const EDITED: &str = fixture::paths::LIB;
const CREATED: &str = "src/from-a.rs";
const A_BYTES: &str = "pub fn answer() -> u32 {\n    46\n}\n";
const CREATED_BYTES: &str = "pub fn from_a() {}\n";
/// jj-daemon snapshots a dirty mount within 2 s; the rest is margin.
const SNAPSHOT_WAIT: Duration = Duration::from_secs(10);
/// Time for B's snapshot and checkout after the poll, and for load.
const MARGIN: Duration = Duration::from_secs(2);
/// From the start of A's `jj status` to the end of A's writes, at most:
/// half of jj-daemon's throttle interval ([`SNAPSHOT_INTERVAL`], 2 s). The
/// interval runs from the snapshot that `jj status` starts, after this
/// clock starts; the other half covers jj-daemon's timer and a loaded
/// machine. The status, a head read and the writes take a fraction of it.
const WRITES_BY: Duration = Duration::from_secs(1);

#[test]
fn local() {
    run_test(TEST, "local", Backend::Local.needs(), || {
        body(Backend::Local);
    });
}

#[test]
fn server() {
    run_test(TEST, "server", Backend::Server.needs(), || {
        body(Backend::Server);
    });
}

/// How long B may take to follow A: one poll interval and [`MARGIN`].
fn follow_bound(backend: Backend) -> Duration {
    backend.head_poll_interval() + MARGIN
}

/// How long the operations must stay A's snapshot once B follows: a
/// snapshot interval, a poll interval and [`MARGIN`], so that a snapshot
/// or a poll that B's following sets off falls inside it.
fn quiet_window(backend: Backend) -> Duration {
    SNAPSHOT_INTERVAL + backend.head_poll_interval() + MARGIN
}

/// Reads the head until it is not `base`, the head before A's edit, and
/// returns when that read returned.
fn wait_for_new_head(stack: &Stack, base: &str) -> Instant {
    let mut seen = Instant::now();
    let moved = poll_until(SNAPSHOT_WAIT, || {
        let head = stack.head_operation();
        seen = Instant::now();
        head != base
    });
    check!(
        moved,
        "A's snapshot is not in the backend within {SNAPSHOT_WAIT:?}: the head is still {base}"
    );
    seen
}

/// A's snapshot in the backend.
struct Snapshot {
    /// The operations since the head before A's edit, newest first.
    operations: Vec<String>,
    /// The working-copy commit at the newest.
    commit: String,
}

/// Waits until the backend's working-copy commit at the head has `EDITED`
/// with `A_BYTES` and `CREATED` with `CREATED_BYTES`, then checks that
/// every operation since `base`, the head before A's edit, changes the
/// working-copy tree (red), and that there is one (a harness error: A's
/// writes were to land as one snapshot).
fn check_snapshot(stack: &Stack, base: &str) -> Snapshot {
    let mut head = String::new();
    let mut commit = String::new();
    let mut last = String::new();
    let landed = poll_until(SNAPSHOT_WAIT, || {
        head = stack.head_operation();
        commit = stack.working_copy_commit(&head);
        last = stack.changes_in(&commit);
        // `file_at` needs both files to exist in the commit.
        last == format!("A {CREATED}\nM {EDITED}\n")
            && stack.file_at(&commit, EDITED) == A_BYTES.as_bytes()
            && stack.file_at(&commit, CREATED) == CREATED_BYTES.as_bytes()
    });
    check!(
        landed,
        "A's snapshot with {EDITED} and {CREATED} is not in the backend within {SNAPSHOT_WAIT:?}; \
         the working-copy commit at {head} changes:\n{last}"
    );
    let operations = stack.operations_since(base, &head);
    let parents = operations.iter().skip(1).map(String::as_str).chain([base]);
    for (op, parent) in operations.iter().zip(parents) {
        let diff = stack.diff_summary(
            &stack.working_copy_commit(parent),
            &stack.working_copy_commit(op),
        );
        check!(
            !diff.is_empty(),
            "operation {op} ({}) changes no file of the working-copy commit since {parent}: every \
             operation since the head before A's edit must be A's snapshot of its writes, and \
             following writes no operation; operations since: {operations:?}",
            stack.operation_description(op)
        );
    }
    assert_eq!(
        operations.len(),
        1,
        "A's writes landed as {} operations that each change the working-copy tree, not one: the \
         jj command in A before the writes did not keep jj-daemon's throttle from snapshotting \
         the first write alone, and the test cannot measure B from the first new head; operations \
         since the head before A's edit: {operations:?}",
        operations.len()
    );
    Snapshot { operations, commit }
}

/// How one condition of a [`poll_together`] ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Polled {
    /// The condition held at a call that ended by the deadline.
    InTime,
    /// No call that ended by the deadline found it holding.
    Never,
}

/// When one condition of a [`poll_together`] first held, or the poll
/// ended without it.
#[derive(Clone, Copy, Debug)]
struct Outcome {
    polled: Polled,
    /// From the first read of a new head to the end of the call at which
    /// the condition first held, or to the end of the poll if it never did.
    elapsed: Duration,
}

/// Calls each of `conditions` every 50 ms, in turn and in one loop, until
/// each has held once or `deadline` passes; a condition that has held is
/// not called again, so what it recorded stays as it was then. `seen` is
/// when the test first read a new head.
///
/// Both conditions only ever go from false to true: once B serves A's
/// bytes or records a later operation, it keeps doing so. A condition is
/// in time if a call that ended by `deadline` found it holding. Every
/// round calls every pending condition, even if an earlier call in it ran
/// past `deadline`; the last round is the one that starts at or just after
/// `deadline`, since the sleep before it ends there. A call that ends
/// after `deadline` and finds the condition false shows it was false at
/// most one call before `deadline`, within the poll's granularity, so it
/// is not in time. A call that ends after `deadline` and finds it holding
/// cannot tell when it began to hold, so it stops the test with a harness
/// error instead of a verdict on B. Like any poll, this sees a condition
/// up to one round (50 ms and the calls) after it first holds.
fn poll_together<const N: usize>(
    seen: Instant,
    deadline: Instant,
    mut conditions: [(&str, &mut dyn FnMut() -> bool); N],
) -> [Outcome; N] {
    let mut held: [Option<Outcome>; N] = [None; N];
    loop {
        for (slot, (name, condition)) in held.iter_mut().zip(conditions.iter_mut()) {
            if slot.is_some() || !condition() {
                continue;
            }
            let now = Instant::now();
            assert!(
                now <= deadline,
                "{name}: a check that ended after the deadline found it holding ({:?} after the \
                 test first read a new head): the test cannot tell whether it held in time",
                now - seen
            );
            *slot = Some(Outcome {
                polled: Polled::InTime,
                elapsed: now - seen,
            });
        }
        let now = Instant::now();
        if held.iter().all(Option::is_some) || now > deadline {
            return held.map(|slot| {
                slot.unwrap_or(Outcome {
                    polled: Polled::Never,
                    elapsed: now - seen,
                })
            });
        }
        std::thread::sleep(Duration::from_millis(50).min(deadline - now));
    }
}

/// What a check that did not hold in time says about it.
fn not_in_time(outcome: Outcome) -> String {
    format!(
        "no check that ended by the deadline found it holding; the poll ended {:?} after the test \
         first read a new head",
        outcome.elapsed
    )
}

/// `cat` of `path` in `mount`: its bytes, or cat's error.
fn cat(stack: &Stack, mount: &Path, path: &str) -> String {
    let output = launch::bash(
        &stack.ctx,
        mount,
        &format!("cat {path} 2>&1"),
        launch::COMMAND_TIMEOUT,
    )
    .no_timeout();
    output.stdout_str()
}

fn body(backend: Backend) {
    let mut stack = Stack::start(backend);
    stack.start_second();
    let b = stack.second_mount().to_owned();
    let created_name = Path::new(CREATED).file_name().unwrap().to_str().unwrap();

    // B warms its caches: the file, the directory and a negative entry.
    let fixture_bytes = stack.sh_in(&b, &format!("cat {EDITED}"));
    check_eq!(
        fixture::sha256_hex(fixture_bytes.as_bytes()),
        fixture::manifest()[EDITED].sha256,
        "{EDITED} in B before A's edit"
    );
    let listing = stack.sh_in(&b, "ls src");
    check!(
        !listing.lines().any(|name| name == created_name),
        "src/ in B lists {created_name} before A creates it:\n{listing}"
    );
    let missing = stack.sh_in(&b, &format!("stat -c %s {CREATED} 2>&1 || true"));
    check!(
        missing.contains("No such file or directory"),
        "stat {CREATED} in B before A creates it must fail with ENOENT: {missing}"
    );

    // B records the head before A writes, so that "B records a new
    // operation" below can only hold once B has followed A's snapshot. B
    // gets there first: the jj command in A right after starts jj-daemon's
    // throttle window, which must not run out while the test waits for B.
    let base = stack.head_operation();
    let mut before = VfsState::default();
    assert!(
        poll_until(follow_bound(backend), || {
            before = stack.second_vfs_state();
            before.operation_id.as_deref() == Some(base.as_str())
        }),
        "B must record the head {base} before A's writes; vfs_state.toml in B's backing records \
         operation {:?}: the test cannot tell B's follow of A's snapshot from an earlier one",
        before.operation_id
    );

    // A edits one file and creates another; its snapshot lands. The jj
    // command in A right before the writes starts a snapshot there, so
    // jj-daemon's throttle defers the snapshot of the writes to the end of
    // its interval, by which time both writes are done: one operation. A
    // clean mount gives that `jj status` no operation, so the head and B's
    // record must still be `base`. The head read gets only the time left
    // until `WRITES_BY`.
    let status_started = Instant::now();
    let status = stack.jj(&["status"]).no_timeout();
    assert!(
        status.success(),
        "jj status in A, before A's writes: {}",
        status.describe()
    );
    let writes_by = status_started + WRITES_BY;
    let head = stack
        .try_head_operation(writes_by.saturating_duration_since(Instant::now()))
        .unwrap_or_else(|err| {
            panic!(
                "too slow to test following: the head read after jj status in A did not end \
                 within {WRITES_BY:?} of the start of jj status: {err}"
            )
        });
    let recorded = stack.second_vfs_state().operation_id;
    assert!(
        head == base && recorded.as_deref() == Some(base.as_str()),
        "jj status in A, before A's writes, must leave the head at {base} and B's record on it: \
         the head is {head} and B records operation {recorded:?}, so the test cannot tell B's \
         follow of A's snapshot from an earlier one"
    );
    stack.sh_ok(&format!(
        "printf '%s' '{A_BYTES}' > {EDITED} && printf '%s' '{CREATED_BYTES}' > {CREATED}"
    ));
    let written = status_started.elapsed();
    measure(
        "A's writes ended after the start of A's jj status",
        written,
        WRITES_BY,
    );
    assert!(
        written < WRITES_BY,
        "too slow to test following: A's writes ended {written:?} after the start of jj status in \
         A, not within {WRITES_BY:?}, so jj-daemon's throttle may snapshot the first write alone"
    );
    let seen = wait_for_new_head(&stack, &base);

    // B follows without a command, by one deadline for both checks. No
    // observer command runs until they are done.
    let bound = follow_bound(backend);
    let deadline = seen + bound;
    assert!(
        Instant::now() < deadline,
        "{:?} passed after the test first read a new head, past B's follow deadline of {bound:?}: \
         the test cannot measure B",
        seen.elapsed()
    );
    // Both conditions are polled in one loop, each judged by the end of
    // its own call.
    let mut last = (String::new(), String::new());
    let mut state = VfsState::default();
    let [served, recorded] = poll_together(
        seen,
        deadline,
        [
            ("B serves A's change", &mut || {
                last = (cat(&stack, &b, EDITED), cat(&stack, &b, CREATED));
                last.0 == A_BYTES && last.1 == CREATED_BYTES
            }),
            ("B records a new operation", &mut || {
                state = stack.second_vfs_state();
                state.operation_id.as_deref().is_some_and(|op| op != base)
            }),
        ],
    );

    // A's snapshot. It is checked before B's results are reported, since
    // a snapshot split in two would make them meaningless.
    let snapshot = check_snapshot(&stack, &base);
    let head = &snapshot.operations[0];
    let commit = &snapshot.commit;

    if served.polled == Polled::InTime {
        measure(
            "B served A's change after the test first read a new head",
            served.elapsed,
            bound,
        );
    }
    check!(
        served.polled == Polled::InTime,
        "by {bound:?} after the test first read a new head, with no jj command in B, B must serve \
         A's {EDITED} and {CREATED} ({}); B serves {EDITED}:\n{}\nand {CREATED}:\n{}",
        not_in_time(served),
        last.0,
        last.1
    );
    check!(
        recorded.polled == Polled::InTime,
        "by {bound:?} after the test first read a new head, B's working copy must record an \
         operation after the head before A's edit, {base} ({}); vfs_state.toml in B's backing \
         records operation {:?}",
        not_in_time(recorded),
        state.operation_id
    );
    check!(
        state.operation_id.as_deref() == Some(head.as_str())
            && state.commit_id.as_deref() == Some(commit.as_str()),
        "by {bound:?} after the test first read a new head, B's working copy must record A's \
         operation {head} and @ {commit}; vfs_state.toml in B's backing recorded operation {:?} \
         and commit {:?}",
        state.operation_id,
        state.commit_id
    );

    // Following writes no operation.
    let quiet = quiet_window(backend);
    std::thread::sleep(quiet);
    let after = stack.head_operation();
    let since = stack.operations_since(&base, &after);
    check!(
        since == snapshot.operations,
        "B's following must write no operation: {quiet:?} after it, the operations since the head \
         before A's edit are {since:?}, not A's snapshot {:?}",
        snapshot.operations
    );
    check_eq!(
        cat(&stack, &b, EDITED),
        A_BYTES,
        "{EDITED} in B after the quiet window"
    );
}
