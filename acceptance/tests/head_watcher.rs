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
//! yet. A edits `src/lib.rs` and creates that file, and the test waits
//! until A's snapshot is in the backend: every operation since the head
//! before A's edit must change the working-copy commit's tree (one
//! operation, or two if jj-daemon's throttle snapshotted the first write
//! alone), so an operation B writes while it follows is not taken for A's.
//! Then, with no jj command run in B (only `cat` there), by
//! [`follow_bound`] after seeing A's snapshot B must serve A's bytes and the
//! new file, and B's working copy must record A's operation and `@`
//! (`vfs_state.toml` in B's backing workspace); a check that succeeds only
//! after that deadline fails. After a further [`quiet_window`], the
//! operations since the head before A's edit must still be A's snapshot:
//! following writes no operation.
//!
//! The bound: jj-daemon reads the operation heads every second on a local
//! repository and every 5 s with any other operation-heads store
//! ([`POLL_LOCAL`], [`POLL_OTHER`]); a poll that sees a new head snapshots
//! B's mount at once and checks `@`'s tree out on jjfsd, which takes tens
//! of milliseconds here. [`MARGIN`] covers that and a loaded machine. The
//! clock starts when the test first reads the head with A's snapshot; the
//! snapshot lands at most one polling round of [`wait_for_snapshot`]
//! earlier. If checking A's operations takes past the deadline, the test
//! stops with a harness error rather than blame B. The time B took is
//! printed.
//!
//! B's first stat of the new file leaves a negative entry in the kernel,
//! which jjfsd gives a 1 s timeout; the test reads the file with `cat`,
//! which meets that entry only within the timeout. The file contents B read
//! before are cached by the kernel, so `cat` checks that following
//! invalidated them.
//!
//! The server variant is known red for its backend only.

use std::path::Path;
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
use jj_acceptance::red::loud;
use jj_acceptance::run_test;
use jj_acceptance::stack::SERVER_RED_EXPECTED;
use jj_acceptance::stack::SERVER_RED_REASON;
use jj_acceptance::stack::SNAPSHOT_INTERVAL;

const TEST: &str = "head_watcher";
/// The file A edits, and the one it creates in the same directory.
const EDITED: &str = fixture::paths::LIB;
const CREATED: &str = "src/from-a.rs";
const A_BYTES: &str = "pub fn answer() -> u32 {\n    46\n}\n";
const CREATED_BYTES: &str = "pub fn from_a() {}\n";
/// jj-daemon snapshots a dirty mount within 2 s; the rest is margin.
const SNAPSHOT_WAIT: Duration = Duration::from_secs(10);
/// jj-daemon's default head poll interval on a local repository, and with
/// any other operation-heads store (`daemon/src/vfs/heads.rs` at the pin).
const POLL_LOCAL: Duration = Duration::from_secs(1);
const POLL_OTHER: Duration = Duration::from_secs(5);
/// Time for B's snapshot and checkout after the poll, and for load.
const MARGIN: Duration = Duration::from_secs(2);
/// B's working-copy state file, in its backing workspace.
const VFS_STATE: &str = ".jj/working_copy/vfs_state.toml";

#[test]
fn local() {
    run_test(TEST, "local", Backend::Local.needs(), || {
        body(Backend::Local);
    });
}

#[test]
fn server() {
    run_test(TEST, "server", Backend::Server.needs(), || {
        expect_red(SERVER_RED_REASON, SERVER_RED_EXPECTED, || {
            body(Backend::Server);
        });
    });
}

/// jj-daemon's head poll interval on `backend`. The local backend's
/// operation heads are a local store; the server backend's are jj-server's.
fn poll_interval(backend: Backend) -> Duration {
    match backend {
        Backend::Local => POLL_LOCAL,
        Backend::Server => POLL_OTHER,
    }
}

/// How long B may take to follow A: one poll interval and [`MARGIN`].
fn follow_bound(backend: Backend) -> Duration {
    poll_interval(backend) + MARGIN
}

/// How long the operations must stay A's snapshot once B follows: a
/// snapshot interval, a poll interval and [`MARGIN`], so that a snapshot
/// or a poll that B's following sets off falls inside it.
fn quiet_window(backend: Backend) -> Duration {
    SNAPSHOT_INTERVAL + poll_interval(backend) + MARGIN
}

/// A's snapshot in the backend.
struct Snapshot {
    /// The operations since the head before A's edit, newest first.
    operations: Vec<String>,
    /// The working-copy commit at the newest.
    commit: String,
    /// When the round that found the snapshot read the head.
    seen: Instant,
}

/// Waits until the backend's working-copy commit at the head has `EDITED`
/// with `A_BYTES` and `CREATED` with `CREATED_BYTES`, then checks that
/// every operation since `base`, the head before A's edit, changes the
/// working-copy tree.
fn wait_for_snapshot(stack: &Stack, base: &str) -> Snapshot {
    let mut head = String::new();
    let mut commit = String::new();
    let mut last = String::new();
    let mut seen = Instant::now();
    let landed = poll_until(SNAPSHOT_WAIT, || {
        head = stack.head_operation();
        seen = Instant::now();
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
    Snapshot {
        operations,
        commit,
        seen,
    }
}

/// How a [`poll_by`] ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Polled {
    /// The condition held at a call that ended by the deadline.
    InTime,
    /// It held only at a call that ended after the deadline.
    Late,
    /// It never held.
    Never,
}

/// Calls `condition` every 50 ms until it holds or `deadline` passes.
fn poll_by(deadline: Instant, mut condition: impl FnMut() -> bool) -> Polled {
    loop {
        let held = condition();
        let now = Instant::now();
        match (held, now > deadline) {
            (true, false) => return Polled::InTime,
            (true, true) => return Polled::Late,
            (false, true) => return Polled::Never,
            (false, false) => {}
        }
        std::thread::sleep(Duration::from_millis(50).min(deadline - now));
    }
}

/// What a check that did not hold in time says about it.
fn late_or_not(polled: Polled, seen: Instant) -> String {
    match polled {
        Polled::Late => format!(
            "it held only after the deadline, {:?} after A's snapshot",
            seen.elapsed()
        ),
        _ => format!("it did not hold {:?} after A's snapshot", seen.elapsed()),
    }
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

/// The value of `key` (a string) in B's `vfs_state.toml`, if any.
fn recorded(stack: &Stack, key: &str) -> Option<String> {
    let path = stack.second_backing().join(VFS_STATE);
    let text =
        std::fs::read_to_string(&path).unwrap_or_else(|err| panic!("{}: {err}", path.display()));
    text.lines().find_map(|line| {
        let (name, value) = line.split_once('=')?;
        (name.trim() == key).then(|| value.trim().trim_matches('"').to_owned())
    })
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

    // A edits one file and creates another; its snapshot lands.
    let base = stack.head_operation();
    stack.sh_ok(&format!(
        "printf '%s' '{A_BYTES}' > {EDITED} && printf '%s' '{CREATED_BYTES}' > {CREATED}"
    ));
    let snapshot = wait_for_snapshot(&stack, &base);
    let seen = snapshot.seen;
    let head = &snapshot.operations[0];
    let commit = &snapshot.commit;

    // B follows without a command, by one deadline for both checks.
    let bound = follow_bound(backend);
    let deadline = seen + bound;
    assert!(
        Instant::now() < deadline,
        "checking A's snapshot took {:?}, past B's follow deadline of {bound:?}: the test cannot \
         measure B",
        seen.elapsed()
    );
    let mut last = (String::new(), String::new());
    let served = poll_by(deadline, || {
        last = (cat(&stack, &b, EDITED), cat(&stack, &b, CREATED));
        last.0 == A_BYTES && last.1 == CREATED_BYTES
    });
    if served == Polled::InTime {
        loud(&format!(
            "{TEST}: B served A's change {:?} after the test first read the head with A's \
             snapshot (bound {bound:?})",
            seen.elapsed()
        ));
    }
    check!(
        served == Polled::InTime,
        "by {bound:?} after A's snapshot, with no jj command in B, B must serve A's {EDITED} and \
         {CREATED} ({}); B serves {EDITED}:\n{}\nand {CREATED}:\n{}",
        late_or_not(served, seen),
        last.0,
        last.1
    );
    let mut state = (None, None);
    let recorded_now = poll_by(deadline, || {
        state = (
            recorded(&stack, "operation_id"),
            recorded(&stack, "commit_id"),
        );
        state.0.as_deref() == Some(head.as_str()) && state.1.as_deref() == Some(commit.as_str())
    });
    check!(
        recorded_now == Polled::InTime,
        "by {bound:?} after A's snapshot, B's working copy must record A's operation {head} and @ \
         {commit} ({}); {VFS_STATE} in B's backing records operation {:?} and commit {:?}",
        late_or_not(recorded_now, seen),
        state.0,
        state.1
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
