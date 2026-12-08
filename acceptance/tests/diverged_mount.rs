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

//! Writes in a mount whose workspace moved on elsewhere are merged, never
//! refused. Two jj-daemons, A and B, serve the same workspace (see
//! `Stack::start_second`). A edits `src/lib.rs` (X) and its snapshot lands.
//! B, which has not fetched it and still has the fixture's X, writes other
//! bytes to X and edits `README.md` (Y). B's jj-daemon runs with
//! `--head-poll-interval 0`, so that B is still on the older `@` when it
//! writes. To show that, the test waits [`follow_wait`] after A's snapshot
//! lands, a default head poll interval and 1 s, so that a B that follows
//! by itself (the flag dropped or broken) has followed by then;
//! then, right before B's writes, [`check_b_is_older`] stops the test with
//! a harness error if B has moved. jj-daemon's contract: writes on an
//! older `@` are merged three ways into the current `@`, and a fetch never
//! refuses. Four cases, each on a fresh stack:
//!
//! * `fetch`: B waits until its snapshot is in the backend (the snapshot
//!   must not be refused), then runs `jj workspace fetch`.
//! * `fetch_unsnapshotted`: after a quiet [`SNAPSHOT_INTERVAL`] and margin
//!   (or [`follow_wait`], if longer), B writes X, then Y 0.8 s later,
//!   and runs `jj workspace fetch` at once. The write to X after a quiet
//!   interval is snapshotted at once, and the
//!   0.8 s gap lets that snapshot read the dirty set before Y is written;
//!   Y's snapshot waits for the interval, so the fetch runs over writes no
//!   snapshot has seen. The fetch must start within [`SNAPSHOT_INTERVAL`]
//!   less 0.5 s of the start of X's write, and must have returned within
//!   [`SNAPSHOT_INTERVAL`] of it, else the test stops with a harness error
//!   ("too slow"), whether the fetch succeeded or failed. X's
//!   snapshot starts at or after X's write, and Y's deferred snapshot not
//!   before [`SNAPSHOT_INTERVAL`] after X's, so a fetch that returned
//!   within the bound sent its request before Y could be snapshotted. What
//!   remains possible: a snapshot of X that takes more than 0.8 s to read
//!   the dirty set may still include Y. The contract is the same either
//!   way.
//! * `status`, `describe`: B runs `jj status`, or `jj describe -m`, right
//!   after its writes, instead of a fetch: the writes are merged first, then
//!   the command runs.
//!
//! After B's command, which must succeed, B's mount and the backend's `@`
//! hold the merge: Y with B's bytes, and X as a conflict between A's and
//! B's bytes: both lines between conflict markers in the mount, and in jj a
//! commit with a conflict, at X only, whose materialized X holds both. So
//! nothing is lost.
//!
//! The contract is to resolve the divergence as a conflict, falling back
//! to divergent commits only when the base has no single visible
//! successor, which this flow does not make. If that fallback shows
//! (`default@` names two commits, or the commit has no conflict), check
//! A's and B's X in the two commits instead of one conflict.
//!
//! Any failure fails the test. The server variants are known red for
//! their backend only.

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
use jj_acceptance::launch::HeadPoll;
use jj_acceptance::process::CmdOutput;
use jj_acceptance::process::poll_until;
use jj_acceptance::red::measure;
use jj_acceptance::run_test;
use jj_acceptance::stack::SERVER_RED_EXPECTED;
use jj_acceptance::stack::SERVER_RED_REASON;
use jj_acceptance::stack::SNAPSHOT_INTERVAL;
use jj_acceptance::stack::WORKSPACE_NAME;

const TEST: &str = "diverged_mount";
/// The file both mounts edit, and the one only B edits.
const X: &str = fixture::paths::LIB;
const Y: &str = fixture::paths::README;
/// The bytes of X: each side's line is distinctive, so that it shows in a
/// conflict whatever the marker style.
const A_LINE: &str = "    4600 // written in A";
const B_LINE: &str = "    4700 // written in B";
const Y_BYTES: &str = "README written in B\n";
const DESCRIPTION: &str = "described in B";
/// For a snapshot to land: two throttle intervals and margin.
const SNAPSHOT_WAIT: Duration = Duration::from_secs(10);

/// In `fetch_unsnapshotted`, the quiet time before B's writes, and the
/// pause between its write to X and to Y.
const QUIET_WINDOW: Duration = SNAPSHOT_INTERVAL.saturating_add(Duration::from_secs(3));
const X_TO_Y: Duration = Duration::from_millis(800);
/// Beyond a default head poll interval, for a B that follows by itself to
/// have followed; see [`follow_wait`]. jj-daemon's head watcher sleeps the
/// interval after each poll returns, so its period is the interval plus
/// the poll's own time, and following then takes about 0.2 s locally.
const FOLLOW_MARGIN: Duration = Duration::from_secs(1);
/// In `fetch_unsnapshotted`, the most time from the start of X's write to
/// the fetch's start, and to its return, so that the fetch runs before
/// Y's snapshot can start.
const X_TO_FETCH: Duration = SNAPSHOT_INTERVAL.saturating_sub(Duration::from_millis(500));
const X_TO_FETCH_DONE: Duration = SNAPSHOT_INTERVAL;

/// What B runs after its writes.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Then {
    /// Waits for B's snapshot, then fetches.
    Fetch,
    /// Fetches at once.
    FetchAtOnce,
    Status,
    Describe,
}

fn variant(name: &str, backend: Backend, then: Then) {
    let test = format!("{TEST}::{name}");
    let needs = backend.needs();
    run_test(&test, backend.name(), needs, || match backend {
        Backend::Local => body(backend, then),
        Backend::Server => expect_red(SERVER_RED_REASON, SERVER_RED_EXPECTED, || {
            body(backend, then);
        }),
    });
}

#[test]
fn fetch_local() {
    variant("fetch", Backend::Local, Then::Fetch);
}

#[test]
fn fetch_server() {
    variant("fetch", Backend::Server, Then::Fetch);
}

#[test]
fn fetch_unsnapshotted_local() {
    variant("fetch_unsnapshotted", Backend::Local, Then::FetchAtOnce);
}

#[test]
fn fetch_unsnapshotted_server() {
    variant("fetch_unsnapshotted", Backend::Server, Then::FetchAtOnce);
}

#[test]
fn status_local() {
    variant("status", Backend::Local, Then::Status);
}

#[test]
fn status_server() {
    variant("status", Backend::Server, Then::Status);
}

#[test]
fn describe_local() {
    variant("describe", Backend::Local, Then::Describe);
}

#[test]
fn describe_server() {
    variant("describe", Backend::Server, Then::Describe);
}

/// X with `line` in place of the fixture's answer.
fn x_bytes(line: &str) -> String {
    format!("pub fn answer() -> u32 {{\n{line}\n}}\n")
}

/// Runs the fork's `jj args` in `mount`.
fn jj_in(stack: &Stack, mount: &Path, args: &[&str]) -> CmdOutput {
    launch::jj(&stack.ctx, mount, args, launch::COMMAND_TIMEOUT).no_timeout()
}

/// How long after A's snapshot lands a test waits before
/// [`check_b_is_older`]: jj-daemon's default head poll interval on
/// `backend` and [`FOLLOW_MARGIN`]. B runs with `--head-poll-interval 0`;
/// if it followed by itself anyway, it would have followed by then, and
/// the check would catch it instead of racing B's first poll.
pub(crate) fn follow_wait(backend: Backend) -> Duration {
    backend.head_poll_interval() + FOLLOW_MARGIN
}

/// The operation B's working copy records, which [`check_b_is_older`]
/// later compares against. Call it before A's edit. Panics, as a harness
/// error, if B records none.
pub(crate) fn b_operation(stack: &Stack) -> String {
    stack.second_vfs_state().operation_id.expect(
        "B's working copy records no operation_id in vfs_state.toml; the scenario needs B's \
         operation before A's edit",
    )
}

/// Panics, as a harness error, unless B, the second mount at `b`, is still
/// on the older `@` it was on before A's edit (call it [`follow_wait`] or
/// more after A's snapshot lands): B serves the fixture's
/// `src/lib.rs` (the file A edits), and B's working copy still records
/// `b_before`, the operation [`b_operation`] returned before A's edit.
/// Tests whose scenario needs B on an older `@` call it right before B's
/// writes.
pub(crate) fn check_b_is_older(stack: &Stack, b: &Path, b_before: &str) {
    let path = fixture::paths::LIB;
    let bytes = stack.sh_in(b, &format!("cat {path}"));
    let served = Instant::now();
    assert_eq!(
        fixture::sha256_hex(bytes.as_bytes()),
        fixture::manifest()[path].sha256,
        "B already follows A; the scenario needs an older @ ({path} in B:\n{bytes})"
    );
    let recorded = stack.second_vfs_state().operation_id;
    assert_eq!(
        recorded.as_deref(),
        Some(b_before),
        "B's working copy no longer records the operation it recorded before A's edit; the \
         scenario needs B on that older @ (B served the fixture's {path} {:?} before this read)",
        served.elapsed()
    );
}

/// The character of a conflict-marker line: 7 or more of one of jj's
/// marker characters at its start. jj may append a label after the run.
fn marker(line: &str) -> Option<char> {
    let first = line.chars().next()?;
    ("<>%+=-|\\".contains(first) && line.chars().take(7).filter(|&c| c == first).count() == 7)
        .then_some(first)
}

/// What a section of a conflict holds, by the marker line that opens it.
#[derive(Clone, Copy)]
enum Section {
    /// A side as plain text: after `<<<<<<<` and `=======` (git style),
    /// and `+++++++` (diff and snapshot styles).
    Side,
    /// A diff from the base to a side (`%%%%%%%`): its `+` and context
    /// lines are the side's.
    Diff,
    /// A base (`-------`, `|||||||`): no side's.
    Base,
}

impl Section {
    fn of(marker: char) -> Self {
        match marker {
            '<' | '=' | '+' => Self::Side,
            '%' => Self::Diff,
            _ => Self::Base,
        }
    }

    /// Whether `line`, in this section, is a side's `want`.
    fn holds(self, line: &str, want: &str) -> bool {
        match self {
            Self::Side => line == want,
            Self::Diff => line.strip_prefix(['+', ' ']) == Some(want),
            Self::Base => false,
        }
    }
}

/// Whether X's text holds a conflict between A's and B's lines: in one
/// conflict, from an opening `<<<<<<<` line to its closing `>>>>>>>`
/// line, A's line and B's line are on different sides. A `\\\\\\\`
/// line continues the header of a `%%%%%%%` diff.
fn is_conflict(text: &str) -> bool {
    // The open conflict's current section, its index, and the sections
    // that hold A's and B's lines.
    let mut open: Option<(Section, usize, Option<usize>, Option<usize>)> = None;
    for line in text.lines() {
        let marker = marker(line);
        if marker == Some('<') {
            open = Some((Section::Side, 0, None, None));
            continue;
        }
        let Some((section, index, a, b)) = &mut open else {
            continue;
        };
        match marker {
            Some('>') => {
                if let (Some(a), Some(b)) = (*a, *b)
                    && a != b
                {
                    return true;
                }
                open = None;
            }
            Some('\\') => {}
            Some(marker) => {
                *section = Section::of(marker);
                *index += 1;
            }
            None => {
                if section.holds(line, A_LINE) {
                    *a = Some(*index);
                }
                if section.holds(line, B_LINE) {
                    *b = Some(*index);
                }
            }
        }
    }
    false
}

fn body(backend: Backend, then: Then) {
    let mut stack = Stack::start(backend);
    // B must stay on the older @ until a command in B moves it.
    stack.start_second_with(HeadPoll::Off);
    let b = stack.second_mount().to_owned();
    let a_bytes = x_bytes(A_LINE);
    let b_bytes = x_bytes(B_LINE);

    // A edits X; its snapshot lands.
    let b_before = b_operation(&stack);
    stack.sh_ok(&format!("printf '%s' '{a_bytes}' > {X}"));
    let mut after_a = String::new();
    let landed = poll_until(SNAPSHOT_WAIT, || {
        after_a = stack.head_operation();
        let commit = stack.working_copy_commit(&after_a);
        stack
            .try_file_at(&commit, X, launch::COMMAND_TIMEOUT)
            .is_ok_and(|bytes| bytes == a_bytes.as_bytes())
    });
    check!(
        landed,
        "A's edit of {X} is not in the backend within {SNAPSHOT_WAIT:?}"
    );

    // B writes X and Y, right after checking that it is on the fixture
    // still. No jj command runs in B between A's edit and these writes.
    let mut x_written = None;
    if then == Then::FetchAtOnce {
        // The quiet window (5 s) also covers follow_wait on the local
        // backend (2 s); on the server backend follow_wait is longer.
        std::thread::sleep(QUIET_WINDOW.max(follow_wait(backend)));
        check_b_is_older(&stack, &b, &b_before);
        x_written = Some(Instant::now());
        stack.sh_in(&b, &format!("printf '%s' '{b_bytes}' > {X}"));
        std::thread::sleep(X_TO_Y);
        stack.sh_in(&b, &format!("printf '%s' '{Y_BYTES}' > {Y}"));
    } else {
        std::thread::sleep(follow_wait(backend));
        check_b_is_older(&stack, &b, &b_before);
        stack.sh_in(
            &b,
            &format!("printf '%s' '{b_bytes}' > {X} && printf '%s' '{Y_BYTES}' > {Y}"),
        );
    }

    if then == Then::Fetch {
        // B's own snapshot must land, merged onto A's.
        let landed = poll_until(SNAPSHOT_WAIT, || {
            let commit = stack.working_copy_commit(&stack.head_operation());
            stack
                .try_file_at(&commit, Y, launch::COMMAND_TIMEOUT)
                .is_ok_and(|bytes| bytes == Y_BYTES.as_bytes())
        });
        check!(
            landed,
            "B's snapshot (with {Y}) is not in the backend within {SNAPSHOT_WAIT:?}; the head {} \
             A's edit; the end of jj-daemon B's log:\n{}",
            if stack.head_operation() == after_a {
                "is still"
            } else {
                "has moved past"
            },
            launch::log_tail(&stack.ctx, "jj-daemon-b.log", 20)
        );
    }

    let args: &[&str] = match then {
        Then::Fetch | Then::FetchAtOnce => &["workspace", "fetch"],
        Then::Status => &["status"],
        Then::Describe => &["describe", "-m", DESCRIPTION],
    };
    let started = x_written.map(|x_written| x_written.elapsed());
    if let Some(started) = started {
        assert!(
            started < X_TO_FETCH,
            "too slow: the fetch starts {started:?} after X's write began, not within \
             {X_TO_FETCH:?}, so Y's snapshot may come first"
        );
    }
    let output = jj_in(&stack, &b, args);
    let shown = args.join(" ");
    // Checked before the outcome, so that a late fetch, failed or not, is
    // a harness error.
    if let (Some(x_written), Some(started)) = (x_written, started) {
        let returned = x_written.elapsed();
        measure("the fetch started after X's write", started, X_TO_FETCH);
        measure(
            "the fetch returned after X's write",
            returned,
            X_TO_FETCH_DONE,
        );
        assert!(
            returned < X_TO_FETCH_DONE,
            "too slow: from X's write, the fetch started after {started:?} and returned after \
             {returned:?}, not within {X_TO_FETCH_DONE:?}, so Y's snapshot may have come first"
        );
    }
    check!(
        output.success(),
        "`jj {shown}` in B, over writes on an older @: {}",
        output.describe()
    );

    // B's mount holds the merge.
    check_eq!(
        stack.sh_in(&b, &format!("cat {Y}")),
        Y_BYTES,
        "{Y} in B after `jj {shown}`"
    );
    let x_in_b = stack.sh_in(&b, &format!("cat {X}"));
    check!(
        is_conflict(&x_in_b),
        "{X} in B after `jj {shown}` must be a conflict between A's and B's bytes (markers around \
         {A_LINE:?} and {B_LINE:?}):\n{x_in_b}"
    );

    // So does the backend's @, within a bound.
    let workspace = format!("{WORKSPACE_NAME}@");
    let mut commit = String::new();
    let mut x_in_jj = String::new();
    let landed = poll_until(SNAPSHOT_WAIT, || {
        commit = stack.working_copy_commit(&stack.head_operation());
        x_in_jj = stack
            .try_file_at(&commit, X, launch::COMMAND_TIMEOUT)
            .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
            .unwrap_or_default();
        stack
            .try_file_at(&commit, Y, launch::COMMAND_TIMEOUT)
            .is_ok_and(|bytes| bytes == Y_BYTES.as_bytes())
            && is_conflict(&x_in_jj)
    });
    check!(
        landed,
        "the backend's {workspace} must hold {Y} with B's bytes and {X} as a conflict between A's \
         and B's bytes within {SNAPSHOT_WAIT:?}; its commit {commit} has {X}:\n{x_in_jj}\nand \
         changes:\n{}",
        stack.changes_in(&commit)
    );
    check_eq!(
        stack.log_template(&commit, "conflict"),
        vec!["true".to_owned()],
        "whether the backend's working-copy commit {commit} has a conflict"
    );
    check_eq!(
        stack.conflicted_paths(&commit),
        vec![X.to_owned()],
        "the conflicted paths of the backend's working-copy commit {commit}"
    );
    if then == Then::Describe {
        check_eq!(
            stack.log_template(&commit, "description.first_line()"),
            vec![DESCRIPTION.to_owned()],
            "the description of the backend's working-copy commit after jj describe in B"
        );
    }
}

/// jj's conflicts at the pin, in its three marker styles, the one
/// jj-daemon materializes in these tests at the pin (diff style, with its
/// own labels), and texts that are not a conflict between A's and B's
/// lines.
#[test]
fn is_conflict_checks_markers_and_sides() {
    let diff_style = format!(
        "pub fn answer() -> u32 {{\n<<<<<<< conflict 1 of 1\n%%%%%%% diff from: zuuzomzt 6ce0d3e0 \
         \"base\"\n\\\\\\\\\\\\\\        to: vnlyqrlw 5dee5f4c \"a\"\n-    42\n+{A_LINE}\n+++++++ \
         kpwpnykr a8c725f5 \"b\"\n{B_LINE}\n>>>>>>> conflict 1 of 1 ends\n}}\n"
    );
    assert!(is_conflict(&diff_style), "{diff_style}");
    let snapshot_style = format!(
        "pub fn answer() -> u32 {{\n<<<<<<< conflict 1 of 1\n+++++++ torqxlvl b7dccd99 \
         \"a\"\n{A_LINE}\n------- xrtluukt 9ac535e7 \"base\"\n    42\n+++++++ zpnmrmwp c4f70c06 \
         \"b\"\n{B_LINE}\n>>>>>>> conflict 1 of 1 ends\n}}\n"
    );
    assert!(is_conflict(&snapshot_style), "{snapshot_style}");
    let git_style = format!(
        "pub fn answer() -> u32 {{\n<<<<<<< torqxlvl b7dccd99 \"a\"\n{A_LINE}\n||||||| xrtluukt \
         9ac535e7 \"base\"\n    42\n=======\n{B_LINE}\n>>>>>>> zpnmrmwp c4f70c06 \"b\"\n}}\n"
    );
    assert!(is_conflict(&git_style), "{git_style}");
    let from_jj_daemon = format!(
        "pub fn answer() -> u32 {{\n<<<<<<< conflict 1 of 1\n%%%%%%% diff from: ynokywno 19633aed \
         (the mount's base)\n\\\\\\\\\\\\\\        to: ynokywno f8649ce7\n-    \
         42\n+{A_LINE}\n+++++++ the mount's writes\n{B_LINE}\n>>>>>>> conflict 1 of 1 ends\n}}\n"
    );
    assert!(is_conflict(&from_jj_daemon), "{from_jj_daemon}");

    let removed_in_diff = format!(
        "<<<<<<< conflict 1 of 1\n%%%%%%% diff from: base\n\\\\\\\\\\\\\\        to: \
         b\n-{A_LINE}\n+    42\n+++++++ a\n{B_LINE}\n>>>>>>> conflict 1 of 1 ends\n"
    );
    assert!(!is_conflict(&removed_in_diff), "{removed_in_diff}");
    let in_base = format!(
        "<<<<<<< conflict 1 of 1\n+++++++ a\n    42\n------- base\n{A_LINE}\n+++++++ \
         b\n{B_LINE}\n>>>>>>> conflict 1 of 1 ends\n"
    );
    assert!(!is_conflict(&in_base), "{in_base}");
    let unterminated =
        format!("<<<<<<< conflict 1 of 1\n+++++++ a\n{A_LINE}\n+++++++ b\n{B_LINE}\n");
    assert!(!is_conflict(&unterminated), "{unterminated}");
    let same_side = format!(
        "<<<<<<< conflict 1 of 1\n+++++++ a\n{A_LINE}\n{B_LINE}\n>>>>>>> conflict 1 of 1 ends\n"
    );
    assert!(!is_conflict(&same_side), "{same_side}");
    let not_at_start =
        format!("x <<<<<<< conflict\n{A_LINE}\nx +++++++ b\n{B_LINE}\nx >>>>>>> conflict ends\n");
    assert!(!is_conflict(&not_at_start), "{not_at_start}");
}
