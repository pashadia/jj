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

//! Rapid saves are throttled. jj-daemon snapshots on jjfsd's dirty report
//! at once if the workspace's last snapshot started at least
//! [`SNAPSHOT_INTERVAL`] ago, and otherwise when that interval has passed;
//! reports meanwhile make one snapshot. So saves within less than the
//! interval make one or two snapshots.
//!
//! Part 1: first a quiet [`QUIET_WINDOW`] with no operation, so that the
//! last snapshot (the one of `jj status` while the stack starts) is more
//! than an interval old and the first save's report takes the immediate
//! path. Then five saves of `src/lib.rs` with different bytes, all within
//! 1 s. Once the fifth save's bytes are in the backend and a
//! [`QUIET_WINDOW`] has passed, the operations since the head before the
//! saves are counted exactly, by walking the head's parents back to it:
//! one or two, in one line of history, and the newest one's working-copy
//! commit holds the fifth save's bytes. If two, their start times (op
//! log) are at least [`MIN_SPACING`] apart. The count and the spacing are
//! printed.
//!
//! Part 2: the fifth bytes saved again: no new operation within a
//! [`QUIET_WINDOW`]. The save writes the same bytes over the file without
//! truncating it (`1<>`), so the file never holds anything else; a
//! truncating save could be snapshotted while empty. Neither jj-daemon nor
//! jjfsd logs a snapshot that makes no operation, so whether one ran after
//! that save is not visible from outside; the test checks only that no
//! operation follows.

use std::time::Duration;

use jj_acceptance::Backend;
use jj_acceptance::Stack;
use jj_acceptance::check;
use jj_acceptance::check_eq;
use jj_acceptance::expect_red;
use jj_acceptance::fixture;
use jj_acceptance::process::poll_until;
use jj_acceptance::red::loud;
use jj_acceptance::run_test;
use jj_acceptance::stack::SERVER_RED_EXPECTED;
use jj_acceptance::stack::SERVER_RED_REASON;
use jj_acceptance::stack::SNAPSHOT_INTERVAL;

const TEST: &str = "rapid_saves";
/// Long enough for a snapshot that the throttle delayed to start and land.
const QUIET_WINDOW: Duration = SNAPSHOT_INTERVAL.saturating_add(Duration::from_secs(3));
/// The least spacing of two snapshots' operations: half the interval. An
/// operation's start time is taken after its snapshot has loaded the repo,
/// not when the throttle starts the snapshot, so the gap between operation
/// starts differs from the throttle's gap by the difference of the two
/// loads. A 2 s throttle passes while the first load is less than 1 s
/// slower than the second; a throttle that snapshots 0.4 s apart fails
/// while the second load is less than 0.6 s slower than the first.
const MIN_SPACING: Duration = SNAPSHOT_INTERVAL.checked_div(2).unwrap();
/// For the fifth save to reach the backend: two throttle intervals and
/// margin.
const SNAPSHOT_WAIT: Duration = Duration::from_secs(10);
const PATH: &str = fixture::paths::LIB;
const SAVES: u32 = 5;
/// Between two saves; five saves take well under 1 s.
const SAVE_GAP: &str = "0.1";
/// The span the saves must fit in.
const SAVES_WITHIN: Duration = Duration::from_secs(1);
/// At most this many operations for saves within one throttle interval:
/// the first report's snapshot and one after the interval.
const MAX_OPERATIONS: usize = 2;

/// The bytes of save `i` (1-based).
fn save(i: u32) -> String {
    format!("pub fn answer() -> u32 {{\n    {}\n}}\n", 100 + i)
}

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

fn body(backend: Backend) {
    assert!(SAVES_WITHIN < SNAPSHOT_INTERVAL);
    let stack = Stack::start(backend);
    let start = stack.head_operation();
    let last_save = save(SAVES);

    // The last snapshot is more than an interval old: the first save's
    // report is snapshotted at once.
    std::thread::sleep(QUIET_WINDOW);
    check_eq!(
        stack.head_operation(),
        start,
        "no operation may follow the stack's start before the saves"
    );

    // Part 1: five saves within 1 s.
    let script = (1..=SAVES)
        .map(|i| format!("printf '%s' '{}' > {PATH}", save(i)))
        .collect::<Vec<_>>()
        .join(&format!(" && sleep {SAVE_GAP} && "));
    let output = stack.sh(&script, Duration::from_secs(30)).no_timeout();
    check!(output.success(), "the saves: {}", output.describe());
    assert!(
        output.elapsed < SAVES_WITHIN,
        "the {SAVES} saves took {:?}, not within {SAVES_WITHIN:?}: the machine is too slow for \
         this test",
        output.elapsed
    );
    loud(&format!("{TEST}: {SAVES} saves in {:?}", output.elapsed));

    let mut bytes = Vec::new();
    let landed = poll_until(SNAPSHOT_WAIT, || {
        bytes = stack.file_at(&stack.working_copy_commit(&stack.head_operation()), PATH);
        bytes == last_save.as_bytes()
    });
    check!(
        landed,
        "the fifth save's bytes are not in the backend within {SNAPSHOT_WAIT:?}; the latest \
         working-copy commit has {:?}",
        String::from_utf8_lossy(&bytes)
    );
    std::thread::sleep(QUIET_WINDOW);
    let head = stack.head_operation();
    let operations = stack.operations_since(&start, &head);
    let descriptions: Vec<String> = operations
        .iter()
        .map(|op| format!("{op}: {}", stack.operation_description(op).trim()))
        .collect();
    check!(
        (1..=MAX_OPERATIONS).contains(&operations.len()),
        "{SAVES} saves within {SAVES_WITHIN:?} made {} operations, expected 1 to {MAX_OPERATIONS} \
         (snapshots at least {SNAPSHOT_INTERVAL:?} apart), newest first:\n{}",
        operations.len(),
        descriptions.join("\n")
    );
    check_eq!(
        String::from_utf8_lossy(&stack.file_at(&stack.working_copy_commit(&head), PATH)),
        last_save,
        "{PATH} in the newest operation {head}'s working-copy commit"
    );
    let spacing = match operations.as_slice() {
        [newer, older] => {
            let spacing = Duration::from_secs_f64(
                (stack.operation_start_time(newer) - stack.operation_start_time(older)).max(0.0),
            );
            check!(
                spacing >= MIN_SPACING,
                "the two snapshots of the {SAVES} saves started {spacing:?} apart, expected at \
                 least {MIN_SPACING:?} (half the throttle interval of {SNAPSHOT_INTERVAL:?}):\n{}",
                descriptions.join("\n")
            );
            format!(", started {spacing:?} apart")
        }
        _ => String::new(),
    };
    loud(&format!(
        "{TEST}: {} operations for {SAVES} saves{spacing}:\n{}",
        operations.len(),
        descriptions.join("\n")
    ));

    // Part 2: the same bytes again, written over the file in place.
    stack.sh_ok(&format!("printf '%s' '{last_save}' 1<> {PATH}"));
    std::thread::sleep(QUIET_WINDOW);
    let after = stack.head_operation();
    check_eq!(
        stack.operations_since(&head, &after),
        Vec::<String>::new(),
        "saving {PATH} with the bytes it holds must make no operation within {QUIET_WINDOW:?}"
    );
}
