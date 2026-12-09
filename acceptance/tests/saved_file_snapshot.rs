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

//! A saved file reaches the backend as a snapshot: after one save of a
//! tracked file in the mount, within 3 s (jj-daemon snapshots on a dirty
//! report at most every 2 s), the backend's head is one new operation on top
//! of the previous head, whose working-copy commit differs from the previous
//! one only in that file, with the saved bytes; and no second operation
//! follows for the same save. The new head counts only if a head read that
//! returned within the 3 s found it; each read gets only the time left.

use std::time::Duration;
use std::time::Instant;

use jj_acceptance::Backend;
use jj_acceptance::Stack;
use jj_acceptance::check;
use jj_acceptance::check_eq;
use jj_acceptance::fixture;
use jj_acceptance::red::measure;
use jj_acceptance::run_test;

const TEST: &str = "saved_file_snapshot";
const SAVED: &str = "pub fn answer() -> u32 {\n    43\n}\n";
/// The snapshot throttle is 2 s; 3 s leaves 1 s for the snapshot itself.
const SNAPSHOT_WINDOW: Duration = Duration::from_secs(3);
/// After the snapshot: long enough for a second, throttled snapshot to
/// show.
const QUIET_WINDOW: Duration = Duration::from_millis(2500);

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

fn body(backend: Backend) {
    let stack = Stack::start(backend);
    let path = fixture::paths::LIB;
    let before_op = stack.head_operation();
    let before_commit = stack.working_copy_commit(&before_op);

    stack.sh_ok(&format!("printf '%s' '{SAVED}' > {path}"));
    let saved_at = Instant::now();

    // Each head read gets only the time left in the window, and a read
    // that returns after the window counts for nothing, even if it finds
    // the new head: the snapshot must be observed by the deadline.
    let deadline = saved_at + SNAPSHOT_WINDOW;
    let mut head = before_op.clone();
    let mut landed_after = None;
    // Why no read in the window found the new head, for the RED.
    let mut missed = format!("every read found the head {before_op}");
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            break;
        }
        let read = stack.try_head_operation(left);
        let returned = saved_at.elapsed();
        if returned >= SNAPSHOT_WINDOW {
            missed = match read {
                Ok(read) if read != before_op => format!(
                    "the last read found the new head {read}, but returned {returned:?} after the \
                     save"
                ),
                Ok(_) => format!(
                    "the last read, which returned {returned:?} after the save, found the head \
                     {before_op}"
                ),
                Err(err) if err.contains("killed after its timeout") => format!(
                    "the last read was killed at the deadline, {returned:?} after the save; the \
                     ones before found the head {before_op}"
                ),
                Err(err) => format!(
                    "the last read failed, {returned:?} after the save: {err}; the ones before \
                     found the head {before_op}"
                ),
            };
            break;
        }
        // A read is killed only at `left`, at the deadline or later, so an
        // error returned inside the window is the observer's own failure: a
        // harness error.
        let read = read.unwrap_or_else(|err| panic!("{err}"));
        if read != before_op {
            head = read;
            landed_after = Some(returned);
            break;
        }
        std::thread::sleep(Duration::from_millis(50).min(left));
    }
    if let Some(landed_after) = landed_after {
        measure(
            "the snapshot landed after the save",
            landed_after,
            SNAPSHOT_WINDOW,
        );
    }
    check!(
        landed_after.is_some(),
        "no head read that returned within {SNAPSHOT_WINDOW:?} of saving {path} found a new \
         operation: {missed}"
    );
    check_eq!(
        stack.operation_parents(&head),
        vec![before_op.clone()],
        "the save must be one operation on top of the previous head"
    );
    if backend == Backend::Server {
        // The snapshot moves `@`, so jj-server's workspace record follows.
        check_eq!(
            stack.workspace_record_operation(),
            head,
            "jj-server's workspace record of the mounted workspace after the save"
        );
    }
    let commit = stack.working_copy_commit(&head);
    check!(
        commit != before_commit,
        "the new operation {head} keeps the working-copy commit {commit}"
    );
    check_eq!(
        stack.diff_summary(&before_commit, &commit),
        format!("M {path}\n"),
        "the snapshot's tree must differ from the previous one in {path} only"
    );
    check_eq!(
        String::from_utf8_lossy(&stack.file_at(&commit, path)),
        SAVED,
        "{path} in the snapshot"
    );

    std::thread::sleep(QUIET_WINDOW);
    check_eq!(
        stack.head_operation(),
        head,
        "one save must make one operation; another followed within {QUIET_WINDOW:?}"
    );
}
