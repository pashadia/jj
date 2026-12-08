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
//! follows for the same save.

use std::time::Duration;
use std::time::Instant;

use jj_acceptance::Backend;
use jj_acceptance::Stack;
use jj_acceptance::check;
use jj_acceptance::check_eq;
use jj_acceptance::expect_red;
use jj_acceptance::fixture;
use jj_acceptance::process::poll_until;
use jj_acceptance::red::measure;
use jj_acceptance::run_test;
use jj_acceptance::stack::SERVER_RED_EXPECTED;
use jj_acceptance::stack::SERVER_RED_REASON;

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
        expect_red(SERVER_RED_REASON, SERVER_RED_EXPECTED, || {
            body(Backend::Server);
        });
    });
}

fn body(backend: Backend) {
    let stack = Stack::start(backend);
    let path = fixture::paths::LIB;
    let before_op = stack.head_operation();
    let before_commit = stack.working_copy_commit(&before_op);

    stack.sh_ok(&format!("printf '%s' '{SAVED}' > {path}"));
    let saved_at = Instant::now();

    let mut head = before_op.clone();
    let landed = poll_until(SNAPSHOT_WINDOW, || {
        head = stack.head_operation();
        head != before_op
    });
    let landed_after = saved_at.elapsed();
    if landed {
        measure(
            "the snapshot landed after the save",
            landed_after,
            SNAPSHOT_WINDOW,
        );
    }
    check!(
        landed,
        "no new operation in the backend within {SNAPSHOT_WINDOW:?} of saving {path} (head stays \
         {before_op})"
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
