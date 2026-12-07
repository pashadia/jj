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

//! `jj status` in the mount shows edits made in the mount: edit one file,
//! create one, delete one, and at once (before the 2 s snapshot throttle)
//! run `jj status` there. It lists exactly the three changes, and its output
//! equals the fork's `jj status` in a plain local checkout (not a jj-daemon
//! workspace) of the same fixture with the same edits, after normalizing
//! ids. Afterwards the backend's working-copy commit holds the three
//! changes.
//!
//! Normalized, and nothing else: on the lines `Working copy  (@) :` and
//! `Parent commit (@-):`, the change id and the commit id that follow the
//! colon (the two repositories were made separately, so their ids differ).
//! `jj status` prints no timestamps or operation ids.

use std::time::Duration;

use jj_acceptance::Backend;
use jj_acceptance::Stack;
use jj_acceptance::check;
use jj_acceptance::check_eq;
use jj_acceptance::expect_red;
use jj_acceptance::launch;
use jj_acceptance::run_test;
use jj_acceptance::stack::SERVER_RED_EXPECTED;
use jj_acceptance::stack::SERVER_RED_REASON;
use jj_acceptance::stack::create_fixture_repo;
use jj_acceptance::status::changes;
use jj_acceptance::status::normalize;

const TEST: &str = "status_in_mount";
/// One edit, one new file, one deletion.
const EDITS: &str = "printf 'pub fn answer() -> u32 {\\n    44\\n}\\n' > src/lib.rs && printf \
                     'new\\n' > new-file.txt && rm docs/guide.md";
const EXPECTED_CHANGES: [&str; 3] = ["A new-file.txt", "D docs/guide.md", "M src/lib.rs"];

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
    let ctx = &stack.ctx;

    // The plain checkout first: making it takes seconds, and the edits in
    // the mount must be followed by `jj status` at once.
    let plain = ctx.root.join("plain");
    create_fixture_repo(ctx, &plain, false);
    let edits = launch::bash(ctx, &plain, EDITS, Duration::from_secs(30));
    assert!(edits.success(), "{}", edits.describe());
    let expected = launch::jj(ctx, &plain, ["status"], launch::COMMAND_TIMEOUT);
    assert!(expected.success(), "{}", expected.describe());

    stack.sh_ok(EDITS);
    let status = stack.jj(&["status"]).no_timeout();
    check!(
        status.success(),
        "jj status in the mount: {}",
        status.describe()
    );

    check_eq!(
        changes(&status.stdout_str()),
        EXPECTED_CHANGES.to_vec(),
        "jj status in the mount must list exactly the three changes:\n{}",
        status.stdout_str()
    );
    check_eq!(
        normalize(&status.stdout_str()),
        normalize(&expected.stdout_str()),
        "jj status stdout in the mount must equal a plain checkout's"
    );
    check_eq!(
        normalize(&status.stderr_str()),
        normalize(&expected.stderr_str()),
        "jj status stderr in the mount must equal a plain checkout's"
    );

    // `jj status` snapshots before it reports: the backend has the changes
    // as soon as it returns.
    let head = stack.head_operation();
    let commit = stack.working_copy_commit(&head);
    let summary = stack.changes_in(&commit);
    let mut recorded: Vec<&str> = summary.lines().collect();
    recorded.sort_unstable();
    check_eq!(
        recorded,
        EXPECTED_CHANGES.to_vec(),
        "the backend's working-copy commit {commit} right after jj status"
    );
}
