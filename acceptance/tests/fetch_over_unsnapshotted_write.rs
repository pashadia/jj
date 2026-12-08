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

//! A fetch right after a write on an older `@` loses nothing. Two
//! jj-daemons, A and B, serve the same workspace (see
//! `Stack::start_second`). A edits `src/lib.rs`, and its snapshot lands.
//! B, which has not fetched it, writes another file and runs `jj workspace
//! fetch` at once. B's jj-daemon runs with `--head-poll-interval 0`: one
//! that follows A by itself could move B before B's write, and the fetch
//! would then not run over that write. Before A's edit the test records the
//! operation B's working copy is on. After A's snapshot lands it waits a
//! default head poll interval and 1 s (`diverged_mount::follow_wait`),
//! so that a B that follows by itself (the flag dropped or broken) has
//! followed by then, and right before B's write it checks that B still
//! serves the fixture and records that operation
//! (`diverged_mount::check_b_is_older`), else it stops with a harness
//! error. jj-daemon's contract: the fetch never refuses; it snapshots B's
//! writes and merges them three ways into the working-copy commit. So the
//! fetch must succeed; B's mount must then serve its own write and A's
//! edit; and within a bound the backend's working-copy commit must hold
//! both.
//!
//! B's write may or may not be snapshotted when the fetch runs; either way
//! nothing may be lost. At the pin it is: B's throttle snapshots the write
//! before the fetch starts (the one operation after A's is that snapshot),
//! and the snapshot merges the write into A's `@`, so the fetch prints
//! "Nothing changed.". The fetch's output is therefore not checked for
//! "Nothing changed." (only that the fetch succeeds). The case that proves
//! a fetch over a write no snapshot has seen, with a timing bound, is
//! `diverged_mount::fetch_unsnapshotted`.
//!
//! Any failure, a fetch that succeeds but loses or misplaces B's write
//! included, fails the test. The server variant is known red for its
//! backend only.

use std::time::Duration;

use jj_acceptance::Backend;
use jj_acceptance::Stack;
use jj_acceptance::check;
use jj_acceptance::check_eq;
use jj_acceptance::expect_red;
use jj_acceptance::fixture;
use jj_acceptance::launch;
use jj_acceptance::launch::HeadPoll;
use jj_acceptance::process::poll_until;
use jj_acceptance::run_test;
use jj_acceptance::stack::SERVER_RED_EXPECTED;
use jj_acceptance::stack::SERVER_RED_REASON;

use crate::diverged_mount::b_operation;
use crate::diverged_mount::check_b_is_older;
use crate::diverged_mount::follow_wait;
use crate::read_through_mount::check_mount_matches_manifest;

const TEST: &str = "fetch_over_unsnapshotted_write";
/// The file A edits.
const EDITED: &str = fixture::paths::LIB;
const A_BYTES: &str = "pub fn answer() -> u32 {\n    46\n}\n";
/// The file B writes before it fetches.
const B_WRITE: &str = "src/from-b.txt";
const B_BYTES: &str = "written in B\n";
/// jj-daemon snapshots a dirty mount within 2 s; the rest is margin.
const SNAPSHOT_WAIT: Duration = Duration::from_secs(10);
/// Prefix of the checks from the fetch on.
const STEP: &str = "the fetch right after B's write on the older @";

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

/// Polls until the backend's working-copy commit at the head has every
/// `(path, bytes)` of `files`; red (prefixed `step`) if not within
/// [`SNAPSHOT_WAIT`].
fn wait_for_backend(stack: &Stack, step: &str, what: &str, files: &[(&str, &str)]) {
    let mut commit = String::new();
    let landed = poll_until(SNAPSHOT_WAIT, || {
        commit = stack.working_copy_commit(&stack.head_operation());
        files.iter().all(|(path, bytes)| {
            stack
                .try_file_at(&commit, path, launch::COMMAND_TIMEOUT)
                .is_ok_and(|seen| seen == bytes.as_bytes())
        })
    });
    check!(
        landed,
        "{step}{what} is not in the backend within {SNAPSHOT_WAIT:?}; the working-copy commit at \
         the head, {commit}, changes:\n{}",
        stack.changes_in(&commit)
    );
}

fn body(backend: Backend) {
    let mut stack = Stack::start(backend);
    // B must stay on the older @ until a command in B moves it.
    stack.start_second_with(HeadPoll::Off);
    let b = stack.second_mount().to_owned();
    check_mount_matches_manifest(&stack, &b);

    // A edits; its snapshot lands.
    let b_before = b_operation(&stack);
    stack.sh_ok(&format!("printf '%s' '{A_BYTES}' > {EDITED}"));
    wait_for_backend(&stack, "", "A's edit", &[(EDITED, A_BYTES)]);

    // B, still on the older @, writes another file and fetches at once.
    std::thread::sleep(follow_wait(backend));
    check_b_is_older(&stack, &b, &b_before);
    stack.sh_in(&b, &format!("printf '%s' '{B_BYTES}' > {B_WRITE}"));
    let output = launch::jj(
        &stack.ctx,
        &b,
        ["workspace", "fetch"],
        launch::COMMAND_TIMEOUT,
    )
    .no_timeout();
    check!(
        output.success(),
        "{STEP}: jj workspace fetch in B must succeed: {}",
        output.describe()
    );
    check_eq!(
        stack.sh_in(&b, &format!("cat {B_WRITE} {EDITED}")),
        format!("{B_BYTES}{A_BYTES}"),
        "{STEP}: B's write and A's edit in B after the fetch"
    );
    wait_for_backend(
        &stack,
        &format!("{STEP}: "),
        "A's edit and B's write together",
        &[(EDITED, A_BYTES), (B_WRITE, B_BYTES)],
    );
}
