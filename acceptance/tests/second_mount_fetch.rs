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

//! A second mount picks up another mount's change with `jj workspace
//! fetch`. Two jj-daemons, A and B, each with its own state, socket,
//! registry, jjfsd and mount, serve the same workspace, as two machines do
//! (see `Stack::start_second`). B first must serve the fixture. B's
//! jj-daemon runs with `--head-poll-interval 0`, so that only the fetch
//! moves B (`head_watcher` tests B following A without a command).
//!
//! B reads `src/lib.rs` and lists `src/`. A edits `src/lib.rs` and creates
//! a file there. Once A's snapshot is in the backend, B still serves the
//! old bytes, and a stat of the new file in B fails with ENOENT (so it is
//! the fetch that changes B). `jj workspace fetch` in B, run at once, makes
//! B serve A's bytes and the new file, and writes no operation. A second
//! fetch prints "Nothing changed." and changes nothing.
//!
//! Kernel caches: jjfsd gives negative entries a 1 s timeout and does not
//! let the kernel cache directory listings, so `ls` always asks jjfsd. B's
//! negative entry for the new file is created by the stat right before the
//! fetch, its first lookup of that name. A stale negative entry is
//! exercised only if the stat right after the fetch comes within 1 s of
//! it; the test prints the time from the start of the first stat to the
//! end of the second on stderr, with a note when it is 1 s or more. The
//! file contents B read before are cached by the kernel, so `cat` after
//! the fetch checks that the fetch invalidated them.
//!
//! A fetch while B holds a write that no snapshot has seen refuses and
//! keeps the write. jj-daemon refuses it only when the fetch must change
//! B's files, so A edits again first. B's own snapshot of that write fails
//! meanwhile: the latest head's `@` has another tree than B serves (the
//! known gap in jj-daemon's README).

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
use jj_acceptance::red::loud;
use jj_acceptance::run_test;
use jj_acceptance::stack::SERVER_RED_EXPECTED;
use jj_acceptance::stack::SERVER_RED_REASON;

use crate::read_through_mount::check_mount_matches_manifest;

const TEST: &str = "second_mount_fetch";
/// The file A edits, and the one it creates in the same directory.
const EDITED: &str = fixture::paths::LIB;
const CREATED: &str = "src/from-a.rs";
const A_BYTES: &str = "pub fn answer() -> u32 {\n    46\n}\n";
const CREATED_BYTES: &str = "pub fn from_a() {}\n";
const A_BYTES_AGAIN: &str = "pub fn answer() -> u32 {\n    47\n}\n";
/// The file B writes before its refused fetch.
const B_WRITE: &str = "src/from-b.txt";
const B_BYTES: &str = "written in B\n";
/// jj-daemon snapshots a dirty mount within 2 s; the rest is margin.
const SNAPSHOT_WAIT: Duration = Duration::from_secs(10);
/// jjfsd's timeout of negative entries in the kernel.
const NEGATIVE_TTL: Duration = Duration::from_secs(1);
/// What `jj workspace fetch` prints when the workspace is up to date.
const NOTHING_CHANGED: &str = "Nothing changed.";
/// The start of jj-daemon's refusal of a fetch over unsnapshotted writes
/// (`VFS_UNSNAPSHOTTED_CHANGES`).
const REFUSED: &str = "The mount has writes that no snapshot has seen";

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

/// `stat` of `CREATED` in `mount`: its size, or stat's error.
fn stat_created(stack: &Stack, mount: &Path) -> String {
    stack.sh_in(mount, &format!("stat -c %s {CREATED} 2>&1 || true"))
}

fn fetch(stack: &Stack, mount: &Path) -> CmdOutput {
    launch::jj(
        &stack.ctx,
        mount,
        ["workspace", "fetch"],
        launch::COMMAND_TIMEOUT,
    )
    .no_timeout()
}

/// Waits until the backend's working-copy commit at the head has `path`
/// with `bytes`, and `CREATED` with `CREATED_BYTES`. Returns the head.
fn wait_for_snapshot(stack: &Stack, path: &str, bytes: &str) -> String {
    let mut head = String::new();
    let mut last = String::new();
    let landed = poll_until(SNAPSHOT_WAIT, || {
        head = stack.head_operation();
        let commit = stack.working_copy_commit(&head);
        last = stack.changes_in(&commit);
        // `file_at` needs both files to exist in the commit.
        last == format!("A {CREATED}\nM {path}\n")
            && stack.file_at(&commit, path) == bytes.as_bytes()
            && stack.file_at(&commit, CREATED) == CREATED_BYTES.as_bytes()
    });
    check!(
        landed,
        "A's snapshot with {path} = {bytes:?} and {CREATED} is not in the backend within \
         {SNAPSHOT_WAIT:?}; the working-copy commit at {head} changes:\n{last}"
    );
    head
}

fn body(backend: Backend) {
    let mut stack = Stack::start(backend);
    // B must stay on the older @ until a command in B moves it.
    stack.start_second_with(HeadPoll::Off);
    let b = stack.second_mount().to_owned();
    let created_name = Path::new(CREATED).file_name().unwrap().to_str().unwrap();

    // B's working copy starts from a copied state (see
    // `Stack::start_second`): it must serve the fixture.
    check_mount_matches_manifest(&stack, &b);

    // B warms its caches: the file and the directory.
    let fixture_bytes = stack.sh_in(&b, &format!("cat {EDITED}"));
    let listing = stack.sh_in(&b, "ls src");
    check!(
        !listing.lines().any(|name| name == created_name),
        "B lists {CREATED} before A created it:\n{listing}"
    );

    // A edits one file and creates another; its snapshot lands.
    stack.sh_ok(&format!(
        "printf '%s' '{A_BYTES}' > {EDITED} && printf '%s' '{CREATED_BYTES}' > {CREATED}"
    ));
    let head = wait_for_snapshot(&stack, EDITED, A_BYTES);

    // Before the fetch B still serves the fixture; the stat of the new file
    // is B's first lookup of it and the last command before the fetch.
    check_eq!(
        stack.sh_in(&b, &format!("cat {EDITED}")),
        fixture_bytes,
        "{EDITED} in B before the fetch"
    );
    let before_stat = Instant::now();
    let missing = stat_created(&stack, &b);
    check!(
        missing.contains("No such file or directory"),
        "stat {CREATED} in B before the fetch must fail with ENOENT: {missing}"
    );

    // B fetches at once and serves A's change; the stat of the new file is
    // the first command after the fetch.
    let output = fetch(&stack, &b);
    let found = stat_created(&stack, &b);
    let between = before_stat.elapsed();
    check!(
        output.success(),
        "jj workspace fetch in B: {}",
        output.describe()
    );
    check!(
        !(output.stdout_str() + &output.stderr_str()).contains(NOTHING_CHANGED),
        "the first fetch in B must change B, not print {NOTHING_CHANGED:?}: {}",
        output.describe()
    );
    check_eq!(
        found,
        format!("{}\n", CREATED_BYTES.len()),
        "stat {CREATED} in B, the first command after the fetch"
    );
    if between >= NEGATIVE_TTL {
        loud(&format!(
            "NOTE {TEST}: {between:?} from the stat before the fetch to the end of the one after \
             it, not under jjfsd's negative-entry timeout of {NEGATIVE_TTL:?}: a stale negative \
             entry was not exercised"
        ));
    } else {
        loud(&format!(
            "{TEST}: {between:?} from the stat before the fetch to the end of the one after it"
        ));
    }
    check_eq!(
        stack.sh_in(&b, &format!("cat {EDITED}")),
        A_BYTES,
        "{EDITED} in B after the fetch"
    );
    let listing = stack.sh_in(&b, "ls src");
    check!(
        listing.lines().any(|name| name == created_name),
        "B does not list {CREATED} after the fetch:\n{listing}"
    );
    check_eq!(
        stack.sh_in(&b, &format!("cat {CREATED}")),
        CREATED_BYTES,
        "{CREATED} in B after the fetch"
    );
    check_eq!(
        stack.head_operation(),
        head,
        "the fetch must write no operation"
    );

    // A second fetch has nothing to do.
    let output = fetch(&stack, &b);
    check!(
        output.success() && (output.stdout_str() + &output.stderr_str()).contains(NOTHING_CHANGED),
        "a second fetch in B must print {NOTHING_CHANGED:?}: {}",
        output.describe()
    );
    check_eq!(
        stack.sh_in(&b, &format!("cat {EDITED} {CREATED}")),
        format!("{A_BYTES}{CREATED_BYTES}"),
        "B's files after the second fetch"
    );
    check_eq!(
        stack.head_operation(),
        head,
        "the second fetch must change nothing in the backend"
    );

    // A edits again; B writes, and fetches at once.
    stack.sh_ok(&format!("printf '%s' '{A_BYTES_AGAIN}' > {EDITED}"));
    let head = wait_for_snapshot(&stack, EDITED, A_BYTES_AGAIN);
    stack.sh_in(&b, &format!("printf '%s' '{B_BYTES}' > {B_WRITE}"));
    let output = fetch(&stack, &b);
    check!(
        !output.success() && output.stderr_str().contains(REFUSED),
        "a fetch in B over a write no snapshot has seen must refuse with {REFUSED:?}: {}",
        output.describe()
    );
    check_eq!(
        stack.sh_in(&b, &format!("cat {B_WRITE} {EDITED}")),
        format!("{B_BYTES}{A_BYTES}"),
        "B must keep its write and its files after the refused fetch"
    );
    check_eq!(
        stack.head_operation(),
        head,
        "the refused fetch must change nothing in the backend"
    );
}
