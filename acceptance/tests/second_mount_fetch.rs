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
//! the fetch that changes B). That check holds for the fetch-only design:
//! B learns of A's operations only when asked (no head polling here, and
//! jj-server pushes nothing). If server subscriptions come back, B may
//! follow A before the fetch, and the check must change with them. `jj
//! workspace fetch` in B, run at once, makes B serve A's bytes and the new
//! file, and writes no operation. A second fetch prints "Nothing changed."
//! and changes nothing.
//!
//! Kernel caches: jjfsd gives negative entries a timeout (1 s at the pin)
//! and does not let the kernel cache directory listings, so `ls` always
//! asks jjfsd. B's negative entry for the new file is created by the stat
//! right before the fetch, its first lookup of that name. A stale negative
//! entry is exercised only if the kernel still holds it at the stat right
//! after the fetch. The test checks that with a probe: right before that
//! first stat, B stats [`NEVER`], a name no mount creates, and right after
//! the stat that follows the fetch it stats it again. jjfsd-b logs every
//! FUSE request ([`launch::JJFSD_LOG_REQUESTS`]); if the second stat of
//! [`NEVER`] reached jjfsd as a lookup, the kernel did not keep negative
//! entries that long (a timeout too short, none, or the fetch dropped it),
//! and the test stops with a harness error, as `checkout_in_mount`'s probe
//! does. Otherwise the new file's entry, made later, was live
//! at the stat after the fetch too. The test also prints the time from the
//! start of the first stat to the end of the second on stderr. The file
//! contents B read before are cached by the kernel, so `cat` after the
//! fetch checks that the fetch invalidated them.
//!
//! No jj command runs in B between A's edit and the fetch: B's reads there
//! are `cat`, `ls` and `stat` only (`Stack::start_second`'s `jj status`
//! runs before A's edit). jj-daemon moves an unchanged mount to `@` at the
//! start of any jj command in it, `jj status` included, so a command there
//! would end B's staleness before the fetch. A fetch right after a write
//! on an older `@` is `fetch_over_unsnapshotted_write`.

use std::path::Path;
use std::time::Duration;
use std::time::Instant;

use jj_acceptance::Backend;
use jj_acceptance::Stack;
use jj_acceptance::check;
use jj_acceptance::check_eq;
use jj_acceptance::fixture;
use jj_acceptance::launch;
use jj_acceptance::launch::HeadPoll;
use jj_acceptance::process::CmdOutput;
use jj_acceptance::process::poll_until;
use jj_acceptance::red::measure;
use jj_acceptance::run_test;

use crate::read_through_mount::check_mount_matches_manifest;

const TEST: &str = "second_mount_fetch";
/// The file A edits, and the one it creates in the same directory.
const EDITED: &str = fixture::paths::LIB;
const CREATED: &str = "src/from-a.rs";
const A_BYTES: &str = "pub fn answer() -> u32 {\n    46\n}\n";
const CREATED_BYTES: &str = "pub fn from_a() {}\n";
/// jj-daemon snapshots a dirty mount within 2 s; the rest is margin.
const SNAPSHOT_WAIT: Duration = Duration::from_secs(10);
/// jjfsd's timeout of negative entries in the kernel at the pin; the
/// probe of [`NEVER`] checks the one of the jjfsd under test.
const NEGATIVE_TTL: Duration = Duration::from_secs(1);
/// A name in `src/` that no mount creates: the probe of negative entries.
const NEVER: &str = "src/never-created.rs";
/// What `jj workspace fetch` prints when the workspace is up to date.
const NOTHING_CHANGED: &str = "Nothing changed.";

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

/// `stat` of `path` in `mount`: its size, or stat's error.
fn stat(stack: &Stack, mount: &Path, path: &str) -> String {
    stack.sh_in(mount, &format!("stat -c %s {path} 2>&1 || true"))
}

/// How many FUSE lookups of `path`'s file name B's jjfsd has logged.
fn lookups(stack: &Stack, path: &str) -> usize {
    let log_path = stack.second_jjfsd_log();
    let log = std::fs::read_to_string(log_path)
        .unwrap_or_else(|err| panic!("{}: {err}", log_path.display()));
    let name = Path::new(path).file_name().unwrap().to_str().unwrap();
    launch::logged_lookups(&log, name)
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

    // Before the fetch B still serves the fixture (the fetch-only design;
    // see the module doc); the stat of the new file is B's first lookup of
    // it and the last command before the fetch. Right before it, the probe
    // makes B's negative entry for `NEVER`.
    check_eq!(
        stack.sh_in(&b, &format!("cat {EDITED}")),
        fixture_bytes,
        "{EDITED} in B before the fetch"
    );
    let never = stat(&stack, &b, NEVER);
    let never_lookups = lookups(&stack, NEVER);
    assert!(
        never.contains("No such file or directory") && never_lookups > 0,
        "the probe: stat {NEVER} in B must fail with ENOENT and jjfsd-b must log its lookup, so \
         that the test can tell whether the kernel keeps negative entries; stat printed \
         {never:?}, and jjfsd-b logged {never_lookups} lookups of it (fuser's request log, {:?})",
        launch::JJFSD_LOG_REQUESTS
    );
    let before_stat = Instant::now();
    let missing = stat(&stack, &b, CREATED);
    check!(
        missing.contains("No such file or directory"),
        "stat {CREATED} in B before the fetch must fail with ENOENT: {missing}"
    );

    // B fetches at once and serves A's change; the stat of the new file is
    // the first command after the fetch.
    let output = fetch(&stack, &b);
    let found = stat(&stack, &b, CREATED);
    let between = before_stat.elapsed();
    // The probe again, at once: served by the kernel, it must reach no
    // jjfsd.
    let never_again = stat(&stack, &b, NEVER);
    let never_lookups_after = lookups(&stack, NEVER);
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
    measure(
        "from the stat before the fetch to the end of the one after it (bound: the pin's \
         negative-entry timeout)",
        between,
        NEGATIVE_TTL,
    );
    // As in checkout_in_mount: a negative entry that may have expired
    // tests nothing, so the test stops with a harness error.
    assert!(
        never_again.contains("No such file or directory") && never_lookups_after == never_lookups,
        "cannot test negative entries: B's negative entry for {NEVER}, made right before the stat \
         of {CREATED} before the fetch, was gone after the stat that followed the fetch \
         ({between:?} after the first stat began): jjfsd-b logged {never_lookups_after} lookups \
         of it, not {never_lookups}, and stat printed {never_again:?}. Either jjfsd's negative \
         entries last less than that (1 s at the pin) or not at all, or jjfsd dropped the probe's \
         entry in the fetch."
    );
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
}
