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

//! Writes next to conflicts, in the mount: `@` is a merge with a conflict
//! between files at [`EDITED`], and one that is not between files at
//! [`REPLACED`], where both sides made a directory of a file.
//!
//! 1. The mount shows both, as files: the first with conflict markers, the
//!    second with stock jj's description of the conflict.
//! 2. New files next to them are recorded, and nothing else changes: the
//!    other files in the directories and both conflicts stay, in the mount
//!    and in the backend.
//! 3. Saving a resolution, and replacing the described file by a directory,
//!    resolves them.
//!
//! Every directory above a conflict is itself a conflicted tree for
//! jj-daemon, so a write in it must not be taken for one that replaces it.

use jj_acceptance::Backend;
use jj_acceptance::Stack;
use jj_acceptance::check;
use jj_acceptance::check_eq;
use jj_acceptance::expect_red;
use jj_acceptance::fixture;
use jj_acceptance::run_test;

const TEST: &str = "conflict_in_mount";
const EDITED: &str = "src/nested/deeper/deep.txt";
const REPLACED: &str = fixture::paths::LIB;
/// Unchanged files next to [`EDITED`] and [`REPLACED`].
const KEPT: [&str; 2] = ["src/nested/deeper/kept.txt", "src/nested/kept.txt"];
/// Why the test is red at the pinned jj-daemon, and the first check that
/// fails there.
const NOT_SHOWN_REASON: &str = "the jj-daemon at FORK_DAEMON_REV shows nothing for a conflict \
                                between directories, and a write next to a conflict removes the \
                                other files";
const NOT_SHOWN: &str = "the merge: the files in the mount";

#[test]
fn local() {
    run_test(TEST, "local", Backend::Local.needs(), || {
        expect_red(NOT_SHOWN_REASON, NOT_SHOWN, || body(Backend::Local));
    });
}

#[test]
fn server() {
    run_test(TEST, "server", Backend::Server.needs(), || {
        expect_red(NOT_SHOWN_REASON, NOT_SHOWN, || body(Backend::Server));
    });
}

/// Runs `jj` in the mount; a failure is red.
#[track_caller]
fn jj(stack: &Stack, args: &[&str]) {
    let output = stack.jj(args).no_timeout();
    check!(output.success(), "`jj {args:?}`: {}", output.describe());
}

/// Checks that the backend's `@` has exactly `files` under `src`, and
/// `conflicts` in all, and that the mount lists the same files.
#[track_caller]
fn check_files(stack: &Stack, step: &str, files: &[&str], conflicts: &[&str]) {
    jj(stack, &["status"]);
    let commit = stack.working_copy_commit(&stack.head_operation());
    check_eq!(
        stack.conflicted_paths(&commit),
        conflicts,
        "{step}: the conflicts in the backend"
    );
    let mut expected: Vec<&str> = files.iter().chain(&KEPT).copied().collect();
    expected.push("src/run-link");
    expected.sort_unstable();
    let listed = stack.sh_ok("find src ! -type d | LC_ALL=C sort");
    check_eq!(
        listed.lines().collect::<Vec<_>>(),
        expected,
        "{step}: the files in the mount"
    );
    let entries = stack.tree_entries(&commit);
    let recorded: Vec<&str> = entries
        .iter()
        .filter_map(|entry| entry.split('|').next())
        .filter(|path| path.starts_with("src/"))
        .collect();
    check_eq!(recorded, expected, "{step}: the files in the backend");
}

fn body(backend: Backend) {
    let stack = Stack::start(backend);
    stack.sh_ok(&format!(
        "for f in {}; do echo kept > $f; done",
        KEPT.join(" ")
    ));
    jj(&stack, &["commit", "-m", "base"]);
    for side in ["left", "right"] {
        jj(&stack, &["new", "subject(exact:base)"]);
        stack.sh_ok(&format!(
            "echo {side} > {EDITED} && rm {REPLACED} && mkdir {REPLACED} && echo {side} > \
             {REPLACED}/{side}"
        ));
        jj(&stack, &["commit", "-m", side]);
    }
    jj(
        &stack,
        &["new", "subject(exact:left)", "subject(exact:right)"],
    );

    // Both conflicts are files in the mount.
    let conflicts = [REPLACED, EDITED];
    check_files(&stack, "the merge", &conflicts, &conflicts);
    let text = stack.sh_ok(&format!("cat {EDITED}"));
    check!(
        text.contains("<<<<<<<") && text.contains("left") && text.contains("right"),
        "{EDITED} must have markers and both sides: {text:?}"
    );
    let text = stack.sh_ok(&format!("cat {REPLACED}"));
    check!(
        text.starts_with("Conflict:\n") && text.matches("Adding tree").count() == 2,
        "{REPLACED} must describe the conflict: {text:?}"
    );

    // Writes next to them.
    let new = ["src/new.txt", "src/nested/deeper/new.txt"];
    stack.sh_ok(&format!(
        "for f in {}; do echo new > $f; done",
        new.join(" ")
    ));
    let files = [&conflicts[..], &new[..]].concat();
    check_files(&stack, "after writes next to them", &files, &conflicts);

    // Resolved in the mount.
    stack.sh_ok(&format!(
        "echo resolved > {EDITED} && rm {REPLACED} && mkdir {REPLACED} && echo both > \
         {REPLACED}/both"
    ));
    let below = format!("{REPLACED}/both");
    let files = [&[EDITED, &below][..], &new[..]].concat();
    check_files(&stack, "after resolving them", &files, &[]);
}
