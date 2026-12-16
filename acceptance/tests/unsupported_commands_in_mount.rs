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

//! Common jj commands that jj-daemon does not run yet fail cleanly in the
//! mount: each of [`UNSUPPORTED`] exits non-zero within
//! [`UNSUPPORTED_TIMEOUT`], prints nothing on stdout, and prints on stderr
//! at most [`MAX_STDERR_LINES`] lines that say the command is not supported
//! in jj-daemon workspaces yet, with no panic and no gRPC or internal error
//! text. None of them writes an operation or changes the working-copy
//! commit; afterwards the mount still serves the fixture and `jj status`
//! still works.
//!
//! The fork's `jj` refuses a command that jj-daemon does not run
//! (`translate` in `cli/src/daemon_client/thin.rs`). [`SUPPORTED`] is the
//! list it runs at `FORK_DAEMON_REV`; the test prints it, so that a run
//! against a newer pin shows what to move out of [`UNSUPPORTED`].

use std::time::Duration;

use jj_acceptance::Backend;
use jj_acceptance::Stack;
use jj_acceptance::check;
use jj_acceptance::check_eq;
use jj_acceptance::launch;
use jj_acceptance::red::loud;
use jj_acceptance::run_test;

use crate::read_through_mount::check_mount_matches_manifest;

const TEST: &str = "unsupported_commands_in_mount";
/// The commands jj-daemon runs at `FORK_DAEMON_REV` (some flags of them
/// are refused too), from `translate` and `run` in
/// `cli/src/daemon_client/thin.rs`.
const SUPPORTED: &str = "new, edit, commit, describe, log, status, file show, file untrack, op \
                         log, workspace fetch, version";
/// Commands a demo audience is likely to type that jj-daemon does not run.
const UNSUPPORTED: &[&[&str]] = &[
    &["diff"],
    &["show"],
    &["squash"],
    &["split"],
    &["undo"],
    &["abandon"],
    &["restore"],
    &["rebase", "-d", "@-"],
    &["bookmark", "list"],
    &["git", "fetch"],
    &["git", "push"],
];
/// What the refusal says.
const NOT_SUPPORTED: &str = "is not supported in jj-daemon workspaces yet";
/// Text that a clean refusal never holds.
const UNCLEAN: &[&str] = &[
    "panic",
    "RUST_BACKTRACE",
    "Internal error",
    "gRPC",
    "grpc",
    "tonic",
    "transport error",
    "status: ",
];
const MAX_STDERR_LINES: usize = 3;
/// A refusal needs no work; longer is a hang.
const UNSUPPORTED_TIMEOUT: Duration = Duration::from_secs(20);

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
    loud(&format!(
        "{TEST}: jj-daemon runs these commands at the pin: {SUPPORTED}"
    ));
    let head = stack.head_operation();
    let commit = stack.working_copy_commit(&head);

    for args in UNSUPPORTED {
        let command = format!("jj {}", args.join(" "));
        let output = launch::jj(&stack.ctx, &stack.mount, *args, UNSUPPORTED_TIMEOUT);
        check!(
            !output.timed_out(),
            "{command} in the mount did not return within {UNSUPPORTED_TIMEOUT:?}: {}",
            output.describe()
        );
        // A signal (a crash) leaves no exit code.
        check!(
            output.status.and_then(|status| status.code()).is_some() && !output.success(),
            "{command} in the mount must exit non-zero: {}",
            output.describe()
        );
        let stderr = output.stderr_str();
        check!(
            stderr.contains(NOT_SUPPORTED)
                && stderr.lines().filter(|line| !line.is_empty()).count() <= MAX_STDERR_LINES
                && !UNCLEAN.iter().any(|text| stderr.contains(text))
                && output.stdout.is_empty(),
            "{command} in the mount must say in at most {MAX_STDERR_LINES} lines that it \
             {NOT_SUPPORTED}, with no panic or internal error text: {}",
            output.describe()
        );
    }

    let after = stack.head_operation();
    check_eq!(
        after,
        head,
        "the unsupported commands must write no operation"
    );
    check_eq!(
        stack.working_copy_commit(&after),
        commit,
        "the unsupported commands must keep the working-copy commit"
    );
    check_mount_matches_manifest(&stack, &stack.mount);
    let status = stack.jj(&["status"]).no_timeout();
    check!(
        status.success(),
        "jj status in the mount after the unsupported commands: {}",
        status.describe()
    );
}
