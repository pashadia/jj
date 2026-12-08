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

//! `jj log`, `jj describe -m` and `jj new` in the mount behave as in a local
//! checkout: run `jj log`, `jj describe -m msg`, `jj new`, `jj log` in the
//! mount and in a plain local checkout (not a jj-daemon workspace) of the
//! same fixture; each command's stdout and stderr are equal after
//! normalizing ids and timestamps (`status::normalize_ids`; the two
//! repositories were made separately, at other times).
//!
//! After `jj new`: the backend's head is one new operation on top of the
//! head after `jj describe`, with the description of the plain checkout's
//! `jj new` operation, and its working-copy commit is the mount's new `@`,
//! which changes no file and whose parent is the described commit. The
//! mount still serves the fixture's files (every path matches the
//! manifest). The new commit's tree equals the described one's, so the
//! mount cannot show that it switched; a later edit in the mount proves
//! that writes go to the new change: it lands there, on top of the
//! described commit.
//!
//! On the server backend, the test also needs jj-server to see connections
//! from jj-daemon only, which it cannot check: jj-server logs a peer
//! address only for `DeleteRepository` (its audit log), so the harness
//! cannot tell which processes connected, and sampling its TCP connections
//! from `/proc` would miss short-lived ones. That last step is a known red,
//! "not implemented: jj-server connection log", so that it shows in the
//! report.

use std::time::Duration;

use jj_acceptance::Backend;
use jj_acceptance::Stack;
use jj_acceptance::check;
use jj_acceptance::check_eq;
use jj_acceptance::expect_red;
use jj_acceptance::fixture;
use jj_acceptance::launch;
use jj_acceptance::launch::NotAvailable;
use jj_acceptance::process::CmdOutput;
use jj_acceptance::process::poll_until;
use jj_acceptance::run_test;
use jj_acceptance::stack::SERVER_RED_EXPECTED;
use jj_acceptance::stack::SERVER_RED_REASON;
use jj_acceptance::stack::create_fixture_repo;
use jj_acceptance::status::normalize_ids;

use crate::read_through_mount::check_mount_matches_manifest;

const TEST: &str = "jj_commands_in_mount";
const MESSAGE: &str = "msg";
/// The commands, in order, in the mount and in the plain checkout.
const COMMANDS: [&[&str]; 4] = [&["log"], &["describe", "-m", MESSAGE], &["new"], &["log"]];
const EDITED: &str = "pub fn answer() -> u32 {\n    45\n}\n";
/// jj-daemon snapshots a dirty mount within 2 s; the rest is margin.
const SNAPSHOT_WAIT: Duration = Duration::from_secs(10);
/// What the server variant's last step reports, and why.
const CONNECTION_LOG: &str = "jj-server connection log";
const CONNECTION_LOG_REASON: &str = "jj-server records no peer address per connection, so the \
                                     harness cannot check that only jj-daemon connects";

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

    // The plain checkout has the shape of both backends' repositories: the
    // fixture commit, `@` on it, and a second workspace `observer` at the
    // root commit (`jj log` shows that workspace's `@`), which is the
    // stack's observer. The server backend makes the observer's `@` first;
    // `jj log` prints the same either way (checked with the server variant
    // running, at fork 9be15e03 and jj-server 48d11e81).
    let plain = ctx.root.join("plain");
    create_fixture_repo(ctx, &plain, false);
    let plain_observer = ctx.root.join("plain-observer");
    let add = launch::jj(
        ctx,
        &plain,
        [
            "workspace",
            "add",
            "--name",
            "observer",
            "-r",
            "root()",
            plain_observer.to_str().unwrap(),
        ],
        launch::COMMAND_TIMEOUT,
    );
    assert!(add.success(), "{}", add.describe());
    let expected: Vec<CmdOutput> = COMMANDS
        .iter()
        .map(|args| {
            let output = launch::jj(ctx, &plain, *args, launch::COMMAND_TIMEOUT);
            assert!(output.success(), "{}", output.describe());
            output
        })
        .collect();
    let plain_new_op = launch::jj(
        ctx,
        &plain,
        ["op", "log", "--no-graph", "-n", "1", "-T", "description"],
        launch::COMMAND_TIMEOUT,
    );
    assert!(plain_new_op.success(), "{}", plain_new_op.describe());
    // The last `jj log` had nothing to snapshot, so the latest operation is
    // `jj new`'s.
    let plain_new_op = plain_new_op.stdout_str();

    let mut described_op = None;
    for (args, expected) in COMMANDS.iter().zip(&expected) {
        let output = stack.jj(args).no_timeout();
        let command = format!("jj {}", args.join(" "));
        check!(
            output.success(),
            "{command} in the mount: {}",
            output.describe()
        );
        check_eq!(
            normalize_ids(&output.stdout_str()),
            normalize_ids(&expected.stdout_str()),
            "{command} stdout in the mount must equal a plain checkout's"
        );
        check_eq!(
            normalize_ids(&output.stderr_str()),
            normalize_ids(&expected.stderr_str()),
            "{command} stderr in the mount must equal a plain checkout's"
        );
        if args[0] == "describe" {
            described_op = Some(stack.head_operation());
        }
    }
    let described_op = described_op.unwrap();

    // The mount's `@` and `@-` after `jj new`.
    let field = |revset: &str, template: &str| {
        let output = stack.jj(&["log", "--no-graph", "-r", revset, "-T", template]);
        check!(
            output.success(),
            "jj log -r {revset} in the mount: {}",
            output.describe()
        );
        output.stdout_str()
    };
    let new_commit = field("@", "commit_id");
    let new_change = field("@", "change_id");
    let described = field("@-", "commit_id");

    let head = stack.head_operation();
    check!(
        head != described_op,
        "jj new made no operation in the backend (head stays {head})"
    );
    check_eq!(
        stack.operation_parents(&head),
        vec![described_op.clone()],
        "jj new must be one operation on top of the head after jj describe"
    );
    check_eq!(
        stack.operation_description(&head),
        plain_new_op,
        "the backend's head operation {head} must be jj new's"
    );
    check_eq!(
        stack.working_copy_commit(&head),
        new_commit,
        "the working-copy commit at the backend's head must be the mount's @ after jj new"
    );
    check_eq!(
        stack.changes_in(&new_commit),
        "",
        "jj new's commit must change no file"
    );
    check_eq!(
        stack.log_template(&described, "description.first_line()"),
        vec![MESSAGE.to_owned()],
        "the mount's @- after jj new must be the described commit"
    );

    // The new commit's tree equals the described one's: the mount still
    // serves the fixture.
    check_mount_matches_manifest(&stack, &stack.mount);

    // A later edit goes into the new commit.
    let path = fixture::paths::LIB;
    stack.sh_ok(&format!("printf '%s' '{EDITED}' > {path}"));
    // Until the backend has a working-copy commit with the edited bytes;
    // an earlier snapshot may hold a partly written file.
    let mut commit = String::new();
    let mut bytes = Vec::new();
    let landed = poll_until(SNAPSHOT_WAIT, || {
        commit = stack.working_copy_commit(&stack.head_operation());
        bytes = stack.file_at(&commit, path);
        bytes == EDITED.as_bytes()
    });
    check!(
        landed,
        "no snapshot of the edit to {path} in the backend within {SNAPSHOT_WAIT:?}; last \
         working-copy commit {commit} has {:?}",
        String::from_utf8_lossy(&bytes)
    );
    check_eq!(
        stack.log_template(&commit, "change_id"),
        vec![new_change.clone()],
        "the edit must go into jj new's change"
    );
    check_eq!(
        stack.log_template(&commit, "parents.map(|p| p.commit_id()).join(\" \")"),
        vec![described.clone()],
        "the edited commit's parent must be the described commit"
    );
    check_eq!(
        stack.changes_in(&commit),
        format!("M {path}\n"),
        "the edited commit must change {path} only"
    );

    if backend == Backend::Server {
        let expected = format!("not implemented: {CONNECTION_LOG}");
        expect_red(CONNECTION_LOG_REASON, &expected, || {
            panic!(
                "{}: cannot check that jj-server saw connections from jj-daemon only",
                NotAvailable::NotImplemented(CONNECTION_LOG.to_owned()).red_message()
            );
        });
    }
}
