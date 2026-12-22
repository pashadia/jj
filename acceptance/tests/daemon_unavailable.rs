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

//! jj-daemon unavailable, case 1 (no mount, no backend: one test): in a
//! jj-daemon workspace whose `.jj` marker is a real directory (`jj-daemon
//! workspace add`), with jj-daemon stopped, `jj status` prints the
//! contract's "jj-daemon is not running" error (the text the fork asserts in
//! `cli/tests/test_daemon_workspace.rs`), changes no file (creates no `.jj`
//! directory), and does not fall back to stock jj.

use std::collections::BTreeSet;
use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;

use jj_acceptance::Bin;
use jj_acceptance::Need;
use jj_acceptance::check;
use jj_acceptance::check_eq;
use jj_acceptance::launch;
use jj_acceptance::launch::OrRed as _;
use jj_acceptance::process::Ctx;
use jj_acceptance::run_test;

/// jj-daemon stopped by SIGINT (Ctrl-C) shuts down gracefully and removes
/// its socket, so the cause is the contract test's: no socket file. (A
/// jj-daemon killed without removing it would give "Connection refused".)
const CAUSE: &str = "Caused by: No such file or directory (os error 2)";
const HINT: &str =
    "Hint: jj doesn't start jj-daemon. Start it, or ask whoever runs it on this machine.";

#[test]
fn not_running() {
    run_test(
        "daemon_unavailable::not_running",
        "neutral",
        &[Need::Linux, Need::Bin(Bin::Jj), Need::Bin(Bin::JjDaemon)],
        body,
    );
}

fn body() {
    let ctx = Ctx::new();
    let backing = ctx.root.join("backing");
    let workspace = ctx.root.join("ws");
    let socket = ctx.root.join("run/d.sock");
    let registry = ctx.root.join("registry.toml");
    let init = launch::jj(
        &ctx,
        &ctx.root,
        ["git", "init", "--no-colocate", "backing"],
        launch::COMMAND_TIMEOUT,
    );
    assert!(init.success(), "{}", init.describe());
    launch::daemon_add(
        &ctx,
        &registry,
        &socket,
        &workspace,
        &backing,
        jj_acceptance::stack::REPOSITORY_ID,
        jj_acceptance::stack::WORKSPACE_NAME,
    )
    .or_red();
    let mut daemon = launch::daemon_serve(&ctx, &socket, &registry).or_red();

    // While jj-daemon runs, the workspace works.
    let running = launch::jj(&ctx, &workspace, ["status"], launch::COMMAND_TIMEOUT).no_timeout();
    check!(
        running.success(),
        "jj status with jj-daemon running: {}",
        running.describe()
    );
    let sub = workspace.join("sub");
    std::fs::create_dir(&sub).unwrap();

    let stopped = daemon.stop_with(libc::SIGINT, Duration::from_secs(10));
    check!(
        stopped.success(),
        "jj-daemon did not exit cleanly on SIGINT ({stopped}): {}",
        daemon.tail(20)
    );
    check!(
        !socket.exists(),
        "jj-daemon left its socket {} after SIGINT",
        socket.display()
    );
    // After the stop, which writes jj-daemon's own files (its content
    // cache's clean mark).
    let before = files_under(&ctx.root, &backing);

    let first_line = format!(
        "Error: jj-daemon is not running (nothing listens on {}/.jj/daemon.sock)",
        workspace.display()
    );
    for dir in [&workspace, &sub] {
        let output = launch::jj(&ctx, dir, ["status"], launch::COMMAND_TIMEOUT).no_timeout();
        let stderr = output.stderr_str();
        let lines: Vec<&str> = stderr.lines().collect();
        eprintln!(
            "jj status in {} with jj-daemon stopped, after {:?}:\n{stderr}",
            dir.display(),
            output.elapsed
        );
        check_eq!(
            output.status.and_then(|status| status.code()),
            Some(1),
            "jj status in {} with jj-daemon stopped: exit code; {}",
            dir.display(),
            output.describe()
        );
        check!(
            output.stdout.is_empty(),
            "jj status with jj-daemon stopped printed on stdout (a fallback?): {}",
            output.describe()
        );
        check!(
            lines.len() == 3 && lines[0] == first_line && lines[1] == CAUSE && lines[2] == HINT,
            "jj status in {} with jj-daemon stopped must \
             print\n{first_line}\n{CAUSE}\n{HINT}\ngot:\n{stderr}",
            dir.display()
        );
    }
    let after = files_under(&ctx.root, &backing);
    check_eq!(
        after.difference(&before).collect::<Vec<_>>(),
        Vec::<&PathBuf>::new(),
        "jj status with jj-daemon stopped must create nothing (no .jj)"
    );
    check!(
        !sub.join(".jj").exists(),
        "jj status created {}",
        sub.join(".jj").display()
    );
}

/// Every path under `root` except under `skip` (and the command logs).
fn files_under(root: &Path, skip: &Path) -> BTreeSet<PathBuf> {
    let logs = root.join("logs");
    let mut paths = BTreeSet::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.starts_with(skip) || path.starts_with(&logs) {
                continue;
            }
            if std::fs::symlink_metadata(&path).unwrap().is_dir() {
                pending.push(path.clone());
            }
            paths.insert(path);
        }
    }
    paths
}
