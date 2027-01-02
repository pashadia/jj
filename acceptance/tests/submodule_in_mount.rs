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

//! Git submodules in a mount. The fixture gets the submodules `docs/sub`
//! and `module` (see `Stack::start_with_submodules`).
//!
//! * The mount shows each as an empty directory, as stock jj checks one out.
//! * A snapshot never changes one. A file written below or at a submodule
//!   fails `jj status` in the mount, naming it; the file stays in the mount.
//!   Once it is removed, `jj status` works and `@` still has both
//!   submodules, also after `rmdir module`.
//! * Copying `docs` out, removing it and copying it back changes nothing in
//!   `@`. `mv docs e` moves the guide; `docs/sub` stays where it is, as in
//!   stock jj.
//!
//! The tests never assert whether a submodule's directory is in the mount
//! after a snapshot removed it: only what `@` holds.
//!
//! Local backend only: the server backend's fixture is imported from a
//! repository without submodules.

use std::time::Duration;

use jj_acceptance::Backend;
use jj_acceptance::Need;
use jj_acceptance::Stack;
use jj_acceptance::check;
use jj_acceptance::check_eq;
use jj_acceptance::expect_red;
use jj_acceptance::fixture;
use jj_acceptance::run_test;

const TEST: &str = "submodule_in_mount";
/// The RED of a jj-daemon that doesn't show a submodule.
const HIDDEN_MARK: &str = "the mount must show the submodule";
const HIDDEN_REASON: &str = "the jj-daemon at FORK_DAEMON_REV leaves submodules out of the mount \
                             and lets a write replace one (fixed by the changes that add this \
                             test; drop the marker with the pin bump)";

#[test]
fn local() {
    let needs = [Backend::Local.needs(), &[Need::Git]].concat();
    run_test(TEST, Backend::Local.name(), &needs, || {
        expect_red(HIDDEN_REASON, HIDDEN_MARK, body);
    });
}

/// The submodules in the mounted workspace's working-copy commit.
fn submodules(stack: &Stack) -> Vec<String> {
    let commit = stack.working_copy_commit(&stack.head_operation());
    stack
        .tree_entries(&commit)
        .into_iter()
        .filter_map(|entry| {
            let (path, rest) = entry.split_once('|')?;
            rest.starts_with("git-submodule|").then(|| path.to_owned())
        })
        .collect()
}

/// Writes with `script` in the mount, which a snapshot must refuse below
/// or at `submodule`, naming `path`; then checks that the file is still
/// there, removes it with `undo` and checks that `jj status` works again.
fn refused_until_undone(stack: &Stack, script: &str, path: &str, submodule: &str, undo: &str) {
    stack.sh_ok(script);
    let status = stack.jj(&["status"]).no_timeout();
    check!(
        !status.success(),
        "jj status must fail after `{script}`: {}",
        status.describe()
    );
    let stderr = status.stderr_str();
    check!(
        stderr.contains(&format!("{path:?}"))
            && stderr.contains(&format!("Git submodule {submodule:?}")),
        "jj status after `{script}` must name {path:?} and the submodule {submodule:?}: {}",
        status.describe()
    );
    check_eq!(
        stack.sh_ok(&format!("cat {path}")),
        "x\n",
        "the file written by `{script}` stays in the mount"
    );
    check_eq!(
        submodules(stack),
        fixture::SUBMODULES.to_vec(),
        "the submodules in @ after `{script}` was refused"
    );
    stack.sh_ok(undo);
    let status = stack.jj(&["status"]).no_timeout();
    check!(
        status.success(),
        "jj status after `{undo}`: {}",
        status.describe()
    );
    check_eq!(
        submodules(stack),
        fixture::SUBMODULES.to_vec(),
        "the submodules in @ after `{undo}`"
    );
}

fn body() {
    let stack = Stack::start_with_submodules();
    check_eq!(
        submodules(&stack),
        fixture::SUBMODULES.to_vec(),
        "the submodules in @ before any write"
    );
    for submodule in fixture::SUBMODULES {
        let listing = stack
            .sh(
                &format!("test -d {submodule} && ls -A {submodule}"),
                Duration::from_secs(30),
            )
            .no_timeout();
        check!(
            listing.success() && listing.stdout_str().is_empty(),
            "the mount must show the submodule {submodule} as an empty directory: {}",
            listing.describe()
        );
    }

    refused_until_undone(
        &stack,
        "echo x > module/n",
        "module/n",
        "module",
        "rm module/n",
    );
    refused_until_undone(
        &stack,
        "rmdir module && echo x > module",
        "module",
        "module",
        "rm module",
    );

    stack.sh_ok("cp -r docs \"$HOME/docs-copy\" && rm -r docs && cp -r \"$HOME/docs-copy\" docs");
    let status = stack.jj(&["status"]).no_timeout();
    check!(
        status.success(),
        "jj status after copying docs back: {}",
        status.describe()
    );
    let commit = stack.working_copy_commit(&stack.head_operation());
    check_eq!(
        stack.changes_in(&commit).trim(),
        "",
        "@ after copying docs out, removing it and copying it back"
    );
    check_eq!(
        submodules(&stack),
        fixture::SUBMODULES.to_vec(),
        "the submodules in @ after copying docs back"
    );

    stack.sh_ok("mv docs e");
    let status = stack.jj(&["status"]).no_timeout();
    check!(
        status.success(),
        "jj status after mv docs e: {}",
        status.describe()
    );
    let commit = stack.working_copy_commit(&stack.head_operation());
    let paths: Vec<String> = stack
        .tree_entries(&commit)
        .into_iter()
        .filter_map(|entry| entry.split_once('|').map(|(path, _)| path.to_owned()))
        .filter(|path| path.starts_with("docs/") || path.starts_with("e/"))
        .collect();
    check_eq!(
        paths,
        vec!["docs/sub".to_owned(), "e/guide.md".to_owned()],
        "@ after mv docs e: the guide moved, the submodule stayed"
    );
    check_eq!(
        submodules(&stack),
        fixture::SUBMODULES.to_vec(),
        "the submodules in @ after mv docs e"
    );
}
