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

//! Git submodules in a mount: a snapshot never changes one. The fixture
//! gets the submodules `docs/sub` and `module` (see
//! `Stack::start_with_submodules`).
//!
//! * A file written at `module` fails `jj status` in the mount, naming
//!   `module`; the file stays in the mount. Once it is removed, `jj status`
//!   works and `@` still has both submodules.
//! * `rm -r docs` records the deletion of `docs/guide.md`, and `docs/sub`
//!   stays in `@`, as in stock jj.
//!
//! Local backend only: the server backend's fixture is imported from a
//! repository without submodules.

use jj_acceptance::Backend;
use jj_acceptance::Need;
use jj_acceptance::Stack;
use jj_acceptance::check;
use jj_acceptance::check_eq;
use jj_acceptance::expect_red;
use jj_acceptance::fixture;
use jj_acceptance::run_test;

const TEST: &str = "submodule_in_mount";
/// The RED of a jj-daemon that lets a file replace a submodule.
const REPLACED_MARK: &str = "jj status must fail while a file is at the submodule";
const REPLACED_REASON: &str = "the jj-daemon at FORK_DAEMON_REV records a file written at a \
                               submodule's path, which replaces the submodule (fixed by the \
                               change that adds this test; drop the marker with the pin bump)";

#[test]
fn local() {
    let needs = [Backend::Local.needs(), &[Need::Git]].concat();
    run_test(TEST, Backend::Local.name(), &needs, || {
        expect_red(REPLACED_REASON, REPLACED_MARK, body);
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

fn body() {
    let stack = Stack::start_with_submodules();
    check_eq!(
        submodules(&stack),
        fixture::SUBMODULES.to_vec(),
        "the submodules in @ before any write"
    );

    // A write at a submodule is refused: jj-daemon records nothing, and
    // jjfsd keeps the file.
    stack.sh_ok("echo x > module");
    let status = stack.jj(&["status"]).no_timeout();
    check!(
        !status.success(),
        "jj status must fail while a file is at the submodule `module`: {}",
        status.describe()
    );
    let stderr = status.stderr_str();
    check!(
        stderr.contains("\"module\"") && stderr.contains("Git submodule"),
        "jj status must name the submodule `module`: {}",
        status.describe()
    );
    check_eq!(
        stack.sh_ok("cat module"),
        "x\n",
        "the file written at the submodule stays in the mount"
    );
    check_eq!(
        submodules(&stack),
        fixture::SUBMODULES.to_vec(),
        "the submodules in @ after the refused snapshot"
    );

    stack.sh_ok("rm module");
    let status = stack.jj(&["status"]).no_timeout();
    check!(
        status.success(),
        "jj status once the file is gone: {}",
        status.describe()
    );
    check_eq!(
        submodules(&stack),
        fixture::SUBMODULES.to_vec(),
        "the submodules in @ once the file is gone"
    );

    // Removing the directory above a submodule keeps the submodule.
    stack.sh_ok("rm -r docs");
    let status = stack.jj(&["status"]).no_timeout();
    check!(
        status.success(),
        "jj status after rm -r docs: {}",
        status.describe()
    );
    let commit = stack.working_copy_commit(&stack.head_operation());
    check_eq!(
        stack.changes_in(&commit).trim(),
        format!("D {}", fixture::paths::GUIDE),
        "@ after rm -r docs: the guide is deleted, nothing else"
    );
    check_eq!(
        submodules(&stack),
        fixture::SUBMODULES.to_vec(),
        "the submodules in @ after rm -r docs"
    );
}
