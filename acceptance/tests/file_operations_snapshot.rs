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

//! File operations in the mount are snapshotted. One shell script in the
//! mount, within one 2 s throttle interval (a slower script fails the test
//! as a harness error): create a file; create a
//! nested directory with a file in it; delete a file; remove the directory
//! that held it, empty now; rename a file into another directory; `chmod
//! +x` a file; create a symlink. The snapshot's tree must then hold every
//! change exactly: `jj diff --summary` against the fixture commit, the type
//! and executable bit of every path (`jj file list`), the bytes of every
//! added or changed file, the old and new mode of the `chmod`ed file and
//! the symlink's target (`jj diff --git`). The mount must show the same
//! files, types, executable bits, bytes and targets. The checks run on
//! the newest snapshot after a quiet window (the interval and 3 s) that
//! follows the first snapshot with every change: it must hold the same
//! tree, and the script must have made at most two operations, the first
//! dirty report's snapshot and at most one more after the interval.
//!
//! The removed directory is `docs`, emptied by the delete in the same
//! script: a jj tree has no empty directories, so one made empty before
//! the script would be in neither snapshot.
//!
//! Then three operations jj trees cannot hold must fail with ENOTSUP or
//! EPERM, never EIO, and leave nothing behind: a hard link (`link`), a
//! device node and a FIFO on a tracked path. `mknod` of a device needs
//! CAP_MKNOD, which the test user does not have (the kernel refuses it
//! with EPERM before jjfsd sees it), so a FIFO at a new path (`mkfifo`)
//! stands in for the device node. The FIFO on a tracked path replaces a
//! fixture file: the file is deleted first (`unlink`, which must work),
//! then `mkfifo` takes its path. A file written after them must reach the
//! next snapshot, together with the delete and everything before.
//!
//! The test process makes these calls itself and checks their errno, not
//! the message of a coreutils command: uutils coreutils before 0.13.0
//! (Ubuntu 26.04's) prints "Permission denied" for EPERM.

use std::collections::BTreeMap;
use std::time::Duration;

use jj_acceptance::Backend;
use jj_acceptance::Stack;
use jj_acceptance::check;
use jj_acceptance::check_eq;
use jj_acceptance::expect_red;
use jj_acceptance::fixture;
use jj_acceptance::fixture::Kind;
use jj_acceptance::process::poll_until;
use jj_acceptance::red;
use jj_acceptance::red::loud;
use jj_acceptance::run_test;
use jj_acceptance::stack::SERVER_RED_EXPECTED;
use jj_acceptance::stack::SERVER_RED_REASON;
use jj_acceptance::stack::SNAPSHOT_INTERVAL;

const TEST: &str = "file_operations_snapshot";
/// At most this many operations for changes within one throttle interval.
const MAX_OPERATIONS: usize = 2;
/// jj-daemon snapshots a dirty mount within 2 s; the rest is margin.
const SNAPSHOT_WAIT: Duration = Duration::from_secs(10);
/// For each call or command in the mount after the supported operations,
/// as for every command in the mount.
const CALL_TIMEOUT: Duration = Duration::from_secs(30);
/// Long enough for a snapshot that the throttle delayed to start and land.
const QUIET_WINDOW: Duration = SNAPSHOT_INTERVAL.saturating_add(Duration::from_secs(3));

const CREATED: &str = "notes.txt";
const CREATED_BYTES: &str = "created in the mount\n";
const NESTED: &str = "new/dir/file.txt";
const NESTED_BYTES: &str = "nested\n";
const DELETED: &str = fixture::paths::GUIDE;
/// `DELETED`'s directory, empty once it is deleted.
const REMOVED_DIR: &str = "docs";
const RENAMED_FROM: &str = fixture::paths::LIB;
const RENAMED_TO: &str = "bin/lib.rs";
/// The rename in `jj diff --summary`.
const RENAME_SUMMARY: &str = "R {src => bin}/lib.rs";
const MADE_EXECUTABLE: &str = fixture::paths::README;
const SYMLINK: &str = "new/link";
const SYMLINK_TARGET: &str = "../README.md";

const HARD_LINK: &str = "hard-link";
/// The FIFO that stands in for a device node.
const NEW_FIFO: &str = "new-fifo";
/// The tracked path the second FIFO replaces.
const FIFO_ON_TRACKED: &str = fixture::paths::EMPTY;
const AFTER: &str = "after.txt";
const AFTER_BYTES: &str = "written after the unsupported operations\n";

/// What a path holds, in a tree or in the mount.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Node {
    File {
        sha256: String,
        executable: bool,
    },
    Symlink {
        target: String,
    },
    /// In the mount only: neither a file, a symlink nor a directory.
    Other {
        find_type: String,
    },
}

fn file(bytes: &str, executable: bool) -> Node {
    Node::File {
        sha256: fixture::sha256_hex(bytes.as_bytes()),
        executable,
    }
}

/// The fixture's files and symlinks.
fn fixture_nodes() -> BTreeMap<String, Node> {
    fixture::manifest()
        .into_iter()
        .filter_map(|(path, entry)| {
            let executable = entry.executable();
            let node = match entry.kind {
                Kind::File => Node::File {
                    sha256: entry.sha256,
                    executable,
                },
                Kind::Symlink { target } => Node::Symlink { target },
                Kind::Dir => return None,
            };
            Some((path, node))
        })
        .collect()
}

/// `jj diff --summary` from `before` to `after` on `backend`, in path
/// order. On the local (Git) backend jj finds the rename by content and
/// prints it as one line at the new path: `RENAMED_TO` comes from
/// `RENAMED_FROM` when both are in the diff. jj-server's backend records
/// no copies (its `get_copy_records` is empty), so there the rename is a
/// `D` and an `A`.
fn summary(
    backend: Backend,
    before: &BTreeMap<String, Node>,
    after: &BTreeMap<String, Node>,
) -> String {
    let mut lines = BTreeMap::new();
    for (path, node) in before {
        match after.get(path) {
            None => {
                lines.insert(path.as_str(), format!("D {path}"));
            }
            Some(new) if new != node => {
                lines.insert(path.as_str(), format!("M {path}"));
            }
            Some(_) => {}
        }
    }
    for path in after.keys() {
        if !before.contains_key(path) {
            lines.insert(path.as_str(), format!("A {path}"));
        }
    }
    if backend == Backend::Local
        && lines.contains_key(RENAMED_FROM)
        && lines.contains_key(RENAMED_TO)
    {
        lines.remove(RENAMED_FROM);
        lines.insert(RENAMED_TO, RENAME_SUMMARY.to_owned());
    }
    lines.into_values().map(|line| line + "\n").collect()
}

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
    let before = fixture_nodes();
    let start = stack.head_operation();
    let before_commit = stack.working_copy_commit(&start);

    // The supported operations, in one script.
    let output = stack
        .sh(
            &format!(
                "set -e
         printf '%s' '{CREATED_BYTES}' > {CREATED}
         mkdir -p {nested_dir}
         printf '%s' '{NESTED_BYTES}' > {NESTED}
         rm {DELETED}
         rmdir {REMOVED_DIR}
         mv {RENAMED_FROM} {RENAMED_TO}
         chmod +x {MADE_EXECUTABLE}
         ln -s {SYMLINK_TARGET} {SYMLINK}",
                nested_dir = NESTED.rsplit_once('/').unwrap().0,
            ),
            Duration::from_secs(30),
        )
        .no_timeout();
    check!(
        output.success(),
        "the file operations in the mount: {}",
        output.describe()
    );
    assert!(
        output.elapsed < SNAPSHOT_INTERVAL,
        "the file operations took {:?}, not within one throttle interval of \
         {SNAPSHOT_INTERVAL:?}: the machine is too slow for this test",
        output.elapsed
    );
    let mut expected = before.clone();
    expected.insert(CREATED.to_owned(), file(CREATED_BYTES, false));
    expected.insert(NESTED.to_owned(), file(NESTED_BYTES, false));
    expected.remove(DELETED);
    let renamed = expected.remove(RENAMED_FROM).unwrap();
    expected.insert(RENAMED_TO.to_owned(), renamed);
    let Some(Node::File { executable, .. }) = expected.get_mut(MADE_EXECUTABLE) else {
        panic!("{MADE_EXECUTABLE} is a file of the fixture");
    };
    *executable = true;
    expected.insert(
        SYMLINK.to_owned(),
        Node::Symlink {
            target: SYMLINK_TARGET.to_owned(),
        },
    );

    let first = wait_for_tree(
        &stack,
        &before_commit,
        &summary(stack.backend, &before, &expected),
    );
    // A snapshot the throttle delayed would land within the quiet window.
    std::thread::sleep(QUIET_WINDOW);
    let head = stack.head_operation();
    // Within one throttle interval: the first report's snapshot, and at
    // most one more when the interval has passed.
    let operations = stack.operations_since(&start, &head);
    loud(&format!(
        "{TEST}: the file operations took {:?} and made {} operations",
        output.elapsed,
        operations.len()
    ));
    check!(
        operations.len() <= MAX_OPERATIONS,
        "the file operations, within {SNAPSHOT_INTERVAL:?}, made {} operations, expected at most \
         {MAX_OPERATIONS}: {operations:?}",
        operations.len()
    );

    let commit = stack.working_copy_commit(&head);
    check_eq!(
        stack.diff_summary(&first, &commit),
        "",
        "{QUIET_WINDOW:?} after the snapshot {first} with every file operation, the newest \
         working-copy commit {commit} must hold the same tree"
    );
    check_tree(&stack, &before_commit, &commit, &before, &expected);
    check_eq!(
        stack
            .diff_git(&before_commit, &commit, MADE_EXECUTABLE)
            .lines()
            .filter(|line| line.contains(" mode "))
            .collect::<Vec<_>>(),
        vec!["old mode 100644", "new mode 100755"],
        "jj diff --git of {MADE_EXECUTABLE} after chmod +x"
    );
    let symlink_diff = stack.diff_git(&before_commit, &commit, SYMLINK);
    check!(
        symlink_diff.contains("new file mode 120000")
            && symlink_diff
                .lines()
                .any(|line| line == format!("+{SYMLINK_TARGET}")),
        "jj diff --git of {SYMLINK} must add a symlink (mode 120000) to \
         {SYMLINK_TARGET}:\n{symlink_diff}"
    );
    check_mount(&stack, &expected);

    // The unsupported operations. Each must fail with ENOTSUP or EPERM;
    // what each did is collected, so that a wrong errno does not hide
    // whether the next snapshot still lands.
    let mut problems = Vec::new();
    let in_mount = |path: &str| stack.mount.join(path);
    let tracked = in_mount(FIFO_ON_TRACKED);
    let unlinked = match bounded(move || std::fs::remove_file(tracked)) {
        Some(Ok(())) => true,
        None => {
            problems.push(format!(
                "unlink of the tracked {FIFO_ON_TRACKED} (must work) did not return within \
                 {CALL_TIMEOUT:?}"
            ));
            false
        }
        Some(Err(err)) => {
            problems.push(format!(
                "unlink of the tracked {FIFO_ON_TRACKED} (must work) failed: {err}"
            ));
            false
        }
    };
    let (source, link) = (in_mount(MADE_EXECUTABLE), in_mount(HARD_LINK));
    let (new_fifo, tracked) = (in_mount(NEW_FIFO), in_mount(FIFO_ON_TRACKED));
    let calls: [(&str, String, &str, Call); 3] = [
        (
            "hard link",
            format!("link({MADE_EXECUTABLE}, {HARD_LINK})"),
            HARD_LINK,
            Box::new(move || std::fs::hard_link(source, link)),
        ),
        (
            "FIFO for a device node",
            format!("mkfifo({NEW_FIFO})"),
            NEW_FIFO,
            Box::new(move || mkfifo(&new_fifo)),
        ),
        (
            "FIFO on a tracked path",
            format!("mkfifo({FIFO_ON_TRACKED}) after its unlink"),
            FIFO_ON_TRACKED,
            Box::new(move || mkfifo(&tracked)),
        ),
    ];
    for (step, call, path, run) in calls {
        if path == FIFO_ON_TRACKED && !unlinked {
            // If the unlink failed, the file may still be there and mkfifo
            // would only add EEXIST; if it timed out, a late unlink would race
            // mkfifo. The test is red either way, and a late unlink can still
            // land during the snapshot check below.
            problems.push(format!(
                "{step}: {call} not tried, as the unlink did not work"
            ));
            continue;
        }
        let result = bounded(run);
        loud(&format!("{TEST}: {step}: {call}: {result:?}"));
        match result {
            None => problems.push(format!(
                "{step}: {call} did not return within {CALL_TIMEOUT:?}"
            )),
            Some(Ok(())) => problems.push(format!("{step}: {call} succeeded")),
            Some(Err(err)) => match err.raw_os_error() {
                Some(libc::EPERM | libc::EOPNOTSUPP) => {}
                Some(libc::EIO) => problems.push(format!("{step}: {call} failed with EIO: {err}")),
                _ => problems.push(format!(
                    "{step}: {call} failed with neither ENOTSUP nor EPERM: {err}"
                )),
            },
        }
        let left = in_mount(path);
        match bounded(move || std::fs::symlink_metadata(left)) {
            Some(Err(err)) if err.kind() == std::io::ErrorKind::NotFound => {}
            None => problems.push(format!(
                "{step}: the lookup of {path} afterwards did not return within {CALL_TIMEOUT:?}"
            )),
            Some(Ok(metadata)) => problems.push(format!(
                "{step}: {path} is in the mount afterwards: {:?}",
                metadata.file_type()
            )),
            Some(Err(err)) => problems.push(format!(
                "{step}: the lookup of {path} afterwards failed: {err}"
            )),
        }
    }
    // Not sh_ok: a failed write is one more problem, reported with the rest.
    let written = stack.sh(
        &format!("printf '%s' '{AFTER_BYTES}' > {AFTER}"),
        CALL_TIMEOUT,
    );
    if !written.success() {
        problems.push(format!("writing {AFTER} failed: {}", written.describe()));
    }
    let mut after = expected.clone();
    after.remove(FIFO_ON_TRACKED);
    after.insert(AFTER.to_owned(), file(AFTER_BYTES, false));

    let mut commit = String::new();
    let mut last = String::new();
    let expected_summary = summary(stack.backend, &before, &after);
    // A snapshot can catch the file created and not yet written; the next
    // one has its bytes.
    let landed = poll_until(SNAPSHOT_WAIT, || {
        commit = stack.working_copy_commit(&stack.head_operation());
        last = stack.diff_summary(&before_commit, &commit);
        last == expected_summary && stack.file_at(&commit, AFTER) == AFTER_BYTES.as_bytes()
    });
    if !landed {
        problems.push(format!(
            "no snapshot with {AFTER} and its bytes after the unsupported operations within \
             {SNAPSHOT_WAIT:?}; the latest working-copy commit {commit} changes:\n{last}"
        ));
    }
    if !problems.is_empty() {
        red(format!(
            "unsupported operations in the mount:\n{}",
            problems.join("\n")
        ));
    }
    check_tree(&stack, &before_commit, &commit, &before, &after);
    check_mount(&stack, &after);
}

/// A system call in the mount, run by [`bounded`].
type Call = Box<dyn FnOnce() -> std::io::Result<()> + Send>;

/// Runs `call`, a system call in the mount, on its own thread: `None` if it
/// has not returned within [`CALL_TIMEOUT`]. A thread left blocked in the
/// mount returns when teardown stops jjfsd.
fn bounded<T: Send + 'static>(call: impl FnOnce() -> T + Send + 'static) -> Option<T> {
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::spawn(move || sender.send(call()));
    receiver.recv_timeout(CALL_TIMEOUT).ok()
}

/// `mkfifo(path, 0o644)`.
fn mkfifo(path: &std::path::Path) -> std::io::Result<()> {
    use std::os::unix::ffi::OsStrExt as _;
    let path = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
    // SAFETY: `path` is a NUL-terminated string that outlives the call.
    if unsafe { libc::mkfifo(path.as_ptr(), 0o644) } == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

/// Waits until the working-copy commit at the backend's head differs from
/// `before_commit` by `expected_summary`. Returns that commit.
fn wait_for_tree(stack: &Stack, before_commit: &str, expected_summary: &str) -> String {
    let mut commit = String::new();
    let mut last = String::new();
    let landed = poll_until(SNAPSHOT_WAIT, || {
        commit = stack.working_copy_commit(&stack.head_operation());
        last = stack.diff_summary(before_commit, &commit);
        last == expected_summary
    });
    check!(
        landed,
        "no snapshot with every file operation within {SNAPSHOT_WAIT:?}; the latest working-copy \
         commit {commit} changes, from the fixture:\n{last}expected:\n{expected_summary}"
    );
    commit
}

/// `commit`'s tree is `expected`: every path's type and executable bit,
/// and the bytes of every file that is not as in `before`.
fn check_tree(
    stack: &Stack,
    before_commit: &str,
    commit: &str,
    before: &BTreeMap<String, Node>,
    expected: &BTreeMap<String, Node>,
) {
    let expected_entries: Vec<String> = expected
        .iter()
        .map(|(path, node)| match node {
            Node::File { executable, .. } => format!("{path}|file|{executable}"),
            Node::Symlink { .. } => format!("{path}|symlink|false"),
            Node::Other { .. } => unreachable!("trees hold files and symlinks"),
        })
        .collect();
    let entries = stack.tree_entries(commit);
    let missing: Vec<&String> = expected_entries
        .iter()
        .filter(|entry| !entries.contains(entry))
        .collect();
    let unexpected: Vec<&String> = entries
        .iter()
        .filter(|entry| !expected_entries.contains(entry))
        .collect();
    check!(
        missing.is_empty() && unexpected.is_empty(),
        "paths, types and executable bits (path|type|executable) in the snapshot {commit}:\n  \
         seen, not expected: {unexpected:?}\n  expected, not seen: {missing:?}"
    );
    check_eq!(
        stack.diff_summary(before_commit, commit),
        summary(stack.backend, before, expected),
        "the snapshot {commit} against the fixture"
    );
    for (path, node) in expected {
        if before.get(path) == Some(node) {
            continue;
        }
        if let Node::File { sha256, .. } = node {
            check_eq!(
                fixture::sha256_hex(&stack.file_at(commit, path)),
                *sha256,
                "SHA-256 of {path} in the snapshot {commit}"
            );
        }
    }
}

/// The mount holds exactly `expected`: every file and symlink, its type,
/// executable bit, bytes and target. Directories other than `.jj` are not
/// compared; `REMOVED_DIR` must be gone.
fn check_mount(stack: &Stack, expected: &BTreeMap<String, Node>) {
    // `-printf ''` for directories: they are not compared.
    let listing = stack.sh_ok(
        "find . -path ./.jj -prune -o -type d -printf '' -o -type f -printf 'f|%P|%m\\n' -o -type \
         l -printf 'l|%P|%l\\n' -o -printf 'o|%P|%y\\n'",
    );
    let hashes =
        stack.sh_ok("find . -path ./.jj -prune -o -type f -printf '%P\\0' | xargs -0 sha256sum --");
    let hashes: BTreeMap<&str, &str> = hashes
        .lines()
        .filter_map(|line| line.split_once("  "))
        .map(|(hash, path)| (path, hash))
        .collect();
    let mut seen = BTreeMap::new();
    for line in listing.lines() {
        let mut fields = line.splitn(3, '|');
        let (Some(kind), Some(path), Some(rest)) = (fields.next(), fields.next(), fields.next())
        else {
            panic!("unexpected find line {line:?}");
        };
        let node = match kind {
            "f" => Node::File {
                sha256: hashes.get(path).copied().unwrap_or_default().to_owned(),
                executable: u32::from_str_radix(rest, 8).unwrap() & 0o100 != 0,
            },
            "l" => Node::Symlink {
                target: rest.to_owned(),
            },
            _ => Node::Other {
                find_type: rest.to_owned(),
            },
        };
        seen.insert(path.to_owned(), node);
    }
    let mut differences = Vec::new();
    for (path, node) in expected {
        match seen.get(path) {
            Some(found) if found == node => {}
            found => differences.push(format!("{path}: {found:?}, expected {node:?}")),
        }
    }
    for (path, node) in &seen {
        if !expected.contains_key(path) {
            differences.push(format!("{path}: {node:?}, expected nothing"));
        }
    }
    check!(
        differences.is_empty(),
        "the mount differs from the snapshot:\n{}",
        differences.join("\n")
    );
    let removed = stack.sh(
        &format!("stat -c %F -- {REMOVED_DIR} 2>&1"),
        Duration::from_secs(30),
    );
    check!(
        removed.stdout_str().contains("No such file or directory"),
        "{REMOVED_DIR} is in the mount after rmdir: {}",
        removed.stdout_str().trim()
    );
}
