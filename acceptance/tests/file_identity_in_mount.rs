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

//! File identity in the mount survives a background snapshot and `jj new`:
//! the inode number, mtime, size and mode of every path in [`PATHS`]
//! (files of each kind, directories and the mount's root), by `lstat` and,
//! but for the root, by the inode number its parent's listing gives, which
//! comes from jjfsd even while the kernel caches the attributes. Then a
//! handle is opened on [`fixture::paths::GUIDE`] for appending, and
//! [`fixture::paths::LIB`] is saved; once the backend has a snapshot of the
//! save (jj-daemon's own, no jj command runs), `jj new` (same tree) and
//! `jj describe -m` run in the mount.
//!
//! Recorded again: every inode number is unchanged, and so are the mode of
//! every path and the mtime and size of every path but the saved file,
//! whose mtime changed and whose size is the saved bytes'. The handle
//! opened before the snapshot then appends, and the backend's next
//! snapshot, in `jj new`'s change, holds the appended bytes. No system call
//! fails (EIO or ESTALE among others) or takes longer than
//! [`CALL_TIMEOUT`].

use std::collections::BTreeMap;
use std::fs::File;
use std::os::unix::fs::DirEntryExt as _;
use std::os::unix::fs::MetadataExt as _;
use std::path::Path;
use std::time::Duration;

use jj_acceptance::Backend;
use jj_acceptance::Stack;
use jj_acceptance::check;
use jj_acceptance::check_eq;
use jj_acceptance::fixture::paths;
use jj_acceptance::process::poll_until;
use jj_acceptance::red;
use jj_acceptance::run_test;

use crate::checkout_in_mount::CALL_TIMEOUT;
use crate::checkout_in_mount::bounded;
use crate::checkout_in_mount::describe;

const TEST: &str = "file_identity_in_mount";
/// The recorded paths; `""` is the mount's root.
const PATHS: &[&str] = &[
    "",
    "src",
    "docs",
    "bin",
    "many",
    paths::README,
    paths::LIB,
    paths::GUIDE,
    paths::RUN,
    paths::EMPTY,
    paths::BIG,
    paths::LINK,
];
const SAVED: &str = "pub fn answer() -> u32 {\n    47\n}\n";
const APPENDED: &str = "appended through a handle opened before the snapshot\n";
const MESSAGE: &str = "identity";
/// jj-daemon snapshots a dirty mount within 2 s; the rest is margin.
const SNAPSHOT_WAIT: Duration = Duration::from_secs(10);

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

/// What identifies a path, as `lstat` and its parent's listing show it.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Identity {
    ino: u64,
    /// The inode number in the parent's listing; `None` for the root.
    listed_ino: Option<u64>,
    /// Seconds and nanoseconds.
    mtime: (i64, i64),
    size: u64,
    mode: u32,
}

/// Calls `call` on its own thread; an error or no return within
/// [`CALL_TIMEOUT`] is red.
#[track_caller]
fn call<T: Send + 'static>(
    what: &str,
    f: impl FnOnce() -> std::io::Result<T> + Send + 'static,
) -> T {
    match bounded(f) {
        None => red(format!("{what} did not return within {CALL_TIMEOUT:?}")),
        Some(Err(err)) => red(format!("{what} failed: {}", describe(&err))),
        Some(Ok(value)) => value,
    }
}

fn record(mount: &Path) -> BTreeMap<&'static str, Identity> {
    PATHS
        .iter()
        .map(|&path| {
            let full = mount.join(path);
            let meta = call(&format!("lstat of {path:?}"), move || {
                std::fs::symlink_metadata(full)
            });
            let listed_ino = (!path.is_empty()).then(|| {
                let (parent, name) = path.rsplit_once('/').unwrap_or(("", path));
                let dir = mount.join(parent);
                let entries = call(&format!("listing of {parent:?}"), move || {
                    std::fs::read_dir(dir)?
                        .map(|entry| entry.map(|entry| (entry.file_name(), entry.ino())))
                        .collect::<std::io::Result<Vec<_>>>()
                });
                entries
                    .iter()
                    .find(|(entry, _)| entry == name)
                    .map(|(_, ino)| *ino)
                    .unwrap_or_else(|| red(format!("the listing of {parent:?} lacks {name}")))
            });
            let identity = Identity {
                ino: meta.ino(),
                listed_ino,
                mtime: (meta.mtime(), meta.mtime_nsec()),
                size: meta.size(),
                mode: meta.mode(),
            };
            (path, identity)
        })
        .collect()
}

/// Waits until the backend's working-copy commit holds `bytes` at `path`;
/// returns the commit.
fn wait_for_snapshot(stack: &Stack, path: &str, bytes: &str, what: &str) -> String {
    let mut commit = String::new();
    let mut seen = Vec::new();
    let landed = poll_until(SNAPSHOT_WAIT, || {
        commit = stack.working_copy_commit(&stack.head_operation());
        seen = stack.file_at(&commit, path);
        seen == bytes.as_bytes()
    });
    check!(
        landed,
        "no snapshot of {what} in the backend within {SNAPSHOT_WAIT:?}; last working-copy commit \
         {commit} has {:?} at {path}",
        String::from_utf8_lossy(&seen)
    );
    commit
}

fn body(backend: Backend) {
    let stack = Stack::start(backend);
    let mount = stack.mount.clone();
    let guide = stack.sh_ok(&format!("cat {}", paths::GUIDE));
    let before = record(&mount);

    let full = mount.join(paths::GUIDE);
    let handle: File = call("opening docs/guide.md for appending", move || {
        std::fs::OpenOptions::new().append(true).open(full)
    });

    stack.sh_ok(&format!("printf '%s' '{SAVED}' > {}", paths::LIB));
    wait_for_snapshot(&stack, paths::LIB, SAVED, "the save");
    for args in [&["new"][..], &["describe", "-m", MESSAGE]] {
        let output = stack.jj(args).no_timeout();
        check!(
            output.success(),
            "jj {} in the mount: {}",
            args.join(" "),
            output.describe()
        );
    }
    let change = stack.jj(&["log", "--no-graph", "-r", "@", "-T", "change_id"]);
    check!(
        change.success(),
        "jj log -r @ in the mount: {}",
        change.describe()
    );
    let change = change.stdout_str();

    let after = record(&mount);
    for path in PATHS {
        let (old, new) = (before[path], after[path]);
        check_eq!(
            (new.ino, new.listed_ino),
            (old.ino, old.listed_ino),
            "the inode number of {path:?} (lstat, listing) must survive the snapshot and jj new"
        );
        check_eq!(new.mode, old.mode, "the mode of {path:?}");
        if *path == paths::LIB {
            check!(
                new.mtime != old.mtime,
                "the mtime of the saved {path} must change; it stays {:?}",
                old.mtime
            );
            check_eq!(new.size, SAVED.len() as u64, "the size of the saved {path}");
        } else {
            check_eq!(
                (new.mtime, new.size),
                (old.mtime, old.size),
                "the mtime and size of {path:?}, which nothing wrote, must not change"
            );
        }
    }

    call(
        "appending through the handle opened before the snapshot",
        move || {
            use std::io::Write as _;
            let mut handle = handle;
            handle.write_all(APPENDED.as_bytes())
        },
    );
    let commit = wait_for_snapshot(
        &stack,
        paths::GUIDE,
        &format!("{guide}{APPENDED}"),
        "the append through the handle opened before the snapshot",
    );
    check_eq!(
        stack.log_template(&commit, "change_id"),
        vec![change],
        "the append must land in jj new's change"
    );
}
