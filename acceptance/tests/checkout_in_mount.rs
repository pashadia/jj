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

//! A checkout to another tree changes what the mount shows, at once, even
//! where the kernel had cached the old tree.
//!
//! One script in the mount changes the fixture tree T0 into T1, and the
//! test waits until the working-copy commit (W1) holds T1. Relative to T0,
//! T1 adds a file and removes one, gives `src/lib.rs` longer bytes and
//! `bin/run.sh` other bytes of the same length, sets `README.md`'s
//! executable bit (its only change), removes `docs/`, adds `newdir/` and
//! retargets `link-to-readme`. Round 1 runs `jj new <fixture commit>` (T1
//! to T0), round 2 `jj edit <W1>` (T0 and round 1's new file to T1).
//!
//! Before each jj command the kernel's cache is warmed on the current tree:
//! `stat` of every path, every directory listed with `stat` of its entries,
//! every file read and every symlink resolved, every handle closed. Last,
//! every path of the new tree that is not in the current one is looked up
//! and must give ENOENT, which leaves a negative entry for it or, under a
//! directory the checkout adds (`newdir/inner.txt`), for that directory
//! only; that entry is the one the checkout must drop. jjfsd lets the
//! kernel keep entries and attributes for an hour and negative entries for
//! 1 s (`AdapterConfig` in jj-vfs's `crates/core_vfs/src/fuser_adapter.rs`
//! at the pin), so those lookups come right before the jj command, after a
//! pause of 1.1 s that lets older negative entries expire. After it (and
//! round 2's append) the same paths are looked up before any other check of
//! the mount, and each must exist.
//!
//! Those lookups test the checkout only if the kernel still held the
//! negative entries then, so the test checks that it did, whatever jjfsd's
//! timeout. jjfsd logs every FUSE request
//! ([`launch::JJFSD_LOG_REQUESTS`]). Right before the ENOENT lookups the
//! test stats [`PROBE`], a name no tree has, and the log must show a lookup
//! of the probe and of each name those lookups found absent: every negative
//! entry is new, and none is older than the probe's. Right after the
//! lookups that follow the jj command the probe is stat'ed again, and the
//! log must show no further lookup of it: the kernel still held its entry,
//! so it held the others too. Either check failing is a harness error, not
//! red. One exception: if [`NEGATIVE_TTL`] or more passed from the first
//! ENOENT lookup to the probe's second `stat` (a slow jj command on a
//! loaded machine; on CI a `jj new` that usually takes 0.12 s once took
//! 1.24 s), the probe's entry may simply have expired, and the attempt
//! proves nothing either way. The whole test then runs again on a fresh
//! stack, up to [`ATTEMPTS`] times, and fails as a harness error only if
//! no attempt could observe the negative entries. A longer timeout would
//! avoid this, but jjfsd at the pin has no way to set it.
//!
//! jjfsd serves files with `FOPEN_KEEP_CACHE` and
//! without `FUSE_AUTO_INVAL_DATA`, so the cached pages of `bin/run.sh`,
//! whose size does not change, go only if the checkout invalidates them.
//!
//! After the jj command, which must succeed:
//!
//! * The mount shows exactly the new tree: every path of the old or the
//!   new tree is looked up; one not in the new tree must give ENOENT; the
//!   others have the new type, size, executable bit, bytes and symlink
//!   target; every directory lists exactly its new entries (and `.jj` at
//!   the root). Any other error, EIO or a failed directory entry included,
//!   is red.
//! * `jj status` makes no operation, and its changes block is exactly the
//!   working-copy commit's changes.
//! * A file written afterwards lands in the new working-copy commit: after
//!   `jj new` a new commit on the fixture commit that adds only that file;
//!   after `jj edit` W1 itself.
//!
//! `O_APPEND` across a checkout, in round 2: `src/lib.rs` is opened with
//! `O_APPEND` after the warm-up, while the kernel holds T0's shorter size,
//! and written right after `jj edit`, before anything looks the file up
//! again. jjfsd does not use the writeback cache, so the kernel takes the
//! offset of an `O_APPEND` write from its cached size, and the checkout
//! only marks that size stale. The file must hold T1's bytes and then the
//! appended ones: jjfsd writes an append at the end of the file as it
//! knows it, as jj-vfs's own test `an_append_after_a_checkout_lands_at_the_end`
//! (`crates/jjfsd/tests/write_mount.rs` at the pin) requires.
//!
//! Every system call in the mount runs on its own thread and fails the test
//! if it has not returned within [`CALL_TIMEOUT`].

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;
use std::time::Instant;

use jj_acceptance::Backend;
use jj_acceptance::Stack;
use jj_acceptance::check;
use jj_acceptance::check_eq;
use jj_acceptance::fixture;
use jj_acceptance::fixture::Kind;
use jj_acceptance::launch;
use jj_acceptance::process::poll_until;
use jj_acceptance::red;
use jj_acceptance::red::loud;
use jj_acceptance::run_test;
use jj_acceptance::stack::SNAPSHOT_INTERVAL;
use jj_acceptance::stack::WORKSPACE_NAME;

const TEST: &str = "checkout_in_mount";
const ADDED: &str = "src/added.rs";
const ADDED_BYTES: &str = "pub fn added() {}\n";
const REMOVED: &str = fixture::paths::EMPTY;
const CHANGED: &str = fixture::paths::LIB;
const CHANGED_BYTES: &str = "pub fn answer() -> u32 {\n    4242 // longer after the change\n}\n";
const EXECUTABLE: &str = fixture::paths::README;
/// Other bytes of the same length; still executable.
const SAME_SIZE: &str = fixture::paths::RUN;
const SAME_SIZE_BYTES: &str = "#!/bin/sh\necho RUN\n";
const REMOVED_DIR: &str = "docs";
const ADDED_DIR: &str = "newdir";
const ADDED_IN_DIR: &str = "newdir/inner.txt";
const ADDED_IN_DIR_BYTES: &str = "inner\n";
const SYMLINK: &str = fixture::paths::LINK;
const SYMLINK_TARGET: &str = "src/lib.rs";
/// Written after the checkout of round 1 and of round 2.
const AFTER_NEW: &str = "after-new.txt";
const AFTER_EDIT: &str = "after-edit.txt";
const AFTER_BYTES: &str = "written after the checkout\n";
/// Appended to `src/lib.rs` through a handle opened before `jj edit`.
const APPENDED: &str = "// appended after the checkout\n";
/// Every system call in the mount must return within this.
pub(crate) const CALL_TIMEOUT: Duration = Duration::from_secs(30);
/// How long jjfsd lets the kernel keep a negative entry, at the pin.
const NEGATIVE_TTL: Duration = Duration::from_secs(1);
/// Added to [`NEGATIVE_TTL`] before [`warm`]'s ENOENT lookups.
const NEGATIVE_MARGIN: Duration = Duration::from_millis(100);
/// A name at the root that no tree has: the probe of negative entries.
const PROBE: &str = "never-created.txt";
/// How many times the test runs, each on a fresh stack, while the jj
/// command takes so long that the negative entries may have expired.
const ATTEMPTS: u32 = 3;
/// For a snapshot to land: two throttle intervals and margin.
const SNAPSHOT_WAIT: Duration = SNAPSHOT_INTERVAL
    .saturating_mul(2)
    .saturating_add(Duration::from_secs(6));

/// What a path is, as the mount must show it.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Node {
    File {
        sha256: String,
        size: u64,
        executable: bool,
    },
    Symlink(String),
    Dir,
}

/// Path (relative to the mount; directories included, the root not) to
/// what it is.
type Tree = BTreeMap<String, Node>;

fn file(bytes: &str, executable: bool) -> Node {
    Node::File {
        sha256: fixture::sha256_hex(bytes.as_bytes()),
        size: bytes.len() as u64,
        executable,
    }
}

/// T0: the fixture.
fn fixture_tree() -> Tree {
    fixture::manifest()
        .into_iter()
        .map(|(path, entry)| {
            let node = match &entry.kind {
                Kind::File => Node::File {
                    sha256: entry.sha256.clone(),
                    size: entry.size,
                    executable: entry.executable(),
                },
                Kind::Symlink { target } => Node::Symlink(target.clone()),
                Kind::Dir => Node::Dir,
            };
            (path, node)
        })
        .collect()
}

/// T1: T0 with the changes of the module doc.
fn changed_tree() -> Tree {
    let mut tree = fixture_tree();
    tree.insert(ADDED.to_owned(), file(ADDED_BYTES, false));
    tree.remove(REMOVED);
    tree.insert(CHANGED.to_owned(), file(CHANGED_BYTES, false));
    let Some(Node::File { executable, .. }) = tree.get_mut(EXECUTABLE) else {
        panic!("{EXECUTABLE} is no file in the fixture");
    };
    *executable = true;
    tree.insert(SAME_SIZE.to_owned(), file(SAME_SIZE_BYTES, true));
    tree.retain(|path, _| path != REMOVED_DIR && !path.starts_with(&format!("{REMOVED_DIR}/")));
    tree.insert(ADDED_DIR.to_owned(), Node::Dir);
    tree.insert(ADDED_IN_DIR.to_owned(), file(ADDED_IN_DIR_BYTES, false));
    tree.insert(SYMLINK.to_owned(), Node::Symlink(SYMLINK_TARGET.to_owned()));
    tree
}

/// The script that changes T0 into T1 in the mount.
fn changes_script() -> String {
    format!(
        "set -e\nprintf '%s' '{ADDED_BYTES}' > {ADDED}\nrm -- {REMOVED}\nprintf '%s' \
         '{CHANGED_BYTES}' > {CHANGED}\nchmod +x -- {EXECUTABLE}\nprintf '%s' '{SAME_SIZE_BYTES}' \
         > {SAME_SIZE}\nrm -r -- {REMOVED_DIR}\nmkdir -- {ADDED_DIR}\nprintf '%s' \
         '{ADDED_IN_DIR_BYTES}' > {ADDED_IN_DIR}\nln -sfn -- {SYMLINK_TARGET} {SYMLINK}\n"
    )
}

/// `jj diff --summary` from the fixture commit to T1, with the files
/// `extra` added.
fn changed_summary(extra: &[&str]) -> String {
    let mut lines = vec![
        (ADDED, 'A'),
        (REMOVED, 'D'),
        (CHANGED, 'M'),
        (EXECUTABLE, 'M'),
        (SAME_SIZE, 'M'),
        ("docs/guide.md", 'D'),
        (ADDED_IN_DIR, 'A'),
        (SYMLINK, 'M'),
    ];
    lines.extend(extra.iter().map(|path| (*path, 'A')));
    lines.sort_unstable();
    lines
        .into_iter()
        .map(|(path, letter)| format!("{letter} {path}"))
        .map(|line| line + "\n")
        .collect()
}

#[test]
fn local() {
    run_test(TEST, "local", Backend::Local.needs(), || {
        attempts(Backend::Local);
    });
}

#[test]
fn server() {
    run_test(TEST, "server", Backend::Server.needs(), || {
        attempts(Backend::Server);
    });
}

/// Runs [`body`], each time on a fresh stack, until an attempt observes the
/// negative entries, at most [`ATTEMPTS`] times.
fn attempts(backend: Backend) {
    let mut reasons = Vec::new();
    for attempt in 1..=ATTEMPTS {
        match body(backend) {
            Ok(()) => return,
            Err(reason) => {
                loud(&format!(
                    "{TEST}: attempt {attempt} of {ATTEMPTS} could not observe the negative \
                     entries; {reason}"
                ));
                reasons.push(reason);
            }
        }
    }
    panic!(
        "cannot test negative entries: none of {ATTEMPTS} attempts could observe them:\n{}",
        reasons.join("\n")
    );
}

/// The test on a fresh stack: `Err` if it could not observe the negative
/// entries, as [`check_mount`] says.
fn body(backend: Backend) -> Result<(), String> {
    let stack = Stack::start_logging_requests(backend);
    let t0 = fixture_tree();
    let t1 = changed_tree();
    let workspace = format!("{WORKSPACE_NAME}@");

    // T1, through the mount.
    stack.sh_ok(&changes_script());
    let t1_summary = changed_summary(&[]);
    let w1_commit = wait_for_working_copy(&stack, "the changes to T1", |commit| {
        stack.diff_summary(&stack.fixture_commit, commit) == t1_summary
            && stack.file_at(commit, CHANGED) == CHANGED_BYTES.as_bytes()
            && stack.file_at(commit, SAME_SIZE) == SAME_SIZE_BYTES.as_bytes()
            && stack.file_at(commit, ADDED) == ADDED_BYTES.as_bytes()
            && stack.file_at(commit, ADDED_IN_DIR) == ADDED_IN_DIR_BYTES.as_bytes()
    });
    let w1 = stack.log_template(&w1_commit, "change_id").concat();
    check_mount(
        &stack,
        &t1,
        &t0,
        "after the changes, before any checkout",
        None,
    )?;

    // Round 1: jj new <fixture commit>, from T1 to T0.
    let negative = warm(&stack, &t1, &t0);
    let fixture_commit = stack.fixture_commit.clone();
    run_jj(&stack, &["new", &fixture_commit]);
    let head = stack.head_operation();
    check_mount(
        &stack,
        &t0,
        &t1,
        "right after `jj new` to the fixture commit",
        Some(&negative),
    )?;
    check_status(&stack, &head, "after `jj new`");
    write_after(&stack, AFTER_NEW);
    let round1 = format!("A {AFTER_NEW}\n");
    let commit = wait_for_working_copy(&stack, "the write after `jj new`", |commit| {
        stack.diff_summary(&fixture_commit, commit) == round1
            && stack.file_at(commit, AFTER_NEW) == AFTER_BYTES.as_bytes()
    });
    check_eq!(
        stack.log_template(&commit, "parents.map(|c| c.commit_id()).join(\" \")"),
        vec![fixture_commit.clone()],
        "the parents of the working-copy commit after `jj new {fixture_commit}`"
    );
    check!(
        stack.log_template(&commit, "change_id").concat() != w1,
        "after `jj new`, the write landed in W1 ({w1}), not in a new commit"
    );

    // Round 2: jj edit <W1>, from T0 and the new file back to T1; a handle
    // opened with O_APPEND before it is written right after it.
    let mut before_edit = t0.clone();
    before_edit.insert(AFTER_NEW.to_owned(), file(AFTER_BYTES, false));
    let negative = warm(&stack, &before_edit, &t1);
    let path = stack.mount.join(CHANGED);
    let appender = match bounded(move || std::fs::OpenOptions::new().append(true).open(path)) {
        None => red(format!(
            "opening {CHANGED} with O_APPEND did not return within {CALL_TIMEOUT:?}"
        )),
        Some(Err(err)) => red(format!(
            "opening {CHANGED} with O_APPEND failed: {}",
            describe(&err)
        )),
        Some(Ok(appender)) => appender,
    };
    run_jj(&stack, &["edit", &w1]);
    // Observed outside the mount: the kernel's stale size of src/lib.rs
    // survives for the append.
    let edit_head = stack.head_operation();
    match bounded(move || {
        use std::io::Write as _;
        let mut appender = appender;
        appender.write_all(APPENDED.as_bytes())
    }) {
        None => red(format!(
            "an O_APPEND write to {CHANGED}, opened before `jj edit`, did not return within \
             {CALL_TIMEOUT:?}"
        )),
        Some(Err(err)) => red(format!(
            "an O_APPEND write to {CHANGED}, opened before `jj edit`, failed: {}",
            describe(&err)
        )),
        Some(Ok(())) => {}
    }
    let appended = format!("{CHANGED_BYTES}{APPENDED}");
    let seen = read_bytes(&stack.mount.join(CHANGED), CHANGED);
    check_eq!(
        String::from_utf8_lossy(&seen),
        appended,
        "{CHANGED} after an O_APPEND write, right after `jj edit`, through a handle opened before \
         it: T1's bytes and then the appended ones"
    );
    let mut t1_appended = t1.clone();
    t1_appended.insert(CHANGED.to_owned(), file(&appended, false));
    check_mount(
        &stack,
        &t1_appended,
        &before_edit,
        "right after `jj edit` to W1 and the append",
        Some(&negative),
    )?;
    // After `jj edit` the working-copy commit is W1 itself; a snapshot
    // before the append that changed the tree would have rewritten it.
    check_eq!(
        stack.working_copy_commit(&edit_head),
        w1_commit,
        "the working-copy commit right after `jj edit {w1}`"
    );
    // The append is a change to snapshot: exactly one operation after
    // `jj edit`'s, changing only src/lib.rs.
    let appended_commit = wait_for_working_copy(&stack, "the append after `jj edit`", |commit| {
        stack.file_at(commit, CHANGED) == appended.as_bytes()
    });
    let head = stack.head_operation();
    check_eq!(
        stack.working_copy_commit(&head),
        appended_commit,
        "the working-copy commit at the head right after the append landed"
    );
    check_eq!(
        stack.operations_since(&edit_head, &head).len(),
        1,
        "operations between `jj edit`'s and the append's snapshot (the snapshot included)"
    );
    check_eq!(
        stack.diff_summary(&stack.working_copy_commit(&edit_head), &appended_commit),
        format!("M {CHANGED}\n"),
        "the append's snapshot against the working-copy commit `jj edit` left"
    );
    check_status(&stack, &head, "after `jj edit` and the append");
    write_after(&stack, AFTER_EDIT);
    let round2 = changed_summary(&[AFTER_EDIT]);
    let commit = wait_for_working_copy(&stack, "the writes after `jj edit`", |commit| {
        stack.diff_summary(&fixture_commit, commit) == round2
            && stack.file_at(commit, CHANGED) == appended.as_bytes()
            && stack.file_at(commit, AFTER_EDIT) == AFTER_BYTES.as_bytes()
    });
    check_eq!(
        stack.log_template(&commit, "change_id").concat(),
        w1,
        "the change of the working-copy commit after `jj edit {w1}`"
    );
    check_eq!(
        stack.log_template(&workspace, "commit_id"),
        vec![commit],
        "{workspace} at the head"
    );
    Ok(())
}

/// Runs `jj args` in the mount; it must succeed.
fn run_jj(stack: &Stack, args: &[&str]) {
    let output = stack.jj(args).no_timeout();
    check!(
        output.success(),
        "jj {} in the mount: {}",
        args.join(" "),
        output.describe()
    );
    loud(&format!(
        "{TEST}: jj {} took {:?}",
        args.join(" "),
        output.elapsed
    ));
}

/// `jj status` in the mount, with `head` the head operation taken right
/// after the checkout (or after the last change to snapshot): it makes no
/// operation, so none was made since `head` either, and the block before
/// its "Working copy  (@)" line is exactly the working-copy commit's
/// changes.
fn check_status(stack: &Stack, head: &str, when: &str) {
    let commit = stack.working_copy_commit(head);
    let output = stack.jj(&["status"]).no_timeout();
    check!(
        output.success(),
        "jj status in the mount {when}: {}",
        output.describe()
    );
    let stdout = output.stdout_str();
    check_eq!(
        stack.head_operation(),
        head,
        "the head operation after jj status in the mount {when}: an operation since the \
         checkout's (or jj status found a change to snapshot); it printed:\n{stdout}"
    );
    let Some(anchor) = stdout.find("\nWorking copy  (@)") else {
        red(format!(
            "jj status in the mount {when} printed no \"Working copy  (@)\" line:\n{stdout}"
        ))
    };
    let changes = stack.changes_in(&commit);
    let expected = if changes.is_empty() {
        "The working copy has no changes.\n".to_owned()
    } else {
        format!("Working copy changes:\n{changes}")
    };
    check_eq!(
        &stdout[..=anchor],
        expected,
        "the changes block of jj status in the mount {when}; it printed:\n{stdout}"
    );
}

/// Writes `path` with [`AFTER_BYTES`] in the mount.
fn write_after(stack: &Stack, path: &str) {
    let full = stack.mount.join(path);
    match bounded(move || std::fs::write(full, AFTER_BYTES)) {
        None => red(format!(
            "writing {path} did not return within {CALL_TIMEOUT:?}"
        )),
        Some(Err(err)) => red(format!("writing {path} failed: {}", describe(&err))),
        Some(Ok(())) => {}
    }
}

/// Waits until the newest working-copy commit satisfies `landed`; returns
/// it.
fn wait_for_working_copy(stack: &Stack, what: &str, landed: impl Fn(&str) -> bool) -> String {
    let started = Instant::now();
    let mut commit = String::new();
    let found = poll_until(SNAPSHOT_WAIT, || {
        commit = stack.working_copy_commit(&stack.head_operation());
        landed(&commit)
    });
    check!(
        found,
        "no snapshot with {what} within {SNAPSHOT_WAIT:?}; the newest working-copy commit \
         {commit} changes from the fixture commit:\n{}",
        stack.diff_summary(&stack.fixture_commit, &commit)
    );
    loud(&format!(
        "{TEST}: {what} landed after {:?}",
        started.elapsed()
    ));
    commit
}

/// Reads `path` (named `name`) within [`CALL_TIMEOUT`].
fn read_bytes(path: &Path, name: &str) -> Vec<u8> {
    let path = path.to_owned();
    match bounded(move || std::fs::read(path)) {
        None => red(format!(
            "reading {name} did not return within {CALL_TIMEOUT:?}"
        )),
        Some(Err(err)) => red(format!("reading {name} failed: {}", describe(&err))),
        Some(Ok(bytes)) => bytes,
    }
}

/// Fills the kernel's cache with `tree`: `stat` of every path, a listing of
/// every directory with `stat` of its entries, the bytes of every file and
/// the target of every symlink. Every handle is closed afterwards. Last,
/// every path of `next` that is not in `tree` must give ENOENT, so the
/// kernel holds a negative entry for it (or for an absent parent); these
/// expire after [`NEGATIVE_TTL`] at the pin, so the checkout must follow at
/// once. Right before those lookups [`PROBE`] is stat'ed; jjfsd's log must
/// show a lookup of it and of each name they found absent (a harness error
/// otherwise), so that no entry they left is older than the probe's.
fn warm(stack: &Stack, tree: &Tree, next: &Tree) -> Negative {
    let mount = stack.mount.clone();
    let log_path = stack.jjfsd_log().to_owned();
    let paths: Vec<String> = tree.keys().cloned().collect();
    let absent: Vec<String> = next
        .keys()
        .filter(|path| !tree.contains_key(*path))
        .cloned()
        .collect();
    let looked_up = absent.clone();
    let result = bounded(move || -> Result<(Instant, usize), String> {
        let at = |path: &str| -> PathBuf {
            if path.is_empty() {
                mount.clone()
            } else {
                mount.join(path)
            }
        };
        for path in std::iter::once("").chain(paths.iter().map(String::as_str)) {
            let full = at(path);
            let what = |err: std::io::Error| format!("{path:?}: {}", describe(&err));
            let meta = std::fs::symlink_metadata(&full).map_err(what)?;
            if meta.is_dir() {
                for entry in std::fs::read_dir(&full).map_err(what)? {
                    let entry = entry.map_err(what)?;
                    std::fs::symlink_metadata(entry.path()).map_err(what)?;
                }
            } else if meta.is_symlink() {
                std::fs::read_link(&full).map_err(what)?;
            } else {
                std::fs::read(&full).map_err(what)?;
            }
        }
        // Older negative entries (from earlier checks) expire, so these
        // lookups reach jjfsd and `first` bounds every entry they leave.
        std::thread::sleep(NEGATIVE_TTL + NEGATIVE_MARGIN);
        let log_from = log_len(&log_path);
        let first = Instant::now();
        match std::fs::symlink_metadata(at(PROBE)) {
            Err(err) if err.raw_os_error() == Some(libc::ENOENT) => {}
            other => {
                return Err(format!(
                    "{PROBE:?}, in no tree: {other:?} instead of ENOENT"
                ));
            }
        }
        for path in &absent {
            match std::fs::symlink_metadata(at(path)) {
                Err(err) if err.raw_os_error() == Some(libc::ENOENT) => {}
                Err(err) => {
                    return Err(format!(
                        "{path:?}, not yet there: {} instead of ENOENT",
                        describe(&err)
                    ));
                }
                Ok(meta) => {
                    return Err(format!(
                        "{path:?}, not yet there: already a {:?}",
                        meta.file_type()
                    ));
                }
            }
        }
        Ok((first, log_from))
    });
    let (first, log_from) = match result {
        None => red(format!(
            "warming the kernel's cache did not finish within {CALL_TIMEOUT:?}"
        )),
        Some(Err(err)) => red(format!("warming the kernel's cache: {err}")),
        Some(Ok(found)) => found,
    };
    let log = read_log_from(stack.jjfsd_log(), log_from);
    let mut names: BTreeSet<&str> = looked_up
        .iter()
        .map(|path| first_absent_name(tree, path))
        .collect();
    names.insert(PROBE);
    let missed: Vec<&str> = names
        .into_iter()
        .filter(|name| launch::logged_lookups(&log, name) == 0)
        .collect();
    assert!(
        missed.is_empty(),
        "cannot test negative entries: jjfsd logged no lookup of {missed:?} during the warm-up's \
         ENOENT lookups, so the kernel answered them from entries older than the probe's \
         ({PROBE}), which may expire first. jjfsd's negative entries may last longer than the \
         {:?} pause, so entries the earlier checks left survived it",
        NEGATIVE_TTL + NEGATIVE_MARGIN
    );
    Negative {
        first,
        paths: looked_up,
        log_to: log_len(stack.jjfsd_log()),
    }
}

/// The name a lookup of `path` finds absent when the mount shows `tree`:
/// that of its first component not in `tree`.
fn first_absent_name<'a>(tree: &Tree, path: &'a str) -> &'a str {
    let mut end = 0;
    for part in path.split('/') {
        end += part.len();
        if !tree.contains_key(&path[..end]) {
            return part;
        }
        end += 1;
    }
    panic!("{path} is in the tree")
}

/// The length of the log at `path`, in bytes.
fn log_len(path: &Path) -> usize {
    std::fs::metadata(path).map_or(0, |meta| meta.len() as usize)
}

/// The log at `path` from byte `from` on.
fn read_log_from(path: &Path, from: usize) -> String {
    let bytes = std::fs::read(path).unwrap_or_else(|err| panic!("{}: {err}", path.display()));
    String::from_utf8_lossy(bytes.get(from..).unwrap_or_default()).into_owned()
}

/// The negative entries [`warm`] left: the paths it found absent, and when
/// the first of those lookups was issued. A nested path can reuse its
/// parent's negative entry, whose TTL started then.
struct Negative {
    first: Instant,
    paths: Vec<String>,
    /// The length of jjfsd's log after the warm-up.
    log_to: usize,
}

/// The mount shows exactly `expected`: every path of `expected` or
/// `previous` is looked up; one not in `expected` must give ENOENT; the
/// others must have `expected`'s type, size, executable bit, bytes and
/// target, and every directory must list exactly its entries in
/// `expected` (and `.jj` at the root).
///
/// With `negative`, the paths [`warm`] found absent are looked up first,
/// and each must exist. Right after them [`PROBE`] is stat'ed again, and
/// jjfsd's log must show no lookup of it since the warm-up: else the
/// kernel no longer held the probe's negative entry, so it may not have
/// held the others at these lookups. If [`NEGATIVE_TTL`] or more passed
/// from the warm-up's first ENOENT lookup to that `stat`, the entry may
/// have expired: `Err`, this attempt could not observe the negative
/// entries. Sooner, the test fails as a harness error.
fn check_mount(
    stack: &Stack,
    expected: &Tree,
    previous: &Tree,
    when: &str,
    negative: Option<&Negative>,
) -> Result<(), String> {
    let mount = stack.mount.clone();
    let expected = expected.clone();
    let previous = previous.clone();
    let added: Vec<String> = negative.map(|n| n.paths.clone()).unwrap_or_default();
    let probing = negative.is_some();
    let started = Instant::now();
    let result = bounded(move || {
        let mut problems = Vec::new();
        for path in &added {
            if let Err(err) = std::fs::symlink_metadata(mount.join(path)) {
                problems.push(format!(
                    "{path}: added by the checkout, but the first lookup failed: {}",
                    describe(&err)
                ));
            }
        }
        let added_done = Instant::now();
        let probe = probing.then(|| std::fs::symlink_metadata(mount.join(PROBE)));
        let probed = Instant::now();
        problems.extend(mount_problems(&mount, &expected, &previous));
        (added_done, probe, probed, problems)
    });
    let elapsed = started.elapsed();
    // The bound covers the whole check (the 10 MiB file, 1,000 entries),
    // not one call, so running out of it is a harness error, as for a
    // command that times out.
    let Some((added_done, probe, probed, problems)) = result else {
        panic!(
            "checking the mount {when} did not finish within {CALL_TIMEOUT:?}: the whole check, \
             not one call, ran out of time"
        )
    };
    if !problems.is_empty() {
        red(format!(
            "the mount {when} does not show exactly the new tree:\n{}",
            problems.join("\n")
        ));
    }
    if let Some(negative) = negative {
        let window = added_done.duration_since(negative.first);
        // The probe's entry is younger than this.
        let probe_age = probed.duration_since(negative.first);
        let probe_lookups =
            launch::logged_lookups(&read_log_from(stack.jjfsd_log(), negative.log_to), PROBE);
        let probe_absent = probe.as_ref().is_some_and(|probe| {
            probe
                .as_ref()
                .is_err_and(|err| err.raw_os_error() == Some(libc::ENOENT))
        });
        if probe_absent && probe_lookups > 0 && probe_age >= NEGATIVE_TTL {
            return Err(format!(
                "the probe {PROBE}, stat'ed again {probe_age:?} after the warm-up's first ENOENT \
                 lookup {when}, reached jjfsd ({probe_lookups} lookups), so its negative entry \
                 may have expired ({NEGATIVE_TTL:?} at the pin); the lookups of the added paths \
                 ended {window:?} after it"
            ));
        }
        assert!(
            probe_lookups == 0 && probe_absent,
            "cannot test negative entries: the probe {PROBE}, stat'ed again after the last lookup \
             of an added path {when}, {probe_age:?} after the warm-up's first ENOENT lookup, \
             reached jjfsd ({probe_lookups} lookups; stat gave {probe:?}): the kernel no longer \
             held its negative entry, so it may not have held the others. Either jjfsd's negative \
             entries last less than that ({NEGATIVE_TTL:?} at the pin), or jjfsd dropped the \
             probe's entry in the checkout."
        );
        loud(&format!(
            "{TEST}: {window:?} from the first negative lookup to the last lookup of an added \
             path {when}"
        ));
    }
    loud(&format!(
        "{TEST}: the mount {when} shows the new tree ({elapsed:?})"
    ));
    Ok(())
}

fn mount_problems(mount: &Path, expected: &Tree, previous: &Tree) -> Vec<String> {
    let mut problems = Vec::new();
    let paths: BTreeSet<&String> = expected.keys().chain(previous.keys()).collect();
    for path in paths {
        let full = mount.join(path);
        let meta = std::fs::symlink_metadata(&full);
        let Some(node) = expected.get(path) else {
            match meta {
                Err(err) if err.raw_os_error() == Some(libc::ENOENT) => {}
                Err(err) => problems.push(format!(
                    "{path}: removed, but the lookup failed with {} instead of ENOENT",
                    describe(&err)
                )),
                Ok(meta) => problems.push(format!(
                    "{path}: removed, but still there ({:?})",
                    meta.file_type()
                )),
            }
            continue;
        };
        let meta = match meta {
            Ok(meta) => meta,
            Err(err) => {
                problems.push(format!("{path}: lookup failed: {}", describe(&err)));
                continue;
            }
        };
        match node {
            Node::File {
                sha256,
                size,
                executable,
            } => {
                if !meta.is_file() {
                    problems.push(format!("{path}: a {:?}, expected a file", meta.file_type()));
                    continue;
                }
                if meta.len() != *size {
                    problems.push(format!("{path}: size {}, expected {size}", meta.len()));
                }
                let mode = meta.permissions().mode();
                if (mode & 0o100 != 0) != *executable {
                    problems.push(format!(
                        "{path}: mode {mode:o}, expected the executable bit {}",
                        if *executable { "set" } else { "clear" }
                    ));
                }
                match std::fs::read(&full) {
                    Ok(bytes) if fixture::sha256_hex(&bytes) == *sha256 => {}
                    Ok(bytes) => problems.push(format!(
                        "{path}: {} bytes with another SHA-256 ({:?})",
                        bytes.len(),
                        String::from_utf8_lossy(&bytes[..bytes.len().min(80)])
                    )),
                    Err(err) => problems.push(format!("{path}: read failed: {}", describe(&err))),
                }
            }
            Node::Symlink(target) => {
                if !meta.is_symlink() {
                    problems.push(format!(
                        "{path}: a {:?}, expected a symlink",
                        meta.file_type()
                    ));
                    continue;
                }
                match std::fs::read_link(&full) {
                    Ok(seen) if seen == Path::new(target) => {}
                    Ok(seen) => problems.push(format!(
                        "{path}: points to {}, expected {target}",
                        seen.display()
                    )),
                    Err(err) => {
                        problems.push(format!("{path}: readlink failed: {}", describe(&err)));
                    }
                }
            }
            Node::Dir => {
                if !meta.is_dir() {
                    problems.push(format!(
                        "{path}: a {:?}, expected a directory",
                        meta.file_type()
                    ));
                }
            }
        }
    }
    // Every directory, the root included, lists exactly its entries.
    let mut children: BTreeMap<&str, BTreeSet<String>> = BTreeMap::new();
    children.insert("", BTreeSet::from([".jj".to_owned()]));
    for (path, node) in expected {
        let (parent, name) = path.rsplit_once('/').unwrap_or(("", path));
        children.entry(parent).or_default().insert(name.to_owned());
        if *node == Node::Dir {
            children.entry(path).or_default();
        }
    }
    for (dir, names) in children {
        let full = if dir.is_empty() {
            mount.to_owned()
        } else {
            mount.join(dir)
        };
        match std::fs::read_dir(&full) {
            Ok(entries) => {
                let mut listed = BTreeSet::new();
                for entry in entries {
                    match entry {
                        Ok(entry) => {
                            listed.insert(entry.file_name().to_string_lossy().into_owned());
                        }
                        Err(err) => problems.push(format!(
                            "{dir:?}: reading an entry failed: {}",
                            describe(&err)
                        )),
                    }
                }
                if listed != names {
                    problems.push(format!(
                        "{dir:?} lists {:?} too many and {:?} too few",
                        listed.difference(&names).collect::<Vec<_>>(),
                        names.difference(&listed).collect::<Vec<_>>()
                    ));
                }
            }
            Err(err) => problems.push(format!("{dir:?}: listing failed: {}", describe(&err))),
        }
    }
    problems
}

/// Runs `call`, system calls in the mount, on its own thread: `None` if it
/// has not returned within [`CALL_TIMEOUT`]. A thread left blocked in the
/// mount returns when teardown stops jjfsd. A panic in `call` panics here.
pub(crate) fn bounded<T: Send + 'static>(call: impl FnOnce() -> T + Send + 'static) -> Option<T> {
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::spawn(move || sender.send(call()));
    match receiver.recv_timeout(CALL_TIMEOUT) {
        Ok(value) => Some(value),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => None,
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
            panic!("a call in the mount panicked (its message is above)")
        }
    }
}

/// An I/O error with its errno.
pub(crate) fn describe(err: &std::io::Error) -> String {
    match err.raw_os_error() {
        Some(errno) => format!("{err} (errno {errno})"),
        None => err.to_string(),
    }
}
