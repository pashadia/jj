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

//! A build in the mount stays out of the snapshots. `.gitignore` ignores
//! `target/` and is committed (`jj new` after it lands); then a script
//! writes what `cargo build` writes, without needing a Rust toolchain:
//!
//! * `target/` the way cargo creates it: a directory made under a temporary
//!   name (`targetXXXXXX`, as cargo's `TempFileBuilder` names it: not
//!   matched by `target/`), `CACHEDIR.TAG` written in it, then renamed to
//!   `target`. Never `mkdir target`. A `jj status` right before it makes
//!   jj-daemon's throttle hold the next snapshot for 2 s, and the rename
//!   must end within [`RENAME_BY`] of its start, so no snapshot can see
//!   the temporary directory (a harness error if it does).
//! * Nested directories under `target/debug/` with many small files, an
//!   executable, and a file at mode 600 with a set mtime.
//! * Then an incremental build: a file deleted and written again, a file
//!   rewritten in place, and a file written under a temporary name and
//!   renamed over an existing one.
//!
//! Halfway through the build (`target/` and half the crates' files), after
//! it and after the rebuild, `jj status` in the mount must list no change,
//! and no snapshot since the commit of `.gitignore` may hold a path under
//! `target/`. The snapshots are read from the backend (the local backing
//! repository, or jj-server), so a file under `target/` uploaded as part
//! of any snapshot is caught; a blob uploaded without a snapshot that
//! names it is not.
//!
//! Then, with every `target/` path's type and mode, and every file's
//! SHA-256 and mtime recorded (and checked against the build: exactly its
//! paths and file contents, plus the executable's mode and the mode-600
//! file's mode and mtime):
//!
//! * `jj new`, an edit of a tracked file (which `jj status` must list,
//!   so the flow does snapshot), and `jj edit` back to the
//!   commit before: each path is unchanged right after `jj new` and right
//!   after `jj edit`, and `jj status` is clean after each;
//! * a restart of jjfsd: each path is unchanged, and `jj status` is clean;
//! * `rm -rf target` (`cargo clean`): `jj status` is clean; an edit of a
//!   tracked file is then listed, and clean again once undone; after a
//!   further restart of jjfsd its state directory holds no `lost-*` entry
//!   and the overlay's data directory no file, the mount shows no
//!   `target`, and `jj status` is clean. The first restart, too, must leave
//!   no `lost-*` entry.
//!
//! Known red until jjfsd keeps ignored files in an overlay of its own: at
//! the pin, jjfsd reports every new path to jj-daemon, which applies no
//! ignore rules, so the first `jj status` lists the build's files. The
//! red is the first check that sees a path under `target/` in `jj status`
//! or in a snapshot. If a snapshot holds the temporary directory, it ran
//! between its creation and the rename, which the test cannot rule out: a
//! harness error.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;
use std::time::Duration;
use std::time::Instant;

use jj_acceptance::Backend;
use jj_acceptance::Stack;
use jj_acceptance::check;
use jj_acceptance::expect_red;
use jj_acceptance::fixture;
use jj_acceptance::red;
use jj_acceptance::red::measure;
use jj_acceptance::run_test;
use jj_acceptance::stack::Process;
use jj_acceptance::status;

const TEST: &str = "build_out_of_snapshots";
const IGNORE_RULES: &str = "target/\n";
/// How soon after the start of a `jj status` the rename of the temporary
/// directory to `target` must end. jj-daemon's throttle holds the snapshot
/// after that `jj status` for 2 s.
const RENAME_BY: Duration = Duration::from_secs(1);
/// The crates whose files the build writes, five each; half of them before
/// the check during the build.
const CRATES_BUILT: u32 = 20;
/// The files the build makes: `CACHEDIR.TAG`, five per crate, the
/// executable and the mode-600 file.
const BUILT_FILES: usize = 5 * CRATES_BUILT as usize + 3;
/// The files [`REBUILD`] writes again. Every file holds its path and a
/// newline; these hold their path, " rebuilt" and a newline.
const REBUILT: [&str; 3] = [
    "target/debug/deps/libcrate1-0000000000000001.rlib",
    "target/debug/.fingerprint/crate2-0000000000000002/lib-crate2",
    "target/debug/deps/libcrate3-0000000000000003.rmeta",
];
/// The tracked file edited between `jj new` and `jj edit`.
const EDITED: &str = jj_acceptance::fixture::paths::README;
/// What every red that sees the build's output in a snapshot contains.
const SNAPSHOTTED: &str = "the build's output under target/ is snapshotted";
const NO_OVERLAY_REASON: &str = "jjfsd has no ignored-files overlay (pending in jj-vfs): it \
                                 reports every path to jj-daemon, which applies no ignore rules, \
                                 so ignored files are snapshotted like any other";

/// `target/` as cargo creates it. `mktemp -d` makes the directory 700;
/// cargo's `target/` is 755.
const TARGET: &str = r#"set -e
umask 022
tmp=$(mktemp -d targetXXXXXX)
chmod 755 "$tmp"
printf 'target/CACHEDIR.TAG\n' > "$tmp/CACHEDIR.TAG"
mv -T "$tmp" target
"#;

/// The files of crates `$first` to `$last`, five each.
const CRATES: &str = r#"set -e
d=target/debug
for n in $(seq "$first" "$last"); do
  h=$(printf '%016x' "$n")
  mkdir -p "$d/.fingerprint/crate$n-$h" "$d/build/crate$n-$h/out" "$d/deps" \
    "$d/incremental/crate$n-$h/s-$h"
  for f in "$d/.fingerprint/crate$n-$h/lib-crate$n" "$d/build/crate$n-$h/out/generated.rs" \
    "$d/deps/libcrate$n-$h.rlib" "$d/deps/libcrate$n-$h.rmeta" \
    "$d/incremental/crate$n-$h/s-$h/dep-graph.bin"; do
    printf '%s\n' "$f" > "$f"
  done
done
"#;

/// The end of the build: an executable and a file at mode 600 with a set
/// mtime.
const FINISH: &str = r#"set -e
d=target/debug
printf '%s\n' "$d/app" > "$d/app"
chmod 755 "$d/app"
printf '%s\n' "$d/stamp" > "$d/stamp"
chmod 600 "$d/stamp"
touch -d @1000000000 "$d/stamp"
"#;

/// The incremental build: a file deleted and written again, one rewritten
/// in place, one renamed over an existing file.
const REBUILD: &str = r#"set -e
d=target/debug
f=$d/deps/libcrate1-0000000000000001.rlib
rm "$f"
printf '%s rebuilt\n' "$f" > "$f"
f=$d/.fingerprint/crate2-0000000000000002/lib-crate2
printf '%s rebuilt\n' "$f" > "$f"
f=$d/deps/libcrate3-0000000000000003.rmeta
printf '%s rebuilt\n' "$f" > "$f.tmp"
mv "$f.tmp" "$f"
"#;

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
    let mut stack = Stack::start(backend);
    expect_red(NO_OVERLAY_REASON, SNAPSHOTTED, || {
        build_stays_out(&mut stack);
    });
}

fn build_stays_out(stack: &mut Stack) {
    stack.sh_ok(&format!("printf '%s' '{IGNORE_RULES}' > .gitignore"));
    run_jj(stack, &["new"]);
    let start = stack.head_operation();
    let parent = format!("{}-", stack.working_copy_commit(&start));
    check!(
        stack
            .tree_entries(&parent)
            .iter()
            .any(|line| line.starts_with(".gitignore|")),
        "`jj new` after writing .gitignore did not commit it"
    );

    let half = CRATES_BUILT / 2;
    let status_started = Instant::now();
    run_jj(stack, &["status"]);
    stack.sh_ok(TARGET);
    let renamed = status_started.elapsed();
    measure(
        "the rename to target/ ended after the start of jj status",
        renamed,
        RENAME_BY,
    );
    assert!(
        renamed < RENAME_BY,
        "too slow to rule out a snapshot of cargo's temporary directory: the rename to target/ \
         ended {renamed:?} after the start of jj status, not within {RENAME_BY:?}"
    );
    stack.sh_ok(&format!("first=1 last={half}\n{CRATES}"));
    check_clean(stack, &start, "during the build");
    stack.sh_ok(&format!(
        "first={} last={CRATES_BUILT}\n{CRATES}{FINISH}",
        half + 1
    ));
    check_clean(stack, &start, "after the build");
    stack.sh_ok(REBUILD);
    check_clean(stack, &start, "after the incremental build");
    let built = target_manifest(stack);
    check_built(&built);
    run_jj(stack, &["new"]);
    check_unchanged(stack, &built, "after `jj new`");
    check_clean(stack, &start, "after `jj new`");
    let back = stack
        .log_template(
            &format!("{}-", stack.working_copy_commit(&stack.head_operation())),
            "change_id",
        )
        .concat();
    edit_listed(stack);
    run_jj(stack, &["edit", &back]);
    check_unchanged(
        stack,
        &built,
        &format!("after an edit of {EDITED} and `jj edit` back"),
    );
    check_clean(stack, &start, "after `jj edit` back");

    stack.restart(Process::Jjfsd);
    check_unchanged(stack, &built, "after jjfsd's restart");
    check_clean(stack, &start, "after jjfsd's restart");
    let lost = lost_entries(stack);
    check!(
        lost.is_empty(),
        "the first restart of jjfsd left in its state directory:\n{lost}"
    );

    stack.sh_ok("rm -rf target");
    check_clean(stack, &start, "after `rm -rf target`");
    // A snapshot still runs: an edit is listed, and once undone, gone.
    edit_listed(stack);
    let original = stack.file_at(&stack.fixture_commit, EDITED);
    std::fs::write(stack.mount.join(EDITED), original).unwrap();
    check_clean(
        stack,
        &start,
        &format!("after the edit of {EDITED} is undone"),
    );

    // Nothing of the build is left in jjfsd's state after a restart: no
    // `lost-*` entry, and no file in the overlay's data (`overlay/data`,
    // as jjfsd lays it out; `find` fails, and so the check, without it).
    stack.restart(Process::Jjfsd);
    let state = stack.jjfsd_state().display().to_string();
    let left = stack.sh_ok(&format!("cd '{state}' && find overlay/data -type f"));
    let left = lost_entries(stack) + &left;
    check!(
        left.is_empty(),
        "after `rm -rf target` and a restart of jjfsd, its state directory holds:\n{left}"
    );
    // What the mount shows, whatever jjfsd's layout: no `target`, and
    // nothing to snapshot.
    let shown = stack.sh_ok("ls -a");
    check!(
        !shown.lines().any(|name| name == "target"),
        "after `rm -rf target` and a restart of jjfsd, the mount shows target again:\n{shown}"
    );
    check_clean(stack, &start, "after the last restart of jjfsd");
}

/// The `lost-*` entries in jjfsd's state directory, one per line.
fn lost_entries(stack: &Stack) -> String {
    let state = stack.jjfsd_state().display().to_string();
    stack.sh_ok(&format!(
        "cd '{state}' && find . -maxdepth 1 -name 'lost-*'"
    ))
}

/// Edits [`EDITED`] in the mount; `jj status` must list it, so a snapshot
/// runs.
fn edit_listed(stack: &Stack) {
    stack.sh_ok(&format!("printf 'edited\\n' > {EDITED}"));
    let output = stack.jj(&["status"]).no_timeout();
    check!(
        output.success()
            && status::changes(&output.stdout_str()).contains(&format!("M {EDITED}").as_str()),
        "jj status after an edit of {EDITED} does not list it: {}",
        output.describe()
    );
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
}

/// `jj status` in the mount lists no change, and no snapshot since
/// operation `start` holds a path under `target/`. A snapshot that holds
/// cargo's temporary directory is a harness error: it ran between its
/// creation and its rename.
fn check_clean(stack: &Stack, start: &str, when: &str) {
    let output = stack.jj(&["status"]).no_timeout();
    check!(
        output.success(),
        "jj status in the mount {when}: {}",
        output.describe()
    );
    let stdout = output.stdout_str();
    let head = stack.head_operation();
    // Every snapshot first: a later one with paths under target/ must not
    // hide an earlier one of the temporary directory.
    let entries: Vec<(String, String, Vec<String>)> = stack
        .operations_since(start, &head)
        .into_iter()
        .map(|op| {
            let commit = stack.working_copy_commit(&op);
            let entries = stack.tree_entries(&commit);
            (op, commit, entries)
        })
        .collect();
    for (op, commit, entries) in &entries {
        assert!(
            !entries.iter().any(|line| {
                let first = line.split(['/', '|']).next().unwrap_or_default();
                first != "target" && first.starts_with("target")
            }),
            "operation {op} {when} snapshotted cargo's temporary directory before its rename to \
             target/; the test cannot tell a red from this race:\n{}",
            stack.changes_in(commit)
        );
    }
    for (op, commit, entries) in &entries {
        let tracked: Vec<&String> = entries
            .iter()
            .filter(|line| line.starts_with("target/"))
            .collect();
        check!(
            tracked.is_empty(),
            "{SNAPSHOTTED}: operation {op}, {when}, has {} paths under target/ in its \
             working-copy commit {commit}, the first {:?}",
            tracked.len(),
            tracked.first()
        );
    }
    let changes = status::changes(&stdout);
    if changes.iter().any(|line| line.contains(" target/")) {
        red(format!(
            "{SNAPSHOTTED}: jj status in the mount {when} lists it:\n{stdout}"
        ));
    }
    check!(
        stdout.starts_with("The working copy has no changes.\n"),
        "jj status in the mount {when} is not clean:\n{stdout}"
    );
}

/// `built` ([`target_manifest`]) has exactly the build's paths and file
/// contents, plus the executable's mode and the mode-600 file's mode and
/// mtime.
fn check_built(built: &BTreeMap<String, String>) {
    let mut files = vec!["target/CACHEDIR.TAG".to_owned()];
    for n in 1..=CRATES_BUILT {
        let (d, h) = ("target/debug", format!("{n:016x}"));
        files.extend([
            format!("{d}/.fingerprint/crate{n}-{h}/lib-crate{n}"),
            format!("{d}/build/crate{n}-{h}/out/generated.rs"),
            format!("{d}/deps/libcrate{n}-{h}.rlib"),
            format!("{d}/deps/libcrate{n}-{h}.rmeta"),
            format!("{d}/incremental/crate{n}-{h}/s-{h}/dep-graph.bin"),
        ]);
    }
    files.extend([
        "target/debug/app".to_owned(),
        "target/debug/stamp".to_owned(),
    ]);
    let mut paths: BTreeSet<&str> = BTreeSet::new();
    for file in &files {
        paths.extend(Path::new(file).ancestors().filter_map(Path::to_str));
    }
    paths.remove("");
    let seen: BTreeSet<&str> = built.keys().map(String::as_str).collect();
    let wrong: Vec<&String> = files
        .iter()
        .filter(|file| {
            let suffix = if REBUILT.contains(&file.as_str()) {
                " rebuilt"
            } else {
                ""
            };
            let sum = fixture::sha256_hex(format!("{file}{suffix}\n").as_bytes());
            !built
                .get(file.as_str())
                .is_some_and(|value| value.ends_with(&format!(" {sum}")))
        })
        .collect();
    let app = built.get("target/debug/app").map(String::as_str);
    let stamp = built.get("target/debug/stamp").map(String::as_str);
    check!(
        files.len() == BUILT_FILES
            && seen == paths
            && wrong.is_empty()
            && app.is_some_and(|value| value.starts_with("f 755 "))
            && stamp.is_some_and(|value| value.starts_with("f 600 1000000000.")),
        "the build did not make what it wrote: missing {:?}, extra {:?}, wrong bytes {wrong:?}, \
         target/debug/app {app:?} (mode 755), target/debug/stamp {stamp:?} (mode 600, mtime \
         1000000000)",
        paths.difference(&seen).collect::<Vec<_>>(),
        seen.difference(&paths).collect::<Vec<_>>()
    );
}

/// `target/` in the mount is still `built` ([`target_manifest`]).
fn check_unchanged(stack: &Stack, built: &BTreeMap<String, String>, when: &str) {
    let now = target_manifest(stack);
    let differ: Vec<String> = built
        .keys()
        .chain(now.keys().filter(|path| !built.contains_key(*path)))
        .filter(|path| built.get(*path) != now.get(*path))
        .map(|path| format!("{path}: {:?} -> {:?}", built.get(path), now.get(path)))
        .collect();
    check!(
        differ.is_empty(),
        "{} of {} paths under target/ differ {when} (type, mode, mtime, SHA-256):\n{}",
        differ.len(),
        built.len(),
        differ[..differ.len().min(10)].join("\n")
    );
}

/// Every path under `target/` in the mount: type and mode, and for a file
/// also its mtime (to the nanosecond) and SHA-256.
fn target_manifest(stack: &Stack) -> BTreeMap<String, String> {
    let output = stack.sh_ok(
        "find target -printf '%p|%y|%m|%T@\\n'; echo; find target -type f -exec sha256sum {} +",
    );
    let (listing, sums) = output
        .split_once("\n\n")
        .unwrap_or_else(|| panic!("no blank line in the manifest script's output:\n{output}"));
    let sums: BTreeMap<&str, &str> = sums
        .lines()
        .filter_map(|line| line.split_once("  "))
        .map(|(sum, path)| (path, sum))
        .collect();
    listing
        .lines()
        .map(|line| {
            let mut fields = line.splitn(4, '|');
            let (path, kind, mode, mtime) = (
                fields.next().unwrap(),
                fields.next().unwrap_or_default(),
                fields.next().unwrap_or_default(),
                fields.next().unwrap_or_default(),
            );
            let value = if kind == "f" {
                let sum = sums.get(path).copied().unwrap_or("unreadable");
                format!("{kind} {mode} {mtime} {sum}")
            } else {
                format!("{kind} {mode}")
            };
            (path.to_owned(), value)
        })
        .collect()
}
