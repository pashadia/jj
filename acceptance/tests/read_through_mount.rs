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

//! Read the workspace through the mount: `ls -l`, `stat`, `cat` and
//! `readlink` on every fixture path match the manifest (content, executable
//! bit, symlink targets, listings); everything is owned by the user who
//! mounted it; a missing path gives ENOENT and a file used as a directory
//! ENOTDIR, never EIO; and no fixture content is on local disk outside the
//! mount, the backing repository and the daemons' state.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::os::unix::fs::MetadataExt as _;
use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;

use jj_acceptance::Backend;
use jj_acceptance::Stack;
use jj_acceptance::check;
use jj_acceptance::check_eq;
use jj_acceptance::expect_red;
use jj_acceptance::fixture;
use jj_acceptance::fixture::Kind;
use jj_acceptance::launch;
use jj_acceptance::process::CmdOutput;
use jj_acceptance::red;
use jj_acceptance::run_test;
use jj_acceptance::stack::SERVER_RED_EXPECTED;
use jj_acceptance::stack::SERVER_RED_REASON;

const TEST: &str = "read_through_mount";
/// Every script below reads at most the whole fixture once.
const SCRIPT_TIMEOUT: Duration = Duration::from_secs(60);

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
    check_mount_matches_manifest(&stack, &stack.mount);
    check_errors(&stack);
    check_no_content_on_disk(&stack);
}

/// `mount`, one of the stack's mounts, serves exactly the fixture: `stat`,
/// content, symlink targets and listings of every path match the manifest,
/// and everything is owned by the user who mounted it.
pub(crate) fn check_mount_matches_manifest(stack: &Stack, mount: &Path) {
    let manifest = fixture::manifest();
    // The owner of the temporary root is the user running the test, who
    // mounted the workspace.
    let uid = std::fs::metadata(&stack.ctx.root).unwrap().uid();

    check_stat(stack, mount, &manifest, uid);
    check_content(stack, mount, &manifest);
    check_symlinks(stack, mount, &manifest);
    check_listings(stack, mount, &manifest, uid);
}

/// Runs `script` in `mount`; it must succeed and print nothing on stderr.
fn run(stack: &Stack, mount: &Path, what: &str, script: &str) -> String {
    let output = launch::bash(&stack.ctx, mount, script, SCRIPT_TIMEOUT).no_timeout();
    no_eio(&output);
    check!(
        output.success() && output.stderr.is_empty(),
        "{what} in the mount: {}",
        output.describe()
    );
    output.stdout_str()
}

fn no_eio(output: &CmdOutput) {
    check!(
        !output.stderr_str().contains("Input/output error"),
        "EIO in the mount: {}",
        output.describe()
    );
}

/// Writes `lines` to a file in the temporary root (outside the mount) and
/// returns its path, for `xargs`.
fn list_file(stack: &Stack, name: &str, lines: impl IntoIterator<Item = String>) -> PathBuf {
    let path = stack.ctx.root.join(name);
    let text: String = lines.into_iter().map(|line| line + "\n").collect();
    std::fs::write(&path, text).unwrap();
    path
}

/// `stat` (without -L: symlinks themselves) of every path: type, size,
/// executable bit, owner.
fn check_stat(stack: &Stack, mount: &Path, manifest: &BTreeMap<String, fixture::Entry>, uid: u32) {
    let list = list_file(stack, "all-paths", manifest.keys().cloned());
    let out = run(
        stack,
        mount,
        "stat",
        &format!(
            "xargs -d '\\n' stat -c '%n|%F|%a|%s|%u' -- < {}",
            list.display()
        ),
    );
    let mut seen = BTreeMap::new();
    for line in out.lines() {
        let fields: Vec<&str> = line.split('|').collect();
        assert_eq!(fields.len(), 5, "unexpected stat line {line:?}");
        seen.insert(fields[0].to_owned(), fields[1..].to_vec());
    }
    let mut differences = Vec::new();
    for (path, entry) in manifest {
        let Some(fields) = seen.get(path) else {
            differences.push(format!("{path}: no stat output"));
            continue;
        };
        let (file_type, perm, size, owner) = (fields[0], fields[1], fields[2], fields[3]);
        let perm = u32::from_str_radix(perm, 8).unwrap_or(0);
        let size: u64 = size.parse().unwrap_or(u64::MAX);
        let type_ok = match &entry.kind {
            Kind::File => file_type == "regular file" || file_type == "regular empty file",
            Kind::Symlink { .. } => file_type == "symbolic link",
            Kind::Dir => file_type == "directory",
        };
        if !type_ok {
            differences.push(format!(
                "{path}: type {file_type}, expected {:?}",
                entry.kind
            ));
        }
        if entry.kind != Kind::Dir && size != entry.size {
            differences.push(format!("{path}: size {size}, expected {}", entry.size));
        }
        if entry.kind == Kind::File && (perm & 0o100 != 0) != entry.executable() {
            differences.push(format!(
                "{path}: mode {perm:o}, expected the executable bit {}",
                if entry.executable() { "set" } else { "clear" }
            ));
        }
        if owner != uid.to_string() {
            differences.push(format!("{path}: owner uid {owner}, expected {uid}"));
        }
    }
    check!(
        differences.is_empty(),
        "stat differs from the manifest:\n{}",
        differences.join("\n")
    );
}

/// The content of every file, read through read(2): `sha256sum` for all,
/// `cat` for a few, compared with the manifest's SHA-256.
fn check_content(stack: &Stack, mount: &Path, manifest: &BTreeMap<String, fixture::Entry>) {
    let files: Vec<String> = manifest
        .iter()
        .filter(|(_, entry)| entry.kind == Kind::File)
        .map(|(path, _)| path.clone())
        .collect();
    let list = list_file(stack, "file-paths", files.iter().cloned());
    let out = run(
        stack,
        mount,
        "sha256sum",
        &format!("xargs -d '\\n' sha256sum -- < {}", list.display()),
    );
    let seen: BTreeMap<&str, &str> = out
        .lines()
        .filter_map(|line| line.split_once("  "))
        .map(|(hash, path)| (path, hash))
        .collect();
    let mut differences = Vec::new();
    for path in &files {
        let expected = &manifest[path].sha256;
        match seen.get(path.as_str()) {
            Some(hash) if hash == expected => {}
            other => differences.push(format!("{path}: sha256 {other:?}, expected {expected}")),
        }
    }
    check!(
        differences.is_empty(),
        "content differs:\n{}",
        differences.join("\n")
    );

    for path in [
        fixture::paths::README,
        fixture::paths::RUN,
        fixture::paths::EMPTY,
    ] {
        let out = run(stack, mount, "cat", &format!("cat -- {path} | sha256sum"));
        check_eq!(
            out.split_whitespace().next().unwrap_or_default(),
            manifest[path].sha256.as_str(),
            "cat {path}"
        );
    }
    let out = run(
        stack,
        mount,
        "cat",
        &format!("cat -- {} | sha256sum", fixture::paths::BIG),
    );
    check_eq!(
        out.split_whitespace().next().unwrap_or_default(),
        fixture::BIG_SHA256,
        "cat {}",
        fixture::paths::BIG
    );
}

fn check_symlinks(stack: &Stack, mount: &Path, manifest: &BTreeMap<String, fixture::Entry>) {
    let links: Vec<(&String, &String)> = manifest
        .iter()
        .filter_map(|(path, entry)| match &entry.kind {
            Kind::Symlink { target } => Some((path, target)),
            _ => None,
        })
        .collect();
    let list = list_file(
        stack,
        "link-paths",
        links.iter().map(|(path, _)| (*path).clone()),
    );
    let out = run(
        stack,
        mount,
        "readlink",
        &format!("xargs -d '\\n' -n 1 readlink -- < {}", list.display()),
    );
    let seen: Vec<&str> = out.lines().collect();
    let expected: Vec<&str> = links.iter().map(|(_, target)| target.as_str()).collect();
    check_eq!(
        seen,
        expected,
        "readlink of {:?}",
        links.iter().map(|(path, _)| path).collect::<Vec<_>>()
    );
}

/// `ls -lnA` of every directory: names, type and executable bit, owner.
fn check_listings(
    stack: &Stack,
    mount: &Path,
    manifest: &BTreeMap<String, fixture::Entry>,
    uid: u32,
) {
    let mut expected: BTreeMap<String, BTreeMap<String, &fixture::Entry>> = BTreeMap::new();
    expected.insert(".".to_owned(), BTreeMap::new());
    for (path, entry) in manifest {
        let path = Path::new(path);
        let parent = match path.parent().and_then(|parent| parent.to_str()) {
            Some("") | None => ".".to_owned(),
            Some(parent) => parent.to_owned(),
        };
        let name = path.file_name().unwrap().to_str().unwrap().to_owned();
        expected.entry(parent).or_default().insert(name, entry);
        if entry.kind == Kind::Dir {
            expected
                .entry(path.to_str().unwrap().to_owned())
                .or_default();
        }
    }
    let script = expected
        .keys()
        .map(|dir| format!("printf '== %s\\n' '{dir}' && ls -lnA --time-style=+%s -- '{dir}'"))
        .collect::<Vec<_>>()
        .join(" && ");
    let out = run(stack, mount, "ls -l", &script);
    let mut seen: BTreeMap<String, BTreeMap<String, (String, String)>> = BTreeMap::new();
    let mut current = String::new();
    for line in out.lines() {
        if let Some(dir) = line.strip_prefix("== ") {
            current = dir.to_owned();
            seen.entry(current.clone()).or_default();
        } else if !line.starts_with("total ") {
            // mode links uid gid size mtime name [-> target]
            let fields: Vec<&str> = line.split_whitespace().collect();
            assert!(fields.len() >= 7, "unexpected ls line {line:?}");
            seen.entry(current.clone()).or_default().insert(
                fields[6].to_owned(),
                (fields[0].to_owned(), fields[2].to_owned()),
            );
        }
    }
    let mut differences = Vec::new();
    for (dir, children) in &expected {
        let listed = seen.get(dir).cloned().unwrap_or_default();
        let mut names: BTreeSet<&str> = listed.keys().map(String::as_str).collect();
        if dir == "." && !names.remove(".jj") {
            differences.push("the root lists no .jj".to_owned());
        }
        let expected_names: BTreeSet<&str> = children.keys().map(String::as_str).collect();
        if names != expected_names {
            differences.push(format!(
                "{dir}: lists {:?}, expected {:?}",
                names.difference(&expected_names).collect::<Vec<_>>(),
                expected_names.difference(&names).collect::<Vec<_>>()
            ));
        }
        for (name, entry) in children {
            let Some((mode, owner)) = listed.get(name) else {
                continue;
            };
            let type_char = match entry.kind {
                Kind::File => '-',
                Kind::Symlink { .. } => 'l',
                Kind::Dir => 'd',
            };
            if !mode.starts_with(type_char) {
                differences.push(format!(
                    "{dir}/{name}: mode {mode}, expected type {type_char}"
                ));
            }
            if entry.kind == Kind::File && (mode.chars().nth(3) == Some('x')) != entry.executable()
            {
                differences.push(format!("{dir}/{name}: mode {mode}, wrong executable bit"));
            }
            if *owner != uid.to_string() {
                differences.push(format!("{dir}/{name}: owner uid {owner}, expected {uid}"));
            }
        }
    }
    check!(
        differences.is_empty(),
        "ls -l differs from the manifest:\n{}",
        differences.join("\n")
    );
}

/// ENOENT for a missing path, ENOTDIR for a file used as a directory; never
/// EIO.
fn check_errors(stack: &Stack) {
    let readme = fixture::paths::README;
    for (script, error) in [
        (
            "stat -- no-such-file".to_owned(),
            "No such file or directory",
        ),
        (
            "cat -- src/no-such-file".to_owned(),
            "No such file or directory",
        ),
        (
            "ls -- no-such-dir/x".to_owned(),
            "No such file or directory",
        ),
        (format!("stat -- {readme}/x"), "Not a directory"),
        (format!("cat -- {readme}/x"), "Not a directory"),
        (
            format!("ls -- {}/x", fixture::paths::RUN),
            "Not a directory",
        ),
    ] {
        let output = stack.sh(&script, SCRIPT_TIMEOUT).no_timeout();
        no_eio(&output);
        check!(
            !output.success() && output.stderr_str().contains(error),
            "`{script}` in the mount should fail with {error:?}: {}",
            output.describe()
        );
    }
}

/// Looks for fixture content on local disk under the temporary root, outside
/// the directories that may hold it ([`Stack::content_dirs`]). Never looks
/// inside the mount.
///
/// It finds: a plain copy of the 10 MiB file (same size and SHA-256), and
/// any Git object store (an `objects` directory with a `pack` or a
/// two-hex-digit subdirectory, or a `*.pack` file), whatever it holds.
///
/// It cannot find: content stored compressed or chunked in any other format,
/// content outside the temporary root (for example in a cache that ignores
/// `HOME` and the XDG variables), or content inside the allowed directories,
/// which today include jj-daemon's and jjfsd's state. So a pass means only
/// that nothing left a recognizable copy where it should not be.
fn check_no_content_on_disk(stack: &Stack) {
    let allowed = stack.content_dirs();
    let mut found = Vec::new();
    let mut pending = vec![stack.ctx.root.clone()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if allowed.iter().any(|allowed| path.starts_with(allowed)) {
                continue;
            }
            let meta = std::fs::symlink_metadata(&path).unwrap();
            if meta.is_dir() {
                if is_git_object_store(&path) {
                    found.push(format!("Git object store {}", path.display()));
                } else {
                    pending.push(path);
                }
            } else if meta.is_file() {
                if path
                    .extension()
                    .is_some_and(|extension| extension == "pack")
                {
                    found.push(format!("pack file {}", path.display()));
                } else if meta.len() == fixture::BIG_SIZE as u64
                    && fixture::sha256_hex(&std::fs::read(&path).unwrap()) == fixture::BIG_SHA256
                {
                    found.push(format!(
                        "copy of {} at {}",
                        fixture::paths::BIG,
                        path.display()
                    ));
                }
            }
        }
    }
    if !found.is_empty() {
        red(format!(
            "fixture content on local disk outside {allowed:?}: {found:?}"
        ));
    }
}

/// Whether `dir` is a Git object store: named `objects`, with a `pack`
/// subdirectory or a loose-object directory (two hex digits).
fn is_git_object_store(dir: &Path) -> bool {
    if dir.file_name().is_none_or(|name| name != "objects") {
        return false;
    }
    let Ok(entries) = std::fs::read_dir(dir) else {
        return false;
    };
    entries.flatten().any(|entry| {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        entry.path().is_dir()
            && (name == "pack" || (name.len() == 2 && name.chars().all(|c| c.is_ascii_hexdigit())))
    })
}
