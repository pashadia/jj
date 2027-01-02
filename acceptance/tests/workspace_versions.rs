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

//! Workspaces of one repository at different commits, served by one
//! jj-daemon, each show their own commit's bytes, sizes and listings at the
//! same paths, and a workspace moved to another commit shows that commit's
//! at once.
//!
//! The first mount (A, workspace `default`) commits two versions on top of
//! the fixture: V1 adds `ver/same.txt`, a 1 MiB `ver/big.bin`,
//! `ver/grow.txt` and `ver/only-v1.txt`; V2 gives `same.txt` and `big.bin`
//! other bytes of the same length, makes `grow.txt` longer and deletes
//! `only-v1.txt`. Same-length changes matter: a cache that checks only a
//! file's size cannot tell the versions apart, and neither can the
//! kernel's attribute cache. `grow.txt` catches a stale size, which would
//! cut its new bytes short. Then [`Stack::add_workspace`] mounts workspaces
//! `b` and `c` with the same jj-daemon, `jj new <V1>` moves B to V1, and C
//! stays at the fixture commit (no `ver/`). A is at V2.
//!
//! Every check reads every path of `ver/` in each of the three mounts, one
//! thread per mount, and lists `ver/`: each mount must show its own
//! commit's bytes and names, and ENOENT where its commit has no such path.
//! It runs twice before any move.
//!
//! Then B holds `ver/same.txt` and `ver/big.bin` open, read whole through
//! those handles after dropping the kernel's pages of them
//! (`POSIX_FADV_DONTNEED`), while `jj new <V2>` moves B to V2, and later
//! `jj new <V1>` back to V1, the commit it had before. B's jjfsd logs every
//! FUSE request, and the held reads must show up there as `READ`
//! requests of the file's inode, so jjfsd served them and keeps what it
//! keeps of an open file. At the CI pins that is a whole copy of each
//! file. A jjfsd with the content-cache work in jj-vfs keeps a window
//! (4 MiB) instead; above 512 KiB it reads through a descriptor of
//! jj-daemon's cached copy only if jj-daemon hands one over, which needs
//! the fork's descriptor handoff at `FORK_DAEMON_REV` too, and otherwise
//! falls back to `ReadFile` and the window. Both pins past that work make
//! the descriptor path possible here, not certain: if the handoff fails,
//! jjfsd falls back and the test still passes.
//! After each move, B's `@-` is checked, then all three mounts again: B
//! must show the new commit through new opens, and A and C must be
//! unchanged. What the held handles read after a move is not checked here
//! (jjfsd keeps the inode, so they see the new bytes; see the module docs
//! of jj-vfs's `checkout.rs`). Last, C moves from the fixture commit to
//! V1.
//!
//! Every system call in a mount runs under [`bounded`]: one that does not
//! return within its timeout fails the test, and teardown still runs.

use std::collections::BTreeMap;
use std::path::Path;
use std::path::PathBuf;

use jj_acceptance::Backend;
use jj_acceptance::Stack;
use jj_acceptance::check;
use jj_acceptance::fixture::seeded_bytes;
use jj_acceptance::launch;
use jj_acceptance::red::loud;
use jj_acceptance::red::red;
use jj_acceptance::run_test;

use crate::checkout_in_mount::CALL_TIMEOUT;
use crate::checkout_in_mount::bounded;

const TEST: &str = "workspace_versions";
const SAME: &str = "ver/same.txt";
const BIG: &str = "ver/big.bin";
const GROW: &str = "ver/grow.txt";
const ONLY_V1: &str = "ver/only-v1.txt";
/// Above jjfsd's 512 KiB descriptor threshold and below its 4 MiB window,
/// with the content-cache work (not at the CI pins yet; see the module
/// docs).
const BIG_SIZE: usize = 1024 * 1024;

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

/// The commits the mounts are moved between.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Version {
    /// The fixture commit: no `ver/`.
    Fixture,
    V1,
    V2,
}

/// What `version` holds at each path of `ver/` (`None`: absent).
fn expected(version: Version) -> BTreeMap<&'static str, Option<Vec<u8>>> {
    let (same, big, grow, only) = match version {
        Version::Fixture => (None, None, None, None),
        Version::V1 => (
            Some(b"same length, version 1\n".to_vec()),
            Some(seeded_bytes(1, BIG_SIZE)),
            Some(b"short\n".to_vec()),
            Some(b"only in version 1\n".to_vec()),
        ),
        Version::V2 => (
            Some(b"same length, version 2\n".to_vec()),
            Some(seeded_bytes(2, BIG_SIZE)),
            Some(b"longer in version 2, so a stale size cuts it short\n".to_vec()),
            None,
        ),
    };
    BTreeMap::from([(SAME, same), (BIG, big), (GROW, grow), (ONLY_V1, only)])
}

/// The names `ver/` lists at `version`; `None` if it has no `ver/`.
fn expected_listing(version: Version) -> Option<Vec<String>> {
    let names: Vec<String> = expected(version)
        .into_iter()
        .filter(|(_, bytes)| bytes.is_some())
        .map(|(path, _)| path.trim_start_matches("ver/").to_owned())
        .collect();
    (!names.is_empty()).then_some(names)
}

/// Runs `jj args` in `mount`; a failure is red.
fn jj_in(stack: &Stack, mount: &Path, args: &[&str]) -> String {
    let output = launch::jj(&stack.ctx, mount, args, launch::COMMAND_TIMEOUT).no_timeout();
    check!(
        output.success(),
        "jj {} in {}: {}",
        args.join(" "),
        mount.display(),
        output.describe()
    );
    output.stdout_str()
}

/// The commit id of `@-` in `mount`.
fn parent_commit(stack: &Stack, mount: &Path) -> String {
    jj_in(
        stack,
        mount,
        &["log", "--no-graph", "-r", "@-", "-T", "commit_id"],
    )
    .trim()
    .to_owned()
}

/// Writes `version`'s files into `mount` (deleting the absent ones) and
/// commits them: `jj describe` and `jj new`. Returns the commit.
fn commit_version(stack: &Stack, mount: &Path, version: Version, message: &str) -> String {
    let dir = mount.to_owned();
    let written = bounded(move || -> std::io::Result<()> {
        std::fs::create_dir_all(dir.join("ver"))?;
        for (path, bytes) in expected(version) {
            match bytes {
                Some(bytes) => std::fs::write(dir.join(path), bytes)?,
                None if dir.join(path).exists() => std::fs::remove_file(dir.join(path))?,
                None => {}
            }
        }
        Ok(())
    });
    match written {
        Some(Ok(())) => {}
        Some(Err(err)) => red(format!("writing {version:?} in A: {err}")),
        None => red(format!(
            "writing {version:?} in A: no return within {CALL_TIMEOUT:?}"
        )),
    }
    jj_in(stack, mount, &["describe", "-m", message]);
    jj_in(stack, mount, &["new"]);
    parent_commit(stack, mount)
}

/// Every path of `ver/` in `mount` and its listing, against `version`: one
/// line per mismatch.
fn mount_mismatches(name: &str, mount: &Path, version: Version) -> Vec<String> {
    let mut bad = Vec::new();
    for (path, want) in expected(version) {
        // The size the kernel reports, which may be cached apart from the
        // bytes: a stale one would show here even if the read were right.
        if let Some(want) = &want {
            match std::fs::metadata(mount.join(path)) {
                Ok(metadata) if metadata.len() != want.len() as u64 => bad.push(format!(
                    "{name} at {version:?}: {path}: stat size {}, expected {}",
                    metadata.len(),
                    want.len()
                )),
                Ok(_) => {}
                Err(err) => bad.push(format!("{name} at {version:?}: {path}: stat: {err}")),
            }
        }
        let seen = match std::fs::read(mount.join(path)) {
            Ok(bytes) => Some(bytes),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
            Err(err) => {
                bad.push(format!("{name}: {path}: {err}"));
                continue;
            }
        };
        if seen != want {
            bad.push(format!(
                "{name} at {version:?}: {path}: {} ({})",
                describe(seen.as_deref()),
                which(path, seen.as_deref())
            ));
        }
    }
    let listing = match std::fs::read_dir(mount.join("ver")) {
        Ok(entries) => {
            let names: Result<Vec<String>, _> = entries
                .map(|entry| entry.map(|entry| entry.file_name().to_string_lossy().into_owned()))
                .collect();
            match names {
                Ok(mut names) => {
                    names.sort();
                    Some(names)
                }
                Err(err) => {
                    bad.push(format!("{name}: listing ver/: {err}"));
                    return bad;
                }
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
        Err(err) => {
            bad.push(format!("{name}: listing ver/: {err}"));
            return bad;
        }
    };
    if listing != expected_listing(version) {
        bad.push(format!(
            "{name} at {version:?}: ver/ lists {listing:?}, expected {:?}",
            expected_listing(version)
        ));
    }
    bad
}

fn describe(bytes: Option<&[u8]>) -> String {
    match bytes {
        None => "absent".to_owned(),
        Some(bytes) => format!("{} bytes", bytes.len()),
    }
}

/// Which version's bytes `bytes` are at `path`.
fn which(path: &str, bytes: Option<&[u8]>) -> String {
    let matching: Vec<String> = [Version::Fixture, Version::V1, Version::V2]
        .into_iter()
        .filter(|version| expected(*version)[path].as_deref() == bytes)
        .map(|version| format!("{version:?}"))
        .collect();
    if matching.is_empty() {
        "no version's bytes".to_owned()
    } else {
        format!("the bytes of {}", matching.join(" and "))
    }
}

/// Checks every mount against its version, one thread per mount, each
/// under [`bounded`].
#[track_caller]
fn check_versions(when: &str, mounts: &[(&'static str, PathBuf, Version)]) {
    let bad: Vec<String> = std::thread::scope(|scope| {
        let checks: Vec<_> = mounts
            .iter()
            .map(|(name, mount, version)| {
                let (name, mount, version) = (*name, mount.clone(), *version);
                scope.spawn(move || {
                    bounded(move || mount_mismatches(name, &mount, version)).unwrap_or_else(|| {
                        vec![format!("{name}: no return within {CALL_TIMEOUT:?}")]
                    })
                })
            })
            .collect();
        checks
            .into_iter()
            .flat_map(|check| check.join().unwrap())
            .collect()
    });
    if !bad.is_empty() {
        red(format!(
            "{when}: a mount does not show its own commit:\n{}",
            bad.join("\n")
        ));
    }
}

/// Files of B held open across a move. They are closed on another thread
/// (closing sends FLUSH, which a hung jjfsd would never answer): by
/// [`Held::close`] within [`CALL_TIMEOUT`], else, on a panic, detached, so
/// that teardown still runs.
struct Held(Option<Vec<std::fs::File>>);

impl Held {
    fn files(&mut self) -> &mut Vec<std::fs::File> {
        self.0.as_mut().expect("not closed")
    }

    fn close(mut self) {
        let files = self.0.take();
        if bounded(move || drop(files)).is_none() {
            red(format!(
                "closing the held files in B: no return within {CALL_TIMEOUT:?}"
            ));
        }
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        if let Some(files) = self.0.take() {
            std::thread::spawn(move || drop(files));
        }
    }
}

/// How many reads of inode `ino` jjfsd's request log `log` has.
fn logged_reads(log: &Path, ino: u64) -> usize {
    let text =
        std::fs::read_to_string(log).unwrap_or_else(|err| panic!("{}: {err}", log.display()));
    launch::logged_reads(&text, ino)
}

/// Opens `path` in `mount` and reads it whole through the handle, which
/// stays open, after dropping the kernel's pages of the file
/// (`POSIX_FADV_DONTNEED`, best-effort), so that the read goes to jjfsd.
/// `log` is the mount's jjfsd request log: the read must add a `READ` of
/// the file's inode to it (up to three tries), else the test proves
/// nothing about what jjfsd keeps of an open file and fails as a harness
/// error. The handle goes into `held` as soon as it is open, so that it is
/// never closed on the test thread, even on a failure here.
fn hold(held: &mut Held, mount: &Path, path: &'static str, log: &Path) {
    use std::os::unix::fs::MetadataExt as _;
    let opened = bounded({
        let file = mount.join(path);
        move || std::fs::File::open(file).and_then(|file| Ok((file.metadata()?.ino(), file)))
    });
    let (ino, handle) = match opened {
        Some(Ok(opened)) => opened,
        Some(Err(err)) => red(format!("open {path} in B: {err}")),
        None => red(format!(
            "open {path} in B: no return within {CALL_TIMEOUT:?}"
        )),
    };
    held.files().push(handle);
    for _ in 0..3 {
        let before = logged_reads(log, ino);
        let mut handle = held.files().pop().unwrap();
        let read = bounded(move || -> (std::fs::File, std::io::Result<usize>) {
            use std::io::Read as _;
            use std::io::Seek as _;
            drop_pages(&handle);
            let read = handle
                .rewind()
                .and_then(|()| handle.read_to_end(&mut Vec::new()));
            (handle, read)
        });
        match read {
            Some((handle, Ok(_))) => held.files().push(handle),
            Some((handle, Err(err))) => {
                held.files().push(handle);
                red(format!("read {path} in B: {err}"))
            }
            None => red(format!(
                "read {path} in B: no return within {CALL_TIMEOUT:?}"
            )),
        }
        if logged_reads(log, ino) > before {
            return;
        }
    }
    panic!(
        "three held reads of {path} (inode {ino}) in B did not reach jjfsd (no READ of it in {}): \
         the kernel served them from its pages",
        log.display()
    );
}

#[cfg(target_os = "linux")]
fn drop_pages(file: &std::fs::File) {
    use std::os::fd::AsRawFd as _;
    // SAFETY: a valid descriptor; the call only drops cached pages.
    let err = unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
    assert_eq!(err, 0, "posix_fadvise");
}

/// Mount tests run on Linux only (`Backend::needs`).
#[cfg(not(target_os = "linux"))]
fn drop_pages(_file: &std::fs::File) {
    unreachable!("mount tests run on Linux only")
}

fn body(backend: Backend) {
    let mut stack = Stack::start(backend);
    let a: PathBuf = stack.mount.clone();
    let fixture_commit = stack.fixture_commit.clone();

    let v1 = commit_version(&stack, &a, Version::V1, "version 1");
    let v2 = commit_version(&stack, &a, Version::V2, "version 2");
    for (commit, version) in [(&v1, Version::V1), (&v2, Version::V2)] {
        for (path, bytes) in expected(version) {
            if let Some(bytes) = bytes {
                check!(
                    stack.file_at(commit, path) == bytes,
                    "{path} at {version:?} ({commit}) in the backend is not what A wrote"
                );
            }
        }
    }

    let b = stack.add_workspace("b");
    let c = stack.add_workspace("c");
    let b_log = stack.workspace_jjfsd_log("b");
    jj_in(&stack, &b, &["new", &v1]);
    check!(
        parent_commit(&stack, &b) == v1,
        "B's @- after `jj new {v1}`"
    );
    check!(
        parent_commit(&stack, &c) == fixture_commit,
        "C's @- is not the fixture commit"
    );

    let mut mounts = [
        ("A", a, Version::V2),
        ("B", b.clone(), Version::V1),
        ("C", c.clone(), Version::Fixture),
    ];
    check_versions("first read, before any move", &mounts);
    check_versions("second read, before any move", &mounts);

    // B moves while it holds two changed files open, then back.
    for (to, commit) in [(Version::V2, &v2), (Version::V1, &v1)] {
        let mut held = Held(Some(Vec::new()));
        for path in [SAME, BIG] {
            hold(&mut held, &b, path, &b_log);
        }
        let started = std::time::Instant::now();
        jj_in(&stack, &b, &["new", commit]);
        loud(&format!(
            "{TEST}: jj new in B ({:?} to {to:?}) took {:?}",
            mounts[1].2,
            started.elapsed()
        ));
        // `jj log` reads no file content through jjfsd.
        check!(
            parent_commit(&stack, &b) == *commit,
            "B's @- after `jj new {commit}`"
        );
        mounts[1].2 = to;
        check_versions(&format!("right after B moved to {to:?}"), &mounts);
        held.close();
        check_versions(&format!("after B moved to {to:?}, handles closed"), &mounts);
    }

    // C moves from the fixture commit, where `ver/` is absent, to V1.
    jj_in(&stack, &c, &["new", &v1]);
    mounts[2].2 = Version::V1;
    check_versions("right after C moved to V1", &mounts);
}
