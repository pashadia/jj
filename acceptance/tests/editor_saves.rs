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

//! Editors' save patterns in the mount, each on its own file, with bash and
//! coreutils:
//!
//! * Atomic save of the 10 MiB `big.bin`: write `big.bin.tmp`, fsync it
//!   (`sync FILE`, which opens the file and calls fsync(2)), rename it over
//!   `big.bin`. A reader opened `big.bin` before and read its first 1 MiB:
//!   bash holds the file open as fd 3, `dd` reads from that fd before the
//!   rename and `cat` reads the rest after it, both into one `sha256sum`.
//!   The reader must get exactly the old bytes, with no EIO; `cat big.bin`,
//!   right after the rename, the new ones. A large file, so that the reads
//!   after the rename are not all served from what the kernel read ahead
//!   before it.
//! * Vim's save: create `.guide.md.swp` and write it twice; rename
//!   `guide.md` to `guide.md~`, write a new `guide.md`, delete `guide.md~`
//!   (Vim's `writebackup` with `backupcopy=auto`); delete the swap file.
//! * In-place save: truncate `src/lib.rs` to 0 bytes, then append the new
//!   content.
//!
//! Afterwards the backend's working-copy commit must change exactly these
//! three files from the fixture, with their final bytes, and still so
//! after a quiet window of one throttle interval and margin, and the mount
//! must serve the same bytes. A snapshot taken while the swap or backup
//! file existed may hold it (the overlay ignores nothing yet); the newest
//! snapshot, after both were deleted, must not.

use std::time::Duration;

use jj_acceptance::Backend;
use jj_acceptance::Stack;
use jj_acceptance::check;
use jj_acceptance::check_eq;
use jj_acceptance::expect_red;
use jj_acceptance::fixture;
use jj_acceptance::process::poll_until;
use jj_acceptance::run_test;
use jj_acceptance::stack::SERVER_RED_EXPECTED;
use jj_acceptance::stack::SERVER_RED_REASON;
use jj_acceptance::stack::SNAPSHOT_INTERVAL;

const TEST: &str = "editor_saves";
/// jj-daemon snapshots a dirty mount within 2 s; the rest is margin.
const SNAPSHOT_WAIT: Duration = Duration::from_secs(10);
/// Long enough for a snapshot that the throttle delayed to start and land.
const QUIET_WINDOW: Duration = SNAPSHOT_INTERVAL.saturating_add(Duration::from_secs(3));

const ATOMIC: &str = fixture::paths::BIG;
const ATOMIC_BYTES: &str = "saved atomically\n";
/// What the reader reads before the rename.
const READ_BEFORE: usize = 1024 * 1024;
const VIM: &str = fixture::paths::GUIDE;
const VIM_SWAP: &str = "docs/.guide.md.swp";
const VIM_BACKUP: &str = "docs/guide.md~";
const VIM_BYTES: &str = "saved like Vim\n";
const IN_PLACE: &str = fixture::paths::LIB;
const IN_PLACE_BYTES: &str = "pub fn answer() -> u32 {\n    48\n}\n";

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
    let before_commit = stack.working_copy_commit(&stack.head_operation());

    check_atomic_save(&stack);
    stack.sh_ok(&format!(
        "set -e
         printf '%s' 'swap, first write' > {VIM_SWAP}
         printf '%s' 'swap, second write' >> {VIM_SWAP}
         mv {VIM} {VIM_BACKUP}
         printf '%s' '{VIM_BYTES}' > {VIM}
         rm {VIM_BACKUP}
         rm {VIM_SWAP}"
    ));
    stack.sh_ok(&format!(
        "truncate -s 0 {IN_PLACE} && printf '%s' '{IN_PLACE_BYTES}' >> {IN_PLACE}"
    ));

    // Until the working-copy commit at the head changes exactly the three
    // files, with their final bytes. An earlier snapshot may hold the swap
    // or backup file, or lack `guide.md` (between Vim's rename and write),
    // so `file_at` runs only once the summary is right.
    let saved = [
        (ATOMIC, ATOMIC_BYTES),
        (VIM, VIM_BYTES),
        (IN_PLACE, IN_PLACE_BYTES),
    ];
    let expected_summary = format!("M {ATOMIC}\nM {VIM}\nM {IN_PLACE}\n");
    let final_state = |commit: &str| {
        let summary = stack.diff_summary(&before_commit, commit);
        let bytes: Vec<String> = if summary == expected_summary {
            saved
                .iter()
                .map(|(path, _)| String::from_utf8_lossy(&stack.file_at(commit, path)).into_owned())
                .collect()
        } else {
            Vec::new()
        };
        let done = bytes.len() == saved.len()
            && bytes
                .iter()
                .zip(&saved)
                .all(|(seen, (_, expected))| seen == expected);
        (done, summary, bytes)
    };
    let mut commit = String::new();
    let mut last = (false, String::new(), Vec::new());
    let landed = poll_until(SNAPSHOT_WAIT, || {
        commit = stack.working_copy_commit(&stack.head_operation());
        last = final_state(&commit);
        last.0
    });
    check!(
        landed,
        "no snapshot that changes exactly {ATOMIC}, {VIM} and {IN_PLACE}, with their final bytes, \
         within {SNAPSHOT_WAIT:?}; the latest working-copy commit {commit} changes, from the \
         fixture:\n{}and has {:?}",
        last.1,
        last.2
    );

    // No later snapshot changes that: the swap and backup files, deleted
    // before it, stay out of the newest snapshot.
    std::thread::sleep(QUIET_WINDOW);
    let newest = stack.working_copy_commit(&stack.head_operation());
    let (done, summary, bytes) = final_state(&newest);
    check!(
        done,
        "{QUIET_WINDOW:?} after the snapshot with the final bytes, the newest working-copy commit \
         {newest} changes, from the fixture:\n{summary}and has {bytes:?}; expected \
         exactly:\n{expected_summary}"
    );

    for (path, bytes) in saved {
        check_eq!(
            stack.sh_ok(&format!("cat {path}")),
            bytes,
            "{path} in the mount after the saves"
        );
    }
}

/// The atomic save, with a reader that holds the old file open across the
/// rename.
fn check_atomic_save(stack: &Stack) {
    let root = &stack.ctx.root;
    let dd_stats = root.join("reader-dd-stats");
    let old_hash = root.join("reader-sha256");
    let new_reader = root.join("new-reader");
    let output = stack
        .sh(
            &format!(
                "set -e -o pipefail
                 exec 3< {ATOMIC}
                 {{
                   dd bs={READ_BEFORE} count=1 iflag=fullblock <&3 2> {dd_stats}
                   printf '%s' '{ATOMIC_BYTES}' > {ATOMIC}.tmp
                   sync {ATOMIC}.tmp
                   mv {ATOMIC}.tmp {ATOMIC}
                   cat {ATOMIC} > {new}
                   cat <&3
                 }} | sha256sum > {hash}
                 exec 3<&-",
                dd_stats = dd_stats.display(),
                hash = old_hash.display(),
                new = new_reader.display(),
            ),
            Duration::from_secs(60),
        )
        .no_timeout();
    let dd_stats = std::fs::read_to_string(&dd_stats).unwrap_or_default();
    check!(
        !output.stderr_str().contains("Input/output error")
            && !dd_stats.contains("Input/output error"),
        "EIO in the atomic save of {ATOMIC}: {}\ndd: {dd_stats}",
        output.describe()
    );
    check!(
        output.success(),
        "the atomic save of {ATOMIC} with a reader holding it open: {}\ndd: {dd_stats}",
        output.describe()
    );
    // `1+0 records in`: one full block of `READ_BEFORE` bytes.
    check!(
        dd_stats.contains("1+0 records in"),
        "the reader must read {READ_BEFORE} bytes of {ATOMIC} before the rename: dd says \
         {dd_stats}"
    );
    let old_hash = std::fs::read_to_string(&old_hash).unwrap();
    check_eq!(
        old_hash.split_whitespace().next().unwrap_or_default(),
        fixture::BIG_SHA256,
        "SHA-256 of what a reader that opened {ATOMIC} before the rename read, before and after \
         it: the old bytes"
    );
    check_eq!(
        String::from_utf8_lossy(&std::fs::read(&new_reader).unwrap()),
        ATOMIC_BYTES,
        "{ATOMIC} opened right after the rename"
    );
}
