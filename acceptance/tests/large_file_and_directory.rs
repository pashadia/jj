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

//! The 10 MiB file and the directory of 1,000 entries through the mount,
//! each read cold (the first access after the mount starts) and then warm.
//!
//! * `stat` of `big.bin` before anything reads it gives its size.
//! * Then `ls -l many/` lists exactly the 1,000 entries, cold then warm.
//! * Then `cat big.bin` gives the fixture's bytes (SHA-256), cold then warm.
//! * After jjfsd restarts (a new mount: nothing cached in jjfsd or in the
//!   kernel), `dd` reads byte ranges, from a fixed seed and at the start,
//!   the middle, the end and the last partial block, cold then warm; each
//!   must be the fixture's bytes.
//!
//! Two more checks count jj-daemon's fetches of `big.bin`: its reads of
//! the file's content from the backend, as `jj-daemon debug stats --socket`
//! reports them by path (`fetches`: how many reads, and their bytes). Each
//! check takes the difference of two readings around a window.
//!
//! * `stat` does not download the file: from before the `stat` until just
//!   before the cold `cat`, a window that covers both listings and
//!   [`SETTLE`] after them, jj-daemon does not fetch `big.bin`. A download
//!   that `stat` starts in the background is counted there.
//! * The cold `cat` fetches the file once: one fetch, of the file's size,
//!   not one per read call (the kernel hands `cat`'s reads to jjfsd in
//!   calls of at most a few hundred KiB, tens of calls for this file).
//!   Any other count or size fails the check, its message naming the
//!   possible causes. Only a cold read during which jj-daemon answered
//!   `ReadFile` requests (`vfs_requests`) but counted no fetch at all, of
//!   any path it counts one by one or of the others it counts together, is
//!   a harness error: the counter no longer sees the reads.
//!
//! The first reading, before the `stat`, must show no fetch of `big.bin`
//! either: nothing may have downloaded it while the stack started.
//!
//! jj-daemon counts a limited number of paths one by one and the others
//! together; a reading with `capped` set is a harness error, since the
//! fetches of `big.bin` might then not be counted under its path. The
//! fetches of the listings, of the warm `cat` and of the `dd` passes are
//! printed, not asserted.
//!
//! The stat window's end reading is the cold `cat`'s start reading, so no
//! fetch falls between the two windows: a download that `stat` starts
//! later falls into the cold `cat`'s window, and fails that check if the
//! `cat` fetches the file again. If the `cat` reuses that download instead,
//! the test cannot tell it from a prefetch, and it passes.
//!
//! The counters are jj-daemon's, whatever the backend: on the server
//! backend they count what jj-daemon reads from jj-server. That variant is
//! known red at the stack's start, like every flow test, because jj-daemon
//! cannot load a workspace from jj-server.
//!
//! The timings of the full read and of the listing, cold and warm, are
//! printed next to the targets proposed upstream (under 3 s for the cold
//! read, under 1 s for the cold listing, under 50 ms for the warm listing),
//! and not asserted. They include starting `bash`.

use std::collections::BTreeSet;
use std::time::Duration;

use jj_acceptance::Backend;
use jj_acceptance::Stack;
use jj_acceptance::check;
use jj_acceptance::check_eq;
use jj_acceptance::expect_red;
use jj_acceptance::fixture;
use jj_acceptance::launch;
use jj_acceptance::launch::OrRed as _;
use jj_acceptance::process::CmdOutput;
use jj_acceptance::red::loud;
use jj_acceptance::run_test;
use jj_acceptance::stack::Process;
use jj_acceptance::stack::SERVER_RED_EXPECTED;
use jj_acceptance::stack::SERVER_RED_REASON;

const TEST: &str = "large_file_and_directory";
const BIG: &str = fixture::paths::BIG;
const MANY_DIR: &str = "many";
/// The end of the `stat` window: after both listings, before the cold
/// `cat`.
const SETTLE: Duration = Duration::from_secs(2);
/// `dd`'s block size: it does not divide 10 MiB, so the last block is
/// partial (760 bytes).
const BLOCK: usize = 3000;
/// The seed of the random ranges.
const SEED: u64 = 0x6464_7261_6e67_6573;
const RANDOM_RANGES: usize = 7;
const SCRIPT_TIMEOUT: Duration = Duration::from_secs(60);
/// The targets proposed upstream; printed, not asserted.
const TARGET_COLD_READ: Duration = Duration::from_secs(3);
const TARGET_COLD_LISTING: Duration = Duration::from_secs(1);
const TARGET_WARM_LISTING: Duration = Duration::from_millis(50);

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
    let mut stack = Stack::start(backend);
    let size = fixture::BIG_SIZE as u64;

    // stat before any read; its window runs on over both listings and a
    // settle time, until just before the cold cat.
    let before = stats(&stack);
    check!(
        before.of_big().count == 0,
        "before any access to {BIG}, {}: nothing may download it while the stack starts",
        before.of_big()
    );
    let (output, _) = run(&stack, &format!("stat -c %s -- {BIG}"));
    check_eq!(
        output.stdout_str().trim(),
        size.to_string(),
        "the size of {BIG} from stat"
    );

    // The listing, cold then warm.
    for pass in ["cold", "warm"] {
        let (output, fetched) = run(&stack, &format!("ls -l -- {MANY_DIR}"));
        check_listing(&output.stdout_str());
        loud(&format!(
            "{TEST}: {pass} ls -l {MANY_DIR}/ ({} entries): {:?}, target {:?}; {fetched}",
            fixture::MANY,
            output.elapsed,
            if pass == "cold" {
                TARGET_COLD_LISTING
            } else {
                TARGET_WARM_LISTING
            }
        ));
    }
    std::thread::sleep(SETTLE);
    let boundary = stats(&stack);
    let fetched = Fetches::between(&before, &boundary);
    loud(&format!(
        "{TEST}: stat {BIG}, from the stat until before the cold cat (both listings and \
         {SETTLE:?}): {fetched}"
    ));
    check!(
        fetched.count == 0,
        "from the stat of {BIG} until before the cold cat (both listings and {SETTLE:?}), \
         {fetched} (the file has {size} bytes): stat must not download the file"
    );

    // The full read, cold then warm. The cold cat's window starts where
    // the stat window ends.
    let mut start = Some(boundary);
    for pass in ["cold", "warm"] {
        let from = start.take().unwrap_or_else(|| stats(&stack));
        let (output, fetched, to) = run_from(&stack, &format!("cat -- {BIG} | sha256sum"), &from);
        check_eq!(
            output
                .stdout_str()
                .split_whitespace()
                .next()
                .unwrap_or_default(),
            fixture::BIG_SHA256,
            "SHA-256 of the {pass} cat {BIG}"
        );
        let target = if pass == "cold" {
            format!(", target {TARGET_COLD_READ:?}")
        } else {
            String::new()
        };
        loud(&format!(
            "{TEST}: {pass} cat {BIG} (10 MiB): {:?}{target}; {fetched}",
            output.elapsed
        ));
        if pass == "cold" {
            let read_files = to.read_file_requests() - from.read_file_requests();
            let all = to.all_fetches() - from.all_fetches();
            assert!(
                !(read_files > 0 && all == 0),
                "for a cold read of {BIG}, jj-daemon answered {read_files} ReadFile requests but \
                 counted no fetch of any path: `jj-daemon debug stats` no longer counts the reads \
                 that serve jjfsd, so this test cannot tell how often the file is fetched"
            );
            check!(
                fetched.count == 1 && fetched.bytes == size,
                "for a cold sequential read of {BIG}, {fetched} (the file has {size} bytes; \
                 {read_files} ReadFile requests, {all} fetches of any path): the file must be \
                 fetched once, whole, not once per read call. No fetch means the content came \
                 from elsewhere (a cache, or a download before this window); fewer bytes a \
                 partial read; more fetches or bytes a fetch per read call or a duplicate; or the \
                 counter changed"
            );
        }
    }

    // Byte ranges on a new mount, cold then warm.
    stack.restart(Process::Jjfsd);
    let big = fixture::big_content();
    let ranges = ranges();
    let script = ranges
        .iter()
        .map(|(skip, count)| {
            format!(
                "dd if={BIG} bs={BLOCK} skip={skip} count={count} iflag=fullblock status=none | \
                 sha256sum"
            )
        })
        .collect::<Vec<_>>()
        .join(" && ");
    for pass in ["cold", "warm"] {
        let (output, fetched) = run(&stack, &script);
        let seen: Vec<String> = output
            .stdout_str()
            .lines()
            .map(|line| {
                line.split_whitespace()
                    .next()
                    .unwrap_or_default()
                    .to_owned()
            })
            .collect();
        let expected: Vec<String> = ranges
            .iter()
            .map(|(skip, count)| {
                let start = skip * BLOCK;
                let end = ((skip + count) * BLOCK).min(big.len());
                fixture::sha256_hex(&big[start..end])
            })
            .collect();
        check_eq!(
            seen,
            expected,
            "SHA-256 of the {pass} dd ranges (skip, count) in blocks of {BLOCK} bytes: {ranges:?}"
        );
        loud(&format!(
            "{TEST}: {pass} dd of {} ranges: {:?}; {fetched}",
            ranges.len(),
            output.elapsed
        ));
    }
}

/// Runs `script` in the mount: it must succeed with nothing on stderr.
/// Returns its output and jj-daemon's fetches of [`BIG`] meanwhile.
fn run(stack: &Stack, script: &str) -> (CmdOutput, Fetches) {
    let (output, fetched, _) = run_from(stack, script, &stats(stack));
    (output, fetched)
}

/// [`run`], counting jj-daemon's fetches from the reading `before`; also
/// returns the reading after the script.
fn run_from(stack: &Stack, script: &str, before: &Stats) -> (CmdOutput, Fetches, Stats) {
    let output = stack
        .sh(&format!("set -o pipefail; {script}"), SCRIPT_TIMEOUT)
        .no_timeout();
    let after = stats(stack);
    let fetched = Fetches::between(before, &after);
    check!(
        output.success() && output.stderr.is_empty(),
        "in the mount: {}",
        output.describe()
    );
    (output, fetched, after)
}

/// One reading of jj-daemon's counters (`jj-daemon debug stats`).
struct Stats(serde_json::Value);

/// Reads jj-daemon's counters. Panics, as a harness error, if jj-daemon
/// no longer counts every path one by one (`capped`).
fn stats(stack: &Stack) -> Stats {
    let stats = launch::daemon_stats(&stack.ctx, &stack.socket).or_red();
    assert_eq!(
        stats["capped"],
        serde_json::Value::Bool(false),
        "jj-daemon counts no more paths one by one, so fetches of {BIG} may not show under its \
         path: {stats}"
    );
    assert!(
        stats["fetches"].is_object(),
        "`jj-daemon debug stats` has no `fetches` object: {stats}"
    );
    Stats(stats)
}

/// jj-daemon's fetches of [`BIG`] between two readings.
#[derive(Clone, Copy, Debug)]
struct Fetches {
    count: u64,
    bytes: u64,
}

impl Fetches {
    fn between(start: &Stats, end: &Stats) -> Self {
        let (start, end) = (start.of_big(), end.of_big());
        Self {
            count: end.count - start.count,
            bytes: end.bytes - start.bytes,
        }
    }
}

impl std::fmt::Display for Fetches {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "jj-daemon fetched {BIG} {} times ({} bytes)",
            self.count, self.bytes
        )
    }
}

impl Stats {
    /// The `ReadFile` requests jj-daemon has answered so far.
    fn read_file_requests(&self) -> u64 {
        self.0["vfs_requests"]["read_file"]
            .as_u64()
            .unwrap_or_else(|| {
                panic!(
                    "`jj-daemon debug stats` has no vfs_requests.read_file: {}",
                    self.0
                )
            })
    }

    /// The fetches of every path so far: those jj-daemon counts one by one
    /// and the others, which it counts together.
    fn all_fetches(&self) -> u64 {
        let count = |counts: &serde_json::Value| {
            counts["count"].as_u64().unwrap_or_else(|| {
                panic!("`jj-daemon debug stats` has a fetch counter without count: {counts}")
            })
        };
        let by_path = self.0["fetches"]
            .as_object()
            .expect("checked by stats()")
            .values()
            .map(count)
            .sum::<u64>();
        by_path + count(&self.0["fetches_other"])
    }

    /// The fetches of [`BIG`] so far: none if jj-daemon has not counted
    /// the path yet.
    fn of_big(&self) -> Fetches {
        let Some(counts) = self.0["fetches"].get(BIG) else {
            return Fetches { count: 0, bytes: 0 };
        };
        let field = |name: &str| {
            counts[name].as_u64().unwrap_or_else(|| {
                panic!("`jj-daemon debug stats` has no {name} for {BIG}: {counts}")
            })
        };
        Fetches {
            count: field("count"),
            bytes: field("bytes"),
        }
    }
}

/// `ls -l many/` lists exactly the fixture's entries of `many/`.
fn check_listing(listing: &str) {
    let names: BTreeSet<&str> = listing
        .lines()
        .filter(|line| !line.starts_with("total "))
        .filter_map(|line| line.split_whitespace().nth(8))
        .collect();
    let expected: BTreeSet<String> = fixture::manifest()
        .into_keys()
        .filter_map(|path| {
            path.strip_prefix(&format!("{MANY_DIR}/"))
                .map(str::to_owned)
        })
        .collect();
    let expected: BTreeSet<&str> = expected.iter().map(String::as_str).collect();
    check!(
        names == expected,
        "ls -l {MANY_DIR}/ lists {} entries; not in the fixture: {:?}; missing: {:?}",
        names.len(),
        names.difference(&expected).take(10).collect::<Vec<_>>(),
        expected.difference(&names).take(10).collect::<Vec<_>>()
    );
}

/// The `dd` ranges, `(skip, count)` in blocks of [`BLOCK`] bytes: the
/// first block, three blocks around the middle, two full blocks before the
/// last, the last (partial) block alone, five blocks from the one before
/// the last (past the end), and [`RANDOM_RANGES`] ranges of 1 to 64 blocks
/// from [`SEED`].
fn ranges() -> Vec<(usize, usize)> {
    let blocks = fixture::BIG_SIZE.div_ceil(BLOCK);
    let last = blocks - 1;
    let mut ranges = vec![
        (0, 1),
        (blocks / 2 - 1, 3),
        (last - 2, 2),
        (last, 1),
        (last - 1, 5),
    ];
    let mut state = SEED;
    let mut next = || {
        // splitmix64
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) as usize
    };
    for _ in 0..RANDOM_RANGES {
        let skip = next() % blocks;
        let count = 1 + next() % 64;
        ranges.push((skip, count));
    }
    ranges
}
