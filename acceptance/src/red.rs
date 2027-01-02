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

//! Outcomes: skip versus fail, known red tests, and the report.
//!
//! * [`run_test`] wraps every test. A missing prerequisite (a binary's
//!   variable unset, no FUSE) skips the test loudly: a `SKIPPED` line on
//!   stderr and a `skipped` entry in the report. With `JJ_VFS_REQUIRE_E2E=1`
//!   it fails instead. A variable that names no executable always fails.
//! * Assertions about the system under test fail with a message that starts
//!   with `RED:` (`check!`, `check_eq!`, [`red`]); harness errors fail with any other
//!   message.
//! * [`expect_red`] marks a test as known red, like git's
//!   `test_expect_failure`: a `RED:` failure that contains the expected text
//!   passes the test and is reported as `known_red`; a pass fails it with
//!   `FIXED:` so the marker gets removed; any other failure fails it.
//!   Nested `expect_red`s pass a `RED:` failure that the inner one does not
//!   expect on to the outer one, so a test can be red for an outer reason
//!   (a backend not loadable yet) and, behind it, for an inner one.
//! * Each test appends JSON lines `{test, backend, outcome, message}` to
//!   `$JJ_ACCEPTANCE_REPORT` when set: `started` first, then one of `green`,
//!   `known_red`, `fixed`, `skipped`, `failed`. The outcome's line also has
//!   `measurements`, the timings the test recorded with [`measure`]
//!   (`{name, seconds, bound_seconds}`), so that a timing creeping towards
//!   its bound shows before it fails. The `acceptance-report` binary turns
//!   them into Markdown tables.

use std::any::Any;
use std::cell::RefCell;
use std::io::Write as _;
use std::panic::AssertUnwindSafe;
use std::time::Duration;

use crate::launch::Bin;

/// A prerequisite of a test.
#[derive(Clone, Copy, Debug)]
pub enum Need {
    Bin(Bin),
    Fuse,
    /// Linux: `/proc`, `PR_SET_PDEATHSIG`. Every test that starts a process
    /// needs it, so the process code (`waitid` with `WNOWAIT`) runs on Linux
    /// only. FUSE implies it.
    Linux,
    /// [`SMALL_FS`] names a directory with `local/` and `server/`, each a
    /// small filesystem of its own that the test may fill.
    SmallFs,
    /// `git` on `PATH`, for a fixture that jj can't make (see
    /// [`crate::Stack::start_with_submodules`]).
    Git,
}

/// The variable for [`Need::SmallFs`].
pub const SMALL_FS: &str = "JJ_ACCEPTANCE_SMALL_FS";

/// Everything a test on a full stack needs: every binary and FUSE.
pub const STACK_LOCAL: &[Need] = &[
    Need::Bin(Bin::Jj),
    Need::Bin(Bin::JjDaemon),
    Need::Bin(Bin::Jjfsd),
    Need::Fuse,
];
pub const STACK_SERVER: &[Need] = &[
    Need::Bin(Bin::Jj),
    Need::Bin(Bin::JjDaemon),
    Need::Bin(Bin::Jjfsd),
    Need::Bin(Bin::JjServer),
    Need::Bin(Bin::JjServerCli),
    Need::Fuse,
];

thread_local! {
    static CURRENT: RefCell<Option<String>> = const { RefCell::new(None) };
    static KNOWN_RED: RefCell<Option<String>> = const { RefCell::new(None) };
    static TEARDOWN_PROBLEMS: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
    /// The timings recorded with [`measure`] by the running test.
    static MEASUREMENTS: RefCell<Vec<serde_json::Value>> = const { RefCell::new(Vec::new()) };
    /// How many `expect_red` calls enclose the running code.
    static EXPECT_RED_DEPTH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Fails the current check: the system under test does not behave as
/// expected.
#[track_caller]
pub fn red(message: impl std::fmt::Display) -> ! {
    panic!("RED: {message}")
}

/// `assert!` for the system under test: fails with a `RED:` message.
#[macro_export]
macro_rules! check {
    ($condition:expr, $($message:tt)+) => {
        if !$condition {
            $crate::red::red(format_args!($($message)+));
        }
    };
}

/// `assert_eq!` for the system under test.
#[macro_export]
macro_rules! check_eq {
    ($seen:expr, $expected:expr, $($message:tt)+) => {
        match (&$seen, &$expected) {
            (seen, expected) => {
                if seen != expected {
                    $crate::red::red(format_args!(
                        "{}\n  seen:     {:?}\n  expected: {:?}",
                        format_args!($($message)+),
                        seen,
                        expected
                    ));
                }
            }
        }
    };
}

/// Records a teardown problem (a mount left behind) of the current test:
/// the test fails even if it is a known red.
pub fn record_teardown_problem(problem: String) {
    TEARDOWN_PROBLEMS.with(|problems| problems.borrow_mut().push(problem));
}

/// Whether the temporary root should be kept although the test passes.
pub fn keep_requested() -> bool {
    std::env::var("JJ_ACCEPTANCE_KEEP").as_deref() == Ok("1")
        || TEARDOWN_PROBLEMS.with(|problems| !problems.borrow().is_empty())
}

fn require_e2e() -> bool {
    std::env::var("JJ_VFS_REQUIRE_E2E").as_deref() == Ok("1")
}

/// What is missing for `needs`, if anything.
fn missing(needs: &[Need]) -> Vec<String> {
    let mut missing = Vec::new();
    for need in needs {
        match need {
            Need::Bin(bin) => {
                if let Err(what) = crate::launch::locate(*bin) {
                    missing.push(what);
                }
            }
            Need::Fuse => {
                if let Err(what) = crate::mount::fuse_available() {
                    missing.push(what);
                }
            }
            Need::Linux => {
                if !cfg!(target_os = "linux") {
                    missing.push(format!("needs Linux (this is {})", std::env::consts::OS));
                }
            }
            Need::Git => {
                let mut probe = std::process::Command::new("git");
                probe.arg("--version");
                match crate::process::quick_command(probe, crate::mount::PROBE_TIMEOUT) {
                    Ok(output) if output.status.success() => {}
                    Ok(output) => missing.push(format!("git --version failed: {}", output.status)),
                    Err(crate::process::QuickError::Failed(err)) => {
                        missing.push(format!("git --version: {err}"));
                    }
                    Err(err) => panic!("probe `git --version`: {err}"),
                }
            }
            Need::SmallFs => {
                if std::env::var_os(SMALL_FS).is_none_or(|dir| dir.is_empty()) {
                    missing.push(format!(
                        "{SMALL_FS} is unset: it names a directory with `local/` and `server/`, \
                         each a small filesystem of its own that the test fills (see \
                         acceptance/README.md)"
                    ));
                }
            }
        }
    }
    missing
}

/// Runs one test: checks its prerequisites, runs `body`, reports.
///
/// `test` is the test's name in the report (for example
/// `read_through_mount`), `backend` its backend (`local`, `server`, or
/// another label for tests that have none).
pub fn run_test(test: &str, backend: &str, needs: &[Need], body: impl FnOnce()) {
    let full_name = format!("{test}::{backend}");
    CURRENT.with(|current| *current.borrow_mut() = Some(full_name.clone()));
    KNOWN_RED.with(|known| known.borrow_mut().take());
    TEARDOWN_PROBLEMS.with(|problems| problems.borrow_mut().clear());
    MEASUREMENTS.with(|measurements| measurements.borrow_mut().clear());

    // First, so that a test killed while probing its prerequisites (a hung
    // probe hit by nextest's timeout) shows as "started" in the report.
    report(test, backend, "started", "");
    let missing = match std::panic::catch_unwind(|| missing(needs)) {
        Ok(missing) => missing,
        Err(payload) => {
            report(test, backend, "failed", &panic_message(&*payload));
            std::panic::resume_unwind(payload);
        }
    };
    if !missing.is_empty() {
        let what = missing.join("; ");
        if require_e2e() {
            report(
                test,
                backend,
                "failed",
                &format!("JJ_VFS_REQUIRE_E2E=1 and {what}"),
            );
            panic!("JJ_VFS_REQUIRE_E2E=1 but a prerequisite is missing: {what}");
        }
        loud(&format!("SKIPPED {full_name}: {what}"));
        report(test, backend, "skipped", &what);
        return;
    }

    let result = std::panic::catch_unwind(AssertUnwindSafe(body));
    let teardown = TEARDOWN_PROBLEMS.with(|problems| problems.borrow().join("; "));
    match result {
        Ok(()) if !teardown.is_empty() => {
            report(test, backend, "failed", &teardown);
            panic!("teardown: {teardown}");
        }
        Ok(()) => match KNOWN_RED.with(|known| known.borrow_mut().take()) {
            Some(message) => {
                if std::env::var("JJ_ACCEPTANCE_KEEP").as_deref() != Ok("1") {
                    crate::process::discard_kept_roots();
                }
                report(test, backend, "known_red", &message);
            }
            None => report(test, backend, "green", ""),
        },
        Err(payload) => {
            let mut message = panic_message(&*payload);
            if !teardown.is_empty() {
                message = format!("{message}\nteardown: {teardown}");
            }
            let outcome = if message.starts_with("FIXED:") {
                "fixed"
            } else {
                "failed"
            };
            report(test, backend, outcome, &message);
            std::panic::resume_unwind(payload);
        }
    }
}

/// Marks `body` as known red: it must fail with a `RED:` message that
/// contains `expected`. `reason` says why it is red today. Delete the
/// `expect_red` call (keep the body) when the feature lands.
///
/// Inside another `expect_red`, a `RED:` failure without `expected` goes
/// on to the outer one unchanged; at the outermost, it fails the test.
pub fn expect_red(reason: &str, expected: &str, body: impl FnOnce()) {
    let test = CURRENT.with(|current| current.borrow().clone().unwrap_or_default());
    let outer = EXPECT_RED_DEPTH.with(|depth| {
        depth.set(depth.get() + 1);
        depth.get() - 1
    });
    let result = std::panic::catch_unwind(AssertUnwindSafe(body));
    EXPECT_RED_DEPTH.with(|depth| depth.set(outer));
    match result {
        Ok(()) => panic!("FIXED: {test} passes now; remove expect_red(\"{reason}\")"),
        Err(payload) => {
            let message = panic_message(&*payload);
            if message.starts_with("RED:") && message.contains(expected) {
                loud(&format!(
                    "KNOWN RED {test}: {message}\n  (expected: {reason})"
                ));
                KNOWN_RED.with(|known| *known.borrow_mut() = Some(message));
            } else if message.starts_with("RED:") && outer > 0 {
                std::panic::resume_unwind(payload);
            } else if message.starts_with("RED:") {
                panic!(
                    "red for another reason than expected.\n  expected a RED: containing \
                     {expected:?} ({reason})\n  got: {message}"
                );
            } else {
                std::panic::resume_unwind(payload);
            }
        }
    }
}

/// Records a timing of the running test for the report: `name` says what
/// was timed, `bound` is the most the test allows (a check or a harness
/// error enforces it, not this function). Also prints it on stderr.
pub fn measure(name: &str, value: Duration, bound: Duration) {
    let test = CURRENT.with(|current| current.borrow().clone().unwrap_or_default());
    loud(&format!(
        "MEASURED {test}: {name}: {value:?} (bound {bound:?})"
    ));
    let entry = serde_json::json!({
        "name": name,
        "seconds": value.as_secs_f64(),
        "bound_seconds": bound.as_secs_f64(),
    });
    MEASUREMENTS.with(|measurements| measurements.borrow_mut().push(entry));
}

/// Writes `line` to stderr directly: libtest's output capture only takes
/// `eprintln!`, so a skip shows even in a passing `cargo test` run.
pub fn loud(line: &str) {
    std::io::stderr()
        .write_all(format!("{line}\n").as_bytes())
        .ok();
}

pub fn panic_message(payload: &(dyn Any + Send)) -> String {
    if let Some(message) = payload.downcast_ref::<&str>() {
        (*message).to_owned()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "(a panic without a message)".to_owned()
    }
}

/// Appends one line to `$JJ_ACCEPTANCE_REPORT`, if set.
fn report(test: &str, backend: &str, outcome: &str, message: &str) {
    let Some(path) = std::env::var_os("JJ_ACCEPTANCE_REPORT").filter(|path| !path.is_empty())
    else {
        return;
    };
    let mut line = serde_json::json!({
        "test": test,
        "backend": backend,
        "outcome": outcome,
        "message": message,
    });
    let measurements = MEASUREMENTS.with(|measurements| measurements.borrow().clone());
    if !measurements.is_empty() {
        line["measurements"] = serde_json::Value::Array(measurements);
    }
    // One write per line, with O_APPEND: lines of concurrent tests do not
    // interleave.
    let result = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .and_then(|mut file| file.write_all(format!("{line}\n").as_bytes()));
    if let Err(err) = result {
        eprintln!("cannot append to JJ_ACCEPTANCE_REPORT {path:?}: {err}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn outcome(body: impl FnOnce()) -> Result<Option<String>, String> {
        KNOWN_RED.with(|known| known.borrow_mut().take());
        std::panic::catch_unwind(AssertUnwindSafe(body))
            .map(|()| KNOWN_RED.with(|known| known.borrow_mut().take()))
            .map_err(|payload| panic_message(&*payload))
    }

    #[test]
    fn test_nested_expect_red_passes_an_unexpected_red_outwards() {
        let result = outcome(|| {
            expect_red("outer", "backend", || {
                expect_red("inner", "refused", || red("backend not loadable"));
            });
        });
        assert_eq!(result, Ok(Some("RED: backend not loadable".to_owned())));
    }

    #[test]
    fn test_nested_expect_red_inner_red_makes_the_outer_fixed() {
        let result = outcome(|| {
            expect_red("outer", "backend", || {
                expect_red("inner", "refused", || red("fetch refused"));
            });
        });
        let message = result.unwrap_err();
        assert!(message.starts_with("FIXED:"), "{message}");
    }

    #[test]
    fn test_expect_red_at_the_outermost_fails_on_another_red() {
        let message = outcome(|| expect_red("only", "refused", || red("other"))).unwrap_err();
        assert!(message.starts_with("red for another reason"), "{message}");
    }
}
