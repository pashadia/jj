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

//! The arguments jj needs before it knows whether to take the jj-daemon path.

use std::ffi::OsString;

/// `--vfs`: require a jj-daemon workspace instead of falling back to stock
/// jj. It never reaches stock jj's parser, so stock jj's help is unchanged.
pub const VFS_FLAG: &str = "--vfs";

/// Arguments that decide which path jj takes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EarlyDaemonArgs {
    /// `-R`/`--repository`, the last one if repeated (jj's parser lets later
    /// occurrences override earlier ones).
    pub repository: Option<OsString>,
    /// Whether `--vfs` was given.
    pub vfs: bool,
    /// The arguments with `--vfs` removed.
    pub args: Vec<OsString>,
}

/// Scans `args` (without the program name) for `-R`/`--repository` and
/// `--vfs`, in the forms jj's parser accepts, up to a `--`.
///
/// This doesn't parse the command line: a later, full parse reports any
/// error. It runs on every jj invocation, so it avoids building jj's parser.
pub fn scan(args: impl IntoIterator<Item = OsString>) -> EarlyDaemonArgs {
    let mut scanned = EarlyDaemonArgs::default();
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        let Some(text) = arg.to_str() else {
            scanned.args.push(arg);
            continue;
        };
        if text == "--" {
            scanned.args.push(arg);
            scanned.args.extend(args);
            break;
        }
        if text == VFS_FLAG {
            scanned.vfs = true;
            continue;
        }
        if text == "-R" || text == "--repository" {
            scanned.args.push(arg);
            if let Some(value) = args.next() {
                scanned.repository = Some(value.clone());
                scanned.args.push(value);
            }
            continue;
        }
        let inline_value = text
            .strip_prefix("--repository=")
            .or_else(|| text.strip_prefix("-R=").or_else(|| text.strip_prefix("-R")));
        if let Some(value) = inline_value {
            scanned.repository = Some(value.into());
        }
        scanned.args.push(arg);
    }
    scanned
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scan_strs(args: &[&str]) -> EarlyDaemonArgs {
        scan(args.iter().map(OsString::from))
    }

    fn os(args: &[&str]) -> Vec<OsString> {
        args.iter().map(OsString::from).collect()
    }

    #[test]
    fn test_scan_nothing() {
        let scanned = scan_strs(&["log", "-r", "@"]);
        assert_eq!(scanned.repository, None);
        assert!(!scanned.vfs);
        assert_eq!(scanned.args, os(&["log", "-r", "@"]));
    }

    #[test]
    fn test_scan_repository_forms() {
        for args in [
            &["-R", "repo", "log"][..],
            &["log", "--repository", "repo"],
            &["log", "--repository=repo"],
            &["-Rrepo", "log"],
            &["-R=repo", "log"],
            &["-R", "other", "log", "-R", "repo"],
        ] {
            let scanned = scan_strs(args);
            assert_eq!(scanned.repository, Some("repo".into()), "{args:?}");
            assert_eq!(scanned.args, os(args), "{args:?}");
        }
    }

    #[test]
    fn test_scan_vfs_is_removed() {
        let scanned = scan_strs(&["--vfs", "status"]);
        assert!(scanned.vfs);
        assert_eq!(scanned.args, os(&["status"]));
    }

    #[test]
    fn test_scan_stops_at_double_dash() {
        let scanned = scan_strs(&["file", "show", "--", "-R", "--vfs"]);
        assert_eq!(scanned.repository, None);
        assert!(!scanned.vfs);
        assert_eq!(scanned.args, os(&["file", "show", "--", "-R", "--vfs"]));
    }
}
