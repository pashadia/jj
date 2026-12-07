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

//! Comparing `jj status` outputs across workspaces.
//!
//! Normalized, and nothing else: on the lines `Working copy  (@) :` and
//! `Parent commit (@-):`, the change id and the commit id that follow the
//! colon. `jj status` prints no timestamps or operation ids.

/// The lines of the "Working copy changes:" section, sorted.
pub fn changes(status: &str) -> Vec<&str> {
    let mut lines: Vec<&str> = status
        .lines()
        .skip_while(|line| *line != "Working copy changes:")
        .skip(1)
        .take_while(|line| line.len() > 2 && line.as_bytes()[1] == b' ')
        .collect();
    lines.sort_unstable();
    lines
}

/// Replaces the change id and the commit id after the colon on the `@` and
/// `@-` lines; leaves everything else as it is.
pub fn normalize(output: &str) -> String {
    output
        .lines()
        .map(|line| {
            for prefix in ["Working copy  (@) :", "Parent commit (@-):"] {
                if let Some(rest) = line.strip_prefix(prefix) {
                    let mut words: Vec<&str> = rest.split(' ').collect();
                    // words[0] is empty: the space after the colon.
                    let is_change_id = |word: &str| {
                        !word.is_empty() && word.bytes().all(|b| (b'k'..=b'z').contains(&b))
                    };
                    let is_commit_id = |word: &str| {
                        !word.is_empty() && word.bytes().all(|b| b.is_ascii_hexdigit())
                    };
                    if words.len() > 2 && is_change_id(words[1]) && is_commit_id(words[2]) {
                        words[1] = "<change-id>";
                        words[2] = "<commit-id>";
                    }
                    return format!("{prefix}{}", words.join(" "));
                }
            }
            line.to_owned()
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_normalize() {
        let status = "Working copy changes:\nM a\nWorking copy  (@) : qpvuntsm 3b7a1c2e (no \
                      description set)\nParent commit (@-): zzzzzzzz 00000000 main | fixture\n";
        assert_eq!(
            normalize(status),
            "Working copy changes:\nM a\nWorking copy  (@) : <change-id> <commit-id> (no \
             description set)\nParent commit (@-): <change-id> <commit-id> main | fixture"
        );
        assert_eq!(changes(status), vec!["M a"]);
    }
}
