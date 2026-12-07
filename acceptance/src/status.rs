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

//! Comparing `jj` outputs across workspaces.
//!
//! [`normalize`], for `jj status`, and nothing else: on the lines `Working
//! copy  (@) :` and `Parent commit (@-):`, the change id and the commit id
//! that follow the colon. `jj status` prints no timestamps or operation ids.
//!
//! [`normalize_ids`], for `jj log` and commands that print commits: every
//! space-separated word that is a change id, a commit or operation id, a
//! date or a time of day.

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

/// Replaces, in every space-separated word: a change id (8 or more
/// letters `k` to `z`) with `<change-id-N>`; a commit or operation id (8
/// or more hex digits) with `<id-N>`; `YYYY-MM-DD` with `<date>`;
/// `HH:MM:SS` with `<time>`. `N` numbers the distinct ids in order of
/// first appearance, so the same id is the same placeholder everywhere and
/// two outputs that differ in which id is where stay different. Leaves
/// everything else, spacing and graph included, as it is.
///
/// Any word of that shape is taken for an id, also in a description; the
/// fixture's descriptions have none.
pub fn normalize_ids(output: &str) -> String {
    // The 1-based number of `word` in `seen`, added if new.
    fn number<'a>(seen: &mut Vec<&'a str>, word: &'a str) -> usize {
        match seen.iter().position(|w| *w == word) {
            Some(index) => index + 1,
            None => {
                seen.push(word);
                seen.len()
            }
        }
    }
    let is_change_id =
        |word: &str| word.len() >= 8 && word.bytes().all(|b| (b'k'..=b'z').contains(&b));
    let is_id = |word: &str| word.len() >= 8 && word.bytes().all(|b| b.is_ascii_hexdigit());
    // `pattern` with `9` for a digit.
    let matches = |word: &str, pattern: &str| {
        word.len() == pattern.len()
            && word.bytes().zip(pattern.bytes()).all(|(w, p)| match p {
                b'9' => w.is_ascii_digit(),
                _ => w == p,
            })
    };
    let mut change_ids: Vec<&str> = Vec::new();
    let mut ids: Vec<&str> = Vec::new();
    output
        .split('\n')
        .map(|line| {
            line.split(' ')
                .map(|word| {
                    if is_change_id(word) {
                        format!("<change-id-{}>", number(&mut change_ids, word))
                    } else if is_id(word) {
                        format!("<id-{}>", number(&mut ids, word))
                    } else if matches(word, "9999-99-99") {
                        "<date>".to_owned()
                    } else if matches(word, "99:99:99") {
                        "<time>".to_owned()
                    } else {
                        word.to_owned()
                    }
                })
                .collect::<Vec<_>>()
                .join(" ")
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

    #[test]
    fn test_normalize_ids() {
        let log = "@  lyptmyvr a@example.com 2026-12-07 12:20:12 default@ fd5992f7\n│  (empty) \
                   msg\n○  rmxoqnyv 17964627\n│  ○  lyptmyvr fd5992f7\n◆  zzzzzzzz root() \
                   00000000\n";
        assert_eq!(
            normalize_ids(log),
            "@  <change-id-1> a@example.com <date> <time> default@ <id-1>\n│  (empty) msg\n○  \
             <change-id-2> <id-2>\n│  ○  <change-id-1> <id-1>\n◆  <change-id-3> root() <id-3>\n"
        );
        // Shorter words, and words with other letters, stay.
        assert_eq!(
            normalize_ids("main fixture abc1234 2026-12-7"),
            "main fixture abc1234 2026-12-7"
        );
        // Which commit a line names is kept: here the parent of `@`.
        assert_ne!(
            normalize_ids("@ fd5992f7\n○ 17964627\nparent 17964627"),
            normalize_ids("@ fd5992f7\n○ 17964627\nparent fd5992f7")
        );
    }
}
