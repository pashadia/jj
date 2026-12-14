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

//! The ignore check of `jj file untrack`, against stock jj's snapshot rules.

use std::collections::HashMap;
use std::path::Path;

use jj_lib::gitignore::GitIgnoreFile;
use jj_lib::repo::Repo as _;
use jj_lib::repo_path::RepoPath;

use super::Ignores;
use crate::vfs::testutil::Content;
use crate::vfs::testutil::Harness;
use crate::vfs::testutil::write_tree;

fn ignored(ignores: &mut Ignores<'_>, path: &str) -> bool {
    ignores
        .ignores(RepoPath::from_internal_string(path).unwrap())
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn test_ignores_follow_the_rules_of_a_snapshot() {
    let harness = Harness::new().await;
    let store = harness.repo().store().clone();
    let file = |text: &'static str| Content::File(text.as_bytes());
    let tree = write_tree(
        &store,
        &[
            (".gitignore", file("target/\n*.log\n")),
            // A negation in a nested file.
            ("sub/.gitignore", file("!keep.log\n")),
            ("sub/keep.log", file("k\n")),
            ("sub/a.log", file("a\n")),
            // A `.gitignore` inside an ignored directory counts for nothing.
            ("target/.gitignore", file("!x\n")),
            ("target/x", file("x\n")),
            ("target/deep/y", file("y\n")),
            ("src/a.rs", file("a\n")),
            ("a.secret", file("s\n")),
            // A file with no rule, and one whose name only looks like a rule
            // file.
            ("src/gitignore", file("*.rs\n")),
        ],
    );
    // An exclude, below every `.gitignore`.
    let base = GitIgnoreFile::empty()
        .chain(RepoPath::root(), Path::new("excludes"), b"*.secret\n")
        .unwrap();
    let mut ignores = Ignores {
        tree: &tree,
        base,
        chains: HashMap::new(),
    };

    assert!(ignored(&mut ignores, "a.secret"), "an exclude");
    assert!(ignored(&mut ignores, "sub/a.log"), "the root's *.log");
    assert!(
        !ignored(&mut ignores, "sub/keep.log"),
        "un-ignored by the nested file"
    );
    assert!(
        ignored(&mut ignores, "target/x"),
        "a directory a rule ignores"
    );
    assert!(
        ignored(&mut ignores, "target/deep/y"),
        "and what is below it"
    );
    assert!(!ignored(&mut ignores, "src/a.rs"), "no rule");
    assert!(!ignored(&mut ignores, "src/gitignore"), "only `.gitignore`");
    assert!(!ignored(&mut ignores, ".gitignore"), "the rule file itself");
}
