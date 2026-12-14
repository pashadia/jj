// Copyright 2020 The Jujutsu Authors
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

//! `base_ignore_files`, the helper that returns the paths and bytes of the
//! files `base_ignores` chains, and its parity with what the stock `jj`
//! binary ignores.

use std::path::Path;
use std::path::PathBuf;

use jj_cli::cli_util::BaseIgnoreFile;
use jj_cli::cli_util::base_ignore_files_with_config_home;
use jj_lib::default_backend_factories::default_backend_factories;
use jj_lib::default_backend_factories::default_working_copy_factories;
use jj_lib::default_backend_factories::default_workspace_loader_factory;
use jj_lib::gitignore::GitIgnoreFile;
use jj_lib::repo::Repo as _;
use jj_lib::repo_path::RepoPath;
use testutils::TestResult;

use crate::common::TestEnvironment;

/// The helper's answer for the repository at `root`, with `~` meaning `home`
/// and `config_home` standing for `$XDG_CONFIG_HOME`.
fn files_of(root: &Path, home: &Path, config_home: Option<&Path>) -> Vec<BaseIgnoreFile> {
    let settings = testutils::user_settings();
    let workspace = default_workspace_loader_factory()
        .create(root)
        .unwrap()
        .load(
            &settings,
            &default_backend_factories(),
            &default_working_copy_factories(),
        )
        .unwrap();
    let repo = pollster::block_on(workspace.load_at_head()).unwrap();
    base_ignore_files_with_config_home(
        repo.store(),
        Some(home),
        root,
        config_home.map(Path::to_path_buf),
    )
    .unwrap()
}

fn append(path: &Path, text: &str) {
    use std::io::Write as _;
    let mut file = std::fs::OpenOptions::new().append(true).open(path).unwrap();
    file.write_all(text.as_bytes()).unwrap();
}

/// A colocated repository `repo`, whose `info/exclude` is empty.
fn init(test_env: &TestEnvironment) -> PathBuf {
    test_env
        .run_jj_in(".", ["git", "init", "--colocate", "repo"])
        .success();
    let root = test_env.work_dir("repo").root().to_path_buf();
    std::fs::write(root.join(".git/info/exclude"), "").unwrap();
    root
}

fn names(files: &[BaseIgnoreFile]) -> Vec<(String, String)> {
    files
        .iter()
        .map(|file| {
            let path = file.path.to_string_lossy();
            let short = path
                .rsplit_once("/repo/")
                .map_or_else(|| path.to_string(), |(_, rest)| format!("repo/{rest}"));
            (short, String::from_utf8(file.content.clone()).unwrap())
        })
        .collect()
}

#[test]
fn test_configured_global_file_comes_before_info_exclude() -> TestResult {
    let test_env = TestEnvironment::default();
    let root = init(&test_env);
    append(
        &root.join(".git/config"),
        "[core]\nexcludesFile=~/my-ignores\n",
    );
    std::fs::write(test_env.home_dir().join("my-ignores"), "file1\n")?;
    std::fs::write(root.join(".git/info/exclude"), "!file1\n")?;
    let files = files_of(&root, test_env.home_dir(), None);
    assert_eq!(files.len(), 2);
    assert_eq!(files[0].path, test_env.home_dir().join("my-ignores"));
    assert_eq!(files[0].content, b"file1\n");
    assert!(files[1].path.ends_with(".git/info/exclude"));
    assert_eq!(files[1].content, b"!file1\n");
    Ok(())
}

#[test]
fn test_without_configuration_the_xdg_file_is_the_global_one() -> TestResult {
    let test_env = TestEnvironment::default();
    let root = init(&test_env);
    let config_home = test_env.home_dir().join("xdg");
    std::fs::create_dir_all(config_home.join("git"))?;
    std::fs::write(config_home.join("git/ignore"), "from-xdg\n")?;
    std::fs::write(root.join(".git/info/exclude"), "from-info\n")?;
    let files = files_of(&root, test_env.home_dir(), Some(&config_home));
    assert_eq!(files.len(), 2);
    assert_eq!(files[0].path, config_home.join("git/ignore"));
    assert_eq!(files[0].content, b"from-xdg\n");
    assert_eq!(files[1].content, b"from-info\n");
    Ok(())
}

#[test]
fn test_a_configured_file_replaces_the_fallback() -> TestResult {
    let test_env = TestEnvironment::default();
    let root = init(&test_env);
    let config_home = test_env.home_dir().join("xdg");
    std::fs::create_dir_all(config_home.join("git"))?;
    std::fs::write(config_home.join("git/ignore"), "from-xdg\n")?;
    append(&root.join(".git/config"), "[core]\nexcludesFile=~/mine\n");
    std::fs::write(test_env.home_dir().join("mine"), "from-config\n")?;
    let files = files_of(&root, test_env.home_dir(), Some(&config_home));
    // The configured file stands in for the global one; the fallback is
    // not read. info/exclude (empty here) follows.
    assert_eq!(files.len(), 2);
    assert_eq!(files[0].content, b"from-config\n");
    assert!(files[1].content.is_empty());
    Ok(())
}

#[test]
fn test_missing_files_are_absent_and_an_empty_file_is_present() -> TestResult {
    let test_env = TestEnvironment::default();
    let root = init(&test_env);
    let config_home = test_env.home_dir().join("nowhere");
    // info/exclude exists and is empty; the global file does not exist.
    let files = files_of(&root, test_env.home_dir(), Some(&config_home));
    assert_eq!(
        names(&files),
        vec![("repo/.git/info/exclude".to_owned(), String::new())]
    );
    std::fs::remove_file(root.join(".git/info/exclude"))?;
    assert!(files_of(&root, test_env.home_dir(), Some(&config_home)).is_empty());
    Ok(())
}

#[test]
fn test_a_relative_excludes_path_is_resolved_from_the_workspace_root() -> TestResult {
    let test_env = TestEnvironment::default();
    let root = init(&test_env);
    append(
        &root.join(".git/config"),
        "[core]\nexcludesFile=../my-ignores\n",
    );
    std::fs::write(root.parent().unwrap().join("my-ignores"), "rel\n")?;
    let files = files_of(&root, test_env.home_dir(), None);
    assert_eq!(files[0].content, b"rel\n");
    assert_eq!(files[0].path, root.join("../my-ignores"));
    Ok(())
}

/// What the stock binary tracks, against what a matcher built from the
/// helper's bytes would ignore: the same rules, in the same order.
fn assert_parity(test_env: &TestEnvironment, config_home: Option<&Path>, probes: &[&str]) {
    let work_dir = test_env.work_dir("repo");
    let root = work_dir.root().to_path_buf();
    for probe in probes {
        work_dir.write_file(probe, "contents");
    }
    let output = work_dir.run_jj_with(|cmd| match config_home {
        Some(dir) => cmd.env("XDG_CONFIG_HOME", dir).args(["file", "list"]),
        None => cmd.args(["file", "list"]),
    });
    let listed: Vec<String> = output
        .success()
        .stdout
        .raw()
        .lines()
        .map(str::to_owned)
        .collect();
    let mut matcher = GitIgnoreFile::empty();
    for file in files_of(&root, test_env.home_dir(), config_home) {
        matcher = matcher
            .chain(RepoPath::root(), &file.path, &file.content)
            .unwrap();
    }
    for probe in probes {
        let ignored = matcher.matches_file(RepoPath::from_internal_string(probe).unwrap());
        assert_eq!(
            listed.iter().any(|name| name == probe),
            !ignored,
            "{probe}: listed {listed:?}, ignored by the helper's rules: {ignored}"
        );
    }
}

#[test]
fn test_helper_rules_match_the_stock_binary_with_a_configured_file() -> TestResult {
    let test_env = TestEnvironment::default();
    let root = init(&test_env);
    append(
        &root.join(".git/config"),
        "[core]\nexcludesFile=~/my-ignores\n",
    );
    std::fs::write(
        test_env.home_dir().join("my-ignores"),
        "file1\nfile2\nfile3\n",
    )?;
    std::fs::write(root.join(".git/info/exclude"), "!file2\n!file3\n")?;
    assert_parity(&test_env, None, &["file0", "file1", "file2", "file3"]);
    Ok(())
}

#[test]
fn test_helper_rules_match_the_stock_binary_with_the_xdg_fallback() -> TestResult {
    let test_env = TestEnvironment::default();
    let root = init(&test_env);
    let config_home = test_env.home_dir().join("xdg");
    std::fs::create_dir_all(config_home.join("git"))?;
    std::fs::write(config_home.join("git/ignore"), "a\nb\nc\n")?;
    std::fs::write(root.join(".git/info/exclude"), "!b\n")?;
    assert_parity(&test_env, Some(&config_home), &["a", "b", "c", "d"]);
    Ok(())
}
