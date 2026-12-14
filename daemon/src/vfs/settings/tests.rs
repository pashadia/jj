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

use std::path::PathBuf;
use std::time::Duration;

use jj_cli::cli_util::BaseIgnoreFile;
use jjfsd_proto::v1alpha;
use jjfsd_proto::v1alpha::control_from_daemon::Msg as ToJjfsd;
use jjfsd_proto::v1alpha::control_from_jjfsd::Msg as FromJjfsd;

use super::JJ_LIB_VERSION;
use super::settings_of;
use crate::vfs::testutil::Harness;
use crate::vfs::testutil::ScriptedJjfsd;

#[test]
fn jj_lib_and_the_daemon_share_a_version() {
    // jj-lib has no version constant; both crates inherit the workspace's.
    let daemon = include_str!("../../../Cargo.toml");
    let lib = include_str!("../../../../lib/Cargo.toml");
    for (name, manifest) in [("jj-daemon", daemon), ("jj-lib", lib)] {
        assert!(
            manifest
                .lines()
                .any(|line| line.trim() == "version.workspace = true"),
            "{name} no longer inherits the workspace version"
        );
    }
    assert!(!JJ_LIB_VERSION.is_empty());
}

#[test]
fn settings_carry_the_files_in_order_with_their_bytes_and_the_version() {
    let settings = settings_of(vec![
        BaseIgnoreFile {
            path: PathBuf::from("/home/u/.config/git/ignore"),
            content: b"*.o\n\xff".to_vec(),
        },
        BaseIgnoreFile {
            path: PathBuf::from("/repo/.git/info/exclude"),
            content: vec![],
        },
    ]);
    let got: Vec<_> = settings
        .excludes
        .iter()
        .map(|file| (file.origin.as_str(), file.content.as_slice()))
        .collect();
    assert_eq!(
        got,
        [
            ("/home/u/.config/git/ignore", b"*.o\n\xff".as_slice()),
            ("/repo/.git/info/exclude", b"".as_slice()),
        ]
    );
    assert_eq!(settings.jj_lib_version, JJ_LIB_VERSION);
}

/// The first message of a stream is `Settings`, even when jjfsd reports dirty
/// writes at once, which makes jj-daemon send a request: the request comes
/// after it.
#[tokio::test(flavor = "multi_thread")]
async fn test_settings_are_the_first_reply_to_an_attach() {
    let harness = Harness::new().await;
    let root = ScriptedJjfsd::listed_root(&harness).await;
    let (outbound, mut inbound) = ScriptedJjfsd::open_raw(
        &harness,
        FromJjfsd::Attach(v1alpha::ControlAttach {
            workspace: Some(harness.workspace.clone()),
            root_tree_id: root,
            instance_id: String::new(),
        }),
    )
    .await
    .unwrap();
    outbound
        .send(v1alpha::ControlFromJjfsd {
            msg: Some(FromJjfsd::WorkspaceDirty(v1alpha::WorkspaceDirty {
                workspace: Some(harness.workspace.clone()),
                ..Default::default()
            })),
        })
        .await
        .unwrap();
    let mut next = async || {
        tokio::time::timeout(Duration::from_secs(20), inbound.message())
            .await
            .expect("no message from jj-daemon")
            .unwrap()
            .expect("the stream ended")
            .msg
    };
    match next().await {
        Some(ToJjfsd::Settings(settings)) => assert_eq!(settings.jj_lib_version, JJ_LIB_VERSION),
        other => panic!("the first message must be Settings, got {other:?}"),
    }
    assert!(
        matches!(next().await, Some(ToJjfsd::SnapshotRequest(_))),
        "the request after the Settings"
    );
}

/// A git-backed workspace's `.git/info/exclude` is the last file of the
/// excludes, with its bytes; without the file, none is sent for it.
#[tokio::test(flavor = "multi_thread")]
async fn test_settings_carry_the_repository_exclude_file() {
    let harness = Harness::new_git().await;
    let workspace = harness.load_backing_workspace();
    let git_backend = jj_lib::git::get_git_backend(workspace.repo_loader().store()).unwrap();
    let exclude = git_backend.git_repo_path().join("info").join("exclude");
    std::fs::create_dir_all(exclude.parent().unwrap()).unwrap();
    std::fs::write(&exclude, b"target/\n").unwrap();
    let jjfsd = ScriptedJjfsd::attach(&harness).await;
    let last = jjfsd.settings.excludes.last().expect("an excludes file");
    assert_eq!(std::path::Path::new(&last.origin), exclude);
    assert_eq!(last.content, b"target/\n");

    std::fs::remove_file(&exclude).unwrap();
    let jjfsd = ScriptedJjfsd::attach(&harness).await;
    assert!(
        jjfsd
            .settings
            .excludes
            .iter()
            .all(|file| std::path::Path::new(&file.origin) != exclude),
        "{:?}",
        jjfsd.settings.excludes
    );
}

/// The global excludes fallback comes from the environment of the invoking
/// user (the latest client's), not from jj-daemon's own, as stock jj reads it
/// from its own process, which is the user's.
#[tokio::test(flavor = "multi_thread")]
async fn test_the_xdg_fallback_comes_from_the_clients_environment() {
    let harness = Harness::new_git().await;
    let config_home = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(config_home.path().join("git")).unwrap();
    std::fs::write(config_home.path().join("git/ignore"), b"from-client\n").unwrap();
    let mut environment = harness.daemon().vfs.environment();
    environment.insert(
        "XDG_CONFIG_HOME".to_owned(),
        config_home.path().display().to_string(),
    );
    harness.daemon().vfs.set_environment(environment);
    let jjfsd = ScriptedJjfsd::attach(&harness).await;
    let first = jjfsd.settings.excludes.first().expect("an excludes file");
    assert_eq!(
        std::path::Path::new(&first.origin),
        config_home.path().join("git/ignore")
    );
    assert_eq!(first.content, b"from-client\n");
}

/// Scenario: the user's `HOME` has a `.gitconfig` with
/// `core.excludesFile = ~/my-ignores`, and also the fallback
/// `.config/git/ignore`. Stock jj run with that `HOME` reads `~/my-ignores`
/// and not the fallback (the configured file replaces it).
///
/// Passing means: the first excludes file is `<home>/my-ignores`, whatever
/// `HOME` jj-daemon itself was started with.
#[tokio::test(flavor = "multi_thread")]
async fn test_core_excludes_file_comes_from_the_users_git_config() {
    let harness = Harness::new_git().await;
    let home = PathBuf::from(&harness.daemon().vfs.environment()["HOME"]);
    std::fs::create_dir_all(home.join(".config/git")).unwrap();
    std::fs::write(
        home.join(".gitconfig"),
        "[core]\n\texcludesFile = ~/my-ignores\n",
    )
    .unwrap();
    std::fs::write(home.join("my-ignores"), b"from-gitconfig\n").unwrap();
    std::fs::write(home.join(".config/git/ignore"), b"from-fallback\n").unwrap();
    let jjfsd = ScriptedJjfsd::attach(&harness).await;
    let first = jjfsd.settings.excludes.first().expect("an excludes file");
    assert_eq!(
        (
            PathBuf::from(&first.origin),
            String::from_utf8_lossy(&first.content).into_owned()
        ),
        (home.join("my-ignores"), "from-gitconfig\n".to_owned()),
    );
}

/// `GIT_CONFIG_GLOBAL` names the global git config, as for stock jj, and the
/// repository's own `core.excludesFile` overrides it.
#[tokio::test(flavor = "multi_thread")]
async fn test_git_config_global_and_the_repository_config_layer_as_in_git() {
    let mut harness = Harness::new_git().await;
    let home = PathBuf::from(&harness.daemon().vfs.environment()["HOME"]);
    std::fs::create_dir_all(&home).unwrap();
    let global = home.join("global-gitconfig");
    std::fs::write(&global, "[core]\n\texcludesFile = ~/from-global\n").unwrap();
    std::fs::write(home.join("from-global"), b"g\n").unwrap();
    let mut environment = harness.daemon().vfs.environment();
    environment.insert("GIT_CONFIG_GLOBAL".to_owned(), global.display().to_string());
    harness.daemon().vfs.set_environment(environment);
    let jjfsd = ScriptedJjfsd::attach(&harness).await;
    assert_eq!(
        PathBuf::from(&jjfsd.settings.excludes.first().unwrap().origin),
        home.join("from-global")
    );

    let workspace = harness.load_backing_workspace();
    let git_backend = jj_lib::git::get_git_backend(workspace.repo_loader().store()).unwrap();
    let repo_config = git_backend.git_repo_path().join("config");
    let mut text = std::fs::read_to_string(&repo_config).unwrap();
    text.push_str("[core]\n\texcludesFile = ~/from-repo\n");
    std::fs::write(&repo_config, text).unwrap();
    std::fs::write(home.join("from-repo"), b"r\n").unwrap();
    // The repository's configuration is read when the backend is loaded.
    drop(jjfsd);
    harness.restart_daemon().await;
    let mut environment = harness.daemon().vfs.environment();
    environment.insert("GIT_CONFIG_GLOBAL".to_owned(), global.display().to_string());
    harness.daemon().vfs.set_environment(environment);
    let jjfsd = ScriptedJjfsd::attach(&harness).await;
    assert_eq!(
        PathBuf::from(&jjfsd.settings.excludes.first().unwrap().origin),
        home.join("from-repo")
    );
}

/// Scenario: `~/.gitconfig` has `[includeIf "gitdir:<dir>/"]` for the
/// directory that holds the repository, and the included file sets
/// `core.excludesFile`. Stock jj (gix opens the repository with the conditional
/// includes resolved) reads that file.
///
/// Passing means: the first excludes file is the one the included file names.
#[tokio::test(flavor = "multi_thread")]
async fn test_core_excludes_file_behind_a_gitdir_include_is_found_as_in_stock_jj() {
    let harness = Harness::new_git().await;
    let home = PathBuf::from(&harness.daemon().vfs.environment()["HOME"]);
    std::fs::create_dir_all(home.join(".config/git")).unwrap();
    let workspace = harness.load_backing_workspace();
    let git_backend = jj_lib::git::get_git_backend(workspace.repo_loader().store()).unwrap();
    let git_dir = git_backend.git_repo_path().to_path_buf();
    std::fs::write(
        home.join(".gitconfig"),
        format!(
            "[includeIf \"gitdir:{}/\"]\n\tpath = ~/.gitconfig-work\n",
            git_dir.parent().unwrap().display()
        ),
    )
    .unwrap();
    std::fs::write(
        home.join(".gitconfig-work"),
        "[core]\n\texcludesFile = ~/work-ignores\n",
    )
    .unwrap();
    std::fs::write(home.join("work-ignores"), b"from-include\n").unwrap();
    std::fs::write(home.join(".config/git/ignore"), b"from-fallback\n").unwrap();
    let jjfsd = ScriptedJjfsd::attach(&harness).await;
    let first = jjfsd.settings.excludes.first().expect("an excludes file");
    assert_eq!(
        (
            PathBuf::from(&first.origin),
            String::from_utf8_lossy(&first.content).into_owned()
        ),
        (home.join("work-ignores"), "from-include\n".to_owned()),
    );
}

/// An excludes file that exists but cannot be read is not fatal: jj-daemon
/// sends the settings without it (and logs a warning). An error here would
/// make jjfsd unmount a clean mount.
#[tokio::test(flavor = "multi_thread")]
async fn test_an_unreadable_excludes_file_is_left_out_not_fatal() {
    use std::os::unix::fs::PermissionsExt as _;
    let harness = Harness::new_git().await;
    let home = PathBuf::from(&harness.daemon().vfs.environment()["HOME"]);
    std::fs::create_dir_all(home.join(".config/git")).unwrap();
    let ignore = home.join(".config/git/ignore");
    std::fs::write(&ignore, b"secret\n").unwrap();
    std::fs::set_permissions(&ignore, std::fs::Permissions::from_mode(0o000)).unwrap();
    if std::fs::read(&ignore).is_ok() {
        // Running as root: permissions do not apply.
        return;
    }
    let workspace = harness.load_backing_workspace();
    let git_backend = jj_lib::git::get_git_backend(workspace.repo_loader().store()).unwrap();
    let exclude = git_backend.git_repo_path().join("info").join("exclude");
    std::fs::create_dir_all(exclude.parent().unwrap()).unwrap();
    std::fs::write(&exclude, b"target/\n").unwrap();
    let jjfsd = ScriptedJjfsd::attach(&harness).await;
    let origins: Vec<_> = jjfsd
        .settings
        .excludes
        .iter()
        .map(|file| PathBuf::from(&file.origin))
        .collect();
    assert_eq!(origins, [exclude]);
}

#[test]
fn test_excludes_locations_follow_the_given_environment() {
    use std::collections::HashMap;
    let env = |pairs: &[(&str, &str)]| -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    };
    let (home, config) = super::excludes_locations(&env(&[("HOME", "/h")]), None);
    assert_eq!(home, Some(PathBuf::from("/h")));
    assert_eq!(config, Some(PathBuf::from("/h/.config")));
    let (_, config) =
        super::excludes_locations(&env(&[("HOME", "/h"), ("XDG_CONFIG_HOME", "/x")]), None);
    assert_eq!(config, Some(PathBuf::from("/x")));
    // An empty XDG_CONFIG_HOME counts as unset, as in stock jj.
    let (_, config) =
        super::excludes_locations(&env(&[("HOME", "/h"), ("XDG_CONFIG_HOME", "")]), None);
    assert_eq!(config, Some(PathBuf::from("/h/.config")));
    // Without HOME in the environment, the given fallback home is used.
    let (home, config) = super::excludes_locations(&env(&[]), Some(PathBuf::from("/own")));
    assert_eq!(home, Some(PathBuf::from("/own")));
    assert_eq!(config, Some(PathBuf::from("/own/.config")));
}
