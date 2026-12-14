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
