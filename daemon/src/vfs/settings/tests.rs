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
            capabilities: vec![],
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

    // The mount is still attached, and the next snapshot (a command, not an
    // unmount) fails naming the file, as in stock jj, until it is readable.
    let mut jjfsd = jjfsd;
    let err = harness.snapshot().await.unwrap_err();
    assert!(
        err.to_string().contains(&ignore.display().to_string()),
        "{err}"
    );
    jjfsd.expect_no_request().await;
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

/// A git-backed workspace whose global excludes file is
/// `<returned dir>/git/ignore`, from the client's `$XDG_CONFIG_HOME`.
async fn harness_with_global_excludes(content: &[u8]) -> (Harness, tempfile::TempDir) {
    let harness = Harness::new_git().await;
    let config_home = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(config_home.path().join("git")).unwrap();
    std::fs::write(config_home.path().join("git/ignore"), content).unwrap();
    let mut environment = harness.daemon().vfs.environment();
    environment.insert(
        "XDG_CONFIG_HOME".to_owned(),
        config_home.path().display().to_string(),
    );
    harness.daemon().vfs.set_environment(environment);
    (harness, config_home)
}

/// The path of the backing git repository's `info/exclude`.
fn exclude_path(harness: &Harness) -> PathBuf {
    let workspace = harness.load_backing_workspace();
    let git_backend = jj_lib::git::get_git_backend(workspace.repo_loader().store()).unwrap();
    git_backend.git_repo_path().join("info").join("exclude")
}

/// The excludes of `settings` as (origin, bytes).
fn excludes(settings: &v1alpha::Settings) -> Vec<(PathBuf, Vec<u8>)> {
    settings
        .excludes
        .iter()
        .map(|file| (PathBuf::from(&file.origin), file.content.clone()))
        .collect()
}

/// Runs a snapshot of an unchanged workspace as a command would, answering
/// jjfsd's side, and returns the `Settings` messages jj-daemon sent before
/// the snapshot request, in order. Anything but `Settings` before the
/// request, or after the answer, fails the test.
async fn snapshot_settings(harness: &Harness, jjfsd: &mut ScriptedJjfsd) -> Vec<v1alpha::Settings> {
    let snapshot = harness.snapshot();
    let mut before = vec![];
    loop {
        match jjfsd.next_request().await {
            ToJjfsd::Settings(settings) => before.push(settings),
            ToJjfsd::SnapshotRequest(request) => {
                let base_root_tree_id = jjfsd.root.clone();
                jjfsd
                    .send(FromJjfsd::SnapshotResult(v1alpha::SnapshotResult {
                        request_id: request.request_id,
                        snapshot_gen: 1,
                        entries: vec![],
                        base_root_tree_id,
                    }))
                    .await;
                break;
            }
            other => panic!("unexpected request {other:?}"),
        }
    }
    snapshot.await.unwrap();
    jjfsd.expect_no_request().await;
    before
}

/// Editing the global excludes file between two commands: the second
/// command's snapshot request is preceded by a `Settings` with the new bytes,
/// and a third command with no edit gets none.
#[tokio::test(flavor = "multi_thread")]
async fn test_an_edited_global_excludes_file_is_sent_before_the_snapshot() {
    let (harness, config_home) = harness_with_global_excludes(b"*.o\n").await;
    let global = config_home.path().join("git/ignore");
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    assert_eq!(
        excludes(&jjfsd.settings)[0],
        (global.clone(), b"*.o\n".to_vec())
    );
    assert!(snapshot_settings(&harness, &mut jjfsd).await.is_empty());

    std::fs::write(&global, b"*.o\n.idea/\n").unwrap();
    let sent = snapshot_settings(&harness, &mut jjfsd).await;
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(excludes(&sent[0])[0], (global, b"*.o\n.idea/\n".to_vec()));
    assert_eq!(sent[0].jj_lib_version, JJ_LIB_VERSION);

    assert!(snapshot_settings(&harness, &mut jjfsd).await.is_empty());
}

/// A `.git/info/exclude` that did not exist at attach, created later, is
/// sent before the next snapshot; so is its removal.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_repository_exclude_created_after_attach_is_sent() {
    let harness = Harness::new_git().await;
    let exclude = exclude_path(&harness);
    std::fs::create_dir_all(exclude.parent().unwrap()).unwrap();
    std::fs::remove_file(&exclude).ok();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    assert!(
        excludes(&jjfsd.settings)
            .iter()
            .all(|(path, _)| *path != exclude)
    );
    assert!(snapshot_settings(&harness, &mut jjfsd).await.is_empty());

    std::fs::write(&exclude, b"target/\n").unwrap();
    let sent = snapshot_settings(&harness, &mut jjfsd).await;
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(
        excludes(&sent[0]).last().unwrap(),
        &(exclude.clone(), b"target/\n".to_vec())
    );

    std::fs::remove_file(&exclude).unwrap();
    let sent = snapshot_settings(&harness, &mut jjfsd).await;
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert!(excludes(&sent[0]).iter().all(|(path, _)| *path != exclude));
}

/// Changing `core.excludesFile` in the repository's git config to another
/// file is seen by the next snapshot: the cached backend's copy of the
/// configuration is not what is read.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_changed_core_excludes_file_is_sent() {
    let (harness, _config_home) = harness_with_global_excludes(b"from-xdg\n").await;
    let other = tempfile::tempdir().unwrap();
    let first = other.path().join("first-excludes");
    let second = other.path().join("second-excludes");
    std::fs::write(&first, b"first\n").unwrap();
    std::fs::write(&second, b"second\n").unwrap();
    let workspace = harness.load_backing_workspace();
    let git_backend = jj_lib::git::get_git_backend(workspace.repo_loader().store()).unwrap();
    let git_config = git_backend.git_repo_path().join("config");
    let original = std::fs::read(&git_config).unwrap();
    let set_excludes_file = |path: &std::path::Path| {
        let mut config = original.clone();
        config.extend(format!("[core]\n\texcludesFile = {}\n", path.display()).bytes());
        std::fs::write(&git_config, config).unwrap();
    };

    set_excludes_file(&first);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    assert_eq!(
        excludes(&jjfsd.settings)[0],
        (first.clone(), b"first\n".to_vec())
    );
    assert!(snapshot_settings(&harness, &mut jjfsd).await.is_empty());

    set_excludes_file(&second);
    let sent = snapshot_settings(&harness, &mut jjfsd).await;
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(
        excludes(&sent[0])[0],
        (second.clone(), b"second\n".to_vec())
    );

    // Removing it falls back to `$XDG_CONFIG_HOME/git/ignore`.
    std::fs::write(&git_config, &original).unwrap();
    let sent = snapshot_settings(&harness, &mut jjfsd).await;
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(excludes(&sent[0])[0].1, b"from-xdg\n");
}

/// Rewriting a file with the bytes it has, which moves its mtime, resends
/// nothing: the stat says "maybe", the bytes say "no".
#[tokio::test(flavor = "multi_thread")]
async fn test_a_rewrite_with_the_same_bytes_is_not_sent() {
    let (harness, config_home) = harness_with_global_excludes(b"*.o\n").await;
    let global = config_home.path().join("git/ignore");
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    std::fs::write(&global, b"*.o\n").unwrap();
    assert!(snapshot_settings(&harness, &mut jjfsd).await.is_empty());
    std::fs::write(&global, b"*.o\n").unwrap();
    assert!(snapshot_settings(&harness, &mut jjfsd).await.is_empty());
}

/// Overwrites `path` in place with `content` of the same size, then restores
/// the mtime it had: only the ctime and the bytes show the edit.
fn edit_keeping_size_and_mtime(path: &std::path::Path, content: &[u8]) {
    let file = std::fs::File::options().write(true).open(path).unwrap();
    let mtime = file.metadata().unwrap().modified().unwrap();
    assert_eq!(file.metadata().unwrap().len(), content.len() as u64);
    std::io::Write::write_all(&mut &file, content).unwrap();
    file.set_modified(mtime).unwrap();
}

/// An edit of the same size that leaves the mtime as it was, on a file written
/// just before the attach, is still seen. This is end to end only: the edit
/// moves the ctime, which the stamp holds too, so the stamp differs whether or
/// not the racy-window rule exists. The rule has its own test,
/// `test_the_racy_window_rule_rereads_a_file_whose_stamp_did_not_change`.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_same_size_edit_with_the_same_recent_mtime_is_sent() {
    let (harness, config_home) = harness_with_global_excludes(b"aaaa\n").await;
    let global = config_home.path().join("git/ignore");
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    edit_keeping_size_and_mtime(&global, b"bbbb\n");
    let sent = snapshot_settings(&harness, &mut jjfsd).await;
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(excludes(&sent[0])[0].1, b"bbbb\n");
}

/// The racy-window rule on its own: a file read within `RACY_WINDOW` of its
/// mtime or ctime is read again by every check, even when its stamp is the one
/// last taken, because a later write in the same clock tick would not move it.
///
/// Passing means: after the file changes, and with the last-read state holding
/// the file's current stamp (as if the write left the stamp as it was), `check`
/// still sees the new bytes because the file was read while racy, and does not
/// see them when it was not racy (the same state with the flag cleared).
#[tokio::test(flavor = "multi_thread")]
async fn test_the_racy_window_rule_rereads_a_file_whose_stamp_did_not_change() {
    let (harness, config_home) = harness_with_global_excludes(b"aaaa\n").await;
    let global = config_home.path().join("git/ignore");
    let daemon = harness.daemon().clone();
    let workspace = harness.workspace.clone();
    let blocking = {
        let (daemon, workspace) = (daemon.clone(), workspace.clone());
        move || super::read(&daemon, &workspace).unwrap()
    };
    let mut last = tokio::task::spawn_blocking(blocking).await.unwrap();
    let index = last
        .watched
        .iter()
        .position(|watched| watched.path == global)
        .expect("the global excludes file is watched");
    assert!(last.watched[index].racy, "just written, so racy");

    std::fs::write(&global, b"bbbb\n").unwrap();
    // The state a write that the stat cannot show would leave: the stamp is
    // the file's current one.
    last.watched[index].stamp = super::Stamp::of(&global);
    let mut not_racy = last.clone();
    for watched in &mut not_racy.watched {
        watched.racy = false;
    }

    let check = |last: super::Sent| {
        let (daemon, workspace) = (daemon.clone(), workspace.clone());
        tokio::task::spawn_blocking(move || super::check(&daemon, &workspace, &last).unwrap())
    };
    let (resend, _) = check(not_racy).await.unwrap();
    assert!(
        resend.is_none(),
        "with no racy flag the stamp says unchanged"
    );
    let (resend, _) = check(last).await.unwrap();
    let resend = resend.expect("the racy file is read again");
    assert_eq!(excludes(&resend)[index].1, b"bbbb\n");
}

/// The same with a file that is older than `RACY_WINDOW` when read, so that
/// the racy rule does not apply to it: only the stat's ctime, which no tool
/// can set back, shows the edit (`edit_keeping_size_and_mtime` restores the
/// size and the mtime). The test waits past the window because setting the
/// old mtime up moves the ctime to now.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn test_a_same_size_edit_with_the_same_old_mtime_is_sent() {
    let (harness, config_home) = harness_with_global_excludes(b"aaaa\n").await;
    let global = config_home.path().join("git/ignore");
    let long_ago = std::time::SystemTime::now() - Duration::from_secs(3600);
    std::fs::File::options()
        .write(true)
        .open(&global)
        .unwrap()
        .set_modified(long_ago)
        .unwrap();
    tokio::time::sleep(super::RACY_WINDOW + Duration::from_millis(500)).await;
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    assert!(snapshot_settings(&harness, &mut jjfsd).await.is_empty());
    edit_keeping_size_and_mtime(&global, b"bbbb\n");
    let sent = snapshot_settings(&harness, &mut jjfsd).await;
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(excludes(&sent[0])[0].1, b"bbbb\n");
}

/// An excludes file that cannot be read fails the command, as it does in
/// stock jj, and no snapshot request is sent; once the file is readable
/// again, the next snapshot sends the settings and then the request, and
/// nothing was lost in between.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn test_an_unreadable_excludes_file_fails_the_command_and_sends_nothing() {
    use std::os::unix::fs::PermissionsExt as _;
    let (harness, config_home) = harness_with_global_excludes(b"*.o\n").await;
    let global = config_home.path().join("git/ignore");
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    std::fs::write(&global, b"*.o\n*.a\n").unwrap();
    std::fs::set_permissions(&global, std::fs::Permissions::from_mode(0o000)).unwrap();
    assert!(
        std::fs::read(&global).is_err(),
        "the test needs a file it cannot read (not root)"
    );

    let err = harness.snapshot().await.unwrap_err();
    assert!(
        err.to_string().contains(&global.display().to_string()),
        "{err}"
    );
    jjfsd.expect_no_request().await;

    std::fs::set_permissions(&global, std::fs::Permissions::from_mode(0o644)).unwrap();
    let sent = snapshot_settings(&harness, &mut jjfsd).await;
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(excludes(&sent[0])[0].1, b"*.o\n*.a\n");
}

/// A git configuration that no longer parses fails the command, as stock jj
/// (which opens the repository with strict config) does, and no snapshot
/// request goes out with the excludes of the old configuration.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_broken_git_config_fails_the_command_and_sends_nothing() {
    let (harness, _config_home) = harness_with_global_excludes(b"from-xdg\n").await;
    let other = tempfile::tempdir().unwrap();
    let first = other.path().join("first-excludes");
    std::fs::write(&first, b"secret.key\n").unwrap();
    let workspace = harness.load_backing_workspace();
    let git_backend = jj_lib::git::get_git_backend(workspace.repo_loader().store()).unwrap();
    let git_config = git_backend.git_repo_path().join("config");
    let original = std::fs::read(&git_config).unwrap();
    let mut config = original.clone();
    config.extend(format!("[core]\n\texcludesFile = {}\n", first.display()).bytes());
    std::fs::write(&git_config, &config).unwrap();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    assert_eq!(excludes(&jjfsd.settings)[0].1, b"secret.key\n");

    let second = other.path().join("second-excludes");
    std::fs::write(&second, b"other\n").unwrap();
    config.extend(format!("[core]\n\texcludesFile = {}\n[broken\n", second.display()).bytes());
    std::fs::write(&git_config, &config).unwrap();
    let err = harness.snapshot().await.unwrap_err();
    assert!(
        err.to_string().contains("Cannot open the git repository"),
        "{err}"
    );
    jjfsd.expect_no_request().await;

    // Repaired, the next snapshot sends the settings, then the request.
    std::fs::write(&git_config, &original).unwrap();
    let sent = snapshot_settings(&harness, &mut jjfsd).await;
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(excludes(&sent[0])[0].1, b"from-xdg\n");
}

/// A git configuration that does not parse, at an attach, does not refuse it:
/// `FAILED_PRECONDITION` is final for jjfsd, which would unmount a clean mount
/// (or refuse to start) over a typo. The user's excludes are left out, the
/// repository's `info/exclude` stays, a warning names the problem, and the
/// settings are still sent. The check before a snapshot stays strict
/// (`test_a_broken_git_config_fails_the_command_and_sends_nothing`).
#[tokio::test(flavor = "multi_thread")]
async fn test_a_broken_git_config_at_attach_still_sends_settings_without_the_users_excludes() {
    let (harness, _config_home) = harness_with_global_excludes(b"from-xdg\n").await;
    let exclude = exclude_path(&harness);
    std::fs::create_dir_all(exclude.parent().unwrap()).unwrap();
    std::fs::write(&exclude, b"target/\n").unwrap();
    let workspace = harness.load_backing_workspace();
    let git_backend = jj_lib::git::get_git_backend(workspace.repo_loader().store()).unwrap();
    let git_config = git_backend.git_repo_path().join("config");
    let original = std::fs::read(&git_config).unwrap();
    // The tree jjfsd serves, as the mount has it from before the typo.
    let root = ScriptedJjfsd::listed_root(&harness).await;
    let mut broken = original.clone();
    broken.extend(b"[broken\n");
    std::fs::write(&git_config, &broken).unwrap();

    let mut jjfsd = ScriptedJjfsd::try_attach_at(&harness, root).await.unwrap();
    assert_eq!(
        excludes(&jjfsd.settings),
        [(exclude, b"target/\n".to_vec())],
        "only the repository's own exclude file"
    );

    // The check is strict: it fails the command and sends nothing.
    let err = harness.snapshot().await.unwrap_err();
    assert!(
        err.to_string().contains("Cannot open the git repository"),
        "{err}"
    );
    jjfsd.expect_no_request().await;

    // Repaired, the next snapshot sends the full settings, then the request.
    std::fs::write(&git_config, &original).unwrap();
    let sent = snapshot_settings(&harness, &mut jjfsd).await;
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(excludes(&sent[0])[0].1, b"from-xdg\n");
}
