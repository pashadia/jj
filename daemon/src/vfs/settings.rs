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

//! The `Settings` message: what jj-daemon tells jjfsd about its configuration
//! and repository, as the first reply on every `Control` stream, and again
//! before a snapshot request whenever it changed.
//!
//! * **One function reads it.** [`read`] resolves the excludes' paths and
//!   reads the files from disk each time it runs, so a resend sends their
//!   bytes as they are then. `core.excludesFile` is looked up in the git
//!   configuration read afresh from disk, not in the copy the cached backend
//!   loaded when it was opened, so a changed `core.excludesFile` is seen.
//!   The repository is opened again with the backend's own options (strict
//!   config), so a configuration that no longer parses fails the settings, as
//!   it fails a stock jj command, instead of falling back to the old one.
//!   Known limit: gix resolves the global git config (`~/.gitconfig`,
//!   `$XDG_CONFIG_HOME/git/config`, `GIT_CONFIG_GLOBAL`, `GIT_CONFIG_SYSTEM`,
//!   `GIT_CONFIG_NOSYSTEM`, `GIT_CONFIG_COUNT` with `GIT_CONFIG_KEY_<n>` and
//!   `GIT_CONFIG_VALUE_<n>`, `GIT_CONFIG_PARAMETERS`) from jj-daemon's own
//!   process environment, which gix cannot be given another of; only the
//!   fallback `git/ignore` follows the client's. A user whose
//!   `core.excludesFile` is in a global config that the daemon's environment
//!   does not point at gets the fallback or the repository's value instead.
//! * **Whose environment.** `$HOME` and `$XDG_CONFIG_HOME` (the fallback
//!   `git/ignore`) come from the environment of the latest client, which is
//!   the invoking user's, as for stock jj; jj-daemon's own is used only until a
//!   client has forwarded one.
//! * **The excludes** are the files stock jj chains as the lowest-precedence
//!   base of its ignore rules, from the same helpers (`base_ignore_paths`,
//!   `read_base_ignore_files`), in its order. `.gitignore` files in the tree
//!   are not included. A file stock jj cannot read is an error here too.
//! * **The jj-lib version** is [`JJ_LIB_VERSION`]. jjfsd refuses to attach to
//!   a jj-daemon whose jj-lib differs from its own, because both read
//!   gitignore files with it.
//!
//! # Change detection before a snapshot
//!
//! [`check`] runs before every snapshot request, with what was last sent on
//! the stream ([`Sent`]). It resolves the candidate paths afresh and takes a
//! stat of each, including a candidate that does not exist yet (a
//! `.git/info/exclude` created later). Only when a path, or a file's stat,
//! differs from the last read does it read the files; and it resends only when
//! the resulting [`v1alpha::Settings`] differs from the last one sent, byte for
//! byte. So the stat decides when to read, and the bytes decide whether to
//! send.
//!
//! A stat alone can miss a change: an edit that keeps the size and falls in
//! the same mtime tick as the previous write (coarse timestamps, or a tool
//! that restores the mtime). Two measures cover that:
//!
//! * the stat holds the size, the mtime, the ctime (which no tool can set
//!   back), the inode and the device, so a change that keeps the size and the
//!   mtime still moves the ctime;
//! * a file whose mtime or ctime is within [`RACY_WINDOW`] of the moment it
//!   was read is "racy", as in git's index: it is read again by every check
//!   until a check finds it older than that, whatever its stat says. A write
//!   after that moment carries a later time than the stat we hold.
//!
//! The stats are taken before the files are read, so a write in between shows
//! up as a stat change at the next check: the error is always a read too many,
//! never a missed change.

use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;
use std::time::SystemTime;

use jj_cli::cli_util::BaseIgnoreFile;
use jj_cli::cli_util::base_ignore_paths_reloading;
use jj_cli::cli_util::read_base_ignore_files;
use jjfsd_proto::v1alpha;
use tonic::Status;

use super::background_invocation;
use super::loaded;
use super::registry_entry;
use crate::service::Daemon;

/// The version of jj-lib this jj-daemon is built with. jj-daemon and jj-lib
/// both inherit `version` from the workspace, so cargo gives them one value
/// and a release bump moves both (`tests::jj_lib_and_the_daemon_share_a_version`
/// checks the inheritance).
pub(crate) const JJ_LIB_VERSION: &str = env!("CARGO_PKG_VERSION");

/// How close to the moment a file was read its mtime or ctime may be for a
/// later stat to be unable to tell a change from no change: twice the coarsest
/// timestamp tick in common use outside FAT (ext3, HFS+: one second).
pub(crate) const RACY_WINDOW: Duration = Duration::from_secs(2);

/// What `stat` says about a file, enough to see it change.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Stamp {
    len: u64,
    mtime: Option<SystemTime>,
    /// The last change of the inode, which a write always moves and no tool
    /// can set back.
    changed: Option<SystemTime>,
    /// `(dev, ino)`: a file replaced by another (a rename over it) has a new
    /// pair even if size and times match. `(0, 0)` where there is none.
    inode: (u64, u64),
}

impl Stamp {
    /// The stamp of `path` if it is a file, as `is_file` sees it.
    fn of(path: &Path) -> Option<Self> {
        let metadata = std::fs::metadata(path).ok().filter(|m| m.is_file())?;
        #[cfg(unix)]
        let (changed, inode) = {
            use std::os::unix::fs::MetadataExt as _;
            let ctime = u64::try_from(metadata.ctime())
                .ok()
                .map(|secs| Duration::new(secs, metadata.ctime_nsec() as u32))
                .map(|since| SystemTime::UNIX_EPOCH + since);
            (ctime, (metadata.dev(), metadata.ino()))
        };
        #[cfg(not(unix))]
        let (changed, inode) = (None, (0, 0));
        Some(Self {
            len: metadata.len(),
            mtime: metadata.modified().ok(),
            changed,
            inode,
        })
    }

    /// Whether the file may still change without this stamp showing it, if
    /// it was read at `read_at`. A time that is unknown or in the future
    /// counts as close.
    fn is_racy(&self, read_at: SystemTime) -> bool {
        let close = |time: Option<SystemTime>| time.is_none_or(|time| time + RACY_WINDOW > read_at);
        close(self.mtime) || (cfg!(unix) && close(self.changed))
    }
}

/// A path whose file feeds the excludes, as it was when last read.
#[derive(Clone, Debug)]
struct Watched {
    path: PathBuf,
    /// `None`: there was no file.
    stamp: Option<Stamp>,
    /// See [`Stamp::is_racy`].
    racy: bool,
}

/// The settings last sent on a stream, with what is needed to tell whether
/// the next ones would differ.
#[derive(Clone, Debug, Default)]
pub(crate) struct Sent {
    settings: v1alpha::Settings,
    watched: Vec<Watched>,
}

impl Sent {
    pub(crate) fn settings(&self) -> &v1alpha::Settings {
        &self.settings
    }
}

/// The paths of the excludes of `workspace`, lowest precedence first: the
/// global file and the repository's `info/exclude`, existing or not, from the
/// git configuration read afresh.
fn paths(daemon: &Daemon, workspace: &v1alpha::WorkspaceRef) -> Result<Vec<PathBuf>, Status> {
    let entry = registry_entry(daemon, workspace)?;
    let invocation = background_invocation(daemon, &entry)?;
    let loaded = loaded(daemon, workspace)?;
    // The invoking user's environment (the latest client's), as stock jj reads
    // it from its own process; jj-daemon's own only when no client has
    // forwarded one.
    let own_home = jj_cli::config::ConfigEnv::from_environment()
        .home_dir()
        .map(Path::to_path_buf);
    let (home_dir, config_home) = excludes_locations(&daemon.vfs.environment(), own_home);
    let isolate = daemon
        .vfs
        .isolate_git_config
        .load(std::sync::atomic::Ordering::Relaxed);
    let adjust = |options: gix::open::Options| {
        if isolate {
            options.permissions(gix::open::Permissions::isolated())
        } else {
            options
        }
    };
    base_ignore_paths_reloading(
        loaded.repo_loader.store(),
        home_dir.as_deref(),
        &invocation.workspace_root,
        config_home,
        &adjust,
    )
    .map_err(|err| {
        Status::failed_precondition(format!(
            "Cannot open the git repository of workspace {} of repository {} to read its \
             configuration: {err}",
            workspace.workspace_name, workspace.repository_id
        ))
    })
}

/// Reads the files at `paths`, stamping each first.
fn read_paths(workspace: &v1alpha::WorkspaceRef, paths: Vec<PathBuf>) -> Result<Sent, Status> {
    let read_at = SystemTime::now();
    let watched: Vec<Watched> = paths
        .into_iter()
        .map(|path| {
            let stamp = Stamp::of(&path);
            let racy = stamp.as_ref().is_some_and(|stamp| stamp.is_racy(read_at));
            Watched { path, stamp, racy }
        })
        .collect();
    let paths: Vec<PathBuf> = watched.iter().map(|w| w.path.clone()).collect();
    let files = read_base_ignore_files(&paths).map_err(|err| {
        Status::failed_precondition(format!(
            "Cannot read the ignore files of workspace {} of repository {}: {err}",
            workspace.workspace_name, workspace.repository_id
        ))
    })?;
    Ok(Sent {
        settings: settings_of(files),
        watched,
    })
}

/// The settings of `workspace`, read now.
pub(crate) fn read(daemon: &Daemon, workspace: &v1alpha::WorkspaceRef) -> Result<Sent, Status> {
    read_paths(workspace, paths(daemon, workspace)?)
}

/// What to do before a snapshot request, given what was `last` sent on the
/// stream: the settings to send first if they differ, and the state to keep
/// once they are sent (or, with no settings, at once: its stamps are fresher).
/// An error means the excludes cannot be read; no request may go out then.
pub(crate) fn check(
    daemon: &Daemon,
    workspace: &v1alpha::WorkspaceRef,
    last: &Sent,
) -> Result<(Option<v1alpha::Settings>, Sent), Status> {
    let paths = paths(daemon, workspace)?;
    let unchanged = paths.len() == last.watched.len()
        && paths.iter().zip(&last.watched).all(|(path, watched)| {
            *path == watched.path && !watched.racy && Stamp::of(path) == watched.stamp
        });
    if unchanged {
        return Ok((None, last.clone()));
    }
    let new = read_paths(workspace, paths)?;
    let resend = (new.settings != last.settings).then(|| new.settings.clone());
    Ok((resend, new))
}

/// The home directory and the directory of `git/ignore` that stock jj would
/// use in a process with `environment`: `$HOME` (else `fallback_home`), and
/// `$XDG_CONFIG_HOME` (when not empty), else `<home>/.config`.
pub(crate) fn excludes_locations(
    environment: &std::collections::HashMap<String, String>,
    fallback_home: Option<PathBuf>,
) -> (Option<PathBuf>, Option<PathBuf>) {
    let home = environment
        .get("HOME")
        .filter(|home| !home.is_empty())
        .map(PathBuf::from)
        .or(fallback_home);
    let config_home = environment
        .get("XDG_CONFIG_HOME")
        .filter(|dir| !dir.is_empty())
        .map(PathBuf::from)
        .or_else(|| home.as_ref().map(|home| home.join(".config")));
    (home, config_home)
}

/// The message for the excludes `files`.
pub(crate) fn settings_of(files: Vec<BaseIgnoreFile>) -> v1alpha::Settings {
    v1alpha::Settings {
        excludes: files
            .into_iter()
            .map(|file| v1alpha::IgnoreFile {
                origin: file.path.display().to_string(),
                content: file.content,
            })
            .collect(),
        jj_lib_version: JJ_LIB_VERSION.to_owned(),
    }
}

#[cfg(test)]
mod tests;
