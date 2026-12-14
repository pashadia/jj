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
//!   config), so a configuration that no longer parses fails the check before
//!   a snapshot, as it fails a stock jj command, instead of falling back to
//!   the old one (an attach is lenient, see below).
//!   The global git configuration (`~/.gitconfig`,
//!   `$XDG_CONFIG_HOME/git/config`, `GIT_CONFIG_GLOBAL`, `GIT_CONFIG_SYSTEM`,
//!   `GIT_CONFIG_NOSYSTEM`) is loaded for the environment below, with the
//!   repository's own configuration on top, so that `core.excludesFile` is
//!   found where stock jj run with that environment finds it. The
//!   `GIT_CONFIG_COUNT` and `GIT_CONFIG_PARAMETERS` overrides are read from
//!   jj-daemon's own process environment, by gix.
//! * **Whose environment.** `$HOME` and `$XDG_CONFIG_HOME` (the fallback
//!   `git/ignore`) come from the environment of the latest client, which is
//!   the invoking user's, as for stock jj; jj-daemon's own is used only until a
//!   client has forwarded one. There is one jj-daemon per OS user and its
//!   mounts share that user's `$HOME`; another `$HOME` or `XDG_CONFIG_HOME`
//!   under the same user is not supported yet.
//! * **A git configuration that does not parse**, in the reply to an attach,
//!   leaves the user's excludes out (only the repository's `info/exclude` is
//!   sent) with a warning, for the same reason as an unreadable file. The check
//!   before a snapshot fails the command, as stock jj does, until it is fixed.
//! * **A file that cannot be read**, in the reply to an attach, is left out
//!   with a warning, not an error: `FAILED_PRECONDITION` would make jjfsd
//!   unmount a clean mount. The check before a snapshot then reads it again
//!   and fails the command if it still cannot, as stock jj does.
//! * **The excludes** are the files stock jj chains as the lowest-precedence
//!   base of its ignore rules, from the same helpers (`base_ignore_paths`,
//!   `read_base_ignore_files`), in its order. `.gitignore` files in the tree
//!   are not included. Stock jj fails its command on a file it cannot read;
//!   an attach leaves that file out.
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
use jj_cli::cli_util::global_git_config_with_environment;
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
    /// The file exists but could not be read when the settings were sent to an
    /// attach (see [`read`]): a check reads it again, and fails like stock jj
    /// if it still cannot.
    unreadable: bool,
}

/// The settings last sent on a stream, with what is needed to tell whether
/// the next ones would differ.
#[derive(Clone, Debug, Default)]
pub(crate) struct Sent {
    settings: v1alpha::Settings,
    watched: Vec<Watched>,
    /// The paths could not be resolved from the git configuration (see
    /// [`paths`]): the settings leave the user's excludes out, so the next
    /// check reads afresh whatever the stamps say.
    degraded: bool,
}

impl Sent {
    pub(crate) fn settings(&self) -> &v1alpha::Settings {
        &self.settings
    }
}

/// The paths of the excludes of `workspace`, lowest precedence first: the
/// global file and the repository's `info/exclude`, existing or not, from the
/// git configuration read afresh, and whether they are the degraded answer
/// (see below).
///
/// A git configuration that does not parse is an error, as it is for a stock
/// jj command, unless `lenient`: then (an attach) the user's excludes are left
/// out, only the repository's `info/exclude` stays, a warning names the
/// problem, and the answer is flagged degraded so that the next check never
/// takes it for current.
fn paths(
    daemon: &Daemon,
    workspace: &v1alpha::WorkspaceRef,
    lenient: bool,
) -> Result<(Vec<PathBuf>, bool), Status> {
    let entry = registry_entry(daemon, workspace)?;
    let invocation = background_invocation(daemon, &entry)?;
    let loaded = loaded(daemon, workspace)?;
    // The invoking user's environment (the latest client's), as stock jj reads
    // it from its own process; jj-daemon's own only when no client has
    // forwarded one.
    let own_home = jj_cli::config::ConfigEnv::from_environment()
        .home_dir()
        .map(Path::to_path_buf);
    let environment = daemon.vfs.environment();
    let (home_dir, config_home) = excludes_locations(&environment, own_home);
    // The global git configuration as git resolves it for that environment
    // (`GIT_CONFIG_GLOBAL`, `$XDG_CONFIG_HOME/git/config`, `~/.gitconfig`), with
    // the repository's own on top, so that `core.excludesFile` is found where
    // stock jj run with that environment finds it.
    let global_git_config = match global_git_config_with_environment(
        &environment,
        home_dir.as_deref(),
        loaded.repo_loader.store(),
    ) {
        Ok(config) => Some(config),
        Err(err) => {
            tracing::warn!(
                "Cannot read the global git configuration of workspace {} of repository {}; using \
                 the repository's own: {err}",
                workspace.workspace_name,
                workspace.repository_id
            );
            None
        }
    };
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
    let store = loaded.repo_loader.store();
    match base_ignore_paths_reloading(
        store,
        home_dir.as_deref(),
        &invocation.workspace_root,
        config_home,
        global_git_config,
        &adjust,
    ) {
        Ok(paths) => Ok((paths, false)),
        Err(err) if lenient => {
            let git_dir = jj_lib::git::get_git_backend(store)
                .ok()
                .map(|backend| backend.git_repo_path().to_owned());
            let unparsable =
                unparsable_config_file(&environment, home_dir.as_deref(), git_dir.as_deref());
            tracing::warn!(
                "Cannot read the git configuration of workspace {} of repository {}: {}{}. \
                 Leaving the user's excludes out of the settings; the next snapshot fails until \
                 the configuration is fixed.",
                workspace.workspace_name,
                workspace.repository_id,
                error_chain(&*err),
                unparsable
                    .map(|(path, err)| format!(" (file {}: {err})", path.display()))
                    .unwrap_or_default()
            );
            let info_exclude = git_dir.map(|dir| dir.join("info").join("exclude"));
            Ok((info_exclude.into_iter().collect(), true))
        }
        Err(err) => Err(Status::failed_precondition(format!(
            "Cannot open the git repository of workspace {} of repository {} to read its \
             configuration: {err}",
            workspace.workspace_name, workspace.repository_id
        ))),
    }
}

/// The first git configuration file, of the repository or the user's, that
/// does not parse, with the parse error: gix's own error does not say which
/// file it was. Includes are not followed.
fn unparsable_config_file(
    environment: &std::collections::HashMap<String, String>,
    home_dir: Option<&Path>,
    git_dir: Option<&Path>,
) -> Option<(PathBuf, String)> {
    let (_, config_home) = excludes_locations(environment, home_dir.map(Path::to_path_buf));
    let mut candidates: Vec<PathBuf> = vec![];
    candidates.extend(git_dir.map(|dir| dir.join("config")));
    candidates.extend(environment.get("GIT_CONFIG_GLOBAL").map(PathBuf::from));
    candidates.extend(config_home.map(|dir| dir.join("git").join("config")));
    candidates.extend(home_dir.map(|dir| dir.join(".gitconfig")));
    candidates.into_iter().find_map(|path| {
        if !path.is_file() {
            return None;
        }
        let source = gix::config::Source::Local;
        match gix::config::File::from_path_no_includes(path.clone(), source) {
            Ok(_) => None,
            Err(err) => Some((path, err.to_string())),
        }
    })
}

/// `err` and its causes on one line: the cause of a configuration that does
/// not parse (which file, which line) is not in the top error's message.
fn error_chain(err: &(dyn std::error::Error + 'static)) -> String {
    let mut text = err.to_string();
    let mut source = err.source();
    while let Some(cause) = source {
        text.push_str(": ");
        text.push_str(&cause.to_string());
        source = cause.source();
    }
    text
}

/// Reads the files at `paths`, stamping each first.
fn read_paths(
    workspace: &v1alpha::WorkspaceRef,
    paths: Vec<PathBuf>,
    degraded: bool,
    lenient: bool,
) -> Result<Sent, Status> {
    let read_at = SystemTime::now();
    let mut watched: Vec<Watched> = paths
        .into_iter()
        .map(|path| {
            let stamp = Stamp::of(&path);
            let racy = stamp.as_ref().is_some_and(|stamp| stamp.is_racy(read_at));
            Watched {
                path,
                stamp,
                racy,
                unreadable: false,
            }
        })
        .collect();
    let mut files = vec![];
    for watched in &mut watched {
        // A path that is not a file is skipped, as in stock jj.
        if !watched.path.is_file() {
            continue;
        }
        match std::fs::read(&watched.path) {
            Ok(content) => files.push(BaseIgnoreFile {
                path: watched.path.clone(),
                content,
            }),
            // Stock jj fails its command on a file it cannot read, and so does
            // a check before a snapshot. An attach is different:
            // `FAILED_PRECONDITION` is final for jjfsd, which would unmount a
            // clean mount, so there the file is left out and the cause logged.
            // The next check reads it again and fails if it still cannot.
            Err(err) if lenient => {
                tracing::warn!(
                    "Leaving the ignore file {} out of the settings of workspace {} of repository \
                     {}: cannot read it: {err}",
                    watched.path.display(),
                    workspace.workspace_name,
                    workspace.repository_id
                );
                watched.unreadable = true;
            }
            Err(source) => {
                return Err(Status::failed_precondition(format!(
                    "Cannot read the ignore files of workspace {} of repository {}: Failed to \
                     read ignore patterns from file {}: {source}",
                    workspace.workspace_name,
                    workspace.repository_id,
                    watched.path.display()
                )));
            }
        }
    }
    Ok(Sent {
        settings: settings_of(files),
        watched,
        degraded,
    })
}

/// The settings of `workspace`, read now, for an attach: a file that cannot be
/// read is left out, not an error.
pub(crate) fn read(daemon: &Daemon, workspace: &v1alpha::WorkspaceRef) -> Result<Sent, Status> {
    let (paths, degraded) = paths(daemon, workspace, true)?;
    read_paths(workspace, paths, degraded, true)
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
    let (paths, degraded) = paths(daemon, workspace, false)?;
    let unchanged = !last.degraded
        && paths.len() == last.watched.len()
        && paths.iter().zip(&last.watched).all(|(path, watched)| {
            *path == watched.path
                && !watched.racy
                && !watched.unreadable
                && Stamp::of(path) == watched.stamp
        });
    if unchanged {
        return Ok((None, last.clone()));
    }
    let new = read_paths(workspace, paths, degraded, false)?;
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
