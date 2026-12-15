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
//! and repository, as the first reply on every `Control` stream.
//!
//! * **One function builds it.** [`build`] reads the files from disk each time
//!   it runs, so a resend sends their bytes as they are then. The global git
//!   configuration files are read each time as well, but the repository's own
//!   configuration comes from the cached backend's `config_snapshot()`: a
//!   resend that must notice a changed repository-level `core.excludesFile`
//!   has to reload that configuration first.
//! * **Whose environment.** `$HOME` and `$XDG_CONFIG_HOME` (the fallback
//!   `git/ignore`) come from the environment of the latest client, which is
//!   the invoking user's, as for stock jj; jj-daemon's own is used only until a
//!   client has forwarded one. The global git configuration (where
//!   `core.excludesFile` is usually set) is loaded for the same environment.
//!   There is one jj-daemon per OS user and its mounts share that user's
//!   `$HOME`; another `$HOME` under the same user is not supported yet.
//! * **A file that cannot be read** is left out with a warning, not an error:
//!   `FAILED_PRECONDITION` would make jjfsd unmount a clean mount.
//! * **The excludes** are the files stock jj chains as the lowest-precedence
//!   base of its ignore rules, from the same helper (`base_ignore_files`), in
//!   its order. `.gitignore` files in the tree are not included.
//! * **The jj-lib version** is [`JJ_LIB_VERSION`]. jjfsd refuses to attach to
//!   a jj-daemon whose jj-lib differs from its own, because both read
//!   gitignore files with it.

use std::path::Path;
use std::path::PathBuf;

use jj_cli::cli_util::BaseIgnoreFile;
use jj_cli::cli_util::base_ignore_file_paths;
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

/// The settings of `workspace`, read now.
pub(crate) fn build(
    daemon: &Daemon,
    workspace: &v1alpha::WorkspaceRef,
) -> Result<v1alpha::Settings, Status> {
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
    let mut files = vec![];
    for path in base_ignore_file_paths(
        loaded.repo_loader.store(),
        home_dir.as_deref(),
        &invocation.workspace_root,
        config_home,
        global_git_config,
    ) {
        // A path that is not a file is skipped, as in stock jj.
        if !path.is_file() {
            continue;
        }
        // Stock jj fails its command on a file it cannot read. Here that would
        // make jjfsd unmount a clean mount (`FAILED_PRECONDITION` is final for
        // it), so the file is left out and the cause is logged.
        match std::fs::read(&path) {
            Ok(content) => files.push(BaseIgnoreFile { path, content }),
            Err(err) => tracing::warn!(
                "Leaving the ignore file {} out of the settings of workspace {} of repository {}: \
                 cannot read it: {err}",
                path.display(),
                workspace.workspace_name,
                workspace.repository_id
            ),
        }
    }
    Ok(settings_of(files))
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
