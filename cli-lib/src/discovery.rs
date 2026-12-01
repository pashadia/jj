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

//! How jj tells a jj-daemon workspace from a regular one, and finds which
//! workspace it is and where jj-daemon listens.
//!
//! A jj-daemon workspace's `.jj` holds:
//!
//! ```text
//! .jj/
//!   repo/store/type       "jj_daemon": stops stock jj with a clear error (the guard)
//!   working_copy/type     "jj_daemon": what the workspace is (the marker)
//!   working_copy/workspace  TOML: repository_id, workspace_name (the identity)
//!   daemon.sock           symlink to jj-daemon's socket (the address)
//! ```
//!
//! Detection is plain file reads, not jj-lib calls, so a regular workspace
//! takes stock jj's path unchanged.

use std::fs;
use std::io;
use std::path::Path;
use std::path::PathBuf;

use jj_daemon_api::v1alpha;
use thiserror::Error;

/// Content of `.jj/working_copy/type` (the marker) and `.jj/repo/store/type`
/// (the guard) in a jj-daemon workspace.
pub const WORKSPACE_TYPE: &str = "jj_daemon";

/// A jj-daemon workspace found on disk.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DaemonWorkspace {
    /// The directory that holds `.jj`.
    pub root: PathBuf,
    /// Which workspace it is, sent in every request.
    pub workspace: v1alpha::WorkspaceRef,
    /// `.jj/daemon.sock`, the link to jj-daemon's socket.
    pub socket: PathBuf,
}

/// A jj-daemon workspace whose `.jj` is incomplete.
#[derive(Debug, Error)]
pub enum DiscoveryError {
    /// The identity file can't be read.
    #[error("Cannot read the jj-daemon workspace identity {}", path.display())]
    IdentityUnreadable {
        /// The identity file.
        path: PathBuf,
        /// Why reading failed.
        #[source]
        source: io::Error,
    },
    /// The identity file isn't valid TOML.
    #[error("The jj-daemon workspace identity {} is not valid TOML", path.display())]
    IdentityUnparsable {
        /// The identity file.
        path: PathBuf,
        /// The parse error.
        #[source]
        source: toml_edit::TomlError,
    },
    /// A key of the identity file is missing, empty or not a string.
    #[error("The jj-daemon workspace identity {} has no {key}", path.display())]
    IdentityKeyMissing {
        /// The identity file.
        path: PathBuf,
        /// The key.
        key: &'static str,
    },
    /// `.jj/daemon.sock` doesn't exist.
    #[error("The jj-daemon workspace at {} has no jj-daemon address", root.display())]
    NoAddress {
        /// The workspace root.
        root: PathBuf,
    },
}

/// The nearest of `cwd` and its ancestors that holds a `.jj` directory, as
/// stock jj looks for its workspace, or `cwd` itself if none does.
pub fn find_workspace_root(cwd: &Path) -> &Path {
    cwd.ancestors()
        .find(|path| path.join(".jj").is_dir())
        .unwrap_or(cwd)
}

/// Whether the workspace at `root` is a jj-daemon workspace: its
/// `.jj/working_copy/type` says `jj_daemon`. Anything else, including a
/// missing or unreadable file, is left to stock jj.
pub fn is_daemon_workspace(root: &Path) -> bool {
    let path = root.join(".jj").join("working_copy").join("type");
    fs::read(path).is_ok_and(|content| content == WORKSPACE_TYPE.as_bytes())
}

/// Detects a jj-daemon workspace at `root`.
///
/// Returns `None` for a regular workspace or a directory without `.jj`; jj
/// then runs as stock jj. For a jj-daemon workspace, reads its identity and
/// checks that it has an address; a jj-daemon workspace never falls back to
/// stock jj, so problems with either are errors.
///
/// # Errors
///
/// [`DiscoveryError`] if the workspace is a jj-daemon workspace but its
/// identity or address is missing or broken.
pub fn detect(root: &Path) -> Result<Option<DaemonWorkspace>, DiscoveryError> {
    if !is_daemon_workspace(root) {
        return Ok(None);
    }
    let dot_jj = root.join(".jj");
    let workspace = read_identity(&dot_jj.join("working_copy").join("workspace"))?;
    let socket = dot_jj.join("daemon.sock");
    // Only the link itself must exist; whether jj-daemon listens behind it
    // is the connection's business.
    if fs::symlink_metadata(&socket).is_err() {
        return Err(DiscoveryError::NoAddress {
            root: root.to_owned(),
        });
    }
    Ok(Some(DaemonWorkspace {
        root: root.to_owned(),
        workspace,
        socket,
    }))
}

/// Reads the identity file: TOML with the string keys `repository_id` and
/// `workspace_name`. Unknown keys are ignored, so later versions can add
/// some.
fn read_identity(path: &Path) -> Result<v1alpha::WorkspaceRef, DiscoveryError> {
    let text = fs::read_to_string(path).map_err(|source| DiscoveryError::IdentityUnreadable {
        path: path.to_owned(),
        source,
    })?;
    let doc: toml_edit::DocumentMut =
        text.parse()
            .map_err(|source| DiscoveryError::IdentityUnparsable {
                path: path.to_owned(),
                source,
            })?;
    let get = |key: &'static str| {
        doc.get(key)
            .and_then(|item| item.as_str())
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
            .ok_or_else(|| DiscoveryError::IdentityKeyMissing {
                path: path.to_owned(),
                key,
            })
    };
    Ok(v1alpha::WorkspaceRef {
        repository_id: get("repository_id")?,
        workspace_name: get("workspace_name")?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Writes a jj-daemon workspace's `.jj` under `root`: the marker, the
    /// given identity (if any) and, if `address`, the link.
    fn write_workspace(root: &Path, identity: Option<&str>, address: bool) {
        let working_copy = root.join(".jj").join("working_copy");
        fs::create_dir_all(&working_copy).unwrap();
        fs::write(working_copy.join("type"), WORKSPACE_TYPE).unwrap();
        if let Some(identity) = identity {
            fs::write(working_copy.join("workspace"), identity).unwrap();
        }
        if address {
            // A dangling link is a valid address: jj-daemon may not run yet.
            #[cfg(unix)]
            std::os::unix::fs::symlink("/nonexistent/daemon.sock", root.join(".jj/daemon.sock"))
                .unwrap();
            #[cfg(not(unix))]
            fs::write(root.join(".jj/daemon.sock"), "").unwrap();
        }
    }

    const IDENTITY: &str = "repository_id = \"repo-1\"\nworkspace_name = \"default\"\n";

    #[test]
    fn test_find_workspace_root() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path();
        let sub = root.join("a/b");
        fs::create_dir_all(&sub).unwrap();
        assert_eq!(find_workspace_root(&sub), sub);
        fs::create_dir(root.join(".jj")).unwrap();
        assert_eq!(find_workspace_root(&sub), root);
    }

    #[test]
    fn test_detect() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path();
        write_workspace(root, Some(IDENTITY), true);
        assert_eq!(
            detect(root).unwrap(),
            Some(DaemonWorkspace {
                root: root.to_owned(),
                workspace: v1alpha::WorkspaceRef {
                    repository_id: "repo-1".to_owned(),
                    workspace_name: "default".to_owned(),
                },
                socket: root.join(".jj/daemon.sock"),
            })
        );
    }

    #[test]
    fn test_detect_ignores_unknown_identity_keys() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path();
        write_workspace(root, Some(&format!("{IDENTITY}future_key = 1\n")), true);
        assert!(detect(root).unwrap().is_some());
    }

    #[test]
    fn test_detect_regular_workspaces() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path();
        // No .jj at all.
        assert_eq!(detect(root).unwrap(), None);
        // A regular workspace.
        let working_copy = root.join(".jj/working_copy");
        fs::create_dir_all(&working_copy).unwrap();
        fs::write(working_copy.join("type"), "local").unwrap();
        assert_eq!(detect(root).unwrap(), None);
        // Close but not equal: stock jj compares the type exactly too.
        fs::write(working_copy.join("type"), "jj_daemon\n").unwrap();
        assert_eq!(detect(root).unwrap(), None);
    }

    #[test]
    fn test_detect_identity_errors() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path();
        let path = root.join(".jj/working_copy/workspace");

        write_workspace(root, None, true);
        let err = detect(root).unwrap_err();
        assert!(
            matches!(err, DiscoveryError::IdentityUnreadable { .. }),
            "{err:?}"
        );
        assert!(err.to_string().contains(&*path.to_string_lossy()));

        fs::write(&path, "repository_id = ").unwrap();
        let err = detect(root).unwrap_err();
        assert!(
            matches!(err, DiscoveryError::IdentityUnparsable { .. }),
            "{err:?}"
        );

        fs::write(&path, "repository_id = \"repo-1\"\nworkspace_name = \"\"\n").unwrap();
        let err = detect(root).unwrap_err();
        assert!(
            matches!(
                err,
                DiscoveryError::IdentityKeyMissing {
                    key: "workspace_name",
                    ..
                }
            ),
            "{err:?}"
        );

        fs::write(&path, "repository_id = 1\nworkspace_name = \"default\"\n").unwrap();
        let err = detect(root).unwrap_err();
        assert!(
            matches!(
                err,
                DiscoveryError::IdentityKeyMissing {
                    key: "repository_id",
                    ..
                }
            ),
            "{err:?}"
        );
    }

    #[test]
    fn test_detect_no_address() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path();
        write_workspace(root, Some(IDENTITY), false);
        let err = detect(root).unwrap_err();
        assert!(matches!(err, DiscoveryError::NoAddress { .. }), "{err:?}");
    }
}
