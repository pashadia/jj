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

//! The workspaces this jj-daemon serves.
//!
//! Each entry maps a `WorkspaceRef` (repository id and workspace name, as
//! the client sends them) to the jj workspace jj-daemon runs commands in
//! (the backing workspace) and to the client's workspace root, so that paths
//! relative to the client's current directory mean the same thing on both
//! sides.
//!
//! For Demo 2 the backing workspace is a regular local jj workspace and the
//! registry is a TOML file that `jj-daemon workspace add` appends to.
//! jj-daemon reads it on every `ResolveInvocation`, so new workspaces are
//! served without a restart.

use std::ffi::OsString;
use std::fs;
use std::io;
use std::path::Path;
use std::path::PathBuf;

use jj_daemon_api::v1alpha;
use thiserror::Error;
use toml_edit::DocumentMut;

/// A served workspace.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    /// Repository id, as in `WorkspaceRef`.
    pub repository_id: String,
    /// Workspace name, as in `WorkspaceRef`.
    pub workspace_name: String,
    /// The jj workspace jj-daemon runs commands in.
    pub backing_root: PathBuf,
    /// The client's workspace root (the directory holding the client's
    /// `.jj`). For a VFS workspace, the mount.
    pub client_root: PathBuf,
    /// How the client's files are served.
    pub kind: Kind,
}

/// How a workspace's files reach the client.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Kind {
    /// The client's directory holds only `.jj` (Demo 2): `jj-daemon
    /// workspace add`.
    #[default]
    Local,
    /// jjfsd serves the workspace as a mount (Demo 3): `jj-daemon workspace
    /// add-vfs`. Stored as `kind = "vfs"`.
    Vfs,
}

impl Entry {
    /// Whether this entry is the workspace `workspace` names.
    pub fn matches(&self, workspace: &v1alpha::WorkspaceRef) -> bool {
        self.repository_id == workspace.repository_id
            && self.workspace_name == workspace.workspace_name
    }
}

/// Errors reading or writing the registry.
#[derive(Debug, Error)]
pub enum RegistryError {
    /// The file can't be read or written.
    #[error("Cannot access the workspace registry {}", path.display())]
    Io {
        /// The registry file.
        path: PathBuf,
        /// The I/O error.
        #[source]
        source: io::Error,
    },
    /// The file isn't a valid registry.
    #[error("The workspace registry {} is invalid: {message}", path.display())]
    Invalid {
        /// The registry file.
        path: PathBuf,
        /// What is wrong.
        message: String,
    },
    /// The workspace is already registered.
    #[error("Workspace {workspace_name} of repository {repository_id} is already registered")]
    Duplicate {
        /// Repository id.
        repository_id: String,
        /// Workspace name.
        workspace_name: String,
    },
}

/// The registry file: `$XDG_STATE_HOME/jj-daemon/workspaces.toml`, or
/// `~/.local/state/jj-daemon/workspaces.toml`.
pub fn default_path() -> PathBuf {
    state_dir().join("workspaces.toml")
}

/// jj-daemon's per-user state directory: `$XDG_STATE_HOME/jj-daemon`, or
/// `~/.local/state/jj-daemon`.
pub(crate) fn state_dir() -> PathBuf {
    state_dir_for(std::env::var_os("XDG_STATE_HOME"), std::env::home_dir())
}

/// [`state_dir`] for the given `XDG_STATE_HOME` and home directory. An empty
/// `XDG_STATE_HOME` counts as unset.
pub(crate) fn state_dir_for(xdg_state_home: Option<OsString>, home: Option<PathBuf>) -> PathBuf {
    let state_home = xdg_state_home
        .filter(|dir| !dir.is_empty())
        .map(PathBuf::from)
        .or_else(|| home.map(|home| home.join(".local").join("state")))
        .unwrap_or_else(|| PathBuf::from("."));
    state_home.join("jj-daemon")
}

/// Reads all entries. A missing file is an empty registry.
pub fn load(path: &Path) -> Result<Vec<Entry>, RegistryError> {
    let text = match fs::read_to_string(path) {
        Ok(text) => text,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(vec![]),
        Err(source) => {
            return Err(RegistryError::Io {
                path: path.to_owned(),
                source,
            });
        }
    };
    let invalid = |message: String| RegistryError::Invalid {
        path: path.to_owned(),
        message,
    };
    let doc: DocumentMut = text.parse().map_err(|err| invalid(format!("{err}")))?;
    let Some(item) = doc.get("workspace") else {
        return Ok(vec![]);
    };
    let tables = item
        .as_array_of_tables()
        .ok_or_else(|| invalid("`workspace` is not an array of tables".to_owned()))?;
    tables
        .iter()
        .enumerate()
        .map(|(index, table)| {
            let get = |key: &str| {
                table
                    .get(key)
                    .and_then(|item| item.as_str())
                    .filter(|value| !value.is_empty())
                    .map(str::to_owned)
                    .ok_or_else(|| invalid(format!("workspace {index} has no {key}")))
            };
            let kind = match table.get("kind").map(|item| item.as_str()) {
                None => Kind::Local,
                Some(Some("vfs")) => Kind::Vfs,
                Some(_) => return Err(invalid(format!("workspace {index} has an unknown kind"))),
            };
            Ok(Entry {
                repository_id: get("repository_id")?,
                workspace_name: get("workspace_name")?,
                backing_root: get("backing_root")?.into(),
                client_root: get("client_root")?.into(),
                kind,
            })
        })
        .collect()
}

/// The entry for `workspace`, if registered.
pub fn find(
    path: &Path,
    workspace: &v1alpha::WorkspaceRef,
) -> Result<Option<Entry>, RegistryError> {
    Ok(load(path)?
        .into_iter()
        .find(|entry| entry.matches(workspace)))
}

/// Appends `entry`, creating the file if needed.
pub fn add(path: &Path, entry: &Entry) -> Result<(), RegistryError> {
    let io_error = |source| RegistryError::Io {
        path: path.to_owned(),
        source,
    };
    let existing = load(path)?;
    if existing
        .iter()
        .any(|e| e.repository_id == entry.repository_id && e.workspace_name == entry.workspace_name)
    {
        return Err(RegistryError::Duplicate {
            repository_id: entry.repository_id.clone(),
            workspace_name: entry.workspace_name.clone(),
        });
    }
    let mut doc: DocumentMut = match fs::read_to_string(path) {
        Ok(text) => text.parse().expect("load() parsed it"),
        Err(err) if err.kind() == io::ErrorKind::NotFound => DocumentMut::new(),
        Err(err) => return Err(io_error(err)),
    };
    let mut table = toml_edit::Table::new();
    table["repository_id"] = toml_edit::value(&entry.repository_id);
    table["workspace_name"] = toml_edit::value(&entry.workspace_name);
    table["backing_root"] = toml_edit::value(path_str(&entry.backing_root)?);
    table["client_root"] = toml_edit::value(path_str(&entry.client_root)?);
    if entry.kind == Kind::Vfs {
        table["kind"] = toml_edit::value("vfs");
    }
    doc.entry("workspace")
        .or_insert_with(|| toml_edit::ArrayOfTables::new().into())
        .as_array_of_tables_mut()
        .expect("load() checked the type")
        .push(table);
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir).map_err(io_error)?;
    }
    // Write a sibling and rename it, so a concurrent reader never sees a
    // partial file.
    let temp = path.with_extension("toml.tmp");
    fs::write(&temp, doc.to_string()).map_err(io_error)?;
    fs::rename(&temp, path).map_err(io_error)
}

fn path_str(path: &Path) -> Result<&str, RegistryError> {
    path.to_str().ok_or_else(|| RegistryError::Invalid {
        path: path.to_owned(),
        message: "paths must be valid UTF-8".to_owned(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(name: &str) -> Entry {
        Entry {
            repository_id: "repo-1".to_owned(),
            workspace_name: name.to_owned(),
            backing_root: PathBuf::from("/srv/backing"),
            client_root: PathBuf::from(format!("/home/user/{name}")),
            kind: Kind::Local,
        }
    }

    #[test]
    fn test_add_and_find() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("state/workspaces.toml");
        assert_eq!(load(&path).unwrap(), vec![]);
        add(&path, &entry("a")).unwrap();
        add(&path, &entry("b")).unwrap();
        assert_eq!(load(&path).unwrap(), vec![entry("a"), entry("b")]);
        let workspace = v1alpha::WorkspaceRef {
            repository_id: "repo-1".to_owned(),
            workspace_name: "b".to_owned(),
        };
        assert_eq!(find(&path, &workspace).unwrap(), Some(entry("b")));
        let err = add(&path, &entry("a")).unwrap_err();
        assert!(matches!(err, RegistryError::Duplicate { .. }), "{err:?}");
    }

    #[test]
    fn test_vfs_kind_round_trips() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("workspaces.toml");
        let vfs = Entry {
            kind: Kind::Vfs,
            ..entry("mounted")
        };
        add(&path, &entry("local")).unwrap();
        add(&path, &vfs).unwrap();
        assert_eq!(load(&path).unwrap(), vec![entry("local"), vfs]);
        let text = fs::read_to_string(&path).unwrap();
        assert_eq!(text.matches("kind = \"vfs\"").count(), 1, "{text}");
    }

    #[test]
    fn test_invalid() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("workspaces.toml");
        fs::write(&path, "[[workspace]]\nrepository_id = \"repo-1\"\n").unwrap();
        let err = load(&path).unwrap_err();
        assert!(
            err.to_string()
                .contains("workspace 0 has no workspace_name"),
            "{err}"
        );
    }
}
