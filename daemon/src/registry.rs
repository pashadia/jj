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
    /// Another workspace is registered on the same backing workspace. Two
    /// workspaces on one backing workspace would share its `@`, and each
    /// would overwrite the other's snapshots.
    #[error(
        "Backing workspace {} already serves workspace {workspace_name} of repository \
         {repository_id}, registered in {}",
        backing_root.display(),
        path.display()
    )]
    BackingInUse {
        /// The registry file.
        path: PathBuf,
        /// The backing workspace.
        backing_root: PathBuf,
        /// Repository id of the workspace registered on it.
        repository_id: String,
        /// Workspace name of the workspace registered on it.
        workspace_name: String,
    },
    /// The workspace shares its backing workspace with another registered
    /// workspace.
    #[error(
        "Workspace {} of repository {} shares the backing workspace {} with workspace {} of \
         repository {}; remove one of them from {}",
        .0.workspace_name,
        .0.repository_id,
        .0.backing_root.display(),
        .0.other_workspace_name,
        .0.other_repository_id,
        .0.path.display()
    )]
    SharedBacking(Box<SharedBacking>),
    /// Another workspace is registered on the same client directory.
    #[error(
        "Directory {} already holds workspace {workspace_name} of repository {repository_id}, \
         registered in {}",
        client_root.display(),
        path.display()
    )]
    ClientRootInUse {
        /// The registry file.
        path: PathBuf,
        /// The client's workspace root.
        client_root: PathBuf,
        /// Repository id of the workspace registered on it.
        repository_id: String,
        /// Workspace name of the workspace registered on it.
        workspace_name: String,
    },
}

/// Details of [`RegistryError::SharedBacking`].
#[derive(Debug)]
pub struct SharedBacking {
    /// The registry file.
    pub path: PathBuf,
    /// The backing workspace, as stored for the refused workspace.
    pub backing_root: PathBuf,
    /// Repository id of the refused workspace.
    pub repository_id: String,
    /// Workspace name of the refused workspace.
    pub workspace_name: String,
    /// Repository id of the workspace it shares with.
    pub other_repository_id: String,
    /// Workspace name of the workspace it shares with.
    pub other_workspace_name: String,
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

/// Each of `entries`, or the error refusing it: two workspaces on one
/// backing workspace would share its `@`. `add` refuses them, but a
/// registry written by hand or before it did may hold them; only the
/// entries involved are refused, not the whole registry. `path` is the
/// registry file.
pub fn served<'a>(path: &Path, entries: &'a [Entry]) -> Vec<Result<&'a Entry, RegistryError>> {
    let backing_roots: Vec<PathBuf> = entries
        .iter()
        .map(|entry| canonical(&entry.backing_root))
        .collect();
    entries
        .iter()
        .enumerate()
        .map(|(index, entry)| {
            let other = (0..entries.len())
                .find(|&other| other != index && backing_roots[other] == backing_roots[index]);
            match other {
                None => Ok(entry),
                Some(other) => Err(RegistryError::SharedBacking(Box::new(SharedBacking {
                    path: path.to_owned(),
                    backing_root: entry.backing_root.clone(),
                    repository_id: entry.repository_id.clone(),
                    workspace_name: entry.workspace_name.clone(),
                    other_repository_id: entries[other].repository_id.clone(),
                    other_workspace_name: entries[other].workspace_name.clone(),
                }))),
            }
        })
        .collect()
}

/// `path` canonical where it exists, as given where not (say, the directory
/// is gone).
fn canonical(path: &Path) -> PathBuf {
    dunce::canonicalize(path).unwrap_or_else(|_| path.to_owned())
}

/// The entry for `workspace`, if registered. Refuses it if it shares its
/// backing workspace with another entry (see [`served`]).
pub fn find(
    path: &Path,
    workspace: &v1alpha::WorkspaceRef,
) -> Result<Option<Entry>, RegistryError> {
    let entries = load(path)?;
    let Some(index) = entries.iter().position(|entry| entry.matches(workspace)) else {
        return Ok(None);
    };
    served(path, &entries)
        .swap_remove(index)
        .map(|entry| Some(entry.clone()))
}

/// Appends `entry`, creating the file if needed. Refuses a workspace that
/// is already registered, and a backing workspace or client directory that
/// already has one.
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
    // Two workspaces on one backing workspace would share its `@`. This
    // misses two backing workspaces of one repository with the same jj
    // workspace name: they too share one `@` in the repository's view.
    // Stored backing roots are canonicalised too: they are local
    // directories, and a hand-edited one may not be canonical. Stored client
    // roots are not: a VFS one is a mount, which a hung jjfsd would block
    // on. `workspace_add` stored them canonical.
    let backing_root = canonical(&entry.backing_root);
    let client_root = canonical(&entry.client_root);
    if let Some(e) = existing
        .iter()
        .find(|e| canonical(&e.backing_root) == backing_root)
    {
        return Err(RegistryError::BackingInUse {
            path: path.to_owned(),
            backing_root: e.backing_root.clone(),
            repository_id: e.repository_id.clone(),
            workspace_name: e.workspace_name.clone(),
        });
    }
    if let Some(e) = existing
        .iter()
        .find(|e| e.client_root == client_root || e.client_root == entry.client_root)
    {
        return Err(RegistryError::ClientRootInUse {
            path: path.to_owned(),
            client_root: e.client_root.clone(),
            repository_id: e.repository_id.clone(),
            workspace_name: e.workspace_name.clone(),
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
            backing_root: PathBuf::from(format!("/srv/backing/{name}")),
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
    fn test_add_refuses_a_registered_backing_root() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("workspaces.toml");
        add(&path, &entry("a")).unwrap();
        // Another workspace, VFS or not, on the same backing workspace would
        // share its `@`.
        for kind in [Kind::Local, Kind::Vfs] {
            let shared = Entry {
                backing_root: entry("a").backing_root,
                kind,
                ..entry("b")
            };
            let err = add(&path, &shared).unwrap_err();
            assert!(matches!(err, RegistryError::BackingInUse { .. }), "{err:?}");
            assert_eq!(
                err.to_string(),
                format!(
                    "Backing workspace /srv/backing/a already serves workspace a of repository \
                     repo-1, registered in {}",
                    path.display()
                )
            );
        }
        assert_eq!(load(&path).unwrap(), vec![entry("a")]);
    }

    #[test]
    fn test_add_refuses_a_registered_client_root() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("workspaces.toml");
        add(&path, &entry("a")).unwrap();
        let shared = Entry {
            client_root: entry("a").client_root,
            kind: Kind::Vfs,
            ..entry("b")
        };
        let err = add(&path, &shared).unwrap_err();
        assert_eq!(
            err.to_string(),
            format!(
                "Directory /home/user/a already holds workspace a of repository repo-1, \
                 registered in {}",
                path.display()
            )
        );
        assert_eq!(load(&path).unwrap(), vec![entry("a")]);
    }

    #[test]
    fn test_add_compares_canonical_paths() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("workspaces.toml");
        let dir = |name: &str| {
            let dir = temp_dir.path().join(name);
            fs::create_dir(&dir).unwrap();
            dir
        };
        let (backing, client) = (dir("backing"), dir("client"));
        let link = |name: &str, target: &Path| {
            let link = temp_dir.path().join(name);
            std::os::unix::fs::symlink(target, &link).unwrap();
            link
        };
        let (backing_link, client_link) =
            (link("backing-link", &backing), link("client-link", &client));
        add(
            &path,
            &Entry {
                backing_root: backing,
                // As `workspace_add` stores it.
                client_root: dunce::canonicalize(&client).unwrap(),
                ..entry("a")
            },
        )
        .unwrap();
        let err = add(
            &path,
            &Entry {
                backing_root: backing_link,
                ..entry("b")
            },
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("already serves workspace a"),
            "{err}"
        );
        let err = add(
            &path,
            &Entry {
                client_root: client_link,
                ..entry("c")
            },
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("already holds workspace a"),
            "{err}"
        );
        assert_eq!(load(&path).unwrap().len(), 1);
    }

    #[test]
    fn test_find_refuses_only_a_shared_backing_root() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("workspaces.toml");
        // As written before `add` refused it, or by hand.
        fs::write(
            &path,
            r#"
            [[workspace]]
            repository_id = "repo-1"
            workspace_name = "a"
            backing_root = "/srv/backing/a"
            client_root = "/home/user/a"

            [[workspace]]
            repository_id = "repo-1"
            workspace_name = "b"
            backing_root = "/srv/backing/a/"
            client_root = "/home/user/b"
            kind = "vfs"

            [[workspace]]
            repository_id = "repo-1"
            workspace_name = "c"
            backing_root = "/srv/backing/c"
            client_root = "/home/user/c"
            "#,
        )
        .unwrap();
        let workspace = |name: &str| v1alpha::WorkspaceRef {
            repository_id: "repo-1".to_owned(),
            workspace_name: name.to_owned(),
        };
        // The pair doesn't take the others down.
        assert_eq!(load(&path).unwrap().len(), 3);
        assert_eq!(find(&path, &workspace("c")).unwrap(), Some(entry("c")));
        add(&path, &entry("d")).unwrap();
        assert_eq!(find(&path, &workspace("d")).unwrap(), Some(entry("d")));
        // Each names its backing workspace as stored.
        for (name, backing, other) in [("a", "/srv/backing/a", "b"), ("b", "/srv/backing/a/", "a")]
        {
            let err = find(&path, &workspace(name)).unwrap_err();
            assert_eq!(
                err.to_string(),
                format!(
                    "Workspace {name} of repository repo-1 shares the backing workspace {backing} \
                     with workspace {other} of repository repo-1; remove one of them from {}",
                    path.display()
                )
            );
        }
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
