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
    /// One entry of the registry is invalid. Only that entry is refused.
    #[error(
        "Entry {} (counting from 1) of the workspace registry {} is invalid: {}",
        .0.index + 1,
        .0.path.display(),
        .0.message
    )]
    InvalidEntry(Box<InvalidEntry>),
    /// A repository id or workspace name that the registry can't hold.
    #[error("Invalid {field} {value:?}: {reason}")]
    InvalidId {
        /// "repository id" or "workspace name".
        field: &'static str,
        /// The refused value.
        value: String,
        /// What is wrong with it.
        reason: &'static str,
    },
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

/// Details of [`RegistryError::InvalidEntry`].
#[derive(Clone, Debug)]
pub struct InvalidEntry {
    /// The registry file.
    pub path: PathBuf,
    /// The entry's position in the file, from 0.
    pub index: usize,
    /// The entry's repository id, if it has one, valid or not.
    pub repository_id: Option<String>,
    /// The entry's workspace name, if it has one, valid or not.
    pub workspace_name: Option<String>,
    /// The entry's backing workspace, if it names one.
    pub backing_root: Option<PathBuf>,
    /// The entry's client root, if it names one.
    pub client_root: Option<PathBuf>,
    /// What is wrong.
    pub message: String,
}

impl InvalidEntry {
    /// Whether the entry names `workspace`.
    pub fn names(&self, repository_id: &str, workspace_name: &str) -> bool {
        self.repository_id.as_deref() == Some(repository_id)
            && self.workspace_name.as_deref() == Some(workspace_name)
    }
}

/// Refuses a repository id or workspace name that the registry can't hold:
/// an empty one, one with a `/` (jjfsd's `--workspace
/// <repository_id>/<workspace_name>` would be ambiguous), and one with a
/// control character (Unicode line and paragraph separators and
/// bidirectional controls included), and `.` and `..` (jjfsd keeps state in
/// `<state>/jjfsd/<repository_id>/<workspace_name>`). `add` and `load` both
/// check with it, so `add` never writes an entry that `load` refuses.
pub fn check_ids(repository_id: &str, workspace_name: &str) -> Result<(), RegistryError> {
    check_id("repository id", repository_id)?;
    check_id("workspace name", workspace_name)
}

fn check_id(field: &'static str, value: &str) -> Result<(), RegistryError> {
    let reason = if value.is_empty() {
        "it is empty"
    } else if value.contains('/') {
        "it contains '/'"
    } else if value == "." || value == ".." {
        "it is \".\" or \"..\""
    } else if value.chars().any(is_control) {
        "it contains a control character"
    } else {
        return Ok(());
    };
    Err(RegistryError::InvalidId {
        field,
        value: value.to_owned(),
        reason,
    })
}

/// Whether `c` is a control character, a line or paragraph separator, or
/// a bidirectional control, any of which can disguise what a name says.
fn is_control(c: char) -> bool {
    c.is_control()
        || matches!(
            c,
            '\u{061c}'
                | '\u{200e}'
                | '\u{200f}'
                | '\u{2028}'
                | '\u{2029}'
                | '\u{202a}'..='\u{202e}'
                | '\u{2066}'..='\u{2069}'
        )
}

/// A registered workspace, as far as its entry says, valid or not. For
/// checks that a new workspace doesn't take another's place: an invalid
/// entry, once fixed by hand, would be served again.
#[derive(Clone, Debug)]
pub struct Registered {
    /// Repository id, or "(none)".
    pub repository_id: String,
    /// Workspace name, or "(none)".
    pub workspace_name: String,
    /// The backing workspace, if the entry names one.
    pub backing_root: Option<PathBuf>,
    /// The client's workspace root, if the entry names one.
    pub client_root: Option<PathBuf>,
    /// The kind, if the entry is valid.
    pub kind: Option<Kind>,
}

/// What each of `loaded` registers. Errors other than an invalid entry
/// register nothing.
pub fn registered(loaded: &[Result<Entry, RegistryError>]) -> Vec<Registered> {
    let none = || "(none)".to_owned();
    loaded
        .iter()
        .filter_map(|loaded| match loaded {
            Ok(entry) => Some(Registered {
                repository_id: entry.repository_id.clone(),
                workspace_name: entry.workspace_name.clone(),
                backing_root: Some(entry.backing_root.clone()),
                client_root: Some(entry.client_root.clone()),
                kind: Some(entry.kind),
            }),
            Err(RegistryError::InvalidEntry(invalid)) => Some(Registered {
                repository_id: invalid.repository_id.clone().unwrap_or_else(none),
                workspace_name: invalid.workspace_name.clone().unwrap_or_else(none),
                backing_root: invalid.backing_root.clone(),
                client_root: invalid.client_root.clone(),
                kind: None,
            }),
            Err(_) => None,
        })
        .collect()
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

/// The valid entries. A missing file is an empty registry. An invalid
/// entry is left out (see [`load_all`]); a file that isn't a registry is
/// refused.
pub fn load(path: &Path) -> Result<Vec<Entry>, RegistryError> {
    Ok(load_all(path)?.into_iter().filter_map(Result::ok).collect())
}

/// Each entry, or the error refusing it. As for a shared backing workspace
/// (see `served`), an invalid entry is refused alone, so that one bad
/// entry, written by hand or by an older `add`, doesn't take down every
/// workspace. A file that can't be read or isn't a registry is refused
/// whole.
pub fn load_all(path: &Path) -> Result<Vec<Result<Entry, RegistryError>>, RegistryError> {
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
    Ok(tables
        .iter()
        .enumerate()
        .map(|(index, table)| {
            let str_value = |key: &str| table.get(key).and_then(|item| item.as_str());
            let root = |key: &str| str_value(key).filter(|s| !s.is_empty()).map(PathBuf::from);
            parse_entry(table).map_err(|message| {
                RegistryError::InvalidEntry(Box::new(InvalidEntry {
                    path: path.to_owned(),
                    index,
                    repository_id: str_value("repository_id").map(str::to_owned),
                    workspace_name: str_value("workspace_name").map(str::to_owned),
                    backing_root: root("backing_root"),
                    client_root: root("client_root"),
                    message,
                }))
            })
        })
        .collect())
}

/// The entry `table` holds, or what is wrong with it.
fn parse_entry(table: &toml_edit::Table) -> Result<Entry, String> {
    let get = |key: &str| {
        table
            .get(key)
            .and_then(|item| item.as_str())
            .map(str::to_owned)
            .ok_or_else(|| format!("it has no {key}"))
    };
    let (repository_id, workspace_name) = (get("repository_id")?, get("workspace_name")?);
    check_ids(&repository_id, &workspace_name).map_err(|err| err.to_string())?;
    let root = |key: &str| {
        get(key).and_then(|root| {
            if root.is_empty() {
                Err(format!("its {key} is empty"))
            } else {
                Ok(PathBuf::from(root))
            }
        })
    };
    let kind = match table.get("kind") {
        None => Kind::Local,
        Some(item) => match item.as_str() {
            Some("local") => Kind::Local,
            Some("vfs") => Kind::Vfs,
            _ => {
                return Err(format!(
                    "kind {} is unknown; the kinds are \"local\" (the default) and \"vfs\"",
                    item.to_string().trim()
                ));
            }
        },
    };
    Ok(Entry {
        repository_id,
        workspace_name,
        backing_root: root("backing_root")?,
        client_root: root("client_root")?,
        kind,
    })
}

/// Each of `entries`, or the error refusing it: two workspaces on one
/// backing workspace would share its `@`. `add` refuses them, but a
/// registry written by hand or before it did may hold them; only the
/// entries involved are refused, not the whole registry. `path` is the
/// registry file.
fn served<'a>(path: &Path, entries: &[&'a Entry]) -> Vec<Result<&'a Entry, RegistryError>> {
    let backing_roots: Vec<PathBuf> = entries
        .iter()
        .map(|entry| canonical(&entry.backing_root))
        .collect();
    entries
        .iter()
        .enumerate()
        .map(|(index, &entry)| {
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

/// Each valid entry of `loaded` (from [`load_all`] of `path`), in order,
/// with whether it may be served: not if an invalid entry also names it,
/// nor if it shares its backing workspace with another valid entry (see
/// `served`). [`find`] and `ListWorkspaces` both decide with this alone,
/// so that a listed workspace is one `find` serves.
pub fn eligible<'a>(
    path: &Path,
    loaded: &'a [Result<Entry, RegistryError>],
) -> Vec<(&'a Entry, Result<(), RegistryError>)> {
    let entries: Vec<&Entry> = loaded.iter().filter_map(|l| l.as_ref().ok()).collect();
    let named_by_invalid = |entry: &Entry| {
        loaded.iter().find_map(|loaded| match loaded {
            Err(RegistryError::InvalidEntry(invalid))
                if invalid.names(&entry.repository_id, &entry.workspace_name) =>
            {
                Some(invalid.clone())
            }
            _ => None,
        })
    };
    entries
        .iter()
        .zip(served(path, &entries))
        .map(|(&entry, served)| {
            let eligible = match named_by_invalid(entry) {
                Some(invalid) => Err(RegistryError::InvalidEntry(invalid)),
                None => served.map(|_| ()),
            };
            (entry, eligible)
        })
        .collect()
}

/// The entry for `workspace`, if registered. Refuses it if [`eligible`]
/// does, or if only an invalid entry names it (see [`load_all`]).
pub fn find(
    path: &Path,
    workspace: &v1alpha::WorkspaceRef,
) -> Result<Option<Entry>, RegistryError> {
    let loaded = load_all(path)?;
    if let Some((entry, eligible)) = eligible(path, &loaded)
        .into_iter()
        .find(|(entry, _)| entry.matches(workspace))
    {
        return eligible.map(|()| Some(entry.clone()));
    }
    loaded
        .into_iter()
        .find_map(|loaded| match loaded {
            Err(RegistryError::InvalidEntry(invalid))
                if invalid.names(&workspace.repository_id, &workspace.workspace_name) =>
            {
                Some(Err(RegistryError::InvalidEntry(invalid)))
            }
            _ => None,
        })
        .unwrap_or(Ok(None))
}

/// Appends `entry`, creating the file if needed. Refuses a workspace that
/// is already registered, and a backing workspace or client directory that
/// already has one, and ids that [`check_ids`] refuses.
pub fn add(path: &Path, entry: &Entry) -> Result<(), RegistryError> {
    let io_error = |source| RegistryError::Io {
        path: path.to_owned(),
        source,
    };
    check_ids(&entry.repository_id, &entry.workspace_name)?;
    let loaded = load_all(path)?;
    // Invalid entries count too: fixed by hand, they would be served again.
    let existing = registered(&loaded);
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
    if let Some((e, stored)) = existing.iter().find_map(|e| {
        e.backing_root
            .as_ref()
            .filter(|stored| canonical(stored) == backing_root)
            .map(|stored| (e, stored))
    }) {
        return Err(RegistryError::BackingInUse {
            path: path.to_owned(),
            backing_root: stored.clone(),
            repository_id: e.repository_id.clone(),
            workspace_name: e.workspace_name.clone(),
        });
    }
    if let Some((e, stored)) = existing.iter().find_map(|e| {
        e.client_root
            .as_ref()
            .filter(|stored| **stored == client_root || **stored == entry.client_root)
            .map(|stored| (e, stored))
    }) {
        return Err(RegistryError::ClientRootInUse {
            path: path.to_owned(),
            client_root: stored.clone(),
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
        // The entry is refused, not the file.
        assert_eq!(load(&path).unwrap(), vec![]);
        let loaded = load_all(&path).unwrap();
        let [Err(err)] = loaded.as_slice() else {
            panic!("{loaded:?}");
        };
        assert_eq!(
            err.to_string(),
            format!(
                "Entry 1 (counting from 1) of the workspace registry {} is invalid: it has no \
                 workspace_name",
                path.display()
            )
        );
        // A file that isn't a registry is refused whole.
        fs::write(&path, "workspace = 1\n").unwrap();
        let err = load(&path).unwrap_err();
        assert!(err.to_string().contains("not an array of tables"), "{err}");
    }

    #[test]
    fn test_add_refuses_invalid_ids() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("workspaces.toml");
        for (repository_id, workspace_name, expected) in [
            ("", "a", "Invalid repository id \"\": it is empty"),
            ("repo-1", "", "Invalid workspace name \"\": it is empty"),
            (
                "org/repo",
                "a",
                // jjfsd's `--workspace <repository_id>/<workspace_name>`
                // would be ambiguous.
                "Invalid repository id \"org/repo\": it contains '/'",
            ),
            (
                "repo-1",
                "a/b",
                "Invalid workspace name \"a/b\": it contains '/'",
            ),
            (
                "repo-1",
                "a\nb",
                "Invalid workspace name \"a\\nb\": it contains a control character",
            ),
            (
                "repo\u{7f}",
                "a",
                "Invalid repository id \"repo\\u{7f}\": it contains a control character",
            ),
            // jjfsd keeps state in `<state>/jjfsd/<repository_id>/<workspace_name>`.
            (
                "..",
                "a",
                "Invalid repository id \"..\": it is \".\" or \"..\"",
            ),
            (
                "repo-1",
                ".",
                "Invalid workspace name \".\": it is \".\" or \"..\"",
            ),
            (
                "repo-1",
                "a\u{2028}b",
                "Invalid workspace name \"a\\u{2028}b\": it contains a control character",
            ),
            (
                "repo\u{202e}",
                "a",
                "Invalid repository id \"repo\\u{202e}\": it contains a control character",
            ),
        ] {
            let bad = Entry {
                repository_id: repository_id.to_owned(),
                workspace_name: workspace_name.to_owned(),
                ..entry("a")
            };
            let err = add(&path, &bad).unwrap_err();
            assert_eq!(err.to_string(), expected);
            assert!(!path.exists());
        }
    }

    #[test]
    fn test_load_refuses_only_an_invalid_entry() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("workspaces.toml");
        // Written by hand, or before `add` checked the ids.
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
            workspace_name = ""
            backing_root = "/srv/backing/empty"
            client_root = "/home/user/empty"

            [[workspace]]
            repository_id = "repo-1"
            workspace_name = "x/y"
            backing_root = "/srv/backing/slash"
            client_root = "/home/user/slash"

            [[workspace]]
            repository_id = "repo-1"
            workspace_name = "k"
            backing_root = "/srv/backing/k"
            client_root = "/home/user/k"
            kind = "fuse"

            [[workspace]]
            repository_id = "repo-1"
            workspace_name = "c"
            backing_root = "/srv/backing/c"
            client_root = "/home/user/c"
            kind = "local"
            "#,
        )
        .unwrap();
        let workspace = |name: &str| v1alpha::WorkspaceRef {
            repository_id: "repo-1".to_owned(),
            workspace_name: name.to_owned(),
        };
        // The bad entries don't take the others down.
        assert_eq!(load(&path).unwrap(), vec![entry("a"), entry("c")]);
        assert_eq!(find(&path, &workspace("a")).unwrap(), Some(entry("a")));
        add(&path, &entry("d")).unwrap();
        assert_eq!(find(&path, &workspace("d")).unwrap(), Some(entry("d")));
        let messages: Vec<String> = load_all(&path)
            .unwrap()
            .iter()
            .filter_map(|loaded| loaded.as_ref().err().map(ToString::to_string))
            .collect();
        let prefix = |number| {
            format!(
                "Entry {number} (counting from 1) of the workspace registry {} is invalid: ",
                path.display()
            )
        };
        assert_eq!(
            messages,
            vec![
                format!("{}Invalid workspace name \"\": it is empty", prefix(2)),
                format!(
                    "{}Invalid workspace name \"x/y\": it contains '/'",
                    prefix(3)
                ),
                format!(
                    "{}kind \"fuse\" is unknown; the kinds are \"local\" (the default) and \"vfs\"",
                    prefix(4)
                ),
            ]
        );
        // The workspace a bad entry names is refused with its error.
        let err = find(&path, &workspace("k")).unwrap_err();
        assert!(
            err.to_string().contains("kind \"fuse\" is unknown"),
            "{err}"
        );
        assert!(matches!(err, RegistryError::InvalidEntry(_)), "{err:?}");
        // And isn't registered again.
        let err = add(&path, &entry("k")).unwrap_err();
        assert!(matches!(err, RegistryError::Duplicate { .. }), "{err:?}");
    }

    #[test]
    fn test_add_refuses_the_roots_of_an_invalid_entry() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("workspaces.toml");
        fs::write(
            &path,
            r#"
            [[workspace]]
            repository_id = "repo-1"
            workspace_name = "k"
            backing_root = "/srv/backing/k"
            client_root = "/home/user/k"
            kind = "fuse"

            [[workspace]]
            workspace_name = "m"
            backing_root = "/srv/backing/m"
            client_root = "/home/user/m"
            "#,
        )
        .unwrap();
        // Fixed by hand, the entries would share these.
        let err = add(
            &path,
            &Entry {
                backing_root: "/srv/backing/k".into(),
                ..entry("b")
            },
        )
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            format!(
                "Backing workspace /srv/backing/k already serves workspace k of repository \
                 repo-1, registered in {}",
                path.display()
            )
        );
        let err = add(
            &path,
            &Entry {
                client_root: "/home/user/m".into(),
                ..entry("b")
            },
        )
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            format!(
                "Directory /home/user/m already holds workspace m of repository (none), \
                 registered in {}",
                path.display()
            )
        );
        assert_eq!(load(&path).unwrap(), vec![]);
        add(&path, &entry("b")).unwrap();
    }
}
