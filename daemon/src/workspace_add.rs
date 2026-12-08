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

//! `jj-daemon workspace add`: creates a jj-daemon workspace for Demo 2.
//!
//! The client's directory gets the `.jj` entries that make it a jj-daemon
//! workspace: the guard, the marker, the identity and the link to the
//! socket. jj-daemon's registry maps the workspace to a backing jj
//! workspace, where jj-daemon runs its commands. With a mount (Demo 3),
//! jj-vfs serves these entries instead.

use std::error::Error;
use std::fs;
use std::path::Path;
use std::path::PathBuf;

use crate::registry;

/// Content of the marker and the guard.
const WORKSPACE_TYPE: &str = "jj_daemon";

/// Arguments of `jj-daemon workspace add`.
#[derive(clap::Args, Debug)]
pub struct WorkspaceAddArgs {
    /// The client's workspace directory to create (or an empty one).
    pub destination: PathBuf,
    /// The jj workspace jj-daemon runs this workspace's commands in.
    #[arg(long)]
    pub backing: PathBuf,
    /// Repository id; defaults to the backing workspace's directory name.
    #[arg(long)]
    pub repository_id: Option<String>,
    /// Workspace name; defaults to the destination's directory name.
    #[arg(long)]
    pub workspace_name: Option<String>,
    /// The socket the workspace's `.jj/daemon.sock` links to.
    #[arg(long)]
    pub socket: Option<PathBuf>,
}

/// Creates the workspace and registers it in the registry at
/// `registry_path`.
pub fn run(args: &WorkspaceAddArgs, registry_path: &Path) -> Result<(), Box<dyn Error>> {
    let backing_root = dunce::canonicalize(&args.backing).map_err(|err| {
        format!(
            "Cannot use {} as backing workspace: {err}",
            args.backing.display()
        )
    })?;
    if !backing_root.join(".jj").is_dir() {
        return Err(format!("{} is not a jj workspace", backing_root.display()).into());
    }
    let created = create_dir(&args.destination)?;
    let client_root = dunce::canonicalize(&args.destination)?;
    let dot_jj = client_root.join(".jj");
    if dot_jj.exists() {
        return Err(format!("{} already has a .jj directory", client_root.display()).into());
    }
    let file_name = |path: &Path| {
        path.file_name()
            .and_then(|name| name.to_str())
            .map(str::to_owned)
            .ok_or_else(|| format!("{} has no usable name", path.display()))
    };
    let entry = registry::Entry {
        repository_id: match &args.repository_id {
            Some(id) => id.clone(),
            None => file_name(&backing_root)?,
        },
        workspace_name: match &args.workspace_name {
            Some(name) => name.clone(),
            None => file_name(&client_root)?,
        },
        backing_root,
        client_root,
        kind: registry::Kind::Local,
    };
    // The link must name the socket absolutely: a relative link target is
    // read from the link's own directory, not from where this ran.
    let socket = std::path::absolute(
        args.socket
            .clone()
            .unwrap_or_else(jj_daemon_api::endpoint::default_socket_path),
    )?;
    // Register first: a failure then leaves no half-made workspace behind.
    if let Err(err) = registry::add(registry_path, &entry) {
        remove_created(&args.destination, created.as_deref());
        return Err(err.into());
    }
    write_dot_jj(&dot_jj, &entry, &socket)?;
    println!(
        "Created jj-daemon workspace {} of repository {} in {}",
        entry.workspace_name,
        entry.repository_id,
        entry.client_root.display()
    );
    Ok(())
}

/// Arguments of `jj-daemon workspace add-vfs`.
#[derive(clap::Args, Debug)]
pub struct WorkspaceAddVfsArgs {
    /// Repository id, as jjfsd's `--workspace <repository_id>/<name>` names
    /// it.
    #[arg(long)]
    pub repository_id: String,
    /// Workspace name, as jjfsd's `--workspace <repository_id>/<name>` names
    /// it.
    #[arg(long)]
    pub workspace_name: String,
    /// The directory jjfsd mounts the workspace on. Created if missing;
    /// nothing is written into it.
    #[arg(long)]
    pub mount: PathBuf,
    /// The local jj workspace jj-daemon runs this workspace's commands in.
    /// Required until jj-daemon loads workspaces from jj-server.
    #[arg(long)]
    pub backing: Option<PathBuf>,
}

/// Registers a VFS workspace: jjfsd serves it on `mount`, and jj-daemon
/// runs its commands in the backing workspace. Writes nothing into the
/// mount.
pub fn run_vfs(args: &WorkspaceAddVfsArgs, registry_path: &Path) -> Result<(), Box<dyn Error>> {
    let backing = args
        .backing
        .as_ref()
        .ok_or("--backing is required until jj-daemon loads workspaces from jj-server")?;
    let backing_root = dunce::canonicalize(backing).map_err(|err| {
        format!(
            "Cannot use {} as backing workspace: {err}",
            backing.display()
        )
    })?;
    if !backing_root.join(".jj").is_dir() {
        return Err(format!("{} is not a jj workspace", backing_root.display()).into());
    }
    // The mount point itself may be created; jjfsd serves what is in it.
    let created = create_dir(&args.mount)?;
    let client_root = dunce::canonicalize(&args.mount)?;
    let entry = registry::Entry {
        repository_id: args.repository_id.clone(),
        workspace_name: args.workspace_name.clone(),
        backing_root,
        client_root,
        kind: registry::Kind::Vfs,
    };
    if let Err(err) = registry::add(registry_path, &entry) {
        remove_created(&args.mount, created.as_deref());
        return Err(err.into());
    }
    crate::vfs::make_vfs_working_copy(&entry.backing_root)?;
    println!(
        "Registered VFS workspace {} of repository {} on {}",
        entry.workspace_name,
        entry.repository_id,
        entry.client_root.display()
    );
    println!(
        "Serve it with: jjfsd --workspace {}/{} --mount {} --daemon-socket <jj-daemon's socket>",
        entry.repository_id,
        entry.workspace_name,
        entry.client_root.display()
    );
    Ok(())
}

/// Creates `dir` and its missing parents. Returns the outermost directory
/// it created, if any.
fn create_dir(dir: &Path) -> std::io::Result<Option<PathBuf>> {
    let outermost = dir
        .ancestors()
        .take_while(|dir| !dir.as_os_str().is_empty() && !dir.exists())
        .last()
        .map(Path::to_owned);
    fs::create_dir_all(dir)?;
    Ok(outermost)
}

/// Removes `dir` and its parents up to `outermost`, the directories
/// [`create_dir`] created, while they are empty.
fn remove_created(dir: &Path, outermost: Option<&Path>) {
    let Some(outermost) = outermost else {
        return;
    };
    for dir in dir.ancestors() {
        if fs::remove_dir(dir).is_err() || dir == outermost {
            break;
        }
    }
}

/// Writes the `.jj` entries of a jj-daemon workspace.
fn write_dot_jj(dot_jj: &Path, entry: &registry::Entry, socket: &Path) -> std::io::Result<()> {
    let store = dot_jj.join("repo").join("store");
    let working_copy = dot_jj.join("working_copy");
    fs::create_dir_all(&store)?;
    fs::create_dir_all(&working_copy)?;
    // The guard: stock jj stops with "doesn't support this type of repo".
    fs::write(store.join("type"), WORKSPACE_TYPE)?;
    // The marker: our jj takes the jj-daemon path.
    fs::write(working_copy.join("type"), WORKSPACE_TYPE)?;
    let mut identity = toml_edit::DocumentMut::new();
    identity["repository_id"] = toml_edit::value(&entry.repository_id);
    identity["workspace_name"] = toml_edit::value(&entry.workspace_name);
    fs::write(working_copy.join("workspace"), identity.to_string())?;
    std::os::unix::fs::symlink(socket, dot_jj.join("daemon.sock"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_socket_link_is_absolute() {
        let temp_dir = tempfile::tempdir().unwrap();
        let backing = temp_dir.path().join("backing");
        fs::create_dir_all(backing.join(".jj")).unwrap();
        let destination = temp_dir.path().join("client");
        let args = WorkspaceAddArgs {
            destination: destination.clone(),
            backing,
            repository_id: Some("repo-1".to_owned()),
            workspace_name: Some("default".to_owned()),
            // Relative, as a user may type it.
            socket: Some(PathBuf::from("run/daemon.sock")),
        };
        run(&args, &temp_dir.path().join("workspaces.toml")).unwrap();
        let target = fs::read_link(destination.join(".jj/daemon.sock")).unwrap();
        assert!(target.is_absolute(), "{target:?}");
        assert!(target.ends_with("run/daemon.sock"), "{target:?}");
    }

    fn vfs_args(temp_dir: &Path, backing: Option<PathBuf>) -> WorkspaceAddVfsArgs {
        WorkspaceAddVfsArgs {
            repository_id: "repo-1".to_owned(),
            workspace_name: "ws".to_owned(),
            mount: temp_dir.join("mnt"),
            backing,
        }
    }

    /// Creates a real jj workspace at `path`, as `add-vfs` converts the
    /// backing workspace's working copy.
    fn init_backing(path: &Path) {
        fs::create_dir_all(path).unwrap();
        let settings = jj_lib::settings::UserSettings::from_config_and_home_dir(
            jj_lib::config::StackedConfig::with_defaults(),
            None,
        )
        .unwrap();
        pollster::FutureExt::block_on(jj_lib::workspace::Workspace::init_simple(
            &settings,
            path,
            jj_lib::ref_name::WorkspaceName::DEFAULT,
        ))
        .unwrap();
    }

    #[test]
    fn test_add_vfs_registers_the_mount() {
        let temp_dir = tempfile::tempdir().unwrap();
        let backing = temp_dir.path().join("backing");
        init_backing(&backing);
        let registry_path = temp_dir.path().join("workspaces.toml");
        run_vfs(
            &vfs_args(temp_dir.path(), Some(backing.clone())),
            &registry_path,
        )
        .unwrap();
        let mount = temp_dir.path().join("mnt");
        assert_eq!(
            registry::load(&registry_path).unwrap(),
            vec![registry::Entry {
                repository_id: "repo-1".to_owned(),
                workspace_name: "ws".to_owned(),
                backing_root: dunce::canonicalize(&backing).unwrap(),
                client_root: dunce::canonicalize(&mount).unwrap(),
                kind: registry::Kind::Vfs,
            }]
        );
        // jjfsd serves the mount's `.jj`: nothing is written into it.
        assert_eq!(fs::read_dir(&mount).unwrap().count(), 0);
        // The backing workspace's working copy is now jjfsd's.
        assert_eq!(
            fs::read_to_string(backing.join(".jj/working_copy/type")).unwrap(),
            "jj_vfs"
        );
        // Registered once only.
        let err = run_vfs(&vfs_args(temp_dir.path(), Some(backing)), &registry_path).unwrap_err();
        assert!(err.to_string().contains("already registered"), "{err}");
    }

    #[test]
    fn test_add_vfs_refuses_a_shared_backing_workspace() {
        let temp_dir = tempfile::tempdir().unwrap();
        let backing = temp_dir.path().join("backing");
        init_backing(&backing);
        let registry_path = temp_dir.path().join("workspaces.toml");
        run_vfs(
            &vfs_args(temp_dir.path(), Some(backing.clone())),
            &registry_path,
        )
        .unwrap();
        // Another mount through a symlink to the same backing workspace: both
        // mounts would share one `@`.
        let link = temp_dir.path().join("link");
        std::os::unix::fs::symlink(&backing, &link).unwrap();
        let other = WorkspaceAddVfsArgs {
            workspace_name: "other".to_owned(),
            mount: temp_dir.path().join("mnt-other"),
            ..vfs_args(temp_dir.path(), Some(link.join("")))
        };
        let err = run_vfs(&other, &registry_path).unwrap_err();
        assert!(
            err.to_string()
                .contains("already serves workspace ws of repository repo-1"),
            "{err}"
        );
        assert_eq!(registry::load(&registry_path).unwrap().len(), 1);
        // A refused add leaves nothing behind.
        assert!(!temp_dir.path().join("mnt-other").exists());
    }

    #[test]
    fn test_add_vfs_refuses_a_registered_mount() {
        let temp_dir = tempfile::tempdir().unwrap();
        let registry_path = temp_dir.path().join("workspaces.toml");
        for name in ["backing", "backing-other"] {
            init_backing(&temp_dir.path().join(name));
        }
        run_vfs(
            &vfs_args(temp_dir.path(), Some(temp_dir.path().join("backing"))),
            &registry_path,
        )
        .unwrap();
        let other = WorkspaceAddVfsArgs {
            workspace_name: "other".to_owned(),
            ..vfs_args(temp_dir.path(), Some(temp_dir.path().join("backing-other")))
        };
        let err = run_vfs(&other, &registry_path).unwrap_err();
        assert!(
            err.to_string()
                .contains("already holds workspace ws of repository repo-1"),
            "{err}"
        );
        assert_eq!(registry::load(&registry_path).unwrap().len(), 1);
        // The mount was there before: it stays.
        assert!(temp_dir.path().join("mnt").is_dir());
    }

    fn local_args(temp_dir: &Path, destination: &str, name: &str) -> WorkspaceAddArgs {
        WorkspaceAddArgs {
            destination: temp_dir.join(destination),
            backing: temp_dir.join("backing"),
            repository_id: Some("repo-1".to_owned()),
            workspace_name: Some(name.to_owned()),
            socket: Some(temp_dir.join("daemon.sock")),
        }
    }

    #[test]
    fn test_add_refuses_a_registered_backing_workspace() {
        let temp_dir = tempfile::tempdir().unwrap();
        fs::create_dir_all(temp_dir.path().join("backing").join(".jj")).unwrap();
        let registry_path = temp_dir.path().join("workspaces.toml");
        run(&local_args(temp_dir.path(), "client", "a"), &registry_path).unwrap();
        let err = run(
            &local_args(temp_dir.path(), "new/client-b", "b"),
            &registry_path,
        )
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("already serves workspace a of repository repo-1"),
            "{err}"
        );
        assert_eq!(registry::load(&registry_path).unwrap().len(), 1);
        // A refused add removes the directories it created.
        assert!(!temp_dir.path().join("new").exists());
    }

    #[test]
    fn test_add_vfs_refuses_the_backing_workspace_of_a_local_workspace() {
        let temp_dir = tempfile::tempdir().unwrap();
        let backing = temp_dir.path().join("backing");
        fs::create_dir_all(backing.join(".jj")).unwrap();
        let registry_path = temp_dir.path().join("workspaces.toml");
        run(&local_args(temp_dir.path(), "client", "a"), &registry_path).unwrap();
        let err = run_vfs(&vfs_args(temp_dir.path(), Some(backing)), &registry_path).unwrap_err();
        assert!(
            err.to_string()
                .contains("already serves workspace a of repository repo-1"),
            "{err}"
        );
        assert_eq!(registry::load(&registry_path).unwrap().len(), 1);
        assert!(!temp_dir.path().join("mnt").exists());
    }

    #[test]
    fn test_add_vfs_needs_a_backing_workspace() {
        let temp_dir = tempfile::tempdir().unwrap();
        let registry_path = temp_dir.path().join("workspaces.toml");
        let err = run_vfs(&vfs_args(temp_dir.path(), None), &registry_path).unwrap_err();
        assert!(err.to_string().contains("--backing"), "{err}");
        let not_jj = temp_dir.path().join("plain");
        fs::create_dir_all(&not_jj).unwrap();
        let err = run_vfs(&vfs_args(temp_dir.path(), Some(not_jj)), &registry_path).unwrap_err();
        assert!(err.to_string().contains("is not a jj workspace"), "{err}");
        assert_eq!(registry::load(&registry_path).unwrap(), vec![]);
    }
}
