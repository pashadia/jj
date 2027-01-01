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

//! `jj-daemon workspace add` and `jj-daemon workspace add-vfs`: register a
//! workspace in jj-daemon's registry, which maps it to a backing jj
//! workspace where jj-daemon runs its commands.
//!
//! `add` (Demo 2) also gives the client's directory the `.jj` entries that
//! make it a jj-daemon workspace: the guard, the marker, the identity and
//! the link to the socket.
//!
//! `add-vfs` (Demo 3) registers a mount that jjfsd serves, `.jj` included,
//! and writes nothing into it. It refuses a mount that overlaps the backing
//! workspace or that isn't empty, since jjfsd would hide what is there, and
//! turns the backing workspace's working copy into a VFS one.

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
    /// Required until jj-daemon loads workspaces from jj-server. With
    /// `--server`, a missing or empty directory, which `add-vfs` makes the
    /// backing workspace of the existing workspace.
    #[arg(long)]
    pub backing: Option<PathBuf>,
    /// The jj-server whose repository `--repository-id` already has the
    /// workspace `--workspace-name`: `add-vfs` makes `--backing` this
    /// machine's backing workspace of it, without a copy of another
    /// machine's and without adding a workspace.
    #[arg(long, value_name = "URL")]
    pub server: Option<String>,
}

/// Registers a VFS workspace: jjfsd serves it on `mount`, and jj-daemon
/// runs its commands in the backing workspace. Writes nothing into the
/// mount.
pub fn run_vfs(args: &WorkspaceAddVfsArgs, registry_path: &Path) -> Result<(), Box<dyn Error>> {
    let backing = args
        .backing
        .as_ref()
        .ok_or("--backing is required until jj-daemon loads workspaces from jj-server")?;
    registry::check_ids(&args.repository_id, &args.workspace_name)?;
    // With --server, the backing workspace is made here, in a directory that
    // may be created too.
    let created_backing = match &args.server {
        Some(_) => create_dir(backing)?,
        None => None,
    };
    let backing_root = dunce::canonicalize(backing).map_err(|err| {
        format!(
            "Cannot use {} as backing workspace: {err}",
            backing.display()
        )
    })?;
    if args.server.is_some() {
        if fs::read_dir(&backing_root)?.next().is_some() {
            return Err(format!(
                "The backing workspace {} is not empty; with --server, add-vfs makes it",
                backing_root.display()
            )
            .into());
        }
    } else if !backing_root.join(".jj").is_dir() {
        return Err(format!("{} is not a jj workspace", backing_root.display()).into());
    }
    // The mount point itself may be created; jjfsd serves what is in it.
    let created = match create_dir(&args.mount) {
        Ok(created) => created,
        Err(err) => {
            remove_created(backing, created_backing.as_deref());
            return Err(err.into());
        }
    };
    let registered = dunce::canonicalize(&args.mount)
        .map_err(Box::<dyn Error>::from)
        .and_then(|client_root| {
            check_mount_against_registered(&client_root, registry_path)?;
            check_mount(&client_root, &backing_root)?;
            if let Some(server) = &args.server {
                // add-vfs has no deadline of its own.
                crate::vfs::join_backing(
                    &backing_root,
                    server,
                    &args.repository_id,
                    &args.workspace_name,
                    crate::server::SERVER_CALL_TIMEOUT,
                )?;
            }
            let entry = registry::Entry {
                repository_id: args.repository_id.clone(),
                workspace_name: args.workspace_name.clone(),
                backing_root,
                client_root,
                kind: registry::Kind::Vfs,
            };
            if let Err(err) = registry::add(registry_path, &entry) {
                if args.server.is_some() {
                    fs::remove_dir_all(entry.backing_root.join(".jj")).ok();
                }
                return Err(err.into());
            }
            Ok(entry)
        });
    let entry = match registered {
        Ok(entry) => entry,
        Err(err) => {
            remove_created(&args.mount, created.as_deref());
            remove_created(backing, created_backing.as_deref());
            return Err(err);
        }
    };
    // A backing workspace made with --server has a VFS working copy already.
    crate::vfs::make_vfs_working_copy(&entry.backing_root)?;
    println!(
        "Registered VFS workspace {} of repository {} on {}",
        entry.workspace_name,
        entry.repository_id,
        entry.client_root.display()
    );
    // jjfsd needs the socket; it serves it to jj as the mount's
    // `.jj/daemon.sock`.
    let socket = std::path::absolute(jj_daemon_api::endpoint::default_socket_path())?;
    println!(
        "Serve it with: {}\n(with the socket of `jj-daemon serve --socket`, if you gave one)",
        jjfsd_command(&entry, &socket)
    );
    Ok(())
}

/// Refuses a mount that jjfsd can't serve: one that is the backing
/// workspace, is inside it or holds it (jjfsd would mount over the files
/// jj-daemon runs commands in), one that already has a `.jj`, and one that
/// isn't empty (jjfsd mounts only on an empty directory). Both paths are
/// canonical.
fn check_mount(mount: &Path, backing_root: &Path) -> Result<(), Box<dyn Error>> {
    let overlap = if mount == backing_root {
        Some(format!(
            "The mount {} is the backing workspace {}",
            mount.display(),
            backing_root.display()
        ))
    } else if mount.starts_with(backing_root) {
        Some(format!(
            "The mount {} is inside the backing workspace {}",
            mount.display(),
            backing_root.display()
        ))
    } else if backing_root.starts_with(mount) {
        Some(format!(
            "The backing workspace {} is inside the mount {}",
            backing_root.display(),
            mount.display()
        ))
    } else {
        None
    };
    if let Some(overlap) = overlap {
        return Err(format!(
            "{overlap}; jjfsd would mount over the files jj-daemon runs commands in"
        )
        .into());
    }
    if mount.join(".jj").symlink_metadata().is_ok() {
        return Err(format!(
            "{} already has a .jj; jjfsd serves the mount's .jj",
            mount.display()
        )
        .into());
    }
    if fs::read_dir(mount)?.next().is_some() {
        return Err(format!(
            "The mount {} is not empty; jjfsd mounts only on an empty directory",
            mount.display()
        )
        .into());
    }
    Ok(())
}

/// Refuses a mount that is, is inside, or holds another registered
/// workspace's backing workspace, or is inside or holds its client
/// directory: jjfsd would mount over its files. The same client directory is
/// left to [`registry::add`], which names it. `mount`
/// is canonical. Stored client roots are compared as stored: a VFS one is a
/// mount, which a hung jjfsd would block on.
fn check_mount_against_registered(
    mount: &Path,
    registry_path: &Path,
) -> Result<(), Box<dyn Error>> {
    let loaded = registry::load_all(registry_path)?;
    for other in registry::registered(&loaded) {
        let roots = [
            (
                "backing workspace",
                other
                    .backing_root
                    .as_deref()
                    .map(|root| dunce::canonicalize(root).unwrap_or_else(|_| root.to_owned())),
            ),
            (
                match other.kind {
                    Some(registry::Kind::Vfs) => "mount",
                    _ => "directory",
                },
                other.client_root.clone(),
            ),
        ];
        for (what, root) in roots {
            let Some(root) = root else { continue };
            let relation = if mount == root {
                if what != "backing workspace" {
                    continue;
                }
                "is"
            } else if mount.starts_with(&root) {
                "is inside"
            } else if root.starts_with(mount) {
                "holds"
            } else {
                continue;
            };
            return Err(format!(
                "The mount {} {relation} the {what} {} of workspace {} of repository {}; jjfsd \
                 would mount over its files",
                mount.display(),
                root.display(),
                other.workspace_name,
                other.repository_id
            )
            .into());
        }
    }
    Ok(())
}

/// The jjfsd command line that serves `entry` with jj-daemon on `socket`,
/// for the user to paste into a shell: each argument is quoted.
fn jjfsd_command(entry: &registry::Entry, socket: &Path) -> String {
    let quote = |arg: &str| {
        shlex::try_quote(arg)
            .expect("paths and registry ids hold no NUL")
            .into_owned()
    };
    format!(
        "jjfsd --daemon-socket {} --workspace={} --mount {}",
        quote(&socket.to_string_lossy()),
        quote(&format!("{}/{}", entry.repository_id, entry.workspace_name)),
        quote(&entry.client_root.to_string_lossy())
    )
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
            server: None,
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

    /// With `--server`, `add-vfs` makes the backing workspace: it refuses a
    /// directory that isn't empty, before it reaches jj-server or makes the
    /// mount.
    #[test]
    fn test_add_vfs_with_server_needs_an_empty_backing_directory() {
        let temp_dir = tempfile::tempdir().unwrap();
        let backing = temp_dir.path().join("backing");
        init_backing(&backing);
        let registry_path = temp_dir.path().join("workspaces.toml");
        let args = WorkspaceAddVfsArgs {
            server: Some("http://127.0.0.1:1".to_owned()),
            ..vfs_args(temp_dir.path(), Some(backing))
        };
        let err = run_vfs(&args, &registry_path).unwrap_err();
        assert!(
            err.to_string()
                .contains("is not empty; with --server, add-vfs makes it"),
            "{err}"
        );
        assert_eq!(registry::load(&registry_path).unwrap(), vec![]);
        assert!(!temp_dir.path().join("mnt").exists());
    }

    /// Runs `add-vfs` with `mount` and `backing` (relative to `temp_dir`) and
    /// returns its error. Checks that nothing was registered.
    fn add_vfs_error(temp_dir: &Path, mount: &str, backing: &str) -> String {
        let registry_path = temp_dir.join("workspaces.toml");
        let args = WorkspaceAddVfsArgs {
            mount: temp_dir.join(mount),
            ..vfs_args(temp_dir, Some(temp_dir.join(backing)))
        };
        let err = run_vfs(&args, &registry_path).unwrap_err().to_string();
        assert_eq!(registry::load(&registry_path).unwrap(), vec![]);
        err
    }

    #[test]
    fn test_add_vfs_refuses_a_mount_overlapping_the_backing_workspace() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = dunce::canonicalize(temp_dir.path()).unwrap();
        init_backing(&dir.join("backing"));
        let backing = dir.join("backing");
        assert_eq!(
            add_vfs_error(&dir, "backing", "backing"),
            format!(
                "The mount {0} is the backing workspace {0}; jjfsd would mount over the files \
                 jj-daemon runs commands in",
                backing.display()
            )
        );
        assert_eq!(
            add_vfs_error(&dir, "backing/sub/mnt", "backing"),
            format!(
                "The mount {} is inside the backing workspace {}; jjfsd would mount over the \
                 files jj-daemon runs commands in",
                backing.join("sub/mnt").display(),
                backing.display()
            )
        );
        // The directories it created are gone.
        assert!(!backing.join("sub").exists());
        init_backing(&dir.join("outer/backing"));
        assert_eq!(
            add_vfs_error(&dir, "outer", "outer/backing"),
            format!(
                "The backing workspace {} is inside the mount {}; jjfsd would mount over the \
                 files jj-daemon runs commands in",
                dir.join("outer/backing").display(),
                dir.join("outer").display()
            )
        );
    }

    #[test]
    fn test_add_vfs_refuses_a_mount_with_files() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = dunce::canonicalize(temp_dir.path()).unwrap();
        init_backing(&dir.join("backing"));
        let mount = dir.join("mnt");
        fs::create_dir_all(mount.join(".jj")).unwrap();
        let has_dot_jj = format!(
            "{} already has a .jj; jjfsd serves the mount's .jj",
            mount.display()
        );
        assert_eq!(add_vfs_error(&dir, "mnt", "backing"), has_dot_jj);
        fs::remove_dir(mount.join(".jj")).unwrap();
        // Not only a directory.
        fs::write(mount.join(".jj"), "").unwrap();
        assert_eq!(add_vfs_error(&dir, "mnt", "backing"), has_dot_jj);
        fs::remove_file(mount.join(".jj")).unwrap();
        fs::write(mount.join("file"), "").unwrap();
        assert_eq!(
            add_vfs_error(&dir, "mnt", "backing"),
            format!(
                "The mount {} is not empty; jjfsd mounts only on an empty directory",
                mount.display()
            )
        );
        // The mount was there before: it stays, and so do its files.
        assert!(mount.join("file").exists());
    }

    #[test]
    fn test_add_vfs_refuses_invalid_ids() {
        let temp_dir = tempfile::tempdir().unwrap();
        init_backing(&temp_dir.path().join("backing"));
        let registry_path = temp_dir.path().join("workspaces.toml");
        let args = WorkspaceAddVfsArgs {
            workspace_name: "a/b".to_owned(),
            ..vfs_args(temp_dir.path(), Some(temp_dir.path().join("backing")))
        };
        let err = run_vfs(&args, &registry_path).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Invalid workspace name \"a/b\": it contains '/'"
        );
        assert!(!temp_dir.path().join("mnt").exists());
        assert!(!registry_path.exists());
    }

    #[test]
    fn test_jjfsd_command() {
        let entry = registry::Entry {
            repository_id: "repo-1".to_owned(),
            workspace_name: "ws".to_owned(),
            backing_root: PathBuf::from("/srv/backing"),
            client_root: PathBuf::from("/home/user/mnt"),
            kind: registry::Kind::Vfs,
        };
        assert_eq!(
            jjfsd_command(&entry, Path::new("/run/user/1000/jj-daemon/daemon.sock")),
            "jjfsd --daemon-socket /run/user/1000/jj-daemon/daemon.sock --workspace=repo-1/ws \
             --mount /home/user/mnt"
        );
    }

    #[test]
    fn test_jjfsd_command_quotes_its_arguments() {
        let entry = registry::Entry {
            repository_id: "it's $(touch x)".to_owned(),
            workspace_name: "a;b".to_owned(),
            backing_root: PathBuf::from("/srv/backing"),
            client_root: PathBuf::from("/home/user/my mnt`id`"),
            kind: registry::Kind::Vfs,
        };
        let command = jjfsd_command(&entry, Path::new("/run/a b/daemon.sock"));
        assert_eq!(
            shlex::split(&command).unwrap(),
            [
                "jjfsd",
                "--daemon-socket",
                "/run/a b/daemon.sock",
                "--workspace=it's $(touch x)/a;b",
                "--mount",
                "/home/user/my mnt`id`",
            ],
            "{command}"
        );
    }

    #[test]
    fn test_add_vfs_refuses_a_mount_overlapping_another_workspace() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = dunce::canonicalize(temp_dir.path()).unwrap();
        let registry_path = dir.join("workspaces.toml");
        init_backing(&dir.join("backing"));
        // Workspace ws: mount `box/mnt`, backing workspace `backing`.
        let args = WorkspaceAddVfsArgs {
            mount: dir.join("box/mnt"),
            ..vfs_args(&dir, Some(dir.join("backing")))
        };
        run_vfs(&args, &registry_path).unwrap();
        init_backing(&dir.join("other-backing"));
        let error = |mount: &str| {
            let args = WorkspaceAddVfsArgs {
                workspace_name: "other".to_owned(),
                mount: dir.join(mount),
                ..vfs_args(&dir, Some(dir.join("other-backing")))
            };
            let err = run_vfs(&args, &registry_path).unwrap_err().to_string();
            assert_eq!(registry::load(&registry_path).unwrap().len(), 1);
            assert!(!dir.join(mount).exists(), "{mount}");
            err
        };
        assert_eq!(
            error("box/mnt/sub"),
            format!(
                "The mount {} is inside the mount {} of workspace ws of repository repo-1; jjfsd \
                 would mount over its files",
                dir.join("box/mnt/sub").display(),
                dir.join("box/mnt").display()
            )
        );
        assert_eq!(
            error("backing/sub"),
            format!(
                "The mount {} is inside the backing workspace {} of workspace ws of repository \
                 repo-1; jjfsd would mount over its files",
                dir.join("backing/sub").display(),
                dir.join("backing").display()
            )
        );
        // A mount holding another workspace's mount.
        let outer_args = WorkspaceAddVfsArgs {
            workspace_name: "other".to_owned(),
            mount: dir.join("box"),
            ..vfs_args(&dir, Some(dir.join("other-backing")))
        };
        let err = run_vfs(&outer_args, &registry_path)
            .unwrap_err()
            .to_string();
        assert_eq!(
            err,
            format!(
                "The mount {} holds the mount {} of workspace ws of repository repo-1; jjfsd \
                 would mount over its files",
                dir.join("box").display(),
                dir.join("box/mnt").display()
            )
        );
        assert_eq!(registry::load(&registry_path).unwrap().len(), 1);
    }

    #[test]
    fn test_add_vfs_through_symlinks() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = dunce::canonicalize(temp_dir.path()).unwrap();
        let registry_path = dir.join("workspaces.toml");
        init_backing(&dir.join("backing"));
        // A symlinked mount is registered as its target.
        fs::create_dir(dir.join("real")).unwrap();
        std::os::unix::fs::symlink(dir.join("real"), dir.join("mnt-link")).unwrap();
        let args = WorkspaceAddVfsArgs {
            mount: dir.join("mnt-link"),
            ..vfs_args(&dir, Some(dir.join("backing")))
        };
        run_vfs(&args, &registry_path).unwrap();
        assert_eq!(
            registry::load(&registry_path).unwrap()[0].client_root,
            dir.join("real")
        );
        // A missing mount under a symlinked parent: created, and registered
        // as its real path.
        init_backing(&dir.join("backing-2"));
        fs::create_dir(dir.join("parent")).unwrap();
        std::os::unix::fs::symlink(dir.join("parent"), dir.join("parent-link")).unwrap();
        let args = WorkspaceAddVfsArgs {
            workspace_name: "ws-2".to_owned(),
            mount: dir.join("parent-link/mnt"),
            ..vfs_args(&dir, Some(dir.join("backing-2")))
        };
        run_vfs(&args, &registry_path).unwrap();
        assert_eq!(
            registry::load(&registry_path).unwrap()[1].client_root,
            dir.join("parent/mnt")
        );
        // A symlinked parent that leads into the backing workspace is seen
        // through, and what was created is removed.
        init_backing(&dir.join("backing-3"));
        std::os::unix::fs::symlink(dir.join("backing-3"), dir.join("into-backing")).unwrap();
        let args = WorkspaceAddVfsArgs {
            workspace_name: "ws-3".to_owned(),
            mount: dir.join("into-backing/mnt"),
            ..vfs_args(&dir, Some(dir.join("backing-3")))
        };
        let err = run_vfs(&args, &registry_path).unwrap_err().to_string();
        assert!(err.contains("is inside the backing workspace"), "{err}");
        assert!(!dir.join("backing-3/mnt").exists());
        assert_eq!(registry::load(&registry_path).unwrap().len(), 2);
    }
}
