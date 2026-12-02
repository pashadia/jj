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
    fs::create_dir_all(&args.destination)?;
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
    };
    // The link must name the socket absolutely: a relative link target is
    // read from the link's own directory, not from where this ran.
    let socket = std::path::absolute(
        args.socket
            .clone()
            .unwrap_or_else(jj_daemon_api::endpoint::default_socket_path),
    )?;
    // Register first: a failure then leaves no half-made workspace behind.
    registry::add(registry_path, &entry)?;
    write_dot_jj(&dot_jj, &entry, &socket)?;
    println!(
        "Created jj-daemon workspace {} of repository {} in {}",
        entry.workspace_name,
        entry.repository_id,
        entry.client_root.display()
    );
    Ok(())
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
        assert_eq!(
            target,
            std::env::current_dir().unwrap().join("run/daemon.sock")
        );
    }
}
