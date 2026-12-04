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

//! The `jj-daemon` command line: serve, and manage served workspaces.

use std::path::PathBuf;
use std::process::ExitCode;

use clap::Parser as _;
use jj_daemon::registry;
use jj_daemon::workspace_add;
use jj_daemon_api::endpoint;
/// The per-user daemon that runs jj commands for jj-daemon workspaces.
#[derive(clap::Parser, Debug)]
#[command(version)]
enum Command {
    /// Serve requests in the foreground until interrupted.
    Serve(ServeArgs),
    /// Print the socket this user's jj-daemon listens on by default.
    SocketPath,
    /// Manage the workspaces this jj-daemon serves.
    #[command(subcommand)]
    Workspace(WorkspaceCommand),
}

#[derive(clap::Args, Debug)]
struct ServeArgs {
    /// Socket to listen on, instead of the default.
    #[arg(long)]
    socket: Option<PathBuf>,
    /// Workspace registry, instead of the default.
    #[arg(long)]
    registry: Option<PathBuf>,
}

#[derive(clap::Subcommand, Debug)]
enum WorkspaceCommand {
    /// Create a jj-daemon workspace backed by a local jj workspace.
    Add {
        #[command(flatten)]
        args: workspace_add::WorkspaceAddArgs,
        /// Workspace registry, instead of the default.
        #[arg(long)]
        registry: Option<PathBuf>,
    },
    /// Register a workspace that jjfsd serves as a mount (jj-vfs).
    AddVfs {
        #[command(flatten)]
        args: workspace_add::WorkspaceAddVfsArgs,
        /// Workspace registry, instead of the default.
        #[arg(long)]
        registry: Option<PathBuf>,
    },
}

async fn serve(
    socket_path: PathBuf,
    registry_path: PathBuf,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    eprintln!(
        "jj-daemon: listening on {} (pid {}), workspaces in {}",
        socket_path.display(),
        std::process::id(),
        registry_path.display()
    );
    let stop = async {
        tokio::signal::ctrl_c().await.ok();
    };
    jj_daemon::serve(socket_path, registry_path, None, stop).await?;
    eprintln!("jj-daemon: stopped");
    Ok(())
}

fn main() -> ExitCode {
    let result = match Command::parse() {
        Command::Serve(args) => tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .map_err(Into::into)
            .and_then(|runtime| {
                runtime.block_on(serve(
                    args.socket.unwrap_or_else(endpoint::default_socket_path),
                    args.registry.unwrap_or_else(registry::default_path),
                ))
            }),
        Command::SocketPath => {
            println!("{}", endpoint::default_socket_path().display());
            Ok(())
        }
        Command::Workspace(WorkspaceCommand::Add { args, registry }) => {
            workspace_add::run(&args, &registry.unwrap_or_else(registry::default_path))
                .map_err(|err| err.to_string().into())
        }
        Command::Workspace(WorkspaceCommand::AddVfs { args, registry }) => {
            workspace_add::run_vfs(&args, &registry.unwrap_or_else(registry::default_path))
                .map_err(|err| err.to_string().into())
        }
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("jj-daemon: {err}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_add_vfs_command_line() {
        let command = Command::try_parse_from([
            "jj-daemon",
            "workspace",
            "add-vfs",
            "--repository-id",
            "repo-1",
            "--workspace-name",
            "ws",
            "--mount",
            "/mnt/ws",
        ])
        .unwrap();
        let Command::Workspace(WorkspaceCommand::AddVfs { args, registry }) = command else {
            panic!("{command:?}");
        };
        assert_eq!(args.repository_id, "repo-1");
        assert_eq!(args.workspace_name, "ws");
        assert_eq!(args.mount, PathBuf::from("/mnt/ws"));
        assert_eq!(args.backing, None);
        assert_eq!(registry, None);
    }
}
