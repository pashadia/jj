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

//! `jj-daemon`: the per-user daemon that runs jj commands for jj-daemon
//! workspaces.
//!
//! jj (the CLI) parses the command line in a jj-daemon workspace and sends
//! typed `jj.daemon.v1alpha` requests over a Unix socket; jj-daemon runs them
//! with jj-lib and renders the output with jj-cli's templater. One jj-daemon
//! serves all of a user's workspaces. jj never starts it: running it is a
//! deployment matter.
//!
//! Ported from the jj-cli-daemon prototype. Its Git colocation, automatic
//! start and drain-on-upgrade are left out (see the contract draft, section
//! 9).

mod engine;
mod error;
mod invocation;
mod query;
mod registry;
mod service;
mod workspace_add;

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use clap::Parser as _;
use jj_daemon_api::endpoint;
use jj_daemon_api::v1alpha::invocation_service_server::InvocationServiceServer;
use jj_daemon_api::v1alpha::lifecycle_service_server::LifecycleServiceServer;
use jj_daemon_api::v1alpha::query_service_server::QueryServiceServer;
use jj_daemon_api::v1alpha::transaction_service_server::TransactionServiceServer;
use tokio::net::UnixListener;
use tokio::sync::Notify;
use tokio_stream::StreamExt as _;
use tokio_stream::wrappers::UnixListenerStream;

use crate::service::Daemon;
use crate::service::Services;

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
}

async fn serve(
    socket_path: PathBuf,
    registry_path: PathBuf,
) -> Result<(), Box<dyn std::error::Error>> {
    endpoint::prepare(&socket_path)?;
    let listener = UnixListener::bind(&socket_path)?;
    let uid = endpoint::euid();
    // Owner-only: drop connections from other users.
    let incoming = UnixListenerStream::new(listener).filter(move |stream| match stream {
        Ok(stream) => stream.peer_cred().is_ok_and(|cred| cred.uid() == uid),
        Err(_) => true,
    });
    let shutdown = Arc::new(Notify::new());
    eprintln!(
        "jj-daemon: listening on {} (pid {}), workspaces in {}",
        socket_path.display(),
        std::process::id(),
        registry_path.display()
    );
    let services = Services(Arc::new(Daemon::new(shutdown.clone(), registry_path)));
    let stop = async move {
        tokio::select! {
            () = shutdown.notified() => {},
            _ = tokio::signal::ctrl_c() => {},
        }
    };
    tonic::transport::Server::builder()
        .add_service(LifecycleServiceServer::new(services.clone()))
        .add_service(InvocationServiceServer::new(services.clone()))
        .add_service(QueryServiceServer::new(services.clone()))
        .add_service(TransactionServiceServer::new(services))
        .serve_with_incoming_shutdown(incoming, stop)
        .await?;
    std::fs::remove_file(&socket_path).ok();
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
