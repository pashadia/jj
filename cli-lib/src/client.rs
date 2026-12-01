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

use std::fs;
use std::io;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;

use hyper_util::rt::TokioIo;
use jj_daemon_api::endpoint;
use jj_daemon_api::v1alpha;
use jj_daemon_api::v1alpha::invocation_service_client::InvocationServiceClient;
use jj_daemon_api::v1alpha::lifecycle_service_client::LifecycleServiceClient;
use jj_daemon_api::v1alpha::query_service_client::QueryServiceClient;
use jj_daemon_api::v1alpha::run_query_request;
use jj_daemon_api::v1alpha::run_query_response;
use tokio::net::UnixStream;
use tonic::transport::Channel;
use tonic::transport::Endpoint;

use crate::ClientError;
use crate::check_compatibility_response;

/// Capabilities the CLI offers jj-daemon in `CheckCompatibility`.
const CLIENT_CAPABILITIES: &[&str] = &["interaction.edit_text"];

/// A connection to jj-daemon.
#[derive(Clone, Debug)]
pub struct Client {
    channel: Channel,
    socket: PathBuf,
}

impl Client {
    /// Connects to jj-daemon at `socket`, usually a workspace's
    /// `.jj/daemon.sock` link, after checking that the socket can be trusted:
    /// its directory belongs to this user and has mode 0700, and jj-daemon
    /// runs as this user.
    ///
    /// # Errors
    ///
    /// [`ClientError::Unavailable`] if the socket doesn't exist or nothing
    /// listens on it, [`ClientError::Untrusted`] if a trust check fails.
    pub async fn connect(socket: &Path) -> Result<Self, ClientError> {
        let unavailable = |source| ClientError::Unavailable {
            socket: socket.to_owned(),
            source,
        };
        let untrusted = |source| ClientError::Untrusted {
            socket: socket.to_owned(),
            source,
        };
        // Follow the link: the socket's real directory is what must be
        // private.
        let target = fs::canonicalize(socket).map_err(unavailable)?;
        if let Some(dir) = target.parent() {
            endpoint::verify_private_dir(dir).map_err(|err| {
                if err.kind() == io::ErrorKind::NotFound {
                    unavailable(err)
                } else {
                    untrusted(err)
                }
            })?;
        }
        let stream = connect_checked(&target).await.map_err(|err| {
            if err.kind() == io::ErrorKind::PermissionDenied {
                untrusted(err)
            } else {
                unavailable(err)
            }
        })?;
        // The channel uses the checked stream first and checks again if it
        // ever reconnects.
        let first = Arc::new(Mutex::new(Some(stream)));
        let channel = Endpoint::from_static("http://jj-daemon.invalid")
            .connect_with_connector(tower::service_fn(move |_| {
                let first = first.lock().unwrap().take();
                let target = target.clone();
                async move {
                    let stream = match first {
                        Some(stream) => stream,
                        None => connect_checked(&target).await?,
                    };
                    Ok::<_, io::Error>(TokioIo::new(stream))
                }
            }))
            .await
            .map_err(|err| unavailable(io::Error::other(err)))?;
        Ok(Self {
            channel,
            socket: socket.to_owned(),
        })
    }

    /// The socket this client was connected through.
    pub fn socket(&self) -> &Path {
        &self.socket
    }

    /// `CheckCompatibility`, the first call of every jj process.
    ///
    /// # Errors
    ///
    /// [`ClientError::IncompatibleProtocol`] if jj-daemon speaks a different
    /// major protocol version, or jj-daemon's error.
    pub async fn check_compatibility(
        &self,
    ) -> Result<v1alpha::CheckCompatibilityResponse, ClientError> {
        let request = v1alpha::CheckCompatibilityRequest {
            protocol_versions: vec![jj_daemon_api::PROTOCOL_VERSION.to_owned()],
            client_build: concat!("jj ", env!("CARGO_PKG_VERSION")).to_owned(),
            action_catalog_version: jj_daemon_api::ACTION_CATALOG_VERSION,
            client_capabilities: CLIENT_CAPABILITIES.iter().map(|&c| c.to_owned()).collect(),
        };
        let response = LifecycleServiceClient::new(self.channel.clone())
            .check_compatibility(request)
            .await?
            .into_inner();
        check_compatibility_response(&response)?;
        Ok(response)
    }

    /// `ResolveInvocation`: checks the workspace and expands aliases.
    ///
    /// # Errors
    ///
    /// jj-daemon's error.
    pub async fn resolve_invocation(
        &self,
        request: v1alpha::ResolveInvocationRequest,
    ) -> Result<v1alpha::Invocation, ClientError> {
        Ok(InvocationServiceClient::new(self.channel.clone())
            .resolve_invocation(request)
            .await?
            .into_inner())
    }

    /// `RunQuery`: runs a read-only query and passes each response payload
    /// (rendered output, diagnostics) to `on_payload` as it arrives.
    ///
    /// # Errors
    ///
    /// jj-daemon's error, or the first error `on_payload` returns.
    pub async fn run_query(
        &self,
        query: v1alpha::Query,
        mut on_payload: impl FnMut(run_query_response::Payload) -> Result<(), ClientError>,
    ) -> Result<(), ClientError> {
        let request = v1alpha::RunQueryRequest {
            message: Some(run_query_request::Message::Query(query)),
        };
        let mut responses = QueryServiceClient::new(self.channel.clone())
            .run_query(tonic::codegen::tokio_stream::once(request))
            .await?
            .into_inner();
        while let Some(response) = responses.message().await? {
            let payload = response
                .payload
                .ok_or_else(|| ClientError::Protocol("empty RunQuery response".to_owned()))?;
            on_payload(payload)?;
        }
        Ok(())
    }
}

/// Connects to `socket` and checks that the peer runs as this user.
async fn connect_checked(socket: &Path) -> io::Result<UnixStream> {
    let stream = UnixStream::connect(socket).await?;
    let peer_uid = stream.peer_cred()?.uid();
    if peer_uid != endpoint::euid() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("jj-daemon runs as another user (UID {peer_uid})"),
        ));
    }
    Ok(stream)
}
