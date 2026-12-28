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
use std::sync::OnceLock;
use std::time::Duration;

use hyper_util::rt::TokioIo;
use jj_daemon_api::endpoint;
use jj_daemon_api::v1alpha;
use jj_daemon_api::v1alpha::execute_transaction_request;
use jj_daemon_api::v1alpha::execute_transaction_response;
use jj_daemon_api::v1alpha::invocation_service_client::InvocationServiceClient;
use jj_daemon_api::v1alpha::lifecycle_service_client::LifecycleServiceClient;
use jj_daemon_api::v1alpha::query_service_client::QueryServiceClient;
use jj_daemon_api::v1alpha::run_query_request;
use jj_daemon_api::v1alpha::run_query_response;
use jj_daemon_api::v1alpha::transaction_service_client::TransactionServiceClient;
use jj_daemon_api::v1alpha::workspace_service_client::WorkspaceServiceClient;
use tonic::metadata::MetadataMap;
use tonic::service::Interceptor;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::Channel;
use tonic::transport::Endpoint;

use crate::ClientError;
use crate::check_compatibility_response;

/// Capabilities the CLI offers jj-daemon in `CheckCompatibility`.
const CLIENT_CAPABILITIES: &[&str] = &[jj_daemon_api::capability::EDIT_TEXT];

/// How long jj waits for jj-daemon to answer a request that it answers at
/// once (connecting, `CheckCompatibility`, `ResolveInvocation`,
/// `GetTransaction`). Without a limit, a hung jj-daemon would hang jj.
/// Streams (queries, transactions) have none: a transaction may wait for
/// the user's editor.
pub const ANSWER_TIMEOUT: Duration = Duration::from_secs(10);

/// How long jj waits for `FetchWorkspace`: longer than jj-daemon may take.
/// jj-daemon waits up to 30 s for a command in the workspace to finish, up
/// to five minutes for jjfsd's snapshot, then up to two minutes for jjfsd
/// to check the latest head out; a minute more covers the rest. jj-daemon's
/// tests check this against its limits.
pub const FETCH_TIMEOUT: Duration = Duration::from_secs(30 + 5 * 60 + 2 * 60 + 60);

/// The hook [`set_request_hook`] installed.
static REQUEST_HOOK: OnceLock<fn(&mut MetadataMap)> = OnceLock::new();

/// Has `hook` add to the metadata of every request this process sends
/// jj-daemon from now on, such as the caller's trace context. Only the first
/// call installs a hook; it returns whether this one did.
pub fn set_request_hook(hook: fn(&mut MetadataMap)) -> bool {
    REQUEST_HOOK.set(hook).is_ok()
}

/// Applies the [`set_request_hook`] hook, if any, to each request.
#[derive(Clone, Copy, Debug, Default)]
struct RequestHook;

impl Interceptor for RequestHook {
    fn call(
        &mut self,
        mut request: tonic::Request<()>,
    ) -> Result<tonic::Request<()>, tonic::Status> {
        if let Some(hook) = REQUEST_HOOK.get() {
            hook(request.metadata_mut());
        }
        Ok(request)
    }
}

/// Waits for the answer to a unary call, at most [`ANSWER_TIMEOUT`].
async fn answer<T>(
    call: impl Future<Output = Result<tonic::Response<T>, tonic::Status>>,
) -> Result<T, ClientError> {
    answer_within(ANSWER_TIMEOUT, call).await
}

/// Waits for the answer to a unary call, at most `timeout`.
async fn answer_within<T>(
    timeout: Duration,
    call: impl Future<Output = Result<tonic::Response<T>, tonic::Status>>,
) -> Result<T, ClientError> {
    match tokio::time::timeout(timeout, call).await {
        Ok(response) => Ok(response?.into_inner()),
        Err(_) => Err(ClientError::NoAnswer(timeout)),
    }
}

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
        let stream = endpoint::connect_checked(&target).await.map_err(|err| {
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
            .connect_timeout(ANSWER_TIMEOUT)
            // An error of a call that isn't a stream comes in the trailers
            // (`grpc-status-details-bin`), whose size hyper limits to 16 KiB:
            // jj-daemon's error can be larger, as stock jj's can.
            .http2_max_header_list_size(u32::MAX)
            .connect_with_connector(tower::service_fn(move |_| {
                let first = first.lock().unwrap().take();
                let target = target.clone();
                async move {
                    let stream = match first {
                        Some(stream) => stream,
                        None => endpoint::connect_checked(&target).await?,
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

    /// The channel, with the [`set_request_hook`] hook on each request.
    fn hooked(&self) -> InterceptedService<Channel, RequestHook> {
        InterceptedService::new(self.channel.clone(), RequestHook)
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
        let response = self.compatibility().await?;
        check_compatibility_response(&response)?;
        Ok(response)
    }

    /// `CheckCompatibility` without the check: jj-daemon's answer, also when
    /// it speaks another major protocol version, e.g. for `jj version`.
    ///
    /// # Errors
    ///
    /// jj-daemon's error.
    pub async fn compatibility(&self) -> Result<v1alpha::CheckCompatibilityResponse, ClientError> {
        let request = v1alpha::CheckCompatibilityRequest {
            protocol_versions: vec![jj_daemon_api::PROTOCOL_VERSION.to_owned()],
            client_build: concat!("jj ", env!("CARGO_PKG_VERSION")).to_owned(),
            action_catalog_version: jj_daemon_api::ACTION_CATALOG_VERSION,
            client_capabilities: CLIENT_CAPABILITIES.iter().map(|&c| c.to_owned()).collect(),
        };
        let response = answer(
            LifecycleServiceClient::new(self.hooked())
                .max_decoding_message_size(jj_daemon_api::MAX_MESSAGE_SIZE)
                .check_compatibility(request),
        )
        .await?;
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
        answer(
            InvocationServiceClient::new(self.hooked())
                .max_decoding_message_size(jj_daemon_api::MAX_MESSAGE_SIZE)
                .resolve_invocation(request),
        )
        .await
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
        let mut responses = QueryServiceClient::new(self.hooked())
            .max_decoding_message_size(jj_daemon_api::MAX_MESSAGE_SIZE)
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

impl Client {
    /// `ExecuteTransaction`: runs one mutating command. jj-daemon may ask for
    /// interactions (e.g. an editor) on the way; `on_interaction` answers
    /// each one.
    ///
    /// jj-daemon runs a transaction at most once per `transaction_id`. If
    /// this fails after it was called, jj-daemon may have run the
    /// transaction: call it again with the same spec, under a valid
    /// invocation, to get the recorded result, or to run it if it never
    /// arrived.
    ///
    /// # Errors
    ///
    /// jj-daemon's error, the first error `on_interaction` returns, or
    /// [`ClientError::ConnectionLost`] if the stream ends without a result.
    pub async fn execute_transaction(
        &self,
        spec: v1alpha::TransactionSpec,
        mut on_interaction: impl FnMut(
            &v1alpha::InteractionRequest,
        )
            -> Result<v1alpha::interaction_result::Result, ClientError>,
    ) -> Result<v1alpha::TransactionResult, ClientError> {
        let (sender, receiver) = tokio::sync::mpsc::channel(4);
        let send = |message| {
            let sender = sender.clone();
            async move {
                sender
                    .send(v1alpha::ExecuteTransactionRequest {
                        message: Some(message),
                    })
                    .await
                    .map_err(|_| ClientError::ConnectionLost("request stream closed".to_owned()))
            }
        };
        send(execute_transaction_request::Message::Begin(spec)).await?;
        let mut responses = TransactionServiceClient::new(self.hooked())
            .max_decoding_message_size(jj_daemon_api::MAX_MESSAGE_SIZE)
            .execute_transaction(ReceiverStream(receiver))
            .await?
            .into_inner();
        while let Some(response) = responses.message().await? {
            match response.message {
                Some(execute_transaction_response::Message::Result(result)) => return Ok(result),
                Some(execute_transaction_response::Message::Interaction(request)) => {
                    let answer = on_interaction(&request)?;
                    send(execute_transaction_request::Message::InteractionResult(
                        v1alpha::InteractionResult {
                            interaction_id: request.interaction_id,
                            result: Some(answer),
                        },
                    ))
                    .await?;
                }
                _ => {}
            }
        }
        Err(ClientError::ConnectionLost(
            "the transaction stream ended without a result".to_owned(),
        ))
    }
}

impl Client {
    /// `GetTransaction`: what became of transaction `transaction_id` in
    /// `workspace`, e.g. after the connection dropped while it ran.
    ///
    /// # Errors
    ///
    /// jj-daemon's error. Reason
    /// [`TRANSACTION_NOT_FOUND`](jj_daemon_api::reason::TRANSACTION_NOT_FOUND)
    /// means jj-daemon never got the transaction, so it wasn't applied.
    pub async fn get_transaction(
        &self,
        transaction_id: &str,
        workspace: &v1alpha::WorkspaceRef,
    ) -> Result<v1alpha::Transaction, ClientError> {
        let request = v1alpha::GetTransactionRequest {
            name: format!("transactions/{transaction_id}"),
            workspace: Some(workspace.clone()),
        };
        answer(
            TransactionServiceClient::new(self.hooked())
                .max_decoding_message_size(jj_daemon_api::MAX_MESSAGE_SIZE)
                .get_transaction(request),
        )
        .await
    }
}

impl Client {
    /// `FetchWorkspace`: brings `workspace`'s working copy to the
    /// workspace's latest head, which another machine may have moved. It
    /// writes no operation of its own (only the merge of several operation
    /// heads, as any command does), so sending it again is safe.
    ///
    /// # Errors
    ///
    /// jj-daemon's error, or [`ClientError::NoAnswer`] after
    /// [`FETCH_TIMEOUT`].
    pub async fn fetch_workspace(
        &self,
        workspace: &v1alpha::WorkspaceRef,
        environment: std::collections::HashMap<String, String>,
    ) -> Result<v1alpha::FetchWorkspaceResponse, ClientError> {
        let request = v1alpha::FetchWorkspaceRequest {
            workspace: Some(workspace.clone()),
            environment,
        };
        answer_within(
            FETCH_TIMEOUT,
            WorkspaceServiceClient::new(self.hooked())
                .max_decoding_message_size(jj_daemon_api::MAX_MESSAGE_SIZE)
                .fetch_workspace(request),
        )
        .await
    }
}

/// A `Stream` over a tokio mpsc receiver.
struct ReceiverStream<T>(tokio::sync::mpsc::Receiver<T>);

impl<T> tonic::codegen::tokio_stream::Stream for ReceiverStream<T> {
    type Item = T;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<T>> {
        self.0.poll_recv(cx)
    }
}
