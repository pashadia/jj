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

//! Smoke tests of the client against a fake jj-daemon that serves canned
//! answers and records the calls it gets.

#![cfg(unix)]

use std::fs;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;

use jj_cli_lib::Client;
use jj_cli_lib::ClientError;
use jj_daemon_api::endpoint;
use jj_daemon_api::v1alpha;
use jj_daemon_api::v1alpha::invocation_service_server::InvocationService;
use jj_daemon_api::v1alpha::invocation_service_server::InvocationServiceServer;
use jj_daemon_api::v1alpha::lifecycle_service_server::LifecycleService;
use jj_daemon_api::v1alpha::lifecycle_service_server::LifecycleServiceServer;
use jj_daemon_api::v1alpha::query_service_server::QueryService;
use jj_daemon_api::v1alpha::query_service_server::QueryServiceServer;
use jj_daemon_api::v1alpha::run_query_request;
use jj_daemon_api::v1alpha::run_query_response;
use tokio::net::UnixListener;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::Request;
use tonic::Response;
use tonic::Status;
use tonic::Streaming;

const INVOCATION: &str = "invocations/1";
const STATUS_OUTPUT: &str = "The working copy has no changes.\n";

fn workspace_ref() -> v1alpha::WorkspaceRef {
    v1alpha::WorkspaceRef {
        repository_id: "repo-1".to_owned(),
        workspace_name: "default".to_owned(),
    }
}

/// A fake jj-daemon that speaks `protocol_version` and records each call.
#[derive(Clone)]
struct FakeDaemon {
    protocol_version: String,
    calls: Arc<Mutex<Vec<String>>>,
}

impl FakeDaemon {
    fn record(&self, call: String) {
        self.calls.lock().unwrap().push(call);
    }
}

#[tonic::async_trait]
impl LifecycleService for FakeDaemon {
    async fn check_compatibility(
        &self,
        request: Request<v1alpha::CheckCompatibilityRequest>,
    ) -> Result<Response<v1alpha::CheckCompatibilityResponse>, Status> {
        let request = request.into_inner();
        self.record(format!(
            "CheckCompatibility {:?}",
            request.protocol_versions
        ));
        Ok(Response::new(v1alpha::CheckCompatibilityResponse {
            protocol_version: self.protocol_version.clone(),
            jj_version: "0.47.1".to_owned(),
            action_catalog_version: jj_daemon_api::ACTION_CATALOG_VERSION,
            daemon_capabilities: vec![],
            daemon_instance: "fake".to_owned(),
        }))
    }

    async fn get_daemon_status(
        &self,
        _request: Request<v1alpha::GetDaemonStatusRequest>,
    ) -> Result<Response<v1alpha::DaemonStatus>, Status> {
        Err(Status::unimplemented("not used by the CLI"))
    }

    async fn drain_daemon(
        &self,
        _request: Request<v1alpha::DrainDaemonRequest>,
    ) -> Result<Response<v1alpha::DrainDaemonResponse>, Status> {
        Err(Status::unimplemented("not used by the CLI"))
    }
}

#[tonic::async_trait]
impl InvocationService for FakeDaemon {
    async fn resolve_invocation(
        &self,
        request: Request<v1alpha::ResolveInvocationRequest>,
    ) -> Result<Response<v1alpha::Invocation>, Status> {
        let request = request.into_inner();
        let workspace = request.workspace.unwrap_or_default();
        self.record(format!(
            "ResolveInvocation {}/{} {:?}",
            workspace.repository_id, workspace.workspace_name, request.args
        ));
        Ok(Response::new(v1alpha::Invocation {
            name: INVOCATION.to_owned(),
            workspace: workspace.workspace_name,
            expanded_args: request.args,
            ..Default::default()
        }))
    }
}

#[tonic::async_trait]
impl QueryService for FakeDaemon {
    type RunQueryStream =
        tokio_stream::Iter<std::vec::IntoIter<Result<v1alpha::RunQueryResponse, Status>>>;

    async fn run_query(
        &self,
        request: Request<Streaming<v1alpha::RunQueryRequest>>,
    ) -> Result<Response<Self::RunQueryStream>, Status> {
        let mut requests = request.into_inner();
        let Some(run_query_request::Message::Query(query)) =
            requests.message().await?.and_then(|r| r.message)
        else {
            return Err(Status::invalid_argument(
                "the first message must be a query",
            ));
        };
        let workspace = query.workspace.unwrap_or_default();
        let kind = match query.kind {
            Some(v1alpha::query::Kind::Status(_)) => "status",
            _ => return Err(Status::unimplemented("not supported by this fake")),
        };
        self.record(format!(
            "RunQuery {kind} {} {}/{}",
            query.invocation, workspace.repository_id, workspace.workspace_name
        ));
        let payloads = [
            run_query_response::Payload::Diagnostic(v1alpha::Diagnostic {
                reason: "SNAPSHOT".to_owned(),
                message: "Snapshotted the working copy".to_owned(),
                hints: vec![],
            }),
            run_query_response::Payload::Rendered(STATUS_OUTPUT.into()),
        ];
        let responses = payloads
            .into_iter()
            .map(|payload| {
                Ok(v1alpha::RunQueryResponse {
                    payload: Some(payload),
                })
            })
            .collect::<Vec<_>>();
        Ok(Response::new(tokio_stream::iter(responses)))
    }
}

/// Serves `daemon` on a socket in a private directory under `dir`, and
/// returns a `daemon.sock` link to it, like a workspace's.
fn serve(dir: &Path, daemon: FakeDaemon) -> PathBuf {
    let socket = dir.join("run/jj-daemon/daemon.sock");
    endpoint::prepare(&socket).unwrap();
    let listener = UnixListener::bind(&socket).unwrap();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(LifecycleServiceServer::new(daemon.clone()))
            .add_service(InvocationServiceServer::new(daemon.clone()))
            .add_service(QueryServiceServer::new(daemon))
            .serve_with_incoming(UnixListenerStream::new(listener)),
    );
    let link = dir.join("daemon.sock");
    std::os::unix::fs::symlink(&socket, &link).unwrap();
    link
}

fn fake_daemon(protocol_version: &str) -> FakeDaemon {
    FakeDaemon {
        protocol_version: protocol_version.to_owned(),
        calls: Arc::default(),
    }
}

#[tokio::test]
async fn test_status_call_sequence() {
    let temp_dir = tempfile::tempdir().unwrap();
    let daemon = fake_daemon("v1alpha");
    let link = serve(temp_dir.path(), daemon.clone());

    let client = Client::connect(&link).await.unwrap();
    let compatibility = client.check_compatibility().await.unwrap();
    assert_eq!(compatibility.jj_version, "0.47.1");
    let invocation = client
        .resolve_invocation(v1alpha::ResolveInvocationRequest {
            args: vec!["status".to_owned()],
            workspace: Some(workspace_ref()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(invocation.name, INVOCATION);
    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    client
        .run_query(
            v1alpha::Query {
                invocation: invocation.name,
                kind: Some(v1alpha::query::Kind::Status(v1alpha::StatusQuery::default())),
                workspace: Some(workspace_ref()),
                ..Default::default()
            },
            |payload| {
                match payload {
                    run_query_response::Payload::Rendered(bytes) => stdout.extend(bytes),
                    run_query_response::Payload::Diagnostic(diagnostic) => {
                        stderr.push(diagnostic.message);
                    }
                    _ => {}
                }
                Ok(())
            },
        )
        .await
        .unwrap();

    assert_eq!(stdout, STATUS_OUTPUT.as_bytes());
    assert_eq!(stderr, ["Snapshotted the working copy"]);
    assert_eq!(
        *daemon.calls.lock().unwrap(),
        [
            r#"CheckCompatibility ["v1alpha"]"#,
            r#"ResolveInvocation repo-1/default ["status"]"#,
            "RunQuery status invocations/1 repo-1/default",
        ]
    );
}

#[tokio::test]
async fn test_same_major_version_is_compatible() {
    let temp_dir = tempfile::tempdir().unwrap();
    let link = serve(temp_dir.path(), fake_daemon("v1beta"));
    let client = Client::connect(&link).await.unwrap();
    client.check_compatibility().await.unwrap();
}

#[tokio::test]
async fn test_different_major_version_refuses() {
    let temp_dir = tempfile::tempdir().unwrap();
    let link = serve(temp_dir.path(), fake_daemon("v2"));
    let client = Client::connect(&link).await.unwrap();
    let err = client.check_compatibility().await.unwrap_err();
    assert!(
        matches!(err, ClientError::IncompatibleProtocol { .. }),
        "{err:?}"
    );
    assert_eq!(
        err.to_string(),
        format!(
            "jj {} speaks protocol v1alpha, but jj-daemon 0.47.1 speaks protocol v2",
            env!("CARGO_PKG_VERSION")
        )
    );
    assert_eq!(err.daemon_is_older(), Some(false));
}

#[tokio::test]
async fn test_nothing_listens() {
    let temp_dir = tempfile::tempdir().unwrap();
    let socket = temp_dir.path().join("run/jj-daemon/daemon.sock");
    endpoint::prepare(&socket).unwrap();
    // A stale socket file that nobody listens on.
    drop(std::os::unix::net::UnixListener::bind(&socket).unwrap());
    let err = Client::connect(&socket).await.unwrap_err();
    assert!(matches!(err, ClientError::Unavailable { .. }), "{err:?}");
}

#[tokio::test]
async fn test_dangling_link() {
    let temp_dir = tempfile::tempdir().unwrap();
    let link = temp_dir.path().join("daemon.sock");
    std::os::unix::fs::symlink(temp_dir.path().join("missing/daemon.sock"), &link).unwrap();
    let err = Client::connect(&link).await.unwrap_err();
    assert!(matches!(err, ClientError::Unavailable { .. }), "{err:?}");
}

#[tokio::test]
async fn test_refuses_socket_in_open_directory() {
    let temp_dir = tempfile::tempdir().unwrap();
    let link = serve(temp_dir.path(), fake_daemon("v1alpha"));
    let dir = temp_dir.path().join("run/jj-daemon");
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
    let err = Client::connect(&link).await.unwrap_err();
    assert!(matches!(err, ClientError::Untrusted { .. }), "{err:?}");
}

#[tokio::test(start_paused = true)]
async fn test_hung_daemon_does_not_hang_the_client() {
    // Something accepts connections on the socket and never answers, like a
    // stopped jj-daemon.
    let temp_dir = tempfile::tempdir().unwrap();
    let socket = temp_dir.path().join("run/jj-daemon/daemon.sock");
    endpoint::prepare(&socket).unwrap();
    let listener = UnixListener::bind(&socket).unwrap();
    tokio::spawn(async move {
        let mut accepted = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            accepted.push(stream);
        }
    });
    let link = temp_dir.path().join("daemon.sock");
    std::os::unix::fs::symlink(&socket, &link).unwrap();

    let start = tokio::time::Instant::now();
    let err = match Client::connect(&link).await {
        Ok(client) => client.check_compatibility().await.unwrap_err(),
        Err(err) => err,
    };
    assert!(err.is_retryable(), "{err:?}");
    assert!(start.elapsed() >= jj_cli_lib::ANSWER_TIMEOUT, "{err:?}");
    assert_eq!(err.to_string(), "jj-daemon didn't answer within 10 seconds");
}
