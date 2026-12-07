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

//! A client for jj-server's `WorkspaceService.GetWorkspace`.
//!
//! The messages are written by hand with prost's derive, carrying only the
//! fields the harness reads, with the field numbers of jj-server's
//! `common/proto/workspace.proto` (package `jj_server.workspace`); prost
//! skips the others. This avoids a protoc step and a copy of jj-server's
//! protos in this repository.

use std::time::Duration;

use tonic::codegen::http::uri::PathAndQuery;

const GET_WORKSPACE: &str = "/jj_server.workspace.WorkspaceService/GetWorkspace";
const TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, PartialEq, prost::Message)]
pub struct GetWorkspaceRequest {
    #[prost(string, tag = "1")]
    pub repo_id: String,
    #[prost(string, tag = "3")]
    pub workspace_name: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct GetWorkspaceResponse {
    #[prost(message, optional, tag = "1")]
    pub workspace: Option<WorkspaceState>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct WorkspaceState {
    #[prost(string, tag = "1")]
    pub repo_id: String,
    #[prost(string, tag = "3")]
    pub workspace_name: String,
    #[prost(bytes = "vec", tag = "4")]
    pub commit_id: Vec<u8>,
    #[prost(bytes = "vec", tag = "5")]
    pub operation_id: Vec<u8>,
    #[prost(bytes = "vec", repeated, tag = "8")]
    pub tree_ids: Vec<Vec<u8>>,
}

pub use crate::fixture::hex;

/// `GetWorkspace(repo_id, workspace_name)` against the server at `url`
/// (`http://host:port`). `Ok(None)`: the repository exists, the workspace
/// does not.
pub fn get_workspace(
    url: &str,
    repo_id: &str,
    workspace_name: &str,
) -> Result<Option<WorkspaceState>, String> {
    get_workspace_within(url, repo_id, workspace_name, TIMEOUT)
}

/// [`get_workspace`] with at most `timeout`, connecting included, instead
/// of 10 s.
pub fn get_workspace_within(
    url: &str,
    repo_id: &str,
    workspace_name: &str,
    timeout: Duration,
) -> Result<Option<WorkspaceState>, String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|err| err.to_string())?;
    let request = GetWorkspaceRequest {
        repo_id: repo_id.to_owned(),
        workspace_name: workspace_name.to_owned(),
    };
    runtime.block_on(async {
        tokio::time::timeout(timeout, async {
            let channel = tonic::transport::Endpoint::from_shared(url.to_owned())
                .map_err(|err| format!("bad server URL {url}: {err}"))?
                .connect()
                .await
                .map_err(|err| format!("cannot connect to {url}: {err}"))?;
            let mut client = tonic::client::Grpc::new(channel);
            client
                .ready()
                .await
                .map_err(|err| format!("{url} is not ready: {err}"))?;
            let codec =
                tonic_prost::ProstCodec::<GetWorkspaceRequest, GetWorkspaceResponse>::default();
            let response = client
                .unary(
                    tonic::Request::new(request),
                    PathAndQuery::from_static(GET_WORKSPACE),
                    codec,
                )
                .await
                .map_err(|status| format!("GetWorkspace: {status}"))?;
            Ok(response.into_inner().workspace)
        })
        .await
        .map_err(|_| format!("GetWorkspace: no answer from {url} within {timeout:?}"))?
    })
}
