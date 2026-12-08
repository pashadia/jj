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

//! The `VfsObjects` service: trees, files and symlinks for jjfsd, read from
//! and written to the workspace's jj-lib `Store`.
//!
//! No call takes the workspace lock: the stores come from [`super::loaded`].

use std::sync::Arc;

use futures::AsyncReadExt as _;
use jj_lib::backend::BackendError;
use jj_lib::backend::FileId;
use jj_lib::backend::SymlinkId;
use jj_lib::backend::TreeId;
use jj_lib::backend::TreeValue;
use jj_lib::object_id::ObjectId as _;
use jj_lib::repo::Repo as _;
use jj_lib::repo_path::RepoPathBuf;
use jj_lib::store::Store;
use jjfsd_proto::v1alpha;
use jjfsd_proto::v1alpha::vfs_objects_server::VfsObjects;
use jjfsd_proto::v1alpha::vfs_objects_server::VfsObjectsServer;
use pollster::FutureExt as _;
use tokio_stream::StreamExt as _;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Request;
use tonic::Response;
use tonic::Status;
use tonic::Streaming;

use super::blocking;
use super::loaded;
use super::required_workspace;
use crate::registry;
use crate::service::Daemon;
use crate::service::Services;

/// The `VfsObjects` server, with the protocol's message size limit.
pub(crate) fn server(services: Services) -> VfsObjectsServer<Services> {
    VfsObjectsServer::new(services)
        .max_decoding_message_size(jjfsd_proto::MAX_MESSAGE_BYTES)
        .max_encoding_message_size(jjfsd_proto::MAX_MESSAGE_BYTES)
}

/// Maps a backend error to the protocol's status codes.
pub(crate) fn backend_status(err: BackendError) -> Status {
    match err {
        BackendError::ObjectNotFound { .. } => Status::not_found(err.to_string()),
        BackendError::InvalidHashLength { .. } => Status::invalid_argument(err.to_string()),
        err => Status::internal(err.to_string()),
    }
}

/// Parses a protocol `repo_path`: `/`-separated, no leading or trailing `/`,
/// no empty, `.` or `..` component.
pub(crate) fn parse_repo_path(repo_path: &str) -> Result<RepoPathBuf, Status> {
    let invalid = || Status::invalid_argument(format!("invalid repo_path {repo_path:?}"));
    if !repo_path.is_empty()
        && repo_path
            .split('/')
            .any(|component| matches!(component, "" | "." | ".."))
    {
        return Err(invalid());
    }
    RepoPathBuf::from_internal_string(repo_path).map_err(|_| invalid())
}

/// Checks that an id is not empty.
fn required_id(id: Vec<u8>, what: &str) -> Result<Vec<u8>, Status> {
    if id.is_empty() {
        Err(Status::invalid_argument(format!("{what} is required")))
    } else {
        Ok(id)
    }
}

/// The store of `workspace`.
fn store_of(
    daemon: &Daemon,
    workspace: Option<&v1alpha::WorkspaceRef>,
) -> Result<Arc<Store>, Status> {
    let workspace = required_workspace(workspace)?;
    Ok(loaded(daemon, workspace)?.repo_loader.store().clone())
}

/// The `WorkspaceInfo` of a registered workspace: its working-copy commit's
/// tree at head, flattened.
fn workspace_info(
    daemon: &Daemon,
    entry: &registry::Entry,
) -> Result<v1alpha::WorkspaceInfo, Status> {
    let workspace = v1alpha::WorkspaceRef {
        repository_id: entry.repository_id.clone(),
        workspace_name: entry.workspace_name.clone(),
    };
    let loaded = loaded(daemon, &workspace)?;
    let repo = loaded
        .repo_loader
        .load_at_head(Some(&loaded.workspace_name))
        .block_on()
        .map_err(|err| Status::internal(err.to_string()))?;
    let wc_id = repo
        .view()
        .get_wc_commit_id(&loaded.workspace_name)
        .ok_or_else(|| {
            Status::failed_precondition(format!(
                "Workspace {} has no working-copy commit",
                loaded.workspace_name.as_symbol()
            ))
        })?;
    let commit = repo.store().get_commit(wc_id).map_err(backend_status)?;
    let root = super::flatten::flatten(&commit.tree())
        .block_on()
        .map_err(backend_status)?;
    Ok(v1alpha::WorkspaceInfo {
        workspace: Some(workspace),
        root_tree_id: root.to_bytes(),
        operation_id: repo.op_id().to_bytes(),
    })
}

/// Reads the size of a file by reading it, and caches it.
fn file_size(
    daemon: &Daemon,
    store: &Store,
    path: &RepoPathBuf,
    id: &FileId,
) -> Result<u64, Status> {
    if let Some(size) = daemon.vfs.cached_size(id) {
        return Ok(size);
    }
    let size = async {
        let mut reader = store.read_file(path, id).await?;
        let mut buffer = vec![0; 64 << 10];
        let mut size = 0u64;
        loop {
            let read = reader
                .read(&mut buffer)
                .await
                .map_err(|err| BackendError::ReadFile {
                    path: path.clone(),
                    id: id.clone(),
                    source: err.into(),
                })?;
            if read == 0 {
                break Ok::<_, BackendError>(size);
            }
            size += read as u64;
        }
    }
    .block_on()
    .map_err(backend_status)?;
    daemon.vfs.cache_size(id.clone(), size);
    Ok(size)
}

#[tonic::async_trait]
impl VfsObjects for Services {
    type ReadFileStream = ReceiverStream<Result<v1alpha::ReadFileResponse, Status>>;

    async fn hello(
        &self,
        request: Request<v1alpha::HelloRequest>,
    ) -> Result<Response<v1alpha::HelloResponse>, Status> {
        let request = request.into_inner();
        let version = request
            .version
            .ok_or_else(|| Status::invalid_argument("version is required"))?;
        jjfsd_proto::check_compatible(&version)?;
        Ok(Response::new(v1alpha::HelloResponse {
            version: Some(jjfsd_proto::PROTOCOL_VERSION),
            features: vec![],
        }))
    }

    async fn list_workspaces(
        &self,
        _request: Request<v1alpha::ListWorkspacesRequest>,
    ) -> Result<Response<v1alpha::ListWorkspacesResponse>, Status> {
        let daemon = self.0.clone();
        let workspaces = blocking(move || {
            let entries = registry::load(&daemon.registry_path)
                .map_err(|err| Status::internal(err.to_string()))?;
            let mut workspaces = vec![];
            let served = registry::served(&daemon.registry_path, &entries);
            for (index, (entry, served)) in entries.iter().zip(served).enumerate() {
                if entry.kind != registry::Kind::Vfs {
                    continue;
                }
                // A workspace sharing its backing workspace mustn't be
                // served, nor hide the others. A VFS partner names the same
                // pair: report it once, from the first of the two.
                if let Err(err) = served {
                    let reported_by_partner = match &err {
                        registry::RegistryError::SharedBacking(shared) => {
                            entries[..index].iter().any(|e| {
                                e.kind == registry::Kind::Vfs
                                    && e.repository_id == shared.other_repository_id
                                    && e.workspace_name == shared.other_workspace_name
                            })
                        }
                        _ => false,
                    };
                    if !reported_by_partner {
                        eprintln!("jj-daemon: {err}");
                    }
                    continue;
                }
                match workspace_info(&daemon, entry) {
                    Ok(info) => workspaces.push(info),
                    // One broken workspace mustn't hide the others.
                    Err(status) => eprintln!(
                        "jj-daemon: cannot list workspace {} of repository {}: {}",
                        entry.workspace_name,
                        entry.repository_id,
                        status.message()
                    ),
                }
            }
            Ok(workspaces)
        })
        .await?;
        Ok(Response::new(v1alpha::ListWorkspacesResponse {
            workspaces,
        }))
    }

    async fn read_tree(
        &self,
        request: Request<v1alpha::ReadTreeRequest>,
    ) -> Result<Response<v1alpha::ReadTreeResponse>, Status> {
        let request = request.into_inner();
        let daemon = self.0.clone();
        let entries = blocking(move || {
            // Every tree is one page, so jj-daemon never hands out a token.
            // page_size is ignored, although the proto makes it a maximum:
            // paging is not implemented yet.
            if !request.page_token.is_empty() {
                return Err(Status::invalid_argument(format!(
                    "unknown page_token {:?}: jj-daemon returns every tree in one page",
                    request.page_token
                )));
            }
            let path = parse_repo_path(&request.repo_path)?;
            let tree_id = TreeId::new(required_id(request.tree_id, "tree_id")?);
            let store = store_of(&daemon, request.workspace.as_ref())?;
            let tree = store
                .get_tree(path, &tree_id)
                .block_on()
                .map_err(backend_status)?;
            // A jj tree's entries are sorted by name, in byte order.
            let entries = tree
                .entries_non_recursive()
                .filter_map(|entry| {
                    let kind = match entry.value() {
                        TreeValue::File { id, executable, .. } => {
                            v1alpha::tree_entry::Kind::File(v1alpha::FileEntry {
                                file_id: id.to_bytes(),
                                executable: *executable,
                                size: daemon.vfs.cached_size(id),
                            })
                        }
                        TreeValue::Symlink(id) => {
                            v1alpha::tree_entry::Kind::Symlink(v1alpha::SymlinkEntry {
                                symlink_id: id.to_bytes(),
                                target: None,
                            })
                        }
                        TreeValue::Tree(id) => v1alpha::tree_entry::Kind::Tree(v1alpha::TreeRef {
                            tree_id: id.to_bytes(),
                        }),
                        // Omitted in v1alpha.
                        TreeValue::GitSubmodule(_) => return None,
                    };
                    Some(v1alpha::TreeEntry {
                        name: entry.name().as_internal_str().to_owned(),
                        kind: Some(kind),
                    })
                })
                .collect();
            Ok(entries)
        })
        .await?;
        Ok(Response::new(v1alpha::ReadTreeResponse {
            entries,
            next_page_token: String::new(),
        }))
    }

    async fn stat_file(
        &self,
        request: Request<v1alpha::StatFileRequest>,
    ) -> Result<Response<v1alpha::StatFileResponse>, Status> {
        let request = request.into_inner();
        let daemon = self.0.clone();
        let size = blocking(move || {
            let path = parse_repo_path(&request.repo_path)?;
            let id = FileId::new(required_id(request.file_id, "file_id")?);
            let store = store_of(&daemon, request.workspace.as_ref())?;
            file_size(&daemon, &store, &path, &id)
        })
        .await?;
        Ok(Response::new(v1alpha::StatFileResponse { size }))
    }

    async fn read_file(
        &self,
        request: Request<v1alpha::ReadFileRequest>,
    ) -> Result<Response<Self::ReadFileStream>, Status> {
        let request = request.into_inner();
        let daemon = self.0.clone();
        let (path, id, store) = blocking(move || {
            let path = parse_repo_path(&request.repo_path)?;
            let id = FileId::new(required_id(request.file_id, "file_id")?);
            let store = store_of(&daemon, request.workspace.as_ref())?;
            Ok((path, id, store))
        })
        .await?;
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let offset = request.offset;
        let mut remaining = request.length.unwrap_or(u64::MAX);
        tokio::task::spawn_blocking(move || {
            let result = async {
                let mut reader = store.read_file(&path, &id).await.map_err(backend_status)?;
                let read_error = |err: std::io::Error| {
                    backend_status(BackendError::ReadFile {
                        path: path.clone(),
                        id: id.clone(),
                        source: err.into(),
                    })
                };
                // Skip to the offset.
                let mut skip = offset;
                let mut buffer = vec![0; jjfsd_proto::MAX_CHUNK_BYTES];
                while skip > 0 {
                    let want = usize::try_from(skip)
                        .unwrap_or(usize::MAX)
                        .min(buffer.len());
                    let read = reader.read(&mut buffer[..want]).await.map_err(read_error)?;
                    if read == 0 {
                        return Ok(());
                    }
                    skip -= read as u64;
                }
                while remaining > 0 {
                    // Fill a whole chunk, so that chunks are as large as allowed.
                    let want = usize::try_from(remaining)
                        .unwrap_or(usize::MAX)
                        .min(buffer.len());
                    let mut filled = 0;
                    while filled < want {
                        let read = reader
                            .read(&mut buffer[filled..want])
                            .await
                            .map_err(read_error)?;
                        if read == 0 {
                            break;
                        }
                        filled += read;
                    }
                    if filled == 0 {
                        break;
                    }
                    remaining -= filled as u64;
                    let chunk = v1alpha::ReadFileResponse {
                        data: buffer[..filled].to_vec(),
                    };
                    if tx.blocking_send(Ok(chunk)).is_err() {
                        // The client went away.
                        return Ok(());
                    }
                    if filled < want {
                        break;
                    }
                }
                Ok::<_, Status>(())
            }
            .block_on();
            if let Err(status) = result {
                tx.blocking_send(Err(status)).ok();
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn write_file(
        &self,
        request: Request<Streaming<v1alpha::WriteFileRequest>>,
    ) -> Result<Response<v1alpha::WriteFileResponse>, Status> {
        let mut inbound = request.into_inner();
        let Some(v1alpha::write_file_request::Msg::Header(header)) = inbound
            .next()
            .await
            .transpose()?
            .and_then(|message| message.msg)
        else {
            return Err(Status::invalid_argument(
                "the first WriteFile message must be the header",
            ));
        };
        let daemon = self.0.clone();
        let path = parse_repo_path(&header.repo_path)?;
        let workspace = header.workspace;
        let store = blocking(move || store_of(&daemon, workspace.as_ref())).await?;
        let mut content = Vec::new();
        while let Some(message) = inbound.next().await.transpose()? {
            match message.msg {
                Some(v1alpha::write_file_request::Msg::Data(data)) => content.extend(data),
                _ => {
                    return Err(Status::invalid_argument(
                        "only the first WriteFile message may be a header",
                    ));
                }
            }
        }
        let daemon = self.0.clone();
        let file_id = blocking(move || {
            let id = store
                .write_file(&path, &mut content.as_slice())
                .block_on()
                .map_err(backend_status)?;
            daemon.vfs.cache_size(id.clone(), content.len() as u64);
            Ok(id)
        })
        .await?;
        Ok(Response::new(v1alpha::WriteFileResponse {
            file_id: file_id.to_bytes(),
        }))
    }

    async fn read_symlink(
        &self,
        request: Request<v1alpha::ReadSymlinkRequest>,
    ) -> Result<Response<v1alpha::ReadSymlinkResponse>, Status> {
        let request = request.into_inner();
        let daemon = self.0.clone();
        let target = blocking(move || {
            let path = parse_repo_path(&request.repo_path)?;
            let id = SymlinkId::new(required_id(request.symlink_id, "symlink_id")?);
            let store = store_of(&daemon, request.workspace.as_ref())?;
            store
                .read_symlink(&path, &id)
                .block_on()
                .map_err(backend_status)
        })
        .await?;
        Ok(Response::new(v1alpha::ReadSymlinkResponse { target }))
    }

    async fn write_symlink(
        &self,
        request: Request<v1alpha::WriteSymlinkRequest>,
    ) -> Result<Response<v1alpha::WriteSymlinkResponse>, Status> {
        let request = request.into_inner();
        let daemon = self.0.clone();
        let id = blocking(move || {
            let path = parse_repo_path(&request.repo_path)?;
            let store = store_of(&daemon, request.workspace.as_ref())?;
            store
                .write_symlink(&path, &request.target)
                .block_on()
                .map_err(backend_status)
        })
        .await?;
        Ok(Response::new(v1alpha::WriteSymlinkResponse {
            symlink_id: id.to_bytes(),
        }))
    }
}

#[cfg(test)]
mod tests;
