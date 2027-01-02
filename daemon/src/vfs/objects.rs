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

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use futures::AsyncReadExt as _;
use futures::TryStreamExt as _;
use jj_lib::backend::BackendError;
use jj_lib::backend::FileId;
use jj_lib::backend::SymlinkId;
use jj_lib::backend::TreeId;
use jj_lib::backend::TreeValue;
use jj_lib::git_backend::GitBackend;
use jj_lib::object_id::ObjectId;
use jj_lib::repo::Repo as _;
use jj_lib::repo_path::RepoPath;
use jj_lib::repo_path::RepoPathBuf;
use jj_lib::store::Store;
use jj_lib::tree::Tree;
use jj_server_lib::backend::JjServerBackend;
use jjfsd_proto::v1alpha;
use jjfsd_proto::v1alpha::vfs_objects_server::VfsObjects;
use jjfsd_proto::v1alpha::vfs_objects_server::VfsObjectsServer;
use pollster::FutureExt as _;
use tokio::io::AsyncWriteExt as _;
use tokio_stream::StreamExt as _;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Request;
use tonic::Response;
use tonic::Status;
use tonic::Streaming;
use tracing::Instrument as _;

use super::blocking;
use super::content_cache;
use super::content_cache::ContentCache;
use super::content_cache::Download;
use super::loaded;
use super::required_workspace;
use crate::registry;
use crate::service::Daemon;
use crate::service::Services;
use crate::stats::BackendOp;
use crate::stats::DemandRead;
use crate::stats::TreeAnswer;
use crate::stats::VfsRequest;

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
pub(super) fn required_id(id: Vec<u8>, what: &str) -> Result<Vec<u8>, Status> {
    if id.is_empty() {
        Err(Status::invalid_argument(format!("{what} is required")))
    } else {
        Ok(id)
    }
}

/// The store of `workspace`.
pub(super) fn store_of(
    daemon: &Daemon,
    workspace: Option<&v1alpha::WorkspaceRef>,
) -> Result<Arc<Store>, Status> {
    let workspace = required_workspace(workspace)?;
    Ok(loaded(daemon, workspace)?.repo_loader.store().clone())
}

/// The `WorkspaceInfo` of a registered workspace: its working-copy commit's
/// tree at head, flattened.
///
/// With `heads_by`, it starts no load after that time (`DEADLINE_EXCEEDED`),
/// and in jj-server its reads of the operation heads end by then
/// (`SERVER_UNAVAILABLE`, see `server::heads_read_by`). The rest of the load
/// (a merge of divergent heads, the view read, index build, commit read and
/// flatten) keeps its own bounds (see `engine::load_at_head`), so a slow
/// merge isn't cut off.
fn workspace_info(
    daemon: &Daemon,
    entry: &registry::Entry,
    heads_by: Option<Instant>,
) -> Result<v1alpha::WorkspaceInfo, Status> {
    if heads_by.is_some_and(|by| Instant::now() >= by) {
        return Err(Status::deadline_exceeded("not started before the deadline"));
    }
    let workspace = v1alpha::WorkspaceRef {
        repository_id: entry.repository_id.clone(),
        workspace_name: entry.workspace_name.clone(),
    };
    let loaded = loaded(daemon, &workspace)?;
    let repo_loader = match heads_by {
        Some(by) => crate::server::heads_read_by(&loaded.repo_loader, by),
        None => loaded.repo_loader.clone(),
    };
    // Loading at head merges operation heads that diverged, and a commit that
    // the merge rebases is signed: with the client's environment, as in a
    // command.
    let repo = daemon
        .vfs
        .with_environment(|| {
            crate::engine::load_at_head(
                &repo_loader,
                &loaded.workspace_name,
                crate::server::SERVER_CALL_TIMEOUT,
            )
        })
        .map_err(Status::from)?;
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

/// File sizes, without reading the files where the backend allows it.
///
/// On the Git backend a size comes from the object's header (a pack index
/// entry, or the first bytes of a loose object), never from its content.
/// Other backends store no sizes: there a size is read once and cached.
struct Sizes<'a> {
    daemon: &'a Daemon,
    store: &'a Store,
    /// The Git repository, if the store is on the Git backend.
    git_repo: Option<gix::Repository>,
}

impl<'a> Sizes<'a> {
    fn new(daemon: &'a Daemon, store: &'a Store) -> Self {
        let git_repo = store
            .backend_impl::<GitBackend>()
            .map(|backend| backend.git_repo());
        Self {
            daemon,
            store,
            git_repo,
        }
    }

    /// The size of `id`, if it is known without reading the file.
    fn known(&self, id: &FileId) -> Result<Option<u64>, BackendError> {
        if let Some(size) = self.daemon.vfs.cached_size(id) {
            return Ok(Some(size));
        }
        self.git_blob_size(id)
    }

    /// The size of the blob `id` from its header, on the Git backend.
    fn git_blob_size(&self, id: &impl ObjectId) -> Result<Option<u64>, BackendError> {
        let Some(repo) = &self.git_repo else {
            return Ok(None);
        };
        git_object_size(repo, id, gix::object::Kind::Blob).map(Some)
    }

    /// The target of the symlink `id`, if it is at most
    /// [`MAX_INLINE_TARGET_BYTES`] long. On the Git backend, a longer one is
    /// never read.
    fn short_target(
        &self,
        path: &RepoPath,
        id: &SymlinkId,
    ) -> Result<Option<String>, BackendError> {
        if self
            .git_blob_size(id)?
            .is_some_and(|size| size > MAX_INLINE_TARGET_BYTES as u64)
        {
            return Ok(None);
        }
        let target = read_symlink(self.daemon, self.store, path, id)?;
        Ok((target.len() <= MAX_INLINE_TARGET_BYTES).then_some(target))
    }

    /// The size of `id`, read from the file if it isn't known otherwise.
    fn get(&self, path: &RepoPathBuf, id: &FileId) -> Result<u64, BackendError> {
        if let Some(size) = self.known(id)? {
            return Ok(size);
        }
        let size = async {
            let mut reader = self.store.read_file(path, id).await?;
            // The size comes from the content: a fetch.
            let fetched = self.daemon.stats.fetch(path.as_internal_file_string());
            let mut buffer = vec![0; 64 << 10];
            let mut size = 0u64;
            loop {
                let read =
                    reader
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
                fetched.add_bytes(read as u64);
                size += read as u64;
            }
        }
        .block_on()?;
        self.daemon.vfs.cache_size(id.clone(), size);
        Ok(size)
    }
}

/// Reads the target of the symlink `id` from `store`, counting a call to
/// jj-server if the store is there. Blocks.
fn read_symlink(
    daemon: &Daemon,
    store: &Store,
    path: &RepoPath,
    id: &SymlinkId,
) -> Result<String, BackendError> {
    let is_server = store.backend_impl::<JjServerBackend>().is_some();
    if is_server {
        daemon.stats.backend_op(BackendOp::Symlink);
    }
    let target = store.read_symlink(path, id).block_on();
    if is_server && target.is_err() {
        daemon.stats.backend_op_failed(BackendOp::Symlink);
    }
    target
}

/// How long `ReadTree` looks sizes and symlink targets up, per tree. On a
/// cold disk, a large directory of loose objects could otherwise outlast
/// jjfsd's deadline for the whole call.
const READ_TREE_LOOKUP_BUDGET: Duration = Duration::from_millis(1500);

/// How many workspaces `ListWorkspaces` loads at once, across calls.
const LIST_WORKSPACES_CONCURRENCY: usize = 16;

/// The slots of [`LIST_WORKSPACES_CONCURRENCY`].
pub(crate) struct LoadSlots(Arc<tokio::sync::Semaphore>);

impl Default for LoadSlots {
    fn default() -> Self {
        Self(Arc::new(tokio::sync::Semaphore::new(
            LIST_WORKSPACES_CONCURRENCY,
        )))
    }
}

/// How long `ListWorkspaces` waits for every workspace to load. A workspace
/// not loaded by then is left out: jjfsd gives up on the whole call after
/// 10 s.
pub(super) const LIST_WORKSPACES_TIMEOUT: Duration = Duration::from_secs(8);

/// How long the other workspaces of a repository wait for its first one to
/// load, counted from the start of that load, before they load anyway.
const FIRST_LOAD_HEAD_START: Duration = Duration::from_secs(1);

/// The longest symlink target `ReadTree` inlines.
const MAX_INLINE_TARGET_BYTES: usize = 4096;

/// The size of the object `id` of `kind` in `repo`, from the object's
/// header (a pack index entry, or the first bytes of a loose object), never
/// from its content.
pub(super) fn git_object_size(
    repo: &gix::Repository,
    id: &impl ObjectId,
    kind: gix::object::Kind,
) -> Result<u64, BackendError> {
    let oid = match gix::ObjectId::try_from(id.as_bytes()) {
        Ok(oid) if oid.kind() == repo.object_hash() => oid,
        _ => {
            return Err(BackendError::InvalidHashLength {
                expected: repo.object_hash().len_in_bytes(),
                actual: id.as_bytes().len(),
                object_type: id.object_type(),
                hash: id.hex(),
            });
        }
    };
    let read_error = |source: Box<dyn std::error::Error + Send + Sync>| BackendError::ReadObject {
        object_type: id.object_type(),
        hash: id.hex(),
        source,
    };
    let header = repo
        .try_find_header(oid)
        .map_err(|err| read_error(err.into()))?
        .ok_or_else(|| BackendError::ObjectNotFound {
            object_type: id.object_type(),
            hash: id.hex(),
            source: None,
        })?;
    if header.kind() != kind {
        return Err(read_error(
            format!("expected a {kind}, found a {}", header.kind()).into(),
        ));
    }
    Ok(header.size())
}

/// The protocol's entries of `tree`, with the sizes and symlink targets
/// that can be looked up while `in_budget` says there is time left. After
/// that, entries carry only sizes jj-daemon has cached, and jjfsd asks for
/// the rest with `StatFile` and `ReadSymlink`, as the proto allows.
pub(super) fn tree_entries(
    daemon: &Daemon,
    store: &Store,
    tree: &Tree,
    mut in_budget: impl FnMut() -> bool,
) -> Vec<v1alpha::TreeEntry> {
    cache_server_sizes(daemon, store, tree, &mut in_budget);
    let sizes = Sizes::new(daemon, store);
    // A jj tree's entries are sorted by name, in byte order.
    let mut entries = vec![];
    for entry in tree.entries_non_recursive() {
        let kind = match entry.value() {
            TreeValue::File { id, executable, .. } => {
                v1alpha::tree_entry::Kind::File(v1alpha::FileEntry {
                    file_id: id.to_bytes(),
                    executable: *executable,
                    // A size that can't be looked up is left out:
                    // StatFile then reports the error, for this file
                    // only.
                    size: if in_budget() {
                        sizes.known(id).ok().flatten()
                    } else {
                        daemon.vfs.cached_size(id)
                    },
                })
            }
            TreeValue::Symlink(id) => {
                let path = tree.dir().join(entry.name());
                v1alpha::tree_entry::Kind::Symlink(v1alpha::SymlinkEntry {
                    symlink_id: id.to_bytes(),
                    // Likewise, ReadSymlink reports a failed read.
                    target: if in_budget() {
                        sizes.short_target(&path, id).ok().flatten()
                    } else {
                        None
                    },
                })
            }
            TreeValue::Tree(id) => v1alpha::tree_entry::Kind::Tree(v1alpha::TreeRef {
                tree_id: id.to_bytes(),
            }),
            // Omitted in v1alpha.
            TreeValue::GitSubmodule(_) => continue,
        };
        entries.push(v1alpha::TreeEntry {
            name: entry.name().as_internal_str().to_owned(),
            kind: Some(kind),
        });
    }
    entries
}

/// Caches the sizes of `tree`'s files, if the store is in jj-server and some
/// aren't cached yet. jj-server sends a size with every file entry of a tree,
/// but jj-lib's tree has no place for it, so they are read with another
/// `ReadTree` call. Without them, every size would cost reading the file.
///
/// A tree is asked for once: files jj-server has no size for (jj-server-daemon
/// passes such entries on) stay without one, unless sizes the tree had were
/// evicted since. The call counts against the lookup budget and is given at
/// most [`READ_TREE_LOOKUP_BUDGET`]; a failed or late call leaves the sizes
/// out, and jjfsd asks with `StatFile`.
fn cache_server_sizes(
    daemon: &Daemon,
    store: &Store,
    tree: &Tree,
    in_budget: &mut impl FnMut() -> bool,
) {
    let Some(server) = store.backend_impl::<JjServerBackend>() else {
        return;
    };
    let (mut files, mut cached) = (0, 0);
    for entry in tree.entries_non_recursive() {
        if let TreeValue::File { id, .. } = entry.value() {
            files += 1;
            if daemon.vfs.cached_size(id).is_some() {
                cached += 1;
            }
        }
    }
    let known = daemon.vfs.sizes.tree_size_count(tree.id());
    if cached == files || known.is_some_and(|known| cached >= known) || !in_budget() {
        return;
    }
    daemon.stats.backend_op(BackendOp::TreeSizes);
    let sizes = server.read_tree_file_sizes(tree.dir(), tree.id());
    let sizes = match tokio::runtime::Handle::try_current() {
        // A blocking thread of jj-daemon's runtime, as `ReadTree` runs on.
        Ok(runtime) => runtime
            .block_on(tokio::time::timeout(READ_TREE_LOOKUP_BUDGET, sizes))
            .unwrap_or_else(|_| {
                Err(BackendError::Other(
                    format!("no answer within {READ_TREE_LOOKUP_BUDGET:?}").into(),
                ))
            }),
        Err(_) => sizes.block_on(),
    };
    match sizes {
        Ok(sizes) => daemon.vfs.sizes.insert_tree_sizes(tree.id().clone(), sizes),
        Err(err) => {
            daemon.stats.backend_op_failed(BackendOp::TreeSizes);
            eprintln!(
                "jj-daemon: cannot read the file sizes of tree {} in jj-server: {err}",
                tree.id().hex()
            );
        }
    }
}

/// The `ReadTree` answer of the tree `tree_id` at `path`: for a jj-server
/// store from the cache of answers if it is there, else [`tree_entries`]'
/// answer, kept if complete. Sizes and symlink targets are looked up for at
/// most `budget` after the tree is read. A cached answer's file sizes give
/// way to lengths learned from content since. Blocks.
pub(super) fn read_tree_entries(
    daemon: &Daemon,
    store: &Arc<Store>,
    path: RepoPathBuf,
    tree_id: &TreeId,
    budget: Duration,
) -> Result<Arc<Vec<v1alpha::TreeEntry>>, BackendError> {
    let key = store
        .backend_impl::<JjServerBackend>()
        .and_then(|_| namespace_of(store))
        .map(|namespace| (namespace, tree_id.clone()));
    // Taken before any size is read: an answer made across a clear is not
    // kept.
    let generation = daemon.vfs.tree_answers.generation();
    if let Some(key) = &key {
        if let Some(answer) = daemon.vfs.tree_answers.get(key) {
            daemon.stats.tree_answers(TreeAnswer::Hit, 1);
            return Ok(with_learned_lengths(daemon, answer));
        }
        daemon.stats.tree_answers(TreeAnswer::Miss, 1);
    }
    let tree = store.get_tree(path, tree_id).block_on()?;
    let deadline = Instant::now() + budget;
    let entries = tree_entries(daemon, store, &tree, || Instant::now() < deadline);
    if let Some(key) = key {
        let evicted = daemon.vfs.tree_answers.insert(key, &entries, generation);
        daemon
            .stats
            .tree_answers(TreeAnswer::Evicted, evicted as u64);
    }
    Ok(Arc::new(entries))
}

/// `answer` with each file's size replaced by its length learned from
/// content, if there is one and it differs: it wins over the size jj-server
/// listed. `answer` itself if none does.
fn with_learned_lengths(
    daemon: &Daemon,
    answer: Arc<Vec<v1alpha::TreeEntry>>,
) -> Arc<Vec<v1alpha::TreeEntry>> {
    let learned = daemon
        .vfs
        .sizes
        .learned_lengths(answer.iter().filter_map(|entry| match &entry.kind {
            Some(v1alpha::tree_entry::Kind::File(file)) => Some(file.file_id.as_slice()),
            _ => None,
        }));
    let mut learned = learned.into_iter();
    let corrections: Vec<(usize, u64)> = answer
        .iter()
        .enumerate()
        .filter_map(|(index, entry)| {
            let Some(v1alpha::tree_entry::Kind::File(file)) = &entry.kind else {
                return None;
            };
            let length = learned.next().flatten()?;
            (file.size != Some(length)).then_some((index, length))
        })
        .collect();
    if corrections.is_empty() {
        return answer;
    }
    let mut entries = Arc::unwrap_or_clone(answer);
    for (index, length) in corrections {
        if let Some(v1alpha::tree_entry::Kind::File(file)) = &mut entries[index].kind {
            file.size = Some(length);
        }
    }
    Arc::new(entries)
}

/// A file to read, in a workspace's store.
#[derive(Clone)]
pub(super) struct Source {
    pub daemon: Arc<Daemon>,
    pub store: Arc<Store>,
    pub path: RepoPathBuf,
    pub id: FileId,
}

/// The name of the content cache's namespace for `store`'s backing
/// repository: the jj-server repository, or the Git repository. `None` for
/// other backends, whose files are never cached. File ids are content
/// hashes (jj-server downloads are checked against them, and so is a cached
/// file at its first read after a start), so a namespace only keeps
/// repositories apart.
fn namespace_of(store: &Store) -> Option<String> {
    let name = if let Some(server) = store.backend_impl::<JjServerBackend>() {
        format!("jj-server\0{}\0{}", server.project_id(), server.repo_id())
    } else {
        let git = store.backend_impl::<GitBackend>()?;
        format!("git\0{}", git.git_repo_path().display())
    };
    Some(content_cache::namespace(&name))
}

/// A file read through the content cache.
pub(super) struct Route {
    pub cache: Arc<ContentCache>,
    pub key: content_cache::Key,
    /// The file's size, if known: the cache's entry first, as `SizeCache`
    /// may have dropped the size.
    pub known_size: Option<u64>,
}

/// Whether a read of `source` goes through the content cache: a jj-server
/// file always, a Git one from the cache's `min_local_bytes` up. A
/// jj-server file can't be read without the cache.
pub(super) fn cache_route(source: &Source) -> Result<Option<Route>, Status> {
    let is_server = source.store.backend_impl::<JjServerBackend>().is_some();
    let Some(namespace) = namespace_of(&source.store) else {
        return Ok(None);
    };
    let cache = match source.daemon.vfs.content_cache() {
        Ok(cache) => cache,
        Err(status) if is_server => return Err(status),
        Err(_) => return Ok(None),
    };
    let key = (namespace, source.id.clone());
    let known_size = cache.size_of(&key).or_else(|| {
        Sizes::new(&source.daemon, &source.store)
            .known(&source.id)
            .ok()
            .flatten()
    });
    if !is_server && !known_size.is_some_and(|size| cache.caches_local(size)) {
        return Ok(None);
    }
    Ok(Some(Route {
        cache,
        key,
        known_size,
    }))
}

/// The route of `source` ([`cache_route`]), or `None` if the request must
/// first wait for the content cache to open. Once the cache is set, nothing
/// waits. While it opens, a jj-server file waits, and so does a Git file
/// unless the cache holds no Git file or the file is known to be under
/// `min_local_bytes` (its size read from Git, without the cache); a file
/// that doesn't wait is routed outside the cache.
pub(super) fn route_now(source: &Source) -> Result<Option<Option<Route>>, Status> {
    if source.daemon.vfs.content_cache_set() || !waits_for_cache(source) {
        return cache_route(source).map(Some);
    }
    Ok(None)
}

fn waits_for_cache(source: &Source) -> bool {
    if source.store.backend_impl::<JjServerBackend>().is_some() {
        return true;
    }
    if source.store.backend_impl::<GitBackend>().is_none() {
        return false;
    }
    match source.daemon.vfs.min_local_bytes() {
        // Not known: wait, in case the cache holds the file.
        None => true,
        // The cache holds no Git file.
        Some(None) => false,
        Some(Some(min)) => !Sizes::new(&source.daemon, &source.store)
            .known(&source.id)
            .ok()
            .flatten()
            .is_some_and(|size| size < min),
    }
}

/// What starts the download of `source` into the content cache.
pub(super) fn start_download(source: &Source) -> impl Fn(Download) + use<> {
    let source = source.clone();
    move |mut download| {
        let source = source.clone();
        if source.store.backend_impl::<JjServerBackend>().is_some() {
            // The file work runs on the blocking pool; `download` keeps the
            // entry until `finish` returns.
            tokio::spawn(
                async move {
                    let Ok((mut download, file)) = tokio::task::spawn_blocking(move || {
                        let file = download.create_file();
                        (download, file)
                    })
                    .await
                    else {
                        return;
                    };
                    let result = match file {
                        Ok(file) => server_download_retrying(&mut download, file, &source).await,
                        Err(status) => Err(status),
                    };
                    tokio::task::spawn_blocking(move || {
                        // Without the size, jj-server-lib didn't check it.
                        let result = result.and_then(|size| {
                            if download.size().is_none() {
                                download.check_file(size)?;
                            }
                            Ok(size)
                        });
                        if let Ok(size) = result {
                            source.daemon.vfs.cache_size(source.id.clone(), size);
                        }
                        download.finish(result);
                    })
                    .await
                    .ok();
                }
                .instrument(tracing::Span::current()),
            );
        } else {
            tokio::task::spawn_blocking(crate::telemetry::in_current_span(move || {
                let result = store_download(&mut download, &source);
                if let Ok(size) = result {
                    source.daemon.vfs.cache_size(source.id.clone(), size);
                }
                download.finish(result);
            }));
        }
    }
}

/// Why a jj-server download failed.
enum Failure {
    /// jj-server-lib or jj-server reported an error.
    Backend(Status),
    /// jj-server sent nothing for the stall timeout.
    Stalled(Status),
    /// The download had to stop: no request waits for it, or the cache
    /// closes.
    Stopped(Status),
    /// Writing the file failed.
    Write(Status),
    /// Writing the file failed: the disk, or the quota on it, is full.
    Full(Status),
    /// jj-server sent another length than the size the download expects.
    Length(Status),
}

impl Failure {
    /// The status, after counting a failure of jj-server (an error or a
    /// stall) as a failed file stream. A stop or a local error is not one.
    fn counted(self, source: &Source) -> Status {
        match self {
            Self::Backend(status) | Self::Stalled(status) => {
                source.daemon.stats.backend_op_failed(BackendOp::FileStream);
                status
            }
            Self::Stopped(status)
            | Self::Write(status)
            | Self::Full(status)
            | Self::Length(status) => status,
        }
    }
}

/// Waits for the file `key` in `cache`, starting its download from `source`
/// if no request did: a request's wait for the file, counted in
/// `demand_reads` if `count` (once per request, not again when it retries).
pub(super) async fn ensure_on_demand(
    source: &Source,
    cache: &Arc<ContentCache>,
    key: &content_cache::Key,
    known_size: Option<u64>,
    count: bool,
) -> Result<content_cache::Ready, Status> {
    let wait = count.then(|| source.daemon.stats.demand_wait());
    let ready = cache.ensure(key, known_size, start_download(source)).await;
    if let Ok(ready) = &ready {
        // The cached file's length, checked against its id.
        source.daemon.vfs.cache_size(source.id.clone(), ready.size);
    }
    if let Some(wait) = wait {
        wait.end(match &ready {
            Ok(ready) if ready.hit => DemandRead::Hit,
            Ok(ready) if ready.joined => DemandRead::Joined,
            Ok(_) => DemandRead::Miss,
            Err(_) => DemandRead::Failed,
        });
    }
    ready
}

/// [`server_download_evicting`], once more without the size if the download had one
/// that only a listing gave (not a learned length), and failed on a length
/// that differs from it or on an error of the backend other than a missing
/// file. jj-server-lib checks a whole read against the file's id with the
/// size in the hash, so content of another length is not verified, and fails
/// as either. The retry reads the file without a size, and jj-daemon checks
/// the temporary file against the id; its length is then learned. Counts a
/// failure of each try.
async fn server_download_retrying(
    download: &mut Download,
    file: std::fs::File,
    source: &Source,
) -> Result<u64, Status> {
    let mut file = tokio::fs::File::from_std(file);
    let failure = match server_download_evicting(download, &mut file, source).await {
        Ok(size) => return Ok(size),
        Err(failure) => failure,
    };
    let retry = download
        .size()
        .is_some_and(|size| source.daemon.vfs.sizes.learned(&source.id) != Some(size))
        && match &failure {
            Failure::Length(_) => true,
            Failure::Backend(status) => status.code() != tonic::Code::NotFound,
            Failure::Stalled(_) | Failure::Stopped(_) | Failure::Write(_) | Failure::Full(_) => {
                false
            }
        };
    let status = failure.counted(source);
    if !retry {
        return Err(status);
    }
    eprintln!(
        "jj-daemon: cannot download {} with its listed size ({status}); downloading it once more \
         without it",
        source.path.as_internal_file_string()
    );
    restart(download, &mut file).await?;
    download.forget_size();
    server_download_evicting(download, &mut file, source)
        .await
        .map_err(|failure| failure.counted(source))
}

/// Empties `download`'s file, for a download that starts over.
async fn restart(download: &Download, file: &mut tokio::fs::File) -> Result<(), Status> {
    use tokio::io::AsyncSeekExt as _;

    // A failed try can leave its last write running. Through the same
    // `tokio::fs::File`, `set_len` waits for that write, so it can't land in
    // the retry's content.
    file.set_len(0)
        .await
        .map_err(|err| download.write_error(&err))?;
    file.rewind()
        .await
        .map_err(|err| download.write_error(&err))?;
    Ok(())
}

/// [`server_download`], once more from the start if the disk was full and
/// removing cached files that no request pins freed some bytes: enough for
/// the file if its size is known, else every such file. Only the first full
/// disk of a download removes files. With the size known, first removes
/// cached files if the disk has less free space than the file needs.
async fn server_download_evicting(
    download: &mut Download,
    file: &mut tokio::fs::File,
    source: &Source,
) -> Result<u64, Failure> {
    if download.size().is_some() {
        // If the read is dropped here, the eviction runs to its end on the
        // blocking pool: each file it removes is `Leaving` first, so that is
        // harmless.
        tokio::task::spawn_blocking(download.make_space())
            .await
            .ok();
    }
    let status = match server_download(download, file, source).await {
        Err(Failure::Full(status)) => status,
        result => return result,
    };
    if let Some(status) = download.stopping() {
        return Err(Failure::Stopped(status));
    }
    let (freed, trashed) = tokio::task::spawn_blocking(download.evict_for_full_disk())
        .await
        .unwrap_or((0, false));
    if freed == 0 && !trashed {
        return Err(Failure::Full(Status::unavailable(format!(
            "{}; no cached file could be removed",
            status.message()
        ))));
    }
    restart(download, file).await.map_err(Failure::Write)?;
    server_download(download, file, source)
        .await
        .map_err(|failure| match failure {
            Failure::Full(status) => Failure::Full(Status::unavailable(format!(
                "{} (after removing {freed} bytes of cached files{})",
                status.message(),
                if trashed { " and the trash" } else { "" }
            ))),
            failure => failure,
        })
}

/// Waits at most `stall` for the download to have to stop; returns why.
async fn stopped_or_stalled(download: &Download, stall: Duration) -> Failure {
    tokio::select! {
        status = download.stopped() => Failure::Stopped(status),
        () = tokio::time::sleep(stall) => Failure::Stalled(Status::unavailable(format!(
            "jj-server sent nothing for {} s",
            stall.as_secs_f64()
        ))),
    }
}

/// Downloads the jj-server file `source` into `file`, `download`'s file: the
/// whole file. With its size known, jj-server-lib checks it against its id
/// as it streams. Without, it is read with a length past jj-server-lib's
/// 512 MiB limit, which jj-server-lib passes on unchecked and without
/// holding it in memory; the caller checks the written file. The only place
/// that reads file content from jj-server. Counts one fetch, with the bytes
/// written. Returns the file's size.
async fn server_download(
    download: &mut Download,
    file: &mut tokio::fs::File,
    source: &Source,
) -> Result<u64, Failure> {
    let server = source
        .store
        .backend_impl::<JjServerBackend>()
        .expect("a jj-server store");
    source.daemon.stats.backend_op(BackendOp::FileStream);
    let stall = download.stall_timeout();
    let setup_stall = download.setup_stall_timeout();
    let length = download.size().is_none().then_some(u64::MAX);
    let mut setup = std::pin::pin!(server.read_file_range(
        &source.path,
        &source.id,
        0,
        length,
        download.size()
    ));
    let mut chunks = tokio::select! {
        chunks = &mut setup => chunks.map_err(|err| Failure::Backend(backend_status(err)))?,
        failure = stopped_or_stalled(download, setup_stall) => {
            // Dropping the setup wouldn't end the call it started. The entry
            // stays, leaving, until the call returns, so that no second call
            // for the file starts while it runs, or for one more setup stall
            // timeout at most. Only a stall counts as a stalled call.
            let stalled = matches!(failure, Failure::Stalled(_))
                .then(|| source.daemon.stats.stalled_call());
            let (Failure::Stalled(status) | Failure::Stopped(status)) = &failure else {
                unreachable!("stopped_or_stalled stops or stalls");
            };
            download.leave(status.clone());
            if tokio::time::timeout(setup_stall, setup).await.is_err()
                && let Some(stalled) = stalled
            {
                stalled.abandon();
            }
            return Err(failure);
        }
    };
    let fetched = source
        .daemon
        .stats
        .fetch(source.path.as_internal_file_string());
    let mut written = 0u64;
    loop {
        let chunk = tokio::select! {
            chunk = chunks.next() => chunk,
            // Dropping `chunks` ends the call.
            failure = stopped_or_stalled(download, stall) => return Err(failure),
        };
        let Some(chunk) = chunk else {
            break;
        };
        let chunk = chunk.map_err(|err| Failure::Backend(backend_status(err)))?;
        written += chunk.len() as u64;
        if written > download.max_size() {
            return Err(Failure::Length(Status::internal(match download.size() {
                Some(size) => format!("jj-server sent more than the file's {size} bytes"),
                None => format!(
                    "the file is larger than jj-daemon's limit of {} bytes for a file whose size \
                     is unknown",
                    download.max_size()
                ),
            })));
        }
        #[cfg(test)]
        download
            .test_disk(written)
            .map_err(|err| write_failure(download, &err))?;
        file.write_all(&chunk)
            .await
            .map_err(|err| write_failure(download, &err))?;
        fetched.add_bytes(chunk.len() as u64);
        download.add_progress(chunk.len() as u64);
    }
    file.flush()
        .await
        .map_err(|err| write_failure(download, &err))?;
    check_size(download, written).map_err(Failure::Length)
}

/// The failure of a write to `download`'s file.
fn write_failure(download: &Download, err: &std::io::Error) -> Failure {
    let status = download.write_error(err);
    if disk_full(err) {
        Failure::Full(status)
    } else {
        Failure::Write(status)
    }
}

/// Whether `err` says the disk, or the user's quota on it, is full.
fn disk_full(err: &std::io::Error) -> bool {
    matches!(
        err.kind(),
        std::io::ErrorKind::StorageFull | std::io::ErrorKind::QuotaExceeded
    )
}

/// Downloads the file `source` from the store (the Git backend) into
/// `download`'s file. Counts one fetch, with the bytes written. Returns the
/// file's size.
fn store_download(download: &mut Download, source: &Source) -> Result<u64, Status> {
    use std::io::Write as _;

    let mut file = download.create_file()?;
    let download = &*download;
    let written = async {
        let mut reader = source
            .store
            .read_file(&source.path, &source.id)
            .await
            .map_err(backend_status)?;
        let fetched = source
            .daemon
            .stats
            .fetch(source.path.as_internal_file_string());
        let mut buffer = vec![0; jjfsd_proto::MAX_CHUNK_BYTES];
        let mut written = 0u64;
        loop {
            if let Some(status) = download.stopping() {
                return Err(status);
            }
            let read = reader.read(&mut buffer).await.map_err(|err| {
                backend_status(BackendError::ReadFile {
                    path: source.path.clone(),
                    id: source.id.clone(),
                    source: err.into(),
                })
            })?;
            if read == 0 {
                return Ok(written);
            }
            file.write_all(&buffer[..read])
                .map_err(|err| download.write_error(&err))?;
            fetched.add_bytes(read as u64);
            download.add_progress(read as u64);
            written += read as u64;
        }
    }
    .block_on()?;
    check_size(download, written)
}

/// `written`, if it is the size the download expects.
fn check_size(download: &Download, written: u64) -> Result<u64, Status> {
    match download.size() {
        Some(size) if size != written => Err(Status::internal(format!(
            "the backend sent {written} bytes of a file of {size} bytes"
        ))),
        _ => Ok(written),
    }
}

/// Sends `length` bytes (all if `None`) of the file `source` from `offset`
/// on, read from the store: skips to the offset. Blocks.
fn serve_store(
    source: Source,
    offset: u64,
    length: Option<u64>,
    tx: &tokio::sync::mpsc::Sender<Result<v1alpha::ReadFileResponse, Status>>,
) {
    let Source {
        daemon,
        store,
        path,
        id,
    } = source;
    let mut remaining = length.unwrap_or(u64::MAX);
    let result = async {
        let mut reader = store.read_file(&path, &id).await.map_err(backend_status)?;
        // Counted once per call, with every byte read from the
        // store, the skipped ones included.
        let fetched = daemon.stats.fetch(path.as_internal_file_string());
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
            fetched.add_bytes(read as u64);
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
                fetched.add_bytes(read as u64);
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
}

/// Answers a `ReadFile` of `source` from the content cache: waits for the
/// file (sending an empty chunk every [`ContentCache::tick`] while the
/// download makes progress, so that jjfsd doesn't give up on a slow one but
/// does on a stalled one), then sends the range. A file that can't be opened is
/// removed and asked for once more.
pub(super) async fn serve_cached(
    route: Route,
    source: Source,
    offset: u64,
    length: Option<u64>,
    tx: tokio::sync::mpsc::Sender<Result<v1alpha::ReadFileResponse, Status>>,
) {
    let Route {
        cache,
        key,
        known_size,
    } = route;
    if length == Some(0) || known_size.is_some_and(|size| offset >= size) {
        return;
    }
    let mut retried = false;
    loop {
        // Counted once per request, not again when it retries.
        let ensure = ensure_on_demand(&source, &cache, &key, known_size, !retried);
        // jjfsd went away: dropping `ensure` unpins.
        let Some(ready) =
            wait_with_keepalive(ensure, cache.tick(), || cache.progress(&key), &tx).await
        else {
            return;
        };
        let ready = match ready {
            Ok(ready) => ready,
            // A local Git file is read from Git when the cache cannot give
            // it, for example on a full disk.
            Err(status) if source.store.backend_impl::<JjServerBackend>().is_none() => {
                eprintln!(
                    "jj-daemon: cannot cache {} ({status}); reading it from Git",
                    source.path.as_internal_file_string()
                );
                tokio::task::spawn_blocking(crate::telemetry::in_current_span(move || {
                    serve_store(source, offset, length, &tx);
                }))
                .await
                .ok();
                return;
            }
            Err(status) => {
                tx.send(Err(status)).await.ok();
                return;
            }
        };
        let size = ready.size;
        if offset >= size {
            return;
        }
        let end = length.map_or(size, |length| offset.saturating_add(length).min(size));
        let served = tokio::task::spawn_blocking({
            let path = ready.path.clone();
            let tx = tx.clone();
            move || serve_file(&path, size, offset, end, &tx)
        })
        .await
        .unwrap_or_else(|err| Err(Status::internal(format!("request panicked: {err}"))));
        match served {
            Ok(Ok(sent)) => {
                if ready.hit {
                    source
                        .daemon
                        .stats
                        .cache_hit(source.path.as_internal_file_string())
                        .add_bytes(sent);
                }
                return;
            }
            // The file may be fine: out of descriptors, say.
            Ok(Err(err)) if !is_broken(&err) => {
                let status = Status::unavailable(format!(
                    "cannot open {} of the content cache: {err}",
                    ready.path.display()
                ));
                // Unpinned before the reply, which may end the read.
                drop(ready);
                tx.send(Err(status)).await.ok();
                return;
            }
            Ok(Err(err)) if !retried => {
                eprintln!(
                    "jj-daemon: cannot read {} of the content cache ({err}); downloading it again",
                    ready.path.display()
                );
                cache.invalidate(&ready);
                retried = true;
            }
            Ok(Err(err)) => {
                cache.invalidate(&ready);
                let status = Status::unavailable(format!(
                    "cannot read {} of the content cache: {err}",
                    ready.path.display()
                ));
                tx.send(Err(status)).await.ok();
                return;
            }
            Err(status) => {
                cache.invalidate(&ready);
                tx.send(Err(status)).await.ok();
                return;
            }
        }
    }
}

/// Waits for `wait`, sending `tx` an empty chunk at the end of every `tick`
/// in which `progress` grew, so that jjfsd doesn't give up on a download
/// that moves but does on one that doesn't. `None` if jjfsd went away.
pub(super) async fn wait_with_keepalive<T>(
    wait: impl Future<Output = T>,
    tick: Duration,
    progress: impl Fn() -> u64,
    tx: &tokio::sync::mpsc::Sender<Result<v1alpha::ReadFileResponse, Status>>,
) -> Option<T> {
    let mut wait = std::pin::pin!(wait);
    let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + tick, tick);
    let mut last = progress();
    loop {
        tokio::select! {
            done = &mut wait => return Some(done),
            () = tx.closed() => return None,
            _ = ticks.tick() => {
                let now = progress();
                if now == last {
                    continue;
                }
                last = now;
                let empty = v1alpha::ReadFileResponse { data: vec![] };
                if tx.send(Ok(empty)).await.is_err() {
                    return None;
                }
            }
        }
    }
}

/// Opens the cached file at `path` for reading, if it is a regular file of
/// `size` bytes. Blocks: call it off the runtime's threads. The open does not
/// wait if something else (a FIFO, say) took the file's place; the file it
/// returns is blocking.
pub(super) fn open_cached(path: &Path, size: u64) -> std::io::Result<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt as _;
    #[cfg(test)]
    if let Some(errno) = test_hooks::open_error(path) {
        return Err(std::io::Error::from_raw_os_error(errno));
    }
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(rustix::fs::OFlags::NONBLOCK.bits() as i32)
        .open(path)?;
    let metadata = file.metadata()?;
    if metadata.is_file() && metadata.len() == size {
        let flags = rustix::fs::fcntl_getfl(&file)?;
        rustix::fs::fcntl_setfl(&file, flags - rustix::fs::OFlags::NONBLOCK)?;
        Ok(file)
    } else {
        Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("not a file of {size} bytes"),
        ))
    }
}

/// Errors that tests make [`open_cached`] return for one path.
#[cfg(test)]
pub(super) mod test_hooks {
    use std::collections::HashMap;
    use std::path::Path;
    use std::path::PathBuf;
    use std::sync::Mutex;

    static OPEN_ERRORS: Mutex<Option<HashMap<PathBuf, i32>>> = Mutex::new(None);

    /// Makes every open of `path` fail with `errno`, or succeed again with
    /// `None`.
    pub(crate) fn fail_open(path: &Path, errno: Option<i32>) {
        let mut errors = OPEN_ERRORS.lock().unwrap();
        let errors = errors.get_or_insert_default();
        match errno {
            Some(errno) => errors.insert(path.to_owned(), errno),
            None => errors.remove(path),
        };
    }

    pub(super) fn open_error(path: &Path) -> Option<i32> {
        OPEN_ERRORS.lock().unwrap().as_ref()?.get(path).copied()
    }
}

/// Sends the bytes `offset..end` of the file at `path`, which must be a
/// regular file of `size` bytes, in chunks of up to `MAX_CHUNK_BYTES`.
/// Returns the bytes sent (fewer if the receiver went away), `Ok(Err)` if
/// the file can't be opened or read before anything was sent (see
/// [`is_broken`]), and `Err` if it fails after that.
fn serve_file(
    path: &Path,
    size: u64,
    offset: u64,
    end: u64,
    tx: &tokio::sync::mpsc::Sender<Result<v1alpha::ReadFileResponse, Status>>,
) -> Result<Result<u64, std::io::Error>, Status> {
    use std::os::unix::fs::FileExt as _;

    let file = match open_cached(path, size) {
        Ok(file) => file,
        Err(err) => return Ok(Err(err)),
    };
    let mut buffer = vec![
        0;
        usize::try_from(end - offset)
            .map_or(jjfsd_proto::MAX_CHUNK_BYTES, |len| {
                len.min(jjfsd_proto::MAX_CHUNK_BYTES)
            })
    ];
    let mut position = offset;
    while position < end {
        let want =
            usize::try_from(end - position).map_or(buffer.len(), |len| len.min(buffer.len()));
        if let Err(err) = file.read_exact_at(&mut buffer[..want], position) {
            if position == offset {
                return Ok(Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    err,
                )));
            }
            return Err(Status::unavailable(format!(
                "cannot read {} of the content cache: {err}",
                path.display()
            )));
        }
        let chunk = v1alpha::ReadFileResponse {
            data: buffer[..want].to_vec(),
        };
        if tx.blocking_send(Ok(chunk)).is_err() {
            // The client went away.
            break;
        }
        position += want as u64;
    }
    Ok(Ok(position - offset))
}

/// Whether `err`, from [`open_cached`] or an `Ok(Err)` of [`serve_file`],
/// says the cached file is broken: missing, of another size, or unreadable.
/// Any other error (out of descriptors, say) leaves the file.
pub(super) fn is_broken(err: &std::io::Error) -> bool {
    matches!(
        err.kind(),
        std::io::ErrorKind::NotFound | std::io::ErrorKind::InvalidData
    )
}

/// How `StatFile` finds a file's size.
pub(super) enum StatLookup {
    Known(u64),
    /// The size of a jj-server file that isn't known: from its download.
    Download(Arc<ContentCache>, content_cache::Key),
}

/// Looks up the size of `source` for `StatFile`, on a blocking thread: the
/// content cache's entry or a known size, else on jj-server a download, and
/// on another backend a read of the file ([`Sizes::get`]).
pub(super) fn stat_lookup(source: &Source) -> Result<StatLookup, Status> {
    if source.store.backend_impl::<JjServerBackend>().is_none() {
        return Sizes::new(&source.daemon, &source.store)
            .get(&source.path, &source.id)
            .map(StatLookup::Known)
            .map_err(backend_status);
    }
    match cache_route(source)? {
        Some(Route {
            known_size: Some(size),
            ..
        }) => Ok(StatLookup::Known(size)),
        Some(Route { cache, key, .. }) => Ok(StatLookup::Download(cache, key)),
        None => Err(Status::internal(
            "a jj-server file outside the content cache",
        )),
    }
}

/// The size `lookup` found, or the size of the file its download gives.
/// Waits for the download on the request's own task. A download without a
/// known size runs to its end even if this request goes away.
pub(super) async fn stat_size(source: &Source, lookup: StatLookup) -> Result<u64, Status> {
    match lookup {
        StatLookup::Known(size) => Ok(size),
        StatLookup::Download(cache, key) => {
            let size = ensure_on_demand(source, &cache, &key, None, true)
                .await?
                .size;
            source.daemon.vfs.cache_size(source.id.clone(), size);
            Ok(size)
        }
    }
}

/// How long an upload may send nothing before `WriteFile` gives up on it.
/// Each upload holds a thread while the backend reads it.
const UPLOAD_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// How long an upload waits for a turn, or for the large upload's slot,
/// before it fails with `UNAVAILABLE`. jjfsd gives each chunk 10 s, and
/// treats `UNAVAILABLE` as transient: the snapshot that uploads fails, and a
/// later one uploads again.
const UPLOAD_WAIT: Duration = Duration::from_secs(5);

/// Limits on `WriteFile` uploads.
///
/// The Git backend holds a whole upload in memory, as Git hashes a blob
/// before writing it, so uploads can hold up to `max_bytes_in_flight` of
/// jj-daemon's memory. Half of that budget is split evenly among the
/// `max_concurrent` turns: an upload of at most its [`share`](Self::share)
/// needs nothing but its turn. The other half goes to one large upload at a
/// time, on top of its share. So no upload ever waits for budget that
/// another upload holds while waiting itself, and the memory uploads take is
/// at most the budget.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UploadLimits {
    /// The largest file an upload may write, in bytes. Above
    /// [`largest_upload`](Self::largest_upload), that is the limit.
    pub max_bytes: u64,
    /// How many uploads may write at once, at most [`Self::MAX_CONCURRENT`].
    /// Each writes on a thread of its own; the others wait for their turn.
    pub max_concurrent: usize,
    /// How many bytes all uploads together may hold.
    pub max_bytes_in_flight: u64,
}

impl UploadLimits {
    /// The default `max_bytes`: 512 MiB, which the default budget allows.
    pub const DEFAULT_MAX_BYTES: u64 = 512 << 20;
    /// The default `max_concurrent`.
    pub const DEFAULT_MAX_CONCURRENT: usize = 8;
    /// The default `max_bytes_in_flight`: 1 GiB.
    pub const DEFAULT_MAX_BYTES_IN_FLIGHT: u64 = 1 << 30;
    /// The most uploads that may write at once: each holds a thread.
    pub const MAX_CONCURRENT: usize = 64;

    /// The turns: `max_concurrent`, within 1 and [`Self::MAX_CONCURRENT`].
    fn turns(&self) -> usize {
        self.max_concurrent.clamp(1, Self::MAX_CONCURRENT)
    }

    /// The bytes an upload may hold with just its turn: an even share of
    /// half the budget.
    #[must_use]
    pub fn share(&self) -> u64 {
        self.max_bytes_in_flight / (2 * self.turns() as u64)
    }

    /// The largest upload the budget allows: the budget less every other
    /// turn's share.
    #[must_use]
    pub fn largest_upload(&self) -> u64 {
        self.max_bytes_in_flight - (self.turns() as u64 - 1) * self.share()
    }
}

impl Default for UploadLimits {
    fn default() -> Self {
        Self {
            max_bytes: Self::DEFAULT_MAX_BYTES,
            max_concurrent: Self::DEFAULT_MAX_CONCURRENT,
            max_bytes_in_flight: Self::DEFAULT_MAX_BYTES_IN_FLIGHT,
        }
    }
}

/// The upload limits in force, the turns of the uploads that write, and the
/// slot of the one upload that may grow past its share.
pub(crate) struct Uploads {
    limits: UploadLimits,
    turns: Arc<tokio::sync::Semaphore>,
    large: Arc<tokio::sync::Semaphore>,
    wait: Duration,
}

impl Uploads {
    pub(crate) fn new(limits: UploadLimits) -> Self {
        Self {
            limits,
            turns: Arc::new(tokio::sync::Semaphore::new(limits.turns())),
            large: Arc::new(tokio::sync::Semaphore::new(1)),
            wait: UPLOAD_WAIT,
        }
    }

    /// Waits at most `wait` for a turn or the large upload's slot, instead
    /// of `UPLOAD_WAIT`.
    #[cfg(test)]
    pub(crate) fn with_wait(mut self, wait: Duration) -> Self {
        self.wait = wait;
        self
    }

    /// How many uploads hold a turn.
    #[cfg(test)]
    pub(crate) fn turns_taken(&self) -> usize {
        self.limits.turns() - self.turns.available_permits()
    }

    /// Whether an upload holds the large upload's slot.
    #[cfg(test)]
    pub(crate) fn large_taken(&self) -> bool {
        self.large.available_permits() == 0
    }

    /// The largest file an upload may write: a larger one than the budget
    /// allows could never be held.
    pub(crate) fn max_bytes(&self) -> u64 {
        self.limits.max_bytes.min(self.limits.largest_upload())
    }
}

impl Default for Uploads {
    fn default() -> Self {
        Self::new(UploadLimits::default())
    }
}

/// The large upload's slot, once an upload holds it. Shared with the thread
/// that writes the upload, so that it is given back only once both the call
/// and the backend are done.
pub(super) type Held = std::sync::Mutex<Option<tokio::sync::OwnedSemaphorePermit>>;

/// The error for an upload larger than `max_bytes`.
fn over_limit(max_bytes: u64) -> Status {
    Status::resource_exhausted(format!(
        "the file is larger than jj-daemon's upload limit of {max_bytes} bytes (jj-daemon serve \
         --max-upload-size, --max-upload-bytes-in-flight)"
    ))
}

/// Forwards the data of an upload, after its header, to the backend's
/// reader, and returns its size. Fails if a message is not data or holds
/// more than the protocol's chunk size, if the upload grows past
/// `max_bytes`, if its size differs from the `expected` length, if nothing
/// but empty messages comes for `idle_timeout`, or if it grows past its
/// share of the budget and the large upload's slot doesn't come within the
/// uploads' wait. The slot goes to `held`. A chunk that crosses a limit is
/// not forwarded.
pub(super) async fn forward_upload(
    inbound: &mut (impl futures::Stream<Item = Result<v1alpha::WriteFileRequest, Status>> + Unpin),
    tx: &tokio::sync::mpsc::Sender<std::io::Result<Vec<u8>>>,
    idle_timeout: Duration,
    uploads: &Uploads,
    expected: Option<u64>,
    held: &Held,
) -> Result<u64, Status> {
    let max_bytes = uploads.max_bytes();
    let mut size = 0u64;
    let mut large = false;
    let mut idle_deadline = tokio::time::Instant::now() + idle_timeout;
    loop {
        let Ok(next) = tokio::time::timeout_at(idle_deadline, inbound.next()).await else {
            return Err(Status::deadline_exceeded(format!(
                "the upload sent nothing for {} s",
                idle_timeout.as_secs_f64()
            )));
        };
        let Some(message) = next.transpose()? else {
            break;
        };
        let Some(v1alpha::write_file_request::Msg::Data(data)) = message.msg else {
            return Err(Status::invalid_argument(
                "only the first WriteFile message may be a header",
            ));
        };
        if data.len() > jjfsd_proto::MAX_CHUNK_BYTES {
            return Err(Status::invalid_argument(format!(
                "a WriteFile data message holds {} bytes, more than the protocol's {} bytes per \
                 message",
                data.len(),
                jjfsd_proto::MAX_CHUNK_BYTES
            )));
        }
        size += data.len() as u64;
        if let Some(expected) = expected
            && size > expected
        {
            return Err(Status::invalid_argument(format!(
                "the upload sent more than the {expected} bytes its header announced"
            )));
        }
        if size > max_bytes {
            return Err(over_limit(max_bytes));
        }
        if data.is_empty() {
            continue;
        }
        // Past its share, an upload needs the large upload's slot. Its
        // holder never waits for budget, so the wait is bounded by one
        // upload, never by a cycle of uploads waiting for each other.
        if size > uploads.limits.share() && !large {
            let Ok(slot) =
                tokio::time::timeout(uploads.wait, uploads.large.clone().acquire_owned()).await
            else {
                return Err(Status::unavailable(format!(
                    "another upload larger than {} bytes is in flight, and jj-daemon writes one \
                     at a time within its budget of {} bytes (jj-daemon serve \
                     --max-upload-bytes-in-flight, --max-concurrent-uploads); retry later",
                    uploads.limits.share(),
                    uploads.limits.max_bytes_in_flight
                )));
            };
            *held.lock().expect("held slot lock") =
                Some(slot.expect("the large upload's slot is never closed"));
            large = true;
        }
        idle_deadline = tokio::time::Instant::now() + idle_timeout;
        if tx.send(Ok(data)).await.is_err() {
            // The backend stopped reading: its error is the answer.
            return Ok(size);
        }
    }
    if let Some(expected) = expected
        && size != expected
    {
        return Err(Status::invalid_argument(format!(
            "the upload ended after {size} of the {expected} bytes its header announced"
        )));
    }
    Ok(size)
}

/// Streams the data of an upload, after its header, to `write` as it
/// arrives, on a thread of its own, once it is the upload's turn: at most
/// `max_concurrent` uploads write at once, and the others wait. The thread
/// is not one of tokio's blocking pool, so stalled uploads never keep other
/// requests from the pool. `expected`
/// is the length the header announced, if any. Returns what `write`
/// returns, and the upload's size. An upload that waits longer than the
/// uploads' wait for its turn fails with `UNAVAILABLE`.
///
/// An upload has no total deadline: a large file on a slow link takes long,
/// and its client sets its own deadline. The idle timeout frees the turn of
/// an upload that stalls, and only the user's own processes reach
/// jj-daemon's socket.
pub(super) async fn upload_with<T: Send + 'static>(
    uploads: &Uploads,
    expected: Option<u64>,
    inbound: &mut (impl futures::Stream<Item = Result<v1alpha::WriteFileRequest, Status>> + Unpin),
    idle_timeout: Duration,
    write: impl FnOnce(&mut (dyn futures::AsyncRead + Send + Unpin)) -> Result<T, Status>
    + Send
    + 'static,
) -> Result<(T, u64), Status> {
    let max_bytes = uploads.max_bytes();
    if let Some(expected) = expected
        && expected > max_bytes
    {
        return Err(over_limit(max_bytes));
    }
    // Before the thread: a waiting upload holds none.
    let Ok(turn) = tokio::time::timeout(uploads.wait, uploads.turns.clone().acquire_owned()).await
    else {
        return Err(Status::unavailable(format!(
            "no turn to upload came within {} s: jj-daemon's limit of concurrent uploads is {} \
             (jj-daemon serve --max-concurrent-uploads); retry later",
            uploads.wait.as_secs_f64(),
            uploads.limits.max_concurrent
        )));
    };
    let turn = turn.expect("the upload turns are never closed");
    let held = Arc::new(Held::default());
    // The backend reads the upload as it arrives, through a channel: no
    // copy of the whole file is kept here. (The Git backend still
    // buffers the file itself, as Git hashes a blob before writing it.)
    let (tx, rx) = tokio::sync::mpsc::channel::<std::io::Result<Vec<u8>>>(4);
    // Spawned now, not when awaited, so that it reads while the upload
    // arrives.
    //
    // The reader fails at the end unless the upload is known complete: if
    // this future is dropped, `tx` just goes away, and the backend must not
    // store the part it got. (A client that goes away mid-upload can also
    // reach jj-daemon as a clean end of the request body: tonic then can't
    // tell it from a complete upload unless the header announced the
    // length: see `expected`.)
    let complete = Arc::new(AtomicBool::new(false));
    let end = {
        let complete = complete.clone();
        // Polled once the channel is closed. It sets the flag, so that
        // the stream ends after the error.
        futures::stream::poll_fn(move |_| {
            std::task::Poll::Ready((!complete.swap(true, Ordering::AcqRel)).then(|| {
                Err(std::io::Error::other(
                    "the upload ended before it was complete",
                ))
            }))
        })
    };
    let (written_tx, written_rx) = tokio::sync::oneshot::channel();
    std::thread::Builder::new()
        .name("jj-daemon-upload".to_owned())
        .spawn({
            let held = held.clone();
            // In the request's span: the jj-server calls the backend makes
            // for the upload carry its trace context.
            crate::telemetry::in_current_span(move || {
                // Held until the backend is done, even if this future is
                // dropped.
                let _turn = turn;
                let _held = held;
                let mut reader = ReceiverStream::new(rx).chain(end).into_async_read();
                // A panic drops `written_tx`, which the call reports.
                written_tx.send(write(&mut reader)).ok();
            })
        })
        .map_err(|err| Status::unavailable(format!("cannot start an upload thread: {err}")))?;
    let forwarded = forward_upload(inbound, &tx, idle_timeout, uploads, expected, &held).await;
    if forwarded.is_ok() {
        complete.store(true, Ordering::Release);
    } else {
        // Make the backend fail rather than store a truncated file.
        tx.send(Err(std::io::Error::other("the upload was aborted")))
            .await
            .ok();
    }
    drop(tx);
    let written = written_rx.await;
    // A broken or invalid upload is the answer, not the backend's error or
    // panic that follows from it.
    let size = forwarded?;
    let written = written
        .map_err(|_| Status::internal("request panicked: the upload's writer panicked"))??;
    Ok((written, size))
}

/// Writes the data of an upload, after its header, to the store, as it
/// arrives. Returns the file's id and size.
///
/// The `length` of `WriteFileHeader` isn't checked yet, so the upload's
/// length is unknown: an upload cut short by a client that goes away is
/// caught only when the stream ends in an error.
pub(super) async fn write_upload(
    store: Arc<Store>,
    path: RepoPathBuf,
    uploads: &Uploads,
    inbound: &mut (impl futures::Stream<Item = Result<v1alpha::WriteFileRequest, Status>> + Unpin),
    idle_timeout: Duration,
) -> Result<(FileId, u64), Status> {
    upload_with(uploads, None, inbound, idle_timeout, move |reader| {
        store
            .write_file(&path, reader)
            .block_on()
            .map_err(backend_status)
    })
    .await
}

#[tonic::async_trait]
impl VfsObjects for Services {
    type ReadFileStream = ReceiverStream<Result<v1alpha::ReadFileResponse, Status>>;

    async fn hello(
        &self,
        request: Request<v1alpha::HelloRequest>,
    ) -> Result<Response<v1alpha::HelloResponse>, Status> {
        self.0.stats.vfs_request(VfsRequest::Hello);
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
        request: Request<v1alpha::ListWorkspacesRequest>,
    ) -> Result<Response<v1alpha::ListWorkspacesResponse>, Status> {
        self.0.stats.vfs_request(VfsRequest::ListWorkspaces);
        let only = request.into_inner().workspace;
        let filtered = only.is_some();
        let daemon = self.0.clone();
        let entries = blocking(move || {
            let loaded = registry::load_all(&daemon.registry_path)
                .map_err(|err| Status::internal(err.to_string()))?;
            // An invalid entry mustn't hide the others.
            for err in loaded.iter().filter_map(|loaded| loaded.as_ref().err()) {
                log_once(err.to_string());
            }
            // Listed as `find` serves them.
            let eligible = registry::eligible(&daemon.registry_path, &loaded);
            let mut entries = vec![];
            for (index, (entry, served)) in eligible.iter().enumerate() {
                if entry.kind != registry::Kind::Vfs {
                    continue;
                }
                if let Some(only) = &only
                    && (&entry.repository_id, &entry.workspace_name)
                        != (&only.repository_id, &only.workspace_name)
                {
                    continue;
                }
                match served {
                    Ok(()) => {}
                    // Logged with the invalid entry, above.
                    Err(registry::RegistryError::InvalidEntry(_)) => continue,
                    // A workspace sharing its backing workspace mustn't be
                    // served, nor hide the others. A VFS partner names the
                    // same pair: report it once, from the first of the two.
                    Err(err) => {
                        let reported_by_partner = match err {
                            registry::RegistryError::SharedBacking(shared) => {
                                eligible[..index].iter().any(|(e, served)| {
                                    matches!(served, Err(registry::RegistryError::SharedBacking(_)))
                                        && e.kind == registry::Kind::Vfs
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
                }
                entries.push(registry::Entry::clone(entry));
            }
            Ok(entries)
        })
        .await?;
        let slots = self.0.vfs.list_workspaces_slots.0.clone();
        let timeout = self
            .0
            .vfs
            .list_workspaces_timeout
            .lock()
            .expect("timeout lock")
            .unwrap_or(LIST_WORKSPACES_TIMEOUT);
        let deadline = tokio::time::Instant::now() + timeout;
        if filtered {
            // Its own load is the only work, and its error is the answer. It
            // takes a slot as the loads below do, waiting until the deadline,
            // and its reads of the heads end by then (see `workspace_info`).
            // The rest of the load may outlive jjfsd's 10 s, holding its
            // slot. A name not served gives an empty list.
            let mut workspaces = vec![];
            if let Some(entry) = entries.into_iter().next() {
                let daemon = self.0.clone();
                let slot = tokio::time::timeout_at(deadline, slots.acquire_owned())
                    .await
                    .map_err(|_| Status::deadline_exceeded("no slot before the deadline"))?
                    .expect("never closed");
                workspaces.push(
                    blocking(move || {
                        let _slot = slot;
                        workspace_info(&daemon, &entry, Some(deadline.into_std()))
                    })
                    .await?,
                );
            }
            return Ok(Response::new(v1alpha::ListWorkspacesResponse {
                workspaces,
            }));
        }
        // Each workspace's load waits on its store (jj-server round trips):
        // loaded one after another, many workspaces outlast jjfsd's deadline.
        // The first workspace of a repository loads before the others: it
        // merges divergent operation heads, if any, and the others then load
        // the merge. jj-server's op-heads lock doesn't stop two loads from
        // each writing a merge, so this makes duplicate merges rarer; it
        // doesn't prevent them (other calls load the same heads).
        let mut repositories: Vec<Vec<(usize, Arc<registry::Entry>)>> = vec![];
        for (index, entry) in entries.into_iter().enumerate() {
            let entry = Arc::new(entry);
            match repositories
                .iter_mut()
                .find(|workspaces| workspaces[0].1.repository_id == entry.repository_id)
            {
                Some(workspaces) => workspaces.push((index, entry)),
                None => repositories.push(vec![(index, entry)]),
            }
        }
        let first_load_head_start = self
            .0
            .vfs
            .first_load_head_start
            .lock()
            .expect("head start lock")
            .unwrap_or(FIRST_LOAD_HEAD_START);
        // The deadline drops only the wait: a load already on the blocking
        // pool runs on, holding its thread and its slot, and may still write
        // a merge of the operation heads. That merge adds an operation and
        // replaces only the heads it merges, so it overwrites no newer state.
        // The slots are jj-daemon's, not the call's: loads that outlive their
        // call keep later calls from starting more.
        let load = |(index, entry): (usize, Arc<registry::Entry>),
                    started: Option<Arc<tokio::sync::Notify>>| {
            let daemon = self.0.clone();
            let slots = slots.clone();
            async move {
                let info = tokio::time::timeout_at(deadline, async {
                    let slot = slots.acquire_owned().await.expect("never closed");
                    // The answer may have gone already: start no load for it.
                    if tokio::time::Instant::now() >= deadline {
                        return Err(Status::deadline_exceeded("no slot before the deadline"));
                    }
                    if let Some(started) = started {
                        started.notify_one();
                    }
                    let entry = entry.clone();
                    // A panic is an error of this workspace only.
                    blocking(move || {
                        let _slot = slot;
                        workspace_info(&daemon, &entry, None)
                    })
                    .await
                })
                .await
                .unwrap_or_else(|_| {
                    Err(Status::deadline_exceeded(format!(
                        "not loaded within {timeout:?}"
                    )))
                });
                (index, entry, info)
            }
        };
        let mut infos: Vec<_> =
            futures::future::join_all(repositories.into_iter().map(|workspaces| async {
                let mut workspaces = workspaces.into_iter();
                let started = Arc::new(tokio::sync::Notify::new());
                let mut first = std::pin::pin!(load(
                    workspaces.next().expect("a repository has a workspace"),
                    Some(started.clone())
                ));
                // A hung first workspace mustn't hide the others. The head
                // start runs from the first load's start, not from its wait
                // for a slot.
                let head_start = async {
                    started.notified().await;
                    tokio::time::sleep(first_load_head_start).await;
                };
                let others = workspaces.map(|workspace| load(workspace, None));
                let (first, mut infos) = tokio::select! {
                    first = first.as_mut() => (first, futures::future::join_all(others).await),
                    () = head_start => {
                        futures::future::join(first, futures::future::join_all(others)).await
                    }
                };
                infos.push(first);
                infos
            }))
            .await
            .into_iter()
            .flatten()
            .collect();
        infos.sort_by_key(|(index, ..)| *index);
        let mut workspaces = vec![];
        for (_, entry, info) in infos {
            match info {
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
        Ok(Response::new(v1alpha::ListWorkspacesResponse {
            workspaces,
        }))
    }

    async fn read_tree(
        &self,
        request: Request<v1alpha::ReadTreeRequest>,
    ) -> Result<Response<v1alpha::ReadTreeResponse>, Status> {
        self.0.stats.vfs_request(VfsRequest::ReadTree);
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
            read_tree_entries(&daemon, &store, path, &tree_id, READ_TREE_LOOKUP_BUDGET)
                .map_err(backend_status)
        })
        .await?;
        Ok(Response::new(v1alpha::ReadTreeResponse {
            entries: Arc::unwrap_or_clone(entries),
            next_page_token: String::new(),
        }))
    }

    async fn stat_file(
        &self,
        request: Request<v1alpha::StatFileRequest>,
    ) -> Result<Response<v1alpha::StatFileResponse>, Status> {
        self.0.stats.vfs_request(VfsRequest::StatFile);
        let request = request.into_inner();
        let daemon = self.0.clone();
        let source = blocking(move || {
            let path = parse_repo_path(&request.repo_path)?;
            let id = FileId::new(required_id(request.file_id, "file_id")?);
            let store = store_of(&daemon, request.workspace.as_ref())?;
            Ok(Source {
                daemon,
                store,
                path,
                id,
            })
        })
        .await?;
        // Only a jj-server file's size may need the content cache.
        if source.store.backend_impl::<JjServerBackend>().is_some() {
            self.0.vfs.content_cache_opened().await;
        }
        let lookup = blocking({
            let source = source.clone();
            move || stat_lookup(&source)
        })
        .await?;
        let size = stat_size(&source, lookup).await?;
        Ok(Response::new(v1alpha::StatFileResponse { size }))
    }

    async fn read_file(
        &self,
        request: Request<v1alpha::ReadFileRequest>,
    ) -> Result<Response<Self::ReadFileStream>, Status> {
        self.0.stats.vfs_request(VfsRequest::ReadFile);
        let request = request.into_inner();
        let daemon = self.0.clone();
        let (offset, length) = (request.offset, request.length);
        let (source, route) = blocking(move || {
            let path = parse_repo_path(&request.repo_path)?;
            let id = FileId::new(required_id(request.file_id, "file_id")?);
            let store = store_of(&daemon, request.workspace.as_ref())?;
            let source = Source {
                daemon,
                store,
                path,
                id,
            };
            let route = route_now(&source)?;
            Ok((source, route))
        })
        .await?;
        let route = match route {
            Some(route) => route,
            // A read whose route may need the content cache, while it opens.
            None => {
                self.0.vfs.content_cache_opened().await;
                blocking({
                    let source = source.clone();
                    move || cache_route(&source)
                })
                .await?
            }
        };
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        if let Some(route) = route {
            tokio::spawn(
                serve_cached(route, source, offset, length, tx)
                    .instrument(tracing::Span::current()),
            );
            return Ok(Response::new(ReceiverStream::new(rx)));
        }
        // A small Git file, or another backend: read from the store.
        tokio::task::spawn_blocking(crate::telemetry::in_current_span(move || {
            serve_store(source, offset, length, &tx);
        }));
        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn write_file(
        &self,
        request: Request<Streaming<v1alpha::WriteFileRequest>>,
    ) -> Result<Response<v1alpha::WriteFileResponse>, Status> {
        self.0.stats.vfs_request(VfsRequest::WriteFile);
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
        let uploads = self.0.vfs.uploads();
        let (file_id, size) =
            write_upload(store, path, &uploads, &mut inbound, UPLOAD_IDLE_TIMEOUT).await?;
        self.0.vfs.cache_size(file_id.clone(), size);
        Ok(Response::new(v1alpha::WriteFileResponse {
            file_id: file_id.to_bytes(),
        }))
    }

    async fn read_symlink(
        &self,
        request: Request<v1alpha::ReadSymlinkRequest>,
    ) -> Result<Response<v1alpha::ReadSymlinkResponse>, Status> {
        self.0.stats.vfs_request(VfsRequest::ReadSymlink);
        let request = request.into_inner();
        let daemon = self.0.clone();
        let target = blocking(move || {
            let path = parse_repo_path(&request.repo_path)?;
            let id = SymlinkId::new(required_id(request.symlink_id, "symlink_id")?);
            let store = store_of(&daemon, request.workspace.as_ref())?;
            read_symlink(&daemon, &store, &path, &id).map_err(backend_status)
        })
        .await?;
        Ok(Response::new(v1alpha::ReadSymlinkResponse { target }))
    }

    async fn write_symlink(
        &self,
        request: Request<v1alpha::WriteSymlinkRequest>,
    ) -> Result<Response<v1alpha::WriteSymlinkResponse>, Status> {
        self.0.stats.vfs_request(VfsRequest::WriteSymlink);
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

/// Logs `message` the first time this jj-daemon sees it: the registry is
/// read on every `ListWorkspaces`, and a bad entry would be logged each time.
fn log_once(message: String) {
    static LOGGED: std::sync::Mutex<std::collections::BTreeSet<String>> =
        std::sync::Mutex::new(std::collections::BTreeSet::new());
    let mut logged = LOGGED.lock().unwrap_or_else(|err| err.into_inner());
    if !logged.contains(&message) {
        eprintln!("jj-daemon: {message}");
        logged.insert(message);
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod server_tests;
