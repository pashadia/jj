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

//! Test harness for the VFS protocol: a jj-daemon with one VFS workspace,
//! `repo-1/default`, backed by a new local repository, serving the protocol
//! on a Unix socket, and gRPC clients for it.

use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use jj_lib::backend::TreeValue;
use jj_lib::commit::Commit;
use jj_lib::config::ConfigLayer;
use jj_lib::config::ConfigSource;
use jj_lib::config::StackedConfig;
use jj_lib::merged_tree::MergedTree;
use jj_lib::merged_tree_builder::MergedTreeBuilder;
use jj_lib::ref_name::WorkspaceName;
use jj_lib::repo::ReadonlyRepo;
use jj_lib::repo::Repo as _;
use jj_lib::repo::RepoLoader;
use jj_lib::repo_path::RepoPathBuf;
use jj_lib::settings::UserSettings;
use jj_lib::store::Store;
use jj_lib::workspace::Workspace;
use jjfsd_proto::v1alpha;
use jjfsd_proto::v1alpha::vfs_objects_client::VfsObjectsClient;
use pollster::FutureExt as _;
use tokio::net::UnixListener;
use tokio::sync::Notify;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::transport::Channel;
use tonic::transport::Endpoint;

use crate::service::Daemon;
use crate::service::Services;

/// The test user's configuration.
const USER_CONFIG: &str = r#"
user.name = "Test User"
user.email = "test.user@example.com"
operation.username = "test-username"
operation.hostname = "host.example.com"
debug.randomness-seed = 42
debug.commit-timestamp = "2001-02-03T04:05:06+07:00"
debug.operation-timestamp = "2001-02-03T04:05:06+07:00"
"#;

/// One entry of a test tree.
pub(crate) enum Content<'a> {
    /// A regular file.
    File(&'a [u8]),
    /// An executable file.
    Executable(&'a [u8]),
    /// A symlink with this target.
    Symlink(&'a str),
}

/// A jj-daemon serving the VFS protocol for workspace `repo-1/default`.
pub(crate) struct Harness {
    pub services: Services,
    pub socket: PathBuf,
    /// The backing workspace, canonical.
    pub backing: PathBuf,
    _temp_dir: tempfile::TempDir,
    pub workspace: v1alpha::WorkspaceRef,
    /// One loader, so that every tree the test writes is in the same `Store`.
    repo_loader: RepoLoader,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
}

impl Harness {
    /// Starts a jj-daemon with an empty backing repository.
    pub async fn new() -> Self {
        let temp_dir = tempfile::Builder::new()
            .prefix("jjd-vfs-")
            .tempdir_in("/tmp")
            .unwrap();
        let backing = temp_dir.path().join("backing");
        let mount = temp_dir.path().join("mount");
        std::fs::create_dir(&backing).unwrap();
        std::fs::create_dir(&mount).unwrap();
        std::fs::write(temp_dir.path().join("config.toml"), USER_CONFIG).unwrap();
        let (workspace, _) = Workspace::init_simple(&settings(), &backing, WorkspaceName::DEFAULT)
            .block_on()
            .unwrap();
        let repo_loader = workspace.repo_loader().clone();
        let registry_path = temp_dir.path().join("workspaces.toml");
        crate::workspace_add::run_vfs(
            &crate::workspace_add::WorkspaceAddVfsArgs {
                repository_id: "repo-1".to_owned(),
                workspace_name: "default".to_owned(),
                mount: mount.clone(),
                backing: Some(backing.clone()),
            },
            &registry_path,
        )
        .unwrap();
        let daemon = Daemon::new(
            Arc::new(Notify::new()),
            temp_dir.path().join("transactions"),
            registry_path,
        )
        .unwrap();
        daemon.vfs.set_environment(HashMap::from([
            (
                "HOME".to_owned(),
                temp_dir.path().join("home").to_str().unwrap().to_owned(),
            ),
            (
                "JJ_CONFIG".to_owned(),
                temp_dir
                    .path()
                    .join("config.toml")
                    .to_str()
                    .unwrap()
                    .to_owned(),
            ),
        ]));
        let services = Services(Arc::new(daemon));
        let socket = temp_dir.path().join("daemon.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let router = tonic::transport::Server::builder()
            .add_service(super::objects::server(services.clone()));
        tokio::spawn(router.serve_with_incoming_shutdown(
            UnixListenerStream::new(listener),
            async {
                stopped.await.ok();
            },
        ));
        Self {
            backing: dunce::canonicalize(&backing).unwrap(),
            _temp_dir: temp_dir,
            services,
            socket,
            workspace: v1alpha::WorkspaceRef {
                repository_id: "repo-1".to_owned(),
                workspace_name: "default".to_owned(),
            },
            repo_loader,
            stop: Some(stop),
        }
    }

    /// The daemon state.
    pub fn daemon(&self) -> &Arc<Daemon> {
        &self.services.0
    }

    /// A connection to the socket.
    pub async fn channel(&self) -> Channel {
        connect(&self.socket).await
    }

    /// A `VfsObjects` client.
    pub async fn objects(&self) -> VfsObjectsClient<Channel> {
        VfsObjectsClient::new(self.channel().await)
            .max_decoding_message_size(jjfsd_proto::MAX_MESSAGE_BYTES)
    }

    /// jj-daemon's cached entry of the workspace, as a command would get it.
    pub fn cache_entry(&self) -> Arc<crate::engine::WorkspaceEntry> {
        let entry = super::registry_entry(self.daemon(), &self.workspace).unwrap();
        let invocation = super::background_invocation(self.daemon(), &entry).unwrap();
        self.daemon().workspaces.get(&invocation).unwrap()
    }

    /// The backing repository at head, loaded independently of jj-daemon.
    pub fn repo(&self) -> Arc<ReadonlyRepo> {
        self.repo_loader
            .load_at_head(Some(WorkspaceName::DEFAULT))
            .block_on()
            .unwrap()
    }

    /// The working-copy commit of `default` at head.
    pub fn wc_commit(&self) -> Commit {
        let repo = self.repo();
        let id = repo
            .view()
            .get_wc_commit_id(WorkspaceName::DEFAULT)
            .unwrap()
            .clone();
        repo.store().get_commit(&id).unwrap()
    }

    /// Writes `tree` as the tree of `default`'s working-copy commit, as a
    /// published operation of its own.
    pub fn set_wc_tree(&self, tree: MergedTree) -> Commit {
        let repo = self.repo();
        let wc = self.wc_commit();
        let mut tx = repo.start_transaction();
        let commit = async {
            tx.repo_mut()
                .rewrite_commit(&wc)
                .await
                .set_tree(tree)
                .write()
                .await
        }
        .block_on()
        .unwrap();
        tx.repo_mut().rebase_descendants().block_on().unwrap();
        tx.commit("test: set the working-copy tree")
            .block_on()
            .unwrap();
        commit
    }

    /// Writes `files` as the tree of `default`'s working-copy commit.
    pub fn set_wc_files(&self, files: &[(&str, Content<'_>)]) -> Commit {
        let tree = write_tree(&self.repo().store().clone(), files);
        self.set_wc_tree(tree)
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            stop.send(()).ok();
        }
    }
}

/// Connects to a jj-daemon socket.
pub(crate) async fn connect(socket: &Path) -> Channel {
    let socket = socket.to_owned();
    Endpoint::from_static("http://jj-daemon.invalid")
        .connect_with_connector(tower::service_fn(move |_| {
            let socket = socket.clone();
            async move {
                Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(
                    tokio::net::UnixStream::connect(socket).await?,
                ))
            }
        }))
        .await
        .unwrap()
}

/// The test user's settings.
pub(crate) fn settings() -> UserSettings {
    let mut config = StackedConfig::with_defaults();
    config.add_layer(ConfigLayer::parse(ConfigSource::User, USER_CONFIG).unwrap());
    UserSettings::from_config_and_home_dir(config, None).unwrap()
}

/// Writes a tree with `files` to `store`.
pub(crate) fn write_tree(store: &Arc<Store>, files: &[(&str, Content<'_>)]) -> MergedTree {
    async {
        let mut builder = MergedTreeBuilder::new(store.empty_merged_tree());
        for (path, content) in files {
            let path = RepoPathBuf::from_internal_string(*path).unwrap();
            let value = match content {
                Content::File(bytes) | Content::Executable(bytes) => TreeValue::File {
                    id: store.write_file(&path, &mut &bytes[..]).await.unwrap(),
                    executable: matches!(content, Content::Executable(_)),
                    copy_id: jj_lib::backend::CopyId::placeholder(),
                },
                Content::Symlink(target) => {
                    TreeValue::Symlink(store.write_symlink(&path, target).await.unwrap())
                }
            };
            builder.set_or_remove(path, Some(value));
        }
        builder.write_tree().await.unwrap()
    }
    .block_on()
}
