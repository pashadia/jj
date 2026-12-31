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

//! A poll of a repository stored in jj-server, against a fake jj-server that
//! counts what it is asked: one `GetOpHeads`, no `ReconcileOpHeads`, and
//! the writes a command staged stay staged.

#![allow(
    clippy::result_large_err,
    reason = "the fake implements tonic's generated service trait, which fixes the error type"
)]

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use jj_lib::op_store::OperationId;
use jj_lib::repo::RepoLoader;
use jj_server_common::op_store::op_store_service_server::OpStoreService;
use jj_server_common::op_store::op_store_service_server::OpStoreServiceServer;
use jj_server_common::op_store::*;
use jj_server_lib::op_heads_store::JjServerOpHeadsStore;
use jj_server_lib::util::JjServerConfig;
use tonic_jj_server::Request;
use tonic_jj_server::Response;
use tonic_jj_server::Status as ServerStatus;

use super::Source;
use super::poll;
use crate::vfs::testutil::Harness;

/// The operation head the fake serves.
const HEAD: [u8; jj_server_common::OPERATION_ID_LENGTH] =
    [0x11; jj_server_common::OPERATION_ID_LENGTH];

/// The operation the working copy records.
const RECORDED: [u8; jj_server_common::OPERATION_ID_LENGTH] =
    [0x22; jj_server_common::OPERATION_ID_LENGTH];

/// An `OpStoreService` with one operation head that counts its calls.
#[derive(Default)]
struct FakeOpStore {
    get_op_heads: AtomicUsize,
    reconcile_op_heads: AtomicUsize,
    /// Every call that writes: operations, views, heads.
    writes: AtomicUsize,
    /// Set: GetOpHeads never answers, as a frozen jj-server.
    hang: AtomicBool,
}

fn unused<T>() -> Result<Response<T>, ServerStatus> {
    Err(ServerStatus::unimplemented("not used by these tests"))
}

impl FakeOpStore {
    fn write<T>(&self) -> Result<Response<T>, ServerStatus> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        Err(ServerStatus::unimplemented("this fake takes no writes"))
    }
}

#[tonic_jj_server::async_trait]
impl OpStoreService for FakeOpStore {
    async fn read_operation(
        &self,
        _: Request<ReadOperationRequest>,
    ) -> Result<Response<ReadOperationResponse>, ServerStatus> {
        unused()
    }
    async fn write_operation(
        &self,
        _: Request<WriteOperationRequest>,
    ) -> Result<Response<WriteOperationResponse>, ServerStatus> {
        self.write()
    }
    async fn resolve_operation_prefix(
        &self,
        _: Request<ResolveOperationPrefixRequest>,
    ) -> Result<Response<ResolveOperationPrefixResponse>, ServerStatus> {
        unused()
    }
    async fn read_view(
        &self,
        _: Request<ReadViewRequest>,
    ) -> Result<Response<ReadViewResponse>, ServerStatus> {
        unused()
    }
    async fn write_view(
        &self,
        _: Request<WriteViewRequest>,
    ) -> Result<Response<WriteViewResponse>, ServerStatus> {
        self.write()
    }
    async fn get_op_heads(
        &self,
        _: Request<GetOpHeadsRequest>,
    ) -> Result<Response<GetOpHeadsResponse>, ServerStatus> {
        self.get_op_heads.fetch_add(1, Ordering::SeqCst);
        if self.hang.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        Ok(Response::new(GetOpHeadsResponse {
            op_head_ids: vec![HEAD.to_vec()],
        }))
    }
    async fn update_op_heads(
        &self,
        _: Request<UpdateOpHeadsRequest>,
    ) -> Result<Response<UpdateOpHeadsResponse>, ServerStatus> {
        self.write()
    }
    async fn reconcile_op_heads(
        &self,
        _: Request<ReconcileOpHeadsRequest>,
    ) -> Result<Response<ReconcileOpHeadsResponse>, ServerStatus> {
        self.reconcile_op_heads.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(ReconcileOpHeadsResponse {
            op_head: HEAD.to_vec(),
            client_resolution_required: false,
            current_op_head_ids: vec![HEAD.to_vec()],
        }))
    }
    async fn publish_operation(
        &self,
        _: Request<PublishOperationRequest>,
    ) -> Result<Response<PublishOperationResponse>, ServerStatus> {
        self.write()
    }
}

/// A fake jj-server and a watcher's source on it: the harness's stores,
/// with jj-server's operation-heads store as jj-daemon loads it (on the
/// process-wide write batcher of the repository), and a backing workspace
/// whose store config names the fake.
struct OnFake {
    harness: Harness,
    fake: Arc<FakeOpStore>,
    config: JjServerConfig,
    source: Arc<Source>,
    _backing: tempfile::TempDir,
}

async fn on_fake() -> OnFake {
    let harness = Harness::new().await;
    let fake = Arc::new(FakeOpStore::default());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let incoming =
        tonic_jj_server::transport::server::TcpIncoming::from_listener(listener, true, None)
            .unwrap();
    tokio::spawn(
        tonic_jj_server::transport::Server::builder()
            .add_service(OpStoreServiceServer::from_arc(Arc::clone(&fake)))
            .serve_with_incoming(incoming),
    );
    let config = JjServerConfig {
        server_url: url,
        repo_id: "repo-1".to_owned(),
        project_id: Some("proj-1".to_owned()),
    };

    let backing = tempfile::Builder::new()
        .prefix("jjd-heads-")
        .tempdir_in("/tmp")
        .unwrap();
    let store = backing.path().join(".jj").join("repo").join("store");
    std::fs::create_dir_all(&store).unwrap();
    config.save_to_store(&store).unwrap();
    let state = backing.path().join(".jj").join("working_copy");
    std::fs::create_dir_all(&state).unwrap();
    std::fs::write(
        state.join("vfs_state.toml"),
        format!(
            "operation_id = \"{}\"\n",
            jj_lib::hex_util::encode_hex(&RECORDED)
        ),
    )
    .unwrap();

    let loaded = crate::vfs::loaded(harness.daemon(), &harness.workspace).unwrap();
    let local = &loaded.repo_loader;
    let op_heads_store =
        JjServerOpHeadsStore::new(config.repo_id.clone(), config.server_url.clone())
            .with_write_batcher(jj_server_lib::write_batcher::shared_write_batcher(
                &config.server_url,
                config.effective_project_id(),
                &config.repo_id,
            ));
    let repo_loader = RepoLoader::new(
        local.settings().clone(),
        local.store().clone(),
        local.workspace_store().clone(),
        local.op_store().clone(),
        Arc::new(op_heads_store),
        local.index_store().clone(),
        local.submodule_store().clone(),
    );
    let source = Arc::new(Source::new(repo_loader, backing.path()).unwrap());
    OnFake {
        harness,
        fake,
        config,
        source,
        _backing: backing,
    }
}

impl OnFake {
    /// One poll, as the watcher runs it.
    async fn poll(&self) -> Result<super::Observed, String> {
        let daemon = self.harness.daemon().clone();
        let key = crate::vfs::key_of(&self.harness.workspace);
        let source = self.source.clone();
        let task = tokio::task::spawn_blocking(move || poll(&daemon, &key, Some(source)));
        tokio::time::timeout(Duration::from_secs(30), task)
            .await
            .expect("the poll returns")
            .unwrap()
            .map(|(_, observed)| observed)
    }
}

/// A poll of a jj-server repository reads the heads with one `GetOpHeads`
/// and asks for no reconcile, which can make jj-server lock, load and write
/// the repository.
#[tokio::test(flavor = "multi_thread")]
async fn test_poll_of_a_server_repository_reads_heads_without_reconciling() {
    let on = on_fake().await;

    let observed = on.poll().await.unwrap();

    assert_eq!(observed.heads, vec![OperationId::from_bytes(&HEAD)]);
    assert_eq!(observed.recorded, OperationId::from_bytes(&RECORDED));
    assert_eq!(on.fake.reconcile_op_heads.load(Ordering::SeqCst), 0);
    assert_eq!(on.fake.get_op_heads.load(Ordering::SeqCst), 1);
    assert_eq!(on.fake.writes.load(Ordering::SeqCst), 0);
}

/// A poll while a command has writes staged leaves them staged: the
/// command sends them when it is ready, and the poll neither sends a
/// half-built batch nor waits for the batch's flush.
#[tokio::test(flavor = "multi_thread")]
async fn test_poll_of_a_server_repository_leaves_staged_writes_staged() {
    let on = on_fake().await;
    let batcher = jj_server_lib::write_batcher::shared_write_batcher(
        &on.config.server_url,
        on.config.effective_project_id(),
        &on.config.repo_id,
    );
    batcher.stage_view(vec![0x33; 16], View::default());
    assert!(batcher.has_pending_writes());

    let polled = on.poll().await;

    assert_eq!(on.fake.writes.load(Ordering::SeqCst), 0);
    assert!(batcher.has_pending_writes());
    assert_eq!(polled.unwrap().heads, vec![OperationId::from_bytes(&HEAD)]);
}

/// A jj-server that takes GetOpHeads and never answers: the read gives up
/// on its own, so that it doesn't hold the watcher's one reading slot
/// until HTTP/2 keepalive drops the connection.
#[tokio::test(flavor = "multi_thread")]
async fn test_read_op_heads_of_a_frozen_server_gives_up() {
    let on = on_fake().await;
    on.fake.hang.store(true, Ordering::SeqCst);
    let config = on.config.clone();

    // A short deadline, not HEAD_READ_TIMEOUT: the test checks that the read
    // gives up at the deadline it is given. It also covers the connection, so
    // it leaves room for a slow start on a loaded machine.
    let deadline = Duration::from_secs(2);
    let started = std::time::Instant::now();
    let read = tokio::task::spawn_blocking(move || crate::server::read_op_heads(&config, deadline));

    let read = tokio::time::timeout(Duration::from_secs(10), read).await;
    assert!(
        read.expect("the read returns within 10 s")
            .unwrap()
            .is_err()
    );
    assert!(started.elapsed() >= deadline, "{:?}", started.elapsed());
    assert_eq!(on.fake.get_op_heads.load(Ordering::SeqCst), 1);
}
