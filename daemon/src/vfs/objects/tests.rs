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

//! `VfsObjects` over gRPC, against a local backing repository.

use std::time::Duration;

use jj_daemon_api::debug_v1alpha::debug_service_client::DebugServiceClient;
use jj_lib::backend::TreeId;
use jj_lib::conflict_labels::ConflictLabels;
use jj_lib::merge::Merge;
use jj_lib::merged_tree::MergedTree;
use jj_lib::object_id::ObjectId as _;
use jj_lib::repo::Repo as _;
use jjfsd_proto::v1alpha;
use jjfsd_proto::v1alpha::tree_entry::Kind;
use jjfsd_proto::v1alpha::vfs_objects_client::VfsObjectsClient;
use pollster::FutureExt as _;
use tonic::Code;
use tonic::transport::Channel;

use crate::vfs::testutil::Content;
use crate::vfs::testutil::Harness;
use crate::vfs::testutil::OpHeadsFault;
use crate::vfs::testutil::write_tree;

/// The root tree of the harness's workspace, from `ListWorkspaces`.
async fn root_tree(client: &mut VfsObjectsClient<Channel>) -> Vec<u8> {
    let response = client
        .list_workspaces(v1alpha::ListWorkspacesRequest::default())
        .await
        .unwrap()
        .into_inner();
    let [info] = response.workspaces.as_slice() else {
        panic!("expected one workspace: {response:?}");
    };
    info.root_tree_id.clone()
}

async fn read_tree(
    harness: &Harness,
    client: &mut VfsObjectsClient<Channel>,
    repo_path: &str,
    tree_id: &[u8],
) -> Vec<v1alpha::TreeEntry> {
    client
        .read_tree(v1alpha::ReadTreeRequest {
            workspace: Some(harness.workspace.clone()),
            repo_path: repo_path.to_owned(),
            tree_id: tree_id.to_vec(),
            page_token: String::new(),
            page_size: 0,
        })
        .await
        .unwrap()
        .into_inner()
        .entries
}

async fn read_file(
    harness: &Harness,
    client: &mut VfsObjectsClient<Channel>,
    file_id: &[u8],
    offset: u64,
    length: Option<u64>,
) -> Vec<Vec<u8>> {
    let mut stream = client
        .read_file(v1alpha::ReadFileRequest {
            workspace: Some(harness.workspace.clone()),
            repo_path: "file".to_owned(),
            file_id: file_id.to_vec(),
            offset,
            length,
        })
        .await
        .unwrap()
        .into_inner();
    let mut chunks = vec![];
    while let Some(chunk) = stream.message().await.unwrap() {
        chunks.push(chunk.data);
    }
    chunks
}

async fn write_file(
    harness: &Harness,
    client: &mut VfsObjectsClient<Channel>,
    chunks: &[&[u8]],
) -> Vec<u8> {
    let mut messages = vec![v1alpha::WriteFileRequest {
        msg: Some(v1alpha::write_file_request::Msg::Header(
            v1alpha::WriteFileHeader {
                workspace: Some(harness.workspace.clone()),
                repo_path: "dir/new".to_owned(),
                length: None,
            },
        )),
    }];
    messages.extend(chunks.iter().map(|chunk| v1alpha::WriteFileRequest {
        msg: Some(v1alpha::write_file_request::Msg::Data(chunk.to_vec())),
    }));
    client
        .write_file(tokio_stream::iter(messages))
        .await
        .unwrap()
        .into_inner()
        .file_id
}

fn file_of(entry: &v1alpha::TreeEntry) -> &v1alpha::FileEntry {
    match &entry.kind {
        Some(Kind::File(file)) => file,
        other => panic!("{} is not a file: {other:?}", entry.name),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_hello() {
    let harness = Harness::new().await;
    let mut client = harness.objects().await;
    let response = client
        .hello(v1alpha::HelloRequest {
            version: Some(v1alpha::ProtocolVersion { major: 1, minor: 7 }),
            features: vec!["unknown".to_owned()],
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(response.version, Some(jjfsd_proto::PROTOCOL_VERSION));
    let status = client
        .hello(v1alpha::HelloRequest {
            version: Some(v1alpha::ProtocolVersion { major: 2, minor: 0 }),
            features: vec![],
        })
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_list_workspaces() {
    let harness = Harness::new().await;
    let commit = harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut client = harness.objects().await;
    let response = client
        .list_workspaces(v1alpha::ListWorkspacesRequest::default())
        .await
        .unwrap()
        .into_inner();
    let repo = harness.repo();
    assert_eq!(
        response.workspaces,
        vec![v1alpha::WorkspaceInfo {
            workspace: Some(harness.workspace.clone()),
            root_tree_id: commit.tree().tree_ids().as_resolved().unwrap().to_bytes(),
            operation_id: repo.op_id().to_bytes(),
        }]
    );
}

/// jjfsd starts while the repository has two operation heads, as after two
/// commands in another workspace that ran at once. Loading at head merges
/// them and rebases a commit, which is signed: with the client's
/// environment, or the fake gpg fails and jjfsd can't start.
#[tokio::test(flavor = "multi_thread")]
async fn test_list_workspaces_signs_a_merge_of_heads_with_the_clients_environment() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    // Before the workspace is first loaded, which reads the configuration.
    let gnupghome = harness.sign_with_client_gnupghome();
    let repo = harness.repo();
    let wc = harness.wc_commit();
    // One head describes `@`, the other adds a commit on it.
    let mut described = repo.start_transaction();
    async {
        described
            .repo_mut()
            .rewrite_commit(&wc)
            .await
            .set_description("described")
            .write()
            .await
    }
    .block_on()
    .unwrap();
    described
        .repo_mut()
        .rebase_descendants()
        .block_on()
        .unwrap();
    described.commit("test: describe @").block_on().unwrap();
    let mut added = repo.start_transaction();
    let child = added
        .repo_mut()
        .new_commit(vec![wc.id().clone()], wc.tree())
        .write()
        .block_on()
        .unwrap();
    added.commit("test: add a commit on @").block_on().unwrap();
    assert!(!gnupghome.join("env").exists(), "nothing was signed yet");

    let mut client = harness.objects().await;
    // A workspace that can't be loaded is left out of the list.
    assert_eq!(root_tree(&mut client).await, {
        let tree = wc.tree();
        tree.tree_ids().as_resolved().unwrap().to_bytes()
    });
    let repo = harness.repo();
    let rebased = repo
        .view()
        .heads()
        .iter()
        .map(|id| repo.store().get_commit(id).unwrap())
        .find(|commit| commit.change_id() == child.change_id())
        .expect("the added commit is a head");
    assert_ne!(rebased.id(), child.id(), "the merge rebased it");
    assert!(rebased.is_signed(), "the rebased commit is signed");
    let seen = std::fs::read_to_string(gnupghome.join("env")).unwrap();
    assert!(
        seen.contains(&format!("GNUPGHOME={}\n", gnupghome.display())),
        "{seen}"
    );
}

/// Registers VFS workspace `name` of repository `repository` (beside the
/// harness's own) and has jj-daemon load it with `repo_loader`, as the
/// harness's jj workspace `backing_name`.
fn add_workspace(
    harness: &Harness,
    repository: &str,
    name: &str,
    repo_loader: jj_lib::repo::RepoLoader,
    backing_name: &str,
) -> v1alpha::WorkspaceRef {
    let workspace = v1alpha::WorkspaceRef {
        repository_id: repository.to_owned(),
        workspace_name: name.to_owned(),
    };
    if workspace != harness.workspace {
        let registry_path = &harness.daemon().registry_path;
        let dir = registry_path.parent().unwrap();
        crate::registry::add(
            registry_path,
            &crate::registry::Entry {
                repository_id: workspace.repository_id.clone(),
                workspace_name: workspace.workspace_name.clone(),
                backing_root: dir.join(format!("backing-{repository}-{name}")),
                client_root: dir.join(format!("mount-{repository}-{name}")),
                kind: crate::registry::Kind::Vfs,
            },
        )
        .unwrap();
    }
    harness.daemon().vfs.loaded.lock().unwrap().insert(
        crate::vfs::key_of(&workspace),
        std::sync::Arc::new(crate::vfs::Loaded {
            repo_loader,
            workspace_name: jj_lib::ref_name::WorkspaceNameBuf::from(backing_name),
        }),
    );
    workspace
}

/// The workspaces `ListWorkspaces` lists, and how long it took.
async fn listed_workspaces(harness: &Harness) -> (Vec<v1alpha::WorkspaceRef>, Duration) {
    let mut client = harness.objects().await;
    let start = std::time::Instant::now();
    let response = client
        .list_workspaces(v1alpha::ListWorkspacesRequest::default())
        .await
        .unwrap()
        .into_inner();
    let listed = response
        .workspaces
        .into_iter()
        .map(|info| info.workspace.unwrap())
        .collect();
    (listed, start.elapsed())
}

/// The workspaces of a repository load at once, after its first, in
/// registry order, without the one that fails.
#[tokio::test(flavor = "multi_thread")]
async fn test_list_workspaces_loads_workspaces_concurrently() {
    const COUNT: usize = 8;
    const BROKEN: usize = 3;
    let harness = Harness::new().await;
    // All but the first and the broken one wait for each other.
    let overlap = crate::vfs::testutil::Overlap::new(COUNT - 2, Duration::from_secs(2));
    let workspaces: Vec<_> = (0..COUNT)
        .map(|i| {
            let fault = match i {
                0 => vec![],
                BROKEN => vec![OpHeadsFault::Fail],
                _ => vec![OpHeadsFault::Overlap(overlap.clone())],
            };
            let name = if i == 0 {
                "default".to_owned()
            } else {
                format!("ws-{i}")
            };
            add_workspace(
                &harness,
                "repo-1",
                &name,
                harness.repo_loader_with_op_heads_faults(fault),
                "default",
            )
        })
        .collect();
    let (listed, _) = listed_workspaces(&harness).await;
    let mut expected = workspaces.clone();
    expected.remove(BROKEN);
    assert_eq!(listed, expected);
    assert_eq!(overlap.most(), COUNT - 2);
}

/// A workspace that panics while loading is left out; the others are
/// listed.
#[tokio::test(flavor = "multi_thread")]
async fn test_list_workspaces_leaves_out_a_panicking_workspace() {
    let harness = Harness::new().await;
    let default = add_workspace(
        &harness,
        "repo-1",
        "default",
        harness.repo_loader_with_op_heads_faults(vec![]),
        "default",
    );
    add_workspace(
        &harness,
        "repo-2",
        "default",
        harness.repo_loader_with_op_heads_faults(vec![OpHeadsFault::Panic]),
        "default",
    );
    let (listed, _) = listed_workspaces(&harness).await;
    assert_eq!(listed, vec![default]);
}

/// A workspace whose store doesn't answer in time is left out, and the
/// others are listed before jjfsd's deadline, even those of its repository
/// that load after it.
#[tokio::test(flavor = "multi_thread")]
async fn test_list_workspaces_leaves_out_a_hung_workspace() {
    let harness = Harness::new().await;
    *harness.daemon().vfs.list_workspaces_timeout.lock().unwrap() = Some(Duration::from_secs(3));
    let hang = Duration::from_secs(5);
    add_workspace(
        &harness,
        "repo-1",
        "default",
        harness.repo_loader_with_op_heads_faults(vec![OpHeadsFault::Slow(hang)]),
        "default",
    );
    let other = add_workspace(
        &harness,
        "repo-1",
        "other",
        harness.repo_loader_with_op_heads_faults(vec![]),
        "default",
    );
    let (listed, elapsed) = listed_workspaces(&harness).await;
    assert_eq!(listed, vec![other]);
    assert!(elapsed < hang, "listing took {elapsed:?}");
}

/// A load that outlives its call keeps its slot: once hung loads hold every
/// slot, a later call starts no more loads and leaves its workspaces out,
/// until the hung loads end.
#[tokio::test(flavor = "multi_thread")]
async fn test_list_workspaces_hung_loads_keep_their_slots() {
    let harness = Harness::new().await;
    let timeout = Duration::from_secs(1);
    *harness.daemon().vfs.list_workspaces_timeout.lock().unwrap() = Some(timeout);
    let hang = timeout * 4;
    for i in 1..=super::LIST_WORKSPACES_CONCURRENCY {
        add_workspace(
            &harness,
            &format!("repo-{i}"),
            "default",
            harness.repo_loader_with_op_heads_faults(vec![OpHeadsFault::Slow(hang)]),
            "default",
        );
    }
    let start = std::time::Instant::now();
    let (listed, _) = listed_workspaces(&harness).await;
    assert_eq!(listed, vec![], "the hung loads are left out");
    let late = add_workspace(
        &harness,
        "repo-late",
        "default",
        harness.repo_loader_with_op_heads_faults(vec![]),
        "default",
    );
    let (listed, _) = listed_workspaces(&harness).await;
    assert!(
        start.elapsed() < hang,
        "the second call ended at {:?}",
        start.elapsed()
    );
    assert_eq!(listed, vec![], "no slot while the hung loads run");
    tokio::time::sleep(hang.saturating_sub(start.elapsed()) + timeout / 2).await;
    let (listed, _) = listed_workspaces(&harness).await;
    assert!(listed.contains(&late), "{listed:?}");
}

/// Two workspaces of a repository with divergent operation heads, on a
/// store whose op-heads lock locks nothing (as jj-server's), merge them
/// once: the second loads the first's merge. Loaded at once, each would
/// write a merge of its own (a merge records its workspace).
#[tokio::test(flavor = "multi_thread")]
async fn test_list_workspaces_merges_divergent_heads_once() {
    let harness = Harness::new().await;
    // The first load holds the heads for the overlap's wait, then merges. On
    // a busy machine that outlasts the default head start, and the second
    // load then merges too: only a hung first load should end it here.
    *harness.daemon().vfs.first_load_head_start.lock().unwrap() = Some(Duration::from_secs(6));
    let repo = harness.repo();
    let wc_id = harness.wc_commit().id().clone();
    // One side checks `default`'s commit out in workspace `other` too.
    let mut tx = repo.start_transaction();
    tx.repo_mut()
        .set_wc_commit(jj_lib::ref_name::WorkspaceNameBuf::from("other"), wc_id)
        .unwrap();
    tx.commit("test: one side").block_on().unwrap();
    repo.start_transaction()
        .commit("test: other side")
        .block_on()
        .unwrap();
    let op_heads = || {
        harness
            .repo_loader_with_op_heads_faults(vec![])
            .op_heads_store()
            .get_op_heads()
            .block_on()
            .unwrap()
    };
    assert_eq!(op_heads().len(), 2);
    // Both read the heads at the same time, if they load at once.
    let overlap = crate::vfs::testutil::Overlap::new(2, Duration::from_millis(300));
    let workspaces: Vec<_> = ["default", "other"]
        .into_iter()
        .map(|name| {
            add_workspace(
                &harness,
                "repo-1",
                name,
                harness.repo_loader_with_unlocked_op_heads(vec![OpHeadsFault::Overlap(
                    overlap.clone(),
                )]),
                name,
            )
        })
        .collect();
    let (listed, _) = listed_workspaces(&harness).await;
    assert_eq!(listed, workspaces);
    assert_eq!(op_heads().len(), 1);
}

/// A call for one workspace lists only it, and loads no other.
#[tokio::test(flavor = "multi_thread")]
async fn test_list_workspaces_for_one_workspace_loads_only_it() {
    let harness = Harness::new().await;
    // Counts the other workspaces' loads, without holding them.
    let others = crate::vfs::testutil::Overlap::new(1, Duration::ZERO);
    let mut wanted = None;
    for (repository, name) in [
        ("repo-1", "default"),
        ("repo-1", "other"),
        ("repo-2", "default"),
    ] {
        let fault = if name == "other" {
            vec![]
        } else {
            vec![OpHeadsFault::Overlap(others.clone())]
        };
        let workspace = add_workspace(
            &harness,
            repository,
            name,
            harness.repo_loader_with_op_heads_faults(fault),
            "default",
        );
        if name == "other" {
            wanted = Some(workspace);
        }
    }
    let mut client = harness.objects().await;
    let response = client
        .list_workspaces(v1alpha::ListWorkspacesRequest {
            workspace: wanted.clone(),
        })
        .await
        .unwrap()
        .into_inner();
    let listed: Vec<_> = response
        .workspaces
        .into_iter()
        .map(|info| info.workspace)
        .collect();
    assert_eq!(listed, vec![wanted]);
    assert_eq!(others.most(), 0);
}

/// A call for one workspace answers its load's error, and an empty list for
/// a workspace not served.
#[tokio::test(flavor = "multi_thread")]
async fn test_list_workspaces_for_one_workspace_answers_its_error_or_nothing() {
    let harness = Harness::new().await;
    let broken = add_workspace(
        &harness,
        "repo-1",
        "default",
        harness.repo_loader_with_op_heads_faults(vec![OpHeadsFault::Fail]),
        "default",
    );
    let mut client = harness.objects().await;
    let status = client
        .list_workspaces(v1alpha::ListWorkspacesRequest {
            workspace: Some(broken),
        })
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Internal, "{status:?}");
    let response = client
        .list_workspaces(v1alpha::ListWorkspacesRequest {
            workspace: Some(v1alpha::WorkspaceRef {
                repository_id: "repo-1".to_owned(),
                workspace_name: "missing".to_owned(),
            }),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(response.workspaces, vec![]);
}

/// Registers workspace `default` of `repo-1`, loaded with `op_heads` as its
/// operation-heads store.
fn add_workspace_with_op_heads(
    harness: &Harness,
    op_heads: std::sync::Arc<dyn jj_lib::op_heads_store::OpHeadsStore>,
) -> v1alpha::WorkspaceRef {
    let loader = harness.repo_loader_with_op_heads_store(op_heads);
    add_workspace(harness, "repo-1", "default", loader, "default")
}

/// A call for one workspace on a jj-server that accepts connections and
/// never answers (as during a jj-server restart) takes a shared slot and
/// answers `SERVER_UNAVAILABLE` by `ListWorkspaces`' deadline, counted from
/// the call, not from when it got its slot, and its load has ended. With
/// every slot taken, or no time left once it has one, it starts no load.
#[tokio::test(flavor = "multi_thread")]
async fn test_list_workspaces_for_one_workspace_on_a_hung_server() {
    let harness = Harness::new().await;
    let timeout = Duration::from_millis(1500);
    let set_timeout = |timeout| {
        *harness.daemon().vfs.list_workspaces_timeout.lock().unwrap() = Some(timeout);
    };
    let hung = add_workspace_with_op_heads(
        &harness,
        std::sync::Arc::new(jj_server_lib::op_heads_store::JjServerOpHeadsStore::new(
            "repo".to_owned(),
            format!("http://{}", crate::vfs::testutil::hung_server()),
        )),
    );
    let slots = harness.daemon().vfs.list_workspaces_slots.0.clone();
    let mut client = harness.objects().await;
    let mut list = async || {
        let start = std::time::Instant::now();
        let status = tokio::time::timeout(
            Duration::from_secs(5),
            client.list_workspaces(v1alpha::ListWorkspacesRequest {
                workspace: Some(hung.clone()),
            }),
        )
        .await
        .expect("no answer within 5 s")
        .unwrap_err();
        (status, start.elapsed())
    };
    let assert_unavailable_at_deadline = |status: &tonic::Status, elapsed: Duration| {
        assert_eq!(status.code(), Code::Unavailable, "{status:?}");
        assert_eq!(
            crate::vfs::testutil::reason_of(status),
            jj_daemon_api::reason::SERVER_UNAVAILABLE
        );
        assert!(
            elapsed >= timeout - Duration::from_millis(100)
                && elapsed < timeout + Duration::from_millis(400),
            "answered at {elapsed:?}"
        );
    };

    // No time left once it has its slot.
    set_timeout(Duration::ZERO);
    let (status, _) = list().await;
    assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}");
    set_timeout(timeout);

    let (status, elapsed) = list().await;
    assert_unavailable_at_deadline(&status, elapsed);
    assert_eq!(
        slots.available_permits(),
        super::LIST_WORKSPACES_CONCURRENCY,
        "the load still holds its slot"
    );

    // A slot freed halfway through leaves the rest of the deadline.
    let others = slots
        .clone()
        .acquire_many_owned(super::LIST_WORKSPACES_CONCURRENCY as u32 - 1)
        .await
        .unwrap();
    let last = slots.clone().acquire_owned().await.unwrap();
    tokio::spawn(async move {
        tokio::time::sleep(timeout / 2).await;
        drop(last);
    });
    let (status, elapsed) = list().await;
    assert_unavailable_at_deadline(&status, elapsed);

    // Every slot taken.
    let _last = slots.clone().acquire_owned().await.unwrap();
    let (status, elapsed) = list().await;
    assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}");
    assert!(
        elapsed < timeout + Duration::from_millis(400),
        "{elapsed:?}"
    );
    drop(others);
}

/// A call for one workspace whose first read of the operation heads finds
/// them divergent at once, and whose read again after taking the heads lock
/// gets no answer from jj-server: that read too ends by `ListWorkspaces`'
/// deadline with `SERVER_UNAVAILABLE`, releasing the slot, and nothing is
/// published.
#[tokio::test(flavor = "multi_thread")]
async fn test_list_workspaces_for_one_workspace_bounds_the_read_after_the_lock() {
    let harness = Harness::new().await;
    let timeout = Duration::from_secs(1);
    *harness.daemon().vfs.list_workspaces_timeout.lock().unwrap() = Some(timeout);
    let repo = harness.repo();
    for side in ["one", "other"] {
        repo.start_transaction()
            .commit(format!("test: {side} side"))
            .block_on()
            .unwrap();
    }
    let op_heads = || harness.op_heads_store().get_op_heads().block_on().unwrap();
    let sorted = |mut heads: Vec<_>| {
        heads.sort();
        heads
    };
    let divergent = sorted(op_heads());
    assert_eq!(divergent.len(), 2);
    // The first read answers the divergent heads; the next goes to a
    // jj-server that never answers.
    let hung = jj_server_lib::op_heads_store::JjServerOpHeadsStore::new(
        "repo".to_owned(),
        format!("http://{}", crate::vfs::testutil::hung_server()),
    );
    let workspace = add_workspace_with_op_heads(
        &harness,
        std::sync::Arc::new(crate::vfs::testutil::FaultyOpHeads::new(
            std::sync::Arc::new(hung),
            vec![OpHeadsFault::Stale(divergent.clone())],
            true,
        )),
    );
    let slots = harness.daemon().vfs.list_workspaces_slots.0.clone();
    let mut client = harness.objects().await;
    let start = std::time::Instant::now();
    let status = tokio::time::timeout(
        Duration::from_secs(5),
        client.list_workspaces(v1alpha::ListWorkspacesRequest {
            workspace: Some(workspace),
        }),
    )
    .await
    .expect("no answer within 5 s")
    .unwrap_err();
    let elapsed = start.elapsed();
    assert_eq!(status.code(), Code::Unavailable, "{status:?}");
    assert_eq!(
        crate::vfs::testutil::reason_of(&status),
        jj_daemon_api::reason::SERVER_UNAVAILABLE
    );
    assert!(
        elapsed >= timeout - Duration::from_millis(100)
            && elapsed < timeout + Duration::from_millis(400),
        "answered at {elapsed:?}"
    );
    assert_eq!(
        slots.available_permits(),
        super::LIST_WORKSPACES_CONCURRENCY,
        "the load still holds its slot"
    );
    assert_eq!(sorted(op_heads()), divergent, "something was published");
}

/// A call for one workspace in jj-server reads the operation heads by
/// `ListWorkspaces`' deadline, but a merge of divergent heads that is still
/// publishing at the deadline isn't cut off by it: it publishes, and the
/// call answers.
#[tokio::test(flavor = "multi_thread")]
async fn test_list_workspaces_for_one_workspace_finishes_a_merge_past_the_deadline() {
    let harness = Harness::new().await;
    let timeout = Duration::from_secs(1);
    *harness.daemon().vfs.list_workspaces_timeout.lock().unwrap() = Some(timeout);
    let repo = harness.repo();
    for side in ["one", "other"] {
        repo.start_transaction()
            .commit(format!("test: {side} side"))
            .block_on()
            .unwrap();
    }
    let op_heads = || harness.op_heads_store().get_op_heads().block_on().unwrap();
    assert_eq!(op_heads().len(), 2);
    let workspace = add_workspace_with_op_heads(
        &harness,
        std::sync::Arc::new(crate::vfs::testutil::SlowServerOpHeads {
            inner: harness.op_heads_store(),
            delay: Duration::ZERO,
            publish_delay: timeout * 3 / 2,
        }),
    );
    let mut client = harness.objects().await;
    let response = tokio::time::timeout(
        Duration::from_secs(8),
        client.list_workspaces(v1alpha::ListWorkspacesRequest {
            workspace: Some(workspace.clone()),
        }),
    )
    .await
    .expect("no answer within 8 s")
    .unwrap()
    .into_inner();
    let listed: Vec<_> = response
        .workspaces
        .into_iter()
        .map(|info| info.workspace)
        .collect();
    assert_eq!(listed, vec![Some(workspace)]);
    assert_eq!(op_heads().len(), 1);
}

/// The other workspaces of a repository wait for its first one from the
/// start of its load, not from its wait for a slot: with every slot taken
/// for longer than the head start, the two still don't load at once.
#[tokio::test(flavor = "multi_thread")]
async fn test_list_workspaces_head_start_counts_from_the_first_load() {
    let harness = Harness::new().await;
    let busy = super::FIRST_LOAD_HEAD_START * 2;
    for i in 1..=super::LIST_WORKSPACES_CONCURRENCY {
        add_workspace(
            &harness,
            &format!("repo-{i}"),
            "default",
            harness.repo_loader_with_op_heads_faults(vec![OpHeadsFault::Slow(busy)]),
            "default",
        );
    }
    // Both would read the heads at the same time, if they loaded at once.
    let overlap = crate::vfs::testutil::Overlap::new(2, Duration::from_millis(500));
    let queued: Vec<_> = ["default", "other"]
        .into_iter()
        .map(|name| {
            add_workspace(
                &harness,
                "repo-queued",
                name,
                harness
                    .repo_loader_with_op_heads_faults(vec![OpHeadsFault::Overlap(overlap.clone())]),
                "default",
            )
        })
        .collect();
    let (listed, _) = listed_workspaces(&harness).await;
    assert!(listed.ends_with(&queued), "{listed:?}");
    assert_eq!(overlap.most(), 1);
}

/// A conflicted working-copy commit is served as a tree whose conflicted
/// files hold conflict markers, never as a conflict.
#[tokio::test(flavor = "multi_thread")]
async fn test_list_workspaces_flattens_conflicts() {
    let harness = Harness::new().await;
    let store = harness.repo().store().clone();
    let resolved_id =
        |tree: MergedTree| -> TreeId { tree.tree_ids().as_resolved().unwrap().clone() };
    let base = resolved_id(write_tree(
        &store,
        &[
            ("conflicted", Content::File(b"base\n")),
            ("same", Content::File(b"same\n")),
        ],
    ));
    let left = resolved_id(write_tree(
        &store,
        &[
            ("conflicted", Content::File(b"left\n")),
            ("same", Content::File(b"same\n")),
            ("dir/only-left", Content::File(b"only left\n")),
        ],
    ));
    let right = resolved_id(write_tree(
        &store,
        &[
            ("conflicted", Content::File(b"right\n")),
            ("same", Content::File(b"same\n")),
        ],
    ));
    let conflicted = MergedTree::new(
        store.clone(),
        Merge::from_vec(vec![left.clone(), base.clone(), right.clone()]),
        ConflictLabels::unlabeled(),
    );
    harness.set_wc_tree(conflicted);

    let mut client = harness.objects().await;
    let root = root_tree(&mut client).await;
    for side in [&base, &left, &right] {
        assert_ne!(root, side.to_bytes());
    }
    let entries = read_tree(&harness, &mut client, "", &root).await;
    let names: Vec<&str> = entries.iter().map(|entry| entry.name.as_str()).collect();
    assert_eq!(names, ["conflicted", "dir", "same"]);
    let conflicted = file_of(&entries[0]);
    let content = read_file(&harness, &mut client, &conflicted.file_id, 0, None)
        .await
        .concat();
    let content = String::from_utf8(content).unwrap();
    assert!(content.contains("<<<<<<<"), "{content}");
    assert!(content.contains("left"), "{content}");
    assert!(content.contains("right"), "{content}");
    let same = file_of(&entries[2]);
    let content = read_file(&harness, &mut client, &same.file_id, 0, None).await;
    assert_eq!(content.concat(), b"same\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_read_tree() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[
        ("b-file", Content::File(b"b\n")),
        ("a-exec", Content::Executable(b"#!/bin/sh\n")),
        ("c-link", Content::Symlink("b-file")),
        ("dir/nested", Content::File(b"nested\n")),
        ("B-upper", Content::File(b"upper\n")),
    ]);
    let mut client = harness.objects().await;
    let root = root_tree(&mut client).await;
    let entries = read_tree(&harness, &mut client, "", &root).await;
    let names: Vec<&str> = entries.iter().map(|entry| entry.name.as_str()).collect();
    // Byte order: upper case first.
    assert_eq!(names, ["B-upper", "a-exec", "b-file", "c-link", "dir"]);
    assert!(file_of(&entries[1]).executable);
    assert!(!file_of(&entries[2]).executable);
    let link = symlink_of(&entries[3]);
    assert!(!link.symlink_id.is_empty());
    assert_eq!(link.target.as_deref(), Some("b-file"));
    let Some(Kind::Tree(dir)) = &entries[4].kind else {
        panic!("{:?}", entries[4]);
    };
    let nested = read_tree(&harness, &mut client, "dir", &dir.tree_id).await;
    assert_eq!(nested.len(), 1);
    assert_eq!(nested[0].name, "nested");
    let content = read_file(&harness, &mut client, &file_of(&nested[0]).file_id, 0, None).await;
    assert_eq!(content.concat(), b"nested\n");
}

/// jj-daemon returns every tree in one page, so it never hands out a page
/// token: a non-empty one is not one of its tokens, and is refused as the
/// proto says, instead of silently restarting from the first entry.
#[tokio::test(flavor = "multi_thread")]
async fn test_read_tree_refuses_unknown_page_token() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n")), ("b", Content::File(b"b\n"))]);
    let mut client = harness.objects().await;
    let root = root_tree(&mut client).await;
    // A page size smaller than the tree still gets every entry, and no token.
    // This deviates from the proto, where page_size is a maximum: jj-daemon
    // does not page yet (the proto's ReadTreeRequest says so).
    let response = client
        .read_tree(v1alpha::ReadTreeRequest {
            workspace: Some(harness.workspace.clone()),
            repo_path: String::new(),
            tree_id: root.clone(),
            page_token: String::new(),
            page_size: 1,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(response.entries.len(), 2);
    assert_eq!(response.next_page_token, "");
    let status = client
        .read_tree(v1alpha::ReadTreeRequest {
            workspace: Some(harness.workspace.clone()),
            repo_path: String::new(),
            tree_id: root,
            page_token: "not-a-token".to_owned(),
            page_size: 1,
        })
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument, "{status:?}");
}

/// On a backend without sizes (here jj's simple backend), `StatFile` reads
/// the size, and `ReadTree` then reports it too: the size is cached by file
/// id.
#[tokio::test(flavor = "multi_thread")]
async fn test_stat_file_and_size_cache() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("file", Content::File(b"12345"))]);
    let mut client = harness.objects().await;
    let root = root_tree(&mut client).await;
    let entries = read_tree(&harness, &mut client, "", &root).await;
    let file = file_of(&entries[0]).clone();
    assert_eq!(file.size, None, "nothing has read the file yet");
    let size = client
        .stat_file(v1alpha::StatFileRequest {
            workspace: Some(harness.workspace.clone()),
            repo_path: "file".to_owned(),
            file_id: file.file_id.clone(),
        })
        .await
        .unwrap()
        .into_inner()
        .size;
    assert_eq!(size, 5);
    let entries = read_tree(&harness, &mut client, "", &root).await;
    assert_eq!(file_of(&entries[0]).size, Some(5));
}

async fn stat_file(
    harness: &Harness,
    client: &mut VfsObjectsClient<Channel>,
    repo_path: &str,
    file_id: &[u8],
) -> Result<u64, tonic::Status> {
    client
        .stat_file(v1alpha::StatFileRequest {
            workspace: Some(harness.workspace.clone()),
            repo_path: repo_path.to_owned(),
            file_id: file_id.to_vec(),
        })
        .await
        .map(|response| response.into_inner().size)
}

fn symlink_of(entry: &v1alpha::TreeEntry) -> &v1alpha::SymlinkEntry {
    match &entry.kind {
        Some(Kind::Symlink(link)) => link,
        other => panic!("{} is not a symlink: {other:?}", entry.name),
    }
}

/// Bytes that don't compress, so that a loose object holds about as many
/// bytes as the file.
fn incompressible(len: usize) -> Vec<u8> {
    let mut state = 0x2545_f491_4f6c_dd1d_u64;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect()
}

/// On the Git backend, `ReadTree` gives every file's size and every
/// symlink's target, so jjfsd needs no `StatFile` or `ReadSymlink` to list a
/// directory.
#[tokio::test(flavor = "multi_thread")]
async fn test_read_tree_fills_sizes_and_targets_on_git() {
    let harness = Harness::new_git().await;
    let big = incompressible(300_000);
    harness.set_wc_files(&[
        ("big", Content::File(&big)),
        ("empty", Content::File(b"")),
        ("exec", Content::Executable(b"#!/bin/sh\n")),
        ("link", Content::Symlink("dir/nested")),
        ("dir/nested", Content::File(b"nested\n")),
    ]);
    let mut client = harness.objects().await;
    let root = root_tree(&mut client).await;
    let entries = read_tree(&harness, &mut client, "", &root).await;
    let names: Vec<&str> = entries.iter().map(|entry| entry.name.as_str()).collect();
    assert_eq!(names, ["big", "dir", "empty", "exec", "link"]);
    assert_eq!(file_of(&entries[0]).size, Some(300_000));
    assert_eq!(file_of(&entries[2]).size, Some(0));
    assert_eq!(file_of(&entries[3]).size, Some(10));
    assert_eq!(
        symlink_of(&entries[4]).target.as_deref(),
        Some("dir/nested")
    );
    let Some(Kind::Tree(dir)) = &entries[1].kind else {
        panic!("{:?}", entries[1]);
    };
    let nested = read_tree(&harness, &mut client, "dir", &dir.tree_id).await;
    assert_eq!(file_of(&nested[0]).size, Some(7));
    // StatFile agrees with the content.
    for (name, entry) in [("big", &entries[0]), ("empty", &entries[2])] {
        let file = file_of(entry);
        let content = read_file(&harness, &mut client, &file.file_id, 0, None)
            .await
            .concat();
        let size = stat_file(&harness, &mut client, name, &file.file_id)
            .await
            .unwrap();
        assert_eq!(size, content.len() as u64, "{name}");
        assert_eq!(file.size, Some(size), "{name}");
    }
}

/// On the Git backend, `StatFile` and `ReadTree` read the object's header,
/// never its content: they still answer when everything after the header is
/// gone, which reading the file would not survive.
#[tokio::test(flavor = "multi_thread")]
async fn test_git_sizes_come_from_the_object_header() {
    let harness = Harness::new_git().await;
    let big = incompressible(1 << 20);
    harness.set_wc_files(&[("big", Content::File(&big))]);
    let mut client = harness.objects().await;
    let root = root_tree(&mut client).await;
    let entries = read_tree(&harness, &mut client, "", &root).await;
    let file_id = file_of(&entries[0]).file_id.clone();

    // Cut the loose object down to its first bytes: the zlib stream still
    // starts with the header "blob 1048576\0", and the content is lost.
    let repo = harness.repo();
    let git_backend = repo
        .store()
        .backend_impl::<jj_lib::git_backend::GitBackend>()
        .unwrap();
    let hex = jj_lib::hex_util::encode_hex(&file_id);
    let object_path = git_backend
        .git_repo_path()
        .join("objects")
        .join(&hex[..2])
        .join(&hex[2..]);
    let object = std::fs::read(&object_path).unwrap();
    assert!(object.len() > 1 << 19, "{} bytes", object.len());
    // Loose objects are read-only: replace the file.
    std::fs::remove_file(&object_path).unwrap();
    std::fs::write(&object_path, &object[..256]).unwrap();
    let status = client
        .read_file(v1alpha::ReadFileRequest {
            workspace: Some(harness.workspace.clone()),
            repo_path: "big".to_owned(),
            file_id: file_id.clone(),
            offset: 0,
            length: None,
        })
        .await
        .unwrap()
        .into_inner()
        .message()
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Internal, "{status:?}");

    let size = stat_file(&harness, &mut client, "big", &file_id)
        .await
        .unwrap();
    assert_eq!(size, 1 << 20);
    let entries = read_tree(&harness, &mut client, "", &root).await;
    assert_eq!(file_of(&entries[0]).size, Some(1 << 20));
}

/// `ReadTree` stops looking sizes and targets up when its time budget runs
/// out: the remaining entries carry none, and jjfsd asks for them with
/// `StatFile` and `ReadSymlink`.
#[tokio::test(flavor = "multi_thread")]
async fn test_read_tree_lookups_stop_when_the_budget_runs_out() {
    let harness = Harness::new_git().await;
    harness.set_wc_files(&[
        ("a", Content::File(b"a\n")),
        ("b", Content::File(b"bb\n")),
        ("c", Content::File(b"ccc\n")),
        ("link", Content::Symlink("a")),
    ]);
    let repo = harness.repo();
    let store = repo.store().clone();
    let tree = harness.wc_commit().tree();
    let tree_id = tree.tree_ids().as_resolved().unwrap().clone();
    let tree = store
        .get_tree(jj_lib::repo_path::RepoPathBuf::root(), &tree_id)
        .await
        .unwrap();
    let daemon = harness.daemon().clone();
    let entries = tokio::task::spawn_blocking(move || {
        // Time for two lookups.
        let mut lookups = 0;
        super::tree_entries(&daemon, &store, &tree, || {
            lookups += 1;
            lookups <= 2
        })
    })
    .await
    .unwrap();
    let names: Vec<&str> = entries.iter().map(|entry| entry.name.as_str()).collect();
    assert_eq!(names, ["a", "b", "c", "link"]);
    assert_eq!(file_of(&entries[0]).size, Some(2));
    assert_eq!(file_of(&entries[1]).size, Some(3));
    assert_eq!(file_of(&entries[2]).size, None);
    assert_eq!(symlink_of(&entries[3]).target, None);
    assert!(!symlink_of(&entries[3]).symlink_id.is_empty());
}

/// A symlink target is inlined only up to 4096 bytes; on the Git backend a
/// longer one is never read, only its header.
#[tokio::test(flavor = "multi_thread")]
async fn test_read_tree_inlines_short_symlink_targets_only() {
    for harness in [Harness::new().await, Harness::new_git().await] {
        let short = "s".repeat(4096);
        let long = "l".repeat(4097);
        harness.set_wc_files(&[
            ("long", Content::Symlink(&long)),
            ("short", Content::Symlink(&short)),
        ]);
        let mut client = harness.objects().await;
        let root = root_tree(&mut client).await;
        let entries = read_tree(&harness, &mut client, "", &root).await;
        assert_eq!(symlink_of(&entries[0]).target, None);
        assert_eq!(symlink_of(&entries[1]).target.as_deref(), Some(&*short));
        // ReadSymlink still gives the long one.
        let target = client
            .read_symlink(v1alpha::ReadSymlinkRequest {
                workspace: Some(harness.workspace.clone()),
                repo_path: "long".to_owned(),
                symlink_id: symlink_of(&entries[0]).symlink_id.clone(),
            })
            .await
            .unwrap()
            .into_inner()
            .target;
        assert_eq!(target, long);
    }
}

/// Sizes of packed objects, deltas included, are those of the content.
#[tokio::test(flavor = "multi_thread")]
async fn test_git_sizes_of_packed_deltas() {
    let harness = Harness::new_git().await;
    let base = incompressible(100_000);
    let mut similar = base.clone();
    similar[50_000..50_010].copy_from_slice(b"0123456789");
    similar.extend_from_slice(b"and a tail");
    harness.set_wc_files(&[
        ("base", Content::File(&base)),
        ("similar", Content::File(&similar)),
    ]);
    let repo = harness.repo();
    let git_backend = repo
        .store()
        .backend_impl::<jj_lib::git_backend::GitBackend>()
        .unwrap();
    let git_dir = git_backend.git_repo_path().to_owned();
    for args in [
        &["repack", "-a", "-d", "-f", "--window=10", "--depth=10"][..],
        &["prune-packed"],
    ] {
        let output = std::process::Command::new("git")
            .arg("--git-dir")
            .arg(&git_dir)
            .args(args)
            .output()
            .expect("git runs");
        assert!(output.status.success(), "git {args:?}: {output:?}");
    }

    let mut client = harness.objects().await;
    let root = root_tree(&mut client).await;
    let entries = read_tree(&harness, &mut client, "", &root).await;
    let git_repo = git_backend.git_repo();
    let mut deltas = 0;
    for entry in &entries {
        let file = file_of(entry);
        let header = git_repo
            .find_header(gix::ObjectId::try_from(file.file_id.as_slice()).unwrap())
            .unwrap();
        let gix::odb::find::Header::Packed(packed) = header else {
            panic!("{} is not packed: {header:?}", entry.name);
        };
        deltas += packed.num_deltas;
        let content = read_file(&harness, &mut client, &file.file_id, 0, None)
            .await
            .concat();
        assert_eq!(file.size, Some(content.len() as u64), "{}", entry.name);
        let size = stat_file(&harness, &mut client, &entry.name, &file.file_id)
            .await
            .unwrap();
        assert_eq!(size, content.len() as u64, "{}", entry.name);
    }
    assert!(deltas > 0, "neither blob is a delta");
}

/// A conflicted working-copy commit, flattened, still gets sizes: those of
/// the files with conflict markers that jjfsd serves.
#[tokio::test(flavor = "multi_thread")]
async fn test_read_tree_sizes_of_a_flattened_conflict_on_git() {
    let harness = Harness::new_git().await;
    harness.set_conflicted_wc();
    let mut client = harness.objects().await;
    let root = root_tree(&mut client).await;
    let entries = read_tree(&harness, &mut client, "", &root).await;
    let names: Vec<&str> = entries.iter().map(|entry| entry.name.as_str()).collect();
    assert_eq!(names, ["conflicted", "same"]);
    for entry in &entries {
        let file = file_of(entry);
        let content = read_file(&harness, &mut client, &file.file_id, 0, None)
            .await
            .concat();
        assert_eq!(file.size, Some(content.len() as u64), "{}", entry.name);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_read_file_ranges_and_chunks() {
    let harness = Harness::new().await;
    let big: Vec<u8> = (0..(5 * jjfsd_proto::MAX_CHUNK_BYTES / 2))
        .map(|i| (i % 251) as u8)
        .collect();
    let mut client = harness.objects().await;
    let mut chunks = vec![&big[..1000]];
    chunks.extend(big[1000..].chunks(jjfsd_proto::MAX_CHUNK_BYTES));
    let id = write_file(&harness, &mut client, &chunks).await;

    let chunks = read_file(&harness, &mut client, &id, 0, None).await;
    assert_eq!(chunks.len(), 3);
    assert!(
        chunks
            .iter()
            .all(|c| c.len() <= jjfsd_proto::MAX_CHUNK_BYTES)
    );
    assert_eq!(chunks.concat(), big);

    let range = read_file(&harness, &mut client, &id, 10, Some(20)).await;
    assert_eq!(range.concat(), &big[10..30]);
    let tail = read_file(&harness, &mut client, &id, big.len() as u64 - 3, Some(100)).await;
    assert_eq!(tail.concat(), &big[big.len() - 3..]);
    let past_end = read_file(&harness, &mut client, &id, big.len() as u64 + 5, None).await;
    assert_eq!(past_end.concat(), b"");
    let empty = read_file(&harness, &mut client, &id, 7, Some(0)).await;
    assert_eq!(empty.concat(), b"");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_write_file_round_trip() {
    let harness = Harness::new().await;
    let mut client = harness.objects().await;
    let id = write_file(&harness, &mut client, &[b"hello ", b"world\n"]).await;
    assert!(!id.is_empty());
    let again = write_file(&harness, &mut client, &[b"hello world\n"]).await;
    assert_eq!(id, again, "the same bytes get the same id");
    let content = read_file(&harness, &mut client, &id, 0, None).await;
    assert_eq!(content.concat(), b"hello world\n");
    let empty = write_file(&harness, &mut client, &[]).await;
    assert_eq!(
        read_file(&harness, &mut client, &empty, 0, None)
            .await
            .concat(),
        b""
    );
}

/// A 64 MiB upload, in chunks of the protocol's largest size, round-trips
/// on the Git backend.
#[tokio::test(flavor = "multi_thread")]
async fn test_write_file_large_round_trip_on_git() {
    let harness = Harness::new_git().await;
    let mut client = harness.objects().await;
    let big = incompressible(64 << 20);
    let chunks: Vec<&[u8]> = big.chunks(jjfsd_proto::MAX_CHUNK_BYTES).collect();
    let id = write_file(&harness, &mut client, &chunks).await;
    let size = stat_file(&harness, &mut client, "dir/new", &id)
        .await
        .unwrap();
    assert_eq!(size, 64 << 20);
    let content = read_file(&harness, &mut client, &id, 0, None)
        .await
        .concat();
    assert!(content == big, "the content differs");
}

/// `WriteFile` streams the upload into the store as it arrives: jj's simple
/// backend, which writes a file to a temporary file as it reads it, holds
/// the first chunk on disk while the client still holds the stream open.
#[tokio::test(flavor = "multi_thread")]
async fn test_write_file_streams_into_the_store() {
    let harness = Harness::new().await;
    let mut client = harness.objects().await;
    let (tx, rx) = tokio::sync::mpsc::channel(4);
    let call = tokio::spawn(async move {
        client
            .write_file(tokio_stream::wrappers::ReceiverStream::new(rx))
            .await
            .map(|response| response.into_inner().file_id)
    });
    tx.send(v1alpha::WriteFileRequest {
        msg: Some(v1alpha::write_file_request::Msg::Header(
            v1alpha::WriteFileHeader {
                workspace: Some(harness.workspace.clone()),
                repo_path: "dir/new".to_owned(),
                length: None,
            },
        )),
    })
    .await
    .unwrap();
    let first = vec![b'a'; 1 << 20];
    tx.send(v1alpha::WriteFileRequest {
        msg: Some(v1alpha::write_file_request::Msg::Data(first.clone())),
    })
    .await
    .unwrap();

    // The simple backend's temporary files are in the store's directory.
    let store_dir = harness.backing.join(".jj").join("repo").join("store");
    let largest_file = || {
        std::fs::read_dir(&store_dir)
            .unwrap()
            .filter_map(|entry| entry.ok()?.metadata().ok())
            .filter(|metadata| metadata.is_file())
            .map(|metadata| metadata.len())
            .max()
            .unwrap_or(0)
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while largest_file() < first.len() as u64 {
        assert!(
            std::time::Instant::now() < deadline,
            "the first chunk didn't reach the store before the upload ended"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    tx.send(v1alpha::WriteFileRequest {
        msg: Some(v1alpha::write_file_request::Msg::Data(b"end".to_vec())),
    })
    .await
    .unwrap();
    drop(tx);
    let id = call.await.unwrap().unwrap();
    let mut client = harness.objects().await;
    let content = read_file(&harness, &mut client, &id, 0, None)
        .await
        .concat();
    assert_eq!(content, [first.as_slice(), b"end"].concat());
}

/// The Git blob id of `content`.
fn git_blob_id(content: &[u8]) -> Vec<u8> {
    gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, content)
        .unwrap()
        .as_bytes()
        .to_vec()
}

/// An upload whose call is dropped part-way, as hyper drops a call whose
/// stream is reset, stores nothing.
#[tokio::test(flavor = "multi_thread")]
async fn test_write_file_dropped_upload_stores_nothing_on_git() {
    let harness = Harness::new_git().await;
    let (inbound_tx, inbound_rx) = tokio::sync::mpsc::channel(4);
    let mut inbound = tokio_stream::wrappers::ReceiverStream::new(inbound_rx);
    let partial = b"the first part of a file";
    inbound_tx
        .send(Ok(v1alpha::WriteFileRequest {
            msg: Some(v1alpha::write_file_request::Msg::Data(partial.to_vec())),
        }))
        .await
        .unwrap();
    let store = harness.repo().store().clone();
    let path = jj_lib::repo_path::RepoPathBuf::from_internal_string("dir/new").unwrap();
    // The upload goes on, without its end, until the call is dropped.
    tokio::time::timeout(
        Duration::from_millis(300),
        super::write_upload(
            store,
            path,
            &super::Uploads::default(),
            &mut inbound,
            Duration::from_secs(60),
        ),
    )
    .await
    .unwrap_err();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut client = harness.objects().await;
    let status = stat_file(&harness, &mut client, "dir/new", &git_blob_id(partial))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::NotFound, "{status:?}");
    drop(inbound_tx);
}

/// An upload that sends nothing for the idle timeout fails, and frees the
/// blocking thread that the backend reads it on.
#[tokio::test(flavor = "multi_thread")]
async fn test_write_file_idle_upload_times_out() {
    let (_inbound_tx, inbound_rx) =
        tokio::sync::mpsc::channel::<Result<v1alpha::WriteFileRequest, tonic::Status>>(1);
    let mut inbound = tokio_stream::wrappers::ReceiverStream::new(inbound_rx);
    let (tx, mut rx) = tokio::sync::mpsc::channel(4);
    let forwarded = tokio::time::timeout(
        Duration::from_secs(20),
        super::forward_upload(
            &mut inbound,
            &tx,
            Duration::from_millis(50),
            &super::Uploads::default(),
            None,
            &super::Held::default(),
        ),
    )
    .await
    .expect("the idle timeout didn't fire");
    let status = forwarded.unwrap_err();
    assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}");
    drop(tx);
    assert!(rx.recv().await.is_none(), "nothing was forwarded");
}

/// A header after data is refused, as before streaming, and leaves the
/// service working.
#[tokio::test(flavor = "multi_thread")]
async fn test_write_file_refuses_a_second_header_on_git() {
    let harness = Harness::new_git().await;
    let mut client = harness.objects().await;
    let header = v1alpha::WriteFileRequest {
        msg: Some(v1alpha::write_file_request::Msg::Header(
            v1alpha::WriteFileHeader {
                workspace: Some(harness.workspace.clone()),
                repo_path: "dir/new".to_owned(),
                length: None,
            },
        )),
    };
    let data = v1alpha::WriteFileRequest {
        msg: Some(v1alpha::write_file_request::Msg::Data(b"data".to_vec())),
    };
    let status = client
        .write_file(tokio_stream::iter([header.clone(), data, header]))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument, "{status:?}");
    // The data before the second header isn't stored.
    let status = stat_file(&harness, &mut client, "dir/new", &git_blob_id(b"data"))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::NotFound, "{status:?}");
    let id = write_file(&harness, &mut client, &[b"after"]).await;
    let content = read_file(&harness, &mut client, &id, 0, None).await;
    assert_eq!(content.concat(), b"after");
}

/// The header of an upload to `dir/new`.
fn upload_header(harness: &Harness) -> v1alpha::WriteFileRequest {
    v1alpha::WriteFileRequest {
        msg: Some(v1alpha::write_file_request::Msg::Header(
            v1alpha::WriteFileHeader {
                workspace: Some(harness.workspace.clone()),
                repo_path: "dir/new".to_owned(),
                length: None,
            },
        )),
    }
}

fn upload_data(data: &[u8]) -> v1alpha::WriteFileRequest {
    v1alpha::WriteFileRequest {
        msg: Some(v1alpha::write_file_request::Msg::Data(data.to_vec())),
    }
}

/// A data message larger than the protocol's 1 MiB is refused, although it
/// fits in a gRPC message.
#[tokio::test(flavor = "multi_thread")]
async fn test_write_file_refuses_a_message_over_the_chunk_size() {
    let harness = Harness::new().await;
    let mut client = harness.objects().await;
    let big = vec![b'a'; jjfsd_proto::MAX_CHUNK_BYTES + 1];
    let status = client
        .write_file(tokio_stream::iter([
            upload_header(&harness),
            upload_data(&big),
        ]))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument, "{status:?}");
    assert!(
        status.message().contains("1048576"),
        "the message names the limit: {status:?}"
    );
}

/// An upload larger than jj-daemon's limit is refused with an error that
/// names the limit, and nothing is stored; one at the limit is written.
#[tokio::test(flavor = "multi_thread")]
async fn test_write_file_refuses_an_upload_over_the_limit_on_git() {
    let harness = Harness::new_git().await;
    harness.daemon().vfs.set_upload_limits(super::UploadLimits {
        max_bytes: 10,
        ..Default::default()
    });
    let mut client = harness.objects().await;
    let status = client
        .write_file(tokio_stream::iter([
            upload_header(&harness),
            upload_data(b"012345"),
            upload_data(b"6789a"),
        ]))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");
    assert!(
        status.message().contains("10 bytes"),
        "the message names the limit: {status:?}"
    );
    let status = stat_file(&harness, &mut client, "dir/new", &git_blob_id(b"012345"))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::NotFound, "{status:?}");
    let id = write_file(&harness, &mut client, &[b"01234", b"56789"]).await;
    let content = read_file(&harness, &mut client, &id, 0, None).await;
    assert_eq!(content.concat(), b"0123456789");
}

/// Feeds `messages` to `forward_upload`, and returns what it returns and
/// the bytes it forwarded.
async fn forward(
    messages: Vec<v1alpha::WriteFileRequest>,
    max_bytes: u64,
    expected: Option<u64>,
) -> (Result<u64, tonic::Status>, Vec<u8>) {
    let mut inbound = tokio_stream::iter(messages.into_iter().map(Ok));
    let (tx, mut rx) = tokio::sync::mpsc::channel(16);
    let uploads = super::Uploads::new(super::UploadLimits {
        max_bytes,
        ..Default::default()
    });
    let forwarded = super::forward_upload(
        &mut inbound,
        &tx,
        Duration::from_secs(20),
        &uploads,
        expected,
        &super::Held::default(),
    )
    .await;
    drop(tx);
    let mut bytes = vec![];
    while let Some(chunk) = rx.recv().await {
        bytes.extend(chunk.unwrap());
    }
    (forwarded, bytes)
}

/// With the length announced, an upload that ends short or runs long is
/// refused; one of that length is not.
#[tokio::test]
async fn test_forward_upload_checks_the_announced_length() {
    let (forwarded, _) = forward(vec![upload_data(b"abc")], u64::MAX, Some(3)).await;
    assert_eq!(forwarded.unwrap(), 3);

    let (forwarded, _) = forward(vec![upload_data(b"ab")], u64::MAX, Some(3)).await;
    let status = forwarded.unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument, "{status:?}");
    assert!(status.message().contains("2 of the 3"), "{status:?}");

    let (forwarded, bytes) = forward(
        vec![upload_data(b"ab"), upload_data(b"cd")],
        u64::MAX,
        Some(3),
    )
    .await;
    let status = forwarded.unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument, "{status:?}");
    assert_eq!(bytes, b"ab", "the chunk past the length isn't forwarded");

    // Without it, any length up to the limit goes.
    let (forwarded, _) = forward(vec![upload_data(b"ab")], u64::MAX, None).await;
    assert_eq!(forwarded.unwrap(), 2);
}

/// The chunk that crosses the limit isn't forwarded.
#[tokio::test]
async fn test_forward_upload_stops_at_the_limit() {
    let (forwarded, bytes) = forward(vec![upload_data(b"abc"), upload_data(b"def")], 5, None).await;
    let status = forwarded.unwrap_err();
    assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");
    assert_eq!(bytes, b"abc");
    let (forwarded, _) = forward(vec![upload_data(b"abc"), upload_data(b"de")], 5, None).await;
    assert_eq!(forwarded.unwrap(), 5);
}

/// An upload that announces more than the limit is refused at once, before
/// any of it arrives.
#[tokio::test(flavor = "multi_thread")]
async fn test_upload_refuses_an_announced_length_over_the_limit() {
    let uploads = super::Uploads::new(super::UploadLimits {
        max_bytes: 10,
        ..Default::default()
    });
    // A stream that never sends anything.
    let mut inbound = futures::stream::pending();
    let uploaded = tokio::time::timeout(
        Duration::from_secs(20),
        super::upload_with(
            &uploads,
            Some(11),
            &mut inbound,
            Duration::from_secs(60),
            |_| Ok(()),
        ),
    )
    .await
    .expect("the length wasn't refused at once");
    let status = uploaded.unwrap_err();
    assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");
    assert!(status.message().contains("10 bytes"), "{status:?}");
    // The limit the budget sets counts too.
    let uploads = super::Uploads::new(super::UploadLimits {
        max_bytes: 100,
        max_bytes_in_flight: 10,
        ..Default::default()
    });
    let mut inbound = futures::stream::pending();
    let uploaded = tokio::time::timeout(
        Duration::from_secs(20),
        super::upload_with(
            &uploads,
            Some(11),
            &mut inbound,
            Duration::from_secs(60),
            |_| Ok(()),
        ),
    )
    .await
    .expect("the length over the budget's limit wasn't refused at once");
    let status = uploaded.unwrap_err();
    assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");
    assert!(status.message().contains("10 bytes"), "{status:?}");
}

/// Uploads beyond the limit of concurrent uploads wait for a turn, and
/// write once one ends.
#[tokio::test(flavor = "multi_thread")]
async fn test_uploads_beyond_the_concurrency_limit_wait() {
    let uploads = std::sync::Arc::new(super::Uploads::new(super::UploadLimits {
        max_concurrent: 1,
        ..Default::default()
    }));
    let written = std::sync::Arc::new(std::sync::Mutex::new(vec![]));
    let start = |name: &'static str,
                 inbound: tokio_stream::wrappers::ReceiverStream<
        Result<v1alpha::WriteFileRequest, tonic::Status>,
    >| {
        let uploads = uploads.clone();
        let written = written.clone();
        tokio::spawn(async move {
            let mut inbound = inbound;
            super::upload_with(
                &uploads,
                None,
                &mut inbound,
                Duration::from_secs(60),
                move |reader| {
                    written.lock().unwrap().push(name);
                    let mut content = vec![];
                    futures::AsyncReadExt::read_to_end(reader, &mut content)
                        .block_on()
                        .map_err(|err| tonic::Status::internal(err.to_string()))?;
                    Ok(content)
                },
            )
            .await
        })
    };
    let (first_tx, first_rx) = tokio::sync::mpsc::channel(4);
    let first = start(
        "first",
        tokio_stream::wrappers::ReceiverStream::new(first_rx),
    );
    first_tx.send(Ok(upload_data(b"one"))).await.unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while written.lock().unwrap().is_empty() {
        assert!(
            std::time::Instant::now() < deadline,
            "the first upload didn't start"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let (second_tx, second_rx) = tokio::sync::mpsc::channel(4);
    let second = start(
        "second",
        tokio_stream::wrappers::ReceiverStream::new(second_rx),
    );
    second_tx.send(Ok(upload_data(b"two"))).await.unwrap();
    drop(second_tx);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        *written.lock().unwrap(),
        ["first"],
        "the second upload wrote while the first held the only turn"
    );
    assert!(!second.is_finished());
    drop(first_tx);
    let (content, size) = first.await.unwrap().unwrap();
    assert_eq!((content.as_slice(), size), (&b"one"[..], 3));
    let (content, size) = tokio::time::timeout(Duration::from_secs(20), second)
        .await
        .expect("the second upload never got a turn")
        .unwrap()
        .unwrap();
    assert_eq!((content.as_slice(), size), (&b"two"[..], 3));
    assert_eq!(*written.lock().unwrap(), ["first", "second"]);
}

/// A broken upload's own error is the answer, even when the backend
/// panics on the aborted stream.
#[tokio::test(flavor = "multi_thread")]
async fn test_upload_error_is_not_hidden_by_a_backend_panic() {
    let harness = Harness::new().await;
    let mut inbound = tokio_stream::iter(
        [upload_data(b"data"), upload_header(&harness)]
            .into_iter()
            .map(Ok),
    );
    let uploaded = super::upload_with(
        &super::Uploads::default(),
        None,
        &mut inbound,
        Duration::from_secs(20),
        |reader| -> Result<(), tonic::Status> {
            let mut content = vec![];
            futures::AsyncReadExt::read_to_end(reader, &mut content)
                .block_on()
                .ok();
            panic!("the backend failed");
        },
    )
    .await;
    let status = uploaded.unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument, "{status:?}");
}

/// Empty data messages don't keep an upload alive past its idle timeout.
#[tokio::test(flavor = "multi_thread")]
async fn test_empty_data_messages_do_not_reset_the_idle_timeout() {
    let mut inbound = Box::pin(futures::stream::unfold((), |()| async {
        tokio::time::sleep(Duration::from_millis(20)).await;
        Some((Ok(upload_data(b"")), ()))
    }));
    let (tx, _rx) = tokio::sync::mpsc::channel(16);
    let forwarded = tokio::time::timeout(
        Duration::from_secs(20),
        super::forward_upload(
            &mut inbound,
            &tx,
            Duration::from_millis(200),
            &super::Uploads::default(),
            None,
            &super::Held::default(),
        ),
    )
    .await
    .expect("empty messages kept the upload alive");
    let status = forwarded.unwrap_err();
    assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}");
}

/// Starts an upload through `upload_with` on its own task, with a writer
/// that reads to the end and returns the content, and returns the sender of
/// its messages and the task.
type UploadTask = tokio::task::JoinHandle<Result<(Vec<u8>, u64), tonic::Status>>;

fn start_upload(
    uploads: &std::sync::Arc<super::Uploads>,
) -> (
    tokio::sync::mpsc::Sender<Result<v1alpha::WriteFileRequest, tonic::Status>>,
    UploadTask,
) {
    let (tx, rx) = tokio::sync::mpsc::channel(4);
    let uploads = uploads.clone();
    let task = tokio::spawn(async move {
        let mut inbound = tokio_stream::wrappers::ReceiverStream::new(rx);
        super::upload_with(
            &uploads,
            None,
            &mut inbound,
            Duration::from_secs(60),
            |reader| {
                let mut content = vec![];
                futures::AsyncReadExt::read_to_end(reader, &mut content)
                    .block_on()
                    .map_err(|err| tonic::Status::internal(err.to_string()))?;
                Ok(content)
            },
        )
        .await
    });
    (tx, task)
}

/// Uploads `content` to completion through `upload_with`.
async fn upload_all(
    uploads: &std::sync::Arc<super::Uploads>,
    content: &[u8],
) -> Result<(Vec<u8>, u64), tonic::Status> {
    let (tx, task) = start_upload(uploads);
    tx.send(Ok(upload_data(content))).await.unwrap();
    drop(tx);
    tokio::time::timeout(Duration::from_secs(20), task)
        .await
        .expect("the upload hung")
        .unwrap()
}

/// The backend writes an upload on a thread of its own, still in the
/// request's span, so its jj-server calls carry the request's trace context.
#[tokio::test(flavor = "multi_thread")]
async fn test_upload_is_written_in_the_requests_span() {
    use opentelemetry::trace::TraceContextExt as _;
    use opentelemetry::trace::TracerProvider as _;
    use tracing::Instrument as _;
    use tracing_opentelemetry::OpenTelemetrySpanExt as _;
    use tracing_subscriber::layer::SubscriberExt as _;

    let _serial = crate::telemetry::tests::one_async_subscriber_at_a_time().await;
    let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder().build();
    let _subscriber = tracing::subscriber::set_default(
        tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test"))),
    );
    let span = tracing::info_span!("rpc");
    let expected = span.context().span().span_context().clone();
    assert!(expected.is_valid());

    let uploads = std::sync::Arc::new(super::Uploads::new(super::UploadLimits::default()));
    let mut inbound = tokio_stream::iter([Ok(upload_data(b"one"))]);
    let (written_in, size) = super::upload_with(
        &uploads,
        None,
        &mut inbound,
        Duration::from_secs(60),
        |reader| {
            let mut content = vec![];
            futures::AsyncReadExt::read_to_end(reader, &mut content)
                .block_on()
                .map_err(|err| tonic::Status::internal(err.to_string()))?;
            let context = tracing::Span::current().context();
            Ok(context.span().span_context().clone())
        },
    )
    .instrument(span)
    .await
    .unwrap();
    assert_eq!(size, 3);
    assert_eq!(written_in.trace_id(), expected.trace_id());
    assert_eq!(written_in.span_id(), expected.span_id());
}

/// Waits until `held` says the uploads' state is what the test waits for,
/// instead of sleeping a fixed time that a loaded machine may outlast.
async fn until(what: &str, mut held: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while !held() {
        assert!(std::time::Instant::now() < deadline, "never: {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// An upload that waits too long for a turn fails with UNAVAILABLE, which
/// jjfsd treats as transient, rather than hit jjfsd's own deadline.
#[tokio::test(flavor = "multi_thread")]
async fn test_upload_wait_for_a_turn_is_bounded() {
    let uploads = std::sync::Arc::new(
        super::Uploads::new(super::UploadLimits {
            max_concurrent: 1,
            ..Default::default()
        })
        .with_wait(Duration::from_millis(200)),
    );
    let (first_tx, first) = start_upload(&uploads);
    first_tx.send(Ok(upload_data(b"one"))).await.unwrap();
    until("the first upload has its turn", || {
        uploads.turns_taken() == 1
    })
    .await;
    let status = upload_all(&uploads, b"two").await.unwrap_err();
    assert_eq!(status.code(), Code::Unavailable, "{status:?}");
    assert!(
        status.message().contains("concurrent uploads is 1"),
        "{status:?}"
    );
    drop(first_tx);
    assert_eq!(first.await.unwrap().unwrap().0, b"one");
    assert_eq!(upload_all(&uploads, b"three").await.unwrap().0, b"three");
}

/// An upload's turn is given back when it fails, when the backend panics,
/// and when its call is dropped.
#[tokio::test(flavor = "multi_thread")]
async fn test_upload_turn_is_released_after_a_failure() {
    let uploads = std::sync::Arc::new(
        super::Uploads::new(super::UploadLimits {
            max_concurrent: 1,
            ..Default::default()
        })
        .with_wait(Duration::from_secs(5)),
    );
    // An invalid upload: a second header.
    let (tx, task) = start_upload(&uploads);
    tx.send(Ok(upload_data(b"x"))).await.unwrap();
    tx.send(Ok(v1alpha::WriteFileRequest {
        msg: Some(v1alpha::write_file_request::Msg::Header(
            v1alpha::WriteFileHeader::default(),
        )),
    }))
    .await
    .unwrap();
    let status = task.await.unwrap().unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument, "{status:?}");
    assert_eq!(
        upload_all(&uploads, b"after error").await.unwrap().0,
        b"after error"
    );

    // A backend that panics.
    let mut inbound = tokio_stream::iter([Ok(upload_data(b"x"))]);
    let status = super::upload_with(
        &uploads,
        None,
        &mut inbound,
        Duration::from_secs(20),
        |_| -> Result<(), tonic::Status> { panic!("the backend failed") },
    )
    .await
    .unwrap_err();
    assert_eq!(status.code(), Code::Internal, "{status:?}");
    assert_eq!(
        upload_all(&uploads, b"after panic").await.unwrap().0,
        b"after panic"
    );

    // A call dropped mid-upload.
    let (tx, task) = start_upload(&uploads);
    tx.send(Ok(upload_data(b"x"))).await.unwrap();
    until("the upload has its turn", || uploads.turns_taken() == 1).await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_eq!(
        upload_all(&uploads, b"after drop").await.unwrap().0,
        b"after drop"
    );
}

/// Uploads together hold at most the in-flight budget: an upload within
/// its share needs only its turn, while one larger upload at a time takes
/// the rest; another larger one that can't get the slot in time fails with
/// UNAVAILABLE, and gets it once the first ends.
#[tokio::test(flavor = "multi_thread")]
async fn test_uploads_share_the_in_flight_budget() {
    let uploads = std::sync::Arc::new(
        super::Uploads::new(super::UploadLimits {
            max_bytes: 10,
            max_concurrent: 2,
            max_bytes_in_flight: 10,
        })
        .with_wait(Duration::from_millis(200)),
    );
    // Shares of 10 / 4 bytes; the large upload may hold 10 - 2.
    assert_eq!(uploads.max_bytes(), 8);
    let (first_tx, first) = start_upload(&uploads);
    first_tx.send(Ok(upload_data(b"123456"))).await.unwrap();
    until("the first upload holds the large slot", || {
        uploads.large_taken()
    })
    .await;
    let status = upload_all(&uploads, b"abcdef").await.unwrap_err();
    assert_eq!(status.code(), Code::Unavailable, "{status:?}");
    assert!(
        status.message().contains("larger than 2 bytes"),
        "{status:?}"
    );
    assert!(status.message().contains("10 bytes"), "{status:?}");
    // An upload within its share still goes.
    assert_eq!(upload_all(&uploads, b"ab").await.unwrap().0, b"ab");
    drop(first_tx);
    assert_eq!(first.await.unwrap().unwrap().0, b"123456");
    assert_eq!(upload_all(&uploads, b"abcdef").await.unwrap().0, b"abcdef");
}

/// A per-file limit above what the in-flight budget allows one upload is
/// lowered to that: such a file could never be held.
#[test]
fn test_upload_size_limit_is_at_most_the_budget() {
    let uploads = super::Uploads::new(super::UploadLimits {
        max_bytes: 100,
        max_bytes_in_flight: 10,
        ..Default::default()
    });
    assert_eq!(uploads.max_bytes(), 10);
}

/// The defaults bound jj-daemon's memory for uploads to 1 GiB: 8 shares
/// of 64 MiB, and 512 MiB more for one large upload, whose file limit of
/// 512 MiB fits.
#[test]
fn test_upload_limit_defaults() {
    let limits = super::UploadLimits::default();
    assert_eq!(
        limits,
        super::UploadLimits {
            max_bytes: 512 << 20,
            max_concurrent: 8,
            max_bytes_in_flight: 1 << 30,
        }
    );
    assert_eq!(limits.share(), 64 << 20);
    assert_eq!(limits.largest_upload(), 576 << 20);
    assert_eq!(super::Uploads::new(limits).max_bytes(), 512 << 20);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_write_file_needs_header() {
    let harness = Harness::new().await;
    let mut client = harness.objects().await;
    let status = client
        .write_file(tokio_stream::iter([v1alpha::WriteFileRequest {
            msg: Some(v1alpha::write_file_request::Msg::Data(b"data".to_vec())),
        }]))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument, "{status:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_symlinks() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("link", Content::Symlink("target/file"))]);
    let mut client = harness.objects().await;
    let root = root_tree(&mut client).await;
    let entries = read_tree(&harness, &mut client, "", &root).await;
    let Some(Kind::Symlink(link)) = &entries[0].kind else {
        panic!("{:?}", entries[0]);
    };
    let read = |id: Vec<u8>| v1alpha::ReadSymlinkRequest {
        workspace: Some(harness.workspace.clone()),
        repo_path: "link".to_owned(),
        symlink_id: id,
    };
    let target = client
        .read_symlink(read(link.symlink_id.clone()))
        .await
        .unwrap()
        .into_inner()
        .target;
    assert_eq!(target, "target/file");
    let id = client
        .write_symlink(v1alpha::WriteSymlinkRequest {
            workspace: Some(harness.workspace.clone()),
            repo_path: "other".to_owned(),
            target: "../elsewhere".to_owned(),
        })
        .await
        .unwrap()
        .into_inner()
        .symlink_id;
    let target = client
        .read_symlink(read(id))
        .await
        .unwrap()
        .into_inner()
        .target;
    assert_eq!(target, "../elsewhere");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_errors() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("file", Content::File(b"x"))]);
    let mut client = harness.objects().await;
    let root = root_tree(&mut client).await;
    let stat = |workspace: v1alpha::WorkspaceRef, repo_path: &str, file_id: Vec<u8>| {
        v1alpha::StatFileRequest {
            workspace: Some(workspace),
            repo_path: repo_path.to_owned(),
            file_id,
        }
    };
    // A workspace this jj-daemon doesn't serve.
    let other = v1alpha::WorkspaceRef {
        repository_id: "repo-1".to_owned(),
        workspace_name: "other".to_owned(),
    };
    let status = client
        .read_tree(v1alpha::ReadTreeRequest {
            workspace: Some(other.clone()),
            repo_path: String::new(),
            tree_id: root.clone(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    // An object that doesn't exist.
    let missing = vec![0x42; root.len()];
    let status = client
        .stat_file(stat(harness.workspace.clone(), "file", missing.clone()))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::NotFound, "{status:?}");
    let status = client
        .read_tree(v1alpha::ReadTreeRequest {
            workspace: Some(harness.workspace.clone()),
            repo_path: String::new(),
            tree_id: missing,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::NotFound, "{status:?}");
    // Invalid ids and paths.
    let status = client
        .stat_file(stat(harness.workspace.clone(), "file", vec![]))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument, "{status:?}");
    for bad_path in ["/file", "file/", "a//b", "../file", "a/./b"] {
        let status = client
            .stat_file(stat(harness.workspace.clone(), bad_path, root.clone()))
            .await
            .unwrap_err();
        assert_eq!(
            status.code(),
            Code::InvalidArgument,
            "{bad_path}: {status:?}"
        );
    }
}

/// Only VFS workspaces are listed and served: a workspace registered with
/// `workspace add` has no mount.
#[tokio::test(flavor = "multi_thread")]
async fn test_only_vfs_workspaces_are_served() {
    let harness = Harness::new().await;
    let registry_path = harness.daemon().registry_path.clone();
    let local_dir = registry_path.parent().unwrap().join("local");
    std::fs::create_dir(&local_dir).unwrap();
    crate::registry::add(
        &registry_path,
        &crate::registry::Entry {
            repository_id: "repo-1".to_owned(),
            workspace_name: "local".to_owned(),
            // A backing workspace serves one workspace only.
            backing_root: harness.backing.with_file_name("local-backing"),
            client_root: local_dir,
            kind: crate::registry::Kind::Local,
        },
    )
    .unwrap();
    let mut client = harness.objects().await;
    let response = client
        .list_workspaces(v1alpha::ListWorkspacesRequest::default())
        .await
        .unwrap()
        .into_inner();
    let listed: Vec<_> = response
        .workspaces
        .iter()
        .map(|info| info.workspace.clone().unwrap())
        .collect();
    assert_eq!(listed, vec![harness.workspace.clone()]);
    let local = v1alpha::WorkspaceRef {
        repository_id: "repo-1".to_owned(),
        workspace_name: "local".to_owned(),
    };
    let status = client
        .write_symlink(v1alpha::WriteSymlinkRequest {
            workspace: Some(local),
            repo_path: "link".to_owned(),
            target: "target".to_owned(),
        })
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
}

/// A workspace that an invalid entry also names is not listed, as `find`
/// refuses it.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_workspace_named_by_an_invalid_entry_is_not_listed() {
    let harness = Harness::new().await;
    let registry_path = harness.daemon().registry_path.clone();
    let mut client = harness.objects().await;
    let listed = client
        .list_workspaces(v1alpha::ListWorkspacesRequest::default())
        .await
        .unwrap()
        .into_inner()
        .workspaces;
    assert_eq!(listed.len(), 1, "{listed:?}");
    let text = format!(
        "{}\n[[workspace]]\nrepository_id = {:?}\nworkspace_name = {:?}\nbacking_root = \
         \"/srv/elsewhere\"\nclient_root = \"/mnt/elsewhere\"\nkind = \"fuse\"\n",
        std::fs::read_to_string(&registry_path).unwrap(),
        harness.workspace.repository_id,
        harness.workspace.workspace_name
    );
    std::fs::write(&registry_path, text).unwrap();
    let response = client
        .list_workspaces(v1alpha::ListWorkspacesRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(response.workspaces, vec![]);
}

/// Listing and `find` agree on a workspace sharing its backing workspace
/// with one an invalid entry also names: neither serves it.
#[tokio::test(flavor = "multi_thread")]
async fn test_listing_and_find_agree_with_an_invalid_duplicate() {
    let harness = Harness::new().await;
    let registry_path = harness.daemon().registry_path.clone();
    let mut client = harness.objects().await;
    // The harness's workspace is served, and its repository loaded.
    let listed = client
        .list_workspaces(v1alpha::ListWorkspacesRequest::default())
        .await
        .unwrap()
        .into_inner()
        .workspaces;
    assert_eq!(listed.len(), 1, "{listed:?}");
    // A valid entry `other` on the same backing workspace, and an invalid
    // one naming `other` too.
    let text = format!(
        "{}\n[[workspace]]\nrepository_id = {:?}\nworkspace_name = \"other\"\nbacking_root = \
         {:?}\nclient_root = \"/mnt/other\"\nkind = \"vfs\"\n\n[[workspace]]\nrepository_id = \
         {:?}\nworkspace_name = \"other\"\nbacking_root = \"/srv/elsewhere\"\nclient_root = \
         \"/mnt/elsewhere\"\nkind = \"fuse\"\n",
        std::fs::read_to_string(&registry_path).unwrap(),
        harness.workspace.repository_id,
        harness.backing.to_str().unwrap(),
        harness.workspace.repository_id,
    );
    std::fs::write(&registry_path, text).unwrap();
    // `find` refuses it: it shares its backing workspace with `other`.
    let workspace = jj_daemon_api::v1alpha::WorkspaceRef {
        repository_id: harness.workspace.repository_id.clone(),
        workspace_name: harness.workspace.workspace_name.clone(),
    };
    let err = crate::registry::find(&registry_path, &workspace).unwrap_err();
    assert!(
        matches!(err, crate::registry::RegistryError::SharedBacking(_)),
        "{err}"
    );
    let response = client
        .list_workspaces(v1alpha::ListWorkspacesRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(response.workspaces, vec![]);
}

/// No `VfsObjects` call takes the workspace lock: they all answer while a
/// command holds it.
#[tokio::test(flavor = "multi_thread")]
async fn test_objects_never_take_the_workspace_lock() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("file", Content::File(b"content"))]);
    let daemon = harness.daemon().clone();
    let entry = harness.cache_entry();
    let (locked_tx, locked_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let holder = std::thread::spawn(move || {
        let _workspace = daemon.workspaces.lock(&entry).unwrap();
        locked_tx.send(()).unwrap();
        release_rx.recv().ok();
    });
    locked_rx.await.unwrap();
    let mut client = harness.objects().await;
    let calls = async {
        let root = root_tree(&mut client).await;
        let entries = read_tree(&harness, &mut client, "", &root).await;
        let id = file_of(&entries[0]).file_id.clone();
        let content = read_file(&harness, &mut client, &id, 0, None).await;
        assert_eq!(content.concat(), b"content");
        write_file(&harness, &mut client, &[b"new"]).await;
    };
    tokio::time::timeout(Duration::from_secs(20), calls)
        .await
        .expect("VfsObjects waited for the workspace lock");
    release_tx.send(()).unwrap();
    holder.join().unwrap();
}

/// `serve` serves the VFS protocol on jj-daemon's socket.
#[tokio::test(flavor = "multi_thread")]
async fn test_serve_serves_vfs_objects() {
    let temp_dir = tempfile::Builder::new()
        .prefix("jjd-serve-")
        .tempdir_in("/tmp")
        .unwrap();
    let socket = temp_dir.path().join("run").join("daemon.sock");
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(crate::serve(
        socket.clone(),
        temp_dir.path().join("workspaces.toml"),
        Some(temp_dir.path().join("transactions")),
        async {
            stopped.await.ok();
        },
    ));
    while !socket.exists() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let mut client = VfsObjectsClient::new(crate::vfs::testutil::connect(&socket).await);
    let response = client
        .hello(v1alpha::HelloRequest {
            version: Some(jjfsd_proto::PROTOCOL_VERSION),
            features: vec![],
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(response.version, Some(jjfsd_proto::PROTOCOL_VERSION));
    let response = client
        .list_workspaces(v1alpha::ListWorkspacesRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(response.workspaces, vec![]);
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
}

/// In jj-server: `ReadTree` gives the sizes jj-server stores with the tree,
/// and `ReadFile` reads the range asked for.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_read_tree_has_sizes_and_read_file_reads_a_range() {
    let harness = Harness::new_server().await;
    harness.set_wc_files(&[
        ("a-file", Content::File(b"hello world\n")),
        ("b-exec", Content::Executable(b"#!/bin/sh\n")),
    ]);
    let mut client = harness.objects().await;
    let root = root_tree(&mut client).await;
    let entries = read_tree(&harness, &mut client, "", &root).await;
    let sizes: Vec<_> = entries
        .iter()
        .map(|entry| (entry.name.as_str(), file_of(entry).size))
        .collect();
    assert_eq!(sizes, [("a-file", Some(12)), ("b-exec", Some(10))]);

    let file_id = file_of(&entries[0]).file_id.clone();
    let range = read_file(&harness, &mut client, &file_id, 6, Some(5)).await;
    assert_eq!(range.concat(), b"world");
    let whole = read_file(&harness, &mut client, &file_id, 0, None).await;
    assert_eq!(whole.concat(), b"hello world\n");
    let past_the_end = read_file(&harness, &mut client, &file_id, 99, None).await;
    assert_eq!(past_the_end.concat(), b"");
}

/// jj-daemon's counters, read as `jj-daemon debug stats` reads them.
async fn stats(harness: &Harness) -> jj_daemon_api::debug_v1alpha::GetStatsResponse {
    DebugServiceClient::new(harness.channel().await)
        .get_stats(jj_daemon_api::debug_v1alpha::GetStatsRequest {})
        .await
        .unwrap()
        .into_inner()
}

/// The fetches of `path`, as (count, bytes).
fn fetches_of(stats: &jj_daemon_api::debug_v1alpha::GetStatsResponse, path: &str) -> (u64, u64) {
    stats
        .fetches
        .get(path)
        .map_or((0, 0), |fetch| (fetch.count, fetch.bytes))
}

/// Every counter of `after` is at least the one of `before`.
fn assert_monotonic(
    before: &jj_daemon_api::debug_v1alpha::GetStatsResponse,
    after: &jj_daemon_api::debug_v1alpha::GetStatsResponse,
) {
    for (path, fetch) in &before.fetches {
        let (count, bytes) = fetches_of(after, path);
        assert!(count >= fetch.count && bytes >= fetch.bytes, "{path}");
    }
    for (method, count) in &before.vfs_requests {
        assert!(after.vfs_requests[method] >= *count, "{method}");
    }
}

/// On the Git backend, listing and stat-ing a file fetch nothing from the
/// backend; reading it fetches it once, with its size in bytes. The file is
/// over the content cache's `min_local_bytes`, so a ranged read is a cache
/// hit, with the range's bytes. Every request is counted.
#[tokio::test(flavor = "multi_thread")]
async fn test_stats_count_fetches_and_requests_on_git() {
    let harness = Harness::new_git().await;
    let content = incompressible(3 * jjfsd_proto::MAX_CHUNK_BYTES + 5);
    harness.set_wc_files(&[
        ("file", Content::File(&content)),
        ("other", Content::File(b"other\n")),
    ]);
    let mut client = harness.objects().await;
    let start = stats(&harness).await;
    // The stats request itself is in flight.
    assert_eq!(start.requests_in_flight, 1);
    assert!(start.requests_in_flight_peak >= 1);
    assert_eq!(start.fetches, Default::default());
    assert_eq!(start.vfs_requests["read_file"], 0);

    client
        .hello(v1alpha::HelloRequest {
            version: Some(jjfsd_proto::PROTOCOL_VERSION),
            features: vec![],
        })
        .await
        .unwrap();
    let root = root_tree(&mut client).await;
    let entries = read_tree(&harness, &mut client, "", &root).await;
    let file_id = file_of(&entries[0]).file_id.clone();
    assert_eq!(
        stat_file(&harness, &mut client, "file", &file_id)
            .await
            .unwrap(),
        content.len() as u64
    );
    let looked_up = stats(&harness).await;
    assert_eq!(looked_up.fetches, Default::default(), "nothing was fetched");
    assert_eq!(looked_up.vfs_requests["hello"], 1);
    assert_eq!(looked_up.vfs_requests["list_workspaces"], 1);
    assert_eq!(looked_up.vfs_requests["read_tree"], 1);
    assert_eq!(looked_up.vfs_requests["stat_file"], 1);
    assert_monotonic(&start, &looked_up);

    let chunks = read_file(&harness, &mut client, &file_id, 0, None).await;
    assert_eq!(chunks.len(), 4);
    assert_eq!(chunks.concat(), content);
    let read = stats(&harness).await;
    assert_eq!(fetches_of(&read, "file"), (1, content.len() as u64));
    assert_eq!(fetches_of(&read, "other"), (0, 0));
    assert_eq!(read.vfs_requests["read_file"], 1);
    assert_eq!(
        read.fetches_other,
        Some(jj_daemon_api::debug_v1alpha::FetchCounts::default())
    );
    assert_monotonic(&looked_up, &read);

    let range = read_file(&harness, &mut client, &file_id, 10, Some(20)).await;
    assert_eq!(range.concat(), &content[10..30]);
    let ranged = stats(&harness).await;
    assert_eq!(fetches_of(&ranged, "file"), (1, content.len() as u64));
    assert_eq!(
        ranged.cache_hits["file"],
        jj_daemon_api::debug_v1alpha::FetchCounts {
            count: 1,
            bytes: 20
        }
    );
    assert_eq!(ranged.vfs_requests["read_file"], 2);
    assert_monotonic(&read, &ranged);

    // Unchanged by reading them, and by failed requests, which count as
    // requests only.
    let again = stats(&harness).await;
    assert_eq!(again.fetches, ranged.fetches);
    let status = stat_file(&harness, &mut client, "file", b"bad id")
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);
    let failed = stats(&harness).await;
    assert_eq!(failed.fetches, ranged.fetches);
    assert_eq!(failed.vfs_requests["stat_file"], 2);
}

/// On the Git backend, a file under the content cache's `min_local_bytes`
/// is not cached: the content socket answers `use_read_file`, with no
/// descriptor, and counts the request but no handoff.
#[tokio::test(flavor = "multi_thread")]
async fn test_content_socket_answers_use_read_file_for_a_small_git_file() {
    let harness = Harness::new_git().await;
    harness.set_wc_files(&[("file", Content::File(b"small\n"))]);
    let mut client = harness.objects().await;
    let root = root_tree(&mut client).await;
    let entries = read_tree(&harness, &mut client, "", &root).await;
    let file_id = file_of(&entries[0]).file_id.clone();
    let (reply, fds) = hand_over_file(&harness, file_id).await;
    assert!(
        matches!(
            reply.reply,
            Some(v1alpha::open_content_response::Reply::UseReadFile(_))
        ),
        "{reply:?}"
    );
    assert!(fds.is_empty());
    let requests = stats(&harness).await.vfs_requests;
    assert_eq!(requests["open_content"], 1);
    assert_eq!(requests["content_handoffs"], 0);
}

/// The terminal reply of one content socket request for `file`.
async fn hand_over_file(
    harness: &Harness,
    file_id: Vec<u8>,
) -> (v1alpha::OpenContentResponse, Vec<std::os::fd::OwnedFd>) {
    let (daemon_end, jjfsd_end) = tokio::net::UnixStream::pair().unwrap();
    let request = v1alpha::OpenContentRequest {
        workspace: Some(harness.workspace.clone()),
        repo_path: "file".to_owned(),
        file_id,
    };
    jjfsd_proto::content::write_frame(&jjfsd_end, &request, None)
        .await
        .unwrap();
    crate::vfs::content_socket::handle(
        &daemon_end,
        harness.daemon().clone(),
        Duration::from_secs(10),
    )
    .await
    .unwrap();
    jjfsd_proto::content::read_frame::<v1alpha::OpenContentResponse>(
        &jjfsd_end,
        jjfsd_proto::content::MAX_RESPONSE_BYTES,
        1,
    )
    .await
    .unwrap()
}

/// A Git file over `min_local_bytes` that the content cache cannot store
/// (here its temporary directory is a file) is read from Git.
#[tokio::test(flavor = "multi_thread")]
async fn test_git_read_falls_back_when_the_cache_cannot_store() {
    let harness = Harness::new_git().await;
    let content = incompressible(3 * jjfsd_proto::MAX_CHUNK_BYTES + 5);
    harness.set_wc_files(&[("file", Content::File(&content))]);
    let mut client = harness.objects().await;
    let root = root_tree(&mut client).await;
    let entries = read_tree(&harness, &mut client, "", &root).await;
    let file_id = file_of(&entries[0]).file_id.clone();
    let cache = harness.daemon().vfs.content_cache().unwrap();
    let tmp = cache.root().join("tmp");
    std::fs::remove_dir(&tmp).unwrap();
    std::fs::write(&tmp, b"").unwrap();

    let chunks = read_file(&harness, &mut client, &file_id, 0, None).await;
    assert_eq!(chunks.concat(), content);
    let range = read_file(&harness, &mut client, &file_id, 10, Some(20)).await;
    assert_eq!(range.concat(), &content[10..30]);
    let read = stats(&harness).await;
    assert_eq!(read.cache_hits.get("file"), None);
}

/// The content socket answers `use_read_file` for a Git file the content
/// cache cannot store, as for any failure on the Git path: `ReadFile`
/// serves it from Git.
#[tokio::test(flavor = "multi_thread")]
async fn test_content_socket_answers_use_read_file_when_the_cache_cannot_store_a_git_file() {
    let harness = Harness::new_git().await;
    let content = incompressible(3 * jjfsd_proto::MAX_CHUNK_BYTES + 5);
    harness.set_wc_files(&[("file", Content::File(&content))]);
    let mut client = harness.objects().await;
    let root = root_tree(&mut client).await;
    let entries = read_tree(&harness, &mut client, "", &root).await;
    let file_id = file_of(&entries[0]).file_id.clone();
    let cache = harness.daemon().vfs.content_cache().unwrap();
    let tmp = cache.root().join("tmp");
    std::fs::remove_dir(&tmp).unwrap();
    std::fs::write(&tmp, b"").unwrap();

    let (reply, fds) = hand_over_file(&harness, file_id.clone()).await;
    assert!(
        matches!(
            reply.reply,
            Some(v1alpha::open_content_response::Reply::UseReadFile(_))
        ),
        "{reply:?}"
    );
    assert!(fds.is_empty());
    let chunks = read_file(&harness, &mut client, &file_id, 0, None).await;
    assert_eq!(chunks.concat(), content);
}

/// On a backend without sizes, the first `StatFile` of a file reads it from
/// the store, and is counted as a fetch; later ones use the cached size.
#[tokio::test(flavor = "multi_thread")]
async fn test_stats_count_size_reads_without_git() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("file", Content::File(b"12345"))]);
    let mut client = harness.objects().await;
    let root = root_tree(&mut client).await;
    let entries = read_tree(&harness, &mut client, "", &root).await;
    let file_id = file_of(&entries[0]).file_id.clone();
    assert_eq!(fetches_of(&stats(&harness).await, "file"), (0, 0));
    for _ in 0..2 {
        assert_eq!(
            stat_file(&harness, &mut client, "file", &file_id)
                .await
                .unwrap(),
            5
        );
    }
    let after = stats(&harness).await;
    assert_eq!(fetches_of(&after, "file"), (1, 5));
    assert_eq!(after.vfs_requests["stat_file"], 2);
    // The counters are also readable in-process.
    let in_process = harness.daemon().stats.snapshot();
    assert_eq!(in_process.fetches, after.fetches);
    assert_eq!(in_process.vfs_requests, after.vfs_requests);
}

/// A `ReadFile` that fails is counted as a request, but fetches nothing.
#[tokio::test(flavor = "multi_thread")]
async fn test_stats_failed_read_file_fetches_nothing() {
    let harness = Harness::new_git().await;
    harness.set_wc_files(&[("file", Content::File(b"content\n"))]);
    let mut client = harness.objects().await;
    for file_id in [vec![0x11; 20], b"bad id".to_vec()] {
        let result = async {
            let mut stream = client
                .read_file(v1alpha::ReadFileRequest {
                    workspace: Some(harness.workspace.clone()),
                    repo_path: "file".to_owned(),
                    file_id,
                    offset: 0,
                    length: None,
                })
                .await?
                .into_inner();
            while stream.message().await?.is_some() {}
            Ok::<_, tonic::Status>(())
        }
        .await;
        assert!(result.is_err(), "{result:?}");
    }
    let after = stats(&harness).await;
    assert_eq!(after.vfs_requests["read_file"], 2);
    assert_eq!(after.fetches, Default::default());
    assert_eq!(
        after.fetches_other,
        Some(jj_daemon_api::debug_v1alpha::FetchCounts::default())
    );
}

/// In jj-server: the first `ReadFile` of a file downloads it whole into the
/// content cache, one fetch of its size. A later ranged read is served from
/// the cache: a hit with the range's bytes, and no fetch.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_stats_count_fetches_on_server() {
    let harness = Harness::new_server().await;
    let content = incompressible(3 * jjfsd_proto::MAX_CHUNK_BYTES + 5);
    harness.set_wc_files(&[
        ("file", Content::File(&content)),
        ("other", Content::File(b"other\n")),
    ]);
    let mut client = harness.objects().await;
    let root = root_tree(&mut client).await;
    let entries = read_tree(&harness, &mut client, "", &root).await;
    let file_id = file_of(&entries[0]).file_id.clone();
    let start = stats(&harness).await;
    assert_eq!(
        fetches_of(&start, "file"),
        (0, 0),
        "listing fetches nothing"
    );

    let whole = read_file(&harness, &mut client, &file_id, 0, None).await;
    assert_eq!(whole.concat(), content);
    let read = stats(&harness).await;
    assert_eq!(fetches_of(&read, "file"), (1, content.len() as u64));
    assert_eq!(read.vfs_requests["read_file"], 1);

    let range = read_file(&harness, &mut client, &file_id, 10, Some(20)).await;
    assert_eq!(range.concat(), &content[10..30]);
    let ranged = stats(&harness).await;
    assert_eq!(fetches_of(&ranged, "file"), (1, content.len() as u64));
    assert_eq!(
        ranged.cache_hits["file"],
        jj_daemon_api::debug_v1alpha::FetchCounts {
            count: 1,
            bytes: 20
        }
    );
    assert_eq!(fetches_of(&ranged, "other"), (0, 0));
    assert_eq!(ranged.vfs_requests["read_file"], 2);
    assert_monotonic(&read, &ranged);
}

/// Two uploads that each fit on their own both get written, even when
/// together they outgrow the budget part way through: neither waits for
/// budget that the other holds while it waits too.
#[tokio::test(flavor = "multi_thread")]
async fn test_two_large_uploads_do_not_stall_each_other() {
    let uploads = std::sync::Arc::new(
        super::Uploads::new(super::UploadLimits {
            max_bytes: 8,
            max_concurrent: 2,
            max_bytes_in_flight: 10,
        })
        .with_wait(Duration::from_secs(2)),
    );
    let (first_tx, first) = start_upload(&uploads);
    let (second_tx, second) = start_upload(&uploads);
    // Each takes more than half of the budget's first half...
    first_tx.send(Ok(upload_data(b"aaaaa"))).await.unwrap();
    until("the first upload holds the large slot", || {
        uploads.large_taken()
    })
    .await;
    second_tx.send(Ok(upload_data(b"bbbbb"))).await.unwrap();
    // Lets the second upload reach its wait for the slot; if it hasn't by
    // then, the test still passes, it just checks less.
    tokio::time::sleep(Duration::from_millis(100)).await;
    // ...and then needs more to finish.
    first_tx.send(Ok(upload_data(b"AAA"))).await.unwrap();
    drop(first_tx);
    second_tx.send(Ok(upload_data(b"BBB"))).await.unwrap();
    drop(second_tx);
    let first = tokio::time::timeout(Duration::from_secs(20), first)
        .await
        .expect("the first upload hung")
        .unwrap();
    let second = tokio::time::timeout(Duration::from_secs(20), second)
        .await
        .expect("the second upload hung")
        .unwrap();
    assert_eq!(first.unwrap().0, b"aaaaaAAA");
    assert_eq!(second.unwrap().0, b"bbbbbBBB");
}

/// Uploads that write as many at once as they may, and stall, leave
/// threads for every other request: `ReadTree` and `ReadFile` still answer
/// on a runtime whose blocking pool is no larger than the upload limit.
#[test]
fn test_stalled_uploads_leave_threads_for_other_requests() {
    const THREADS: usize = 2;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .max_blocking_threads(THREADS)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let harness = Harness::new().await;
        harness.set_wc_files(&[("file", Content::File(b"content\n"))]);
        harness.daemon().vfs.set_upload_limits(super::UploadLimits {
            max_concurrent: THREADS,
            ..Default::default()
        });
        let mut client = harness.objects().await;
        let root = root_tree(&mut client).await;
        // Uploads that send a chunk, and then nothing.
        let mut stalled = vec![];
        for _ in 0..THREADS {
            let (tx, rx) = tokio::sync::mpsc::channel(4);
            tx.send(upload_header(&harness)).await.unwrap();
            tx.send(upload_data(b"partial")).await.unwrap();
            let mut client = client.clone();
            let call = tokio::spawn(async move {
                client
                    .write_file(tokio_stream::wrappers::ReceiverStream::new(rx))
                    .await
            });
            stalled.push((tx, call));
        }
        // Let every upload take its turn.
        tokio::time::sleep(Duration::from_millis(500)).await;
        let entries = tokio::time::timeout(
            Duration::from_secs(5),
            read_tree(&harness, &mut client, "", &root),
        )
        .await
        .expect("ReadTree waited for the stalled uploads");
        let content = tokio::time::timeout(
            Duration::from_secs(5),
            read_file(
                &harness,
                &mut client,
                &file_of(&entries[0]).file_id,
                0,
                None,
            ),
        )
        .await
        .expect("ReadFile waited for the stalled uploads");
        assert_eq!(content.concat(), b"content\n");
        for (tx, call) in stalled {
            drop(tx);
            call.await.unwrap().unwrap();
        }
    });
    runtime.shutdown_timeout(Duration::from_secs(1));
}

/// Holds the content cache unopened, as at a start, and returns it.
fn hold_the_cache(harness: &Harness) -> std::sync::Arc<crate::vfs::content_cache::ContentCache> {
    let cache = harness.daemon().vfs.content_cache().unwrap();
    harness.daemon().vfs.content_cache.send_replace(None);
    cache
}

/// Starts a `ReadFile` of the whole file at "file".
fn spawn_whole_read(
    harness: &Harness,
    mut client: VfsObjectsClient<Channel>,
    file_id: Vec<u8>,
) -> tokio::task::JoinHandle<Result<Vec<u8>, tonic::Status>> {
    let request = v1alpha::ReadFileRequest {
        workspace: Some(harness.workspace.clone()),
        repo_path: "file".to_owned(),
        file_id,
        offset: 0,
        length: None,
    };
    tokio::spawn(async move {
        let mut stream = client.read_file(request).await?.into_inner();
        let mut content = vec![];
        while let Some(chunk) = stream.message().await? {
            content.extend(chunk.data);
        }
        Ok(content)
    })
}

/// Checks that `read` waits for the content cache to open: one more
/// request waits on it, and `read` hasn't finished. Then opens the cache
/// and returns what `read` gives.
async fn waits_for_the_open(
    harness: &Harness,
    cache: std::sync::Arc<crate::vfs::content_cache::ContentCache>,
    waiting_before: usize,
    read: tokio::task::JoinHandle<Result<Vec<u8>, tonic::Status>>,
) -> Vec<u8> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while harness.daemon().vfs.content_cache.receiver_count() <= waiting_before {
        assert!(
            tokio::time::Instant::now() < deadline && !read.is_finished(),
            "the read didn't wait for the cache"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(!read.is_finished(), "the read didn't wait for the cache");
    harness.daemon().vfs.set_content_cache(Ok(cache));
    read.await.unwrap().unwrap()
}

/// A `ReadFile` of a Git file under `min_local_bytes`, which never goes
/// through the content cache, doesn't wait for the cache to open.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_small_git_read_does_not_wait_for_the_cache_to_open() {
    let harness = Harness::new_git().await;
    harness.set_wc_files(&[("file", Content::File(b"12345"))]);
    let mut client = harness.objects().await;
    let root = root_tree(&mut client).await;
    let entries = read_tree(&harness, &mut client, "", &root).await;
    let file_id = file_of(&entries[0]).file_id.clone();
    hold_the_cache(&harness);

    let content = tokio::time::timeout(
        Duration::from_secs(5),
        spawn_whole_read(&harness, client, file_id),
    )
    .await
    .expect("ReadFile waited for the cache");

    assert_eq!(content.unwrap().unwrap(), b"12345");
}

/// A `ReadFile` of a Git file over `min_local_bytes`, which the content
/// cache holds, waits for the cache to open, then reads.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_large_git_read_waits_for_the_cache_to_open() {
    let harness = Harness::new_git().await;
    let content = incompressible(3 * jjfsd_proto::MAX_CHUNK_BYTES + 5);
    assert!(content.len() as u64 >= harness.daemon().vfs.min_local_bytes().unwrap().unwrap());
    harness.set_wc_files(&[("file", Content::File(&content))]);
    let mut client = harness.objects().await;
    let root = root_tree(&mut client).await;
    let entries = read_tree(&harness, &mut client, "", &root).await;
    let file_id = file_of(&entries[0]).file_id.clone();
    let cache = hold_the_cache(&harness);
    let waiting = harness.daemon().vfs.content_cache.receiver_count();

    let read = spawn_whole_read(&harness, client, file_id);

    assert_eq!(
        waits_for_the_open(&harness, cache, waiting, read).await,
        content
    );
}

/// With Git caching off (no `min_local_bytes`), a `ReadFile` of a large Git
/// file doesn't wait for the content cache to open.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_git_read_does_not_wait_for_the_cache_without_git_caching() {
    let harness = Harness::new_git().await;
    let content = incompressible(3 * jjfsd_proto::MAX_CHUNK_BYTES + 5);
    harness.set_wc_files(&[("file", Content::File(&content))]);
    let mut client = harness.objects().await;
    let root = root_tree(&mut client).await;
    let entries = read_tree(&harness, &mut client, "", &root).await;
    let file_id = file_of(&entries[0]).file_id.clone();
    harness.daemon().vfs.set_min_local_bytes(None);
    hold_the_cache(&harness);

    let read = tokio::time::timeout(
        Duration::from_secs(5),
        spawn_whole_read(&harness, client, file_id),
    )
    .await
    .expect("ReadFile waited for the cache");

    assert_eq!(read.unwrap().unwrap(), content);
}

/// In jj-server: a `ReadFile` that comes while the content cache is still
/// opening waits for it, then reads.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see cli/tests/test_daemon_server.rs)"]
async fn test_server_read_waits_for_the_cache_to_open() {
    let harness = Harness::new_server().await;
    harness.set_wc_files(&[("file", Content::File(b"12345"))]);
    let mut client = harness.objects().await;
    let root = root_tree(&mut client).await;
    let entries = read_tree(&harness, &mut client, "", &root).await;
    let file_id = file_of(&entries[0]).file_id.clone();
    let cache = hold_the_cache(&harness);
    let waiting = harness.daemon().vfs.content_cache.receiver_count();

    let read = spawn_whole_read(&harness, client, file_id);

    assert_eq!(
        waits_for_the_open(&harness, cache, waiting, read).await,
        b"12345"
    );
}

/// The content socket answers a Git file that jjfsd would ask for (from
/// 512 KiB) but under `min_local_bytes`, asked for while the content cache
/// is still opening, with `use_read_file` at once.
#[tokio::test(flavor = "multi_thread")]
async fn test_content_socket_answers_a_small_git_file_without_waiting_for_the_cache() {
    let harness = Harness::new_git().await;
    let content = incompressible(600 << 10);
    harness.set_wc_files(&[("file", Content::File(&content))]);
    let mut client = harness.objects().await;
    let root = root_tree(&mut client).await;
    let entries = read_tree(&harness, &mut client, "", &root).await;
    let file_id = file_of(&entries[0]).file_id.clone();
    let daemon = harness.daemon().clone();
    daemon.vfs.set_min_local_bytes(Some(1 << 20));
    hold_the_cache(&harness);
    let (daemon_end, jjfsd_end) = tokio::net::UnixStream::pair().unwrap();
    let request = v1alpha::OpenContentRequest {
        workspace: Some(harness.workspace.clone()),
        repo_path: "file".to_owned(),
        file_id,
    };
    jjfsd_proto::content::write_frame(&jjfsd_end, &request, None)
        .await
        .unwrap();

    tokio::time::timeout(
        Duration::from_secs(5),
        crate::vfs::content_socket::handle(&daemon_end, daemon, Duration::from_secs(10)),
    )
    .await
    .expect("the content socket waited for the cache")
    .unwrap();

    let (reply, fds) = jjfsd_proto::content::read_frame::<v1alpha::OpenContentResponse>(
        &jjfsd_end,
        jjfsd_proto::content::MAX_RESPONSE_BYTES,
        1,
    )
    .await
    .unwrap();
    assert!(matches!(
        reply.reply.unwrap(),
        v1alpha::open_content_response::Reply::UseReadFile(_)
    ));
    assert!(fds.is_empty());
}

/// A stop while the content cache is still opening waits for the open at
/// most its bound: then jj-daemon stops, and so do the waits for the open
/// (a `ReadFile`'s, say). The cache that opens later is closed at once.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_stop_waits_for_the_cache_open_at_most_its_bound() {
    let harness = Harness::new().await;
    let cache = harness.daemon().vfs.content_cache().unwrap();
    harness.daemon().vfs.content_cache.send_replace(None);
    let daemon = harness.daemon().clone();
    let waiter = tokio::spawn(async move { daemon.vfs.content_cache_opened().await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!waiter.is_finished(), "the wait didn't wait for the open");

    tokio::time::timeout(
        Duration::from_secs(5),
        harness.daemon().vfs.stop(Duration::from_millis(100)),
    )
    .await
    .expect("the stop waited for the open past its bound");

    assert!(*harness.daemon().vfs.stopping.borrow());
    tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .expect("a wait for the open outlived the stop")
        .unwrap();
    let Err(err) = harness.daemon().vfs.content_cache() else {
        panic!("a content cache before the open");
    };
    assert!(err.message().contains("stopping"), "{err}");
    harness.daemon().vfs.set_content_cache(Ok(cache.clone()));
    assert!(cache.is_closed());
}

/// `StatFile` of a file that isn't on jj-server doesn't wait for the
/// content cache to open.
#[tokio::test(flavor = "multi_thread")]
async fn test_stat_file_off_jj_server_does_not_wait_for_the_cache() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("file", Content::File(b"12345"))]);
    let mut client = harness.objects().await;
    let root = root_tree(&mut client).await;
    let entries = read_tree(&harness, &mut client, "", &root).await;
    let file_id = file_of(&entries[0]).file_id.clone();
    harness.daemon().vfs.content_cache.send_replace(None);

    let size = tokio::time::timeout(
        Duration::from_secs(5),
        stat_file(&harness, &mut client, "file", &file_id),
    )
    .await
    .expect("StatFile didn't wait for the cache");

    assert_eq!(size.unwrap(), 5);
}

/// A workspace's info counts its load at the head, and a merge of divergent
/// heads.
#[tokio::test(flavor = "multi_thread")]
async fn test_workspace_info_counts_its_head_load_and_merge() {
    use crate::stats::tests::thread_heads_of;
    let harness = Harness::new().await;
    let entry = crate::vfs::registry_entry(harness.daemon(), &harness.workspace).unwrap();
    // Loaded first, so that the calls below count only their own loads.
    crate::vfs::loaded(harness.daemon(), &harness.workspace).unwrap();
    let loader = harness.repo_loader_with_op_heads_faults(vec![]);
    let op_heads = || loader.op_heads_store().get_op_heads().block_on().unwrap();
    assert_eq!(op_heads().len(), 1);
    let (_, counted) =
        thread_heads_of(|| super::workspace_info(harness.daemon(), &entry, None).unwrap());
    assert_eq!(counted, (1, 0));

    // Two operations on the one head.
    let base = harness.repo();
    for side in ["one side", "other side"] {
        base.start_transaction()
            .commit(format!("test: {side}"))
            .block_on()
            .unwrap();
    }
    assert_eq!(op_heads().len(), 2);
    let (info, counted) =
        thread_heads_of(|| super::workspace_info(harness.daemon(), &entry, None).unwrap());
    assert_eq!(counted, (1, 1));
    let heads = op_heads();
    assert_eq!(heads.len(), 1);
    assert_eq!(info.operation_id, heads[0].to_bytes());
}
