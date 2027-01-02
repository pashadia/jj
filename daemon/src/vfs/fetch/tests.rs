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

//! Fetching a VFS workspace whose head another machine moved, with a
//! scripted jjfsd on the `Control` stream. The other machine is played by
//! the test, which publishes operations to the backing repository behind
//! jj-daemon's back.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use jj_daemon_api::v1alpha as api;
use jj_daemon_api::v1alpha::workspace_service_server::WorkspaceService as _;
use jj_lib::commit::Commit;
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_store::OperationId;
use jj_lib::repo::Repo as _;
use jj_lib::workspace::Workspace;
use jjfsd_proto::v1alpha;
use jjfsd_proto::v1alpha::changed_entry::Kind;
use jjfsd_proto::v1alpha::control_from_daemon::Msg as ToJjfsd;
use jjfsd_proto::v1alpha::control_from_jjfsd::Msg as FromJjfsd;
use pollster::FutureExt as _;

use super::FetchReport;
use super::Fetched;
use super::HeadSource;
use super::JjServerHeads;
use super::LocalHeads;
use crate::error::DaemonError;
use crate::invocation::Invocation;
use crate::vfs::testutil::Content;
use crate::vfs::testutil::Harness;
use crate::vfs::testutil::ScriptedJjfsd;
use crate::vfs::testutil::changed;
use crate::vfs::testutil::write_tree;

/// A head source that always gives the same operation.
struct FixedHead(OperationId);

impl HeadSource for FixedHead {
    fn latest_operation(
        &self,
        _workspace: &Workspace,
        _invocation: &Invocation,
        _notices: &mut Vec<String>,
    ) -> Result<OperationId, DaemonError> {
        Ok(self.0.clone())
    }
}

/// Fetches the harness's workspace from `heads`, waiting at most
/// `lock_wait` for the command lock, on a blocking thread.
fn fetch_report(
    harness: &Harness,
    heads: Arc<dyn HeadSource>,
    lock_wait: Duration,
) -> impl Future<Output = Result<FetchReport, DaemonError>> + use<> {
    let daemon = harness.daemon().clone();
    let key = crate::vfs::key_of(&harness.workspace);
    let handle = tokio::task::spawn_blocking(move || {
        let environment = daemon.vfs.environment();
        super::fetch_within(&daemon, &key, heads.as_ref(), lock_wait, environment)
    });
    // A fetch that hangs fails the test instead of hanging it.
    async move {
        tokio::time::timeout(Duration::from_secs(60), handle)
            .await
            .expect("the fetch didn't finish within 60 s")
            .unwrap()
    }
}

/// Fetches the harness's workspace from `heads`, on a blocking thread.
fn fetch_from(
    harness: &Harness,
    heads: Arc<dyn HeadSource>,
) -> impl Future<Output = Result<Fetched, DaemonError>> + use<> {
    let report = fetch_report(harness, heads, super::LOCK_WAIT);
    async move { report.await.map(|report| report.fetched) }
}

/// Fetches the harness's workspace from the local backing repository.
fn fetch(harness: &Harness) -> impl Future<Output = Result<Fetched, DaemonError>> + use<> {
    fetch_from(harness, Arc::new(LocalHeads))
}

/// The root tree jjfsd serves for `commit`.
fn root_of(commit: &Commit) -> Vec<u8> {
    crate::vfs::flatten::flatten(&commit.tree())
        .block_on()
        .unwrap()
        .to_bytes()
}

/// Another machine publishes a new `@` for the workspace, with `files`.
fn publish_elsewhere(harness: &Harness, files: &[(&str, Content<'_>)]) -> Commit {
    let store = harness.repo().store().clone();
    harness.set_wc_tree_behind_jjfsd(write_tree(&store, files))
}

/// The operation and the tree the backing workspace's working copy records.
fn recorded(harness: &Harness) -> (OperationId, jj_lib::merged_tree::MergedTree) {
    let workspace = harness.load_backing_workspace();
    let wc = workspace.working_copy();
    (wc.operation_id().clone(), wc.tree().unwrap().clone())
}

/// Answers the next request, which must be a `CheckoutRequest`, with
/// `CheckoutDone`, and returns it.
async fn answer_checkout(jjfsd: &mut ScriptedJjfsd) -> v1alpha::CheckoutRequest {
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    jjfsd
        .send(FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
            request_id: request.request_id,
        }))
        .await;
    jjfsd.root = request.root_tree_id.clone();
    request
}

/// Answers the next request, which must be a `SnapshotRequest`, with
/// `entries`, on top of the tree jjfsd serves.
async fn answer_snapshot(jjfsd: &mut ScriptedJjfsd, entries: Vec<v1alpha::ChangedEntry>) {
    let ToJjfsd::SnapshotRequest(request) = jjfsd.next_request().await else {
        panic!("expected a snapshot request");
    };
    let base_root_tree_id = jjfsd.root.clone();
    jjfsd
        .send(FromJjfsd::SnapshotResult(v1alpha::SnapshotResult {
            request_id: request.request_id,
            snapshot_gen: 1,
            entries,
            base_root_tree_id,
        }))
        .await;
}

/// The working copy is at the latest head: fetch changes nothing and asks
/// jjfsd for nothing, with or without a jjfsd attached.
#[tokio::test(flavor = "multi_thread")]
async fn test_fetch_up_to_date_does_nothing() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let head = harness.repo().op_id().clone();
    let before = recorded(&harness);

    let fetched = fetch(&harness).await.unwrap();
    assert_eq!(
        fetched,
        Fetched::UpToDate {
            operation_id: head.clone()
        }
    );

    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let fetched = fetch(&harness).await.unwrap();
    assert_eq!(
        fetched,
        Fetched::UpToDate {
            operation_id: head.clone()
        }
    );
    jjfsd.expect_no_request().await;
    assert_eq!(harness.repo().op_id(), &head, "fetch writes no operation");
    assert_eq!(recorded(&harness).0, before.0);
}

/// Another machine moved `@`: fetch snapshots the mount (it has no
/// writes), checks `@`'s tree out on jjfsd (strictly), and records the head in the working copy. Snapshots then build
/// on the fetched tree.
#[tokio::test(flavor = "multi_thread")]
async fn test_fetch_checks_out_a_head_moved_elsewhere() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let old_head = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let new_wc = publish_elsewhere(
        &harness,
        &[
            ("a", Content::File(b"a\n")),
            ("b", Content::File(b"from elsewhere\n")),
        ],
    );
    let head = harness.repo().op_id().clone();
    assert_ne!(head, old_head);

    let fetching = fetch(&harness);
    answer_snapshot(&mut jjfsd, vec![]).await;
    let request = answer_checkout(&mut jjfsd).await;
    assert_eq!(
        request,
        v1alpha::CheckoutRequest {
            request_id: request.request_id,
            workspace: Some(harness.workspace.clone()),
            root_tree_id: root_of(&new_wc),
            keep_entries_after_gen: None,
            keep_paths: vec![],
        }
    );
    let fetched = fetching.await.unwrap();
    assert_eq!(
        fetched,
        Fetched::Updated {
            old_operation_id: old_head,
            operation_id: head.clone(),
            working_copy_commit_id: new_wc.id().clone(),
            checked_out: true,
        }
    );
    assert_eq!(harness.repo().op_id(), &head, "fetch writes no operation");
    let (operation, tree) = recorded(&harness);
    assert_eq!(operation, head);
    assert_eq!(tree.tree_ids(), new_wc.tree().tree_ids());
    jjfsd.expect_no_request().await;

    // A write after the fetch is snapshotted on top of the fetched tree.
    let file = jjfsd.write_file(b"c\n").await;
    let snapshot = harness.snapshot();
    answer_snapshot(
        &mut jjfsd,
        vec![changed(
            "c",
            Kind::File(v1alpha::changed_entry::File {
                file_id: file,
                executable: false,
            }),
        )],
    )
    .await;
    answer_checkout(&mut jjfsd).await;
    snapshot.await.unwrap();
    assert_eq!(harness.wc_files(), ["a", "b", "c"]);

    // And the workspace is up to date again.
    let fetched = fetch(&harness).await.unwrap();
    assert!(matches!(fetched, Fetched::UpToDate { .. }), "{fetched:?}");
    jjfsd.expect_no_request().await;
}

/// Scenario 6 of the view model: the mount is behind (another machine
/// moved `@`) and has writes no snapshot has seen. Fetch doesn't refuse: it
/// snapshots, the writes are merged into the current `@`, and the mount
/// serves the result.
#[tokio::test(flavor = "multi_thread")]
async fn test_fetch_merges_unsnapshotted_writes() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let old_head = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    publish_elsewhere(
        &harness,
        &[("a", Content::File(b"a\n")), ("b", Content::File(b"b\n"))],
    );
    let head = harness.repo().op_id().clone();
    let file = jjfsd.write_file(b"c\n").await;

    let fetching = fetch(&harness);
    answer_snapshot(
        &mut jjfsd,
        vec![changed(
            "c",
            Kind::File(v1alpha::changed_entry::File {
                file_id: file,
                executable: false,
            }),
        )],
    )
    .await;
    let retire = answer_checkout(&mut jjfsd).await;
    assert_eq!(retire.keep_entries_after_gen, Some(1));
    // Then `@`'s tree, strictly.
    let request = answer_checkout(&mut jjfsd).await;
    assert_eq!(request.keep_entries_after_gen, None);
    let fetched = fetching.await.unwrap();
    assert_eq!(harness.wc_files(), ["a", "b", "c"]);
    let wc = harness.wc_commit();
    assert_eq!(request.root_tree_id, root_of(&wc));
    let repo = harness.repo();
    assert_eq!(
        repo.operation().parent_ids(),
        [head],
        "one linear operation"
    );
    assert_eq!(
        fetched,
        Fetched::Updated {
            old_operation_id: old_head,
            operation_id: repo.op_id().clone(),
            working_copy_commit_id: wc.id().clone(),
            checked_out: true,
        }
    );
    let (operation, tree) = recorded(&harness);
    assert_eq!(&operation, repo.op_id());
    assert_eq!(tree.tree_ids(), wc.tree().tree_ids());
    jjfsd.expect_no_request().await;
}

/// How [`signed_fetch_environment`] runs its fetch.
enum SignedFetch {
    /// Below the RPC.
    Direct,
    /// `FetchWorkspace` without an environment, as from an older client.
    RpcWithoutEnvironment,
    /// `FetchWorkspace` with the signing setup's environment plus these
    /// variables.
    RpcWith(&'static [(&'static str, &'static str)]),
}

/// Sets up a fetch that merges a write into a moved `@`, and so signs the
/// merge with the client's `GNUPGHOME`, after another client's command in a
/// VFS workspace stored its `DISPLAY` (`:other`) and `GPG_TTY`
/// (`/dev/other`). Runs the fetch as `how` says, and returns the
/// environment the signing program got.
async fn signed_fetch_environment(how: SignedFetch) -> String {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let gnupghome = harness.sign_with_client_gnupghome();
    let signing = harness.daemon().vfs.environment();
    let mut other = signing.clone();
    other.insert("DISPLAY".to_owned(), ":other".to_owned());
    other.insert("GPG_TTY".to_owned(), "/dev/other".to_owned());
    harness.daemon().vfs.set_environment(other);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    publish_elsewhere(
        &harness,
        &[("a", Content::File(b"a\n")), ("b", Content::File(b"b\n"))],
    );
    let file = jjfsd.write_file(b"c\n").await;

    let rpc = |environment| {
        let request = tonic::Request::new(api::FetchWorkspaceRequest {
            workspace: Some(api::WorkspaceRef {
                repository_id: "repo-1".to_owned(),
                workspace_name: "default".to_owned(),
            }),
            environment,
        });
        let services = harness.services().clone();
        tokio::spawn(async move {
            services.fetch_workspace(request).await.unwrap();
        })
    };
    let fetching = match how {
        SignedFetch::Direct => {
            let fetching = fetch(&harness);
            tokio::spawn(async move {
                fetching.await.unwrap();
            })
        }
        SignedFetch::RpcWithoutEnvironment => rpc(HashMap::new()),
        SignedFetch::RpcWith(variables) => {
            let mut environment = signing;
            environment.extend(
                variables
                    .iter()
                    .map(|(key, value)| ((*key).to_owned(), (*value).to_owned())),
            );
            rpc(environment)
        }
    };
    answer_snapshot(
        &mut jjfsd,
        vec![changed(
            "c",
            Kind::File(v1alpha::changed_entry::File {
                file_id: file,
                executable: false,
            }),
        )],
    )
    .await;
    jjfsd.answer_checkouts_until(fetching).await.unwrap();
    assert_eq!(harness.wc_files(), ["a", "b", "c"]);
    assert!(harness.wc_commit().is_signed(), "the merge is signed");
    let seen = std::fs::read_to_string(gnupghome.join("env")).unwrap();
    assert!(
        seen.contains(&format!("GNUPGHOME={}\n", gnupghome.display())),
        "{seen}"
    );
    seen
}

/// A fetch that merges writes into a moved `@` signs the commit it writes
/// as a command would: the signing program gets the environment of the
/// latest client (here its `GNUPGHOME` and `GPG_TTY`), not an empty one nor
/// jj-daemon's own, and none of that client's passphrase prompt variables.
#[tokio::test(flavor = "multi_thread")]
async fn test_fetch_signs_with_the_clients_environment() {
    let seen = signed_fetch_environment(SignedFetch::Direct).await;
    assert!(seen.contains("GPG_TTY=/dev/other\n"), "{seen}");
    assert!(!seen.contains("DISPLAY="), "{seen}");
}

/// A `FetchWorkspace` runs with its request's environment as a whole: its
/// signing program gets that request's prompt variables and `GPG_TTY`,
/// never another client's.
#[tokio::test(flavor = "multi_thread")]
async fn test_fetch_rpc_signs_with_the_requests_environment() {
    let seen = signed_fetch_environment(SignedFetch::RpcWith(&[
        ("DISPLAY", ":mine"),
        ("TERM", "xterm-mine"),
        ("GPG_TTY", "/dev/mine"),
    ]))
    .await;
    assert!(seen.contains("DISPLAY=:mine\n"), "{seen}");
    assert!(seen.contains("TERM=xterm-mine\n"), "{seen}");
    assert!(seen.contains("GPG_TTY=/dev/mine\n"), "{seen}");
}

/// A `FetchWorkspace` without an environment (from an older client) runs
/// with the shared one: its signing program gets no passphrase prompt
/// variables, not another client's.
#[tokio::test(flavor = "multi_thread")]
async fn test_fetch_rpc_without_environment_signs_without_prompt_variables() {
    let seen = signed_fetch_environment(SignedFetch::RpcWithoutEnvironment).await;
    assert!(!seen.contains("DISPLAY="), "{seen}");
}

/// Without an attached jjfsd, there is nothing to check the head out on.
#[tokio::test(flavor = "multi_thread")]
async fn test_fetch_needs_jjfsd() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let before = recorded(&harness);
    publish_elsewhere(&harness, &[("b", Content::File(b"b\n"))]);
    let err = fetch(&harness).await.unwrap_err();
    assert_eq!(err.reason, "VFS_NOT_ATTACHED", "{err:?}");
    assert_eq!(recorded(&harness).0, before.0);
}

/// Another machine moved the head without changing `@`'s tree: fetch
/// snapshots (nothing to record), records the new operation, and checks
/// nothing out.
#[tokio::test(flavor = "multi_thread")]
async fn test_fetch_same_tree_moves_only_the_operation() {
    let harness = Harness::new().await;
    let wc = harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let old_head = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    // Elsewhere: `jj describe`.
    let repo = harness.repo();
    let mut tx = repo.start_transaction();
    let described = async {
        tx.repo_mut()
            .rewrite_commit(&wc)
            .await
            .set_description("described elsewhere")
            .write()
            .await
    }
    .block_on()
    .unwrap();
    tx.repo_mut().rebase_descendants().block_on().unwrap();
    tx.commit("describe elsewhere").block_on().unwrap();
    let head = harness.repo().op_id().clone();

    let fetching = fetch(&harness);
    answer_snapshot(&mut jjfsd, vec![]).await;
    let fetched = fetching.await.unwrap();
    assert_eq!(
        fetched,
        Fetched::Updated {
            old_operation_id: old_head,
            operation_id: head.clone(),
            working_copy_commit_id: described.id().clone(),
            checked_out: false,
        }
    );
    jjfsd.expect_no_request().await;
    assert_eq!(recorded(&harness).0, head);
}

/// Fetch asks its head source for the latest head. A source at the
/// working copy's operation means nothing new: fetch asks jjfsd for nothing,
/// even if the local operation log moved on. A source behind the local
/// operation log is merged with it, which is the local head.
#[tokio::test(flavor = "multi_thread")]
async fn test_fetch_follows_the_head_source() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let old_head = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    publish_elsewhere(&harness, &[("first", Content::File(b"1\n"))]);
    let first_head = harness.repo().op_id().clone();
    let second = publish_elsewhere(&harness, &[("second", Content::File(b"2\n"))]);
    let second_head = harness.repo().op_id().clone();

    let fetched = fetch_from(&harness, Arc::new(FixedHead(old_head.clone())))
        .await
        .unwrap();
    assert_eq!(
        fetched,
        Fetched::UpToDate {
            operation_id: old_head
        }
    );
    jjfsd.expect_no_request().await;

    let fetching = fetch_from(&harness, Arc::new(FixedHead(first_head)));
    answer_snapshot(&mut jjfsd, vec![]).await;
    let request = answer_checkout(&mut jjfsd).await;
    assert_eq!(request.root_tree_id, root_of(&second));
    let fetched = fetching.await.unwrap();
    assert!(
        matches!(&fetched, Fetched::Updated { operation_id, .. } if *operation_id == second_head),
        "{fetched:?}"
    );
    assert_eq!(recorded(&harness).0, second_head);
    assert_eq!(harness.repo().op_id(), &second_head, "no operation written");
}

/// jjfsd's answer to the checkout is lost: fetch fails as uncertain, and
/// jjfsd's next attach settles it. jjfsd then serves `@` at head, so the
/// working copy is brought to the head.
#[tokio::test(flavor = "multi_thread")]
async fn test_fetch_answer_lost_is_settled_on_reattach() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let before = recorded(&harness);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let new_wc = publish_elsewhere(&harness, &[("b", Content::File(b"b\n"))]);
    let head = harness.repo().op_id().clone();

    let fetching = fetch(&harness);
    answer_snapshot(&mut jjfsd, vec![]).await;
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    drop(jjfsd);
    let err = fetching.await.unwrap_err();
    assert_eq!(err.reason, "VFS_CHECKOUT_UNCERTAIN", "{err:?}");
    assert_eq!(recorded(&harness).0, before.0);

    assert_eq!(pending_root(&harness), Some(request.root_tree_id.clone()));

    // jjfsd applied it, and attaches again with the new tree, `@`'s at
    // head: the working copy records the tree and the head.
    let mut jjfsd = ScriptedJjfsd::try_attach_at(&harness, request.root_tree_id.clone())
        .await
        .unwrap();
    let (operation, tree) = recorded(&harness);
    assert_eq!(tree.tree_ids(), new_wc.tree().tree_ids());
    assert_eq!(operation, head);
    assert_eq!(pending_root(&harness), None);
    let fetched = fetch(&harness).await.unwrap();
    assert_eq!(fetched, Fetched::UpToDate { operation_id: head });
    jjfsd.expect_no_request().await;
}

/// `WorkspaceService.FetchWorkspace`: the gRPC face of fetch.
#[tokio::test(flavor = "multi_thread")]
async fn test_fetch_workspace_rpc() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let old_head = harness.repo().op_id().clone();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let request = |repository_id: &str, workspace_name: &str| {
        tonic::Request::new(api::FetchWorkspaceRequest {
            workspace: Some(api::WorkspaceRef {
                repository_id: repository_id.to_owned(),
                workspace_name: workspace_name.to_owned(),
            }),
            environment: HashMap::new(),
        })
    };

    let response = harness
        .services()
        .fetch_workspace(request("repo-1", "default"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        response,
        api::FetchWorkspaceResponse {
            updated: false,
            old_operation_id: old_head.to_bytes(),
            operation_id: old_head.to_bytes(),
            working_copy_commit_id: vec![],
            checked_out: false,
            notices: vec![],
            warnings: vec![],
            report: String::new(),
        }
    );

    let new_wc = publish_elsewhere(&harness, &[("b", Content::File(b"b\n"))]);
    let head = harness.repo().op_id().clone();
    let services = harness.services().clone();
    let fetching =
        tokio::spawn(async move { services.fetch_workspace(request("repo-1", "default")).await });
    answer_snapshot(&mut jjfsd, vec![]).await;
    answer_checkout(&mut jjfsd).await;
    let response = fetching.await.unwrap().unwrap().into_inner();
    // The new `@` and its parent, as `jj workspace update-stale` prints them.
    let report = format!(
        "Working copy  (@) now at: {} {} ",
        &new_wc.change_id().reverse_hex()[..8],
        &new_wc.id().hex()[..8]
    );
    assert!(response.report.starts_with(&report), "{}", response.report);
    let lines: Vec<_> = response.report.lines().collect();
    assert_eq!(lines.len(), 2, "{}", response.report);
    assert!(
        lines[1].starts_with("Parent commit (@-)      : "),
        "{}",
        response.report
    );
    assert_eq!(
        response,
        api::FetchWorkspaceResponse {
            updated: true,
            old_operation_id: old_head.to_bytes(),
            operation_id: head.to_bytes(),
            working_copy_commit_id: new_wc.id().to_bytes(),
            checked_out: true,
            notices: vec![],
            warnings: vec![],
            report: response.report.clone(),
        }
    );

    let status = harness
        .services()
        .fetch_workspace(request("repo-1", "other"))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{status:?}");
    let status = harness
        .services()
        .fetch_workspace(tonic::Request::new(api::FetchWorkspaceRequest::default()))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument, "{status:?}");
}

/// The jj-server head source isn't wired yet, and says so.
#[tokio::test(flavor = "multi_thread")]
async fn test_jj_server_heads_is_not_wired_yet() {
    let harness = Harness::new().await;
    let entry = crate::vfs::registry_entry(harness.daemon(), &harness.workspace).unwrap();
    let invocation = crate::vfs::background_invocation(harness.daemon(), &entry).unwrap();
    let workspace = harness.load_backing_workspace();
    let err = JjServerHeads
        .latest_operation(&workspace, &invocation, &mut vec![])
        .unwrap_err();
    assert_eq!(err.code, tonic::Code::Unimplemented, "{err:?}");
    assert!(err.message.contains("GetWorkspace"), "{err:?}");
}

/// The pending checkout recorded in the backing workspace's VFS state.
fn pending_root(harness: &Harness) -> Option<Vec<u8>> {
    let workspace = harness.load_backing_workspace();
    workspace
        .working_copy()
        .downcast_ref::<crate::vfs::working_copy::VfsWorkingCopy>()
        .unwrap()
        .pending()
        .map(|pending| pending.root.clone())
}

/// Another machine publishes an operation that changes `@`'s description
/// only, on `repo`'s operation.
fn describe_elsewhere(repo: &Arc<jj_lib::repo::ReadonlyRepo>, wc: &Commit, text: &str) -> Commit {
    let mut tx = repo.start_transaction();
    let described = async {
        tx.repo_mut()
            .rewrite_commit(wc)
            .await
            .set_description(text)
            .write()
            .await
    }
    .block_on()
    .unwrap();
    tx.repo_mut().rebase_descendants().block_on().unwrap();
    tx.commit(text).block_on().unwrap();
    described
}

/// A snapshot's checkout answer was lost, so the working copy holds a
/// pending checkout and an unpublished operation with the user's writes,
/// and jjfsd is gone. Fetch needs jjfsd, and leaves the record for jjfsd's
/// next attach, which settles it.
#[tokio::test(flavor = "multi_thread")]
async fn test_fetch_without_jjfsd_leaves_an_unsettled_checkout() {
    let harness = Harness::new().await;
    let wc = harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let before = recorded(&harness);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let snapshot = harness.snapshot();
    answer_snapshot(
        &mut jjfsd,
        vec![changed("a", Kind::Deleted(Default::default()))],
    )
    .await;
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    drop(jjfsd);
    snapshot.await.unwrap_err();
    assert_eq!(pending_root(&harness), Some(request.root_tree_id.clone()));
    // Elsewhere, an operation that keeps `@`'s tree: a fetch would need no
    // checkout.
    describe_elsewhere(&harness.repo(), &wc, "described elsewhere");

    let err = fetch(&harness).await.unwrap_err();
    assert_eq!(err.code, tonic::Code::FailedPrecondition, "{err:?}");
    assert_eq!(err.reason, "VFS_NOT_ATTACHED", "{err:?}");
    assert_eq!(pending_root(&harness), Some(request.root_tree_id.clone()));
    assert_eq!(recorded(&harness).0, before.0);

    // jjfsd attaches again with the snapshot's tree: the snapshot is
    // published, and nothing is pending.
    let _jjfsd = ScriptedJjfsd::try_attach_at(&harness, request.root_tree_id.clone())
        .await
        .unwrap();
    assert_eq!(pending_root(&harness), None);
}

/// A head that doesn't descend from the working copy's operation (a
/// sibling: another machine published on an older operation) is merged
/// with the local head, as any concurrent operation: fetch ends at the
/// merge, which keeps this machine's operations.
#[tokio::test(flavor = "multi_thread")]
async fn test_fetch_merges_a_head_that_does_not_descend() {
    let harness = Harness::new().await;
    let wc = harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let base = harness.repo();
    // This machine moves on; the other publishes on the older operation.
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    publish_elsewhere(&harness, &[("mine", Content::File(b"mine\n"))]);
    let fetching = fetch(&harness);
    answer_snapshot(&mut jjfsd, vec![]).await;
    answer_checkout(&mut jjfsd).await;
    fetching.await.unwrap();
    let mine = recorded(&harness).0;
    // The other machine's operation, which the local operation heads don't
    // know (as with jj-server, before this machine reads its heads).
    let mut tx = base.start_transaction();
    async {
        tx.repo_mut()
            .rewrite_commit(&wc)
            .await
            .set_description("sibling")
            .write()
            .await
            .unwrap();
        tx.repo_mut().rebase_descendants().await.unwrap();
    }
    .block_on();
    let sibling = tx
        .write("sibling")
        .block_on()
        .unwrap()
        .leave_unpublished()
        .op_id()
        .clone();

    let fetching = fetch_report(
        &harness,
        Arc::new(FixedHead(sibling.clone())),
        super::LOCK_WAIT,
    );
    answer_snapshot(&mut jjfsd, vec![]).await;
    let report = fetching.await.unwrap();
    let Fetched::Updated { operation_id, .. } = &report.fetched else {
        panic!("{report:?}");
    };
    let merge = harness.repo();
    assert_eq!(merge.op_id(), operation_id);
    let parents = merge.operation().parent_ids().to_vec();
    assert!(parents.contains(&mine), "{parents:?}");
    assert!(parents.contains(&sibling), "{parents:?}");
    assert_eq!(&recorded(&harness).0, operation_id);
    assert!(
        report
            .warnings
            .iter()
            .any(|warning| warning.contains("divergent")),
        "{report:?}"
    );
    assert_eq!(harness.wc_files(), ["mine"], "this machine's @ is kept");
    jjfsd.expect_no_request().await;
}

/// Two machines published on the same operation, both changing `@`: the
/// local head source merges the two heads, as any command would, which
/// writes the merge operation. Fetch reports the merge, and warns that
/// `@` is divergent.
#[tokio::test(flavor = "multi_thread")]
async fn test_fetch_merges_two_heads() {
    let harness = Harness::new().await;
    let wc = harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let old_head = harness.repo().op_id().clone();
    let base = harness.repo();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let first = describe_elsewhere(&base, &wc, "first machine");
    let second = describe_elsewhere(&base, &wc, "second machine");
    // Read without loading the repository, which merges them.
    let heads = || {
        base.loader()
            .op_heads_store()
            .get_op_heads()
            .block_on()
            .unwrap()
    };
    assert_eq!(heads().len(), 2);

    let before = harness.daemon().stats.snapshot();
    let fetching = fetch_report(&harness, Arc::new(LocalHeads), super::LOCK_WAIT);
    answer_snapshot(&mut jjfsd, vec![]).await;
    let report = fetching.await.unwrap();
    assert!(
        report
            .notices
            .iter()
            .any(|notice| notice.contains("Concurrent modification detected")),
        "{report:?}"
    );
    // Counted for the process: other tests may load and merge too.
    let after = harness.daemon().stats.snapshot();
    assert!(after.head_loads - before.head_loads >= 1, "{after:?}");
    assert!(after.head_merges - before.head_merges >= 1, "{after:?}");
    let Fetched::Updated {
        operation_id,
        old_operation_id,
        working_copy_commit_id,
        ..
    } = &report.fetched
    else {
        panic!("{report:?}");
    };
    assert_eq!(old_operation_id, &old_head);
    assert_eq!(
        heads(),
        std::slice::from_ref(operation_id),
        "the heads were merged"
    );
    let merge = harness.repo();
    assert_eq!(merge.op_id(), operation_id);
    assert_eq!(
        merge.operation().metadata().description,
        "reconcile divergent operations"
    );
    assert_eq!(merge.operation().parent_ids().len(), 2);
    // The warning names `@` and the other commit of its change.
    let sibling = if working_copy_commit_id == first.id() {
        &second
    } else {
        &first
    };
    // Named as jj names divergent commits: short change id and offset.
    let targets = merge
        .resolve_change_id(sibling.change_id())
        .block_on()
        .unwrap()
        .unwrap();
    let name = |id: &jj_lib::backend::CommitId| {
        format!(
            "{}/{}",
            &sibling.change_id().reverse_hex()[..8],
            targets.find_offset(id).unwrap()
        )
    };
    let warning = report
        .warnings
        .iter()
        .find(|warning| warning.contains("divergent"))
        .unwrap_or_else(|| panic!("{report:?}"));
    assert!(warning.contains(&name(working_copy_commit_id)), "{warning}");
    assert!(warning.contains(&name(sibling.id())), "{warning}");
    assert!(!warning.contains(&sibling.id().hex()[..12]), "{warning}");
    jjfsd.expect_no_request().await;
}

/// After an attach with a tree behind `@`: answers the snapshot jj-daemon
/// asks for (no changes) and its checkout of `expected_root`, which keeps
/// later writes, and waits until the working copy records the head.
async fn follow_after_attach(harness: &Harness, jjfsd: &mut ScriptedJjfsd, expected_root: Vec<u8>) {
    answer_snapshot(jjfsd, vec![]).await;
    let request = answer_checkout(jjfsd).await;
    assert_eq!(request.root_tree_id, expected_root);
    assert_eq!(request.keep_entries_after_gen, None, "{request:?}");
    for _ in 0..200 {
        if recorded(harness).0 == *harness.repo().op_id() && pending_root(harness).is_none() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the working copy didn't follow the head");
}

/// jjfsd's answer is lost and it didn't apply the checkout: it attaches
/// again with the old tree, the pending checkout is dropped, and the view
/// follows `@` by itself; fetch then has nothing to do.
#[tokio::test(flavor = "multi_thread")]
async fn test_fetch_answer_lost_not_applied() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let before = recorded(&harness);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let old_root = jjfsd.root.clone();
    let new_wc = publish_elsewhere(&harness, &[("b", Content::File(b"b\n"))]);
    let fetching = fetch(&harness);
    answer_snapshot(&mut jjfsd, vec![]).await;
    let ToJjfsd::CheckoutRequest(_) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    drop(jjfsd);
    fetching.await.unwrap_err();

    let mut jjfsd = ScriptedJjfsd::try_attach_at(&harness, old_root)
        .await
        .unwrap();
    assert_eq!(pending_root(&harness), None);
    assert_eq!(recorded(&harness).0, before.0);
    follow_after_attach(&harness, &mut jjfsd, root_of(&new_wc)).await;
    let fetched = fetch(&harness).await.unwrap();
    assert!(matches!(fetched, Fetched::UpToDate { .. }), "{fetched:?}");
}

/// jjfsd doesn't answer in time: the stream is dropped, and jjfsd's next
/// attach with the new tree settles the fetch: it is `@`'s tree at head, so
/// the working copy records the head.
#[tokio::test(flavor = "multi_thread")]
async fn test_fetch_checkout_timeout() {
    let harness = Harness::new().await;
    harness
        .daemon()
        .vfs
        .sessions
        .set_checkout_timeout(Duration::from_millis(300));
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let new_wc = publish_elsewhere(&harness, &[("b", Content::File(b"b\n"))]);
    let fetching = fetch(&harness);
    answer_snapshot(&mut jjfsd, vec![]).await;
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    let err = fetching.await.unwrap_err();
    assert_eq!(err.reason, "VFS_CHECKOUT_UNCERTAIN", "{err:?}");
    assert_eq!(err.hints.len(), 1, "{err:?}");
    assert!(jjfsd.stream_ended().await, "jj-daemon kept the stream");
    assert_eq!(pending_root(&harness), Some(request.root_tree_id.clone()));

    let _jjfsd = ScriptedJjfsd::try_attach_at(&harness, request.root_tree_id.clone())
        .await
        .unwrap();
    let (operation, tree) = recorded(&harness);
    assert_eq!(tree.tree_ids(), new_wc.tree().tree_ids());
    assert_eq!(&operation, harness.repo().op_id());
    assert_eq!(pending_root(&harness), None);
}

/// The answer is lost, and the head moves again before jjfsd attaches:
/// the attach is accepted (jjfsd serves what fetch sent), and the view
/// follows the newer head by itself.
#[tokio::test(flavor = "multi_thread")]
async fn test_fetch_answer_lost_then_head_moves_again() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let first = publish_elsewhere(&harness, &[("b", Content::File(b"b\n"))]);
    let fetching = fetch(&harness);
    answer_snapshot(&mut jjfsd, vec![]).await;
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    assert_eq!(request.root_tree_id, root_of(&first));
    drop(jjfsd);
    fetching.await.unwrap_err();
    let second = publish_elsewhere(&harness, &[("c", Content::File(b"c\n"))]);
    let head = harness.repo().op_id().clone();

    let mut jjfsd = ScriptedJjfsd::try_attach_at(&harness, request.root_tree_id.clone())
        .await
        .unwrap();
    follow_after_attach(&harness, &mut jjfsd, root_of(&second)).await;
    assert_eq!(recorded(&harness).0, head);
    assert_eq!(recorded(&harness).1.tree_ids(), second.tree().tree_ids());
}

/// Fetch waits for a command or snapshot that holds the workspace's
/// command lock, and gives up after a while. Each wait is counted: as
/// waiting while it lasts, and as a wait once fetch has the lock or gave up.
#[tokio::test(flavor = "multi_thread")]
async fn test_fetch_waits_for_the_command_lock() {
    // Polls the counters until `condition` holds, for at most 10 s.
    async fn until(
        harness: &Harness,
        condition: impl Fn(&jj_daemon_api::debug_v1alpha::GetStatsResponse) -> bool,
    ) -> jj_daemon_api::debug_v1alpha::GetStatsResponse {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let stats = harness.daemon().stats.snapshot();
            if condition(&stats) {
                return stats;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the counters never matched: {stats:?}"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let new_wc = publish_elsewhere(&harness, &[("b", Content::File(b"b\n"))]);
    let key = crate::vfs::key_of(&harness.workspace);
    let lock = harness.daemon().vfs.command_lock_of(&key);
    // Bounded, so that a fetch that waits forever fails the test.
    harness
        .daemon()
        .vfs
        .sessions
        .set_checkout_timeout(Duration::from_secs(2));

    // Held until the test lets go (or fails, dropping `release`), for
    // longer than the first fetch waits.
    let (release, released) = std::sync::mpsc::channel::<()>();
    let (held, is_held) = std::sync::mpsc::channel::<()>();
    let holder = {
        let lock = lock.clone();
        std::thread::spawn(move || {
            let _guard = lock.lock();
            held.send(()).unwrap();
            released.recv().ok();
        })
    };
    is_held.recv_timeout(Duration::from_secs(10)).unwrap();
    let before = harness.daemon().stats.snapshot();
    let err = fetch_report(&harness, Arc::new(LocalHeads), Duration::from_millis(200))
        .await
        .unwrap_err();
    assert_eq!(err.reason, "VFS_BUSY", "{err:?}");
    // The advice is a hint, not part of the message.
    assert!(!err.message.contains("fetch again"), "{err:?}");
    assert_eq!(err.hints.len(), 1, "{err:?}");
    jjfsd.expect_no_request().await;
    // Fetch gave up, and stopped waiting at once.
    let given_up = harness.daemon().stats.snapshot();
    assert_eq!(
        (given_up.command_lock_waiting, given_up.command_lock_waits),
        (0, before.command_lock_waits + 1)
    );

    // Released while fetch waits: fetch goes on.
    let fetching = fetch_report(&harness, Arc::new(LocalHeads), Duration::from_secs(20));
    let waiting = until(&harness, |stats| stats.command_lock_waiting == 1).await;
    assert_eq!(waiting.command_lock_waits, before.command_lock_waits + 1);
    release.send(()).ok();
    holder.join().unwrap();
    answer_snapshot(&mut jjfsd, vec![]).await;
    let request = answer_checkout(&mut jjfsd).await;
    assert_eq!(request.root_tree_id, root_of(&new_wc));
    fetching.await.unwrap();
    // The second wait ended with the lock.
    until(&harness, |stats| {
        stats.command_lock_waits == before.command_lock_waits + 2 && stats.command_lock_waiting == 0
    })
    .await;
}

/// The latest head has no working-copy commit for the workspace (another
/// machine forgot it).
#[tokio::test(flavor = "multi_thread")]
async fn test_fetch_without_working_copy_commit_at_head() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let before = recorded(&harness);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let repo = harness.repo();
    let mut tx = repo.start_transaction();
    tx.repo_mut()
        .remove_workspace(jj_lib::ref_name::WorkspaceName::DEFAULT)
        .block_on()
        .unwrap();
    tx.commit("forget elsewhere").block_on().unwrap();

    let fetching = fetch(&harness);
    answer_snapshot(&mut jjfsd, vec![]).await;
    let err = fetching.await.unwrap_err();
    assert_eq!(err.reason, "NO_WORKING_COPY", "{err:?}");
    assert_eq!(recorded(&harness).0, before.0);
    jjfsd.expect_no_request().await;
}

/// A conflicted `@` at the head is checked out flattened, and recorded
/// with its conflicts.
#[tokio::test(flavor = "multi_thread")]
async fn test_fetch_conflicted_head() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let store = harness.repo().store().clone();
    let side = |content: &[u8]| {
        write_tree(&store, &[("conflicted", Content::File(content))])
            .tree_ids()
            .as_resolved()
            .unwrap()
            .clone()
    };
    let conflicted = jj_lib::merged_tree::MergedTree::new(
        store.clone(),
        jj_lib::merge::Merge::from_vec(vec![side(b"left\n"), side(b"base\n"), side(b"right\n")]),
        jj_lib::conflict_labels::ConflictLabels::unlabeled(),
    );
    let new_wc = harness.set_wc_tree_behind_jjfsd(conflicted);
    assert!(new_wc.tree().has_conflict());

    let fetching = fetch(&harness);
    answer_snapshot(&mut jjfsd, vec![]).await;
    let request = answer_checkout(&mut jjfsd).await;
    assert_eq!(request.root_tree_id, root_of(&new_wc));
    fetching.await.unwrap();
    let (_, tree) = recorded(&harness);
    assert_eq!(tree.tree_ids(), new_wc.tree().tree_ids());
    assert!(tree.has_conflict());
}

/// jjfsd fails the checkout for another reason than writes: it certainly
/// didn't apply it, so the pending record is dropped and fetch can run
/// again.
#[tokio::test(flavor = "multi_thread")]
async fn test_fetch_control_error_clears_the_record() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let before = recorded(&harness);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let new_wc = publish_elsewhere(&harness, &[("b", Content::File(b"b\n"))]);
    let fetching = fetch(&harness);
    answer_snapshot(&mut jjfsd, vec![]).await;
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    jjfsd
        .send(FromJjfsd::Error(v1alpha::ControlError {
            request_id: request.request_id,
            code: v1alpha::ControlErrorCode::Internal.into(),
            message: "disk full".to_owned(),
        }))
        .await;
    let err = fetching.await.unwrap_err();
    assert_eq!(err.reason, "VFS_CONTROL_FAILED", "{err:?}");
    assert_eq!(err.hints.len(), 1, "{err:?}");
    assert_eq!(pending_root(&harness), None);
    assert_eq!(recorded(&harness).0, before.0);

    let fetching = fetch(&harness);
    answer_snapshot(&mut jjfsd, vec![]).await;
    let request = answer_checkout(&mut jjfsd).await;
    assert_eq!(request.root_tree_id, root_of(&new_wc));
    fetching.await.unwrap();
}

/// A pending record while jjfsd is attached (a command's checkout
/// succeeded, then recording the new `@` failed): no attach is coming, so
/// fetch settles it from the root the attached jjfsd serves, and goes on.
#[tokio::test(flavor = "multi_thread")]
async fn test_fetch_settles_a_pending_record_while_attached() {
    let harness = Harness::new().await;
    let wc = harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let workspace = harness.load_backing_workspace();
    workspace
        .working_copy()
        .downcast_ref::<crate::vfs::working_copy::VfsWorkingCopy>()
        .unwrap()
        .record_pending(crate::vfs::working_copy::Pending {
            operation_id: None,
            at_operation_id: None,
            root: root_of(&wc),
            tree: wc.tree(),
            commit_id: None,
            kind: crate::vfs::working_copy::PendingKind::Snapshot,
            base_tree: None,
            transaction_id: None,
            instance_id: None,
            writes_elsewhere: false,
        })
        .unwrap();
    let new_wc = publish_elsewhere(&harness, &[("b", Content::File(b"b\n"))]);
    let fetching = fetch(&harness);
    answer_snapshot(&mut jjfsd, vec![]).await;
    let request = answer_checkout(&mut jjfsd).await;
    assert_eq!(request.root_tree_id, root_of(&new_wc));
    fetching.await.unwrap();
    assert_eq!(pending_root(&harness), None);
    assert_eq!(recorded(&harness).0, *harness.repo().op_id());
}

/// The ancestry check stops where the two operations' histories meet,
/// without reading the whole operation log.
#[tokio::test(flavor = "multi_thread")]
async fn test_ancestry_walk_stops_where_histories_meet() {
    let harness = Harness::new().await;
    let mut wc = harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let first = harness.repo().operation().clone();
    for i in 0..100 {
        wc = describe_elsewhere(&harness.repo(), &wc, &format!("history {i}"));
    }
    let base = harness.repo();
    describe_elsewhere(&base, &wc, "mine");
    let mine = harness_head_after(&base);
    describe_elsewhere(&base, &wc, "sibling");
    let loader = base.loader();
    let sibling = loader
        .op_heads_store()
        .get_op_heads()
        .block_on()
        .unwrap()
        .into_iter()
        .find(|id| *id != *mine.id())
        .unwrap();
    let sibling = loader.load_operation(&sibling).block_on().unwrap();

    let (descends, read) = super::descends_from(&sibling, mine.id())
        .block_on()
        .unwrap();
    assert!(!descends);
    assert!(read <= 6, "read {read} operations");
    let (descends, read) = super::descends_from(&mine, base.op_id())
        .block_on()
        .unwrap();
    assert!(descends);
    assert!(read <= 4, "read {read} operations");
    // A far ancestor is found too, reading its distance.
    let (descends, _) = super::descends_from(&mine, first.id()).block_on().unwrap();
    assert!(descends);
}

/// The single operation head on top of `base`'s operation, read without
/// merging.
fn harness_head_after(base: &Arc<jj_lib::repo::ReadonlyRepo>) -> jj_lib::operation::Operation {
    let loader = base.loader();
    let heads = loader.op_heads_store().get_op_heads().block_on().unwrap();
    assert_eq!(heads.len(), 1);
    loader.load_operation(&heads[0]).block_on().unwrap()
}

/// The client's environment is taken only for a workspace this jj-daemon
/// serves.
#[tokio::test(flavor = "multi_thread")]
async fn test_fetch_rpc_takes_the_environment_only_when_served() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let before = harness.daemon().vfs.environment();
    let status = harness
        .services()
        .fetch_workspace(tonic::Request::new(api::FetchWorkspaceRequest {
            workspace: Some(api::WorkspaceRef {
                repository_id: "repo-1".to_owned(),
                workspace_name: "other".to_owned(),
            }),
            environment: HashMap::from([("JJ_USER".to_owned(), "someone".to_owned())]),
        }))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{status:?}");
    assert_eq!(harness.daemon().vfs.environment(), before);
}

/// `descends_from` on the operation itself, and across a merge operation.
#[tokio::test(flavor = "multi_thread")]
async fn test_descends_from_itself_and_across_a_merge() {
    let harness = Harness::new().await;
    let wc = harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let base = harness.repo();
    let (descends, read) = super::descends_from(base.operation(), base.op_id())
        .block_on()
        .unwrap();
    assert!(descends);
    assert_eq!(read, 1);

    // Two heads on `base`, merged by the next load.
    describe_elsewhere(&base, &wc, "first");
    let loader = base.loader();
    let first = harness_head_after(&base);
    describe_elsewhere(&base, &wc, "second");
    let second = loader
        .op_heads_store()
        .get_op_heads()
        .block_on()
        .unwrap()
        .into_iter()
        .find(|id| id != first.id())
        .unwrap();
    let merge = harness.repo();
    assert_eq!(merge.operation().parent_ids().len(), 2);
    let merge = merge.operation();
    for ancestor in [base.op_id(), first.id(), &second] {
        let (descends, _) = super::descends_from(merge, ancestor).block_on().unwrap();
        assert!(descends, "{ancestor:?}");
    }
    let (descends, _) = super::descends_from(&first, merge.id()).block_on().unwrap();
    assert!(!descends);
    let second = loader.load_operation(&second).block_on().unwrap();
    let (descends, _) = super::descends_from(&second, first.id())
        .block_on()
        .unwrap();
    assert!(!descends);
}

/// The client's environment is taken for a workspace this jj-daemon
/// serves, without the passphrase prompt variables; a key outside the
/// allowlist is refused, as by ResolveInvocation.
#[tokio::test(flavor = "multi_thread")]
async fn test_fetch_rpc_environment() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let request = |environment: HashMap<String, String>| {
        tonic::Request::new(api::FetchWorkspaceRequest {
            workspace: Some(api::WorkspaceRef {
                repository_id: "repo-1".to_owned(),
                workspace_name: "default".to_owned(),
            }),
            environment,
        })
    };
    let before = harness.daemon().vfs.environment();
    let status = harness
        .services()
        .fetch_workspace(request(HashMap::from([(
            "LD_PRELOAD".to_owned(),
            "x".to_owned(),
        )])))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument, "{status:?}");
    assert_eq!(harness.daemon().vfs.environment(), before);

    let mut environment = before.clone();
    environment.insert("JJ_USER".to_owned(), "someone".to_owned());
    let mut with_prompt = environment.clone();
    with_prompt.insert("DISPLAY".to_owned(), ":1".to_owned());
    harness
        .services()
        .fetch_workspace(request(with_prompt))
        .await
        .unwrap();
    // Read back without the passphrase prompt variables.
    assert_eq!(harness.daemon().vfs.environment(), environment);
}

/// A file in the mount changes between fetch's snapshot and its checkout of
/// the moved `@`: jjfsd refuses the strict checkout, and fetch fails with
/// `VFS_FILES_CHANGED` instead of reporting a head the mount doesn't show.
/// Nothing is recorded, so the next snapshot merges the write into `@`.
#[tokio::test(flavor = "multi_thread")]
async fn test_fetch_with_a_write_during_its_checkout() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    let before = recorded(&harness);
    publish_elsewhere(&harness, &[("a", Content::File(b"from elsewhere\n"))]);

    let fetching = fetch(&harness);
    answer_snapshot(&mut jjfsd, vec![]).await;
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    assert_eq!(request.keep_entries_after_gen, None);
    jjfsd
        .send(FromJjfsd::Error(v1alpha::ControlError {
            request_id: request.request_id,
            code: v1alpha::ControlErrorCode::Dirty.into(),
            message: "dirty entries".to_owned(),
        }))
        .await;
    let err = fetching.await.unwrap_err();
    assert_eq!(err.reason, "VFS_FILES_CHANGED", "{err:?}");
    let (operation, tree) = recorded(&harness);
    assert_eq!(operation, before.0);
    assert_eq!(tree.tree_ids(), before.1.tree_ids());
    jjfsd.expect_no_request().await;
}

/// A background snapshot merges the mount's write into a moved `@`, which
/// conflicts, and keeps the warning for the next command. A fetch that
/// finds nothing to do is that command: it shows the warning, right after
/// the conflict appeared.
#[tokio::test(flavor = "multi_thread")]
async fn test_fetch_shows_the_warning_of_a_background_snapshot() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    publish_elsewhere(&harness, &[("a", Content::File(b"other\n"))]);
    let file = jjfsd.write_file(b"mine\n").await;
    jjfsd
        .send(FromJjfsd::WorkspaceDirty(v1alpha::WorkspaceDirty {
            workspace: Some(jjfsd.workspace.clone()),
            stopping: false,
        }))
        .await;
    answer_snapshot(
        &mut jjfsd,
        vec![changed(
            "a",
            Kind::File(v1alpha::changed_entry::File {
                file_id: file,
                executable: false,
            }),
        )],
    )
    .await;
    // The checkout that retires the write, then `@`'s.
    answer_checkout(&mut jjfsd).await;
    answer_checkout(&mut jjfsd).await;
    for _ in 0..200 {
        if recorded(&harness).0 == *harness.repo().op_id() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(harness.wc_commit().has_conflict(), "the merge conflicts");

    let report = fetch_report(&harness, Arc::new(LocalHeads), super::LOCK_WAIT)
        .await
        .unwrap();
    assert!(
        report
            .warnings
            .iter()
            .any(|warning| warning.contains("now has conflicts")),
        "{:?} {:?}",
        report.notices,
        report.warnings
    );
}

/// A background snapshot merges the mount's write into a moved `@`, which
/// conflicts, and publishes the merge: the working copy is at the head. But
/// jjfsd refuses the checkout of `@` (a write came meanwhile), so the mount
/// still serves its own bytes, without markers. A fetch then is not up to
/// date: it snapshots, and checks `@`'s tree, with the markers, out on
/// jjfsd.
#[tokio::test(flavor = "multi_thread")]
async fn test_fetch_after_a_refused_follow_shows_at() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    publish_elsewhere(&harness, &[("a", Content::File(b"other\n"))]);
    let file = jjfsd.write_file(b"mine\n").await;
    let background = harness.background_snapshot();
    answer_snapshot(
        &mut jjfsd,
        vec![changed(
            "a",
            Kind::File(v1alpha::changed_entry::File {
                file_id: file,
                executable: false,
            }),
        )],
    )
    .await;
    // The checkout that retires the write, then `@`'s, which jjfsd refuses.
    answer_checkout(&mut jjfsd).await;
    let ToJjfsd::CheckoutRequest(request) = jjfsd.next_request().await else {
        panic!("expected a checkout request");
    };
    assert_eq!(request.keep_entries_after_gen, None);
    jjfsd
        .send(FromJjfsd::Error(v1alpha::ControlError {
            request_id: request.request_id,
            code: v1alpha::ControlErrorCode::Dirty.into(),
            message: "dirty entries".to_owned(),
        }))
        .await;
    background.await.unwrap();
    assert!(harness.wc_commit().has_conflict(), "the merge conflicts");
    assert_eq!(&recorded(&harness).0, harness.repo().op_id(), "at the head");
    assert_ne!(
        jjfsd.root,
        root_of(&harness.wc_commit()),
        "the mount lags @"
    );
    assert_eq!(pending_root(&harness), None);

    let mut fetching = std::pin::pin!(fetch(&harness));
    let request = match jjfsd.race(&mut fetching).await {
        Ok(fetched) => panic!("fetch returned {fetched:?}, but the mount doesn't show @"),
        Err(ToJjfsd::SnapshotRequest(request)) => request,
        Err(request) => panic!("expected a snapshot request: {request:?}"),
    };
    jjfsd
        .send(FromJjfsd::SnapshotResult(v1alpha::SnapshotResult {
            request_id: request.request_id,
            snapshot_gen: 2,
            entries: vec![],
            base_root_tree_id: jjfsd.root.clone(),
        }))
        .await;
    let checkout = answer_checkout(&mut jjfsd).await;
    assert_eq!(checkout.keep_entries_after_gen, None, "a strict checkout");
    let fetched = fetching.await.unwrap();
    let wc = harness.wc_commit();
    assert_eq!(checkout.root_tree_id, root_of(&wc), "the mount shows @");
    assert!(
        matches!(
            fetched,
            Fetched::Updated {
                checked_out: true,
                ..
            }
        ),
        "{fetched:?}"
    );
    jjfsd.expect_no_request().await;
}

/// jj waits for `FetchWorkspace` longer than jj-daemon may take: the wait
/// for the command lock, the snapshot and the checkout, each at its limit.
/// A jj that gave up earlier would report a fetch that is still running.
#[test]
fn test_fetch_timeout_covers_jj_daemon_limits() {
    use crate::vfs::control::CHECKOUT_TIMEOUT;
    use crate::vfs::control::SNAPSHOT_TIMEOUT;
    assert!(
        jj_cli_lib::FETCH_TIMEOUT > super::LOCK_WAIT + SNAPSHOT_TIMEOUT + CHECKOUT_TIMEOUT,
        "{:?}",
        jj_cli_lib::FETCH_TIMEOUT
    );
}

/// Names in a sentence: "a", "a and b", "a, b and c".
#[test]
fn test_in_words() {
    let words = |names: &[&str]| super::in_words(names.iter().map(|name| (*name).to_owned()));
    assert_eq!(words(&["a"]), "a");
    assert_eq!(words(&["a", "b"]), "a and b");
    assert_eq!(words(&["a", "b", "c"]), "a, b and c");
}

/// The working copy is rendered with the user's templates, else with jj's
/// default one, with a warning that says which; if neither renders, the
/// report is empty (jj prints the commit id), and the warning claims no
/// fallback.
#[test]
fn test_render_with_fallback() {
    let failed = || DaemonError::internal("broken");
    let rendered = |user: Result<&str, ()>, default: Result<&str, ()>| {
        let mut warnings = vec![];
        let report = super::render_with_fallback(
            || {
                user.map(|text| text.as_bytes().to_vec())
                    .map_err(|()| failed())
            },
            || {
                default
                    .map(|text| text.as_bytes().to_vec())
                    .map_err(|()| failed())
            },
            &mut warnings,
        );
        (report, warnings)
    };
    assert_eq!(
        rendered(Ok("user"), Ok("default")),
        ("user".to_owned(), vec![])
    );
    assert_eq!(
        rendered(Err(()), Ok("default")),
        (
            "default".to_owned(),
            vec!["Couldn't render the working copy: broken; used jj's default template".to_owned()]
        )
    );
    assert_eq!(
        rendered(Err(()), Err(())),
        (
            String::new(),
            vec!["Couldn't render the working copy: broken".to_owned()]
        )
    );
}

/// The local head source merged two heads, and published the merge, before
/// jjfsd failed the snapshot: the error says the heads were merged, not
/// that nothing was published.
#[tokio::test(flavor = "multi_thread")]
async fn test_fetch_snapshot_fails_after_merging_two_heads() {
    let harness = Harness::new().await;
    let wc = harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let base = harness.repo();
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    describe_elsewhere(&base, &wc, "first machine");
    describe_elsewhere(&base, &wc, "second machine");
    let fetching = fetch(&harness);
    let ToJjfsd::SnapshotRequest(request) = jjfsd.next_request().await else {
        panic!("expected a snapshot request");
    };
    jjfsd
        .send(FromJjfsd::Error(v1alpha::ControlError {
            request_id: request.request_id,
            code: v1alpha::ControlErrorCode::Internal.into(),
            message: "disk full".to_owned(),
        }))
        .await;
    let err = fetching.await.unwrap_err();
    assert_eq!(err.reason, "VFS_CONTROL_FAILED", "{err:?}");
    let heads = base
        .loader()
        .op_heads_store()
        .get_op_heads()
        .block_on()
        .unwrap();
    assert_eq!(heads.len(), 1, "the heads were merged");
    assert!(
        err.hints
            .iter()
            .all(|hint| !hint.contains("Nothing was published")),
        "{err:?}"
    );
    assert!(
        err.hints.iter().any(|hint| hint
            .contains("heads were merged, and the merge published; the mount wasn't updated")),
        "{err:?}"
    );
}

/// Another process published while jjfsd took the snapshot, which then
/// failed: fetch merged nothing, so the error says nothing of a merge.
#[tokio::test(flavor = "multi_thread")]
async fn test_fetch_snapshot_fails_after_a_publish_elsewhere() {
    let harness = Harness::new().await;
    harness.set_wc_files(&[("a", Content::File(b"a\n"))]);
    let mut jjfsd = ScriptedJjfsd::attach(&harness).await;
    publish_elsewhere(&harness, &[("b", Content::File(b"b\n"))]);
    let fetching = fetch(&harness);
    let ToJjfsd::SnapshotRequest(request) = jjfsd.next_request().await else {
        panic!("expected a snapshot request");
    };
    // Mid-fetch: the operation heads change, but not by fetch.
    publish_elsewhere(&harness, &[("c", Content::File(b"c\n"))]);
    jjfsd
        .send(FromJjfsd::Error(v1alpha::ControlError {
            request_id: request.request_id,
            code: v1alpha::ControlErrorCode::Internal.into(),
            message: "disk full".to_owned(),
        }))
        .await;
    let err = fetching.await.unwrap_err();
    assert_eq!(err.reason, "VFS_CONTROL_FAILED", "{err:?}");
    assert!(
        err.hints.iter().all(|hint| !hint.contains("merged")),
        "{err:?}"
    );
}

/// A fetch with nothing to change shows the warnings queued for the next
/// command. If it can't load the repository to do that, it fails, and the
/// warnings stay queued for the next command.
#[tokio::test(flavor = "multi_thread")]
async fn test_fetch_that_cannot_load_keeps_the_queued_warnings() {
    use std::os::unix::fs::PermissionsExt as _;

    let harness = Harness::new().await;
    let _jjfsd = ScriptedJjfsd::attach(&harness).await;
    let head = recorded(&harness).0;
    harness.queue_notice("Warning: earlier");
    // The operation heads can't be read.
    let op_heads = harness
        .load_backing_workspace()
        .repo_path()
        .join("op_heads")
        .join("heads");
    let mode = |mode| std::fs::set_permissions(&op_heads, std::fs::Permissions::from_mode(mode));
    mode(0o000).unwrap();
    let failed = fetch_report(
        &harness,
        Arc::new(FixedHead(head.clone())),
        super::LOCK_WAIT,
    )
    .await;
    mode(0o755).unwrap();
    failed.unwrap_err();
    assert_eq!(harness.queued_notices(), ["Warning: earlier"]);

    let report = fetch_report(&harness, Arc::new(FixedHead(head)), super::LOCK_WAIT)
        .await
        .unwrap();
    assert_eq!(
        report.fetched,
        Fetched::UpToDate {
            operation_id: recorded(&harness).0
        }
    );
    assert_eq!(report.warnings, ["earlier"]);
}
