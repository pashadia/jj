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
use tonic::Code;
use tonic::transport::Channel;

use crate::vfs::testutil::Content;
use crate::vfs::testutil::Harness;
use crate::vfs::testutil::write_tree;

/// The root tree of the harness's workspace, from `ListWorkspaces`.
async fn root_tree(client: &mut VfsObjectsClient<Channel>) -> Vec<u8> {
    let response = client
        .list_workspaces(v1alpha::ListWorkspacesRequest {})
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
        .list_workspaces(v1alpha::ListWorkspacesRequest {})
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
    let id = write_file(&harness, &mut client, &[&big[..1000], &big[1000..]]).await;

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
        super::write_upload(store, path, &mut inbound, Duration::from_secs(60)),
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
        super::forward_upload(&mut inbound, &tx, Duration::from_millis(50)),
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
        .list_workspaces(v1alpha::ListWorkspacesRequest {})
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
        .list_workspaces(v1alpha::ListWorkspacesRequest {})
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
        .list_workspaces(v1alpha::ListWorkspacesRequest {})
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
        .list_workspaces(v1alpha::ListWorkspacesRequest {})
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
        .list_workspaces(v1alpha::ListWorkspacesRequest {})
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
        .list_workspaces(v1alpha::ListWorkspacesRequest {})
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
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_JJ (see cli/tests/test_daemon_server.rs)"]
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
/// backend; reading it fetches it once, with its size in bytes. A ranged
/// read counts once more, with the bytes the store read up to the range's
/// end. Every request is counted.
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
    assert_eq!(fetches_of(&ranged, "file"), (2, content.len() as u64 + 30));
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
    assert_eq!(harness.daemon().stats.snapshot(), after);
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

/// In jj-server: `ReadFile` reads the range asked for straight from
/// jj-server. Each read counts as a fetch of its file, with the bytes
/// jj-server sent: a whole read the file's size, a ranged one the range's
/// length.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_JJ (see cli/tests/test_daemon_server.rs)"]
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
    assert_eq!(fetches_of(&ranged, "file"), (2, content.len() as u64 + 20));
    assert_eq!(fetches_of(&ranged, "other"), (0, 0));
    assert_eq!(ranged.vfs_requests["read_file"], 2);
    assert_monotonic(&read, &ranged);
}
