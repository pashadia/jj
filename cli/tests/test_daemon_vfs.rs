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

//! jj in a VFS workspace: jj-daemon serves the workspace to jjfsd, here a
//! scripted jjfsd in the test process, and jj commands run in the mount (a
//! plain directory holding the `.jj` marker that jjfsd would serve).
//!
//! The order of a command: snapshot (jjfsd reports its pending changes),
//! write the commit, check the new tree out on jjfsd, run the command, check
//! out the new `@` on jjfsd if its tree changed, publish.

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::thread::JoinHandle;
use std::time::Duration;
use std::time::Instant;

use jj_daemon::workspace_add::WorkspaceAddVfsArgs;
use jjfsd_proto::v1alpha;
use jjfsd_proto::v1alpha::changed_entry::Kind;
use jjfsd_proto::v1alpha::control_from_daemon::Msg as ToJjfsd;
use jjfsd_proto::v1alpha::control_from_jjfsd::Msg as FromJjfsd;
use jjfsd_proto::v1alpha::vfs_control_client::VfsControlClient;
use jjfsd_proto::v1alpha::vfs_objects_client::VfsObjectsClient;
use tonic::transport::Channel;

use crate::common::TestEnvironment;

/// What the scripted jjfsd holds and has been asked.
#[derive(Default)]
struct JjfsdState {
    /// The root tree it serves.
    root: Vec<u8>,
    /// Changed entries no checkout has retired, as (gen, entry).
    pending: Vec<(u64, v1alpha::ChangedEntry)>,
    /// The mutation counter.
    generation: u64,
    /// Every checkout jj-daemon asked for.
    checkouts: Vec<v1alpha::CheckoutRequest>,
    /// Number of snapshots jj-daemon asked for.
    snapshots: usize,
    /// A change made right after the next snapshot, during the command.
    during_command: Option<v1alpha::ChangedEntry>,
    /// The `Settings` jj-daemon sent after the attach and the snapshot
    /// requests, in the order they arrived: `Some` for settings, `None` for
    /// a snapshot request.
    resends: Vec<Option<v1alpha::Settings>>,
    /// The settings last received, the attach's first.
    last_settings: Option<v1alpha::Settings>,
    /// Settings received and not yet followed by a snapshot request.
    settings_pending: bool,
    /// What jj-daemon did that the protocol's rules forbid: a `Settings`
    /// equal to the last, two without a snapshot request between, or one
    /// followed by a request other than a snapshot's. Checked when the test
    /// ends.
    violations: Vec<String>,
}

/// A jjfsd played by the test: it answers every snapshot with its pending
/// entries and applies every checkout, refusing a strict one while it has
/// pending entries, as jjfsd does.
pub(crate) struct ScriptedJjfsd {
    state: Arc<Mutex<JjfsdState>>,
    runtime: tokio::runtime::Runtime,
    objects: VfsObjectsClient<Channel>,
    workspace: v1alpha::WorkspaceRef,
    /// Sends jj-daemon messages of the test's own, such as `WorkspaceDirty`.
    outbound: tokio::sync::mpsc::Sender<v1alpha::ControlFromJjfsd>,
}

impl ScriptedJjfsd {
    pub(crate) fn start(socket: &Path, workspace: v1alpha::WorkspaceRef) -> Self {
        Self::start_with(socket, workspace, true)
    }

    /// [`Self::start`]; `keeps` says whether it attaches with the capability
    /// to keep files at a checkout, as a current jjfsd does (an older one has
    /// none).
    pub(crate) fn start_with(socket: &Path, workspace: v1alpha::WorkspaceRef, keeps: bool) -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let state = Arc::new(Mutex::new(JjfsdState::default()));
        let (objects, mut control) = runtime.block_on(async {
            let channel = connect(socket).await;
            (
                VfsObjectsClient::new(channel.clone()),
                VfsControlClient::new(channel),
            )
        });
        let mut objects_for_hello = objects.clone();
        let root = runtime.block_on(async {
            objects_for_hello
                .hello(v1alpha::HelloRequest {
                    version: Some(jjfsd_proto::PROTOCOL_VERSION),
                    features: vec![],
                })
                .await
                .unwrap();
            let workspaces = objects_for_hello
                .list_workspaces(v1alpha::ListWorkspacesRequest::default())
                .await
                .unwrap()
                .into_inner()
                .workspaces;
            workspaces
                .into_iter()
                .find(|info| info.workspace.as_ref() == Some(&workspace))
                .unwrap()
                .root_tree_id
        });
        state.lock().unwrap().root = root.clone();
        let (outbound, rx) = tokio::sync::mpsc::channel(16);
        let mut inbound = runtime.block_on(async {
            outbound
                .send(v1alpha::ControlFromJjfsd {
                    msg: Some(FromJjfsd::Attach(v1alpha::ControlAttach {
                        workspace: Some(workspace.clone()),
                        root_tree_id: root,
                        instance_id: String::new(),
                        capabilities: if keeps {
                            vec!["checkout.keep_paths".to_owned()]
                        } else {
                            vec![]
                        },
                    })),
                })
                .await
                .unwrap();
            control
                .control(tokio_stream::wrappers::ReceiverStream::new(rx))
                .await
                .unwrap()
                .into_inner()
        });
        // The reply to the attach comes first, before any request.
        let settings = runtime.block_on(inbound.message()).unwrap().unwrap().msg;
        let Some(ToJjfsd::Settings(settings)) = settings else {
            panic!("the first message must be Settings, got {settings:?}");
        };
        state.lock().unwrap().last_settings = Some(settings);
        let answer_state = state.clone();
        let own_outbound = outbound.clone();
        runtime.spawn(async move {
            while let Ok(Some(message)) = inbound.message().await {
                let message = message.msg.unwrap();
                if let ToJjfsd::Settings(settings) = message {
                    // Settings change what jjfsd does; nothing answers them.
                    let mut state = answer_state.lock().unwrap();
                    if state.settings_pending {
                        state
                            .violations
                            .push("two Settings without a snapshot request between".to_owned());
                    }
                    if state.last_settings.as_ref() == Some(&settings) {
                        state
                            .violations
                            .push(format!("Settings equal to the last: {settings:?}"));
                    }
                    state.settings_pending = true;
                    state.last_settings = Some(settings.clone());
                    state.resends.push(Some(settings));
                    continue;
                }
                let reply = answer(&answer_state, message);
                outbound
                    .send(v1alpha::ControlFromJjfsd { msg: Some(reply) })
                    .await
                    .unwrap();
            }
        });
        Self {
            state,
            runtime,
            objects,
            workspace,
            outbound: own_outbound,
        }
    }

    /// Reports that the workspace has changes, as jjfsd does after a write.
    fn dirty(&self) {
        let message = v1alpha::ControlFromJjfsd {
            msg: Some(FromJjfsd::WorkspaceDirty(v1alpha::WorkspaceDirty {
                workspace: Some(self.workspace.clone()),
                stopping: false,
            })),
        };
        self.runtime.block_on(self.outbound.send(message)).unwrap();
    }

    /// Writes `content` at `path`, as a write in the mount would.
    pub(crate) fn write(&self, path: &str, content: &[u8]) {
        let mut objects = self.objects.clone();
        let messages = [
            v1alpha::WriteFileRequest {
                msg: Some(v1alpha::write_file_request::Msg::Header(
                    v1alpha::WriteFileHeader {
                        workspace: Some(self.workspace.clone()),
                        repo_path: path.to_owned(),
                        length: None,
                    },
                )),
            },
            v1alpha::WriteFileRequest {
                msg: Some(v1alpha::write_file_request::Msg::Data(content.to_vec())),
            },
        ];
        let file_id = self.runtime.block_on(async {
            objects
                .write_file(tokio_stream::iter(messages))
                .await
                .unwrap()
                .into_inner()
                .file_id
        });
        self.change(
            path,
            Kind::File(v1alpha::changed_entry::File {
                file_id,
                executable: false,
            }),
        );
    }

    /// Records a change at `path`.
    fn change(&self, path: &str, kind: Kind) {
        let mut state = self.state.lock().unwrap();
        state.generation += 1;
        let generation = state.generation;
        state.pending.push((
            generation,
            v1alpha::ChangedEntry {
                repo_path: path.to_owned(),
                kind: Some(kind),
            },
        ));
    }

    pub(crate) fn checkouts(&self) -> Vec<v1alpha::CheckoutRequest> {
        self.state.lock().unwrap().checkouts.clone()
    }

    /// The settings jj-daemon sent after the attach, and where each came
    /// among the snapshot requests (`None`).
    fn resends(&self) -> Vec<Option<v1alpha::Settings>> {
        self.state.lock().unwrap().resends.clone()
    }

    /// What jj-daemon sent that the protocol forbids (see `JjfsdState`).
    fn violations(&self) -> Vec<String> {
        let state = self.state.lock().unwrap();
        let mut violations = state.violations.clone();
        if state.settings_pending {
            violations.push("Settings never followed by a request".to_owned());
        }
        violations
    }

    fn snapshots(&self) -> usize {
        self.state.lock().unwrap().snapshots
    }

    /// The root tree of the workspace's `@` at head, from jj-daemon.
    fn daemon_root(&self) -> Vec<u8> {
        let mut objects = self.objects.clone();
        self.runtime.block_on(async {
            objects
                .list_workspaces(v1alpha::ListWorkspacesRequest::default())
                .await
                .unwrap()
                .into_inner()
                .workspaces
                .into_iter()
                .find(|info| info.workspace.as_ref() == Some(&self.workspace))
                .unwrap()
                .root_tree_id
        })
    }

    /// The root tree it serves.
    pub(crate) fn root(&self) -> Vec<u8> {
        self.state.lock().unwrap().root.clone()
    }

    /// The content of the file `name` at the top of the tree it serves, read
    /// through jj-daemon as a read in the mount would be.
    pub(crate) fn read(&self, name: &str) -> Vec<u8> {
        let mut objects = self.objects.clone();
        let root = self.root();
        self.runtime.block_on(async {
            let entries = objects
                .read_tree(v1alpha::ReadTreeRequest {
                    workspace: Some(self.workspace.clone()),
                    repo_path: String::new(),
                    tree_id: root,
                    page_token: String::new(),
                    page_size: 0,
                })
                .await
                .unwrap()
                .into_inner()
                .entries;
            let entry = entries.iter().find(|entry| entry.name == name).unwrap();
            let Some(v1alpha::tree_entry::Kind::File(file)) = &entry.kind else {
                panic!("{name} is not a file: {entry:?}");
            };
            let mut stream = objects
                .read_file(v1alpha::ReadFileRequest {
                    workspace: Some(self.workspace.clone()),
                    repo_path: name.to_owned(),
                    file_id: file.file_id.clone(),
                    offset: 0,
                    length: None,
                })
                .await
                .unwrap()
                .into_inner();
            let mut content = vec![];
            while let Some(chunk) = stream.message().await.unwrap() {
                content.extend_from_slice(&chunk.data);
            }
            content
        })
    }
}

/// jjfsd's answer to a request.
fn answer(state: &Mutex<JjfsdState>, request: ToJjfsd) -> FromJjfsd {
    let mut state = state.lock().unwrap();
    if std::mem::take(&mut state.settings_pending)
        && !matches!(request, ToJjfsd::SnapshotRequest(_))
    {
        state
            .violations
            .push(format!("Settings followed by {request:?}"));
    }
    match request {
        ToJjfsd::Settings(_) => unreachable!("Settings are recorded, not answered"),
        ToJjfsd::SnapshotRequest(request) => {
            state.snapshots += 1;
            state.resends.push(None);
            let result = v1alpha::SnapshotResult {
                request_id: request.request_id,
                snapshot_gen: state.generation,
                entries: state
                    .pending
                    .iter()
                    .map(|(_, entry)| entry.clone())
                    .collect(),
                base_root_tree_id: state.root.clone(),
            };
            if let Some(entry) = state.during_command.take() {
                state.generation += 1;
                let generation = state.generation;
                state.pending.push((generation, entry));
            }
            FromJjfsd::SnapshotResult(result)
        }
        ToJjfsd::CheckoutRequest(request) => {
            state.checkouts.push(request.clone());
            match request.keep_entries_after_gen {
                Some(keep) => state.pending.retain(|(generation, _)| *generation > keep),
                None if !state.pending.is_empty() => {
                    return FromJjfsd::Error(v1alpha::ControlError {
                        request_id: request.request_id,
                        code: v1alpha::ControlErrorCode::Dirty.into(),
                        message: "dirty entries".to_owned(),
                    });
                }
                None => {}
            }
            state.root = request.root_tree_id;
            FromJjfsd::CheckoutDone(v1alpha::CheckoutDone {
                request_id: request.request_id,
            })
        }
    }
}

async fn connect(socket: &Path) -> Channel {
    let socket = socket.to_owned();
    tonic::transport::Endpoint::from_static("http://jj-daemon.invalid")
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

/// A jj-daemon in a thread of the test process, serving one VFS workspace,
/// `repo-1/default`, whose mount is `mount` and whose backing workspace is
/// `backing`, with a scripted jjfsd attached.
struct VfsTest {
    env: TestEnvironment,
    jjfsd: ScriptedJjfsd,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<JoinHandle<()>>,
    _socket_dir: tempfile::TempDir,
}

impl VfsTest {
    /// Sets up `backing` with `files` in `@-` and an empty `@`. jj-daemon
    /// doesn't watch the operation heads: the tests control when the mount
    /// follows.
    fn new(files: &[(&str, &str)]) -> Self {
        Self::with_head_poll(files, None)
    }

    /// [`Self::new`], with jj-daemon polling the operation heads every
    /// `head_poll`.
    fn with_head_poll(files: &[(&str, &str)], head_poll: Option<Duration>) -> Self {
        Self::with_options(files, head_poll, true)
    }

    /// [`Self::new`] with a jjfsd that attaches without the capability to keep
    /// files at a checkout (one older than the field).
    fn without_keep(files: &[(&str, &str)]) -> Self {
        Self::with_options(files, None, false)
    }

    fn with_options(files: &[(&str, &str)], head_poll: Option<Duration>, keeps: bool) -> Self {
        let env = TestEnvironment::default();
        env.run_jj_in(".", ["git", "init", "backing"]).success();
        let backing = env.work_dir("backing");
        for (path, content) in files {
            backing.write_file(path, content);
        }
        backing.run_jj(["commit", "-m", "base"]).success();
        let socket_dir = tempfile::Builder::new()
            .prefix("jjd-")
            .tempdir_in("/tmp")
            .unwrap();
        let socket = socket_dir.path().join("run").join("daemon.sock");
        let registry = env.env_root().join("workspaces.toml");
        let mount = env.env_root().join("mount");
        jj_daemon::workspace_add::run_vfs(
            &WorkspaceAddVfsArgs {
                repository_id: "repo-1".to_owned(),
                workspace_name: "default".to_owned(),
                mount: mount.clone(),
                backing: Some(env.env_root().join("backing")),
                server: None,
            },
            &registry,
        )
        .unwrap();
        write_marker(&mount, &socket);
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let ledger = env.env_root().join("transactions");
        let thread = {
            let socket = socket.clone();
            std::thread::spawn(move || {
                tokio::runtime::Builder::new_multi_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(jj_daemon::serve_with_head_poll(
                        socket,
                        registry,
                        Some(ledger),
                        head_poll.map_or(jj_daemon::HeadPoll::Off, jj_daemon::HeadPoll::Every),
                        async {
                            stopped.await.ok();
                        },
                    ))
                    .unwrap();
            })
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        while !socket.exists() {
            assert!(Instant::now() < deadline, "jj-daemon didn't start");
            std::thread::sleep(Duration::from_millis(10));
        }
        let jjfsd = ScriptedJjfsd::start_with(
            &socket,
            v1alpha::WorkspaceRef {
                repository_id: "repo-1".to_owned(),
                workspace_name: "default".to_owned(),
            },
            keeps,
        );
        Self {
            env,
            jjfsd,
            stop: Some(stop),
            thread: Some(thread),
            _socket_dir: socket_dir,
        }
    }

    /// Runs jj in the mount.
    fn jj(&self, args: &[&str]) -> crate::common::CommandOutput {
        self.env.work_dir("mount").run_jj(args)
    }

    /// The operation log's descriptions, newest first, without a snapshot.
    fn op_descriptions(&self) -> Vec<String> {
        self.jj(&[
            "op",
            "log",
            "--ignore-working-copy",
            "--no-graph",
            "-T",
            r#"description.first_line() ++ "\n""#,
        ])
        .success()
        .stdout
        .into_raw()
        .lines()
        .map(str::to_owned)
        .collect()
    }
}

impl Drop for VfsTest {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            stop.send(()).ok();
        }
        if let Some(thread) = self.thread.take() {
            thread.join().ok();
        }
        if !std::thread::panicking() {
            let violations = self.jjfsd.violations();
            assert!(violations.is_empty(), "{violations:?}");
        }
    }
}

/// Writes the `.jj` marker jjfsd serves at the mount root, for
/// `repo-1/default`.
fn write_marker(mount: &Path, socket: &Path) {
    write_marker_for(mount, socket, "repo-1", "default");
}

/// Writes the `.jj` marker jjfsd serves at the mount root, for the workspace
/// `workspace_name` of the repository `repository_id`.
pub(crate) fn write_marker_for(
    mount: &Path,
    socket: &Path,
    repository_id: &str,
    workspace_name: &str,
) {
    let dot_jj = mount.join(".jj");
    std::fs::create_dir_all(dot_jj.join("repo/store")).unwrap();
    std::fs::create_dir_all(dot_jj.join("working_copy")).unwrap();
    std::fs::write(dot_jj.join("repo/store/type"), "jj_daemon").unwrap();
    std::fs::write(dot_jj.join("working_copy/type"), "jj_daemon").unwrap();
    std::fs::write(
        dot_jj.join("working_copy/workspace"),
        format!("repository_id = \"{repository_id}\"\nworkspace_name = \"{workspace_name}\"\n"),
    )
    .unwrap();
    std::os::unix::fs::symlink(PathBuf::from(socket), dot_jj.join("daemon.sock")).unwrap();
}

/// `jj status` shows jjfsd's pending changes: the command snapshots first.
#[test]
fn test_daemon_vfs_status_shows_pending_changes() {
    let test = VfsTest::new(&[("a.txt", "a\n")]);
    test.jjfsd.write("new.txt", b"new\n");
    test.jjfsd
        .change("a.txt", Kind::Deleted(v1alpha::changed_entry::Deleted {}));
    let output = test.jj(&["status"]).success();
    let stdout = output.stdout.into_raw();
    assert!(stdout.contains("A new.txt"), "{stdout}");
    assert!(stdout.contains("D a.txt"), "{stdout}");
    assert_eq!(test.jjfsd.snapshots(), 1);
    // The snapshot's checkout retired the entries the snapshot saw.
    let checkouts = test.jjfsd.checkouts();
    assert_eq!(checkouts.len(), 1, "{checkouts:?}");
    assert_eq!(checkouts[0].keep_entries_after_gen, Some(2));
    assert_eq!(checkouts[0].root_tree_id, test.jjfsd.daemon_root());
    assert_eq!(test.op_descriptions()[0], "snapshot working copy");

    // Nothing pending: no new snapshot commit.
    let ops = test.op_descriptions();
    test.jj(&["status"]).success();
    assert_eq!(test.op_descriptions(), ops);
}

/// An edit of the global excludes file between two commands reaches jjfsd as
/// a `Settings` before the second command's snapshot request, and a command
/// with no edit sends none.
#[test]
fn test_daemon_vfs_global_excludes_edit_is_sent_before_the_snapshot() {
    let test = VfsTest::new(&[("a.txt", "a\n")]);
    let global = test.env.home_dir().join(".config/git/ignore");
    std::fs::create_dir_all(global.parent().unwrap()).unwrap();
    std::fs::write(&global, b"*.o\n").unwrap();
    test.jj(&["status"]).success();
    test.jj(&["status"]).success();
    let settled = test.jjfsd.resends().len();
    // The fake jjfsd fails the test on any Settings that repeats the last or
    // is not followed by a snapshot request. The first command may have sent
    // settings (its environment came after the attach's); the second sent
    // none.
    let resends = test.jjfsd.resends();
    assert_eq!(resends.last(), Some(&None), "{resends:?}");
    assert_eq!(
        resends.iter().filter(|r| r.is_none()).count(),
        2,
        "{resends:?}"
    );

    std::fs::write(&global, b"*.o\n.idea/\n").unwrap();
    test.jj(&["status"]).success();
    let resends = test.jjfsd.resends();
    assert_eq!(resends.len(), settled + 2, "{resends:?}");
    let sent = resends[resends.len() - 2].as_ref().expect("Settings first");
    assert!(
        sent.excludes
            .iter()
            .any(|file| file.content == b"*.o\n.idea/\n"),
        "{sent:?}"
    );
    assert_eq!(resends.last(), Some(&None), "then the snapshot request");
}

/// The repository's own git config of the backing repository.
fn backing_git_config(test: &VfsTest) -> PathBuf {
    test.env
        .env_root()
        .join("backing/.jj/repo/store/git/config")
}

/// Changing `core.excludesFile` in the repository's own config between two
/// commands reaches jjfsd as a `Settings` with the new file's bytes before the
/// second command's snapshot request: the daemon reads the configuration
/// again, not the copy its backend loaded.
#[test]
fn test_daemon_vfs_core_excludes_file_change_is_sent_before_the_snapshot() {
    let test = VfsTest::new(&[("a.txt", "a\n")]);
    let first = test.env.env_root().join("first-excludes");
    let second = test.env.env_root().join("second-excludes");
    std::fs::write(&first, b"first\n").unwrap();
    std::fs::write(&second, b"second\n").unwrap();
    let config = backing_git_config(&test);
    let original = std::fs::read(&config).unwrap();
    let set = |path: &Path| {
        let mut content = original.clone();
        content.extend(format!("[core]\n\texcludesFile = {}\n", path.display()).bytes());
        std::fs::write(&config, content).unwrap();
    };
    set(&first);
    test.jj(&["status"]).success();
    let before = test.jjfsd.resends().len();
    set(&second);
    test.jj(&["status"]).success();
    let resends = test.jjfsd.resends();
    assert_eq!(resends.len(), before + 2, "{resends:?}");
    let sent = resends[resends.len() - 2].as_ref().expect("Settings first");
    assert_eq!(sent.excludes[0].origin, second.display().to_string());
    assert_eq!(sent.excludes[0].content, b"second\n");
    assert_eq!(resends.last(), Some(&None), "then the snapshot request");
}

/// A repository config that no longer parses fails the command, as in stock
/// jj, and no snapshot request goes out with the old excludes.
#[test]
fn test_daemon_vfs_broken_git_config_fails_the_command_without_a_snapshot() {
    let test = VfsTest::new(&[("a.txt", "a\n")]);
    test.jj(&["status"]).success();
    let snapshots = test.jjfsd.snapshots();
    let config = backing_git_config(&test);
    let mut content = std::fs::read(&config).unwrap();
    content.extend(b"[broken\n");
    std::fs::write(&config, content).unwrap();
    let output = test.jj(&["status"]);
    assert!(!output.status.success(), "{output}");
    assert!(
        output
            .stderr
            .raw()
            .contains("Cannot open the git repository"),
        "{output}"
    );
    assert_eq!(test.jjfsd.snapshots(), snapshots, "no snapshot request");
}

/// `jj describe` describes a commit that includes the pending changes.
#[test]
fn test_daemon_vfs_describe_includes_pending_changes() {
    let test = VfsTest::new(&[("a.txt", "a\n")]);
    test.jjfsd.write("new.txt", b"new content\n");
    test.jj(&["describe", "-m", "work in the mount"]).success();
    let output = test.jj(&["file", "show", "-r", "@", "new.txt"]).success();
    assert_eq!(output.stdout.into_raw(), "new content\n");
    let output = test
        .jj(&["log", "--no-graph", "-r", "@", "-T", "description"])
        .success();
    assert_eq!(output.stdout.into_raw(), "work in the mount\n");
    let ops = test.op_descriptions();
    assert!(ops[0].starts_with("describe commit"), "{ops:?}");
    assert_eq!(ops[1], "snapshot working copy", "{ops:?}");
    // describe keeps @'s tree: no checkout beyond the snapshot's.
    let checkouts = test.jjfsd.checkouts();
    assert_eq!(checkouts.len(), 1, "{checkouts:?}");
    assert!(checkouts[0].keep_entries_after_gen.is_some());
}

/// `jj new` on another commit checks its tree out on jjfsd, strictly, before
/// the operation is published.
#[test]
fn test_daemon_vfs_new_checks_out() {
    let test = VfsTest::new(&[("a.txt", "a\n")]);
    test.jjfsd.write("new.txt", b"new\n");
    test.jj(&["new", "root()"]).success();
    let checkouts = test.jjfsd.checkouts();
    assert_eq!(checkouts.len(), 2, "{checkouts:?}");
    // The snapshot's checkout, then the command's.
    assert!(checkouts[0].keep_entries_after_gen.is_some());
    assert_eq!(checkouts[1].keep_entries_after_gen, None);
    assert_eq!(checkouts[1].root_tree_id, test.jjfsd.daemon_root());
    assert_eq!(test.jjfsd.root(), test.jjfsd.daemon_root());
    assert_ne!(checkouts[0].root_tree_id, checkouts[1].root_tree_id);
    let output = test.jj(&["status"]).success();
    assert!(
        output
            .stdout
            .raw()
            .contains("The working copy has no changes"),
        "{output}"
    );

    // `jj new` with the same tree needs no checkout.
    test.jj(&["new"]).success();
    assert_eq!(test.jjfsd.checkouts().len(), 2);
}

/// `jj commit` commits the pending changes and starts an empty `@` on top.
/// The new `@` has the same tree, so jjfsd needs no checkout beyond the
/// snapshot's.
#[test]
fn test_daemon_vfs_commit() {
    let test = VfsTest::new(&[("a.txt", "a\n")]);
    test.jjfsd.write("new.txt", b"new\n");
    test.jj(&["commit", "-m", "work in the mount"]).success();
    let output = test
        .jj(&["log", "--no-graph", "-r", "@-", "-T", "description"])
        .success();
    assert_eq!(output.stdout.into_raw(), "work in the mount\n");
    let output = test.jj(&["file", "show", "-r", "@-", "new.txt"]).success();
    assert_eq!(output.stdout.into_raw(), "new\n");
    let output = test.jj(&["status"]).success();
    assert!(
        output
            .stdout
            .raw()
            .contains("The working copy has no changes"),
        "{output}"
    );
    let ops = test.op_descriptions();
    assert!(ops[0].starts_with("commit "), "{ops:?}");
    assert_eq!(ops[1], "snapshot working copy", "{ops:?}");
    let checkouts = test.jjfsd.checkouts();
    assert_eq!(checkouts.len(), 1, "{checkouts:?}");
    assert!(checkouts[0].keep_entries_after_gen.is_some());
    assert_eq!(test.jjfsd.root(), test.jjfsd.daemon_root());

    // A write after the commit lands in the new `@`.
    test.jjfsd.write("later.txt", b"later\n");
    test.jj(&["commit", "-m", "more"]).success();
    let output = test
        .jj(&["log", "--no-graph", "-r", "@-", "-T", "description"])
        .success();
    assert_eq!(output.stdout.into_raw(), "more\n");
    let output = test
        .jj(&["file", "show", "-r", "@-", "later.txt"])
        .success();
    assert_eq!(output.stdout.into_raw(), "later\n");
    assert_eq!(test.jjfsd.root(), test.jjfsd.daemon_root());
}

/// A write made while `jj commit` runs (say, while its editor is open)
/// isn't in the commit: jjfsd keeps it, as the new `@` needs no checkout,
/// and the next snapshot puts it in the new `@`.
#[test]
fn test_daemon_vfs_commit_with_a_write_during_the_command() {
    let test = VfsTest::new(&[("a.txt", "a\n")]);
    test.jjfsd.write("new.txt", b"new\n");
    test.jjfsd.state.lock().unwrap().during_command = Some(v1alpha::ChangedEntry {
        repo_path: "a.txt".to_owned(),
        kind: Some(Kind::Deleted(v1alpha::changed_entry::Deleted {})),
    });
    test.jj(&["commit", "-m", "committed"]).success();
    let checkouts = test.jjfsd.checkouts();
    assert_eq!(checkouts.len(), 1, "{checkouts:?}");
    let output = test
        .jj(&["log", "--no-graph", "-r", "@-", "-T", "description"])
        .success();
    assert_eq!(output.stdout.into_raw(), "committed\n");
    // a.txt is still in the commit, and its deletion is in the new @.
    let output = test.jj(&["file", "show", "-r", "@-", "a.txt"]).success();
    assert_eq!(output.stdout.into_raw(), "a\n");
    let output = test.jj(&["status"]).success();
    let stdout = output.stdout.into_raw();
    assert!(stdout.contains("D a.txt"), "{stdout}");
    assert!(!stdout.contains("new.txt"), "{stdout}");
}

/// Files changed during the command: jjfsd refuses the strict checkout.
/// jj-daemon snapshots the change, which publishes a snapshot of its own,
/// and as the command's `@` doesn't have it, the command fails with a hint
/// and its operation is not published.
#[test]
fn test_daemon_vfs_files_changed_during_the_command() {
    let test = VfsTest::new(&[("a.txt", "a\n")]);
    let ops = test.op_descriptions();
    test.jjfsd.state.lock().unwrap().during_command = Some(v1alpha::ChangedEntry {
        repo_path: "a.txt".to_owned(),
        kind: Some(Kind::Deleted(v1alpha::changed_entry::Deleted {})),
    });
    let output = test.jj(&["new", "root()"]);
    assert_eq!(output.status.code(), Some(1), "{output}");
    assert!(
        output
            .stderr
            .raw()
            .contains("files changed during the command; retry"),
        "{output}"
    );
    assert!(output.stderr.raw().contains("Hint: "), "{output}");
    assert!(output.stderr.raw().contains("pause it"), "{output}");
    // Only the snapshot of the change was published: `jj new` was refused.
    let mut expected = vec!["snapshot working copy".to_owned()];
    expected.extend(ops);
    assert_eq!(test.op_descriptions(), expected);
    let checkouts = test.jjfsd.checkouts();
    assert_eq!(checkouts.len(), 2, "{checkouts:?}");
    assert_eq!(checkouts[0].keep_entries_after_gen, None);
    assert!(checkouts[1].keep_entries_after_gen.is_some());

    let output = test.jj(&["status"]).success();
    assert!(output.stdout.raw().contains("D a.txt"), "{output}");
}

/// Files changed during a command whose snapshot recorded other writes:
/// the snapshot is published before the strict checkout is refused, so the
/// hint must not say that none of the mount's changes were recorded.
#[test]
fn test_daemon_vfs_files_changed_during_the_command_after_a_recorded_write() {
    let test = VfsTest::new(&[("a.txt", "a\n"), ("b.txt", "b\n")]);
    // Written before the command: its snapshot records it.
    test.jjfsd.write("a.txt", b"edited\n");
    // Written during the command: jjfsd refuses the strict checkout.
    test.jjfsd.state.lock().unwrap().during_command = Some(v1alpha::ChangedEntry {
        repo_path: "b.txt".to_owned(),
        kind: Some(Kind::Deleted(v1alpha::changed_entry::Deleted {})),
    });
    let output = test.jj(&["new", "root()"]);
    assert_eq!(output.status.code(), Some(1), "{output}");
    let recorded = test
        .jj(&["file", "show", "--ignore-working-copy", "-r", "@", "a.txt"])
        .success();
    assert_eq!(
        recorded.stdout.into_raw(),
        "edited\n",
        "the snapshot recorded a.txt"
    );
    assert!(
        !output
            .stderr
            .raw()
            .contains("recorded none of the mount's changes"),
        "{output}"
    );
}

/// Another machine for `test`: a jj-daemon, a backing workspace and a
/// scripted jjfsd of its own, serving the same workspace (`repo-1/default`)
/// of the same repository on its own mount, `mount-<name>`. As with
/// jj-server, the machines share only the repository: each learns of the
/// other's operations from its operation log.
struct OtherMachine {
    jjfsd: ScriptedJjfsd,
    mount: PathBuf,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<JoinHandle<()>>,
    _socket_dir: tempfile::TempDir,
}

impl OtherMachine {
    fn new(test: &VfsTest, name: &str) -> Self {
        Self::with_head_poll(test, name, None)
    }

    /// [`Self::new`], with this machine's jj-daemon polling the operation
    /// heads every `head_poll`.
    fn with_head_poll(test: &VfsTest, name: &str, head_poll: Option<Duration>) -> Self {
        let root = test.env.env_root();
        // A second backing workspace of the repository with the same
        // workspace name: `.jj/repo` points to the repository, and the
        // working copy starts as a copy of the first one's.
        let backing = root.join(format!("backing-{name}"));
        let working_copy = backing.join(".jj").join("working_copy");
        std::fs::create_dir_all(&working_copy).unwrap();
        std::fs::write(
            backing.join(".jj").join("repo"),
            root.join("backing")
                .join(".jj")
                .join("repo")
                .to_str()
                .unwrap(),
        )
        .unwrap();
        for file in std::fs::read_dir(root.join("backing/.jj/working_copy")).unwrap() {
            let file = file.unwrap();
            if file.file_type().unwrap().is_file() {
                std::fs::copy(file.path(), working_copy.join(file.file_name())).unwrap();
            }
        }
        let socket_dir = tempfile::Builder::new()
            .prefix("jjd-")
            .tempdir_in("/tmp")
            .unwrap();
        let socket = socket_dir.path().join("run").join("daemon.sock");
        let registry = root.join(format!("workspaces-{name}.toml"));
        let mount = root.join(format!("mount-{name}"));
        jj_daemon::workspace_add::run_vfs(
            &WorkspaceAddVfsArgs {
                repository_id: "repo-1".to_owned(),
                workspace_name: "default".to_owned(),
                mount: mount.clone(),
                backing: Some(backing),
                server: None,
            },
            &registry,
        )
        .unwrap();
        write_marker(&mount, &socket);
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let ledger = root.join(format!("transactions-{name}"));
        let thread = {
            let socket = socket.clone();
            std::thread::spawn(move || {
                tokio::runtime::Builder::new_multi_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(jj_daemon::serve_with_head_poll(
                        socket,
                        registry,
                        Some(ledger),
                        head_poll.map_or(jj_daemon::HeadPoll::Off, jj_daemon::HeadPoll::Every),
                        async {
                            stopped.await.ok();
                        },
                    ))
                    .unwrap();
            })
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        while !socket.exists() {
            assert!(Instant::now() < deadline, "jj-daemon didn't start");
            std::thread::sleep(Duration::from_millis(10));
        }
        let jjfsd = ScriptedJjfsd::start(
            &socket,
            v1alpha::WorkspaceRef {
                repository_id: "repo-1".to_owned(),
                workspace_name: "default".to_owned(),
            },
        );
        Self {
            jjfsd,
            mount,
            stop: Some(stop),
            thread: Some(thread),
            _socket_dir: socket_dir,
        }
    }

    /// Runs jj in this machine's mount.
    fn jj(&self, test: &VfsTest, args: &[&str]) -> crate::common::CommandOutput {
        test.env.work_dir(&self.mount).run_jj(args)
    }
}

impl Drop for OtherMachine {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            stop.send(()).ok();
        }
        if let Some(thread) = self.thread.take() {
            thread.join().ok();
        }
    }
}

/// Two machines mount the same workspace. A file saved on one reaches the
/// other's mount with `jj workspace fetch`: a snapshot (no writes), then a
/// checkout that keeps later writes. Fetch writes no operation.
#[test]
fn test_daemon_vfs_fetch_picks_up_another_machines_change() {
    let test = VfsTest::new(&[("a.txt", "a\n")]);
    let other = OtherMachine::new(&test, "b");
    assert_eq!(other.jjfsd.root(), test.jjfsd.root());
    // A saves a file; its next command snapshots and publishes it.
    test.jjfsd.write("hello.txt", b"hello from A\n");
    test.jj(&["status"]).success();
    assert_ne!(other.jjfsd.root(), test.jjfsd.root());
    let ops = test.op_descriptions();

    let output = other.jj(&test, &["workspace", "fetch"]).success();
    assert_fetch_report(
        &test,
        &other.mount,
        output.stderr.raw(),
        "and updated the files",
    );
    assert_eq!(output.stdout.raw(), "", "{output}");
    let checkouts = other.jjfsd.checkouts();
    assert_eq!(checkouts.len(), 1, "{checkouts:?}");
    assert_eq!(checkouts[0].keep_entries_after_gen, None);
    assert_eq!(checkouts[0].root_tree_id, test.jjfsd.root());
    assert_eq!(other.jjfsd.root(), test.jjfsd.root());
    assert_eq!(other.jjfsd.snapshots(), 1, "fetch snapshots first");
    assert_eq!(test.op_descriptions(), ops, "fetch writes no operation");

    // B's commands see the file, and B is up to date.
    let output = other
        .jj(&test, &["file", "show", "-r", "@", "hello.txt"])
        .success();
    assert_eq!(output.stdout.into_raw(), "hello from A\n");
    let output = other.jj(&test, &["workspace", "fetch"]).success();
    assert_eq!(output.stderr.raw(), "Nothing changed.\n", "{output}");
    assert_eq!(other.jjfsd.checkouts().len(), 1);

    // And the other way round: B's write reaches A.
    other.jjfsd.write("reply.txt", b"hello from B\n");
    other.jj(&test, &["status"]).success();
    test.jj(&["workspace", "fetch"]).success();
    assert_eq!(test.jjfsd.root(), other.jjfsd.root());
    let output = test.jj(&["file", "show", "-r", "@", "reply.txt"]).success();
    assert_eq!(output.stdout.into_raw(), "hello from B\n");
}

/// Checks what `jj workspace fetch` printed in `mount`: the new `@` and its
/// parent as `jj workspace update-stale` prints them, then the operation
/// and whether the files changed (`files`).
fn assert_fetch_report(test: &VfsTest, mount: &Path, stderr: &str, files: &str) {
    let lines: Vec<&str> = stderr.lines().collect();
    assert_eq!(lines.len(), 3, "{stderr}");
    let at = lines[0]
        .strip_prefix("Working copy  (@) now at: ")
        .unwrap_or_else(|| panic!("{stderr}"));
    assert_eq!(first_words(at), summary(test, mount, "@"), "{stderr}");
    let parent = lines[1]
        .strip_prefix("Parent commit (@-)      : ")
        .unwrap_or_else(|| panic!("{stderr}"));
    assert_eq!(first_words(parent), summary(test, mount, "@-"), "{stderr}");
    let operation = lines[2]
        .strip_prefix("Fetched operation ")
        .and_then(|rest| rest.strip_suffix(files))
        .unwrap_or_else(|| panic!("{stderr}"));
    assert!(
        operation.trim_end_matches([' ', ';']).len() == 12,
        "{stderr}"
    );
}

/// The change id and commit id of `revision` in `mount`, as the default
/// `templates.commit_summary` starts.
fn summary(test: &VfsTest, mount: &Path, revision: &str) -> String {
    test.env
        .work_dir(mount)
        .run_jj([
            "log",
            "--ignore-working-copy",
            "--no-graph",
            "-r",
            revision,
            "-T",
            r#"change_id.shortest(8) ++ " " ++ commit_id.shortest(8)"#,
        ])
        .success()
        .stdout
        .into_raw()
}

/// The first two words of `line`.
fn first_words(line: &str) -> String {
    line.split_whitespace()
        .take(2)
        .collect::<Vec<_>>()
        .join(" ")
}

/// When only the working-copy commit moved, not its files, fetch says so.
#[test]
fn test_daemon_vfs_fetch_without_file_changes() {
    let test = VfsTest::new(&[("a.txt", "a\n")]);
    let other = OtherMachine::new(&test, "b");
    test.jj(&["describe", "-m", "from A"]).success();

    let output = other.jj(&test, &["workspace", "fetch"]).success();
    assert_fetch_report(
        &test,
        &other.mount,
        output.stderr.raw(),
        "; no files changed",
    );
    assert!(output.stderr.raw().contains(" from A\n"), "{output}");
    assert!(other.jjfsd.checkouts().is_empty());
}

/// A template that doesn't parse doesn't fail a fetch that moved the
/// working copy: jj prints it with the default template instead, with a
/// warning.
#[test]
fn test_daemon_vfs_fetch_with_a_broken_template() {
    let test = VfsTest::new(&[("a.txt", "a\n")]);
    let other = OtherMachine::new(&test, "b");
    test.jj(&["describe", "-m", "from A"]).success();
    test.env
        .add_config(r#"templates.commit_summary = "unknown_function()""#);

    let output = other.jj(&test, &["workspace", "fetch"]).success();
    let stderr = output.stderr.raw();
    let at = stderr
        .lines()
        .find_map(|line| line.strip_prefix("Working copy  (@) now at: "))
        .unwrap_or_else(|| panic!("{output}"));
    assert_eq!(
        first_words(at),
        summary(&test, &other.mount, "@"),
        "{output}"
    );
    assert!(at.ends_with(" from A"), "{output}");
    assert!(
        stderr.contains("Warning: Couldn't render the working copy:"),
        "{output}"
    );
    assert!(stderr.contains("; no files changed\n"), "{output}");
}

/// Nothing new: fetch says so, and asks jjfsd for nothing.
#[test]
fn test_daemon_vfs_fetch_up_to_date() {
    let test = VfsTest::new(&[("a.txt", "a\n")]);
    let ops = test.op_descriptions();
    let output = test.jj(&["workspace", "fetch"]).success();
    assert_eq!(output.stderr.raw(), "Nothing changed.\n", "{output}");
    assert_eq!(output.stdout.raw(), "", "{output}");
    assert!(test.jjfsd.checkouts().is_empty());
    assert_eq!(test.jjfsd.snapshots(), 0);
    assert_eq!(test.op_descriptions(), ops);
}

/// Scenario 6 of the view model: B is behind and has writes no snapshot
/// has seen. `jj workspace fetch` doesn't refuse: the writes are merged
/// into the current `@`, which B's mount then serves.
#[test]
fn test_daemon_vfs_fetch_merges_unsnapshotted_writes() {
    let test = VfsTest::new(&[("a.txt", "a\n")]);
    let other = OtherMachine::new(&test, "b");
    test.jjfsd.write("hello.txt", b"hello from A\n");
    test.jj(&["status"]).success();
    other.jjfsd.write("mine.txt", b"not snapshotted\n");

    let output = other.jj(&test, &["workspace", "fetch"]).success();
    assert!(!output.stderr.raw().contains("Error"), "{output}");
    assert!(other.jjfsd.state.lock().unwrap().pending.is_empty());
    for (path, content) in [
        ("hello.txt", "hello from A\n"),
        ("mine.txt", "not snapshotted\n"),
    ] {
        let output = other
            .jj(&test, &["file", "show", "-r", "@", path])
            .success();
        assert_eq!(output.stdout.into_raw(), content);
    }
    assert_eq!(other.jjfsd.root(), other.jjfsd.daemon_root());
    // A follows at its next command.
    test.jj(&["status"]).success();
    assert_eq!(test.jjfsd.root(), other.jjfsd.root());
}

/// `jj workspace fetch` takes no arguments, and makes no sense without the
/// working copy or at another operation.
#[test]
fn test_daemon_vfs_fetch_arguments() {
    let test = VfsTest::new(&[("a.txt", "a\n")]);
    for args in [
        &["workspace", "fetch", "extra"][..],
        &["workspace", "fetch", "--ignore-working-copy"],
        &["--at-op", "@-", "workspace", "fetch"],
        &["workspace", "fetch", "--no-integrate-operation"],
        &["workspace", "fetch", "--config", "ui.color=never"],
        &["workspace", "fetch", "--ignore-immutable"],
    ] {
        let output = test.jj(args);
        assert_eq!(output.status.code(), Some(1), "{args:?}: {output}");
        assert!(
            output.stderr.raw().contains("jj workspace fetch"),
            "{args:?}: {output}"
        );
    }
    assert!(test.jjfsd.checkouts().is_empty());
}

/// `jj workspace fetch --help` prints the command's help; `--quiet` hides
/// the status line.
#[test]
fn test_daemon_vfs_fetch_help_and_quiet() {
    let test = VfsTest::new(&[("a.txt", "a\n")]);
    for flag in ["--help", "-h"] {
        let output = test.jj(&["workspace", "fetch", flag]).success();
        let stdout = output.stdout.raw();
        assert!(stdout.contains("Usage: jj workspace fetch"), "{output}");
        assert!(stdout.contains("latest head"), "{output}");
    }
    let output = test.jj(&["workspace", "fetch", "--quiet"]).success();
    assert_eq!(output.stderr.raw(), "", "{output}");
    assert!(test.jjfsd.checkouts().is_empty());
}

/// The commit id of `@` as seen from `mount`, without a snapshot.
fn wc_commit_id(test: &VfsTest, mount: &Path) -> String {
    test.env
        .work_dir(mount)
        .run_jj([
            "log",
            "--ignore-working-copy",
            "--no-graph",
            "-r",
            "@",
            "-T",
            "commit_id",
        ])
        .success()
        .stdout
        .into_raw()
}

/// Two mounts of one workspace. A saves a file and publishes it; B, with no
/// writes of its own, runs `jj describe`: B's mount first follows A's
/// change, then the description applies. Both mounts end at the same `@`,
/// and later commands on either work.
#[test]
fn test_daemon_vfs_second_mount_follows_before_a_command() {
    let test = VfsTest::new(&[("a.txt", "a\n")]);
    let other = OtherMachine::new(&test, "b");
    test.jjfsd.write("hello.txt", b"hello from A\n");
    test.jj(&["status"]).success();
    let a_root = test.jjfsd.root();

    let output = other.jj(&test, &["describe", "-m", "x"]).success();
    assert!(!output.stderr.raw().contains("Error"), "{output}");
    // B's mount followed A's change (a strict checkout) before the
    // describe, which keeps the tree.
    let checkouts = other.jjfsd.checkouts();
    assert_eq!(checkouts.len(), 1, "{checkouts:?}");
    assert_eq!(checkouts[0].root_tree_id, a_root);
    assert_eq!(checkouts[0].keep_entries_after_gen, None);
    assert_eq!(other.jjfsd.root(), a_root);
    let output = other
        .jj(&test, &["file", "show", "-r", "@", "hello.txt"])
        .success();
    assert_eq!(output.stdout.into_raw(), "hello from A\n");
    let output = other
        .jj(
            &test,
            &["log", "--no-graph", "-r", "@", "-T", "description"],
        )
        .success();
    assert_eq!(output.stdout.into_raw(), "x\n");

    // B's next commands work, and record B's writes.
    let output = other.jj(&test, &["status"]).success();
    assert!(!output.stderr.raw().contains("Error"), "{output}");
    other.jjfsd.write("reply.txt", b"hello from B\n");
    other.jj(&test, &["status"]).success();

    // A follows B in turn, and both are at the same `@`.
    let output = test.jj(&["status"]).success();
    assert!(output.stdout.raw().contains("A reply.txt"), "{output}");
    assert_eq!(test.jjfsd.root(), other.jjfsd.root());
    assert_eq!(
        wc_commit_id(&test, &test.env.env_root().join("mount")),
        wc_commit_id(&test, &other.mount)
    );
}

/// A write in B's mount made between the follow's snapshot and its
/// checkout survives: the follow's checkout is strict, so jjfsd refuses it
/// and keeps serving the tree the write was made on, with the write. B's
/// next command records it on that tree and merges it into the moved `@`.
#[test]
fn test_daemon_vfs_write_during_the_follow_survives() {
    let test = VfsTest::new(&[("a.txt", "a\n")]);
    let other = OtherMachine::new(&test, "b");
    test.jjfsd.write("hello.txt", b"hello from A\n");
    test.jj(&["status"]).success();
    let b_root = other.jjfsd.root();
    other.jjfsd.state.lock().unwrap().during_command = Some(v1alpha::ChangedEntry {
        repo_path: "a.txt".to_owned(),
        kind: Some(Kind::Deleted(v1alpha::changed_entry::Deleted {})),
    });
    other
        .jj(&test, &["log", "--no-graph", "-r", "@", "-T", "commit_id"])
        .success();
    let checkouts = other.jjfsd.checkouts();
    assert_eq!(checkouts.len(), 1, "{checkouts:?}");
    assert_eq!(checkouts[0].keep_entries_after_gen, None, "a strict follow");
    assert_eq!(other.jjfsd.root(), b_root, "jjfsd refused the follow");

    let output = other.jj(&test, &["status"]).success();
    assert!(output.stdout.raw().contains("D a.txt"), "{output}");
    assert!(output.stdout.raw().contains("A hello.txt"), "{output}");
    assert_eq!(other.jjfsd.root(), test.jjfsd.daemon_root());
}

/// A file that B's mount saves during a follow must not silently replace
/// another machine's change to that file.
///
/// A changes a.txt and publishes. B's next command follows: it snapshots B's
/// mount (nothing new), then checks out A's `@` on B's jjfsd. B's editor saves
/// its own a.txt between those 2 calls, written on the old content. A strict
/// checkout would be refused (jjfsd holds a write the snapshot didn't see),
/// as fetch's is; with `keep_entries_after_gen`, jjfsd keeps B's file on top
/// of A's tree, and B's next snapshot records it as a plain edit of A's
/// content, so A's change is gone from `@` with no conflict. Stock jj keeps
/// both sides (divergent commits after `jj workspace update-stale`).
///
/// Passes once the follow is strict: B's later command then fails as stale
/// (the write stays in B's mount), or from the 3-way merge on, `@` holds a
/// conflict at a.txt. Either way A's content is still there.
#[test]
fn test_daemon_vfs_write_during_the_follow_keeps_the_other_side() {
    let test = VfsTest::new(&[("a.txt", "a\n")]);
    let other = OtherMachine::new(&test, "b");

    // Machine A changes a.txt; its command snapshots and publishes it.
    test.jjfsd.write("a.txt", b"from A\n");
    test.jj(&["status"]).success();

    // B's editor saves a.txt, written on the old content "a\n". Move that
    // write from `pending` to `during_command`: the scripted jjfsd then
    // reports it only after it answered the next snapshot, with a newer
    // generation. So the follow's snapshot sees nothing, and the write lands
    // between that snapshot and the follow's checkout.
    other.jjfsd.write("a.txt", b"from B\n");
    {
        let mut state = other.jjfsd.state.lock().unwrap();
        let (_, entry) = state.pending.pop().unwrap();
        state.during_command = Some(entry);
    }

    // B's next command follows A's `@`: snapshot, then checkout.
    other
        .jj(&test, &["log", "--no-graph", "-r", "@", "-T", "commit_id"])
        .success();
    // B's following command snapshots B's write. With the follow refused,
    // this may fail as stale; only the result in `@` matters here.
    other.jj(&test, &["status"]);

    // A's change to a.txt must still be in `@` (alone, or in a conflict).
    let output = other
        .jj(
            &test,
            &["file", "show", "--ignore-working-copy", "-r", "@", "a.txt"],
        )
        .success();
    let content = output.stdout.into_raw();
    assert!(
        content.contains("from A"),
        "A's change to a.txt was silently replaced by B's write: {content:?}"
    );
}

/// The visible commits of `@`'s change, as seen from `mount`.
fn commits_of_at_change(test: &VfsTest, mount: &Path) -> Vec<String> {
    let change_id = test
        .env
        .work_dir(mount)
        .run_jj([
            "log",
            "--ignore-working-copy",
            "--no-graph",
            "-r",
            "@",
            "-T",
            "change_id",
        ])
        .success()
        .stdout
        .into_raw();
    test.env
        .work_dir(mount)
        .run_jj([
            "log",
            "--ignore-working-copy",
            "--no-graph",
            "-r",
            &format!("change_id({change_id})"),
            "-T",
            r#"commit_id ++ "\n""#,
        ])
        .success()
        .stdout
        .into_raw()
        .lines()
        .map(str::to_owned)
        .collect()
}

/// Scenario 2 of the view model: A saves a file; B writes another one
/// before it learns of A's change. B's next command merges B's write into
/// A's new `@`: both files are in `@`, in one linear history with no
/// divergent change, B's write is never refused, and both mounts end at the
/// same `@`.
#[test]
fn test_daemon_vfs_writes_on_a_moved_at_are_merged() {
    let test = VfsTest::new(&[("a.txt", "a\n")]);
    let other = OtherMachine::new(&test, "b");
    test.jjfsd.write("hello.txt", b"hello from A\n");
    test.jj(&["status"]).success();
    other.jjfsd.write("mine.txt", b"mine\n");
    let ops = test.op_descriptions();

    let output = other.jj(&test, &["status"]).success();
    let stdout = output.stdout.raw();
    assert!(stdout.contains("A hello.txt"), "{output}");
    assert!(stdout.contains("A mine.txt"), "{output}");
    assert!(!output.stderr.raw().contains("Error"), "{output}");
    assert!(other.jjfsd.state.lock().unwrap().pending.is_empty());
    assert_eq!(other.jjfsd.root(), other.jjfsd.daemon_root());
    // One snapshot operation on top of A's: no merge, no divergence.
    let new_ops = test.op_descriptions();
    assert_eq!(new_ops.len(), ops.len() + 1, "{new_ops:?}");
    assert_eq!(new_ops[0], "snapshot working copy");
    assert_eq!(
        commits_of_at_change(&test, &other.mount).len(),
        1,
        "not divergent"
    );

    // A follows, and both mounts show both files.
    test.jj(&["status"]).success();
    assert_eq!(test.jjfsd.root(), other.jjfsd.root());
    assert_eq!(
        wc_commit_id(&test, &test.env.env_root().join("mount")),
        wc_commit_id(&test, &other.mount)
    );
}

/// Scenario 3: A and B both edit `f` before either snapshot reaches the
/// other. `f` becomes a jj conflict in `@` holding both versions, both
/// mounts serve it, and saving a resolution resolves it.
#[test]
fn test_daemon_vfs_same_file_edited_on_two_mounts_conflicts() {
    let test = VfsTest::new(&[("f", "base\n")]);
    let other = OtherMachine::new(&test, "b");
    test.jjfsd.write("f", b"from A\n");
    test.jj(&["status"]).success();
    other.jjfsd.write("f", b"from B\n");

    let output = other.jj(&test, &["status"]).success();
    assert!(output.stdout.raw().contains("conflict"), "{output}");
    let output = other.jj(&test, &["file", "show", "-r", "@", "f"]).success();
    let content = output.stdout.into_raw();
    assert!(content.contains("from A"), "{content}");
    assert!(content.contains("from B"), "{content}");
    assert!(content.contains("<<<<<<<"), "{content}");
    assert_eq!(other.jjfsd.root(), other.jjfsd.daemon_root());
    // A's mount serves the conflict too.
    test.jj(&["status"]).success();
    assert_eq!(test.jjfsd.root(), other.jjfsd.root());

    // Saving a resolution in A resolves it.
    test.jjfsd.write("f", b"resolved\n");
    let output = test.jj(&["status"]).success();
    assert!(!output.stdout.raw().contains("conflict"), "{output}");
    let output = other.jj(&test, &["file", "show", "-r", "@", "f"]).success();
    assert_eq!(output.stdout.into_raw(), "resolved\n");
    assert_eq!(test.jjfsd.root(), other.jjfsd.root());
}

/// While `@` has a conflict in a directory, a write in that directory changes
/// only the file that was written: the other files stay, in `@` and in both
/// mounts.
#[test]
fn test_daemon_vfs_write_next_to_a_conflict_keeps_the_other_files() {
    let test = VfsTest::new(&[
        ("d/sub/f", "base\n"),
        ("d/sub/x", "x\n"),
        ("d/y", "y\n"),
        ("top", "top\n"),
    ]);
    let other = OtherMachine::new(&test, "b");
    test.jjfsd.write("d/sub/f", b"from A\n");
    test.jj(&["status"]).success();
    other.jjfsd.write("d/sub/f", b"from B\n");
    let output = other.jj(&test, &["status"]).success();
    assert!(output.stdout.raw().contains("conflict"), "{output}");

    let show = |path: &str| {
        let output = other.jj(&test, &["file", "show", "-r", "@", path]);
        output.success().stdout.into_raw()
    };

    // First another file in the directory, then a resolution.
    other.jjfsd.write("d/sub/x", b"edited\n");
    let output = other.jj(&test, &["status"]).success();
    assert!(output.stdout.raw().contains("conflict"), "{output}");
    let conflict = show("d/sub/f");
    assert!(conflict.contains("from A"), "{conflict}");
    assert!(conflict.contains("from B"), "{conflict}");
    other.jjfsd.write("d/sub/f", b"resolved\n");
    let output = other.jj(&test, &["status"]).success();
    assert!(!output.stdout.raw().contains("conflict"), "{output}");
    assert_eq!(show("d/sub/f"), "resolved\n");
    assert_eq!(show("d/sub/x"), "edited\n");
    assert_eq!(show("d/y"), "y\n");
    assert_eq!(show("top"), "top\n");
    test.jj(&["status"]).success();
    assert_eq!(test.jjfsd.root(), other.jjfsd.root());
}

/// B has a write when A changes `@`; B's next command (`jj describe`)
/// merges the write first, then applies, without an error.
#[test]
fn test_daemon_vfs_command_after_a_moved_at_with_writes() {
    let test = VfsTest::new(&[("a.txt", "a\n")]);
    let other = OtherMachine::new(&test, "b");
    test.jjfsd.write("hello.txt", b"hello from A\n");
    test.jj(&["status"]).success();
    other.jjfsd.write("mine.txt", b"mine\n");

    let output = other.jj(&test, &["describe", "-m", "x"]).success();
    assert!(!output.stderr.raw().contains("Error"), "{output}");
    let output = other
        .jj(
            &test,
            &["log", "--no-graph", "-r", "@", "-T", "description"],
        )
        .success();
    assert_eq!(output.stdout.into_raw(), "x\n");
    for (path, content) in [("hello.txt", "hello from A\n"), ("mine.txt", "mine\n")] {
        let output = other
            .jj(&test, &["file", "show", "-r", "@", path])
            .success();
        assert_eq!(output.stdout.into_raw(), content);
    }
    assert!(other.jjfsd.state.lock().unwrap().pending.is_empty());
    assert_eq!(other.jjfsd.root(), other.jjfsd.daemon_root());
}

/// Scenario 4: A leaves `@` (empty, so jj abandons it) while B has a
/// write on it. `@`'s change has no visible commit any more, so jj-daemon
/// records B's write as a rewrite of the old `@` concurrent with A's
/// operation, and jj merges the two. A's `jj new` stands: `@` stays A's
/// new commit, B's write survives in the old change (visible again), and
/// B's command gets a warning saying where it went.
#[test]
fn test_daemon_vfs_writes_on_an_abandoned_at_survive() {
    let test = VfsTest::new(&[("a.txt", "a\n")]);
    let other = OtherMachine::new(&test, "b");
    let old_change = test
        .jj(&["log", "--no-graph", "-r", "@", "-T", "change_id"])
        .success()
        .stdout
        .into_raw();
    test.jj(&["new", "@-"]).success();
    let new_at = test
        .jj(&["log", "--no-graph", "-r", "@", "-T", "change_id"])
        .success()
        .stdout
        .into_raw();
    let output = test
        .jj(&[
            "log",
            "--no-graph",
            "-r",
            "all()",
            "-T",
            r#"change_id ++ "\n""#,
        ])
        .success();
    assert!(
        !output.stdout.raw().contains(&old_change),
        "jj abandoned the old @: {output}"
    );
    other.jjfsd.write("mine.txt", b"mine\n");

    let output = other.jj(&test, &["status"]).success();
    assert!(
        output
            .stderr
            .raw()
            .contains("Warning: The mount's writes (mine.txt) went into commit"),
        "{output}"
    );
    let output = other
        .jj(&test, &["log", "--no-graph", "-r", "@", "-T", "change_id"])
        .success();
    assert_eq!(output.stdout.into_raw(), new_at, "A's jj new stands");
    let output = other
        .jj(&test, &["file", "show", "-r", &old_change, "mine.txt"])
        .success();
    assert_eq!(output.stdout.into_raw(), "mine\n");
    assert!(other.jjfsd.state.lock().unwrap().pending.is_empty());
    assert_eq!(other.jjfsd.root(), other.jjfsd.daemon_root());
    // A follows.
    test.jj(&["status"]).success();
    assert_eq!(test.jjfsd.root(), other.jjfsd.root());
}

/// A write on a tree jj-daemon doesn't know fails the command with an
/// error that says so; jjfsd keeps the write, and once the base is known
/// again, the next command records it.
#[test]
fn test_daemon_vfs_writes_on_an_unknown_base_are_kept() {
    let test = VfsTest::new(&[("a.txt", "a\n")]);
    let root = test.jjfsd.root();
    test.jjfsd.write("mine.txt", b"mine\n");
    test.jjfsd.state.lock().unwrap().root = vec![0xab; root.len()];

    let output = test.jj(&["status"]);
    assert!(!output.status.success(), "{output}");
    let stderr = output.stderr.raw();
    assert!(stderr.contains("unknown tree"), "{output}");
    assert!(stderr.contains("mine.txt"), "{output}");
    assert!(!stderr.to_lowercase().contains("restart"), "{output}");
    assert!(test.jjfsd.checkouts().is_empty());
    assert_eq!(test.jjfsd.state.lock().unwrap().pending.len(), 1);

    test.jjfsd.state.lock().unwrap().root = root;
    let output = test.jj(&["status"]).success();
    assert!(output.stdout.raw().contains("A mine.txt"), "{output}");
}

/// A single mount: a write is recorded as before, with exactly one
/// "snapshot working copy" operation.
#[test]
fn test_daemon_vfs_single_mount_snapshot_writes_one_operation() {
    let test = VfsTest::new(&[("a.txt", "a\n")]);
    let ops = test.op_descriptions();
    test.jjfsd.write("mine.txt", b"mine\n");
    test.jj(&["status"]).success();
    let new_ops = test.op_descriptions();
    assert_eq!(new_ops.len(), ops.len() + 1, "{new_ops:?}");
    assert_eq!(new_ops[0], "snapshot working copy");
    assert_eq!(new_ops[1..], ops[..]);
}

/// A runs `jj commit` while B has a write on the old `@`: B's write goes
/// into the new `@`, and the committed change stays as A committed it.
#[test]
fn test_daemon_vfs_writes_after_a_commit_elsewhere_go_into_the_new_at() {
    let test = VfsTest::new(&[("a.txt", "a\n")]);
    let other = OtherMachine::new(&test, "b");
    test.jjfsd.write("hello.txt", b"hello from A\n");
    test.jj(&["commit", "-m", "done"]).success();
    let done = test
        .jj(&["log", "--no-graph", "-r", "@-", "-T", "commit_id"])
        .success()
        .stdout
        .into_raw();
    other.jjfsd.write("mine.txt", b"mine\n");

    let output = other.jj(&test, &["status"]).success();
    assert!(output.stdout.raw().contains("A mine.txt"), "{output}");
    let output = other
        .jj(&test, &["log", "--no-graph", "-r", "@-", "-T", "commit_id"])
        .success();
    assert_eq!(output.stdout.into_raw(), done, "the commit is unchanged");
    let output = other.jj(&test, &["file", "show", "-r", "@-", "mine.txt"]);
    assert!(!output.status.success(), "{output}");
    assert_eq!(other.jjfsd.root(), other.jjfsd.daemon_root());
}

/// A moves `@` to an unrelated commit while B has a write on the old one:
/// as in stock jj, the write goes into the old change. B's command says
/// which commit got it, and B's mount serves the new `@`.
#[test]
fn test_daemon_vfs_writes_after_at_moved_away_say_where_they_went() {
    let test = VfsTest::new(&[("a.txt", "a\n")]);
    let other = OtherMachine::new(&test, "b");
    test.jjfsd.write("hello.txt", b"hello from A\n");
    test.jj(&["status"]).success();
    other.jj(&test, &["status"]).success();
    let old_change = test
        .jj(&["log", "--no-graph", "-r", "@", "-T", "change_id.short(12)"])
        .success()
        .stdout
        .into_raw();
    test.jj(&["new", "@-"]).success();
    other.jjfsd.write("mine.txt", b"mine\n");

    let output = other.jj(&test, &["status"]).success();
    let stderr = output.stderr.raw();
    assert!(stderr.contains(&old_change), "{output}");
    assert!(
        stderr.contains("The mount's writes (mine.txt) went into commit")
            && stderr.contains("which isn't @ any more"),
        "{output}"
    );
    assert!(!output.stdout.raw().contains("mine.txt"), "{output}");
    let output = other
        .jj(&test, &["file", "show", "-r", &old_change, "mine.txt"])
        .success();
    assert_eq!(output.stdout.into_raw(), "mine\n");
    assert_eq!(other.jjfsd.root(), other.jjfsd.daemon_root());
}

/// The warning that writes went elsewhere comes from the command's
/// snapshot. If the command then fails (here a revision that doesn't
/// exist), the warning isn't lost: the next command prints it.
#[test]
fn test_daemon_vfs_writes_that_went_elsewhere_warn_after_a_failed_command() {
    let test = VfsTest::new(&[("a.txt", "a\n")]);
    let other = OtherMachine::new(&test, "b");
    test.jjfsd.write("hello.txt", b"hello from A\n");
    test.jj(&["status"]).success();
    other.jj(&test, &["status"]).success();
    test.jj(&["new", "@-"]).success();
    other.jjfsd.write("mine.txt", b"mine\n");

    let output = other.jj(&test, &["log", "-r", "no_such_revision"]);
    assert!(!output.status.success(), "{output}");
    let output = other.jj(&test, &["status"]).success();
    assert!(
        output
            .stderr
            .raw()
            .contains("Warning: The mount's writes (mine.txt) went into commit"),
        "{output}"
    );
}

/// Writes that leave `@` (and the mount) are worth a warning, which
/// `--quiet` keeps, unlike status lines.
#[test]
fn test_daemon_vfs_writes_that_went_elsewhere_warn_also_with_quiet() {
    let test = VfsTest::new(&[("a.txt", "a\n")]);
    let other = OtherMachine::new(&test, "b");
    test.jjfsd.write("hello.txt", b"hello from A\n");
    test.jj(&["status"]).success();
    other.jj(&test, &["status"]).success();
    test.jj(&["new", "@-"]).success();
    other.jjfsd.write("mine.txt", b"mine\n");

    let output = other.jj(&test, &["status", "--quiet"]).success();
    assert!(
        output
            .stderr
            .raw()
            .contains("Warning: The mount's writes (mine.txt) went into commit"),
        "{output}"
    );
}

/// How often the head-watching tests poll the operation heads.
const TEST_HEAD_POLL: Duration = Duration::from_millis(100);

/// Waits until `done`, for at most 10 s.
fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting until {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// A saves a file; B, idle, shows A's change within seconds without any
/// command: B's jj-daemon sees the new operation head, snapshots (no
/// writes) and checks `@`'s tree out. Then B stays quiet: no snapshot loop,
/// and neither B's own command nor its operation wakes it again.
#[test]
fn test_daemon_vfs_idle_mount_follows_another_machine() {
    let test = VfsTest::new(&[("a.txt", "a\n")]);
    let other = OtherMachine::with_head_poll(&test, "b", Some(TEST_HEAD_POLL));
    test.jjfsd.write("hello.txt", b"hello from A\n");
    test.jj(&["status"]).success();
    let a_root = test.jjfsd.root();

    wait_until("B follows A", || other.jjfsd.root() == a_root);
    let checkouts = other.jjfsd.checkouts();
    assert_eq!(checkouts.len(), 1, "{checkouts:?}");
    assert_eq!(checkouts[0].keep_entries_after_gen, None, "a strict follow");
    let snapshots = other.jjfsd.snapshots();
    assert_eq!(snapshots, 1);
    // Idle: nothing more.
    std::thread::sleep(TEST_HEAD_POLL * 10);
    assert_eq!(other.jjfsd.snapshots(), snapshots);
    assert_eq!(other.jjfsd.checkouts().len(), 1);

    // B's own command writes an operation: it snapshots once, for the
    // command, and the watcher stays quiet.
    other.jjfsd.write("reply.txt", b"hello from B\n");
    other.jj(&test, &["describe", "-m", "from B"]).success();
    let snapshots = other.jjfsd.snapshots();
    let checkouts = other.jjfsd.checkouts().len();
    std::thread::sleep(TEST_HEAD_POLL * 10);
    assert_eq!(other.jjfsd.snapshots(), snapshots);
    assert_eq!(other.jjfsd.checkouts().len(), checkouts);
    let output = other
        .jj(&test, &["file", "show", "-r", "@", "hello.txt"])
        .success();
    assert_eq!(output.stdout.into_raw(), "hello from A\n");
}

/// B has writes no snapshot has seen when A's change arrives: B's watcher
/// snapshot merges them into A's new `@`, so `@` holds both files and B's
/// mount shows both, without a command on B.
#[test]
fn test_daemon_vfs_idle_mount_merges_its_writes_with_another_machines() {
    let test = VfsTest::new(&[("a.txt", "a\n")]);
    let other = OtherMachine::with_head_poll(&test, "b", Some(TEST_HEAD_POLL));
    other.jjfsd.write("reply.txt", b"hello from B\n");
    test.jjfsd.write("hello.txt", b"hello from A\n");
    test.jj(&["status"]).success();
    let a_root = test.jjfsd.root();

    wait_until("B snapshots its writes and follows", || {
        let root = other.jjfsd.root();
        root != a_root && other.jjfsd.state.lock().unwrap().pending.is_empty() && {
            other.jjfsd.daemon_root() == root
        }
    });
    // A's next command follows B's merge; both mounts show both files.
    let output = test.jj(&["status"]).success();
    assert!(output.stdout.raw().contains("A hello.txt"), "{output}");
    assert!(output.stdout.raw().contains("A reply.txt"), "{output}");
    assert_eq!(test.jjfsd.root(), other.jjfsd.root());
}

/// When B's jj-daemon stops, its watcher ends with it, and A's later
/// changes reach B's mount only when it attaches again.
#[test]
fn test_daemon_vfs_watcher_stops_with_jj_daemon() {
    let test = VfsTest::new(&[("a.txt", "a\n")]);
    let mut other = OtherMachine::with_head_poll(&test, "b", Some(TEST_HEAD_POLL));
    if let Some(stop) = other.stop.take() {
        stop.send(()).ok();
    }
    if let Some(thread) = other.thread.take() {
        thread.join().unwrap();
    }
    let snapshots = other.jjfsd.snapshots();
    test.jjfsd.write("hello.txt", b"hello from A\n");
    test.jj(&["status"]).success();
    std::thread::sleep(TEST_HEAD_POLL * 10);
    assert_eq!(other.jjfsd.snapshots(), snapshots);
    assert_ne!(other.jjfsd.root(), test.jjfsd.root());
}

/// Both mounts watch the operation heads. A saves a file, which jjfsd
/// reports: B shows it without a command. Then B saves another one: A shows
/// it. Both mounts end at the same tree, holding both files, and then stay
/// quiet.
#[test]
fn test_daemon_vfs_two_watching_mounts_follow_each_other() {
    let test = VfsTest::with_head_poll(&[("a.txt", "a\n")], Some(TEST_HEAD_POLL));
    let other = OtherMachine::with_head_poll(&test, "b", Some(TEST_HEAD_POLL));
    let settled = |jjfsd: &ScriptedJjfsd| jjfsd.state.lock().unwrap().pending.is_empty();

    let start = test.jjfsd.root();
    test.jjfsd.write("hello.txt", b"hello from A\n");
    test.jjfsd.dirty();
    wait_until("A snapshots its write", || {
        settled(&test.jjfsd) && test.jjfsd.root() != start
    });
    let a_root = test.jjfsd.root();
    wait_until("B follows A", || other.jjfsd.root() == a_root);

    other.jjfsd.write("reply.txt", b"hello from B\n");
    other.jjfsd.dirty();
    wait_until("B snapshots its write", || {
        settled(&other.jjfsd) && other.jjfsd.root() != a_root
    });
    let b_root = other.jjfsd.root();
    wait_until("A follows B", || test.jjfsd.root() == b_root);

    // Quiet from now on, on both sides.
    let counts = || {
        (
            test.jjfsd.snapshots(),
            test.jjfsd.checkouts().len(),
            other.jjfsd.snapshots(),
            other.jjfsd.checkouts().len(),
        )
    };
    let before = counts();
    std::thread::sleep(TEST_HEAD_POLL * 10);
    assert_eq!(counts(), before);
    for path in ["hello.txt", "reply.txt"] {
        let output = test.jj(&["file", "show", "-r", "@", path]).success();
        assert!(output.stdout.raw().starts_with("hello from"), "{output}");
    }
    assert_eq!(test.jjfsd.root(), other.jjfsd.root());
}

/// A mount whose `@` tracks `local.env`, an ignored file, next to the
/// `.gitignore` that ignores it, and `a.txt`, which nothing ignores. The
/// `.gitignore` is a write in the mount, recorded by the next command's
/// snapshot.
fn tracked_ignored_file() -> VfsTest {
    let test = VfsTest::new(&[("a.txt", "a\n"), ("local.env", "SECRET=1\n")]);
    test.jjfsd.write(".gitignore", b"*.env\n");
    test.jj(&["status"]).success();
    test
}

/// `jj file untrack` of an ignored tracked file: the command's checkout of
/// the tree without the file carries the path, which tells jjfsd to keep the
/// file on disk as an overlay entry; nothing is printed, as in stock jj.
#[test]
fn test_daemon_vfs_file_untrack_keeps_an_ignored_file() {
    let test = tracked_ignored_file();
    let before = test.jjfsd.checkouts().len();

    let output = test.jj(&["file", "untrack", "local.env"]);
    assert!(output.status.success(), "{output}");
    assert_eq!(output.stdout.raw(), "", "{output}");
    assert_eq!(output.stderr.raw(), "", "{output}");

    let checkouts = test.jjfsd.checkouts();
    assert_eq!(checkouts.len(), before + 1, "{checkouts:?}");
    let checkout = checkouts.last().unwrap();
    assert_eq!(checkout.keep_paths, ["local.env"], "{checkout:?}");
    assert_eq!(checkout.keep_entries_after_gen, None);
    assert_eq!(checkout.root_tree_id, test.jjfsd.daemon_root());
    assert_eq!(test.op_descriptions()[0], "untrack paths");
    // The tree of `@` no longer has the file (a deletion against the parent),
    // and the next snapshot reports nothing new.
    let output = test.jj(&["status"]).success();
    let stdout = output.stdout.into_raw();
    assert!(stdout.contains("D local.env"), "{stdout}");
    assert!(!stdout.contains("a.txt"), "{stdout}");
    let output = test.jj(&["file", "show", "a.txt"]).success();
    assert_eq!(output.stdout.raw(), "a\n");
    let output = test.jj(&["file", "show", "local.env"]);
    assert!(!output.status.success(), "{output}");
}

/// With `--ignore-working-copy` or `--at-op` no checkout with the keep list
/// is sent, yet the operation would be published without the path and the
/// next command's ordinary checkout would delete the file. Like stock jj,
/// refuse before anything changes.
fn assert_untrack_refused_with_flag(flag: &[&str], hint: &str) {
    let test = tracked_ignored_file();
    let checkouts = test.jjfsd.checkouts().len();
    let ops = test.op_descriptions();

    let mut args = flag.to_vec();
    args.extend(["file", "untrack", "local.env"]);
    let output = test.jj(&args);
    assert_eq!(output.status.code(), Some(1), "{output}");
    assert!(
        output
            .stderr
            .raw()
            .contains("This command must be able to update the working copy."),
        "{output}"
    );
    assert!(output.stderr.raw().contains(hint), "{output}");
    assert_eq!(test.jjfsd.checkouts().len(), checkouts);
    assert_eq!(test.op_descriptions(), ops);
    // The file is still tracked and still on disk after the next command.
    test.jj(&["file", "show", "local.env"]).success();
    test.jj(&["status"]).success();
    assert_eq!(test.jjfsd.checkouts().last().unwrap().keep_paths.len(), 0);
}

#[test]
fn test_daemon_vfs_file_untrack_refuses_ignore_working_copy() {
    assert_untrack_refused_with_flag(
        &["--ignore-working-copy"],
        "Don't use --ignore-working-copy.",
    );
}

#[test]
fn test_daemon_vfs_file_untrack_refuses_at_op() {
    assert_untrack_refused_with_flag(&["--at-op", "@-"], "Don't use --at-op.");
}

/// Only untrack marks a checkout: the snapshot's checkout and every other
/// command's carry no paths, so jjfsd deletes what they remove, as before.
#[test]
fn test_daemon_vfs_other_checkouts_keep_nothing() {
    let test = tracked_ignored_file();
    test.jjfsd.write("new.txt", b"new\n");
    test.jj(&["new", "root()"]).success();
    test.jj(&["new"]).success();
    test.jj(&["describe", "-m", "x"]).success();
    test.jj(&["edit", "@-"]).success();
    test.jj(&["commit", "-m", "y"]).success();
    let checkouts = test.jjfsd.checkouts();
    assert!(checkouts.len() >= 3, "{checkouts:?}");
    for checkout in &checkouts {
        assert!(checkout.keep_paths.is_empty(), "{checkout:?}");
    }
}

/// A path no rule ignores fails as in stock jj, before anything changes: no
/// operation, and no checkout.
#[test]
fn test_daemon_vfs_file_untrack_refuses_a_path_that_is_not_ignored() {
    let test = tracked_ignored_file();
    let checkouts = test.jjfsd.checkouts().len();
    let ops = test.op_descriptions();

    let output = test.jj(&["file", "untrack", "a.txt"]);
    assert_eq!(output.status.code(), Some(1), "{output}");
    insta::assert_snapshot!(output, @r"
    ------- stderr -------
    Error: 'a.txt' is not ignored.
    Hint: Files that are not ignored will be added back by the next command.
    Make sure they're ignored, then try again.
    [EOF]
    [exit status: 1]
    ");
    assert_eq!(test.jjfsd.checkouts().len(), checkouts);
    assert_eq!(test.op_descriptions(), ops);

    // One path that is, and one that is not: the same, and nothing goes.
    let output = test.jj(&["file", "untrack", "a.txt", "local.env"]);
    assert_eq!(output.status.code(), Some(1), "{output}");
    assert!(
        output
            .stderr
            .raw()
            .contains("Error: 'a.txt' is not ignored."),
        "{output}"
    );
    assert_eq!(test.jjfsd.checkouts().len(), checkouts);
    assert_eq!(test.op_descriptions(), ops);
    test.jj(&["file", "show", "local.env"]).success();
}

/// A file in a directory that a rule ignores, and a rule in a nested
/// `.gitignore`, count as ignored; a `.gitignore` inside an ignored directory
/// does not un-ignore anything.
#[test]
fn test_daemon_vfs_file_untrack_follows_the_nested_rules() {
    let test = VfsTest::new(&[
        ("target/out.o", "o\n"),
        ("sub/keep.txt", "k\n"),
        ("sub/x.log", "l\n"),
        ("sub/y.log", "l\n"),
    ]);
    test.jjfsd.write(".gitignore", b"target/\n");
    test.jjfsd.write("sub/.gitignore", b"*.log\n!y.log\n");
    test.jj(&["status"]).success();

    // `sub/y.log` is un-ignored by its negation, `sub/keep.txt` never was.
    let output = test.jj(&["file", "untrack", "sub/y.log"]);
    assert!(
        output.stderr.raw().contains("'sub/y.log' is not ignored."),
        "{output}"
    );
    let output = test.jj(&["file", "untrack", "sub/keep.txt", "sub/y.log"]);
    assert!(
        output
            .stderr
            .raw()
            .contains("'sub/keep.txt' and 1 other files are not ignored."),
        "{output}"
    );

    test.jj(&["file", "untrack", "target", "sub/x.log"])
        .success();
    let checkout = test.jjfsd.checkouts().pop().unwrap();
    let mut keep = checkout.keep_paths.clone();
    keep.sort();
    assert_eq!(keep, ["sub/x.log", "target/out.o"]);
}

/// Several paths, one of them with a space: stock jj parses each argument on
/// its own, a bare path with a space included. The paths are one fileset on
/// the wire, which must still parse.
#[test]
fn test_daemon_vfs_file_untrack_takes_several_paths_one_with_a_space() {
    let test = VfsTest::new(&[
        ("a.txt", "a\n"),
        ("local.env", "SECRET=1\n"),
        ("my file.env", "SECRET=2\n"),
    ]);
    test.jjfsd.write(".gitignore", b"*.env\n");
    test.jj(&["status"]).success();

    let output = test.jj(&["file", "untrack", "my file.env", "local.env"]);
    assert!(output.status.success(), "{output}");
    let checkout = test.jjfsd.checkouts().pop().unwrap();
    let mut keep = checkout.keep_paths.clone();
    keep.sort();
    assert_eq!(keep, ["local.env", "my file.env"], "{checkout:?}");
    let output = test.jj(&["status"]).success();
    let stdout = output.stdout.into_raw();
    assert!(stdout.contains("D my file.env"), "{stdout}");
    assert!(stdout.contains("D local.env"), "{stdout}");
}

/// A fileset that matches nothing tracked changes nothing, with the warning
/// stock jj prints.
#[test]
fn test_daemon_vfs_file_untrack_with_no_match_changes_nothing() {
    let test = tracked_ignored_file();
    let checkouts = test.jjfsd.checkouts().len();
    let ops = test.op_descriptions();
    let output = test.jj(&["file", "untrack", "nothing.env"]);
    assert!(output.status.success(), "{output}");
    assert!(
        output
            .stderr
            .raw()
            .contains("Warning: No matching entries for paths: nothing.env"),
        "{output}"
    );
    assert_eq!(test.jjfsd.checkouts().len(), checkouts);
    assert_eq!(test.op_descriptions(), ops);
}

/// A jjfsd that does not say it keeps files would ignore `keep_paths` and
/// delete the file: jj refuses the command before anything changes.
#[test]
fn test_daemon_vfs_file_untrack_refuses_a_jjfsd_that_cannot_keep() {
    let test = VfsTest::without_keep(&[("a.txt", "a\n"), ("local.env", "SECRET=1\n")]);
    test.jjfsd.write(".gitignore", b"*.env\n");
    test.jj(&["status"]).success();
    let checkouts = test.jjfsd.checkouts().len();
    let ops = test.op_descriptions();

    let output = test.jj(&["file", "untrack", "local.env"]);
    assert_eq!(output.status.code(), Some(1), "{output}");
    assert!(
        output.stderr.raw().contains("jjfsd is too old to keep"),
        "{output}"
    );
    assert!(output.stderr.raw().contains("Hint: "), "{output}");
    assert_eq!(test.jjfsd.checkouts().len(), checkouts);
    assert_eq!(test.op_descriptions(), ops);
    // The file is still tracked.
    test.jj(&["file", "show", "local.env"]).success();
    // Other commands are unaffected.
    test.jj(&["new", "root()"]).success();
}

/// A path in a conflict cannot be kept (jjfsd serves its materialized
/// text), so untrack refuses it before anything changes.
#[test]
fn test_daemon_vfs_file_untrack_refuses_a_conflicted_path() {
    let test = tracked_ignored_file();
    // Two sides of `local.env`, merged into a conflict.
    test.jj(&["new", "-m", "left", "@-"]).success();
    test.jjfsd.write("local.env", b"left\n");
    test.jj(&["status"]).success();
    let left = test
        .jj(&["log", "--no-graph", "-r", "@", "-T", "change_id.short(12)"])
        .success()
        .stdout
        .into_raw();
    test.jj(&["new", "-m", "right", "@-"]).success();
    test.jjfsd.write("local.env", b"right\n");
    test.jj(&["status"]).success();
    test.jj(&["new", &left, "@"]).success();
    test.jjfsd.write(".gitignore", b"*.env\n");
    test.jj(&["status"]).success();
    let output = test.jj(&["file", "show", "local.env"]).success();
    assert!(output.stdout.raw().contains("<<<<<<<"), "{output}");
    let checkouts = test.jjfsd.checkouts().len();
    let ops = test.op_descriptions();

    let output = test.jj(&["file", "untrack", "local.env"]);
    assert_eq!(output.status.code(), Some(1), "{output}");
    assert!(
        output.stderr.raw().contains("'local.env' is in a conflict"),
        "{output}"
    );
    assert_eq!(test.jjfsd.checkouts().len(), checkouts);
    assert_eq!(test.op_descriptions(), ops);
}
