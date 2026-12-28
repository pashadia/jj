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

//! jj-daemon with a repository in jj-server.
//!
//! These tests need two binaries from the jj-server repository (built with
//! `cargo build -p jj-server -p cli` there), named by environment variables:
//!
//! * `JJ_SERVER_BIN`: the server, `target/debug/jj-server`;
//! * `JJ_SERVER_CLI_BIN`: jj-server's own `jj`, with the `jj server` commands (`jj server init`),
//!   `target/debug/jj`.
//!
//! They are ignored by default. Run them with
//! `cargo test -p jj-cli --test runner test_daemon_server -- --ignored`.

use std::io::BufRead as _;
use std::io::BufReader;
use std::path::Path;
use std::path::PathBuf;
use std::process::Child;
use std::process::Command;
use std::process::Stdio;
use std::thread::JoinHandle;
use std::time::Duration;
use std::time::Instant;

use jj_daemon::workspace_add::WorkspaceAddArgs;

use crate::common::TestEnvironment;

/// A jj-server with in-memory storage, killed on drop.
struct Server {
    child: Child,
    url: String,
}

impl Server {
    fn start(binary: &Path) -> Self {
        let mut child = Command::new(binary)
            .args(["--store-type", "memory", "--port", "0"])
            .env("NO_COLOR", "1")
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let stdout = child.stdout.take().unwrap();
        let (address_sender, address) = std::sync::mpsc::channel();
        // Keeps reading, so that the server never blocks on a full pipe.
        std::thread::spawn(move || {
            let mut sender = Some(address_sender);
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                if let Some((_, rest)) = line.split_once("listening on ")
                    && let Some(sender) = sender.take()
                {
                    let address = rest.split_whitespace().next().unwrap_or_default();
                    sender.send(address.to_owned()).ok();
                }
            }
        });
        let address = address
            .recv_timeout(Duration::from_secs(30))
            .expect("jj-server didn't print its address");
        Self {
            child,
            url: format!("http://{address}"),
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.child.kill().ok();
        self.child.wait().ok();
    }
}

/// A jj-daemon serving from a thread of the test process, with its own
/// socket, registry and transaction ledger: as another machine's would be.
struct Daemon {
    socket: PathBuf,
    registry: PathBuf,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl Daemon {
    fn start(socket: &Path, state: &Path) -> Self {
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let registry = state.join("workspaces.toml");
        let (socket_path, registry_path) = (socket.to_owned(), registry.clone());
        let ledger_dir = Some(state.join("transactions"));
        let thread = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime
                .block_on(jj_daemon::serve(
                    socket_path,
                    registry_path,
                    ledger_dir,
                    async {
                        stopped.await.ok();
                    },
                ))
                .unwrap();
        });
        let deadline = Instant::now() + Duration::from_secs(10);
        while !socket.exists() {
            assert!(Instant::now() < deadline, "jj-daemon didn't start");
            std::thread::sleep(Duration::from_millis(10));
        }
        Self {
            socket: socket.to_owned(),
            registry,
            stop: Some(stop),
            thread: Some(thread),
        }
    }

    /// Serves the backing workspace `backing` as the client workspace
    /// `client`, as workspace `workspace_name` of repository `repo_id`.
    fn add(&self, client: &Path, backing: &Path, repo_id: &str, workspace_name: &str) {
        jj_daemon::workspace_add::run(
            &WorkspaceAddArgs {
                destination: client.to_owned(),
                backing: backing.to_owned(),
                repository_id: Some(repo_id.to_owned()),
                workspace_name: Some(workspace_name.to_owned()),
                socket: Some(self.socket.clone()),
            },
            &self.registry,
        )
        .unwrap();
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            stop.send(()).ok();
        }
        if let Some(thread) = self.thread.take() {
            thread.join().unwrap();
        }
    }
}

/// Runs jj-server's `jj` (`JJ_SERVER_CLI_BIN`) in `dir`, with the test
/// environment's user and config, and returns its stdout. Panics if it
/// fails.
#[track_caller]
fn server_jj(binary: &Path, env: &TestEnvironment, dir: &Path, args: &[&str]) -> String {
    let output = server_jj_command(Command::new(binary), env, dir, args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{binary:?} {args:?} failed:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

/// `command` set up to run jj-server's `jj` with `args` in `dir`, as
/// [`server_jj`] runs it. `command` is the binary itself, or a program that
/// runs it, such as `unshare`.
fn server_jj_command(
    mut command: Command,
    env: &TestEnvironment,
    dir: &Path,
    args: &[&str],
) -> Command {
    command
        .args(args)
        .current_dir(dir)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        // jj-server-daemon would outlive the test.
        .env("JJ_SERVER_USE_DAEMON", "0")
        .env("HOME", env.home_dir())
        .env("JJ_CONFIG", env.config_path())
        .env("JJ_USER", "Test User")
        .env("JJ_EMAIL", "test.user@example.com")
        .env("NO_COLOR", "1");
    command
}

/// Copies the directory `from` to `to`, recursively.
fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), &target).unwrap();
        }
    }
}

/// The repository id a backing workspace made by `jj server init` names.
fn repo_id_of(backing: &Path) -> String {
    let config = std::fs::read_to_string(backing.join(".jj/repo/store/config.toml")).unwrap();
    config
        .lines()
        .find_map(|line| line.strip_prefix("repo_id = "))
        .expect("config.toml has a repo_id")
        .trim_matches('"')
        .to_owned()
}

/// A repository in a memory jj-server with the workspace `ws1`, made by
/// `jj server init` in `backing1`.
struct ServerRepo {
    env: TestEnvironment,
    server: Server,
    server_jj_bin: PathBuf,
    repo_id: String,
    // Short, so that the socket paths fit in a sockaddr_un.
    socket_dir: tempfile::TempDir,
}

impl ServerRepo {
    fn new() -> Self {
        let server_bin = PathBuf::from(std::env::var_os("JJ_SERVER_BIN").expect("JJ_SERVER_BIN"));
        let server_jj_bin = PathBuf::from(
            std::env::var_os("JJ_SERVER_CLI_BIN").expect("JJ_SERVER_CLI_BIN is not set"),
        );
        let env = TestEnvironment::default();
        let server = Server::start(&server_bin);
        server_jj(
            &server_jj_bin,
            &env,
            env.env_root(),
            &[
                "server",
                "init",
                "--server",
                &server.url,
                "--create",
                "--name",
                "demo",
                "--workspace-name",
                "ws1",
                "backing1",
            ],
        );
        let repo_id = repo_id_of(&env.env_root().join("backing1"));
        let socket_dir = tempfile::Builder::new()
            .prefix("jjd-")
            .tempdir_in("/tmp")
            .unwrap();
        Self {
            env,
            server,
            server_jj_bin,
            repo_id,
            socket_dir,
        }
    }

    fn root(&self) -> &Path {
        self.env.env_root()
    }

    /// Runs jj-server's jj in `dir` (relative to the test's root).
    #[track_caller]
    fn jj_server(&self, dir: &str, args: &[&str]) -> String {
        server_jj(&self.server_jj_bin, &self.env, &self.root().join(dir), args)
    }

    /// Clones the repository into `dir`, as the workspace `name`: another
    /// workspace of the repository. Cloning publishes an operation.
    fn clone_workspace(&self, dir: &str, name: &str) {
        self.jj_server(
            ".",
            &[
                "server",
                "clone",
                "--server",
                &self.server.url,
                &self.repo_id,
                dir,
                "--workspace-name",
                name,
            ],
        );
    }

    /// Starts a jj-daemon with the state directory `state<n>`.
    fn daemon(&self, n: u32) -> Daemon {
        Daemon::start(
            &self.socket_dir.path().join(n.to_string()).join("d.sock"),
            &self.root().join(format!("state{n}")),
        )
    }

    /// Serves `backing` as the client workspace `client`, as `ws1`.
    fn add(&self, daemon: &Daemon, client: &str, backing: &str) {
        daemon.add(
            &self.root().join(client),
            &self.root().join(backing),
            &self.repo_id,
            "ws1",
        );
    }

    /// `ws1`'s record on jj-server: the short ids of its commit and
    /// operation, as `jj server workspace list` prints them in `dir`.
    fn record(&self, dir: &str) -> (String, String) {
        let list = self.jj_server(
            dir,
            &["server", "workspace", "list", "--ignore-working-copy"],
        );
        let line = list
            .lines()
            .find(|line| line.starts_with("ws1 "))
            .unwrap_or_else(|| panic!("{list}"));
        let field = |name: &str| {
            line.split_whitespace()
                .find_map(|word| word.strip_prefix(name))
                .unwrap_or_else(|| panic!("{line}"))
                .to_owned()
        };
        (field("commit="), field("op="))
    }

    /// The operation log in `dir`, ids and descriptions, newest first.
    fn op_log(&self, dir: &str) -> String {
        self.jj_server(
            dir,
            &[
                "op",
                "log",
                "--ignore-working-copy",
                "--no-graph",
                "-T",
                r#"id ++ " " ++ description ++ "\n""#,
            ],
        )
    }

    /// The commit ids in `dir` whose description is `text`.
    fn described(&self, dir: &str, text: &str) -> Vec<String> {
        self.jj_server(
            dir,
            &[
                "log",
                "--ignore-working-copy",
                "--no-graph",
                "-r",
                &format!("description(exact:'{text}\n')"),
                "-T",
                r#"commit_id ++ "\n""#,
            ],
        )
        .lines()
        .map(str::to_owned)
        .collect()
    }

    /// The commit id of `ws1@` at the head, in `dir`.
    fn ws1_commit(&self, dir: &str) -> String {
        self.jj_server(
            dir,
            &[
                "log",
                "--ignore-working-copy",
                "--no-graph",
                "-r",
                "ws1@",
                "-T",
                r#"commit_id ++ "\n""#,
            ],
        )
        .trim()
        .to_owned()
    }

    /// Writes an operation that rewrites `ws1@` from a copy of `backing1`
    /// (`elsewhere`), leaves it unpublished, and points `ws1`'s record at it:
    /// what another machine has done after its claim and before its publish.
    /// Returns the operation's id.
    fn claim_elsewhere(&self) -> String {
        copy_dir(
            &self.root().join("backing1"),
            &self.root().join("elsewhere"),
        );
        let output = Command::new(&self.server_jj_bin)
            .args(["--no-integrate-operation", "describe", "-m", "elsewhere"])
            .current_dir(self.root().join("elsewhere"))
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("JJ_SERVER_USE_DAEMON", "0")
            .env("HOME", self.env.home_dir())
            .env("JJ_CONFIG", self.env.config_path())
            .env("JJ_USER", "Test User")
            .env("JJ_EMAIL", "test.user@example.com")
            .env("NO_COLOR", "1")
            .output()
            .unwrap();
        let stderr = String::from_utf8(output.stderr).unwrap();
        let short = stderr
            .trim_end()
            .rsplit(' ')
            .next()
            .unwrap_or_else(|| panic!("{stderr}"))
            .to_owned();
        let id = self
            .jj_server(
                "elsewhere",
                &[
                    "--ignore-working-copy",
                    "--at-op",
                    &short,
                    "op",
                    "log",
                    "-n1",
                    "--no-graph",
                    "-T",
                    r#"id ++ "\n""#,
                ],
            )
            .trim()
            .to_owned();
        let (url, repo_id) = (self.server.url.clone(), self.repo_id.clone());
        let operation_id = decode_hex(&id);
        jj_server_lib::util::run_async(move || async move {
            let mut client = jj_server_lib::util::connect_workspace_client(url).await?;
            let mut state = client
                .get_workspace(jj_server_common::workspace::GetWorkspaceRequest {
                    repo_id: repo_id.clone(),
                    workspace_name: "ws1".to_owned(),
                })
                .await?
                .into_inner()
                .workspace
                .expect("ws1 has a record");
            state.operation_id = operation_id;
            // Derived from the operation's view.
            state.commit_id = vec![];
            client
                .update_workspace(jj_server_common::workspace::UpdateWorkspaceRequest {
                    workspace: Some(state),
                    expected_operation_id: None,
                    request_id: vec![],
                })
                .await?;
            Ok(())
        })
        .unwrap();
        id
    }
}

fn decode_hex(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}

/// jj-daemon runs `jj log`, `jj new` and `jj describe -m` in a workspace in
/// jj-server. Their operations and commits are in jj-server, and a second
/// jj-daemon serving the same workspace sees them. The second one, whose
/// working copy is behind, then builds on them: being behind is not a
/// conflict, as its commands load the head from jj-server.
#[test]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see the module docs)"]
fn test_daemon_server_workspace() {
    let repo = ServerRepo::new();
    // `backing2` stands for another machine's copy of `ws1`: `jj server
    // clone` refuses an existing name.
    copy_dir(&repo.root().join("backing1"), &repo.root().join("backing2"));
    let daemon1 = repo.daemon(1);
    let daemon2 = repo.daemon(2);
    repo.add(&daemon1, "client1", "backing1");
    repo.add(&daemon2, "client2", "backing2");

    // jj log, jj new and jj describe -m through the first jj-daemon.
    let client1 = repo.env.work_dir("client1");
    client1.run_jj(["log"]).success();
    client1.run_jj(["new"]).success();
    client1
        .run_jj(["describe", "-m", "from daemon 1"])
        .success();

    // The operations and the commit are in jj-server: a fresh clone, which
    // reads only from the server, has them.
    repo.clone_workspace("check", "check");
    let ops = repo.op_log("check");
    assert!(ops.contains(" new empty commit\n"), "{ops}");
    assert!(ops.contains(" describe commit "), "{ops}");
    let from_1 = repo.described("check", "from daemon 1");
    assert_eq!(from_1.len(), 1);
    assert!(from_1[0].starts_with(&repo.record("check").0));

    // The second jj-daemon sees them.
    let client2 = repo.env.work_dir("client2");
    let log = client2.run_jj(["log"]).success();
    assert!(log.stdout.raw().contains("from daemon 1"), "{log}");

    // And builds on them; the record follows.
    client2
        .run_jj(["describe", "-m", "from daemon 2"])
        .success();
    let from_2 = repo.described("check", "from daemon 2");
    assert_eq!(from_2.len(), 1);
    assert!(from_2[0].starts_with(&repo.record("check").0));
    assert_eq!(
        repo.described("check", "from daemon 1"),
        Vec::<String>::new()
    );
    let log = client1.run_jj(["log"]).success();
    assert!(log.stdout.raw().contains("from daemon 2"), "{log}");
}

/// Runs jj in `dir` with no network: in a user and network namespace of its
/// own (`unshare -rn`), where the only interface is a loopback that is down.
/// jj still reaches jj-daemon, as a Unix socket is a file, but no TCP
/// connection can succeed, to jj-server or anywhere else.
fn run_jj_without_network(env: &TestEnvironment, dir: &Path, args: &[&str]) -> String {
    let jj = env.new_jj_cmd();
    let output = Command::new("unshare")
        .arg("-rn")
        .arg("--")
        .arg(jj.get_program())
        .args(args)
        .env_clear()
        .envs(jj.get_envs().filter_map(|(key, value)| Some((key, value?))))
        .current_dir(dir)
        .output()
        .expect("unshare is missing: it is in util-linux");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "jj {args:?} without network: {}\n{stderr}",
        output.status
    );
    String::from_utf8(output.stdout).unwrap() + &stderr
}

/// The jj CLI works through jj-daemon with no network at all: `jj log`,
/// `jj new`, `jj describe -m` and `jj status` succeed, and their result is in
/// jj-server.
#[test]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see the module docs)"]
fn test_daemon_server_cli_needs_no_network() {
    let repo = ServerRepo::new();
    let daemon = repo.daemon(1);
    repo.add(&daemon, "client1", "backing1");
    let client = repo.root().join("client1");

    // The namespace does cut jj-server off: a TCP connection to it fails.
    // Unprivileged user namespaces must be allowed (on Ubuntu 24.04:
    // `sysctl kernel.apparmor_restrict_unprivileged_userns=0`).
    let address = repo.server.url.strip_prefix("http://").unwrap();
    let (host, port) = address.rsplit_once(':').unwrap();
    let probe = Command::new("unshare")
        .args(["-rn", "--", "bash", "-c"])
        .arg(format!("exec 3<>/dev/tcp/{host}/{port}"))
        .output()
        .unwrap();
    let probe_err = String::from_utf8_lossy(&probe.stderr);
    assert!(
        !probe_err.contains("unshare:"),
        "unshare -rn can't create the namespace: {probe_err}"
    );
    assert!(
        !probe.status.success(),
        "jj-server at {address} is reachable inside the namespace"
    );

    let log = run_jj_without_network(&repo.env, &client, &["log"]);
    assert!(log.contains('@'), "{log}");
    // `jj new` makes a new `@` on top of the old one.
    let change = |revision: &str| {
        run_jj_without_network(
            &repo.env,
            &client,
            &["log", "--no-graph", "-r", revision, "-T", "change_id"],
        )
    };
    let before = change("@");
    run_jj_without_network(&repo.env, &client, &["new"]);
    assert_ne!(change("@"), before);
    assert_eq!(change("@-"), before);
    run_jj_without_network(&repo.env, &client, &["describe", "-m", "no network"]);
    let status = run_jj_without_network(&repo.env, &client, &["status"]);
    assert!(status.contains("no network"), "{status}");

    // jj-daemon published the commands: a fresh clone, which reads only
    // from jj-server, has the commit at the workspace's record.
    repo.clone_workspace("check", "check");
    let described = repo.described("check", "no network");
    assert_eq!(described.len(), 1);
    assert!(described[0].starts_with(&repo.record("check").0));

    // A CLI that reads from jj-server itself, as jj-server's own jj does in
    // its workspace, fails there: the check above would catch one.
    // It runs as `server_jj` runs it, with the network cut.
    let mut unshare = Command::new("unshare");
    unshare.args(["-rn", "--"]).arg(&repo.server_jj_bin);
    let server_cli = server_jj_command(unshare, &repo.env, &repo.root().join("check"), &["log"])
        .output()
        .unwrap();
    let server_cli_err = String::from_utf8_lossy(&server_cli.stderr);
    assert!(
        !server_cli.status.success(),
        "jj-server's jj worked without network:\n{}",
        String::from_utf8_lossy(&server_cli.stdout)
    );
    assert!(
        server_cli_err.contains("tcp connect error"),
        "{server_cli_err}"
    );
    // The same command with the network works.
    repo.jj_server("check", &["log"]);
}

/// `ws1`'s record points at an operation this machine hasn't seen: another
/// machine claimed it and hasn't published it yet. jj-daemon's command is
/// refused, and nothing on the server changes. The message doesn't send a
/// non-VFS workspace to `jj workspace fetch`, which it doesn't have.
#[test]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see the module docs)"]
fn test_daemon_server_refuses_a_record_it_did_not_build_on() {
    let repo = ServerRepo::new();
    let daemon1 = repo.daemon(1);
    repo.add(&daemon1, "client1", "backing1");
    let client1 = repo.env.work_dir("client1");
    client1.run_jj(["new"]).success();

    let elsewhere = repo.claim_elsewhere();
    let record = repo.record("backing1");
    assert!(elsewhere.starts_with(&record.1), "{elsewhere} {record:?}");
    let ops = repo.op_log("backing1");

    let refused = client1.run_jj(["describe", "-m", "from daemon 1"]);
    assert!(!refused.status.success(), "{refused}");
    let stderr = refused.stderr.raw();
    assert!(stderr.contains("moved on jj-server"), "{refused}");
    assert!(stderr.contains("run the command again"), "{refused}");
    assert!(!stderr.contains("fetch"), "{refused}");
    assert_eq!(repo.record("backing1"), record);
    assert_eq!(repo.op_log("backing1"), ops);
    assert_eq!(
        repo.described("backing1", "from daemon 1"),
        Vec::<String>::new()
    );
}

/// A command's checkout fails after it published (another workspace
/// rewrote `ws1@` meanwhile: "Concurrent checkout"). The record moved with
/// the operation and the working copy didn't; the next command still runs.
#[test]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see the module docs)"]
fn test_daemon_server_next_command_after_a_failed_checkout() {
    let repo = ServerRepo::new();
    let daemon1 = repo.daemon(1);
    repo.add(&daemon1, "client1", "backing1");
    let client1 = repo.env.work_dir("client1");
    client1.run_jj(["new"]).success();
    repo.clone_workspace("other", "other");
    std::fs::write(repo.root().join("other/f.txt"), "x\n").unwrap();
    repo.jj_server("other", &["describe", "-m", "from other workspace"]);
    repo.jj_server(
        "other",
        &["squash", "--into", "ws1@", "--use-destination-message"],
    );
    let output = client1.run_jj(["new"]);
    assert!(output.status.success(), "{output}");
    let output = client1.run_jj(["new"]);
    assert!(output.status.success(), "{output}");
}

/// `--ignore-working-copy` doesn't update the working copy, but the
/// operation still moves `ws1@` in the view: the record follows it.
#[test]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see the module docs)"]
fn test_daemon_server_ignore_working_copy_moves_the_record() {
    let repo = ServerRepo::new();
    let daemon1 = repo.daemon(1);
    repo.add(&daemon1, "client1", "backing1");
    let client1 = repo.env.work_dir("client1");
    client1
        .run_jj(["--ignore-working-copy", "describe", "-m", "ignored"])
        .success();
    let commit = repo.ws1_commit("backing1");
    assert_eq!(
        repo.described("backing1", "ignored"),
        std::slice::from_ref(&commit)
    );
    let record = repo.record("backing1");
    assert!(commit.starts_with(&record.0), "{commit} {record:?}");
    // And the next command builds on it.
    client1.run_jj(["new"]).success();
}

/// A machine that is behind is brought up to date the way the README
/// suggests: a fresh copy of the first machine's backing workspace, at the
/// same path. jj-daemon reloads it instead of keeping its cached one.
#[test]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see the module docs)"]
fn test_daemon_server_recopied_backing_is_reloaded() {
    let repo = ServerRepo::new();
    copy_dir(&repo.root().join("backing1"), &repo.root().join("backing2"));
    let daemon1 = repo.daemon(1);
    let daemon2 = repo.daemon(2);
    repo.add(&daemon1, "client1", "backing1");
    repo.add(&daemon2, "client2", "backing2");
    let client1 = repo.env.work_dir("client1");
    let client2 = repo.env.work_dir("client2");
    client2.run_jj(["log"]).success();
    client1.run_jj(["new"]).success();
    std::fs::remove_dir_all(repo.root().join("backing2")).unwrap();
    copy_dir(&repo.root().join("backing1"), &repo.root().join("backing2"));
    let output = client2.run_jj(["describe", "-m", "from daemon 2"]);
    assert!(output.status.success(), "{output}");
    assert!(
        !output.stderr.raw().contains("Concurrent checkout"),
        "{output}"
    );
}

/// A VFS workspace in jj-server, mounted at `mount` with a scripted jjfsd:
/// `ws1` on `backing1`, unless made with [`ServerVfs::serve`].
struct ServerVfs {
    repo: ServerRepo,
    mount: Mount,
}

/// One machine's mount of a VFS workspace in jj-server: its jj-daemon,
/// with the state directory `state<n>`, and its scripted jjfsd.
struct Mount {
    dir: String,
    workspace_name: String,
    jjfsd: Option<crate::test_daemon_vfs::ScriptedJjfsd>,
    _daemon: Daemon,
    socket: PathBuf,
}

impl Mount {
    /// Serves the backing workspace `backing`, of the workspace
    /// `workspace_name`, on the mount `dir`, as machine `n`. With `server`,
    /// `add-vfs` makes the backing workspace.
    fn add(
        repo: &ServerRepo,
        n: u32,
        dir: &str,
        backing: &str,
        workspace_name: &str,
        server: Option<&str>,
    ) -> Self {
        let socket = repo.socket_dir.path().join(n.to_string()).join("d.sock");
        let state = repo.root().join(format!("state{n}"));
        std::fs::create_dir_all(&state).unwrap();
        let mount = repo.root().join(dir);
        jj_daemon::workspace_add::run_vfs(
            &jj_daemon::workspace_add::WorkspaceAddVfsArgs {
                repository_id: repo.repo_id.clone(),
                workspace_name: workspace_name.to_owned(),
                mount: mount.clone(),
                backing: Some(repo.root().join(backing)),
                server: server.map(str::to_owned),
            },
            &state.join("workspaces.toml"),
        )
        .unwrap();
        crate::test_daemon_vfs::write_marker_for(&mount, &socket, &repo.repo_id, workspace_name);
        let daemon = Daemon::start(&socket, &state);
        let mut mount = Self {
            dir: dir.to_owned(),
            workspace_name: workspace_name.to_owned(),
            jjfsd: None,
            _daemon: daemon,
            socket,
        };
        mount.restart_jjfsd(repo);
        mount
    }

    /// Starts jjfsd again: it attaches with the tree jj-daemon lists.
    fn restart_jjfsd(&mut self, repo: &ServerRepo) {
        self.jjfsd = None;
        self.jjfsd = Some(crate::test_daemon_vfs::ScriptedJjfsd::start(
            &self.socket,
            jjfsd_proto::v1alpha::WorkspaceRef {
                repository_id: repo.repo_id.clone(),
                workspace_name: self.workspace_name.clone(),
            },
        ));
    }

    fn jjfsd(&self) -> &crate::test_daemon_vfs::ScriptedJjfsd {
        self.jjfsd.as_ref().unwrap()
    }

    fn jj(&self, repo: &ServerRepo, args: &[&str]) -> crate::common::CommandOutput {
        repo.env.work_dir(&self.dir).run_jj(args)
    }
}

impl ServerVfs {
    /// `before_add_vfs` runs after `jj server init`, before `add-vfs`.
    fn new_with(before_add_vfs: impl FnOnce(&ServerRepo)) -> Self {
        let repo = ServerRepo::new();
        before_add_vfs(&repo);
        Self::serve(repo, "backing1", "ws1")
    }

    fn new() -> Self {
        Self::new_with(|_| {})
    }

    /// Serves the backing workspace `backing`, of the workspace
    /// `workspace_name`, on `mount`.
    fn serve(repo: ServerRepo, backing: &str, workspace_name: &str) -> Self {
        let mount = Mount::add(&repo, 1, "mount", backing, workspace_name, None);
        Self { repo, mount }
    }

    /// Starts jjfsd again: it attaches with the tree jj-daemon lists.
    fn restart_jjfsd(&mut self) {
        self.mount.restart_jjfsd(&self.repo);
    }

    fn jjfsd(&self) -> &crate::test_daemon_vfs::ScriptedJjfsd {
        self.mount.jjfsd()
    }

    fn jj(&self, args: &[&str]) -> crate::common::CommandOutput {
        self.mount.jj(&self.repo, args)
    }
}

/// Another workspace of the repository publishes an operation; `jj workspace
/// fetch` moves this one's working copy to it. Writes go on.
#[test]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see the module docs)"]
fn test_daemon_server_vfs_fetch_after_another_workspace() {
    let test = ServerVfs::new();
    test.jjfsd().write("a.txt", b"a\n");
    test.jj(&["status"]).success();
    test.repo.clone_workspace("other", "other");
    test.repo.jj_server("other", &["new", "-m", "other work"]);
    test.jj(&["workspace", "fetch"]).success();
    test.jjfsd().write("b.txt", b"b\n");
    let output = test.jj(&["status"]);
    assert!(output.status.success(), "{output}");
    let output = test.jj(&["new"]);
    assert!(output.status.success(), "{output}");
}

/// An operation with `--ignore-working-copy`, then `jj workspace fetch`, on
/// one machine: writes go on.
#[test]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see the module docs)"]
fn test_daemon_server_vfs_fetch_after_ignore_working_copy() {
    let test = ServerVfs::new();
    test.jj(&["new"]).success();
    test.jj(&["describe", "--ignore-working-copy", "-m", "x"])
        .success();
    test.jj(&["workspace", "fetch"]).success();
    let output = test.jj(&["new"]);
    assert!(output.status.success(), "{output}");
}

/// A snapshot whose entries don't change the tree (a file saved again with
/// the same content) records the head in the working copy, after another
/// workspace published: writes go on.
#[test]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see the module docs)"]
fn test_daemon_server_vfs_unchanged_snapshot_after_another_workspace() {
    let test = ServerVfs::new();
    test.jjfsd().write("a.txt", b"a\n");
    test.jj(&["status"]).success();
    test.repo.clone_workspace("other", "other");
    test.repo.jj_server("other", &["new", "-m", "other work"]);
    test.jjfsd().write("a.txt", b"a\n");
    test.jj(&["status"]).success();
    let output = test.jj(&["new"]);
    assert!(output.status.success(), "{output}");
}

/// `add-vfs` on a backing workspace whose repository moved on since its
/// record was set (another workspace was cloned): the first write goes
/// through.
#[test]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see the module docs)"]
fn test_daemon_server_vfs_add_vfs_behind_the_head() {
    let test = ServerVfs::new_with(|repo| repo.clone_workspace("other", "other"));
    test.jjfsd().write("a.txt", b"a\n");
    let output = test.jj(&["status"]);
    assert!(output.status.success(), "{output}");
    let output = test.jj(&["new"]);
    assert!(output.status.success(), "{output}");
}

/// Another workspace rewrites `ws1@`'s tree; jjfsd restarts and serves it,
/// and jj-daemon resets the working copy to the head. Writes go on.
#[test]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see the module docs)"]
fn test_daemon_server_vfs_restarted_jjfsd_after_another_workspace() {
    let mut test = ServerVfs::new();
    test.jjfsd().write("a.txt", b"a\n");
    test.jj(&["status"]).success();
    test.repo.clone_workspace("other", "other");
    std::fs::write(test.repo.root().join("other/f.txt"), "f\n").unwrap();
    test.repo.jj_server(
        "other",
        &["squash", "--into", "ws1@", "--use-destination-message"],
    );
    test.restart_jjfsd();
    test.jjfsd().write("b.txt", b"b\n");
    let output = test.jj(&["status"]);
    assert!(output.status.success(), "{output}");
    let output = test.jj(&["new"]);
    assert!(output.status.success(), "{output}");
}

/// A mount with no local checkout: the backing workspace is cloned at
/// `root()`, so it holds only `.jj`, and `jj new <revision>` in the mount
/// checks the revision out in the mount only.
#[test]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see the module docs)"]
fn test_daemon_server_vfs_backing_without_a_checkout() {
    let repo = ServerRepo::new();
    std::fs::write(repo.root().join("backing1/content.txt"), "content\n").unwrap();
    repo.jj_server("backing1", &["commit", "-m", "content"]);
    repo.jj_server("backing1", &["bookmark", "create", "content", "-r", "@-"]);
    let url = repo.server.url.clone();
    let repo_id = repo.repo_id.clone();
    repo.jj_server(
        ".",
        &[
            "server",
            "clone",
            "--server",
            &url,
            "-r",
            "root()",
            "--workspace-name",
            "ws2",
            &repo_id,
            "backing2",
        ],
    );
    let test = ServerVfs::serve(repo, "backing2", "ws2");
    let empty_root = test.jjfsd().root();

    let output = test.jj(&["new", "content"]);
    assert!(output.status.success(), "{output}");

    let output = test.jj(&["log", "--no-graph", "-r", "@-", "-T", "description"]);
    assert_eq!(output.stdout.raw(), "content\n", "{output}");
    let checkouts = test.jjfsd().checkouts();
    let [checkout] = checkouts.as_slice() else {
        panic!("expected one checkout: {checkouts:?}");
    };
    assert_ne!(checkout.root_tree_id, empty_root);
    // The mount shows the revision: its file, read through jj-daemon from
    // jj-server.
    assert_eq!(test.jjfsd().read("content.txt"), b"content\n");
    let backing = test.repo.root().join("backing2");
    let files: Vec<_> = walk_files(&backing)
        .into_iter()
        .filter(|path| !path.starts_with(backing.join(".jj")))
        .collect();
    assert_eq!(files, Vec::<PathBuf>::new());
}

/// A second machine joins `ws1` with `add-vfs --server`: no copy of the
/// first machine's backing workspace and no temporary workspace. Both mounts
/// serve the same `@`, the second follows the first, and its own command
/// works; joining adds no operation and leaves `ws1`'s record alone.
#[test]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see the module docs)"]
fn test_daemon_server_vfs_second_machine_joins_the_workspace() {
    // `observer` reads the operation log and the records: the backing
    // workspaces have VFS working copies, which jj-server's jj can't load.
    let test = ServerVfs::new_with(|repo| repo.clone_workspace("observer", "observer"));
    test.jjfsd().write("a.txt", b"a\n");
    test.jj(&["status"]).success();
    let op_log = test.repo.op_log("observer");
    let record = test.repo.record("observer");
    let url = test.repo.server.url.clone();

    let b = Mount::add(
        &test.repo,
        2,
        "mount2",
        "machine-b/backing",
        "ws1",
        Some(&url),
    );
    assert_eq!(b.jjfsd().root(), test.jjfsd().root());
    assert_eq!(b.jjfsd().read("a.txt"), b"a\n");
    assert_eq!(test.repo.op_log("observer"), op_log);
    assert_eq!(test.repo.record("observer"), record);

    // A writes; B, idle, follows it.
    test.jjfsd().write("hello.txt", b"hello from A\n");
    test.jj(&["status"]).success();
    let a_root = test.jjfsd().root();
    let deadline = Instant::now() + Duration::from_secs(30);
    while b.jjfsd().root() != a_root {
        assert!(Instant::now() < deadline, "B didn't follow A");
        std::thread::sleep(Duration::from_millis(50));
    }

    // B's own command, then A sees it.
    let output = b.jj(&test.repo, &["describe", "-m", "from B"]);
    assert!(output.status.success(), "{output}");
    let output = test.jj(&["log", "--no-graph", "-r", "@", "-T", "description"]);
    assert_eq!(output.stdout.raw(), "from B\n", "{output}");
}

/// `add-vfs --server` refuses a workspace the repository doesn't have, and
/// leaves nothing behind: no backing workspace, no mount, no registration.
#[test]
#[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_CLI_BIN (see the module docs)"]
fn test_daemon_server_vfs_join_refuses_a_missing_workspace() {
    let repo = ServerRepo::new();
    let state = repo.root().join("state2");
    std::fs::create_dir_all(&state).unwrap();
    let registry = state.join("workspaces.toml");
    let err = jj_daemon::workspace_add::run_vfs(
        &jj_daemon::workspace_add::WorkspaceAddVfsArgs {
            repository_id: repo.repo_id.clone(),
            workspace_name: "nope".to_owned(),
            mount: repo.root().join("mount2"),
            backing: Some(repo.root().join("machine-b/backing")),
            server: Some(repo.server.url.clone()),
        },
        &registry,
    )
    .unwrap_err();
    assert!(err.to_string().contains("has no workspace nope"), "{err}");
    assert!(!repo.root().join("machine-b").exists());
    assert!(!repo.root().join("mount2").exists());
    assert!(
        !registry.exists()
            || std::fs::read_to_string(&registry)
                .unwrap()
                .trim()
                .is_empty()
    );
}

/// The regular files under `dir`, recursively.
fn walk_files(dir: &Path) -> Vec<PathBuf> {
    let mut files = vec![];
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files.extend(walk_files(&path));
        } else {
            files.push(path);
        }
    }
    files
}
