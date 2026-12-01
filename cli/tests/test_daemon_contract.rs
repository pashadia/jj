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

//! Contract tests of jj against jj-daemon (the contract draft, section 10).
//!
//! The differential method: the same commands run in two identical test
//! environments, through jj-daemon in one and as stock jj in the other. The
//! environments hand out the same randomness seeds and timestamps, so stdout,
//! stderr and the exit code must match byte for byte, including commit and
//! operation ids. jj-daemon runs in this process, so a test can stop and
//! restart it.

use std::path::Path;
use std::path::PathBuf;
use std::thread::JoinHandle;
use std::time::Duration;
use std::time::Instant;

use jj_daemon::workspace_add::WorkspaceAddArgs;

use crate::common::CommandOutput;
use crate::common::TestEnvironment;

/// A jj-daemon serving from a thread of the test process.
struct Daemon {
    socket: PathBuf,
    registry: PathBuf,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl Daemon {
    fn start(socket: &Path, registry: &Path) -> Self {
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let (socket_path, registry_path) = (socket.to_owned(), registry.to_owned());
        let thread = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime
                .block_on(jj_daemon::serve(socket_path, registry_path, async {
                    stopped.await.ok();
                }))
                .unwrap();
        });
        let deadline = Instant::now() + Duration::from_secs(10);
        while !socket.exists() {
            assert!(Instant::now() < deadline, "jj-daemon didn't start");
            std::thread::sleep(Duration::from_millis(10));
        }
        Self {
            socket: socket.to_owned(),
            registry: registry.to_owned(),
            stop: Some(stop),
            thread: Some(thread),
        }
    }

    fn stop(&mut self) {
        if let Some(stop) = self.stop.take() {
            stop.send(()).ok();
        }
        if let Some(thread) = self.thread.take() {
            thread.join().unwrap();
        }
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Two identical test environments with the same repository: `client` is a
/// jj-daemon workspace backed by `backing` in the first, `repo` is a regular
/// workspace in the second.
struct Contract {
    daemon_env: TestEnvironment,
    stock_env: TestEnvironment,
    daemon: Daemon,
    // Short, so that the socket path fits in a sockaddr_un.
    _socket_dir: tempfile::TempDir,
}

impl Contract {
    fn new() -> Self {
        let mut daemon_env = TestEnvironment::default();
        let mut stock_env = TestEnvironment::default();
        // jj-cli renders `.local()` times in the time zone of the process
        // that renders them, here jj-daemon's (this process), not the
        // client's. Show UTC, so that both sides agree on every machine.
        for env in [&mut daemon_env, &mut stock_env] {
            env.add_config(
                r#"template-aliases.'format_timestamp(timestamp)' = 'timestamp.utc().format("%Y-%m-%d %H:%M:%S")'"#,
            );
        }
        let socket_dir = tempfile::Builder::new()
            .prefix("jjd-")
            .tempdir_in("/tmp")
            .unwrap();
        let socket = socket_dir.path().join("run").join("daemon.sock");
        let registry = daemon_env.env_root().join("workspaces.toml");
        let daemon = Daemon::start(&socket, &registry);
        let mut contract = Self {
            daemon_env,
            stock_env,
            daemon,
            _socket_dir: socket_dir,
        };
        contract.both(|env, dir| {
            env.run_jj_in(".", ["git", "init", dir]).success();
        });
        contract
            .daemon_env
            .add_paths_to_normalize(contract.daemon_env.env_root().join("client"), "$WORKSPACE");
        contract
            .stock_env
            .add_paths_to_normalize(contract.stock_env.env_root().join("repo"), "$WORKSPACE");
        jj_daemon::workspace_add::run(
            &WorkspaceAddArgs {
                destination: contract.daemon_env.env_root().join("client"),
                backing: contract.daemon_env.env_root().join("backing"),
                repository_id: Some("repo-1".to_owned()),
                workspace_name: Some("default".to_owned()),
                socket: Some(contract.daemon.socket.clone()),
            },
            &contract.daemon.registry,
        )
        .unwrap();
        contract
    }

    /// Runs `f` in both environments, with the directory jj-daemon's side
    /// uses for the repository (`backing`) and the stock one (`repo`).
    fn both(&mut self, f: impl Fn(&mut TestEnvironment, &str)) {
        f(&mut self.daemon_env, "backing");
        f(&mut self.stock_env, "repo");
    }

    /// Changes files in the repository, the same way on both sides. Only for
    /// setting up history: in a jj-daemon workspace, jj-daemon never scans
    /// the directory, so this goes through stock jj in `backing`.
    fn write_and_run(&mut self, files: &[(&str, &str)], args: &[&str]) {
        self.both(|env, dir| {
            let work_dir = env.work_dir(dir);
            for (path, contents) in files {
                work_dir.write_file(path, contents);
            }
            work_dir.run_jj(args).success();
        });
    }

    /// Adds a second workspace, `b`, of the same repository on both sides:
    /// a jj workspace `backing-b` next to `backing`, served by jj-daemon to
    /// the client `client-b`, and a regular workspace `repo-b` next to
    /// `repo`. Each client of a repository needs a jj workspace of its own on
    /// jj-daemon's side, as each stock jj workspace has its own `@`.
    fn add_second_workspace(&mut self) {
        self.daemon_env
            .work_dir("backing")
            .run_jj(["workspace", "add", "--name", "b", "../backing-b"])
            .success();
        self.stock_env
            .work_dir("repo")
            .run_jj(["workspace", "add", "--name", "b", "../repo-b"])
            .success();
        jj_daemon::workspace_add::run(
            &WorkspaceAddArgs {
                destination: self.daemon_env.env_root().join("client-b"),
                backing: self.daemon_env.env_root().join("backing-b"),
                repository_id: Some("repo-1".to_owned()),
                workspace_name: Some("b".to_owned()),
                socket: Some(self.daemon.socket.clone()),
            },
            &self.daemon.registry,
        )
        .unwrap();
    }

    /// Runs `jj args` as stock jj on both sides, in `backing` and `repo`.
    /// Only for setting up history, like [`Self::write_and_run`].
    fn both_run(&self, args: &[&str]) {
        for (env, dir) in [(&self.daemon_env, "backing"), (&self.stock_env, "repo")] {
            env.work_dir(dir).run_jj(args).success();
        }
    }

    /// Runs `jj args` through jj-daemon and as stock jj, checks that the
    /// outputs match, and returns jj-daemon's.
    #[track_caller]
    fn run(&self, args: &[&str]) -> CommandOutput {
        self.run_normalized(args, |text| text)
    }

    /// [`Self::run`], with stderr normalized by `normalize` on both sides
    /// first.
    #[track_caller]
    fn run_normalized(&self, args: &[&str], normalize: impl Fn(String) -> String) -> CommandOutput {
        self.run_in_normalized("client", "repo", args, normalize)
    }

    /// [`Self::run`] in the workspace `client_dir` on jj-daemon's side and
    /// `stock_dir` on the stock side.
    #[track_caller]
    fn run_in(&self, client_dir: &str, stock_dir: &str, args: &[&str]) -> CommandOutput {
        self.run_in_normalized(client_dir, stock_dir, args, |text| text)
    }

    #[track_caller]
    fn run_in_normalized(
        &self,
        client_dir: &str,
        stock_dir: &str,
        args: &[&str],
        normalize: impl Fn(String) -> String,
    ) -> CommandOutput {
        let daemon_output = self
            .daemon_env
            .work_dir(client_dir)
            .run_jj(args)
            .normalize_stderr_with(&normalize);
        let stock_output = self
            .stock_env
            .work_dir(stock_dir)
            .run_jj(args)
            .normalize_stderr_with(&normalize);
        assert_eq!(
            daemon_output.to_string(),
            stock_output.to_string(),
            "jj {args:?}: jj-daemon (left) differs from stock jj (right)"
        );
        daemon_output
    }
}

#[test]
fn test_reads() {
    let mut contract = Contract::new();
    contract.write_and_run(&[("a.txt", "hello\n")], &["commit", "-m", "first"]);
    contract.write_and_run(
        &[("b.txt", "world\n"), ("dir/c.txt", "nested\n")],
        &["describe", "-m", "second"],
    );

    insta::assert_snapshot!(contract.run(&["log"]), @r"
    @  rlvkpnrz test.user@example.com 2001-02-02 21:05:09 a7c858e5
    │  second
    ○  qpvuntsm test.user@example.com 2001-02-02 21:05:08 8466042f
    │  first
    ◆  zzzzzzzz root() 00000000
    [EOF]
    ");
    insta::assert_snapshot!(contract.run(&["status"]), @r"
    Working copy changes:
    A b.txt
    A dir/c.txt
    Working copy  (@) : rlvkpnrz a7c858e5 second
    Parent commit (@-): qpvuntsm 8466042f first
    [EOF]
    ");
    insta::assert_snapshot!(contract.run(&["op", "log", "-n", "2"]), @r"
    @  91327194384e test-username@host.example.com default@ 2001-02-03 04:05:09.000 +07:00 - 2001-02-03 04:05:09.000 +07:00
    │  describe commit 58311b923c5b5ca45a9c977fa8f2ee120c871656
    │  args: jj describe -m second
    ○  0b1c0427375a test-username@host.example.com default@ 2001-02-03 04:05:09.000 +07:00 - 2001-02-03 04:05:09.000 +07:00
    │  snapshot working copy
    │  args: jj describe -m second
    [EOF]
    ");
    insta::assert_snapshot!(contract.run(&["log", "-r", "@-", "--no-graph", "-T", "description"]), @r"
    first
    [EOF]
    ");
    insta::assert_snapshot!(contract.run(&["file", "show", "-r", "@-", "a.txt"]), @r"
    hello
    [EOF]
    ");
    insta::assert_snapshot!(contract.run(&["file", "show", "-r", "@", "a.txt", "dir"]), @r"
    hello
    nested
    [EOF]
    ");
    insta::assert_snapshot!(contract.run(&["file", "show", "-r", "@-", "a.txt", "nope.txt"]), @r"
    hello
    [EOF]
    ------- stderr -------
    Warning: No matching entries for paths: nope.txt
    [EOF]
    ");
    insta::assert_snapshot!(contract.run(&["file", "show", "-r", "@-", "nope.txt"]), @r"
    ------- stderr -------
    Error: No such path: nope.txt
    [EOF]
    [exit status: 1]
    ");
    insta::assert_snapshot!(contract.run(&["log", "-r", "nonexistent"]), @r"
    ------- stderr -------
    Error: Revision `nonexistent` doesn't exist
    [EOF]
    [exit status: 1]
    ");
    // Commands not supported yet fail clearly instead of falling back.
    let output = contract.daemon_env.work_dir("client").run_jj(["diff"]);
    insta::assert_snapshot!(output, @r"
    ------- stderr -------
    Error: `jj diff` is not supported in jj-daemon workspaces yet
    [EOF]
    [exit status: 1]
    ");
}

#[test]
fn test_writes() {
    let mut contract = Contract::new();
    contract.write_and_run(&[("a.txt", "hello\n")], &["commit", "-m", "first"]);

    insta::assert_snapshot!(contract.run(&["new"]), @r"
    ------- stderr -------
    Working copy  (@) now at: kkmpptxz 550721aa (empty) (no description set)
    Parent commit (@-)      : rlvkpnrz 1793df28 (empty) (no description set)
    [EOF]
    ");
    insta::assert_snapshot!(contract.run(&["describe", "-m", "second"]), @r"
    ------- stderr -------
    Working copy  (@) now at: kkmpptxz 627077a7 (empty) second
    Parent commit (@-)      : rlvkpnrz 1793df28 (empty) (no description set)
    [EOF]
    ");
    insta::assert_snapshot!(contract.run(&["describe", "-m", "second"]), @r"
    ------- stderr -------
    Nothing changed.
    [EOF]
    ");
    insta::assert_snapshot!(contract.run(&["new", "-m", "third", "@-"]), @r"
    ------- stderr -------
    Working copy  (@) now at: royxmykx c5349a16 (empty) third
    Parent commit (@-)      : rlvkpnrz 1793df28 (empty) (no description set)
    [EOF]
    ");
    insta::assert_snapshot!(contract.run(&["describe", "-r", "@-", "-m", "renamed"]), @r"
    ------- stderr -------
    Rebased 2 descendant commits.
    Working copy  (@) now at: royxmykx 38d8972f (empty) third
    Parent commit (@-)      : rlvkpnrz e67722d3 (empty) renamed
    [EOF]
    ");
    insta::assert_snapshot!(contract.run(&["log"]), @r"
    @  royxmykx test.user@example.com 2001-02-02 21:05:13 38d8972f
    │  (empty) third
    │ ○  kkmpptxz test.user@example.com 2001-02-02 21:05:13 bcb7448f
    ├─╯  (empty) second
    ○  rlvkpnrz test.user@example.com 2001-02-02 21:05:13 e67722d3
    │  (empty) renamed
    ○  qpvuntsm test.user@example.com 2001-02-02 21:05:08 8466042f
    │  first
    ◆  zzzzzzzz root() 00000000
    [EOF]
    ");
    insta::assert_snapshot!(contract.run(&["op", "log", "-n", "3"]), @r"
    @  c5efdc58089c test-username@host.example.com default@ 2001-02-03 04:05:13.000 +07:00 - 2001-02-03 04:05:13.000 +07:00
    │  describe commit 1793df28a8b339d00fe962b517ba8a40b49a6ec9
    │  args: jj describe -r @- -m renamed
    ○  cbd6c83e4e0d test-username@host.example.com default@ 2001-02-03 04:05:12.000 +07:00 - 2001-02-03 04:05:12.000 +07:00
    │  new empty commit
    │  args: jj new -m third @-
    ○  9f25db7f07d2 test-username@host.example.com default@ 2001-02-03 04:05:10.000 +07:00 - 2001-02-03 04:05:10.000 +07:00
    │  describe commit 550721aa95d161a58d41952354a8c439c3d2562f
    │  args: jj describe -m second
    [EOF]
    ");
}

#[test]
fn test_describe_with_editor() {
    let mut contract = Contract::new();
    contract.write_and_run(&[("a.txt", "hello\n")], &["commit", "-m", "first"]);
    contract.write_and_run(&[("b.txt", "world\n")], &["describe", "-m", "old"]);
    let scripts = [
        contract.daemon_env.set_up_fake_editor(),
        contract.stock_env.set_up_fake_editor(),
    ];
    for (script, env) in scripts
        .iter()
        .zip([&contract.daemon_env, &contract.stock_env])
    {
        let dump = env.env_root().join("editor0");
        std::fs::write(
            script,
            [
                &format!("dump {}", dump.display()),
                "write\nnew description\n\nJJ: ignored",
            ]
            .join("\0"),
        )
        .unwrap();
    }
    insta::assert_snapshot!(contract.run(&["describe"]), @r"
    ------- stderr -------
    Working copy  (@) now at: rlvkpnrz ab5c5e67 new description
    Parent commit (@-)      : qpvuntsm 8466042f first
    [EOF]
    ");
    let seen =
        |env: &TestEnvironment| std::fs::read_to_string(env.env_root().join("editor0")).unwrap();
    assert_eq!(seen(&contract.daemon_env), seen(&contract.stock_env));
    insta::assert_snapshot!(seen(&contract.daemon_env), @r#"
    old

    JJ: Change ID: rlvkpnrz
    JJ: This commit contains the following changes:
    JJ:     A b.txt
    JJ:
    JJ: Lines starting with "JJ:" (like this one) will be removed.
    "#);
    insta::assert_snapshot!(contract.run(&["log", "-r", "@", "--no-graph", "-T", "description"]), @r"
    new description
    [EOF]
    ");

    // A failing editor fails the command, as in stock jj.
    for script in &scripts {
        std::fs::write(script, "fail").unwrap();
    }
    // The editor's path depends on the build, and the file left behind has
    // a random name.
    let output = contract.run_normalized(&["describe"], |text| {
        let text = regex::Regex::new(r"Editor '[^']*'")
            .unwrap()
            .replace_all(&text, regex::NoExpand("Editor '$FAKE_EDITOR'"));
        regex::Regex::new(r"editor-\w+\.jjdescription")
            .unwrap()
            .replace_all(&text, "editor-XXXXXX.jjdescription")
            .into_owned()
    });
    insta::assert_snapshot!(output, @r"
    ------- stderr -------
    Error: Failed to edit description
    Caused by: Editor '$FAKE_EDITOR' exited with exit status: 1
    Hint: Edited description is left in $TEST_ENV/tmp/editor-XXXXXX.jjdescription
    [EOF]
    [exit status: 1]
    ");
}

#[test]
fn test_jj_daemon_restart() {
    let mut contract = Contract::new();
    contract.write_and_run(&[("a.txt", "hello\n")], &["commit", "-m", "first"]);

    // jj-daemon goes away; a command started meanwhile waits for the new one.
    contract.daemon.stop();
    let socket = contract.daemon.socket.clone();
    let registry = contract.daemon.registry.clone();
    let restart = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(500));
        Daemon::start(&socket, &registry)
    });
    let output = contract
        .daemon_env
        .work_dir("client")
        .run_jj(["log", "-r", "@-", "--no-graph"]);
    contract.daemon = restart.join().unwrap();
    insta::assert_snapshot!(output, @r"
    qpvuntsm test.user@example.com 2001-02-02 21:05:08 8466042f
    first
    [EOF]
    ");

    // jj-daemon stays away: jj gives up with a clear error.
    contract.daemon.stop();
    let output = contract.daemon_env.work_dir("client").run_jj(["log"]);
    insta::assert_snapshot!(output, @r"
    ------- stderr -------
    Error: jj-daemon is not running (nothing listens on $TEST_ENV/client/.jj/daemon.sock)
    Caused by: No such file or directory (os error 2)
    Hint: jj doesn't start jj-daemon. Start it, or ask whoever runs it on this machine.
    [EOF]
    [exit status: 1]
    ");
}

/// A repository with two commits, `first` (`@-`, with `a.txt`) and `second`
/// (`@`, with `b.txt`), on both sides.
fn contract_with_history() -> Contract {
    let mut contract = Contract::new();
    contract.write_and_run(&[("a.txt", "hello\n")], &["commit", "-m", "first"]);
    contract.write_and_run(&[("b.txt", "world\n")], &["describe", "-m", "second"]);
    contract
}

// Error paths of the demo commands: jj-daemon must fail like stock jj, with
// the same stdout, stderr and exit code. One case per test, so that one
// mismatch doesn't hide the others.

#[test]
fn test_error_log_revset_syntax() {
    let contract = contract_with_history();
    insta::assert_snapshot!(contract.run(&["log", "-r", "foo("]), @"
    ------- stderr -------
    Error: Failed to parse revset: Syntax error
    Caused by:  --> 1:5
      |
    1 | foo(
      |     ^---
      |
      = expected <argument>
    Hint: See https://docs.jj-vcs.dev/latest/revsets/ or use `jj help -k revsets` for revsets syntax and how to quote symbols.
    [EOF]
    [exit status: 1]
    ");
}

#[test]
fn test_error_log_unknown_function() {
    let contract = contract_with_history();
    insta::assert_snapshot!(contract.run(&["log", "-r", "foo()"]), @"
    ------- stderr -------
    Error: Failed to parse revset: Function `foo` doesn't exist
    Caused by:  --> 1:1
      |
    1 | foo()
      | ^-^
      |
      = Function `foo` doesn't exist
    Hint: Did you mean `fork_point`, `root`?
    [EOF]
    [exit status: 1]
    ");
}

#[test]
fn test_error_log_unknown_revision_with_hint() {
    let contract = contract_with_history();
    // A near miss of an existing bookmark: stock jj suggests it.
    contract.both_run(&["bookmark", "create", "-r", "@-", "feature"]);
    insta::assert_snapshot!(contract.run(&["log", "-r", "featur"]), @"
    ------- stderr -------
    Error: Revision `featur` doesn't exist
    Hint: Did you mean `feature`?
    [EOF]
    [exit status: 1]
    ");
}

#[test]
fn test_status_with_conflict() {
    let mut contract = Contract::new();
    contract.write_and_run(&[("a.txt", "base\n")], &["commit", "-m", "base"]);
    contract.write_and_run(&[("a.txt", "left\n")], &["describe", "-m", "left"]);
    contract.both_run(&["bookmark", "create", "-r", "@", "left"]);
    contract.both_run(&["new", "-m", "right", "@-"]);
    contract.write_and_run(
        &[("a.txt", "right\n")],
        &["new", "-m", "merge", "@", "left"],
    );
    insta::assert_snapshot!(contract.run(&["status"]), @"
    The working copy has no changes.
    Working copy  (@) : royxmykx ce6bcfd8 (conflict) (empty) merge
    Parent commit (@-): mzvwutvl e57eb959 right
    Parent commit (@-): rlvkpnrz 3ac316a1 left | left
    Warning: There are unresolved conflicts at these paths:
    a.txt    2-sided conflict
    [EOF]
    ");
}

// The checkout risk: with `--ignore-working-copy` or `--at-operation`,
// jj-daemon skips the checkout after the transaction. The next plain command
// must behave as in stock jj (which reports a stale working copy, or updates
// it).

#[test]
fn test_ignore_working_copy_describe() {
    let contract = contract_with_history();
    insta::assert_snapshot!(
        contract.run(&["describe", "-m", "changed", "--ignore-working-copy"]), @"");
}

#[test]
fn test_ignore_working_copy_new() {
    let contract = contract_with_history();
    insta::assert_snapshot!(contract.run(&["new", "--ignore-working-copy"]), @"");
}

#[test]
fn test_at_operation_describe_then_status() {
    let contract = contract_with_history();
    insta::assert_snapshot!(
        contract.run(&["describe", "-m", "changed", "--at-op", "@"]), @"
    ------- stderr -------
    Working copy  (@) now at: rlvkpnrz cb5560e4 changed
    Parent commit (@-)      : qpvuntsm 8466042f first
    [EOF]
    ");
    insta::assert_snapshot!(contract.run(&["status"]), @"
    Working copy changes:
    A b.txt
    Working copy  (@) : rlvkpnrz cb5560e4 changed
    Parent commit (@-): qpvuntsm 8466042f first
    [EOF]
    ");
}

#[test]
fn test_at_operation_older_describe() {
    let contract = contract_with_history();
    insta::assert_snapshot!(
        contract.run(&["describe", "-m", "changed", "--at-op", "@-"]), @"");
}

#[test]
fn test_concurrent_operation_is_merged_by_next_command() {
    let mut contract = Contract::new();
    contract.write_and_run(&[("a.txt", "hello\n")], &["commit", "-m", "first"]);
    contract.run(&["describe", "-m", "second"]).success();

    // A command run on an older operation publishes next to the head (the
    // outcome is MERGED). As in stock jj, the next command merges the two
    // heads and says so.
    insta::assert_snapshot!(contract.run(&["--at-op", "@-", "describe", "-m", "concurrent"]), @"");
    insta::assert_snapshot!(contract.run(&["log", "--no-graph", "-r", "@", "-T", "description"]), @r"
    second
    [EOF]
    ------- stderr -------
    Concurrent modification detected, resolving automatically.
    [EOF]
    ");
    insta::assert_snapshot!(contract.run(&["op", "log", "-n", "4", "-T", "description ++ \"\\n\""]), @r"
    @    reconcile divergent operations
    ├─╮
    ○ │  describe commit 1793df28a8b339d00fe962b517ba8a40b49a6ec9
    │ ○  describe commit 1793df28a8b339d00fe962b517ba8a40b49a6ec9
    ├─╯
    ○  commit f9f80beda0a6d860a87e765b920e9b7a525f35f8
    [EOF]
    ");
}

/// Runs `future` on a runtime of its own. Dropping the runtime closes the
/// client's connections, which jj-daemon's graceful shutdown waits for.
fn block_on<F: Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(future)
}

#[test]
fn test_transaction_runs_at_most_once() {
    use jj_cli_lib::Client;
    use jj_cli_lib::recipes;
    use jj_daemon_api::v1alpha;

    let mut contract = Contract::new();
    contract.write_and_run(&[("a.txt", "hello\n")], &["commit", "-m", "first"]);
    let workspace = v1alpha::WorkspaceRef {
        repository_id: "repo-1".to_owned(),
        workspace_name: "default".to_owned(),
    };
    let client_root = contract.daemon_env.env_root().join("client");
    let link = client_root.join(".jj").join("daemon.sock");
    let connect = || async {
        let client = Client::connect(&link).await.unwrap();
        client.check_compatibility().await.unwrap();
        client
    };
    let op_count = |contract: &Contract| {
        contract
            .daemon_env
            .work_dir("client")
            .run_jj(["op", "log", "--no-graph", "-T", "\"x\""])
            .stdout
            .normalized()
            .len()
    };

    let spec = block_on(async {
        let client = connect().await;
        let invocation = client
            .resolve_invocation(v1alpha::ResolveInvocationRequest {
                cwd: Some(v1alpha::NativePath {
                    encoding: Some(v1alpha::native_path::Encoding::UnixBytes(
                        client_root.as_os_str().as_encoded_bytes().to_vec(),
                    )),
                }),
                workspace: Some(workspace.clone()),
                ..Default::default()
            })
            .await
            .unwrap();
        let context = recipes::Context {
            invocation: invocation.name,
            workspace: workspace.clone(),
            snapshot_policy: v1alpha::SnapshotPolicy::Auto,
            ignore_immutable: false,
            render: v1alpha::RenderOptions::default(),
        };
        recipes::describe(&context, &[], Some(&["once".to_owned()]))
    });
    let transaction_id = spec.transaction_id.clone();
    let ops_before = op_count(&contract);

    let (first, recorded) = block_on(async {
        let client = connect().await;
        let first = client
            .execute_transaction(spec.clone(), |_| unreachable!("no interaction"))
            .await
            .unwrap();
        let recorded = client
            .get_transaction(&transaction_id, &workspace)
            .await
            .unwrap();
        (first, recorded)
    });
    let first_transaction = first.transaction.clone().unwrap();
    assert_eq!(
        first_transaction.state(),
        v1alpha::TransactionState::Succeeded
    );
    assert_eq!(
        first.integration_outcome(),
        v1alpha::IntegrationOutcome::Accepted
    );
    assert_eq!(recorded, first_transaction);
    let ops_after = op_count(&contract);
    assert!(ops_after > ops_before);

    // The same transaction again gets the recorded result and runs nothing.
    let again = block_on(async {
        connect()
            .await
            .execute_transaction(spec.clone(), |_| unreachable!("no interaction"))
            .await
            .unwrap()
    });
    assert_eq!(again.transaction.unwrap(), first_transaction);
    assert_eq!(op_count(&contract), ops_after);

    // The record survives a jj-daemon restart.
    contract.daemon.stop();
    contract.daemon = Daemon::start(
        &contract.daemon.socket.clone(),
        &contract.daemon.registry.clone(),
    );
    let (after_restart, unknown) = block_on(async {
        let client = connect().await;
        (
            client
                .get_transaction(&transaction_id, &workspace)
                .await
                .unwrap(),
            client
                .get_transaction("never-sent", &workspace)
                .await
                .unwrap_err(),
        )
    });
    assert_eq!(after_restart, first_transaction);
    // A transaction jj-daemon never got wasn't applied.
    assert_eq!(unknown.reason().as_deref(), Some("TRANSACTION_NOT_FOUND"));
}

#[test]
fn test_two_clients() {
    // Demo 2, step 4: client B makes a change, and client A sees it.
    let mut contract = Contract::new();
    contract.write_and_run(&[("a.txt", "hello\n")], &["commit", "-m", "first"]);
    contract.add_second_workspace();

    insta::assert_snapshot!(contract.run_in("client-b", "repo-b", &["describe", "-m", "from B"]), @r"
    ------- stderr -------
    Working copy  (@) now at: pmmvwywv 5b04467b (empty) from B
    Parent commit (@-)      : zzzzzzzz 00000000 (empty) (no description set)
    [EOF]
    ");
    insta::assert_snapshot!(contract.run(&["log"]), @r"
    @  rlvkpnrz test.user@example.com 2001-02-02 21:05:08 default@ 1793df28
    │  (empty) (no description set)
    ○  qpvuntsm test.user@example.com 2001-02-02 21:05:08 8466042f
    │  first
    │ ○  pmmvwywv test.user@example.com 2001-02-02 21:05:10 b@ 5b04467b
    ├─╯  (empty) from B
    ◆  zzzzzzzz root() 00000000
    [EOF]
    ");
    insta::assert_snapshot!(contract.run(&["new", "-m", "from A"]), @r"
    ------- stderr -------
    Working copy  (@) now at: royxmykx 39e77684 (empty) from A
    Parent commit (@-)      : rlvkpnrz 1793df28 (empty) (no description set)
    [EOF]
    ");
    insta::assert_snapshot!(contract.run_in("client-b", "repo-b", &["log"]), @r"
    @  pmmvwywv test.user@example.com 2001-02-02 21:05:10 b@ 5b04467b
    │  (empty) from B
    │ ○  royxmykx test.user@example.com 2001-02-02 21:05:12 default@ 39e77684
    │ │  (empty) from A
    │ ○  rlvkpnrz test.user@example.com 2001-02-02 21:05:08 1793df28
    │ │  (empty) (no description set)
    │ ○  qpvuntsm test.user@example.com 2001-02-02 21:05:08 8466042f
    ├─╯  first
    ◆  zzzzzzzz root() 00000000
    [EOF]
    ");
}
