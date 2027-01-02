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

//! Contract tests of jj against jj-daemon: jj in a jj-daemon workspace must
//! behave exactly like stock jj.
//!
//! The differential method: the same commands run in two identical test
//! environments, through jj-daemon in one and as stock jj in the other. The
//! environments hand out the same randomness seeds and timestamps, so stdout,
//! stderr and the exit code must match byte for byte, including commit and
//! operation ids. jj-daemon runs in this process, so a test can stop and
//! restart it.

use std::collections::HashMap;
use std::os::unix::fs::PermissionsExt as _;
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
    /// Where jj-daemon records transactions: in the test's temporary
    /// directory, never in the user's state directory.
    ledger: PathBuf,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl Daemon {
    fn start(socket: &Path, registry: &Path, ledger: &Path) -> Self {
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let (socket_path, registry_path) = (socket.to_owned(), registry.to_owned());
        let ledger_dir = Some(ledger.to_owned());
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
            registry: registry.to_owned(),
            ledger: ledger.to_owned(),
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
    // First, so that jj-daemon stops before the environments delete their
    // directories (fields drop in order).
    daemon: Daemon,
    daemon_env: TestEnvironment,
    stock_env: TestEnvironment,
    // Short, so that the socket path fits in a sockaddr_un.
    _socket_dir: tempfile::TempDir,
}

impl Contract {
    fn new() -> Self {
        let mut daemon_env = TestEnvironment::default();
        let mut stock_env = TestEnvironment::default();
        // Show UTC times, as these snapshots predate jj-daemon rendering
        // `.local()` in the client's time zone;
        // `test_local_times_use_client_time_zone` covers that.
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
        let ledger = daemon_env.env_root().join("transactions");
        let daemon = Daemon::start(&socket, &registry, &ledger);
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
        self.run_in_configured("client", "repo", args, |cmd| cmd, normalize)
    }

    /// [`Self::run`], with the command configured by `configure` on both
    /// sides (for example, to give it stdin).
    #[track_caller]
    fn run_with(
        &self,
        args: &[&str],
        configure: impl Fn(&mut assert_cmd::Command) -> &mut assert_cmd::Command,
    ) -> CommandOutput {
        self.run_in_configured("client", "repo", args, configure, |text| text)
    }

    /// [`Self::run`] in the workspace `client_dir` on jj-daemon's side and
    /// `stock_dir` on the stock side.
    #[track_caller]
    fn run_in(&self, client_dir: &str, stock_dir: &str, args: &[&str]) -> CommandOutput {
        self.run_in_configured(client_dir, stock_dir, args, |cmd| cmd, |text| text)
    }

    /// [`Self::run_in`], with the command configured by `configure` and
    /// stderr normalized by `normalize` on both sides.
    #[track_caller]
    fn run_in_configured(
        &self,
        client_dir: &str,
        stock_dir: &str,
        args: &[&str],
        configure: impl Fn(&mut assert_cmd::Command) -> &mut assert_cmd::Command,
        normalize: impl Fn(String) -> String,
    ) -> CommandOutput {
        let daemon_output = self
            .daemon_env
            .work_dir(client_dir)
            .run_jj_with(|cmd| configure(cmd.args(args)))
            .normalize_stderr_with(&normalize);
        let stock_output = self
            .stock_env
            .work_dir(stock_dir)
            .run_jj_with(|cmd| configure(cmd.args(args)))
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

/// Output larger than gRPC's default 4 MiB message limit reaches the client
/// whole: jj-daemon sends rendered output in chunks.
#[test]
fn test_large_output() {
    let mut contract = Contract::new();
    let line = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcde\n";
    let big = line.repeat(6 * 1024 * 1024 / line.len());
    contract.write_and_run(
        &[("big.txt", &big)],
        &[
            "--config",
            "snapshot.max-new-file-size=16MiB",
            "commit",
            "-m",
            "big",
        ],
    );
    let output = contract.run(&["file", "show", "-r", "@-", "big.txt"]);
    assert_eq!(output.stdout.raw().len(), big.len());
    assert!(output.stdout.raw() == big);
}

#[test]
fn test_edit() {
    let mut contract = Contract::new();
    contract.write_and_run(&[("a.txt", "hello\n")], &["commit", "-m", "first"]);
    contract.run(&["describe", "-m", "second"]);
    // @ is described, so it stays when left.
    contract.run(&["edit", "@-"]);
    contract.run(&["log"]);
    contract.run(&["status"]);
    // Already editing it.
    contract.run(&["edit", "@"]);
    // The hidden -r form, and back to the child.
    contract.run(&["edit", "-r", "description(exact:'second\n')"]);
    // An empty undescribed @ is abandoned when left.
    contract.run(&["new"]);
    contract.run(&["edit", "@-"]);
    contract.run(&["log"]);
    contract.run(&["op", "log", "-n", "2"]);
    // Errors.
    contract.run(&["edit", "root()"]);
    contract.run(&["edit", "nonexistent"]);
    // Not checked: `jj edit all()`. jj-daemon's error for a revset that
    // resolves to several revisions lacks stock jj's hint listing them, as
    // for every command that takes one revision.
}

/// `jj new` onto revisions that resolve to nothing fails as in stock jj.
#[test]
fn test_revisions_that_resolve_to_nothing() {
    let contract = Contract::new();
    insta::assert_snapshot!(contract.run(&["new", "none()"]), @r"
    ------- stderr -------
    Error: No revisions found to use as parent
    [EOF]
    [exit status: 1]
    ");
    // Nothing changed, and one revision that resolves is enough.
    contract.run(&["op", "log", "-n", "1"]);
    contract.run(&["new", "none()", "root()"]);
    contract.run(&["log"]);
    // The other commands that take a revision fail as stock jj does too.
    contract.run(&["edit", "none()"]);
    contract.run(&["describe", "-m", "x", "none()"]);
}

/// `jj new A B` keeps the parents in the order of the arguments, as stock
/// jj does, whatever their order in the graph.
#[test]
fn test_new_keeps_argument_order() {
    let mut contract = Contract::new();
    contract.write_and_run(&[("a.txt", "a\n")], &["commit", "-m", "older"]);
    contract.write_and_run(&[("b.txt", "b\n")], &["commit", "-m", "newer"]);
    let parents = [
        "log",
        "-r",
        "@",
        "--no-graph",
        "-T",
        r#"parents.map(|c| c.description().first_line()).join(",") ++ "\n""#,
    ];
    contract.run(&["new", "description(exact:'older\n')", "@-"]);
    insta::assert_snapshot!(contract.run(&parents), @r"
    older,newer
    [EOF]
    ");
    contract.run(&[
        "new",
        "description(exact:'newer\n')",
        "description(exact:'older\n')",
    ]);
    insta::assert_snapshot!(contract.run(&parents), @r"
    newer,older
    [EOF]
    ");
    // A commit given twice is a parent once, where it first appears.
    contract.run(&[
        "new",
        "description(exact:'older\n')",
        "description(exact:'newer\n')",
        "description(exact:'older\n')",
    ]);
    contract.run(&parents);
    // An error in a later revision names that revision.
    contract.run(&["new", "@-", "nonexistent"]);
}

#[test]
fn test_commit() {
    let mut contract = Contract::new();
    contract.write_and_run(&[("a.txt", "hello\n")], &["describe", "-m", "draft"]);
    contract.both_run(&["bookmark", "create", "b", "-r", "@"]);
    // -m replaces the description; the bookmark stays where it was.
    contract.run(&["commit", "-m", "first"]);
    contract.run(&["log"]);
    contract.run(&["status"]);
    contract.run(&["op", "log", "-n", "1"]);
    // The same description: @ is rewritten all the same.
    contract.run(&["describe", "-m", "second"]);
    contract.run(&["commit", "-m", "second"]);
    // Several paragraphs, on an empty @.
    contract.run(&["commit", "-m", "third", "-m", "body"]);
    contract.run(&["log"]);
    // A child of @ that isn't @'s new child is rebased onto the commit.
    contract.both_run(&["new", "-m", "side", "--no-edit"]);
    contract.run(&["commit", "-m", "fourth"]);
    contract.run(&["log"]);
}

/// `jj commit` moves every workspace that edits `@` to the new commit, as
/// stock jj does.
#[test]
fn test_commit_moves_other_workspaces() {
    let mut contract = Contract::new();
    contract.write_and_run(&[("a.txt", "hello\n")], &["commit", "-m", "first"]);
    contract.add_second_workspace();
    contract.run_in("client-b", "repo-b", &["edit", "default@"]);
    contract.run(&["commit", "-m", "shared"]);
    contract.run(&["log"]);
}

#[test]
fn test_commit_with_editor() {
    let mut contract = Contract::new();
    contract.write_and_run(&[("a.txt", "hello\n")], &["describe", "-m", "old"]);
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
    contract.run(&["commit"]);
    let seen =
        |env: &TestEnvironment| std::fs::read_to_string(env.env_root().join("editor0")).unwrap();
    assert_eq!(seen(&contract.daemon_env), seen(&contract.stock_env));
    contract.run(&["log"]);
    // An empty message: a hint, as in stock jj.
    for script in &scripts {
        std::fs::write(script, "write\n").unwrap();
    }
    contract.write_and_run(&[("b.txt", "world\n")], &["status"]);
    contract.run(&["commit"]);
    contract.run(&["log"]);
    // The hint in colour, and not at all with --quiet.
    contract.write_and_run(&[("c.txt", "c\n")], &["status"]);
    contract.run(&["--color=always", "commit"]);
    contract.write_and_run(&[("d.txt", "d\n")], &["status"]);
    insta::assert_snapshot!(contract.run(&["--quiet", "commit"]), @"");
    // --editor without -m is the editor too.
    for script in &scripts {
        std::fs::write(script, "write\nwith --editor\n").unwrap();
    }
    contract.run(&["commit", "--editor"]);
    contract.run(&["log", "-r", "@-", "--no-graph", "-T", "description"]);
    // A failing editor fails the command, and nothing is committed.
    for script in &scripts {
        std::fs::write(script, "fail").unwrap();
    }
    let output = contract.run_normalized(&["commit"], |text| {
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
    contract.run(&["op", "log", "-n", "1"]);
}

/// Other forms of `jj commit` that behave as in stock jj.
#[test]
fn test_commit_forms() {
    let mut contract = Contract::new();
    contract.write_and_run(&[("a.txt", "hello\n")], &["describe", "-m", "draft"]);
    // An empty message.
    contract.run(&["commit", "-m", ""]);
    contract.run(&["log"]);
    // The default alias.
    contract.write_and_run(&[("b.txt", "b\n")], &["status"]);
    contract.run(&["ci", "-m", "via alias"]);
    contract.run(&["log", "-r", "@-", "--no-graph", "-T", "description"]);
    // An immutable @: stock jj commits it all the same.
    contract.write_and_run(&[("c.txt", "c\n")], &["status"]);
    contract.run(&[
        "--config",
        "revset-aliases.'immutable_heads()'='@'",
        "commit",
        "-m",
        "immutable",
    ]);
    contract.run(&["log"]);
}

/// `templates.commit_trailers` adds trailers on `jj commit`, `jj describe`
/// and `jj new -m`, as in stock jj, and not to an empty description.
#[test]
fn test_commit_trailers() {
    let mut contract = Contract::new();
    for env in [&contract.daemon_env, &contract.stock_env] {
        env.add_config(
            r#"templates.commit_trailers = '"Reviewed-by: " ++ author.email() ++ "\n"'"#,
        );
    }
    contract.write_and_run(&[("a.txt", "hello\n")], &["status"]);
    let descriptions = ["log", "--no-graph", "-T", r#"description ++ "--\n""#];
    contract.run(&["commit", "-m", "first"]);
    contract.run(&["commit", "-m", ""]);
    contract.run(&["describe", "-m", "described"]);
    contract.run(&["new", "-m", "new"]);
    // The trailer is not added twice.
    contract.run(&[
        "describe",
        "-m",
        "again\n\nReviewed-by: test.user@example.com",
    ]);
    insta::assert_snapshot!(contract.run(&descriptions), @r"
    again

    Reviewed-by: test.user@example.com
    --
    described

    Reviewed-by: test.user@example.com
    --
    --
    first

    Reviewed-by: test.user@example.com
    --
    --
    [EOF]
    ");
    // With the editor, the trailer is in the text the editor opens with.
    let scripts = [
        contract.daemon_env.set_up_fake_editor(),
        contract.stock_env.set_up_fake_editor(),
    ];
    for (script, env) in scripts
        .iter()
        .zip([&contract.daemon_env, &contract.stock_env])
    {
        let dump = env.env_root().join("editor0");
        std::fs::write(script, format!("dump {}", dump.display())).unwrap();
    }
    contract.run(&["commit"]);
    let seen =
        |env: &TestEnvironment| std::fs::read_to_string(env.env_root().join("editor0")).unwrap();
    assert_eq!(seen(&contract.daemon_env), seen(&contract.stock_env));
    contract.run(&["describe"]);
    assert_eq!(seen(&contract.daemon_env), seen(&contract.stock_env));
    insta::assert_snapshot!(seen(&contract.daemon_env), @r#"


    Reviewed-by: test.user@example.com

    JJ: Change ID: yostqsxw
    JJ:
    JJ: Lines starting with "JJ:" (like this one) will be removed.
    "#);
}

/// `experimental-advance-branches`: `jj commit` moves the enabled bookmarks
/// of `@-` to the commit, as in stock jj.
#[test]
fn test_commit_advances_bookmarks() {
    let mut contract = Contract::new();
    for env in [&contract.daemon_env, &contract.stock_env] {
        env.add_config(
            r#"
            [experimental-advance-branches]
            enabled-branches = ["*"]
            disabled-branches = ["stay"]
            "#,
        );
    }
    contract.write_and_run(&[("a.txt", "a\n")], &["commit", "-m", "first"]);
    contract.both_run(&["bookmark", "create", "-r", "@-", "move", "stay"]);
    contract.write_and_run(&[("b.txt", "b\n")], &["status"]);
    contract.run(&["commit", "-m", "second"]);
    contract.run(&["log"]);
}

/// An invalid `experimental-advance-branches` pattern fails `jj commit`
/// before the editor opens, as in stock jj, whether or not a bookmark is
/// enabled.
#[test]
fn test_commit_invalid_advance_branches_pattern() {
    let mut contract = Contract::new();
    contract.write_and_run(&[("a.txt", "a\n")], &["describe", "-m", "draft"]);
    let scripts = [
        contract.daemon_env.set_up_fake_editor(),
        contract.stock_env.set_up_fake_editor(),
    ];
    for (script, env) in scripts
        .iter()
        .zip([&contract.daemon_env, &contract.stock_env])
    {
        let dump = env.env_root().join("editor0");
        std::fs::write(script, format!("dump {}", dump.display())).unwrap();
    }
    for config in [
        "experimental-advance-branches.enabled-branches=['bad:x']",
        "experimental-advance-branches.disabled-branches=['bad:x']",
    ] {
        let output = contract.run(&["--config", config, "commit"]);
        assert!(!output.status.success(), "{output}");
        for env in [&contract.daemon_env, &contract.stock_env] {
            assert!(!env.env_root().join("editor0").exists());
        }
    }
}

/// `templates.new_description` describes the commit of `jj new` without
/// `-m`, as in stock jj, and then trailers are added.
#[test]
fn test_new_description_template() {
    let contract = Contract::new();
    for env in [&contract.daemon_env, &contract.stock_env] {
        env.add_config(r#"templates.new_description = '"Started as " ++ change_id.short()'"#);
    }
    let descriptions = ["log", "--no-graph", "-T", r#"description ++ "--\n""#];
    contract.run(&["new"]);
    contract.run(&["new", "-m", "given"]);
    for env in [&contract.daemon_env, &contract.stock_env] {
        env.add_config(
            r#"templates.commit_trailers = '"Reviewed-by: " ++ author.email() ++ "\n"'"#,
        );
    }
    contract.run(&["new"]);
    insta::assert_snapshot!(contract.run(&descriptions), @r"
    Started as zsuskulnrvyr

    Reviewed-by: test.user@example.com
    --
    given
    --
    Started as rlvkpnrzqnoo
    --
    --
    --
    [EOF]
    ");
}

/// `jj commit` leaves the new `@` undescribed, as stock jj does, even with
/// `templates.new_description` and `templates.commit_trailers` set.
#[test]
fn test_commit_ignores_new_description_template() {
    let mut contract = Contract::new();
    for env in [&contract.daemon_env, &contract.stock_env] {
        env.add_config(r#"templates.new_description = '"Started as " ++ change_id.short()'"#);
        env.add_config(
            r#"templates.commit_trailers = '"Reviewed-by: " ++ author.email() ++ "\n"'"#,
        );
    }
    contract.write_and_run(&[("a.txt", "a\n")], &["status"]);
    contract.run(&["commit", "-m", "first"]);
    insta::assert_snapshot!(
        contract.run(&["log", "--no-graph", "-T", r#"description ++ "--\n""#]),
        @r"
    --
    first

    Reviewed-by: test.user@example.com
    --
    --
    [EOF]
    "
    );
}

/// A wrongly typed `templates.commit_trailers` or `templates.new_description`
/// is a config error, as in stock jj.
#[test]
fn test_wrongly_typed_description_templates() {
    let contract = contract_with_history();
    insta::assert_snapshot!(
        contract.run(&["--config", "templates.commit_trailers=1", "describe", "-m", "x"]),
        @"
    ------- stderr -------
    Config error: Invalid type or value for templates.commit_trailers
    Caused by: invalid type: integer `1`, expected a string

    For help, see https://docs.jj-vcs.dev/latest/config/ or use `jj help -k config`.
    [EOF]
    [exit status: 1]
    "
    );
    insta::assert_snapshot!(
        contract.run(&["--config", "templates.new_description=1", "new"]),
        @"
    ------- stderr -------
    Config error: Invalid type or value for templates.new_description
    Caused by: invalid type: integer `1`, expected a string

    For help, see https://docs.jj-vcs.dev/latest/config/ or use `jj help -k config`.
    [EOF]
    [exit status: 1]
    "
    );
}

/// `jj describe -m ""` with a wrongly typed `templates.commit_trailers`
/// fails as in stock jj, which parses the trailers template before it
/// looks at the description.
#[test]
fn test_wrongly_typed_trailers_with_an_empty_description() {
    let contract = contract_with_history();
    let output = contract.run(&[
        "--config",
        "templates.commit_trailers=1",
        "describe",
        "-m",
        "",
    ]);
    assert!(!output.status.success(), "{output}");
}

/// Without a working-copy commit, `jj commit` fails as in stock jj.
#[test]
fn test_commit_without_working_copy() {
    let mut contract = Contract::new();
    contract.add_second_workspace();
    for (env, dir) in [
        (&contract.daemon_env, "backing-b"),
        (&contract.stock_env, "repo-b"),
    ] {
        env.work_dir(dir)
            .run_jj(["workspace", "forget", "default"])
            .success();
    }
    contract.run(&["commit", "-m", "x"]);
}

/// The forms of `jj commit` jj-daemon doesn't run yet fail clearly, and
/// change nothing.
#[test]
fn test_commit_refused_forms() {
    let mut contract = Contract::new();
    contract.write_and_run(&[("a.txt", "hello\n")], &["describe", "-m", "draft"]);
    let cases: &[(&[&str], &str)] = &[
        (&["commit", "-m", "x", "a.txt"], "commit PATHS"),
        (&["commit", "-i", "-m", "x"], "commit --interactive"),
        (&["commit", "--tool", "meld", "-m", "x"], "commit --tool"),
        (&["commit", "--editor", "-m", "x"], "commit --editor"),
    ];
    for (args, refused) in cases {
        let output = run_refused(&contract, args);
        assert_eq!(
            output.to_string(),
            format!(
                "------- stderr -------\nError: `jj {refused}` is not supported in jj-daemon \
                 workspaces yet\n[EOF]\n[exit status: 1]\n"
            ),
            "jj {args:?}"
        );
    }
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

    // jj-daemon goes away; a command started meanwhile waits for the new one,
    // as for a jj-daemon that is starting up. The new one listens about
    // 1.5 s later, as after a restart that waited for a request in flight:
    // beyond 1 s, within the 3 s jj gives it. The unit tests of
    // `after_failure` check the budgets.
    contract.daemon.stop();
    let socket = contract.daemon.socket.clone();
    let registry = contract.daemon.registry.clone();
    let ledger = contract.daemon.ledger.clone();
    let restart = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(1500));
        Daemon::start(&socket, &registry, &ledger)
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

#[test]
fn test_write_while_jj_daemon_restarts() {
    let mut contract = Contract::new();
    contract.write_and_run(&[("a.txt", "hello\n")], &["commit", "-m", "first"]);

    // A mutating command started while jj-daemon is away (300 ms)
    // is sent once it is back, and applied once: the output and the
    // operation log are stock jj's.
    contract.daemon.stop();
    let socket = contract.daemon.socket.clone();
    let registry = contract.daemon.registry.clone();
    let ledger = contract.daemon.ledger.clone();
    let restart = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(300));
        Daemon::start(&socket, &registry, &ledger)
    });
    let args = ["describe", "-m", "second"];
    let output = contract.daemon_env.work_dir("client").run_jj(args);
    contract.daemon = restart.join().unwrap();
    let stock_output = contract.stock_env.work_dir("repo").run_jj(args);
    assert_eq!(output.to_string(), stock_output.to_string());
    insta::assert_snapshot!(output, @r"
    ------- stderr -------
    Working copy  (@) now at: rlvkpnrz df05354a (empty) second
    Parent commit (@-)      : qpvuntsm 8466042f first
    [EOF]
    ");
    insta::assert_snapshot!(
        contract.run(&["op", "log", "--no-graph", "-T", "description ++ \"\\n\""]),
        @r"
    describe commit 1793df28a8b339d00fe962b517ba8a40b49a6ec9
    commit f9f80beda0a6d860a87e765b920e9b7a525f35f8
    snapshot working copy
    add workspace 'default'

    [EOF]
    "
    );
}

#[test]
fn test_records_stay_in_test_directory() {
    let mut contract = Contract::new();
    contract.write_and_run(&[("a.txt", "hello\n")], &["commit", "-m", "first"]);
    contract.run(&["describe", "-m", "second"]);
    // Again after a restart, which reads the records back.
    contract.daemon.stop();
    contract.daemon = Daemon::start(
        &contract.daemon.socket.clone(),
        &contract.daemon.registry.clone(),
        &contract.daemon.ledger.clone(),
    );
    contract.run(&["describe", "-m", "third"]);

    // The test's records are in its own ledger... A record is a `.toml` file;
    // the ledger's `lock` file is not one, and a jj-daemon the user runs has
    // one of its own in the user's ledger.
    let records: Vec<_> = std::fs::read_dir(&contract.daemon.ledger)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .filter(|name| Path::new(name).extension().is_some_and(|ext| ext == "toml"))
        .collect();
    assert!(
        records.len() >= 2,
        "records in the test's ledger: {records:?}"
    );
    // ...and none of them is in the user's state directory, where jj-daemon
    // records transactions unless told otherwise. Only this test's records
    // are looked for: a jj-daemon the user runs writes there too.
    let user_ledger = jj_daemon::registry::default_path()
        .parent()
        .unwrap()
        .join("transactions");
    let leaked: Vec<_> = records
        .iter()
        .map(|name| user_ledger.join(name))
        .filter(|path| path.exists())
        .collect();
    assert!(
        leaked.is_empty(),
        "records in the user's state directory: {leaked:?}"
    );
}

/// The exported span names the command, never its arguments.
#[cfg(feature = "otel")]
#[test]
fn test_exported_span_names_the_command() {
    let contract = Contract::new();
    let (endpoint, exports) = crate::test_daemon_workspace::fake_collector();
    // jj drops the span if the collector takes longer than half a second,
    // which can happen on a loaded machine: try a few times.
    let export = (0..5).find_map(|_| {
        let output = contract.daemon_env.work_dir("client").run_jj_with(|cmd| {
            cmd.args(["log", "-r", "description(needle)"])
                .env("OTEL_EXPORTER_OTLP_ENDPOINT", &endpoint)
        });
        assert!(output.status.success(), "{output}");
        exports.try_iter().next()
    });
    let (_, body) = export.expect("nothing was exported");
    let body = String::from_utf8_lossy(&body);
    // In protobuf, the attribute's value follows its name.
    let (_, value) = body.split_once("jj.command").expect("no jj.command");
    assert!(value.chars().take(8).collect::<String>().contains("log"));
    assert!(!body.contains("needle"));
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
fn test_error_log_revset_evaluation() {
    let contract = contract_with_history();
    // The revset parses and resolves, but evaluating it reads the contents of
    // `a.txt` in `first`, and that object is gone.
    for env in [&contract.daemon_env, &contract.stock_env] {
        let blob = find_file(env.env_root(), "013625030ba8dba906f756967f9e9ca394464a");
        std::fs::remove_file(blob).unwrap();
    }
    insta::assert_snapshot!(contract.run(&["log", "-r", r#"diff_lines("hello")"#]), @"
    ------- stderr -------
    Error: Unexpected error from commit backend
    Caused by: Object ce013625030ba8dba906f756967f9e9ca394464a of type file not found
    [EOF]
    [exit status: 1]
    ");
}

/// The only file named `name` under `dir`.
fn find_file(dir: &Path, name: &str) -> PathBuf {
    let mut found = vec![];
    let mut dirs = vec![dir.to_owned()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else if path.file_name().is_some_and(|file_name| file_name == name) {
                found.push(path);
            }
        }
    }
    assert_eq!(found.len(), 1, "{found:?}");
    found.pop().unwrap()
}

#[test]
fn test_error_describe_immutable_heads_evaluation() {
    let contract = contract_with_history();
    // `immutable_heads()` parses and resolves, but evaluating it reads the
    // contents of `a.txt` in `first`, and that object is gone.
    for env in [&contract.daemon_env, &contract.stock_env] {
        let blob = find_file(env.env_root(), "013625030ba8dba906f756967f9e9ca394464a");
        std::fs::remove_file(blob).unwrap();
    }
    let config = r#"revset-aliases."immutable_heads()"='diff_contains("hello")'"#;
    let args = ["--config", config, "describe", "-m", "changed"];
    // Stock jj prints warnings for templates that use the immutable set
    // before it fails, so only the error and the exit code are compared.
    let stock_output = contract.stock_env.work_dir("repo").run_jj(args);
    insta::assert_snapshot!(last_lines(&stock_output.to_string(), 4), @"
    Error: Unexpected error from commit backend
    Caused by: Object ce013625030ba8dba906f756967f9e9ca394464a of type file not found
    [EOF]
    [exit status: 1]
    ");
    insta::assert_snapshot!(contract.daemon_env.work_dir("client").run_jj(args), @"
    ------- stderr -------
    Error: Unexpected error from commit backend
    Caused by: Object ce013625030ba8dba906f756967f9e9ca394464a of type file not found
    [EOF]
    [exit status: 1]
    ");
    // Nothing was rewritten.
    insta::assert_snapshot!(contract.run(&["log", "--no-graph", "-r", "@", "-T", "description"]), @"
    second
    [EOF]
    ");
}

#[test]
fn test_describe_ignore_immutable_heads_evaluation() {
    let contract = contract_with_history();
    // As in the test above, the immutable set can't be evaluated. With
    // --ignore-immutable only root() is immutable, so the command succeeds,
    // as in stock jj.
    for env in [&contract.daemon_env, &contract.stock_env] {
        let blob = find_file(env.env_root(), "013625030ba8dba906f756967f9e9ca394464a");
        std::fs::remove_file(blob).unwrap();
    }
    let config = r#"revset-aliases."immutable_heads()"='diff_contains("hello")'"#;
    insta::assert_snapshot!(
        run_ignoring_stock_warnings(&contract, &["--ignore-immutable", "--config", config, "describe", "-m", "changed"]),
        @r"
    ------- stderr -------
    Working copy  (@) now at: rlvkpnrz cb5560e4 changed
    Parent commit (@-)      : qpvuntsm 8466042f first
    [EOF]
    ");
}

/// Runs `jj args` through jj-daemon and as stock jj, and checks that stock
/// jj's output ends with jj-daemon's. Stock jj prints warnings for templates
/// that use a broken immutable set first; jj-daemon doesn't yet.
#[track_caller]
fn run_ignoring_stock_warnings(contract: &Contract, args: &[&str]) -> CommandOutput {
    let daemon = contract.daemon_env.work_dir("client").run_jj(args);
    let stock = contract.stock_env.work_dir("repo").run_jj(args);
    let daemon_text = daemon.to_string();
    let body = daemon_text
        .strip_prefix("------- stderr -------\n")
        .unwrap_or(&daemon_text);
    assert!(
        stock.to_string().ends_with(body),
        "jj {args:?}: jj-daemon:\n{daemon_text}\nstock jj:\n{stock}"
    );
    daemon
}

#[test]
fn test_immutable_heads_missing_symbol() {
    let contract = contract_with_history();
    let config = r#"revset-aliases."immutable_heads()"="missing""#;
    // A rewrite fails with stock jj's config error.
    insta::assert_snapshot!(
        run_ignoring_stock_warnings(&contract, &["--config", config, "describe", "-m", "changed"]),
        @r"
    ------- stderr -------
    Config error: Invalid `revset-aliases.immutable_heads()`
    Caused by: Revision `missing` doesn't exist
    For help, see https://docs.jj-vcs.dev/latest/config/ or use `jj help -k config`.
    [EOF]
    [exit status: 1]
    ");
    // So does a command that rewrites nothing: stock jj resolves the set at
    // the end of every transaction.
    insta::assert_snapshot!(
        run_ignoring_stock_warnings(&contract, &["--config", config, "new"]),
        @r"
    ------- stderr -------
    Config error: Invalid `revset-aliases.immutable_heads()`
    Caused by: Revision `missing` doesn't exist
    For help, see https://docs.jj-vcs.dev/latest/config/ or use `jj help -k config`.
    [EOF]
    [exit status: 1]
    ");
    // With --ignore-immutable, only root() is immutable: both succeed.
    insta::assert_snapshot!(
        run_ignoring_stock_warnings(&contract, &["--ignore-immutable", "--config", config, "new"]),
        @r"
    ------- stderr -------
    Working copy  (@) now at: royxmykx ffb0e25e (empty) (no description set)
    Parent commit (@-)      : rlvkpnrz e7da1c3c second
    [EOF]
    ");
}

#[test]
fn test_ignore_immutable_working_copy_stays() {
    let contract = contract_with_history();
    // `@` is immutable, but --ignore-immutable rewrites it in place, without
    // starting a new working-copy commit, as in stock jj.
    let config = r#"revset-aliases."immutable_heads()"="@""#;
    insta::assert_snapshot!(
        contract.run(&["--ignore-immutable", "--config", config, "describe", "-m", "changed"]),
        @r"
    ------- stderr -------
    Working copy  (@) now at: rlvkpnrz cb5560e4 changed
    Parent commit (@-)      : qpvuntsm 8466042f first
    [EOF]
    ");
}

#[test]
fn test_error_describe_immutable() {
    let contract = contract_with_history();
    // `first` is immutable: jj-daemon fails with stock jj's error and hints.
    let config = r#"revset-aliases."immutable_heads()"="@-""#;
    insta::assert_snapshot!(
        contract.run(&["--config", config, "describe", "-m", "changed", "@-"]),
        @r#"
    ------- stderr -------
    Error: Commit 8466042fe903 is immutable
    Hint: Could not modify commit: qpvuntsm 8466042f first
    Hint: Immutable commits are used to protect shared history.
    Hint: For more information, see:
          - https://docs.jj-vcs.dev/latest/config/#set-of-immutable-commits
          - `jj help -k config`, "Set of immutable commits"
    Hint: This operation would rewrite 1 immutable commits.
    [EOF]
    [exit status: 1]
    "#);
}

#[test]
fn test_error_describe_immutable_with_descendants() {
    let contract = contract_with_history();
    // Rewriting `first` would also rewrite `second`, which is immutable too:
    // the hint counts both, as stock jj's does.
    let config = r#"revset-aliases."immutable_heads()"="@""#;
    insta::assert_snapshot!(
        last_lines(&contract.run(&["--config", config, "describe", "-m", "changed", "@-"]).to_string(), 3),
        @"
    Hint: This operation would rewrite 2 immutable commits.
    [EOF]
    [exit status: 1]
    ");
}

#[test]
fn test_error_describe_immutable_with_a_broken_summary_template() {
    let contract = contract_with_history();
    // Stock jj renders the immutable commit's summary for its hint, so a
    // template that doesn't parse fails the command with its own error.
    let immutable = r#"revset-aliases."immutable_heads()"="@-""#;
    let template = r#"templates.commit_summary="nonexistent_keyword""#;
    insta::assert_snapshot!(
        contract.run(&["--config", immutable, "--config", template, "describe", "-m", "changed", "@-"]),
        @"
    ------- stderr -------
    Error: Failed to parse template: Keyword `nonexistent_keyword` doesn't exist
    Caused by:  --> 1:1
      |
    1 | nonexistent_keyword
      | ^-----------------^
      |
      = Keyword `nonexistent_keyword` doesn't exist
    [EOF]
    [exit status: 1]
    ");
}

#[test]
fn test_error_describe_editor_immutable() {
    let mut contract = contract_with_history();
    // As above, with the description from the editor. Stock jj checks the
    // commit before it opens the editor, so the editor never runs.
    let scripts = [
        contract.daemon_env.set_up_fake_editor(),
        contract.stock_env.set_up_fake_editor(),
    ];
    for script in scripts {
        std::fs::write(script, "write\nchanged").unwrap();
    }
    let config = r#"revset-aliases."immutable_heads()"="@-""#;
    insta::assert_snapshot!(
        contract.run(&["--config", config, "describe", "@-"]),
        @r#"
    ------- stderr -------
    Error: Commit 8466042fe903 is immutable
    Hint: Could not modify commit: qpvuntsm 8466042f first
    Hint: Immutable commits are used to protect shared history.
    Hint: For more information, see:
          - https://docs.jj-vcs.dev/latest/config/#set-of-immutable-commits
          - `jj help -k config`, "Set of immutable commits"
    Hint: This operation would rewrite 1 immutable commits.
    [EOF]
    [exit status: 1]
    "#);
}

/// With colour on, the hint's commit summary is coloured as in stock jj:
/// jj-daemon sends the hint with its labels, and jj colours them.
#[test]
fn test_error_describe_immutable_in_colour() {
    let contract = contract_with_history();
    let config = r#"revset-aliases."immutable_heads()"="@-""#;
    insta::assert_snapshot!(
        contract.run(&["--color=always", "--config", config, "describe", "-m", "changed", "@-"]), @r#"
    ------- stderr -------
    [1m[38;5;1mError: [39mCommit 8466042fe903 is immutable[0m
    [1m[38;5;6mHint: [0m[39mCould not modify commit: [1m[38;5;5mq[0m[38;5;8mpvuntsm[39m [1m[38;5;4m8[0m[38;5;8m466042f[39m first[39m
    [1m[38;5;6mHint: [0m[39mImmutable commits are used to protect shared history.[39m
    [1m[38;5;6mHint: [0m[39mFor more information, see:[39m
    [39m      - https://docs.jj-vcs.dev/latest/config/#set-of-immutable-commits[39m
    [39m      - `jj help -k config`, "Set of immutable commits"[39m
    [1m[38;5;6mHint: [0m[39mThis operation would rewrite 1 immutable commits.[39m
    [EOF]
    [exit status: 1]
    "#);
}

/// The user's `colors` reach what jj prints itself: an error's heading and
/// its hints are coloured as in stock jj, whether the colours come from a
/// config file or from `--config`, and a rule set in a file merges with
/// jj's default for the same labels.
#[test]
fn test_error_describe_immutable_in_user_colours() {
    let contract = contract_with_history();
    for env in [&contract.daemon_env, &contract.stock_env] {
        env.add_config(
            r#"
            colors."error heading" = { fg = "yellow", bold = false }
            colors.hint = { underline = true }
            "#,
        );
    }
    let immutable = r#"revset-aliases."immutable_heads()"="@-""#;
    let prefix = r#"colors."commit_id prefix"="green""#;
    insta::assert_snapshot!(contract.run(&[
        "--color=always", "--config", immutable, "--config", prefix, "describe", "-m", "changed",
        "@-",
    ]), @r#"
    ------- stderr -------
    [0m[38;5;3mError: [1m[39mCommit 8466042fe903 is immutable[0m
    [1m[4m[38;5;6mHint: [0m[4m[39mCould not modify commit: [1m[38;5;5mq[0m[4m[38;5;8mpvuntsm[39m [1m[38;5;2m8[0m[4m[38;5;8m466042f[39m first[24m[39m
    [1m[4m[38;5;6mHint: [0m[4m[39mImmutable commits are used to protect shared history.[24m[39m
    [1m[4m[38;5;6mHint: [0m[4m[39mFor more information, see:[24m[39m
    [4m[39m      - https://docs.jj-vcs.dev/latest/config/#set-of-immutable-commits[24m[39m
    [4m[39m      - `jj help -k config`, "Set of immutable commits"[24m[39m
    [1m[4m[38;5;6mHint: [0m[4m[39mThis operation would rewrite 1 immutable commits.[24m[39m
    [EOF]
    [exit status: 1]
    "#);
}

/// A hint with a huge commit summary (2.2 MB, over half the client's
/// message size limit) is still refused as in stock jj: jj-daemon then sends
/// it only as plain text, not twice.
#[test]
fn test_error_describe_immutable_with_a_huge_summary() {
    let contract = contract_with_history();
    let description = format!("{}\n", "x".repeat(2_200_000));
    for (env, dir) in [
        (&contract.daemon_env, "backing"),
        (&contract.stock_env, "repo"),
    ] {
        env.work_dir(dir)
            .run_jj_with(|cmd| {
                cmd.args(["describe", "--stdin", "@-"])
                    .write_stdin(description.clone())
            })
            .success();
    }
    let immutable = r#"revset-aliases."immutable_heads()"="@-""#;
    let template = r#"templates.commit_summary="description""#;
    let args = [
        "--config", immutable, "--config", template, "describe", "-m", "changed", "@-",
    ];
    let daemon_output = contract.daemon_env.work_dir("client").run_jj(args);
    let stock_output = contract.stock_env.work_dir("repo").run_jj(args);
    assert_eq!(daemon_output.status.code(), Some(1));
    assert_eq!(daemon_output.status.code(), stock_output.status.code());
    assert!(
        daemon_output.stderr.raw() == stock_output.stderr.raw(),
        "stderr differs from stock jj: {} bytes, stock {} bytes",
        daemon_output.stderr.raw().len(),
        stock_output.stderr.raw().len()
    );
}

/// The same refusal with a 5 MB description: the response is over tonic's
/// default 4 MiB message limit, which jj no longer applies to jj-daemon's
/// responses, so jj prints stock jj's refusal, not a lost connection.
#[test]
fn test_error_describe_immutable_over_the_message_limit() {
    let contract = contract_with_history();
    let description = format!("{}\n", "x".repeat(5_000_000));
    for (env, dir) in [
        (&contract.daemon_env, "backing"),
        (&contract.stock_env, "repo"),
    ] {
        env.work_dir(dir)
            .run_jj_with(|cmd| {
                cmd.args(["describe", "--stdin", "@-"])
                    .write_stdin(description.clone())
            })
            .success();
    }
    let immutable = r#"revset-aliases."immutable_heads()"="@-""#;
    let template = r#"templates.commit_summary="description""#;
    let args = [
        "--config", immutable, "--config", template, "describe", "-m", "changed", "@-",
    ];
    let daemon_output = contract.daemon_env.work_dir("client").run_jj(args);
    let stock_output = contract.stock_env.work_dir("repo").run_jj(args);
    assert_eq!(daemon_output.status.code(), Some(1));
    assert_eq!(daemon_output.status.code(), stock_output.status.code());
    assert!(
        daemon_output.stderr.raw() == stock_output.stderr.raw(),
        "stderr differs from stock jj: {} bytes, stock {} bytes",
        daemon_output.stderr.raw().len(),
        stock_output.stderr.raw().len()
    );
}

/// Little text under large labels: 30,000 summary lines, each in a long
/// label. The labels would push the response over the client's limit, so
/// jj-daemon sends the hint as plain text, and the refusal is stock jj's.
#[test]
fn test_error_describe_immutable_with_many_labelled_lines() {
    let contract = contract_with_history();
    let description = "x\n".repeat(30_000);
    for (env, dir) in [
        (&contract.daemon_env, "backing"),
        (&contract.stock_env, "repo"),
    ] {
        env.work_dir(dir)
            .run_jj_with(|cmd| {
                cmd.args(["describe", "--stdin", "@-"])
                    .write_stdin(description.clone())
            })
            .success();
    }
    let label = "l".repeat(150);
    let immutable = r#"revset-aliases."immutable_heads()"="@-""#;
    let template =
        format!(r#"templates.commit_summary='description.lines().map(|l| label("{label}", l))'"#);
    let args = [
        "--config", immutable, "--config", &template, "describe", "-m", "changed", "@-",
    ];
    let daemon_output = contract.daemon_env.work_dir("client").run_jj(args);
    let stock_output = contract.stock_env.work_dir("repo").run_jj(args);
    assert_eq!(daemon_output.status.code(), Some(1));
    assert!(
        daemon_output.stderr.raw() == stock_output.stderr.raw(),
        "stderr differs from stock jj: {} bytes, stock {} bytes",
        daemon_output.stderr.raw().len(),
        stock_output.stderr.raw().len()
    );
}

/// A commit summary with control characters, a hyperlink whose URL is
/// repository data, and a multi-line summary, in every colour mode: the
/// client's stderr is stock jj's, byte for byte.
#[test]
fn test_error_describe_immutable_hint_escapes_match_stock() {
    let contract = contract_with_history();
    let description = "evil \x1b]0;pwned\x07 \x1b[31mred\x1b[0m end  \nsecond line\n";
    for (env, dir) in [
        (&contract.daemon_env, "backing"),
        (&contract.stock_env, "repo"),
    ] {
        env.work_dir(dir)
            .run_jj_with(|cmd| {
                cmd.args(["describe", "--stdin", "@-"])
                    .write_stdin(description.to_owned())
            })
            .success();
    }
    let immutable = r#"revset-aliases."immutable_heads()"="@-""#;
    for template in [
        r#"templates.commit_summary='label("commit", description)'"#,
        r#"templates.commit_summary='hyperlink(description.first_line(), label("commit_id", "link")) ++ " " ++ description'"#,
    ] {
        for color in ["--color=always", "--color=never", "--color=debug"] {
            let args = [
                color, "--config", immutable, "--config", template, "describe", "-m", "changed",
                "@-",
            ];
            let daemon_output = contract.daemon_env.work_dir("client").run_jj(args);
            let stock_output = contract.stock_env.work_dir("repo").run_jj(args);
            assert_eq!(daemon_output.status.code(), Some(1));
            assert_eq!(
                daemon_output.stderr.raw(),
                stock_output.stderr.raw(),
                "{color} {template}"
            );
        }
    }
}

#[test]
fn test_signing_program_gets_the_clients_environment() {
    let mut contract = contract_with_history();
    // A gpg that writes down its environment in $GNUPGHOME and gives a fixed
    // signature, so that the signed commit is the same with both.
    for env in [&mut contract.daemon_env, &mut contract.stock_env] {
        let gnupghome = env.env_root().join("gnupg");
        std::fs::create_dir(&gnupghome).unwrap();
        let program = env.env_root().join("fake-gpg");
        std::fs::write(
            &program,
            "#!/bin/sh\nenv > \"$GNUPGHOME/env\"\ncat > /dev/null\nprintf -- '-----BEGIN PGP \
             SIGNATURE-----\\nfake\\n-----END PGP SIGNATURE-----\\n'\n",
        )
        .unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
        env.add_env_var("GNUPGHOME", gnupghome.to_str().unwrap());
        env.add_env_var("SSH_AUTH_SOCK", "/run/user/agent.sock");
        // What a passphrase prompt needs to reach the user.
        env.add_env_var("TERM", "xterm-256color");
        env.add_env_var("DISPLAY", ":7");
        env.add_env_var("XAUTHORITY", "/home/u/.Xauthority");
        env.add_env_var("WAYLAND_DISPLAY", "wayland-7");
        env.add_config(format!(
            "signing.behavior = 'own'\nsigning.backend = 'gpg'\nsigning.backends.gpg.program = {}",
            toml_edit::Value::from(program.to_str().unwrap())
        ));
    }
    // jj-daemon signs the commit as stock jj does: same output, same ids.
    insta::assert_snapshot!(contract.run(&["describe", "-m", "signed"]), @"
    ------- stderr -------
    Working copy  (@) now at: rlvkpnrz 79beaa6c signed
    Parent commit (@-)      : qpvuntsm 8466042f first
    [EOF]
    ");
    // The program got the client's forwarded environment, and nothing of
    // jj-daemon's own (the test process's, e.g. CARGO_*).
    let seen = std::fs::read_to_string(contract.daemon_env.env_root().join("gnupg/env")).unwrap();
    let keys: Vec<&str> = seen
        .lines()
        .filter_map(|line| line.split_once('=').map(|(key, _)| key))
        .collect();
    assert!(
        seen.contains("SSH_AUTH_SOCK=/run/user/agent.sock\n"),
        "{seen}"
    );
    assert!(keys.contains(&"GNUPGHOME"), "{seen}");
    for variable in [
        "TERM=xterm-256color",
        "DISPLAY=:7",
        "XAUTHORITY=/home/u/.Xauthority",
        "WAYLAND_DISPLAY=wayland-7",
    ] {
        assert!(seen.contains(&format!("{variable}\n")), "{seen}");
    }
    for key in &keys {
        // `sh` sets PWD, SHLVL and `_` itself.
        assert!(
            jj_daemon_api::environment_key_allowed(key) || ["PWD", "SHLVL", "_"].contains(key),
            "{key} is not forwarded by jj: {seen}"
        );
    }
}

/// Serving jj-daemon isolates its process: a program that jj-lib starts
/// outside a client's environment gets an empty one, never jj-daemon's own
/// (here the test process's), which may hold jj-daemon's credentials.
#[test]
fn test_programs_outside_a_command_get_no_daemon_environment() {
    let dir = tempfile::Builder::new()
        .prefix("jjd-")
        .tempdir_in("/tmp")
        .unwrap();
    let _daemon = Daemon::start(
        &dir.path().join("run").join("daemon.sock"),
        &dir.path().join("workspaces.toml"),
        &dir.path().join("transactions"),
    );
    let mut command = std::process::Command::new("/usr/bin/env");
    jj_lib::subprocess_env::apply(&mut command);
    let output = command.output().unwrap();
    assert!(output.status.success(), "{output:?}");
    assert_eq!(String::from_utf8_lossy(&output.stdout), "");
}

fn last_lines(text: &str, count: usize) -> String {
    let lines: Vec<_> = text.lines().collect();
    lines[lines.len().saturating_sub(count)..].join("\n")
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
    // The next command builds on the conflicted merge, and both record the
    // same operations.
    insta::assert_snapshot!(contract.run(&["new", "-m", "next"]), @r"
    ------- stderr -------
    Working copy  (@) now at: vruxwmqv b576d840 (conflict) (empty) next
    Parent commit (@-)      : royxmykx ce6bcfd8 (conflict) (empty) merge
    Warning: There are unresolved conflicts at these paths:
    a.txt    2-sided conflict
    [EOF]
    ");
    insta::assert_snapshot!(contract.run(&["log", "-r", "@-", "--no-graph", "-T", "conflict"]), @"true[EOF]");
    insta::assert_snapshot!(contract.run(&["op", "log", "-n", "4", "-T", "description ++ \"\\n\""]), @r"
    @  new empty commit
    ○  new empty commit
    ○  snapshot working copy
    ○  new empty commit
    [EOF]
    ");
    // The full entry too: its command arguments, user and time.
    insta::assert_snapshot!(contract.run(&["op", "log", "-n", "1"]), @r"
    @  b7408777fee6 test-username@host.example.com default@ 2001-02-03 04:05:14.000 +07:00 - 2001-02-03 04:05:14.000 +07:00
    │  new empty commit
    │  args: jj new -m next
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
    // The next plain command sees both heads and merges them, as in stock
    // jj, and both record the same operations.
    insta::assert_snapshot!(contract.run(&["status"]), @r"
    Working copy changes:
    A b.txt
    Working copy  (@) : rlvkpnrz/1 e7da1c3c (divergent) second
    Parent commit (@-): qpvuntsm 8466042f first
    [EOF]
    ------- stderr -------
    Concurrent modification detected, resolving automatically.
    [EOF]
    ");
    insta::assert_snapshot!(contract.run(&["op", "log", "-n", "4", "-T", "description ++ \"\\n\""]), @r"
    @    reconcile divergent operations
    ├─╮
    ○ │  describe commit d2e5bfbe0f03b7c43fdfbd3914f19a201af65813
    │ ○  describe commit d2e5bfbe0f03b7c43fdfbd3914f19a201af65813
    ├─╯
    ○  snapshot working copy
    [EOF]
    ");
    // The full entry of the reconcile too: its command arguments, user and
    // time.
    insta::assert_snapshot!(contract.run(&["op", "log", "-n", "1"]), @r"
    @    9e0a49fec4e2 test-username@host.example.com default@ 2001-02-03 04:05:11.000 +07:00 - 2001-02-03 04:05:11.000 +07:00
    ├─╮  reconcile divergent operations
    │ │  args: jj status
    [EOF]
    ");
}

#[test]
fn test_operation_on_older_head_is_merged_by_next_command() {
    let mut contract = Contract::new();
    contract.write_and_run(&[("a.txt", "hello\n")], &["commit", "-m", "first"]);
    contract.run(&["describe", "-m", "second"]).success();

    // A command run on an older operation publishes next to the head:
    // nothing merges during the publish. As in stock jj, the next command
    // merges the two heads and says so.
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

#[test]
fn test_error_at_operation_resolves_to_more_than_one() {
    let mut contract = Contract::new();
    contract.write_and_run(&[("a.txt", "hello\n")], &["commit", "-m", "first"]);
    contract.run(&["describe", "-m", "second"]).success();
    contract
        .run(&["--at-op", "@-", "describe", "-m", "concurrent"])
        .success();
    contract
        .run(&["log", "-r", "@", "-T", "description"])
        .success();
    // The merge operation has two parents, so `@-` is two operations:
    // jj-daemon fails with stock jj's hint, which names both.
    insta::assert_snapshot!(contract.run(&["--at-op", "@-", "describe", "-m", "x"]), @r#"
    ------- stderr -------
    Error: The "@-" expression resolved to more than one operation
    Hint: Try specifying one of the operations by ID: 0199b57a2da4, f53a03e6ec67
    [EOF]
    [exit status: 1]
    "#);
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
    use jj_cli_lib::recipes;
    use jj_daemon_api::v1alpha;

    let mut contract = Contract::new();
    contract.write_and_run(&[("a.txt", "hello\n")], &["commit", "-m", "first"]);
    let client_root = contract.daemon_env.env_root().join("client");
    let connect = || connect(&client_root);
    // Counted by stock jj in the backing repository, not through jj-daemon.
    let op_count = |contract: &Contract| {
        contract
            .daemon_env
            .work_dir("backing")
            .run_jj([
                "op",
                "log",
                "--ignore-working-copy",
                "--no-graph",
                "-T",
                "\"x\"",
            ])
            .stdout
            .normalized()
            .len()
    };

    let spec = block_on(async {
        let client = connect().await;
        let context = resolve(&client_root, &client).await;
        recipes::describe(&context, &[], Some(&["once".to_owned()]))
    });
    let workspace = v1alpha::WorkspaceRef {
        repository_id: "repo-1".to_owned(),
        workspace_name: "default".to_owned(),
    };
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
    // One command, one operation.
    assert_eq!(ops_after, ops_before + 1);

    // The same transaction again gets the recorded result and runs nothing.
    let again = block_on(async {
        connect()
            .await
            .execute_transaction(spec.clone(), |_| unreachable!("no interaction"))
            .await
            .unwrap()
    });
    assert_eq!(again, first);
    assert_eq!(op_count(&contract), ops_after);

    // The record survives a jj-daemon restart.
    contract.daemon.stop();
    contract.daemon = Daemon::start(
        &contract.daemon.socket.clone(),
        &contract.daemon.registry.clone(),
        &contract.daemon.ledger.clone(),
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
    assert_eq!(
        unknown.reason().as_deref(),
        Some(jj_daemon_api::reason::TRANSACTION_NOT_FOUND)
    );
}

/// A client of the jj-daemon workspace at `client_root`, connected and
/// checked.
async fn connect(client_root: &Path) -> jj_cli_lib::Client {
    let link = client_root.join(".jj").join("daemon.sock");
    let client = jj_cli_lib::Client::connect(&link).await.unwrap();
    client.check_compatibility().await.unwrap();
    client
}

/// The context of a command run in the jj-daemon workspace at
/// `client_root`.
async fn resolve(client_root: &Path, client: &jj_cli_lib::Client) -> jj_cli_lib::recipes::Context {
    use jj_daemon_api::v1alpha;
    let workspace = v1alpha::WorkspaceRef {
        repository_id: "repo-1".to_owned(),
        workspace_name: "default".to_owned(),
    };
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
    jj_cli_lib::recipes::Context {
        invocation: invocation.name,
        workspace,
        snapshot_policy: jj_daemon_api::v1alpha::SnapshotPolicy::Auto,
        ignore_immutable: false,
        render: v1alpha::RenderOptions::default(),
    }
}

#[test]
fn test_error_workspace_not_served() {
    let contract = Contract::new();
    // The client's identity names a workspace this jj-daemon doesn't serve,
    // as after the workspace was removed from jj-daemon's registry.
    let client_root = contract.daemon_env.env_root().join("client");
    std::fs::write(
        client_root
            .join(".jj")
            .join("working_copy")
            .join("workspace"),
        "repository_id = \"repo-1\"\nworkspace_name = \"elsewhere\"\n",
    )
    .unwrap();
    // A user error (exit code 1), not retried: jj answers at once, and
    // nothing changes.
    for args in [&["log"][..], &["describe", "-m", "changed"]] {
        let start = Instant::now();
        let output = run_refused(&contract, args);
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "{args:?} was retried"
        );
        insta::allow_duplicates! {
            insta::assert_snapshot!(output, @"
            ------- stderr -------
            Error: This jj-daemon doesn't serve workspace elsewhere of repository repo-1
            [EOF]
            [exit status: 1]
            ");
        }
    }
}

#[test]
fn test_error_workspace_mismatch() {
    use jj_cli_lib::recipes;
    use jj_daemon_api::v1alpha;

    let contract = Contract::new();
    let client_root = contract.daemon_env.env_root().join("client");
    let backing = contract.daemon_env.work_dir("backing");
    let before = backing.current_operation_id();
    // An invocation resolved for one workspace, used for another: jj
    // never does this, so only a client of its own can.
    let (query, transaction) = block_on(async {
        let client = connect(&client_root).await;
        let mut context = resolve(&client_root, &client).await;
        context.workspace = v1alpha::WorkspaceRef {
            repository_id: "repo-1".to_owned(),
            workspace_name: "other".to_owned(),
        };
        let query = client
            .run_query(recipes::status(&context), |_| Ok(()))
            .await
            .unwrap_err();
        let transaction = client
            .execute_transaction(
                recipes::describe(&context, &[], Some(&["changed".to_owned()])),
                |_| panic!("asked for an interaction"),
            )
            .await
            .unwrap_err();
        (query, transaction)
    });
    for err in [query, transaction] {
        let jj_cli_lib::ClientError::Status(status) = &err else {
            panic!("{err:?}");
        };
        assert_eq!(status.code(), tonic::Code::InvalidArgument, "{status:?}");
        assert_eq!(
            err.reason().as_deref(),
            Some(jj_daemon_api::reason::WORKSPACE_MISMATCH)
        );
        assert!(
            status
                .message()
                .starts_with("The request is not for the workspace of invocation "),
            "{status:?}"
        );
        assert!(
            status
                .message()
                .ends_with("(workspace default of repository repo-1)"),
            "{status:?}"
        );
    }
    assert_eq!(backing.current_operation_id(), before);
}

#[test]
fn test_concurrent_transactions_are_accepted() {
    use jj_cli_lib::recipes;
    use jj_daemon_api::v1alpha;

    let mut contract = Contract::new();
    contract.write_and_run(&[("a.txt", "hello\n")], &["commit", "-m", "first"]);
    let client_root = contract.daemon_env.env_root().join("client");

    // Transaction A waits in the editor while transaction B runs and is
    // published: two transactions on one workspace at once. Neither waits
    // for the other, and both are ACCEPTED.
    let (a, b) = block_on(async {
        let client = connect(&client_root).await;
        let context = resolve(&client_root, &client).await;
        let mut b = None;
        let a = client
            .execute_transaction(recipes::describe(&context, &[], None), |request| {
                assert!(matches!(
                    request.kind,
                    Some(v1alpha::interaction_request::Kind::EditText(_))
                ));
                // B runs from another thread, with its own connection, while
                // jj-daemon waits for A's answer.
                b = Some(
                    std::thread::scope(|scope| {
                        scope
                            .spawn(|| {
                                block_on(async {
                                    let client = connect(&client_root).await;
                                    let context = resolve(&client_root, &client).await;
                                    let spec = recipes::describe(
                                        &context,
                                        &["@-".to_owned()],
                                        Some(&["from B".to_owned()]),
                                    );
                                    // If B waited for A, the test would hang
                                    // instead of failing.
                                    tokio::time::timeout(
                                        Duration::from_secs(30),
                                        client.execute_transaction(spec, |_| unreachable!()),
                                    )
                                    .await
                                    .expect("B waited for A")
                                })
                            })
                            .join()
                            .unwrap()
                    })
                    .unwrap(),
                );
                Ok(v1alpha::interaction_result::Result::Text(
                    "from A\n".to_owned(),
                ))
            })
            .await
            .unwrap();
        (a, b.unwrap())
    });
    for result in [&a, &b] {
        assert_eq!(
            result.transaction.as_ref().unwrap().state(),
            v1alpha::TransactionState::Succeeded
        );
        assert_eq!(
            result.integration_outcome(),
            v1alpha::IntegrationOutcome::Accepted
        );
    }

    // Two heads: the next command merges them, as in stock jj.
    let output =
        contract
            .daemon_env
            .work_dir("client")
            .run_jj(["log", "--no-graph", "-T", "description"]);
    insta::assert_snapshot!(output, @r"
    from A
    from B
    [EOF]
    ------- stderr -------
    Concurrent modification detected, resolving automatically.
    Rebased 1 descendant commits onto commits rewritten by other operation.
    [EOF]
    ");
    // Both operations are in the operation log, and the merge after them.
    let output = contract.daemon_env.work_dir("client").run_jj([
        "op",
        "log",
        "--no-graph",
        "-T",
        "description.first_line() ++ \"\\n\"",
    ]);
    insta::assert_snapshot!(output, @r"
    reconcile divergent operations
    describe commit 8466042fe903b530f4212bc8e000071666926384
    describe commit 1793df28a8b339d00fe962b517ba8a40b49a6ec9
    commit f9f80beda0a6d860a87e765b920e9b7a525f35f8
    snapshot working copy
    add workspace 'default'

    [EOF]
    ");
}

#[test]
fn test_two_clients() {
    // Demo 2, step 4: client B makes a change, and client A sees it; then
    // the other way round.
    let mut contract = Contract::new();
    contract.write_and_run(&[("a.txt", "hello\n")], &["commit", "-m", "first"]);
    contract.add_second_workspace();
    // jj-daemon has A's workspace loaded when B changes the repository.
    contract.run(&["log"]);

    insta::assert_snapshot!(contract.run_in("client-b", "repo-b", &["describe", "-m", "from B"]), @r"
    ------- stderr -------
    Working copy  (@) now at: pmmvwywv 3a52a8df (empty) from B
    Parent commit (@-)      : zzzzzzzz 00000000 (empty) (no description set)
    [EOF]
    ");
    insta::assert_snapshot!(contract.run(&["log"]), @r"
    @  rlvkpnrz test.user@example.com 2001-02-02 21:05:08 default@ 1793df28
    │  (empty) (no description set)
    ○  qpvuntsm test.user@example.com 2001-02-02 21:05:08 8466042f
    │  first
    │ ○  pmmvwywv test.user@example.com 2001-02-02 21:05:11 b@ 3a52a8df
    ├─╯  (empty) from B
    ◆  zzzzzzzz root() 00000000
    [EOF]
    ");
    insta::assert_snapshot!(contract.run(&["new", "-m", "from A"]), @r"
    ------- stderr -------
    Working copy  (@) now at: yqosqzyt 0398441e (empty) from A
    Parent commit (@-)      : rlvkpnrz 1793df28 (empty) (no description set)
    [EOF]
    ");
    insta::assert_snapshot!(contract.run_in("client-b", "repo-b", &["log"]), @r"
    @  pmmvwywv test.user@example.com 2001-02-02 21:05:11 b@ 3a52a8df
    │  (empty) from B
    │ ○  yqosqzyt test.user@example.com 2001-02-02 21:05:13 default@ 0398441e
    │ │  (empty) from A
    │ ○  rlvkpnrz test.user@example.com 2001-02-02 21:05:08 1793df28
    │ │  (empty) (no description set)
    │ ○  qpvuntsm test.user@example.com 2001-02-02 21:05:08 8466042f
    ├─╯  first
    ◆  zzzzzzzz root() 00000000
    [EOF]
    "); // Both clients' operations, in order. Only the descriptions: the
    // setup's `workspace add` arguments differ between the two sides, and
    // so do the operation ids.
    insta::assert_snapshot!(
        contract.run_in("client-b", "repo-b", &["op", "log", "-T", "description ++ \"\\n\""]),
        @r"
    @  new empty commit
    ○  describe commit 337ba39f440ed5303225529cd74b3ffb790d486b
    ○  create initial working-copy commit in workspace b
    ○  add workspace 'b'
    ○  commit f9f80beda0a6d860a87e765b920e9b7a525f35f8
    ○  snapshot working copy
    ○  add workspace 'default'
    ○
    [EOF]
    ");
}

#[test]
fn test_version() {
    let mut contract = Contract::new();
    let stock_version = contract
        .stock_env
        .work_dir("repo")
        .run_jj(["version"])
        .stdout
        .normalized()
        .to_owned();
    let flags: [&[&str]; 6] = [
        &["--version"],
        &["-V"],
        &["--no-pager", "--version"],
        &["--color", "invalid", "--version"],
        // Stock jj reports a malformed --config before the version, and
        // answers despite flags jj-daemon refuses for other commands.
        &["--config", "foo", "--version"],
        &["--no-integrate-operation", "--version"],
    ];
    for running in [true, false] {
        // `jj --version` answers as in stock jj, global flags checked, even
        // with jj-daemon down.
        for args in flags {
            contract.run(args);
        }
        // `jj version`: jj's own line, as stock jj prints it, then jj-daemon's
        // from the handshake, or a warning if jj-daemon is down.
        let output = contract.daemon_env.work_dir("client").run_jj(["version"]);
        assert!(output.status.success());
        if running {
            assert_eq!(
                output.stdout.normalized(),
                format!(
                    "{stock_version}jj-daemon {} (protocol {})\n",
                    env!("CARGO_PKG_VERSION"),
                    jj_daemon_api::PROTOCOL_VERSION
                )
            );
            assert_eq!(output.stderr.normalized(), "");
        } else {
            assert_eq!(output.stdout.normalized(), stock_version);
            assert!(
                output.stderr.normalized().starts_with(
                    "Warning: Couldn't get jj-daemon's version: jj-daemon is not running"
                ),
                "{output}"
            );
        }
        contract.daemon.stop();
    }
}

/// A jj-daemon that answers only `CheckCompatibility`, with another build,
/// protocol version and capabilities, and `ResolveInvocation`, with the
/// arguments as they are. It records the transactions it is asked to run
/// and fails them.
#[derive(Clone)]
struct OtherVersion {
    protocol_version: &'static str,
    capabilities: &'static [&'static str],
    /// The transactions jj asked this stub to run.
    transactions: std::sync::Arc<std::sync::Mutex<Vec<jj_daemon_api::v1alpha::TransactionSpec>>>,
}

#[tonic::async_trait]
impl jj_daemon_api::v1alpha::transaction_service_server::TransactionService for OtherVersion {
    type ExecuteTransactionStream = tonic::codegen::tokio_stream::Empty<
        Result<jj_daemon_api::v1alpha::ExecuteTransactionResponse, tonic::Status>,
    >;

    /// Records the transaction, then fails with UNIMPLEMENTED. Unlike tonic,
    /// which sends no message for a missing service, it says "not implemented".
    async fn execute_transaction(
        &self,
        request: tonic::Request<
            tonic::Streaming<jj_daemon_api::v1alpha::ExecuteTransactionRequest>,
        >,
    ) -> Result<tonic::Response<Self::ExecuteTransactionStream>, tonic::Status> {
        use jj_daemon_api::v1alpha::execute_transaction_request::Message;
        if let Ok(Some(jj_daemon_api::v1alpha::ExecuteTransactionRequest {
            message: Some(Message::Begin(spec)),
        })) = request.into_inner().message().await
        {
            self.transactions.lock().unwrap().push(spec);
        }
        Err(tonic::Status::unimplemented("not implemented"))
    }

    async fn get_transaction(
        &self,
        _request: tonic::Request<jj_daemon_api::v1alpha::GetTransactionRequest>,
    ) -> Result<tonic::Response<jj_daemon_api::v1alpha::Transaction>, tonic::Status> {
        Err(tonic::Status::unimplemented("not implemented"))
    }

    async fn cancel_transaction(
        &self,
        _request: tonic::Request<jj_daemon_api::v1alpha::CancelTransactionRequest>,
    ) -> Result<tonic::Response<jj_daemon_api::v1alpha::Transaction>, tonic::Status> {
        Err(tonic::Status::unimplemented("not implemented"))
    }
}

#[tonic::async_trait]
impl jj_daemon_api::v1alpha::invocation_service_server::InvocationService for OtherVersion {
    async fn resolve_invocation(
        &self,
        request: tonic::Request<jj_daemon_api::v1alpha::ResolveInvocationRequest>,
    ) -> Result<tonic::Response<jj_daemon_api::v1alpha::Invocation>, tonic::Status> {
        let request = request.into_inner();
        Ok(tonic::Response::new(jj_daemon_api::v1alpha::Invocation {
            name: "invocations/1".to_owned(),
            workspace: request.workspace.unwrap_or_default().workspace_name,
            expanded_args: request.args,
            ..Default::default()
        }))
    }
}

#[tonic::async_trait]
impl jj_daemon_api::v1alpha::lifecycle_service_server::LifecycleService for OtherVersion {
    async fn check_compatibility(
        &self,
        _request: tonic::Request<jj_daemon_api::v1alpha::CheckCompatibilityRequest>,
    ) -> Result<tonic::Response<jj_daemon_api::v1alpha::CheckCompatibilityResponse>, tonic::Status>
    {
        Ok(tonic::Response::new(
            jj_daemon_api::v1alpha::CheckCompatibilityResponse {
                protocol_version: self.protocol_version.to_owned(),
                jj_version: "9.9.9".to_owned(),
                daemon_capabilities: self.capabilities.iter().map(|&c| c.to_owned()).collect(),
                ..Default::default()
            },
        ))
    }

    async fn get_daemon_status(
        &self,
        _request: tonic::Request<jj_daemon_api::v1alpha::GetDaemonStatusRequest>,
    ) -> Result<tonic::Response<jj_daemon_api::v1alpha::DaemonStatus>, tonic::Status> {
        Err(tonic::Status::unimplemented("stub"))
    }

    async fn drain_daemon(
        &self,
        _request: tonic::Request<jj_daemon_api::v1alpha::DrainDaemonRequest>,
    ) -> Result<tonic::Response<jj_daemon_api::v1alpha::DrainDaemonResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented("stub"))
    }
}

/// Serves `stub` on `socket` while `f` runs.
fn with_stub<T>(socket: &Path, stub: OtherVersion, f: impl FnOnce() -> T) -> T {
    use jj_daemon_api::v1alpha::invocation_service_server::InvocationServiceServer;
    use jj_daemon_api::v1alpha::lifecycle_service_server::LifecycleServiceServer;
    use jj_daemon_api::v1alpha::transaction_service_server::TransactionServiceServer;
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let socket_path = socket.to_owned();
    let thread = std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async move {
                jj_daemon_api::endpoint::prepare(&socket_path).unwrap();
                let listener = tokio::net::UnixListener::bind(&socket_path).unwrap();
                let incoming = futures::stream::unfold(listener, |listener| async move {
                    let accepted = listener.accept().await.map(|(stream, _)| stream);
                    Some((accepted, listener))
                });
                tonic::transport::Server::builder()
                    .add_service(LifecycleServiceServer::new(stub.clone()))
                    .add_service(InvocationServiceServer::new(stub.clone()))
                    .add_service(TransactionServiceServer::new(stub))
                    .serve_with_incoming_shutdown(incoming, async {
                        stopped.await.ok();
                    })
                    .await
                    .unwrap();
                std::fs::remove_file(&socket_path).ok();
            });
    });
    let deadline = Instant::now() + Duration::from_secs(10);
    while !socket.exists() {
        assert!(Instant::now() < deadline, "the stub didn't start");
        std::thread::sleep(Duration::from_millis(10));
    }
    let result = f();
    stop.send(()).unwrap();
    thread.join().unwrap();
    result
}

#[test]
fn test_version_of_another_jj_daemon() {
    let mut contract = Contract::new();
    let stock_version = contract
        .stock_env
        .work_dir("repo")
        .run_jj(["version"])
        .stdout
        .normalized()
        .to_owned();
    contract.daemon.stop();
    let socket = contract.daemon.socket.clone();
    let client = contract.daemon_env.work_dir("client");

    // Another build of the same protocol: jj-daemon's version is its own.
    let output = with_stub(
        &socket,
        OtherVersion {
            protocol_version: "v1beta",
            capabilities: &[],
            transactions: Default::default(),
        },
        || client.run_jj(["version"]),
    );
    assert_eq!(
        output.stdout.normalized(),
        format!("{stock_version}jj-daemon 9.9.9 (protocol v1beta)\n")
    );
    assert_eq!(output.stderr.normalized(), "");

    // Another major protocol version: both versions, and why jj can't use
    // this jj-daemon.
    let output = with_stub(
        &socket,
        OtherVersion {
            protocol_version: "v2",
            capabilities: &[],
            transactions: Default::default(),
        },
        || client.run_jj(["version"]),
    );
    assert!(output.status.success());
    assert_eq!(
        output.stdout.normalized(),
        format!("{stock_version}jj-daemon 9.9.9 (protocol v2)\n")
    );
    assert_eq!(
        output.stderr.normalized(),
        format!(
            "Warning: jj {} speaks protocol {}, but jj-daemon 9.9.9 speaks protocol v2\n",
            env!("CARGO_PKG_VERSION"),
            jj_daemon_api::PROTOCOL_VERSION
        )
    );
}

/// A jj-daemon of another major protocol version: the error names both
/// builds and says which one to upgrade.
#[test]
fn test_jj_daemon_of_another_major_version() {
    let mut contract = Contract::new();
    contract.daemon.stop();
    let socket = contract.daemon.socket.clone();
    let client = contract.daemon_env.work_dir("client");
    let stub = |protocol_version| OtherVersion {
        protocol_version,
        capabilities: &[],
        transactions: Default::default(),
    };
    let jj = env!("CARGO_PKG_VERSION");
    let ours = jj_daemon_api::PROTOCOL_VERSION;

    let output = with_stub(&socket, stub("v0"), || client.run_jj(["status"]));
    assert_eq!(
        output.stderr.normalized(),
        format!(
            "Error: jj {jj} speaks protocol {ours}, but jj-daemon 9.9.9 speaks protocol v0\nHint: \
             jj-daemon is older than jj. Restart or upgrade it, or ask whoever runs it on this \
             machine.\n"
        )
    );
    assert_eq!(output.status.code(), Some(1));

    let output = with_stub(&socket, stub("v2"), || client.run_jj(["status"]));
    assert_eq!(
        output.stderr.normalized(),
        format!(
            "Error: jj {jj} speaks protocol {ours}, but jj-daemon 9.9.9 speaks protocol v2\nHint: \
             jj is older than jj-daemon. Upgrade jj to the version of jj-daemon, or ask whoever \
             runs jj-daemon on this machine which jj to use.\n"
        )
    );
    assert_eq!(output.status.code(), Some(1));
}

/// A jj-daemon of jj's major protocol version that doesn't have a request
/// (gRPC's UNIMPLEMENTED, without jj-daemon's error details): it is older
/// than jj.
#[test]
fn test_jj_daemon_without_the_request() {
    let mut contract = Contract::new();
    contract.daemon.stop();
    let socket = contract.daemon.socket.clone();
    let client = contract.daemon_env.work_dir("client");
    let stub = OtherVersion {
        protocol_version: jj_daemon_api::PROTOCOL_VERSION,
        capabilities: &[],
        transactions: Default::default(),
    };

    let output = with_stub(&socket, stub.clone(), || client.run_jj(["new", "root()"]));
    insta::assert_snapshot!(output, @r"
    ------- stderr -------
    Error: Not supported by jj-daemon 9.9.9: not implemented
    Hint: jj-daemon is older than jj. Restart or upgrade it, or ask whoever runs it on this machine.
    [EOF]
    [exit status: 1]
    ");

    // Without `TransactionService` at all, tonic itself answers
    // UNIMPLEMENTED with an empty message: the error still says what's
    // missing.
    use jj_daemon_api::v1alpha::invocation_service_server::InvocationServiceServer;
    use jj_daemon_api::v1alpha::lifecycle_service_server::LifecycleServiceServer;
    let routes = tonic::service::Routes::new(LifecycleServiceServer::new(stub.clone()))
        .add_service(InvocationServiceServer::new(stub));
    let output = with_stub_routes(&socket, routes, || client.run_jj(["new", "root()"]));
    insta::assert_snapshot!(output, @r"
    ------- stderr -------
    Error: jj-daemon 9.9.9 doesn't have this request
    Hint: jj-daemon is older than jj. Restart or upgrade it, or ask whoever runs it on this machine.
    [EOF]
    [exit status: 1]
    ");
}

/// jj-daemon advertises a capability for each request variant added to
/// `v1alpha` since its first release.
#[test]
fn test_capabilities() {
    use jj_daemon_api::capability;
    let contract = Contract::new();
    let client_root = contract.daemon_env.env_root().join("client");
    let advertised = block_on(async {
        let client = jj_cli_lib::Client::connect(&client_root.join(".jj").join("daemon.sock"))
            .await
            .unwrap();
        client
            .check_compatibility()
            .await
            .unwrap()
            .daemon_capabilities
    });
    for expected in [
        capability::EDIT_TEXT,
        capability::REVISION_SET_REVSETS,
        capability::WORKSPACE_FETCH,
        capability::TRANSACTION_COMMIT,
        capability::DESCRIPTION_TRAILERS,
        capability::FILE_UNTRACK,
    ] {
        assert!(
            advertised.iter().any(|c| c == expected),
            "{expected} not in {advertised:?}"
        );
    }
}

/// A jj-daemon older than jj, which advertises none of the capabilities
/// added since: jj sends an equivalent older request where there is one, and
/// otherwise refuses before sending anything, instead of failing with
/// jj-daemon's confusing errors.
#[test]
fn test_older_jj_daemon() {
    let mut contract = Contract::new();
    contract.daemon.stop();
    let socket = contract.daemon.socket.clone();
    let client = contract.daemon_env.work_dir("client");
    let transactions = std::sync::Arc::default();
    let old = || OtherVersion {
        protocol_version: jj_daemon_api::PROTOCOL_VERSION,
        capabilities: &[jj_daemon_api::capability::EDIT_TEXT],
        transactions: std::sync::Arc::clone(&transactions),
    };
    // The transaction the stub was last asked to run.
    let last_sent = || {
        transactions
            .lock()
            .unwrap()
            .pop()
            .expect("jj sent no transaction")
    };

    // Several parents need the ordered `Revsets`: a union would lose their
    // order.
    let output = with_stub(&socket, old(), || client.run_jj(["new", "root()", "@"]));
    insta::assert_snapshot!(output, @r"
    ------- stderr -------
    Error: jj-daemon is older than jj: it lacks `revision_set.revsets`
    Hint: Restart jj-daemon (stop `jj-daemon serve` and start it again), then run the command again.
    [EOF]
    [exit status: 1]
    ");

    // One parent goes as a single revset, which any jj-daemon takes: the
    // request reaches this stub.
    let output = with_stub(&socket, old(), || client.run_jj(["new", "root()"]));
    assert!(!output.stderr.normalized().contains("it lacks"), "{output}");
    assert!(
        output.stderr.normalized().contains("not implemented"),
        "{output}"
    );
    let spec = last_sent();
    let [step, ..] = spec.steps.as_slice() else {
        panic!("no steps in {spec:?}");
    };
    let Some(jj_daemon_api::v1alpha::action::Action::NewCommit(new)) = step
        .action
        .as_ref()
        .and_then(|action| action.action.as_ref())
    else {
        panic!("not a new commit: {spec:?}");
    };
    assert_eq!(
        new.location
            .as_ref()
            .and_then(|location| location.onto.as_ref()),
        Some(&jj_daemon_api::v1alpha::RevisionSet {
            selector: Some(jj_daemon_api::v1alpha::revision_set::Selector::Revset(
                "root()".to_owned()
            )),
        }),
        "{spec:?}"
    );

    // An older jj-daemon leaves out the trailers that `jj describe` and
    // `jj new -m` ask for: refused when trailers are configured, from the
    // user config or from --config.
    let trailers = r#"templates.commit_trailers='"Reviewed-by: x\n"'"#;
    let output = with_stub(&socket, old(), || {
        client.run_jj(["--config", trailers, "describe", "-m", "x"])
    });
    insta::assert_snapshot!(output, @r"
    ------- stderr -------
    Error: jj-daemon is older than jj: it lacks `description.trailers`
    Hint: Restart jj-daemon (stop `jj-daemon serve` and start it again), then run the command again.
    [EOF]
    [exit status: 1]
    ");
    // Without trailers configured, or when the command adds none (`jj new`
    // without -m while `templates.new_description` is empty, an empty
    // description), the request goes as before.
    for args in [&["describe", "-m", "x"][..], &["describe", "-m", ""]] {
        let output = with_stub(&socket, old(), || client.run_jj(args));
        assert!(
            output.stderr.normalized().contains("not implemented"),
            "{output}"
        );
        last_sent();
    }
    // jj can't tell whether a scoped table applies (jj-daemon resolves the
    // repository and workspace paths), so one that sets the template counts.
    contract.daemon_env.add_config(
        r#"
        [[--scope]]
        --when.commands = ["describe"]
        templates.commit_trailers = '"Reviewed-by: x\n"'
        "#,
    );
    let output = with_stub(&socket, old(), || client.run_jj(["describe", "-m", "x"]));
    insta::assert_snapshot!(output, @r"
    ------- stderr -------
    Error: jj-daemon is older than jj: it lacks `description.trailers`
    Hint: Restart jj-daemon (stop `jj-daemon serve` and start it again), then run the command again.
    [EOF]
    [exit status: 1]
    ");
    contract
        .daemon_env
        .add_config(r#"templates.commit_trailers = '"Reviewed-by: x\n"'"#);
    let output = with_stub(&socket, old(), || client.run_jj(["new", "-m", "x"]));
    insta::assert_snapshot!(output, @r"
    ------- stderr -------
    Error: jj-daemon is older than jj: it lacks `description.trailers`
    Hint: Restart jj-daemon (stop `jj-daemon serve` and start it again), then run the command again.
    [EOF]
    [exit status: 1]
    ");
    for args in [&["new"][..], &["describe", "-m", ""]] {
        let output = with_stub(&socket, old(), || client.run_jj(args));
        assert!(
            output.stderr.normalized().contains("not implemented"),
            "{output}"
        );
        last_sent();
    }

    // An older jj-daemon would ignore the bookmarks to advance and the
    // trailers.
    let output = with_stub(&socket, old(), || client.run_jj(["commit", "-m", "x"]));
    insta::assert_snapshot!(output, @r"
    ------- stderr -------
    Error: jj-daemon is older than jj: it lacks `transaction.commit`
    Hint: Restart jj-daemon (stop `jj-daemon serve` and start it again), then run the command again.
    [EOF]
    [exit status: 1]
    ");

    let output = with_stub(&socket, old(), || client.run_jj(["workspace", "fetch"]));
    insta::assert_snapshot!(output, @r"
    ------- stderr -------
    Error: jj-daemon is older than jj: it lacks `workspace.fetch`
    Hint: Restart jj-daemon (stop `jj-daemon serve` and start it again), then run the command again.
    [EOF]
    [exit status: 1]
    ");
}

/// A jj-daemon's `WorkspaceService` that records the environment of each
/// `FetchWorkspace` request, then fails it.
#[derive(Clone, Default)]
struct FetchRecorder(std::sync::Arc<std::sync::Mutex<Vec<HashMap<String, String>>>>);

#[tonic::async_trait]
impl jj_daemon_api::v1alpha::workspace_service_server::WorkspaceService for FetchRecorder {
    async fn fetch_workspace(
        &self,
        request: tonic::Request<jj_daemon_api::v1alpha::FetchWorkspaceRequest>,
    ) -> Result<tonic::Response<jj_daemon_api::v1alpha::FetchWorkspaceResponse>, tonic::Status>
    {
        self.0
            .lock()
            .unwrap()
            .push(request.into_inner().environment);
        Err(tonic::Status::unimplemented("stub"))
    }
}

/// `jj workspace fetch` sends a passphrase prompt's variables (here
/// `DISPLAY`) only to a jj-daemon that advertises `environment.prompt`.
#[test]
fn test_workspace_fetch_sends_prompt_variables_only_with_the_capability() {
    use jj_daemon_api::capability;
    use jj_daemon_api::v1alpha::invocation_service_server::InvocationServiceServer;
    use jj_daemon_api::v1alpha::lifecycle_service_server::LifecycleServiceServer;
    use jj_daemon_api::v1alpha::workspace_service_server::WorkspaceServiceServer;
    let mut contract = Contract::new();
    contract.daemon.stop();
    contract.daemon_env.add_env_var("DISPLAY", ":7");
    let socket = contract.daemon.socket.clone();
    let client = contract.daemon_env.work_dir("client");
    let cases: [(&'static [&'static str], Option<&str>); 2] = [
        (
            &[capability::WORKSPACE_FETCH, capability::ENVIRONMENT_PROMPT],
            Some(":7"),
        ),
        (&[capability::WORKSPACE_FETCH], None),
    ];
    for (capabilities, display) in cases {
        let stub = OtherVersion {
            protocol_version: jj_daemon_api::PROTOCOL_VERSION,
            capabilities,
            transactions: Default::default(),
        };
        let fetches = FetchRecorder::default();
        let routes = tonic::service::Routes::new(LifecycleServiceServer::new(stub.clone()))
            .add_service(InvocationServiceServer::new(stub))
            .add_service(WorkspaceServiceServer::new(fetches.clone()));
        with_stub_routes(&socket, routes, || client.run_jj(["workspace", "fetch"]));
        let fetches = fetches.0.lock().unwrap();
        assert!(!fetches.is_empty(), "{capabilities:?}: no fetch");
        for environment in fetches.iter() {
            assert_eq!(
                environment.get("DISPLAY").map(String::as_str),
                display,
                "{capabilities:?}"
            );
        }
    }
}

/// Stock `jj new` without `-m` fills the description from
/// `templates.new_description` and then adds the trailers of
/// `templates.commit_trailers`. A jj-daemon without `description.trailers`
/// leaves the trailers out, so with both templates set, jj refuses as it
/// does for `jj new -m`.
#[test]
fn test_older_jj_daemon_new_with_a_description_template() {
    let mut contract = Contract::new();
    contract.daemon.stop();
    let socket = contract.daemon.socket.clone();
    let client = contract.daemon_env.work_dir("client");
    let old = || OtherVersion {
        protocol_version: jj_daemon_api::PROTOCOL_VERSION,
        capabilities: &[jj_daemon_api::capability::EDIT_TEXT],
        transactions: std::sync::Arc::default(),
    };
    let output = with_stub(&socket, old(), || {
        client.run_jj([
            "--config",
            r#"templates.new_description='"WIP\n"'"#,
            "--config",
            r#"templates.commit_trailers='"Reviewed-by: x\n"'"#,
            "new",
        ])
    });
    assert!(
        output
            .stderr
            .normalized()
            .contains("it lacks `description.trailers`"),
        "{output}"
    );
}

/// Every file under `root`, with its contents (a symlink's target), to tell
/// whether anything changed.
fn tree_contents(root: &Path) -> std::collections::BTreeMap<PathBuf, Vec<u8>> {
    let mut files = std::collections::BTreeMap::new();
    let mut dirs = vec![root.to_owned()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            let metadata = std::fs::symlink_metadata(&path).unwrap();
            let contents = if metadata.is_symlink() {
                std::fs::read_link(&path)
                    .unwrap()
                    .into_os_string()
                    .into_encoded_bytes()
            } else if metadata.is_dir() {
                dirs.push(path.clone());
                Vec::new()
            } else {
                std::fs::read(&path).unwrap()
            };
            files.insert(path.strip_prefix(root).unwrap().to_owned(), contents);
        }
    }
    files
}

/// A jj that doesn't know jj-daemon workspaces (stock jj, or one built
/// without jj-daemon) refuses the repository behind a jj-daemon workspace's
/// `.jj`: its store type is `jj_daemon` (the guard), which no stock backend
/// loads. Every command that opens the repository fails clearly and changes
/// nothing, in the workspace or in jj-daemon's repository.
///
/// Commands that don't open it still work, as they do outside any repository:
/// help, `config path --user`, and `config set --repo`, which adds only
/// `.jj/repo/config-id` to the workspace. jj-daemon doesn't read it.
#[test]
fn test_stock_jj_refuses_the_daemon_repository() {
    use jj_lib::default_backend_factories::default_backend_factories;
    use jj_lib::default_backend_factories::default_working_copy_factories;
    use jj_lib::default_backend_factories::default_workspace_loader_factory;
    use jj_lib::store_factories::StoreLoadError;
    use jj_lib::workspace::WorkspaceLoadError;

    let contract = contract_with_history();
    let client_root = contract.daemon_env.env_root().join("client");
    let backing = contract.daemon_env.work_dir("backing");
    let operation = backing.current_operation_id();
    assert_eq!(
        std::fs::read_to_string(client_root.join(".jj/repo/store/type")).unwrap(),
        "jj_daemon"
    );

    // jj-lib, as any stock jj loads a workspace.
    let err = default_workspace_loader_factory()
        .create(&client_root)
        .unwrap()
        .load(
            &testutils::user_settings(),
            &default_backend_factories(),
            &default_working_copy_factories(),
        )
        .err()
        .expect("stock jj-lib loaded a jj-daemon workspace");
    // The commit store refuses it, not the working copy (whose marker says
    // `jj_daemon` too).
    assert!(
        matches!(
            &err,
            WorkspaceLoadError::StoreLoadError(StoreLoadError::UnsupportedType {
                store: "commit",
                store_type,
            }) if store_type == "jj_daemon"
        ),
        "{err:?}"
    );

    // jj itself on the stock path: without the marker (`working_copy/type`),
    // jj takes the workspace for a regular one, as a jj that doesn't know the
    // marker does.
    std::fs::remove_file(client_root.join(".jj/working_copy/type")).unwrap();
    let backing_dot_jj = backing.root().join(".jj");
    let before = tree_contents(&client_root);
    let backing_before = tree_contents(&backing_dot_jj);
    let client = contract.daemon_env.work_dir("client");
    for args in [
        &["log"][..],
        &["status"],
        &["describe", "-m", "changed"],
        &["new"],
        &["file", "show", "a.txt"],
    ] {
        insta::allow_duplicates! {
            insta::assert_snapshot!(client.run_jj(args), @"
            ------- stderr -------
            Internal error: This version of the jj binary doesn't support this type of repo
            Caused by: Unsupported commit backend type 'jj_daemon'
            [EOF]
            [exit status: 255]
            ");
        }
        assert_eq!(tree_contents(&client_root), before, "{args:?}");
        assert_eq!(tree_contents(&backing_dot_jj), backing_before, "{args:?}");
    }
    assert_eq!(backing.current_operation_id(), operation);

    // The exception: `config set --repo` needs only the repository's
    // directory. It adds `.jj/repo/config-id` and nothing else to the
    // workspace.
    client
        .run_jj(["config", "set", "--repo", "user.name", "x"])
        .success();
    let mut added = tree_contents(&client_root);
    for (path, contents) in &before {
        assert_eq!(added.remove(path).as_ref(), Some(contents), "{path:?}");
    }
    assert_eq!(
        added.keys().collect::<Vec<_>>(),
        [Path::new(".jj/repo/config-id")]
    );
    // The value is in the user's per-repository config, the one that
    // `config-id` names.
    let config_id = std::str::from_utf8(&added[Path::new(".jj/repo/config-id")])
        .unwrap()
        .trim()
        .to_owned();
    let repo_configs: Vec<_> = tree_contents(contract.daemon_env.home_dir())
        .into_iter()
        .filter(|(path, _)| path.ends_with(Path::new(&config_id).join("config.toml")))
        .collect();
    let [(_, repo_config)] = repo_configs.as_slice() else {
        panic!("one per-repository config for {config_id}: {repo_configs:?}");
    };
    let repo_config = std::str::from_utf8(repo_config).unwrap();
    assert!(repo_config.contains(r#"name = "x""#), "{repo_config}");
    assert_eq!(tree_contents(&backing_dot_jj), backing_before);
    assert_eq!(backing.current_operation_id(), operation);
}

#[test]
fn test_commands_without_a_repository() {
    let mut contract = Contract::new();
    // Stock jj answers these without the repository, so jj does too, with
    // jj-daemon running or not.
    let commands: &[&[&str]] = &[
        &["--help"],
        &["-h"],
        &["help"],
        &["help", "log"],
        &["help", "-k", "revsets"],
        &["log", "--help"],
        &["log", "-h"],
        &["config", "--help"],
        &["config", "list", "--help"],
        &["util", "completion", "bash"],
        &["--no-pager", "util", "completion", "fish"],
        &["config", "path", "--user"],
        // `jj config` alone prints its help.
        &["config"],
        // Malformed: stock jj's parser reports them, whatever the order of
        // `--user` and the bad flag.
        &["util", "completion", "nosuchshell"],
        &["config", "set", "--user", "test-table.key"],
        &["config", "path", "--user", "--bad-flag"],
        &["config", "path", "--bad-flag", "--user"],
    ];
    for running in [true, false] {
        for args in commands {
            contract.run(args);
        }
        // The user's config, changed while jj-daemon is down, applies once it
        // runs again.
        if !running {
            let set = ["config", "set", "--user", "test-table.key", "down"];
            contract.run(&set);
            contract.run(&["config", "unset", "--user", "test-table.key"]);
            contract.run(&set);
        }
        contract.daemon.stop();
    }
}

/// `jj config edit --user` opens the user's config in the editor, as stock jj
/// does, with jj-daemon running or not.
#[test]
fn test_config_edit_user() {
    let mut contract = Contract::new();
    let scripts = [
        contract.daemon_env.set_up_fake_editor(),
        contract.stock_env.set_up_fake_editor(),
    ];
    for running in [true, false] {
        for (script, env) in scripts
            .iter()
            .zip([&contract.daemon_env, &contract.stock_env])
        {
            let dump = env.env_root().join("editor0");
            std::fs::write(script, format!("dump {}", dump.display())).unwrap();
        }
        contract.run(&["config", "edit", "--user"]);
        let seen = |env: &TestEnvironment| {
            let path = env.env_root().join("editor0");
            let seen = std::fs::read_to_string(&path).unwrap();
            std::fs::remove_file(path).unwrap();
            seen
        };
        assert_eq!(
            seen(&contract.daemon_env),
            seen(&contract.stock_env),
            "running: {running}"
        );
        contract.daemon.stop();
    }
}

#[test]
fn test_commands_without_a_repository_need_no_jj_daemon() {
    let mut contract = Contract::new();
    contract.daemon.stop();
    let client = contract.daemon_env.work_dir("client");
    // Without jj-daemon, the user's config is the only one jj can change.
    for (args, help) in [
        (&["config", "set", "--user", "ui.color", "never"][..], false),
        (&["--help"][..], true),
        (&["help", "new"][..], true),
    ] {
        let output = client.run_jj(args);
        assert!(output.status.success(), "{args:?}: {output}");
        assert_eq!(
            output.stdout.normalized().is_empty(),
            !help,
            "{args:?}: {output}"
        );
    }
    let user_config = client.run_jj(["config", "path", "--user"]);
    let path = user_config.stdout.normalized().trim().replace(
        "$TEST_ENV",
        contract.daemon_env.env_root().to_str().unwrap(),
    );
    // The tests' user config is a directory of files.
    let written: String = std::fs::read_dir(&path)
        .unwrap()
        .map(|entry| std::fs::read_to_string(entry.unwrap().path()).unwrap())
        .collect();
    assert!(written.contains("color = \"never\""), "{path}: {written}");
    // The repository's and the workspace's config are in jj-daemon's
    // repository, and the user's config is listed with them: jj-daemon
    // answers these.
    for args in [
        &["config", "set", "--repo", "ui.color", "never"][..],
        &["config", "path", "--workspace"][..],
        &["config", "list"][..],
        &["config", "get", "ui.color"][..],
    ] {
        let output = client.run_jj(args);
        assert!(
            output
                .stderr
                .normalized()
                .starts_with("Error: jj-daemon is not running"),
            "{args:?}: {output}"
        );
    }

    // In a jj-daemon workspace without its address, they still work; other
    // commands report the broken workspace.
    std::fs::remove_file(
        contract
            .daemon_env
            .env_root()
            .join("client/.jj/daemon.sock"),
    )
    .unwrap();
    for args in [&["--help"][..], &["config", "path", "--user"][..]] {
        let output = client.run_jj(args);
        assert!(output.status.success(), "{args:?}: {output}");
    }
    let output = client.run_jj(["log"]);
    assert!(
        output.stderr.normalized().starts_with(
            "Error: The jj-daemon workspace at $TEST_ENV/client has no jj-daemon address"
        ),
        "{output}"
    );
}

#[test]
fn test_version_only_as_the_command() {
    // `version` elsewhere is an ordinary word, here a revision.
    let contract = Contract::new();
    contract.run(&["log", "-r", "version"]);
    contract.run(&["log", "-r", "version", "--version"]);
}

#[test]
fn test_version_with_hung_jj_daemon() {
    let mut contract = Contract::new();
    contract.daemon.stop();
    // Something accepts connections on the socket and never answers, like a
    // stopped jj-daemon.
    let socket = contract.daemon.socket.clone();
    jj_daemon_api::endpoint::prepare(&socket).unwrap();
    let listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    std::thread::spawn(move || {
        let mut accepted = Vec::new();
        for stream in listener.incoming() {
            accepted.push(stream);
        }
    });

    // jj prints its own version, and warns after the answer timeout.
    let start = Instant::now();
    let output = contract.daemon_env.work_dir("client").run_jj(["version"]);
    assert!(start.elapsed() < jj_cli_lib::ANSWER_TIMEOUT * 2);
    assert!(output.status.success());
    assert_eq!(
        output.stderr.normalized(),
        "Warning: Couldn't get jj-daemon's version: jj-daemon didn't answer within 10 seconds\n"
    );
    std::fs::remove_file(&socket).ok();
}

// Flags jj-daemon can't honour yet: jj refuses the command, before it sends
// anything to run, instead of ignoring the flag and doing something else
// than stock jj would.

/// Runs `jj args` through jj-daemon only, for a command it must refuse, and
/// checks that the repository didn't change.
#[track_caller]
fn run_refused(contract: &Contract, args: &[&str]) -> CommandOutput {
    let backing = contract.daemon_env.work_dir("backing");
    let before = backing.current_operation_id();
    let output = contract.daemon_env.work_dir("client").run_jj(args);
    assert_eq!(
        backing.current_operation_id(),
        before,
        "jj {args:?} changed the repository"
    );
    output
}

#[test]
fn test_refused_flags() {
    let contract = contract_with_history();
    insta::assert_snapshot!(run_refused(&contract, &["log", "--stat"]), @r"
    ------- stderr -------
    Error: `jj log --stat` is not supported in jj-daemon workspaces yet
    [EOF]
    [exit status: 1]
    ");
    let cases: &[(&[&str], &str)] = &[
        (
            &["--no-integrate-operation", "describe", "-m", "x"],
            "--no-integrate-operation",
        ),
        (&["describe", "--editor", "-m", "x"], "describe --editor"),
        (&["describe", "--editor", "--stdin"], "describe --editor"),
        (&["log", "--count"], "log --count"),
        (&["log", "-s"], "log --summary"),
        (&["log", "--stat"], "log --stat"),
        (&["log", "--git"], "log --git"),
        (&["log", "--types"], "log --types"),
        (&["log", "--name-only"], "log --name-only"),
        (&["log", "--color-words"], "log --color-words"),
        (&["log", "--context", "5"], "log --context"),
        (&["log", "--tool", "meld"], "log --tool"),
        (&["log", "--ignore-all-space"], "log --ignore-all-space"),
        (
            &["log", "--ignore-space-change"],
            "log --ignore-space-change",
        ),
        (&["op", "log", "--stat"], "op log --stat"),
        (&["op", "log", "--summary"], "op log --summary"),
        (&["op", "log", "--tool", "meld"], "op log --tool"),
        (
            &["op", "log", "--ignore-all-space"],
            "op log --ignore-all-space",
        ),
        (&["status", "a.txt"], "status PATHS"),
    ];
    for (args, refused) in cases {
        let output = run_refused(&contract, args);
        assert_eq!(
            output.to_string(),
            format!(
                "------- stderr -------\nError: `jj {refused}` is not supported in jj-daemon \
                 workspaces yet\n[EOF]\n[exit status: 1]\n"
            ),
            "jj {args:?}"
        );
    }
}

#[test]
fn test_quiet() {
    let contract = contract_with_history();
    // Stock jj prints the report of a mutating command as a status message,
    // which --quiet silences.
    insta::assert_snapshot!(contract.run(&["--quiet", "describe", "-m", "quiet"]), @"");
    insta::assert_snapshot!(contract.run(&["--quiet", "describe", "-m", "quiet"]), @"");
    insta::assert_snapshot!(contract.run(&["--quiet", "new"]), @"");
    insta::assert_snapshot!(contract.run(&["--quiet", "describe", "-m", "quiet", "@-"]), @"");
    // Warnings are not status messages: --quiet keeps them.
    insta::assert_snapshot!(contract.run(&[
        "--quiet",
        "--config",
        "revset-aliases.'immutable_heads()'='all()'",
        "new",
    ]), @"
    ------- stderr -------
    Warning: The working-copy commit became immutable; a new commit has been created on top of it.
    [EOF]
    ");
    insta::assert_snapshot!(contract.run(&["--quiet", "log", "-r", "@-"]), @"
    ○  vruxwmqv test.user@example.com 2001-02-02 21:05:14 c77e2ea6
    │  (empty) (no description set)
    ~
    [EOF]
    ");
}

/// Serves the stub services in `routes` on `socket` while `f` runs, as
/// [`with_stub`] serves one.
fn with_stub_routes<T>(socket: &Path, routes: tonic::service::Routes, f: impl FnOnce() -> T) -> T {
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let socket_path = socket.to_owned();
    let thread = std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async move {
                jj_daemon_api::endpoint::prepare(&socket_path).unwrap();
                let listener = tokio::net::UnixListener::bind(&socket_path).unwrap();
                let incoming = futures::stream::unfold(listener, |listener| async move {
                    let accepted = listener.accept().await.map(|(stream, _)| stream);
                    Some((accepted, listener))
                });
                tonic::transport::Server::builder()
                    .add_routes(routes)
                    .serve_with_incoming_shutdown(incoming, async {
                        stopped.await.ok();
                    })
                    .await
                    .unwrap();
                std::fs::remove_file(&socket_path).ok();
            });
    });
    let deadline = Instant::now() + Duration::from_secs(10);
    while !socket.exists() {
        assert!(Instant::now() < deadline, "the stub didn't start");
        std::thread::sleep(Duration::from_millis(10));
    }
    let result = f();
    stop.send(()).unwrap();
    thread.join().unwrap();
    result
}

/// A jj-daemon that answers `ResolveInvocation` with a warning and `RunQuery`
/// with a diagnostic, each followed by hints, as no real jj-daemon command
/// does yet.
#[derive(Clone)]
struct HintingStub {
    /// The `ui.quiet` that jj-daemon resolved.
    quiet: bool,
}

#[tonic::async_trait]
impl jj_daemon_api::v1alpha::lifecycle_service_server::LifecycleService for HintingStub {
    async fn check_compatibility(
        &self,
        _request: tonic::Request<jj_daemon_api::v1alpha::CheckCompatibilityRequest>,
    ) -> Result<tonic::Response<jj_daemon_api::v1alpha::CheckCompatibilityResponse>, tonic::Status>
    {
        Ok(tonic::Response::new(
            jj_daemon_api::v1alpha::CheckCompatibilityResponse {
                protocol_version: jj_daemon_api::PROTOCOL_VERSION.to_owned(),
                jj_version: env!("CARGO_PKG_VERSION").to_owned(),
                ..Default::default()
            },
        ))
    }

    async fn get_daemon_status(
        &self,
        _request: tonic::Request<jj_daemon_api::v1alpha::GetDaemonStatusRequest>,
    ) -> Result<tonic::Response<jj_daemon_api::v1alpha::DaemonStatus>, tonic::Status> {
        Err(tonic::Status::unimplemented("stub"))
    }

    async fn drain_daemon(
        &self,
        _request: tonic::Request<jj_daemon_api::v1alpha::DrainDaemonRequest>,
    ) -> Result<tonic::Response<jj_daemon_api::v1alpha::DrainDaemonResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented("stub"))
    }
}

#[tonic::async_trait]
impl jj_daemon_api::v1alpha::invocation_service_server::InvocationService for HintingStub {
    async fn resolve_invocation(
        &self,
        request: tonic::Request<jj_daemon_api::v1alpha::ResolveInvocationRequest>,
    ) -> Result<tonic::Response<jj_daemon_api::v1alpha::Invocation>, tonic::Status> {
        Ok(tonic::Response::new(jj_daemon_api::v1alpha::Invocation {
            name: "invocations/stub".to_owned(),
            expanded_args: request.into_inner().args,
            quiet: self.quiet,
            warnings: vec![jj_daemon_api::v1alpha::Diagnostic {
                reason: "STUB_WARNING".to_owned(),
                message: "A warning from ResolveInvocation".to_owned(),
                hints: vec!["The warning's hint".to_owned()],
            }],
            ..Default::default()
        }))
    }
}

#[tonic::async_trait]
impl jj_daemon_api::v1alpha::query_service_server::QueryService for HintingStub {
    type RunQueryStream = futures::stream::Iter<
        std::vec::IntoIter<Result<jj_daemon_api::v1alpha::RunQueryResponse, tonic::Status>>,
    >;

    async fn run_query(
        &self,
        _request: tonic::Request<tonic::Streaming<jj_daemon_api::v1alpha::RunQueryRequest>>,
    ) -> Result<tonic::Response<Self::RunQueryStream>, tonic::Status> {
        use jj_daemon_api::v1alpha::run_query_response::Payload;
        let responses = [
            Payload::Diagnostic(jj_daemon_api::v1alpha::Diagnostic {
                reason: "STUB_DIAGNOSTIC".to_owned(),
                message: "A diagnostic from RunQuery".to_owned(),
                hints: vec![
                    "The diagnostic's first hint".to_owned(),
                    "Its second hint".to_owned(),
                ],
            }),
            Payload::Rendered(b"output\n".to_vec()),
        ]
        .map(|payload| {
            Ok(jj_daemon_api::v1alpha::RunQueryResponse {
                payload: Some(payload),
            })
        });
        Ok(tonic::Response::new(futures::stream::iter(
            responses.to_vec(),
        )))
    }
}

/// Runs `jj log` against a [`HintingStub`] that resolved `ui.quiet` to
/// `quiet`.
fn run_against_hinting_stub(contract: &mut Contract, quiet: bool) -> CommandOutput {
    use jj_daemon_api::v1alpha::invocation_service_server::InvocationServiceServer;
    use jj_daemon_api::v1alpha::lifecycle_service_server::LifecycleServiceServer;
    use jj_daemon_api::v1alpha::query_service_server::QueryServiceServer;
    contract.daemon.stop();
    let stub = HintingStub { quiet };
    let routes = tonic::service::Routes::new(LifecycleServiceServer::new(stub.clone()))
        .add_service(InvocationServiceServer::new(stub.clone()))
        .add_service(QueryServiceServer::new(stub));
    let client = contract.daemon_env.work_dir("client");
    with_stub_routes(&contract.daemon.socket, routes, || client.run_jj(["log"]))
}

#[test]
fn test_hints_after_warnings_and_diagnostics() {
    let mut contract = Contract::new();
    // Each hint follows its message with the "Hint: " heading, as stock jj
    // prints hints after a warning.
    insta::assert_snapshot!(run_against_hinting_stub(&mut contract, false), @r"
    output
    [EOF]
    ------- stderr -------
    Warning: A warning from ResolveInvocation
    Hint: The warning's hint
    A diagnostic from RunQuery
    Hint: The diagnostic's first hint
    Hint: Its second hint
    [EOF]
    ");
    // With `ui.quiet`, stock jj hides the hints but not the messages.
    insta::assert_snapshot!(run_against_hinting_stub(&mut contract, true), @r"
    output
    [EOF]
    ------- stderr -------
    Warning: A warning from ResolveInvocation
    A diagnostic from RunQuery
    [EOF]
    ");
}

#[test]
fn test_quiet_reaches_the_client() {
    use jj_daemon_api::v1alpha;
    let contract = Contract::new();
    let client_root = contract.daemon_env.env_root().join("client");
    // `--quiet` and `--config ui.quiet=true` both arrive as this override.
    let quiet = v1alpha::ConfigOverride {
        source: Some(v1alpha::config_override::Source::NameValue(
            v1alpha::NameValue {
                name: "ui.quiet".to_owned(),
                value: "true".to_owned(),
            },
        )),
    };
    let settings = block_on(async {
        let client = connect(&client_root).await;
        let mut settings = vec![];
        for config_overrides in [vec![], vec![quiet]] {
            let invocation = client
                .resolve_invocation(v1alpha::ResolveInvocationRequest {
                    cwd: Some(v1alpha::NativePath {
                        encoding: Some(v1alpha::native_path::Encoding::UnixBytes(
                            client_root.as_os_str().as_encoded_bytes().to_vec(),
                        )),
                    }),
                    workspace: Some(v1alpha::WorkspaceRef {
                        repository_id: "repo-1".to_owned(),
                        workspace_name: "default".to_owned(),
                    }),
                    config_overrides,
                    args: vec!["log".to_owned()],
                    ..Default::default()
                })
                .await
                .unwrap();
            settings.push(invocation.quiet);
        }
        settings
    });
    assert_eq!(settings, [false, true]);
}

#[test]
fn test_describe_stdin() {
    let contract = contract_with_history();
    insta::assert_snapshot!(
        contract.run_with(&["describe", "--stdin"], |cmd| cmd.write_stdin("from stdin\n\nbody")),
        @"
    ------- stderr -------
    Working copy  (@) now at: rlvkpnrz e42a4dce from stdin
    Parent commit (@-)      : qpvuntsm 8466042f first
    [EOF]
    ");
    insta::assert_snapshot!(
        contract.run(&["log", "-r", "@", "--no-graph", "-T", "description"]), @"
    from stdin

    body
    [EOF]
    ");
    insta::assert_snapshot!(
        contract.run_with(&["describe", "--stdin"], |cmd| cmd.write_stdin("")), @"
    ------- stderr -------
    Working copy  (@) now at: rlvkpnrz 46c125a0 (no description set)
    Parent commit (@-)      : qpvuntsm 8466042f first
    [EOF]
    ");
}

/// A 5 MB description through `describe --stdin`: the request is over
/// tonic's default 4 MiB message limit, which jj-daemon no longer applies to
/// jj's requests, so the commit gets the description, as in stock jj.
#[test]
fn test_describe_stdin_over_the_message_limit() {
    let contract = contract_with_history();
    let description = format!("{}\n", "x".repeat(5_000_000));
    let [daemon, stock] = [
        (&contract.daemon_env, "client"),
        (&contract.stock_env, "repo"),
    ]
    .map(|(env, dir)| {
        let dir = env.work_dir(dir);
        let output = dir.run_jj_with(|cmd| {
            cmd.args(["describe", "--stdin"])
                .write_stdin(description.clone())
        });
        let log = dir.run_jj(["log", "-r", "@", "--no-graph", "-T", "description"]);
        (
            output.status.code(),
            output.stderr.raw().to_owned(),
            log.stdout.raw() == description,
        )
    });
    assert_eq!(daemon.0, Some(0), "{}", daemon.1);
    assert_eq!(daemon, stock);
    assert!(daemon.2);
}

/// A query's error comes in the trailers of the call, which hyper limits to
/// 16 KiB, and here it is 10 MB: a revset alias of 5 MB that doesn't parse,
/// printed twice. jj takes it, and prints stock jj's error.
#[test]
fn test_error_query_over_the_header_limit() {
    let contract = contract_with_history();
    let alias = format!("revset-aliases.big = '{})'", "x".repeat(5_000_000));
    contract.daemon_env.add_config(&alias);
    contract.stock_env.add_config(&alias);
    let args = ["log", "-r", "big"];
    let daemon_output = contract.daemon_env.work_dir("client").run_jj(args);
    let stock_output = contract.stock_env.work_dir("repo").run_jj(args);
    assert_eq!(daemon_output.status.code(), Some(1));
    assert_eq!(daemon_output.status.code(), stock_output.status.code());
    assert!(
        daemon_output.stderr.raw() == stock_output.stderr.raw(),
        "stderr differs from stock jj: {} bytes, stock {} bytes",
        daemon_output.stderr.raw().len(),
        stock_output.stderr.raw().len()
    );
    assert!(stock_output.stderr.raw().len() > 10_000_000);
}

#[test]
fn test_limit_zero() {
    let contract = contract_with_history();
    insta::assert_snapshot!(contract.run(&["log", "-n", "0"]), @"");
    insta::assert_snapshot!(contract.run(&["log", "-n", "0", "--no-graph"]), @"");
    insta::assert_snapshot!(contract.run(&["op", "log", "-n", "0"]), @"");
    // The revisions are still resolved, as in stock jj.
    insta::assert_snapshot!(contract.run(&["log", "-n", "0", "-r", "nonexistent"]), @"
    ------- stderr -------
    Error: Revision `nonexistent` doesn't exist
    [EOF]
    [exit status: 1]
    ");
}

/// Config that jj-daemon reads or loads while it serves a command (a revset
/// or template setting of the wrong type, a graph style that doesn't exist,
/// aliases that aren't a table, a JJ_CONFIG file that doesn't parse) gives
/// stock jj's config error: "Config error:", its causes and hints, exit
/// code 1.
#[test]
fn test_config_errors_while_serving() {
    let contract = contract_with_history();
    // jj-daemon loads the client's workspace on its first command and keeps
    // it: load it with plain settings first.
    contract.run(&["log"]);
    let commands: [&[&str]; 6] = [
        &["--config", "revsets.log=1", "log"],
        &["--config", "templates.log=1", "log"],
        &["--config", "ui.graph.style=\"nosuch\"", "log"],
        &["--config", "revset-aliases=1", "log"],
        &["--config", "templates.op_log=1", "op", "log"],
        &["--config", "templates.log_node=1", "log"],
    ];
    for args in commands {
        let output = contract.run(args).to_string();
        assert!(
            output.contains("Config error: ") && output.ends_with("[exit status: 1]\n"),
            "jj {args:?}:\n{output}"
        );
    }

    // A JJ_CONFIG file that doesn't parse, named in the hint as stock jj
    // names it.
    let dir = tempfile::tempdir().unwrap();
    let bad = dir.path().join("bad.toml");
    std::fs::write(&bad, "a b").unwrap();
    let output = contract
        .run_in_configured(
            "client",
            "repo",
            &["log"],
            |cmd| cmd.env("JJ_CONFIG", &bad),
            |text| text.replace(&*bad.to_string_lossy(), "$BAD"),
        )
        .to_string();
    assert!(
        output.contains("Config error: Configuration cannot be parsed as TOML document")
            && output.contains("Hint: Check the config file: $BAD")
            && output.ends_with("[exit status: 1]\n"),
        "{output}"
    );
}

#[test]
fn test_malformed_config() {
    let contract = contract_with_history();
    insta::assert_snapshot!(contract.run(&["--config", "foo", "log"]), @"
    ------- stderr -------
    Config error: --config must be specified as NAME=VALUE
    For help, see https://docs.jj-vcs.dev/latest/config/ or use `jj help -k config`.
    [EOF]
    [exit status: 1]
    ");
    insta::assert_snapshot!(contract.run(&["--config", "foo", "describe", "-m", "x"]), @"
    ------- stderr -------
    Config error: --config must be specified as NAME=VALUE
    For help, see https://docs.jj-vcs.dev/latest/config/ or use `jj help -k config`.
    [EOF]
    [exit status: 1]
    ");
    insta::assert_snapshot!(contract.run(&["--config=a b=1", "log"]), @"
    ------- stderr -------
    Config error: --config name cannot be parsed
    Caused by: TOML parse error at line 1, column 3
      |
    1 | a b
      |   ^
    unexpected content, expected nothing

    For help, see https://docs.jj-vcs.dev/latest/config/ or use `jj help -k config`.
    [EOF]
    [exit status: 1]
    ");
    insta::assert_snapshot!(contract.run(&["--config-file", "missing.toml", "describe", "-m", "x"]), @"
    ------- stderr -------
    Config error: Failed to read configuration file
    Caused by:
    1: Cannot access missing.toml
    2: No such file or directory (os error 2)
    For help, see https://docs.jj-vcs.dev/latest/config/ or use `jj help -k config`.
    [EOF]
    [exit status: 1]
    ");
    std::fs::write(
        contract
            .daemon_env
            .env_root()
            .join("client")
            .join("bad.toml"),
        "a b",
    )
    .unwrap();
    std::fs::write(
        contract.stock_env.env_root().join("repo").join("bad.toml"),
        "a b",
    )
    .unwrap();
    insta::assert_snapshot!(contract.run(&["--config-file", "bad.toml", "log"]), @"
    ------- stderr -------
    Config error: Configuration cannot be parsed as TOML document
    Caused by: TOML parse error at line 1, column 3
      |
    1 | a b
      |   ^
    key with no value, expected `=`

    Hint: Check the config file: bad.toml
    For help, see https://docs.jj-vcs.dev/latest/config/ or use `jj help -k config`.
    [EOF]
    [exit status: 1]
    ");
    // Nothing changed.
    insta::assert_snapshot!(contract.run(&["log", "-r", "@", "--no-graph", "-T", "description"]), @"
    second
    [EOF]
    ");
}

#[test]
fn test_quiet_read_after_concurrent_operation() {
    let mut contract = Contract::new();
    contract.write_and_run(&[("a.txt", "hello\n")], &["commit", "-m", "first"]);
    contract.run(&["--at-op", "@-", "describe", "-m", "concurrent"]);
    // The next command merges the two heads; with --quiet, it doesn't say
    // so, as in stock jj.
    insta::assert_snapshot!(
        contract.run(&["--quiet", "log", "--no-graph", "-r", "@", "-T", "description"]),
        @"");
}

#[test]
fn test_quiet_write_after_concurrent_operation() {
    let mut contract = Contract::new();
    contract.write_and_run(&[("a.txt", "hello\n")], &["commit", "-m", "first"]);
    contract.run(&["--at-op", "@-", "describe", "-m", "concurrent"]);
    // A write merges the two heads first; with --quiet, it doesn't say so.
    insta::assert_snapshot!(contract.run(&["--quiet", "describe", "-m", "after"]), @"");
}

#[test]
fn test_global_flag_in_alias() {
    let contract = Contract::new();
    contract.daemon_env.add_config(
        r#"aliases.nio = ["--no-integrate-operation", "new"]
aliases.qlog = ["log", "--quiet"]"#,
    );
    // jj-daemon expands aliases after it resolved the configuration, so it
    // can't honour global flags from an alias: jj refuses them instead of
    // ignoring them.
    let client = contract.daemon_env.work_dir("client");
    insta::assert_snapshot!(client.run_jj(["nio"]), @r"
    ------- stderr -------
    Error: Global flags in aliases (`--no-integrate-operation`) are not supported in jj-daemon workspaces yet
    [EOF]
    [exit status: 1]
    ");
    insta::assert_snapshot!(client.run_jj(["qlog"]), @r"
    ------- stderr -------
    Error: Global flags in aliases (`--quiet`) are not supported in jj-daemon workspaces yet
    [EOF]
    [exit status: 1]
    ");
    insta::assert_snapshot!(
        client.run_jj(["op", "log", "-n", "1", "--no-graph", "-T", "description"]),
        @r"
    add workspace 'default'[EOF]
    ");
}

/// `.local()` times use the client's time zone, not jj-daemon's: jj-daemon
/// runs in this process, in the machine's zone, and the client asks for
/// UTC+02:17, which no real zone uses.
#[test]
fn test_local_times_use_client_time_zone() {
    let mut contract = Contract::new();
    contract.write_and_run(&[("a.txt", "hello\n")], &["commit", "-m", "first"]);
    contract.both(|env, _dir| {
        env.add_config(
            r#"template-aliases.'format_timestamp(timestamp)' = 'timestamp.local().format("%Y-%m-%d %H:%M:%S %:z")'"#,
        );
    });
    fn with_offset(cmd: &mut assert_cmd::Command) -> &mut assert_cmd::Command {
        cmd.env("JJ_TZ_OFFSET_MINS", "137")
    }
    insta::assert_snapshot!(contract.run_with(&["log"], with_offset), @"
    @  rlvkpnrz test.user@example.com 2001-02-02 23:22:08 +02:17 1793df28
    │  (empty) (no description set)
    ○  qpvuntsm test.user@example.com 2001-02-02 23:22:08 +02:17 8466042f
    │  first
    ◆  zzzzzzzz root() 00000000
    [EOF]
    ");
    insta::assert_snapshot!(
        contract.run_with(&["log", "--no-graph", "-r", "@-", "-T", "committer.timestamp().local() ++ \"\\n\""], with_offset),
        @"
    2001-02-02 23:22:08.000 +02:17
    [EOF]
    "
    );
}

/// Client offsets render as in stock jj: as given up to jiff's ±25:59,
/// in UTC beyond that, never in jj-daemon's zone.
#[test]
fn test_local_times_with_large_client_offsets() {
    let mut contract = Contract::new();
    contract.write_and_run(&[("a.txt", "hello\n")], &["commit", "-m", "first"]);
    let offset_with = |mins: &'static str| {
        let output = contract.run_with(
            &[
                "log",
                "--no-graph",
                "-r",
                "@-",
                "-T",
                r#"committer.timestamp().local().format("%:z") ++ "\n""#,
            ],
            move |cmd| cmd.env("JJ_TZ_OFFSET_MINS", mins),
        );
        output.stdout.into_raw()
    };
    assert_eq!(offset_with("1200"), "+20:00\n");
    assert_eq!(offset_with("-1559"), "-25:59\n");
    assert_eq!(offset_with("1560"), "+00:00\n");
    assert_eq!(offset_with("99999"), "+00:00\n");
}

/// Descriptions wrap at the client's terminal width, not jj-daemon's.
#[test]
fn test_log_wraps_at_client_width() {
    let mut contract = Contract::new();
    contract.write_and_run(
        &[("a.txt", "hello\n")],
        &[
            "commit",
            "-m",
            "a rather long description that wraps at a narrow terminal width of thirty columns",
        ],
    );
    contract.both(|env, _dir| env.add_config("ui.log-word-wrap = true"));
    fn narrow(cmd: &mut assert_cmd::Command) -> &mut assert_cmd::Command {
        cmd.env("COLUMNS", "30")
    }
    insta::assert_snapshot!(contract.run_with(&["log"], narrow), @"
    @  rlvkpnrz
    │  test.user@example.com
    │  2001-02-02 21:05:08
    │  664942a1
    │  (empty) (no description
    │  set)
    ○  qpvuntsm
    │  test.user@example.com
    │  2001-02-02 21:05:08
    │  1a4151bf
    │  a rather long description
    │  that wraps at a narrow
    │  terminal width of thirty
    │  columns
    ◆  zzzzzzzz root() 00000000
    [EOF]
    ");
    insta::assert_snapshot!(contract.run_with(&["log", "--no-graph"], narrow), @"
    rlvkpnrz test.user@example.com
    2001-02-02 21:05:08 664942a1
    (empty) (no description set)
    qpvuntsm test.user@example.com
    2001-02-02 21:05:08 1a4151bf
    a rather long description that
    wraps at a narrow terminal
    width of thirty columns
    zzzzzzzz root() 00000000
    [EOF]
    ");
}

/// An older jj-daemon would not keep the files `jj file untrack` removes
/// from the tree: jj refuses before sending anything.
#[test]
fn test_older_jj_daemon_refuses_file_untrack() {
    let mut contract = Contract::new();
    contract.daemon.stop();
    let socket = contract.daemon.socket.clone();
    let client = contract.daemon_env.work_dir("client");
    let transactions = std::sync::Arc::default();
    let old = || OtherVersion {
        protocol_version: jj_daemon_api::PROTOCOL_VERSION,
        capabilities: &[jj_daemon_api::capability::EDIT_TEXT],
        transactions: std::sync::Arc::clone(&transactions),
    };
    let output = with_stub(&socket, old(), || client.run_jj(["file", "untrack", "x"]));
    insta::assert_snapshot!(output, @r"
    ------- stderr -------
    Error: jj-daemon is older than jj: it lacks `file.untrack`
    Hint: Restart jj-daemon (stop `jj-daemon serve` and start it again), then run the command again.
    [EOF]
    [exit status: 1]
    ");
    assert!(transactions.lock().unwrap().is_empty(), "nothing was sent");
}
