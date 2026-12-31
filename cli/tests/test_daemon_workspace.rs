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

//! How jj detects jj-daemon workspaces. Talking to jj-daemon is tested in
//! jj-cli-lib.

use crate::common::CommandOutput;
use crate::common::TestEnvironment;
use crate::common::TestWorkDir;

const IDENTITY: &str = "repository_id = \"repo-1\"\nworkspace_name = \"default\"\n";

/// Writes a jj-daemon workspace's `.jj` in `work_dir`: the guard, the
/// marker, the given identity (if any) and, if `address`, a link to a socket
/// that nobody listens on.
fn write_daemon_workspace(work_dir: &TestWorkDir, identity: Option<&str>, address: bool) {
    work_dir.write_file(".jj/repo/store/type", "jj_daemon");
    work_dir.write_file(".jj/working_copy/type", "jj_daemon");
    if let Some(identity) = identity {
        work_dir.write_file(".jj/working_copy/workspace", identity);
    }
    if address {
        std::os::unix::fs::symlink(
            work_dir.root().join("../run/jj-daemon/daemon.sock"),
            work_dir.root().join(".jj/daemon.sock"),
        )
        .unwrap();
    }
}

/// An OpenTelemetry collector that takes every export. Returns its endpoint,
/// and each export's request line and body.
#[cfg(feature = "otel")]
pub(crate) fn fake_collector() -> (String, std::sync::mpsc::Receiver<(String, Vec<u8>)>) {
    use std::io::BufRead as _;
    use std::io::Read as _;
    use std::io::Write as _;

    let collector = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", collector.local_addr().unwrap());
    let (sender, exports) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for stream in collector.incoming() {
            let mut stream = std::io::BufReader::new(stream.unwrap());
            let mut request_line = String::new();
            stream.read_line(&mut request_line).unwrap();
            let mut length = 0;
            loop {
                let mut header = String::new();
                stream.read_line(&mut header).unwrap();
                if header.trim().is_empty() {
                    break;
                }
                let (name, value) = header.split_once(':').unwrap();
                if name.eq_ignore_ascii_case("content-length") {
                    length = value.trim().parse().unwrap();
                }
            }
            let mut body = vec![0; length];
            stream.read_exact(&mut body).unwrap();
            // Before the answer, so that it is there once jj has exited.
            sender.send((request_line.trim().to_owned(), body)).ok();
            stream
                .into_inner()
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                .unwrap();
        }
    });
    (endpoint, exports)
}

#[test]
fn test_regular_workspace_with_vfs() {
    let test_env = TestEnvironment::default();
    test_env.run_jj_in(".", ["git", "init", "repo"]).success();
    let work_dir = test_env.work_dir("repo");

    // Without --vfs, nothing changes.
    work_dir.run_jj(["status"]).success();

    let output = work_dir.run_jj(["--vfs", "status"]);
    insta::assert_snapshot!(output, @r#"
    ------- stderr -------
    Error: There is no jj-daemon workspace in "$TEST_ENV/repo"
    Hint: --vfs requires a workspace that jj-daemon serves. Drop it to use a regular workspace.
    [EOF]
    [exit status: 1]
    "#);
}

#[test]
fn test_daemon_workspace_not_running() {
    let test_env = TestEnvironment::default();
    let work_dir = test_env.work_dir("ws");
    write_daemon_workspace(&work_dir, Some(IDENTITY), true);

    let output = work_dir.run_jj(["status"]);
    insta::assert_snapshot!(output, @r#"
    ------- stderr -------
    Error: jj-daemon is not running (nothing listens on $TEST_ENV/ws/.jj/daemon.sock)
    Caused by: No such file or directory (os error 2)
    Hint: jj doesn't start jj-daemon. Start it, or ask whoever runs it on this machine.
    [EOF]
    [exit status: 1]
    "#);
}

// Found from a subdirectory and through -R, as stock jj finds workspaces.

#[test]
fn test_daemon_workspace_not_running_from_a_subdirectory() {
    let test_env = TestEnvironment::default();
    let work_dir = test_env.work_dir("ws");
    write_daemon_workspace(&work_dir, Some(IDENTITY), true);

    let sub_dir = work_dir.create_dir_all("sub");
    let output = sub_dir.run_jj(["status"]);
    insta::assert_snapshot!(output.normalize_stderr_with(|s| s.lines().next().unwrap().to_owned()), @r"
    ------- stderr -------
    Error: jj-daemon is not running (nothing listens on $TEST_ENV/ws/.jj/daemon.sock)[EOF]
    [exit status: 1]
    ");
}

#[test]
fn test_daemon_workspace_not_running_through_repository_flag() {
    let test_env = TestEnvironment::default();
    let work_dir = test_env.work_dir("ws");
    write_daemon_workspace(&work_dir, Some(IDENTITY), true);

    let output = test_env.run_jj_in(".", ["status", "-R", "ws"]);
    insta::assert_snapshot!(output.normalize_stderr_with(|s| s.lines().next().unwrap().to_owned()), @r"
    ------- stderr -------
    Error: jj-daemon is not running (nothing listens on $TEST_ENV/ws/.jj/daemon.sock)[EOF]
    [exit status: 1]
    ");
}

/// --vfs is accepted in a jj-daemon workspace.
#[test]
fn test_daemon_workspace_not_running_with_vfs() {
    let test_env = TestEnvironment::default();
    let work_dir = test_env.work_dir("ws");
    write_daemon_workspace(&work_dir, Some(IDENTITY), true);

    let output = work_dir.run_jj(["--vfs", "status"]);
    insta::assert_snapshot!(output.normalize_stderr_with(|s| s.lines().next().unwrap().to_owned()), @r"
    ------- stderr -------
    Error: jj-daemon is not running (nothing listens on $TEST_ENV/ws/.jj/daemon.sock)[EOF]
    [exit status: 1]
    ");
}

/// The request lines of what `jj status` in `work_dir` exported to a
/// collector of its own, with `OTEL_TRACES_SAMPLER=parentbased_always_off`
/// (the sampler jj-daemon and jjfsd get) and `traceparent`, by the time jj
/// exited.
#[cfg(feature = "otel")]
fn exported_status_traces(work_dir: &TestWorkDir, traceparent: Option<&str>) -> Vec<String> {
    let (endpoint, exports) = fake_collector();
    let output = work_dir.run_jj_with(|cmd| {
        cmd.arg("status")
            .env("OTEL_EXPORTER_OTLP_ENDPOINT", &endpoint)
            .env("OTEL_TRACES_SAMPLER", "parentbased_always_off");
        if let Some(traceparent) = traceparent {
            cmd.env("TRACEPARENT", traceparent);
        }
        cmd
    });
    // jj-daemon isn't running; the command's span is exported anyway, by
    // the time jj exits.
    assert_eq!(output.status.code(), Some(1), "{output}");
    exports
        .try_iter()
        .map(|(request_line, _)| request_line)
        .collect()
}

/// jj starts a trace for each command also with the sampler that jj-daemon
/// and jjfsd get, `parentbased_always_off`.
#[cfg(feature = "otel")]
#[test]
fn test_daemon_workspace_command_is_traced_whatever_the_sampler() {
    let test_env = TestEnvironment::default();
    let work_dir = test_env.work_dir("ws");
    write_daemon_workspace(&work_dir, Some(IDENTITY), true);

    // jj drops the span if the collector takes longer than half a second,
    // which can happen on a loaded machine: try a few times.
    let exported = (0..5)
        .map(|_| exported_status_traces(&work_dir, None))
        .find(|lines| !lines.is_empty());
    assert_eq!(exported.unwrap(), ["POST /v1/traces HTTP/1.1"]);
}

/// jj exports nothing for a command whose `TRACEPARENT` is not sampled.
#[cfg(feature = "otel")]
#[test]
fn test_daemon_workspace_command_with_unsampled_parent_is_not_exported() {
    let test_env = TestEnvironment::default();
    let work_dir = test_env.work_dir("ws");
    write_daemon_workspace(&work_dir, Some(IDENTITY), true);

    let exported = exported_status_traces(
        &work_dir,
        Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00"),
    );
    assert_eq!(exported, Vec::<String>::new());
}

/// A collector that takes the connection and never answers holds jj up for
/// half a second at exit, not for the SDK's 5 s.
#[cfg(feature = "otel")]
#[test]
fn test_daemon_workspace_stalled_collector_does_not_hold_up_jj() {
    /// How long `jj status` takes in a workspace of its own whose jj-daemon
    /// isn't running, exporting to `endpoint`.
    fn status_time(endpoint: &str) -> std::time::Duration {
        let test_env = TestEnvironment::default();
        let work_dir = test_env.work_dir("ws");
        write_daemon_workspace(&work_dir, Some(IDENTITY), true);
        let start = std::time::Instant::now();
        let output = work_dir.run_jj_with(|cmd| {
            cmd.arg("status")
                .env("OTEL_EXPORTER_OTLP_ENDPOINT", endpoint)
        });
        assert_eq!(output.status.code(), Some(1), "{output}");
        start.elapsed()
    }

    // The kernel accepts connections into the backlog; nobody reads them.
    let collector = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let stalled = format!("http://{}", collector.local_addr().unwrap());
    // Each run waits out jj's 3 s for jj-daemon to listen: run both at once.
    let (without, with) = std::thread::scope(|scope| {
        let without = scope.spawn(|| status_time(""));
        let with = status_time(&stalled);
        (without.join().unwrap(), with)
    });
    // Well over 0.5 s for a loaded machine, well under 5 s.
    assert!(
        with < without + std::time::Duration::from_secs(3),
        "{with:?} with the collector, {without:?} without"
    );
}

#[test]
fn test_daemon_workspace_identity_errors() {
    let test_env = TestEnvironment::default();
    let work_dir = test_env.work_dir("ws");
    write_daemon_workspace(&work_dir, None, true);

    let output = work_dir.run_jj(["status"]);
    insta::assert_snapshot!(output, @r#"
    ------- stderr -------
    Error: Cannot read the jj-daemon workspace identity $TEST_ENV/ws/.jj/working_copy/workspace
    Caused by: No such file or directory (os error 2)
    [EOF]
    [exit status: 1]
    "#);

    work_dir.write_file(".jj/working_copy/workspace", "repository_id = \"repo-1\"\n");
    let output = work_dir.run_jj(["status"]);
    insta::assert_snapshot!(output, @r#"
    ------- stderr -------
    Error: The jj-daemon workspace identity $TEST_ENV/ws/.jj/working_copy/workspace has no workspace_name
    [EOF]
    [exit status: 1]
    "#);
}

#[test]
fn test_daemon_workspace_no_address() {
    let test_env = TestEnvironment::default();
    let work_dir = test_env.work_dir("ws");
    write_daemon_workspace(&work_dir, Some(IDENTITY), false);

    let output = work_dir.run_jj(["status"]);
    insta::assert_snapshot!(output, @r#"
    ------- stderr -------
    Error: The jj-daemon workspace at $TEST_ENV/ws has no jj-daemon address
    [EOF]
    [exit status: 1]
    "#);
}

/// With jj-daemon down, `jj workspace fetch` fails after about 3 s: a
/// jj-daemon that is restarting gets that long to listen again, not the 5 s
/// that one restarting in the middle of a command gets.
#[test]
fn test_daemon_workspace_fetch_not_running_fails_fast() {
    let test_env = TestEnvironment::default();
    let work_dir = test_env.work_dir("ws");
    write_daemon_workspace(&work_dir, Some(IDENTITY), true);

    let start = std::time::Instant::now();
    let output = work_dir.run_jj(["workspace", "fetch"]);
    let elapsed = start.elapsed();
    insta::assert_snapshot!(output.normalize_stderr_with(|s| s.lines().next().unwrap().to_owned()), @r"
    ------- stderr -------
    Error: jj-daemon is not running (nothing listens on $TEST_ENV/ws/.jj/daemon.sock)[EOF]
    [exit status: 1]
    ");
    assert!(
        elapsed >= std::time::Duration::from_millis(2900),
        "took {elapsed:?}"
    );
    assert!(
        elapsed < std::time::Duration::from_secs(5),
        "took {elapsed:?}"
    );
}

/// Runs `jj status` in `work_dir`, and checks that it failed after about
/// 3 s: a jj-daemon that is restarting gets that long to listen again, not
/// the 5 s that one restarting during a command gets.
#[must_use]
fn status_failing_fast(work_dir: &TestWorkDir) -> CommandOutput {
    let start = std::time::Instant::now();
    let output = work_dir.run_jj(["status"]);
    let elapsed = start.elapsed();
    assert!(
        elapsed >= std::time::Duration::from_millis(2900),
        "took {elapsed:?}"
    );
    assert!(
        elapsed < std::time::Duration::from_secs(5),
        "took {elapsed:?}"
    );
    output.normalize_stderr_with(|s| s.lines().take(2).collect::<Vec<_>>().join("\n"))
}

/// With jj-daemon down, jj fails after about 3 s with the error above.
#[test]
fn test_daemon_workspace_not_running_fails_fast() {
    let test_env = TestEnvironment::default();
    let work_dir = test_env.work_dir("ws");
    write_daemon_workspace(&work_dir, Some(IDENTITY), true);

    insta::assert_snapshot!(status_failing_fast(&work_dir), @r"
    ------- stderr -------
    Error: jj-daemon is not running (nothing listens on $TEST_ENV/ws/.jj/daemon.sock)
    Caused by: No such file or directory (os error 2)[EOF]
    [exit status: 1]
    ");
}

/// Likewise when a stale socket refuses connections.
#[test]
fn test_daemon_workspace_stale_socket_fails_fast() {
    let test_env = TestEnvironment::default();
    let work_dir = test_env.work_dir("ws");
    write_daemon_workspace(&work_dir, Some(IDENTITY), true);

    // A jj-daemon that was killed leaves its socket behind.
    let run_dir = test_env.env_root().join("run/jj-daemon");
    std::fs::create_dir_all(&run_dir).unwrap();
    std::fs::set_permissions(
        &run_dir,
        std::os::unix::fs::PermissionsExt::from_mode(0o700),
    )
    .unwrap();
    drop(std::os::unix::net::UnixListener::bind(run_dir.join("daemon.sock")).unwrap());
    insta::assert_snapshot!(status_failing_fast(&work_dir), @r"
    ------- stderr -------
    Error: jj-daemon is not running (nothing listens on $TEST_ENV/ws/.jj/daemon.sock)
    Caused by: Connection refused (os error 111)[EOF]
    [exit status: 1]
    ");
}
