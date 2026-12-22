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

//! `jj-daemon serve` as a process.

use std::io::Read as _;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::process::Child;
use std::process::Command;
use std::process::Stdio;
use std::time::Duration;
use std::time::Instant;

/// A `jj-daemon serve` process, killed when dropped.
struct Serve(Child);

impl Serve {
    /// Starts `jj-daemon serve` with `args` and this user's state in
    /// `state_home`, and waits until it listens on `socket`.
    fn start(state_home: &Path, socket: &Path, args: &[&Path]) -> Self {
        // A killed jj-daemon leaves its socket behind.
        std::fs::remove_file(socket).ok();
        let mut command = Command::new(env!("CARGO_BIN_EXE_jj-daemon"));
        command
            .arg("serve")
            .arg("--socket")
            .arg(socket)
            .env("XDG_STATE_HOME", state_home)
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        for pair in args.chunks(2) {
            command.arg(pair[0]).arg(pair[1]);
        }
        let mut serve = Self(command.spawn().unwrap());
        let deadline = Instant::now() + Duration::from_secs(30);
        // The socket file appears before jj-daemon listens on it.
        while std::os::unix::net::UnixStream::connect(socket).is_err() {
            if let Some(status) = serve.0.try_wait().unwrap() {
                let mut stderr = String::new();
                serve
                    .0
                    .stderr
                    .take()
                    .unwrap()
                    .read_to_string(&mut stderr)
                    .unwrap();
                panic!("jj-daemon exited with {status}: {stderr}");
            }
            assert!(Instant::now() < deadline, "jj-daemon didn't start");
            std::thread::sleep(Duration::from_millis(20));
        }
        serve
    }
}

impl Serve {
    /// Stops the process, and returns what it wrote to stderr.
    fn stop(mut self) -> String {
        self.0.kill().unwrap();
        self.0.wait().unwrap();
        let mut stderr = String::new();
        self.0
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut stderr)
            .unwrap();
        stderr
    }
}

impl Serve {
    /// Sends SIGTERM, as `kill` and `systemctl stop` do, and waits for the
    /// process to exit: returns its status and what it wrote to stderr.
    fn terminate(mut self) -> (std::process::ExitStatus, String) {
        let killed = Command::new("kill")
            .arg("-TERM")
            .arg(self.0.id().to_string())
            .status()
            .unwrap();
        assert!(killed.success());
        let deadline = Instant::now() + Duration::from_secs(30);
        let status = loop {
            if let Some(status) = self.0.try_wait().unwrap() {
                break status;
            }
            assert!(
                Instant::now() < deadline,
                "jj-daemon didn't stop on SIGTERM"
            );
            std::thread::sleep(Duration::from_millis(20));
        };
        let mut stderr = String::new();
        self.0
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut stderr)
            .unwrap();
        (status, stderr)
    }
}

impl Drop for Serve {
    fn drop(&mut self) {
        self.0.kill().ok();
        self.0.wait().ok();
    }
}

/// Two jj-daemons of one user, with their own sockets and registries (here
/// in one directory), run side by side: each keeps its transaction records
/// next to its registry, not in the shared state directory.
#[test]
fn test_two_daemons_with_their_own_registries() {
    let temp_dir = tempfile::tempdir().unwrap();
    let root = temp_dir.path();
    let state_home = root.join("state");
    let (socket_a, socket_b) = (root.join("a/daemon.sock"), root.join("b/daemon.sock"));
    let (registry_a, registry_b) = (root.join("registry-a.toml"), root.join("registry-b.toml"));
    let registry = Path::new("--registry");

    let _a = Serve::start(&state_home, &socket_a, &[registry, &registry_a]);
    let _b = Serve::start(&state_home, &socket_b, &[registry, &registry_b]);
    assert!(root.join("registry-a.toml.transactions").is_dir());
    assert!(root.join("registry-b.toml.transactions").is_dir());
    assert!(!state_home.join("jj-daemon/transactions").exists());
    // jj-daemon creates the socket's directory private to the user.
    for socket in [&socket_a, &socket_b] {
        let mode = std::fs::metadata(socket.parent().unwrap())
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o700, "{}", socket.display());
    }
}

/// Without `--registry`, the records stay in the user's state directory.
#[test]
fn test_records_in_state_dir_by_default() {
    let temp_dir = tempfile::tempdir().unwrap();
    let root = temp_dir.path();
    let state_home = root.join("state");
    let _serve = Serve::start(&state_home, &root.join("run/daemon.sock"), &[]);
    assert!(state_home.join("jj-daemon/transactions").is_dir());
}

/// A jj-daemon that gets `--registry` after it ran without it keeps its
/// records elsewhere from now on. At its first start with the new ledger,
/// it copies there the default ledger's records of the workspaces in its
/// registry, so that a command re-sent across that restart doesn't run
/// twice; it leaves the others, and the originals, where they are. Once.
#[test]
fn test_carries_over_the_records_of_its_workspaces() {
    let temp_dir = tempfile::tempdir().unwrap();
    let root = temp_dir.path();
    let state_home = root.join("state");
    let old_ledger = state_home.join("jj-daemon/transactions");
    std::fs::create_dir_all(&old_ledger).unwrap();
    let record = |repository_id: &str| {
        format!("repository_id = \"{repository_id}\"\nworkspace_name = \"default\"\n")
    };
    std::fs::write(old_ledger.join("mine.toml"), record("repo-1")).unwrap();
    std::fs::write(old_ledger.join("other.toml"), record("repo-2")).unwrap();
    let registry = root.join("registry.toml");
    jj_daemon::registry::add(
        &registry,
        &jj_daemon::registry::Entry {
            repository_id: "repo-1".to_owned(),
            workspace_name: "default".to_owned(),
            backing_root: root.join("backing"),
            client_root: root.join("client"),
            kind: jj_daemon::registry::Kind::Local,
        },
    )
    .unwrap();
    let args = [Path::new("--registry"), &registry];
    let new_ledger = root.join("registry.toml.transactions");

    let stderr = Serve::start(&state_home, &root.join("run/daemon.sock"), &args).stop();
    assert!(!stderr.contains("warning"), "{stderr}");
    assert!(stderr.contains("copied 1 transaction record"), "{stderr}");
    assert_eq!(
        std::fs::read_to_string(new_ledger.join("mine.toml")).unwrap(),
        record("repo-1")
    );
    assert!(!new_ledger.join("other.toml").exists());
    assert!(old_ledger.join("mine.toml").exists());

    // Once: a record removed since isn't copied again.
    std::fs::remove_file(new_ledger.join("mine.toml")).unwrap();
    let stderr = Serve::start(&state_home, &root.join("run/daemon.sock"), &args).stop();
    assert!(!stderr.contains("copied"), "{stderr}");
    assert!(!new_ledger.join("mine.toml").exists());
}

/// A new jj-daemon with a registry of its own (none existed before) never
/// kept records anywhere: the default ledger's records belong to the
/// jj-daemon without `--registry`, so there is nothing to warn about.
#[test]
fn test_no_warning_for_a_new_registry() {
    let temp_dir = tempfile::tempdir().unwrap();
    let root = temp_dir.path();
    let state_home = root.join("state");
    // The user's default jj-daemon ran commands recently.
    let default_ledger = state_home.join("jj-daemon/transactions");
    std::fs::create_dir_all(&default_ledger).unwrap();
    std::fs::write(default_ledger.join("t1.toml"), "").unwrap();
    // A registry that never existed: this jj-daemon has no history.
    let registry = root.join("new/registry.toml");
    std::fs::create_dir_all(registry.parent().unwrap()).unwrap();
    let args = [Path::new("--registry"), &registry];

    let stderr = Serve::start(&state_home, &root.join("run/daemon.sock"), &args).stop();
    assert!(!stderr.contains("warning"), "{stderr}");
}

/// A second jj-daemon on the socket of a running one, with another
/// `--registry` (so another ledger, whose lock doesn't stop it), refuses to
/// start: it must not replace the running one's socket.
#[test]
fn test_second_daemon_on_a_live_socket_refuses_to_start() {
    use std::os::unix::fs::MetadataExt as _;
    let temp_dir = tempfile::tempdir().unwrap();
    let root = temp_dir.path();
    let state_home = root.join("state");
    let socket = root.join("run/daemon.sock");
    let (registry_a, registry_b) = (root.join("registry-a.toml"), root.join("registry-b.toml"));
    let _a = Serve::start(
        &state_home,
        &socket,
        &[Path::new("--registry"), &registry_a],
    );
    let inode = std::fs::metadata(&socket).unwrap().ino();

    let mut b = Command::new(env!("CARGO_BIN_EXE_jj-daemon"))
        .arg("serve")
        .arg("--socket")
        .arg(&socket)
        .arg("--registry")
        .arg(&registry_b)
        .env("XDG_STATE_HOME", &state_home)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    let status = loop {
        if let Some(status) = b.try_wait().unwrap() {
            break Some(status);
        }
        if Instant::now() > deadline {
            break None;
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let Some(status) = status else {
        b.kill().ok();
        b.wait().ok();
        panic!("the second jj-daemon kept running on the first one's socket");
    };
    let mut stderr = String::new();
    b.stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    assert!(!status.success(), "{stderr}");
    assert!(
        stderr.contains("Another jj-daemon is serving on"),
        "{stderr}"
    );
    assert!(!stderr.contains("listening on"), "{stderr}");
    assert_eq!(
        std::fs::metadata(&socket).unwrap().ino(),
        inode,
        "the socket was replaced"
    );
}

/// Runs `jj-daemon debug stats --socket socket`, and parses its JSON.
fn debug_stats(socket: &Path) -> serde_json::Value {
    let output = Command::new(env!("CARGO_BIN_EXE_jj-daemon"))
        .args(["debug", "stats", "--socket"])
        .arg(socket)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

/// `jj-daemon debug stats` prints a running jj-daemon's counters as JSON,
/// so a test in another process can take their difference around some work
/// in a mount.
#[test]
fn test_debug_stats() {
    let temp_dir = tempfile::tempdir().unwrap();
    let root = temp_dir.path();
    let socket = root.join("run/daemon.sock");
    let registry = root.join("registry.toml");
    let _serve = Serve::start(
        &root.join("state"),
        &socket,
        &[Path::new("--registry"), &registry],
    );

    let before = debug_stats(&socket);
    assert_eq!(before["fetches"], serde_json::json!({}));
    assert_eq!(
        before["fetches_other"],
        serde_json::json!({"count": 0, "bytes": 0})
    );
    assert_eq!(before["cache_hits"], serde_json::json!({}));
    assert_eq!(
        before["cache_hits_other"],
        serde_json::json!({"count": 0, "bytes": 0})
    );
    assert_eq!(before["capped"], false);
    for method in [
        "hello",
        "list_workspaces",
        "read_tree",
        "stat_file",
        "read_file",
        "write_file",
        "read_symlink",
        "write_symlink",
    ] {
        assert_eq!(before["vfs_requests"][method], 0, "{method}");
    }

    // A VFS request, as jjfsd sends it.
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let socket = socket.clone();
            let channel = tonic::transport::Endpoint::from_static("http://jj-daemon.invalid")
                .connect_with_connector(tower::service_fn(move |_| {
                    let socket = socket.clone();
                    async move {
                        Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(
                            tokio::net::UnixStream::connect(socket).await?,
                        ))
                    }
                }))
                .await
                .unwrap();
            jjfsd_proto::v1alpha::vfs_objects_client::VfsObjectsClient::new(channel)
                .list_workspaces(jjfsd_proto::v1alpha::ListWorkspacesRequest::default())
                .await
                .unwrap();
        });
    let after = debug_stats(&socket);
    assert_eq!(after["vfs_requests"]["list_workspaces"], 1);
    assert_eq!(after["vfs_requests"]["read_file"], 0);
}

/// SIGTERM stops jj-daemon as Ctrl-C does: it exits with 0 and removes its
/// socket.
#[test]
fn test_sigterm_stops_cleanly() {
    let temp_dir = tempfile::tempdir().unwrap();
    let root = temp_dir.path();
    let socket = root.join("run/daemon.sock");
    let registry = root.join("registry.toml");
    let serve = Serve::start(
        &root.join("state"),
        &socket,
        &[Path::new("--registry"), &registry],
    );
    let (status, stderr) = serve.terminate();
    assert!(status.success(), "jj-daemon exited with {status}: {stderr}");
    assert!(stderr.contains("jj-daemon: stopped"), "{stderr}");
    assert!(!socket.exists(), "jj-daemon left its socket behind");
}

/// A second SIGTERM stops jj-daemon at once, while the first one's stop
/// still waits for a request in flight: here a `RunQuery` stream that
/// never sends, which the graceful drain would wait for forever.
#[tokio::test(flavor = "multi_thread")]
async fn test_second_sigterm_stops_at_once() {
    let temp_dir = tempfile::tempdir().unwrap();
    let root = temp_dir.path();
    let socket = root.join("run/daemon.sock");
    let registry = root.join("registry.toml");
    let mut serve = Serve::start(
        &root.join("state"),
        &socket,
        &[Path::new("--registry"), &registry],
    );
    let path = socket.clone();
    let channel = tonic::transport::Endpoint::from_static("http://jj-daemon.invalid")
        .connect_with_connector(tower::service_fn(move |_| {
            let path = path.clone();
            async move {
                Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(
                    tokio::net::UnixStream::connect(path).await?,
                ))
            }
        }))
        .await
        .unwrap();
    let (_open, rx) = tokio::sync::mpsc::channel(1);
    let _in_flight = tokio::spawn(async move {
        jj_daemon_api::v1alpha::query_service_client::QueryServiceClient::new(channel)
            .run_query(tokio_stream::wrappers::ReceiverStream::new(rx))
            .await
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    let exited = |serve: &mut Serve, within: Duration| {
        let deadline = Instant::now() + within;
        while Instant::now() < deadline {
            if serve.0.try_wait().unwrap().is_some() {
                return true;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        false
    };
    let term = |serve: &Serve| {
        let killed = Command::new("kill")
            .arg("-TERM")
            .arg(serve.0.id().to_string())
            .status()
            .unwrap();
        assert!(killed.success());
    };

    term(&serve);
    assert!(
        !exited(&mut serve, Duration::from_secs(2)),
        "jj-daemon stopped without waiting for the request in flight"
    );
    term(&serve);
    assert!(
        exited(&mut serve, Duration::from_secs(5)),
        "a second SIGTERM didn't stop jj-daemon"
    );
}
