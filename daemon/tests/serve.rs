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
        while !socket.exists() {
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
    assert!(root.join("registry-a.transactions").is_dir());
    assert!(root.join("registry-b.transactions").is_dir());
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
/// records elsewhere from now on: it warns about the ones it no longer
/// reads, and leaves them where they are.
#[test]
fn test_warns_about_records_left_in_state_dir() {
    let temp_dir = tempfile::tempdir().unwrap();
    let root = temp_dir.path();
    let state_home = root.join("state");
    let old_ledger = state_home.join("jj-daemon/transactions");
    std::fs::create_dir_all(&old_ledger).unwrap();
    std::fs::write(old_ledger.join("t1.toml"), "").unwrap();
    let registry = root.join("registry.toml");
    let args = [Path::new("--registry"), &registry];

    let stderr = Serve::start(&state_home, &root.join("run/daemon.sock"), &args).stop();
    assert!(
        stderr.contains(&format!(
            "jj-daemon: warning: transaction records in {} are no longer read",
            old_ledger.display()
        )),
        "{stderr}"
    );
    assert!(old_ledger.join("t1.toml").exists());

    // Once per new ledger: not again while it has no records of its own...
    let stderr = Serve::start(&state_home, &root.join("run/daemon.sock"), &args).stop();
    assert!(!stderr.contains("warning"), "{stderr}");
    // ...nor once it has some.
    std::fs::write(root.join("registry.transactions/t2.toml"), "").unwrap();
    let stderr = Serve::start(&state_home, &root.join("run/daemon.sock"), &args).stop();
    assert!(!stderr.contains("warning"), "{stderr}");
}
