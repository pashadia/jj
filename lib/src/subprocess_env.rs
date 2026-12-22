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

//! The environment of the programs jj-lib starts for a command, such as the
//! signing programs.
//!
//! By default they inherit the process's environment, as in jj. A process
//! that runs commands for other processes (e.g. a daemon serving jj
//! clients) gives each command the environment of the client that sent it
//! with [`with_env`], and calls [`isolate`] so that a program started
//! outside of [`with_env`] gets an empty environment, never the process's
//! own.

use std::cell::RefCell;
use std::ffi::OsString;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

static ISOLATED: AtomicBool = AtomicBool::new(false);

/// The variables of a [`with_env`] scope.
type Env = Arc<[(OsString, OsString)]>;

thread_local! {
    static SCOPE: RefCell<Option<Env>> = const { RefCell::new(None) };
}

/// From now on, programs started outside of [`with_env`] get an empty
/// environment instead of the process's own.
pub fn isolate() {
    ISOLATED.store(true, Ordering::SeqCst);
}

/// Runs `f`, in which the programs started on this thread get exactly
/// `env` as their environment.
pub fn with_env<T>(
    env: impl IntoIterator<Item = (OsString, OsString)>,
    f: impl FnOnce() -> T,
) -> T {
    struct Restore(Option<Env>);
    impl Drop for Restore {
        fn drop(&mut self) {
            SCOPE.with(|scope| *scope.borrow_mut() = self.0.take());
        }
    }
    let env: Env = env.into_iter().collect();
    let _restore = Restore(SCOPE.with(|scope| scope.borrow_mut().replace(env)));
    f()
}

/// Sets the environment of `command` for the current scope: the one given
/// to [`with_env`], an empty one after [`isolate`], or else the process's
/// own.
///
/// The command's `Debug`, which the signing backends log with
/// `tracing::info!(?command)`, then shows the variables set here, such as
/// `SSH_AUTH_SOCK` or `GNUPGHOME`. jj-daemon keeps jj-lib's events out of
/// the telemetry it exports (`exported` in its `telemetry.rs`); a process
/// that exports them should do the same.
pub fn apply(command: &mut Command) {
    let scoped = SCOPE.with(|scope| scope.borrow().clone());
    match scoped {
        Some(env) => {
            command.env_clear();
            command.envs(env.iter().map(|(key, value)| (key, value)));
        }
        None if ISOLATED.load(Ordering::SeqCst) => {
            command.env_clear();
        }
        None => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn envs(command: &Command) -> Vec<(String, Option<String>)> {
        command
            .get_envs()
            .map(|(key, value)| {
                (
                    key.to_string_lossy().into_owned(),
                    value.map(|value| value.to_string_lossy().into_owned()),
                )
            })
            .collect()
    }

    #[test]
    fn test_scope_is_restored_after_with_env() {
        let env = [("A".into(), "1".into())];
        let inner = with_env(env, || {
            let mut command = Command::new("true");
            apply(&mut command);
            envs(&command)
        });
        assert_eq!(inner, [("A".to_owned(), Some("1".to_owned()))]);
        // Outside the scope (and without isolate() in this test), the
        // command is left as it was.
        let mut command = Command::new("true");
        apply(&mut command);
        assert!(envs(&command).is_empty());
    }

    #[test]
    fn test_nested_scope_wins_and_outer_returns() {
        with_env([("A".into(), "outer".into())], || {
            with_env([("A".into(), "inner".into())], || {
                let mut command = Command::new("true");
                apply(&mut command);
                assert_eq!(envs(&command), [("A".to_owned(), Some("inner".to_owned()))]);
            });
            let mut command = Command::new("true");
            apply(&mut command);
            assert_eq!(envs(&command), [("A".to_owned(), Some("outer".to_owned()))]);
        });
    }

    /// gpg, gpgsm and ssh-keygen get exactly the scope's environment: a fake
    /// program writes its environment down in `$ENV_OUT`, which only the
    /// scope has.
    #[cfg(unix)]
    #[test]
    fn test_signing_programs_get_the_scope() {
        use std::os::unix::fs::PermissionsExt as _;

        use crate::gpg_signing::GpgBackend;
        use crate::gpg_signing::GpgsmBackend;
        use crate::signing::SigningBackend;
        use crate::ssh_signing::SshBackend;

        let dir = tempfile::tempdir().unwrap();
        let program = dir.path().join("fake-signer");
        std::fs::write(
            &program,
            "#!/bin/sh\nenv > \"$ENV_OUT\"\ncat > /dev/null\necho signature\n",
        )
        .unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
        let program = program.into_os_string();
        let backends: [(&str, Box<dyn SigningBackend>); 3] = [
            (
                "gpg",
                Box::new(GpgBackend::new(program.clone(), false, "key".to_owned())),
            ),
            (
                "gpgsm",
                Box::new(GpgsmBackend::new(program.clone(), false, "key".to_owned())),
            ),
            (
                "ssh",
                Box::new(SshBackend::new(
                    program.clone(),
                    None,
                    None,
                    Some("/key.pub".into()),
                )),
            ),
        ];
        let path = std::env::var_os("PATH").unwrap();
        for (name, backend) in backends {
            let out = dir.path().join(format!("{name}.env"));
            let env = [
                ("ENV_OUT".into(), out.clone().into_os_string()),
                // For the fake program's `cat`.
                ("PATH".into(), path.clone()),
            ];
            let signature = with_env(env, || backend.sign(b"data", None)).unwrap();
            assert_eq!(signature, b"signature\n", "{name}");
            let seen = std::fs::read_to_string(&out)
                .unwrap_or_else(|err| panic!("{name} didn't get ENV_OUT: {err}"));
            let mut keys: Vec<&str> = seen
                .lines()
                .filter_map(|line| line.split_once('=').map(|(key, _)| key))
                // `sh` sets these itself.
                .filter(|key| !["PWD", "SHLVL", "_"].contains(key))
                .collect();
            keys.sort_unstable();
            assert_eq!(keys, ["ENV_OUT", "PATH"], "{name}: {seen}");
        }
    }

    #[test]
    fn test_scope_is_per_thread() {
        with_env([("A".into(), "1".into())], || {
            let other = std::thread::spawn(|| {
                let mut command = Command::new("true");
                apply(&mut command);
                envs(&command)
            })
            .join()
            .unwrap();
            assert!(other.is_empty());
        });
    }
}
