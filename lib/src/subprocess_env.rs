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
