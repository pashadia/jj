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

//! The command lock of a VFS workspace: held from a command's snapshot to its
//! publish, and by snapshots that jjfsd asks for. Unlike std's `Mutex`, a take
//! can give up after a while, without a thread of its own.

use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::PoisonError;
use std::time::Duration;
use std::time::Instant;

/// How often a waiting take checks whether its caller went away.
const GONE_POLL: Duration = Duration::from_millis(100);

/// The command lock of a VFS workspace.
#[derive(Default)]
pub(crate) struct CommandLock {
    /// Whether a take holds the lock. Held only to read or change it, never
    /// across a command's work.
    held: Mutex<bool>,
    /// Notified when the lock is let go.
    released: Condvar,
}

/// A held command lock, let go on drop.
pub(crate) struct CommandGuard<'a> {
    lock: &'a CommandLock,
}

/// Why a timed take did not take the lock.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum NotTaken {
    /// The lock was still held when the wait ran out.
    Busy,
    /// The caller went away while waiting.
    Gone,
}

impl CommandLock {
    /// The `held` flag. Its mutex is never held while code that can panic
    /// runs, but a poisoned one is taken anyway: the flag is always valid.
    fn state(&self) -> MutexGuard<'_, bool> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Takes the lock if no one holds it.
    pub(crate) fn try_lock(&self) -> Option<CommandGuard<'_>> {
        let mut held = self.state();
        if *held {
            return None;
        }
        *held = true;
        Some(CommandGuard { lock: self })
    }

    /// Takes the lock, waiting as long as it takes.
    pub(crate) fn lock(&self) -> CommandGuard<'_> {
        let mut held = self.state();
        while *held {
            held = self
                .released
                .wait(held)
                .unwrap_or_else(PoisonError::into_inner);
        }
        *held = true;
        CommandGuard { lock: self }
    }

    /// Takes the lock, waiting at most `wait` for its holder to let go, and
    /// giving up when `gone` returns true (checked before the lock is taken,
    /// and every [`GONE_POLL`] while waiting). A take that gave up never
    /// holds the lock later. Takes are not in FIFO order.
    pub(crate) fn lock_within(
        &self,
        wait: Duration,
        gone: &dyn Fn() -> bool,
    ) -> Result<CommandGuard<'_>, NotTaken> {
        let started = Instant::now();
        let mut held = self.state();
        loop {
            if gone() {
                return Err(NotTaken::Gone);
            }
            if !*held {
                *held = true;
                return Ok(CommandGuard { lock: self });
            }
            let Some(left) = wait
                .checked_sub(started.elapsed())
                .filter(|left| !left.is_zero())
            else {
                return Err(NotTaken::Busy);
            };
            held = self
                .released
                .wait_timeout(held, left.min(GONE_POLL))
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }
}

impl Drop for CommandGuard<'_> {
    fn drop(&mut self) {
        *self.lock.state() = false;
        self.lock.released.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;

    use super::*;

    /// Waits until `lock` is held by someone else.
    fn wait_held(lock: &CommandLock) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !*lock.state() {
            assert!(Instant::now() < deadline, "the lock was never taken");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn test_try_lock() {
        let lock = CommandLock::default();
        let held = lock.try_lock().unwrap();
        assert!(lock.try_lock().is_none());
        drop(held);
        assert!(lock.try_lock().is_some());
    }

    /// A release wakes a waiting take at once, not at its next poll: the
    /// waiter starts right away, so a polling take would see the release
    /// about 70 ms after it.
    #[test]
    fn test_release_wakes_before_the_next_poll() {
        let lock = CommandLock::default();
        let lag = std::thread::scope(|scope| {
            let held = lock.lock();
            let waiter = scope.spawn(|| {
                let guard = lock.lock_within(Duration::from_secs(30), &|| false);
                let at = Instant::now();
                assert!(guard.is_ok());
                at
            });
            wait_held(&lock);
            std::thread::sleep(Duration::from_millis(30));
            let released = Instant::now();
            drop(held);
            waiter.join().unwrap().saturating_duration_since(released)
        });
        assert!(lag < Duration::from_millis(40), "{lag:?}");
    }

    /// A take gives up at its deadline, and the lock stays its holder's.
    #[test]
    fn test_gives_up_at_the_deadline() {
        let lock = CommandLock::default();
        let held = lock.lock();
        let started = Instant::now();
        let taken = lock.lock_within(Duration::from_millis(200), &|| false);
        assert_eq!(taken.err(), Some(NotTaken::Busy));
        let waited = started.elapsed();
        assert!(waited >= Duration::from_millis(200), "{waited:?}");
        assert!(waited < Duration::from_secs(5), "{waited:?}");
        drop(held);
        assert!(lock.try_lock().is_some());
    }

    /// A take that gave up never takes the lock afterwards.
    #[test]
    fn test_no_take_after_giving_up() {
        let lock = CommandLock::default();
        let held = lock.lock();
        lock.lock_within(Duration::from_millis(50), &|| false)
            .err()
            .unwrap();
        drop(held);
        // Taken by no one, at once.
        assert!(lock.try_lock().is_some());
    }

    /// A release before the deadline wakes a waiting take at once, not at a
    /// poll.
    #[test]
    fn test_release_wakes_the_waiter() {
        let lock = CommandLock::default();
        std::thread::scope(|scope| {
            let held = lock.lock();
            let waiter = scope.spawn(|| {
                let started = Instant::now();
                let taken = lock.lock_within(Duration::from_secs(30), &|| false);
                (taken.is_ok(), started.elapsed())
            });
            std::thread::sleep(Duration::from_millis(50));
            drop(held);
            let (taken, waited) = waiter.join().unwrap();
            assert!(taken);
            assert!(waited < Duration::from_secs(10), "{waited:?}");
        });
        assert!(lock.try_lock().is_some());
    }

    /// A take stops waiting once its caller is gone, and doesn't take the
    /// lock even when it is let go at the same time.
    #[test]
    fn test_gone_racing_release() {
        let lock = CommandLock::default();
        let gone = AtomicBool::new(false);
        std::thread::scope(|scope| {
            let held = lock.lock();
            let waiter = scope.spawn(|| {
                lock.lock_within(Duration::from_secs(30), &|| gone.load(Ordering::SeqCst))
                    .err()
            });
            std::thread::sleep(Duration::from_millis(20));
            gone.store(true, Ordering::SeqCst);
            drop(held);
            assert_eq!(waiter.join().unwrap(), Some(NotTaken::Gone));
        });
        assert!(lock.try_lock().is_some());
    }

    /// A caller gone before the take never takes even a free lock.
    #[test]
    fn test_gone_before_the_take() {
        let lock = CommandLock::default();
        assert_eq!(
            lock.lock_within(Duration::from_secs(30), &|| true).err(),
            Some(NotTaken::Gone)
        );
        assert!(lock.try_lock().is_some());
    }

    /// A holder that panicked let go of the lock: a command that panicked
    /// left nothing half-done that the lock protects.
    #[test]
    fn test_panicked_holder_lets_go() {
        let lock = CommandLock::default();
        std::thread::scope(|scope| {
            let holder = scope.spawn(|| {
                let _held = lock.lock();
                panic!("holder panics");
            });
            holder.join().unwrap_err();
        });
        assert!(lock.lock_within(Duration::ZERO, &|| false).is_ok());
    }

    /// Unbounded takes wait for each other.
    #[test]
    fn test_lock_waits() {
        let lock = CommandLock::default();
        std::thread::scope(|scope| {
            let held = lock.lock();
            let waiter = scope.spawn(|| drop(lock.lock()));
            wait_held(&lock);
            std::thread::sleep(Duration::from_millis(20));
            assert!(!waiter.is_finished());
            drop(held);
            waiter.join().unwrap();
        });
    }
}
