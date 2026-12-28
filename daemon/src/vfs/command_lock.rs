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
//! can give up after a while, without a thread of its own, and need not count
//! the time its holder waits on the user's editor.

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
    /// Held only to read or change the state, never across a command's work.
    state: Mutex<State>,
    /// Notified when the lock is let go, and when its holder starts or stops
    /// waiting on the user.
    changed: Condvar,
}

#[derive(Default)]
struct State {
    /// Whether a take holds the lock.
    held: bool,
    /// Since when the holder waits on the user, if it does now.
    interacting_since: Option<Instant>,
    /// How long holders waited on the user, in waits that ended.
    interacted: Duration,
}

impl State {
    /// How long holders have waited on the user until `now`.
    fn interaction_until(&self, now: Instant) -> Duration {
        self.interacted
            + self
                .interacting_since
                .map_or(Duration::ZERO, |since| now.saturating_duration_since(since))
    }

    fn end_interaction(&mut self) {
        if let Some(since) = self.interacting_since.take() {
            self.interacted += since.elapsed();
        }
    }
}

/// How long a timed take waits for the lock.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Wait {
    /// At most this long, not counting the time holders wait on the user.
    pub(crate) budget: Duration,
    /// At most this long in all.
    pub(crate) ceiling: Duration,
}

impl Wait {
    /// At most `wait` in all, whatever the holder waits on.
    pub(crate) const fn fixed(wait: Duration) -> Self {
        Self {
            budget: wait,
            ceiling: wait,
        }
    }
}

/// A held command lock, let go on drop.
pub(crate) struct CommandGuard<'a> {
    lock: &'a CommandLock,
}

/// The holder of a command lock waits on the user while this lives
/// ([`CommandGuard::interacting`]).
pub(crate) struct Interaction<'a> {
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
    /// The state. Its mutex is never held while code that can panic runs,
    /// but a poisoned one is taken anyway: the state is always valid.
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Takes the lock if no one holds it.
    pub(crate) fn try_lock(&self) -> Option<CommandGuard<'_>> {
        let mut state = self.state();
        if state.held {
            return None;
        }
        state.held = true;
        Some(CommandGuard { lock: self })
    }

    /// Takes the lock, waiting as long as it takes.
    pub(crate) fn lock(&self) -> CommandGuard<'_> {
        let mut state = self.state();
        while state.held {
            state = self
                .changed
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
        state.held = true;
        CommandGuard { lock: self }
    }

    /// Takes the lock, waiting for its holders to let go at most
    /// `wait.budget` not counting the time they wait on the user
    /// ([`CommandGuard::interacting`]), and at most `wait.ceiling` in all.
    /// Gives up when `gone` returns true (checked before the lock is taken,
    /// and every [`GONE_POLL`] while waiting). A take that gave up never
    /// holds the lock later. Takes are not in FIFO order.
    pub(crate) fn lock_within(
        &self,
        wait: Wait,
        gone: &dyn Fn() -> bool,
    ) -> Result<CommandGuard<'_>, NotTaken> {
        let started = Instant::now();
        let mut state = self.state();
        let interaction_before = state.interaction_until(started);
        loop {
            if gone() {
                return Err(NotTaken::Gone);
            }
            if !state.held {
                state.held = true;
                return Ok(CommandGuard { lock: self });
            }
            let now = Instant::now();
            let spent = now.saturating_duration_since(started);
            let counted = spent.saturating_sub(
                state
                    .interaction_until(now)
                    .saturating_sub(interaction_before),
            );
            let Some(left) = wait
                .budget
                .checked_sub(counted)
                .zip(wait.ceiling.checked_sub(spent))
                .map(|(budget_left, ceiling_left)| budget_left.min(ceiling_left))
                .filter(|left| !left.is_zero())
            else {
                return Err(NotTaken::Busy);
            };
            state = self
                .changed
                .wait_timeout(state, left.min(GONE_POLL))
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }

    /// Whether the holder waits on the user now.
    #[cfg(test)]
    pub(crate) fn is_interacting(&self) -> bool {
        self.state().interacting_since.is_some()
    }
}

impl CommandGuard<'_> {
    /// Marks the holder as waiting on the user (an editor) until the returned
    /// value is dropped: timed takes don't count that time against their
    /// budget. Whatever ends the wait (an answer, an error, a panic), the
    /// drop ends the mark.
    pub(crate) fn interacting(&self) -> Interaction<'_> {
        self.lock.state().interacting_since = Some(Instant::now());
        self.lock.changed.notify_all();
        Interaction { lock: self.lock }
    }
}

impl Drop for Interaction<'_> {
    fn drop(&mut self) {
        self.lock.state().end_interaction();
        self.lock.changed.notify_all();
    }
}

impl Drop for CommandGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.lock.state();
        // An `Interaction` borrows its guard, so it ended already.
        state.end_interaction();
        state.held = false;
        drop(state);
        self.lock.changed.notify_all();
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
        while !lock.state().held {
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
                let guard = lock.lock_within(Wait::fixed(Duration::from_secs(30)), &|| false);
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
        let taken = lock.lock_within(Wait::fixed(Duration::from_millis(200)), &|| false);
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
        lock.lock_within(Wait::fixed(Duration::from_millis(50)), &|| false)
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
                let taken = lock.lock_within(Wait::fixed(Duration::from_secs(30)), &|| false);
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
                lock.lock_within(Wait::fixed(Duration::from_secs(30)), &|| {
                    gone.load(Ordering::SeqCst)
                })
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
            lock.lock_within(Wait::fixed(Duration::from_secs(30)), &|| true)
                .err(),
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
        assert!(
            lock.lock_within(Wait::fixed(Duration::ZERO), &|| false)
                .is_ok()
        );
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

    /// How a timed take with `wait` ends while a holder runs `hold` (with
    /// its guard), and how long it waited. The take starts once the holder
    /// has the lock.
    fn take_while(
        wait: Wait,
        hold: impl FnOnce(&CommandGuard<'_>) + Send,
    ) -> (Result<(), NotTaken>, Duration) {
        let lock = CommandLock::default();
        let held = lock.lock();
        std::thread::scope(|scope| {
            let waiter = scope.spawn(|| {
                let started = Instant::now();
                let taken = lock.lock_within(wait, &|| false).map(drop);
                (taken, started.elapsed())
            });
            hold(&held);
            drop(held);
            waiter.join().unwrap()
        })
    }

    const BUDGET: Duration = Duration::from_millis(200);
    const LONG: Duration = Duration::from_secs(30);

    /// Time the holder waits on the user doesn't count against the budget,
    /// also when the take started during that wait.
    #[test]
    fn test_interaction_is_not_counted() {
        let wait = Wait {
            budget: BUDGET,
            ceiling: LONG,
        };
        let (taken, waited) = take_while(wait, |held| {
            let _interacting = held.interacting();
            std::thread::sleep(3 * BUDGET);
        });
        assert_eq!(taken, Ok(()), "{waited:?}");
        assert!(waited >= 2 * BUDGET, "{waited:?}");
    }

    /// Several waits on the user in one hold are all left out.
    #[test]
    fn test_several_interactions_are_not_counted() {
        let wait = Wait {
            budget: BUDGET,
            ceiling: LONG,
        };
        let (taken, waited) = take_while(wait, |held| {
            for _ in 0..3 {
                let _interacting = held.interacting();
                std::thread::sleep(BUDGET);
            }
        });
        assert_eq!(taken, Ok(()), "{waited:?}");
        assert!(waited >= 2 * BUDGET, "{waited:?}");
    }

    /// The holder's work before and after its wait on the user counts.
    #[test]
    fn test_work_around_an_interaction_counts() {
        let wait = Wait {
            budget: BUDGET,
            ceiling: LONG,
        };
        let (taken, waited) = take_while(wait, |held| {
            std::thread::sleep(BUDGET * 3 / 4);
            {
                let _interacting = held.interacting();
                std::thread::sleep(2 * BUDGET);
            }
            std::thread::sleep(2 * BUDGET);
        });
        assert_eq!(taken, Err(NotTaken::Busy), "{waited:?}");
        // The interaction was left out: it gave up after it.
        assert!(waited >= BUDGET * 11 / 4, "{waited:?}");
        assert!(waited < 5 * BUDGET, "{waited:?}");
    }

    /// A wait on the user that ended before the take started doesn't
    /// lengthen the take's wait.
    #[test]
    fn test_earlier_interaction_is_not_credited() {
        let lock = CommandLock::default();
        let held = lock.lock();
        {
            let _interacting = held.interacting();
            std::thread::sleep(2 * BUDGET);
        }
        let wait = Wait {
            budget: BUDGET,
            ceiling: LONG,
        };
        let started = Instant::now();
        let taken = lock.lock_within(wait, &|| false);
        let waited = started.elapsed();
        assert_eq!(taken.err(), Some(NotTaken::Busy));
        assert!(waited < 2 * BUDGET, "{waited:?}");
    }

    /// The time an earlier holder waited on the user still counts for a take
    /// that waited through it, after the lock went to another waiter first
    /// (takes are not FIFO). Each waiter holds BUDGET/2 once it has the lock,
    /// so the second one's counted wait is about BUDGET/2.
    #[test]
    fn test_interaction_credit_survives_a_hand_over() {
        let lock = CommandLock::default();
        let wait = Wait {
            budget: BUDGET,
            ceiling: LONG,
        };
        std::thread::scope(|scope| {
            let held = lock.lock();
            let interacting = held.interacting();
            let waiters: Vec<_> = (0..2)
                .map(|_| {
                    scope.spawn(|| {
                        let guard = lock.lock_within(wait, &|| false)?;
                        std::thread::sleep(BUDGET / 2);
                        drop(guard);
                        Ok::<(), NotTaken>(())
                    })
                })
                .collect();
            std::thread::sleep(3 * BUDGET);
            drop(interacting);
            drop(held);
            for waiter in waiters {
                assert_eq!(waiter.join().unwrap(), Ok(()));
            }
        });
    }

    /// The ceiling bounds the wait also while the holder waits on the user.
    #[test]
    fn test_ceiling_bounds_interactions() {
        let wait = Wait {
            budget: LONG,
            ceiling: BUDGET,
        };
        let (taken, waited) = take_while(wait, |held| {
            let _interacting = held.interacting();
            std::thread::sleep(3 * BUDGET);
        });
        assert_eq!(taken, Err(NotTaken::Busy), "{waited:?}");
        assert!(waited >= BUDGET && waited < 3 * BUDGET, "{waited:?}");
    }

    /// The mark ends with its value, and with the guard at the latest.
    #[test]
    fn test_interaction_mark_ends() {
        let lock = CommandLock::default();
        let held = lock.lock();
        let interacting = held.interacting();
        assert!(lock.is_interacting());
        drop(interacting);
        assert!(!lock.is_interacting());
        drop(held);
        assert!(!lock.is_interacting());
    }
}
