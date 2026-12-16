//! A store's write lock, as a runtime watches it (decision 14.164;
//! angzarr-project's `health.md` §4, the wedge bound): [`WriteLockHook`],
//! told by a store when a write of this process takes its write lock and
//! when that write ends ([`LockHeld`]), so a write holding the lock past the
//! bound is seen from outside it, on that in-process signal alone, never
//! inferred from a result code. A store hands its lock wait
//! ([`EventStore::lock_wait`](crate::EventStore::lock_wait)), of which the
//! bound is a multiple, and is written with a hook through
//! [`EventStore::write_hooked`](crate::EventStore::write_hooked).
//!
//! A write is in flight from the moment it holds the lock until it commits
//! or rolls back: the wait for the lock is contention, never counted.

use crate::{MaybeSend, MaybeSync};

/// Told of each write of this process that holds the store's write lock:
/// [`WriteLockHook::taken`] as it takes it, [`WriteLockHook::released`]
/// with the same number as it ends, however it ends.
pub trait WriteLockHook: MaybeSend + MaybeSync {
    /// A write took the store's write lock: the number it is released by.
    fn taken(&self) -> u64;

    /// The write `taken` numbered ended: committed, rolled back, failed
    /// or dropped.
    fn released(&self, taken: u64);
}

/// A write holding the store's write lock, as `hook` was told: released
/// when dropped, so a write that fails, panics or is dropped mid-way is
/// released too.
#[must_use = "the write lock is released when this is dropped"]
pub struct LockHeld<'h> {
    hook: Option<&'h dyn WriteLockHook>,
    taken: u64,
}

impl<'h> LockHeld<'h> {
    /// The lock taken, `hook` told; none told when there is no hook.
    pub fn taken(hook: Option<&'h dyn WriteLockHook>) -> LockHeld<'h> {
        let taken = hook.map_or(0, |hook| hook.taken());
        LockHeld { hook, taken }
    }
}

impl Drop for LockHeld<'_> {
    fn drop(&mut self) {
        if let Some(hook) = self.hook {
            hook.released(self.taken);
        }
    }
}

#[cfg(test)]
#[path = "write_lock.test.rs"]
mod tests;
