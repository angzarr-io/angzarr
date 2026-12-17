//! [`Time`]: the host's clock, timer and randomness, the one port every
//! part of angzarr that waits, stamps or jitters takes from its host: the
//! embedded kernel and its App, a host's supervisors, the bus's hub and
//! its transports, the remote store's transport and the SQLite store's
//! backups. None of them reads the wall clock, sleeps on a thread or keys
//! a random source of its own.
//!
//! The host gives one implementation for the whole process: a tokio host
//! one on its runtime's timer (angzarr-embedded-host's `TokioTime`), a
//! browser one on its own timer, a test one it moves itself.

use std::time::{Duration, SystemTime};

use crate::{BoxFuture, MaybeSend, MaybeSync};

/// The host's clock, timer and randomness. `Send` and `Sync`, and its
/// sleep's future `Send`, on every target but wasm32 ([`MaybeSend`],
/// [`MaybeSync`], [`BoxFuture`]), where a browser's timer (a promise, a
/// `setTimeout` callback) is neither.
pub trait Time: MaybeSend + MaybeSync {
    /// A future that completes once `after` has passed since it was MADE,
    /// not since it was first polled: the bus makes a held sequence's
    /// not-before beside its redelivery and may first poll it only when
    /// the redelivery arrives, so a sleep counted from its first poll
    /// would wait a second delay there. A delay past what the clock can
    /// count is one that never ends.
    fn sleep(&self, after: Duration) -> BoxFuture<'_, ()>;

    /// The instant now, as the host's clock reads it: what a step is
    /// recorded at, a UUIDv7 is minted from, and a backup is named for.
    fn now(&self) -> SystemTime;

    /// A draw uniform in `[0, 1)`: the jitter's randomness, and a minted
    /// id's.
    fn draw(&self) -> f64;
}

/// A borrowed time is the time it borrows.
impl<T: Time + ?Sized> Time for &T {
    fn sleep(&self, after: Duration) -> BoxFuture<'_, ()> {
        (**self).sleep(after)
    }

    fn now(&self) -> SystemTime {
        (**self).now()
    }

    fn draw(&self) -> f64 {
        (**self).draw()
    }
}

/// `Arc<T>` is the `T` it shares.
impl<T: Time + ?Sized> Time for std::sync::Arc<T> {
    fn sleep(&self, after: Duration) -> BoxFuture<'_, ()> {
        (**self).sleep(after)
    }

    fn now(&self) -> SystemTime {
        (**self).now()
    }

    fn draw(&self) -> f64 {
        (**self).draw()
    }
}

/// The time of a part given none: every sleep ends at once, the clock
/// stands at the Unix epoch, and every draw is 0.5, which moves no jitter.
/// What the embedded kernel runs on until its host gives its own
/// (`Kernel::time_with`): it waits for nothing, so a retry runs at once
/// and no call is timed out, and it never starts a thread, reads the wall
/// clock or keys a random source.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Inert;

impl Time for Inert {
    fn sleep(&self, _after: Duration) -> BoxFuture<'_, ()> {
        Box::pin(std::future::ready(()))
    }

    fn now(&self) -> SystemTime {
        SystemTime::UNIX_EPOCH
    }

    fn draw(&self) -> f64 {
        0.5
    }
}

#[cfg(test)]
#[path = "time.test.rs"]
mod tests;
