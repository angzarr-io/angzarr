//! [`Time`]: the host's clock, timer and randomness, the one port every
//! part of angzarr that waits, stamps or jitters takes from its host: the
//! embedded kernel and its App, a host's supervisors, the bus's hub and
//! its transports, the remote store's transport and the SQLite store's
//! backups. None of them reads the wall clock, sleeps on a thread or keys
//! a random source of its own.
//!
//! Three libraries under them do time by themselves, on settings that angzarr
//! hands them, and a `Time` moves none of these: tonic, a call's
//! `grpc-timeout` and a listener's TLS handshake, keepalive and connection
//! age; sqlx, the wait for a connection to the SQLite store
//! (`acquire_timeout`); and SQLite, the wait for another process's lock
//! (`busy_timeout`). Each guards a real connection or file of the library's
//! own, and none takes a clock.
//!
//! The host gives one implementation for the whole process: a tokio host
//! one on its runtime's timer (angzarr-embedded-host's `TokioTime`), a
//! browser one on its own timer, a test one it moves itself. [`Backoff`]
//! is every retry's curve, its jitter drawn from [`Time::draw`] and its
//! delay waited out on [`Time::sleep`] ([`Time::backoff`]). Its clock
//! reads jiff's [`Timestamp`], so a host implements it without naming std's
//! wall-clock type.

use std::time::Duration;

use crate::{BoxFuture, MaybeSend, MaybeSync};

pub use angzarr_proto::time::{SignedDuration, StoredInstant, TimeLimit, Timestamp, WireTime};

/// The host's clock, timer and randomness. `Send` and `Sync`, and its
/// sleep's future `Send`, on every target but wasm32 ([`MaybeSend`],
/// [`MaybeSync`], [`BoxFuture`]), where a browser's timer (a promise, a
/// `setTimeout` callback) is neither.
///
/// A host on tokio gives angzarr-embedded-host's `TokioTime`. One on another
/// runtime writes its own, of the system's clock and that runtime's timer:
///
/// ```
/// use std::time::{Duration, Instant, SystemTime};
/// use angzarr_ports::{jitter::hasher_draw, BoxFuture, Time, Timestamp};
/// # mod runtime {
/// #     pub fn timer(_: std::time::Duration) -> std::future::Ready<()> { std::future::ready(()) }
/// # }
///
/// struct HostTime {
///     started: Instant,
/// }
///
/// impl Time for HostTime {
///     fn sleep(&self, after: Duration) -> BoxFuture<'_, ()> {
///         Box::pin(runtime::timer(after)) // the runtime's, counting from this call
///     }
///     fn now(&self) -> Timestamp {
///         let since = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
///         let now = Timestamp::UNIX_EPOCH.checked_add(since.unwrap_or_default());
///         now.unwrap_or(Timestamp::MAX)
///     }
///     fn steady(&self) -> Duration {
///         self.started.elapsed()
///     }
///     fn draw(&self) -> f64 {
///         hasher_draw()
///     }
/// }
///
/// let time = HostTime { started: Instant::now() };
/// assert!(time.now() > Timestamp::UNIX_EPOCH);
/// assert!(time.steady() <= time.steady());
/// ```
pub trait Time: MaybeSend + MaybeSync {
    /// A future that completes once `after` has passed since it was MADE,
    /// not since it was first polled: the bus makes a held sequence's
    /// not-before beside its redelivery and may first poll it only when
    /// the redelivery arrives, so a sleep counted from its first poll
    /// would wait a second delay there. A delay past what the clock can
    /// count is one that never ends.
    fn sleep(&self, after: Duration) -> BoxFuture<'_, ()>;

    /// The instant now, as the computer's clock reads it at this reading: what
    /// a step is recorded at, and a backup is named for. That clock is set, by
    /// an operator, NTP or a sleep of the computer, so the difference of two
    /// readings is not the time between them: [`Time::steady`] is for that.
    fn now(&self) -> Timestamp;

    /// The time passed since a moment of the host's choosing, the same one at
    /// every reading of this `Time`: it never goes back and never jumps,
    /// whatever the computer's clock is set to. The difference of two readings
    /// is how long something took, and a deadline counted from now is this
    /// reading plus its span. A reading says nothing beside one of another
    /// `Time`, and is never recorded.
    fn steady(&self) -> Duration;

    /// The instant at which a limit of `within` counted from now falls, for whoever
    /// is told of it: the last there is, for one past that. What ends the limit is
    /// a [`Time::sleep`] of it, never this clock reaching the instant.
    fn falls(&self, within: Duration) -> Timestamp {
        (self.now().checked_add(within)).unwrap_or(Timestamp::MAX)
    }

    /// A draw uniform in `[0, 1)`: the jitter's randomness.
    fn draw(&self) -> f64;

    /// Waits out `curve`'s delay before retry `attempt` (from 0), its
    /// jitter drawn from [`Time::draw`] ([`Backoff::delay`]).
    fn backoff(&self, curve: &Backoff, attempt: u32) -> BoxFuture<'_, ()> {
        self.sleep(TimeLimit::from(curve.delay(attempt, self.draw())).into())
    }
}

/// A borrowed time is the time it borrows.
impl<T: Time + ?Sized> Time for &T {
    fn sleep(&self, after: Duration) -> BoxFuture<'_, ()> {
        (**self).sleep(after)
    }

    fn now(&self) -> Timestamp {
        (**self).now()
    }

    fn steady(&self) -> Duration {
        (**self).steady()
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

    fn now(&self) -> Timestamp {
        (**self).now()
    }

    fn steady(&self) -> Duration {
        (**self).steady()
    }

    fn draw(&self) -> f64 {
        (**self).draw()
    }
}

/// The time of a part given none: every sleep ends at once, the clock
/// stands at the Unix epoch, no time passes, and every draw is 0.5, which
/// moves no jitter.
/// What the embedded kernel runs on until its host gives its own
/// (`Settings::time_with`): it waits for nothing, so a retry runs at once
/// and no call is timed out, and it never starts a thread, reads the wall
/// clock or keys a random source.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Inert;

impl Time for Inert {
    fn sleep(&self, _after: Duration) -> BoxFuture<'_, ()> {
        Box::pin(std::future::ready(()))
    }

    fn now(&self) -> Timestamp {
        Timestamp::UNIX_EPOCH
    }

    fn steady(&self) -> Duration {
        Duration::ZERO
    }

    fn draw(&self) -> f64 {
        0.5
    }
}

/// A backoff's curve: the delay before retry `n` (from 0) is `initial`
/// times `multiplier` to the `n`, at most `max`, then moved at random
/// either side by up to `jitter` (0 to 1) of it
/// ([`jittered`](crate::jitter::jittered)), after gRPC's connection
/// backoff (`connection-backoff.md`). Every backoff of angzarr's is one:
/// the bus's retry policy and its patience, the embedded kernel's retries,
/// an App's rejoin and test writes, a host's restart backoff and the
/// remote store's resubscription. How many retries there are, where any
/// bound, is its user's, beside it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Backoff {
    /// The first retry's delay; a negative one is none.
    pub initial: SignedDuration,
    /// Each delay over the one before; below 1, or NaN, is 1.
    pub multiplier: f64,
    /// The longest delay, before its jitter; a negative one is none.
    pub max: SignedDuration,
    /// How far each delay is moved at random either side, as a fraction
    /// of it, 0 to 1 (outside it, the nearer end; NaN, none).
    pub jitter: f64,
}

impl Backoff {
    /// The delay before retry `attempt` (from 0), before its jitter:
    /// `initial * multiplier^attempt`, at most `max`.
    pub fn base(&self, attempt: u32) -> SignedDuration {
        let [initial, max] =
            [self.initial, self.max].map(|span| Duration::from(TimeLimit::from(span)));
        let exponent = i32::try_from(attempt).unwrap_or(i32::MAX);
        let grown = initial.as_secs_f64() * self.multiplier.max(1.0).powi(exponent);
        let capped = grown.min(max.as_secs_f64()).max(0.0);
        let base = Duration::try_from_secs_f64(capped).map_or(max, |delay| delay.min(max));
        TimeLimit::from(base).into()
    }

    /// The delay before retry `attempt` (from 0), moved by `draw`
    /// (uniform in `[0, 1)`: 0 the least, 0.5 none, near 1 the most).
    pub fn delay(&self, attempt: u32, draw: f64) -> SignedDuration {
        crate::jitter::jittered(self.base(attempt), self.jitter, draw)
    }
}

#[cfg(test)]
#[path = "time.test.rs"]
mod tests;
