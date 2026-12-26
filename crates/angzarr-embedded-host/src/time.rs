//! [`TokioTime`]: a host's [`Time`] on its tokio runtime and the system's
//! clock, which it hands to its [`App`](crate::App) and its
//! [`Host`](crate::Host).

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use angzarr_embedded::angzarr_ports::BoxFuture;
use angzarr_embedded::{hasher_draw, Time, Timestamp};

/// The jitter's randomness: a draw uniform in `[0, 1)`.
type Draw = dyn Fn() -> f64 + Send + Sync;

/// The host's time on the timer of the tokio runtime its sleeps are
/// polled on: no thread of its own, no runtime of its own, and a runtime
/// whose clock is paused advances it. Each sleep counts from when it is
/// made ([`Time::sleep`]): its deadline is read off tokio's clock then,
/// and waited for on the runtime's timer once polled, within a tokio
/// runtime with its time driver enabled, as every [`App`](crate::App)
/// call and every supervisor is.
///
/// Its instant ([`Time::now`]) is the system's clock's at each reading. What
/// has passed on it ([`Time::steady`]) is tokio's count since it was made, the
/// one its sleeps end on: a system clock that is set moves neither, a runtime
/// whose clock is paused pauses both, and whether they go on while the
/// computer sleeps is the operating system's (on Linux they do not). Its
/// clones count from the same moment. Its
/// jitter is drawn by [`hasher_draw`] unless the host hands its own
/// randomness ([`TokioTime::drawing`]).
///
/// It is given by value, and as a clone where a second part of the program is
/// to have the same one:
///
/// ```ignore
/// let time = TokioTime::new();
/// let host = Host::start(config, sockets, fs, time.clone()).await?;
/// let app = App::builder(store, registry, time);
/// ```
#[derive(Clone)]
pub struct TokioTime {
    draw: Option<Arc<Draw>>,
    /// Tokio's instant when it was made.
    made: tokio::time::Instant,
}

impl TokioTime {
    /// On the runtime's timer and the system's clock, its draws [`hasher_draw`]'s.
    pub fn new() -> TokioTime {
        TokioTime {
            draw: None,
            made: tokio::time::Instant::now(),
        }
    }

    /// As [`TokioTime::new`], its draws `draw`'s (uniform in `[0, 1)`):
    /// the host's randomness.
    pub fn drawing(draw: Arc<dyn Fn() -> f64 + Send + Sync>) -> TokioTime {
        TokioTime {
            draw: Some(draw),
            ..TokioTime::new()
        }
    }
}

impl Default for TokioTime {
    fn default() -> TokioTime {
        TokioTime::new()
    }
}

impl std::fmt::Debug for TokioTime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TokioTime")
            .field("made", &self.made)
            .field("host_draw", &self.draw.is_some())
            .finish()
    }
}

impl Time for TokioTime {
    fn sleep(&self, after: Duration) -> BoxFuture<'_, ()> {
        // The deadline is read now, when the sleep is made, so one first
        // polled after it is due at once; the timer is reached at that
        // first poll, within the runtime, so a sleep may be made outside
        // one.
        match tokio::time::Instant::now().checked_add(after) {
            Some(deadline) => Box::pin(async move { tokio::time::sleep_until(deadline).await }),
            None => Box::pin(std::future::pending()),
        }
    }

    fn now(&self) -> Timestamp {
        instant_of(SystemTime::now())
    }

    fn steady(&self) -> Duration {
        self.made.elapsed()
    }

    fn draw(&self) -> f64 {
        match &self.draw {
            Some(draw) => draw(),
            None => hasher_draw(),
        }
    }
}

/// `at` as jiff's instant: one before the epoch is the epoch, and one past the last
/// that jiff holds, that one.
fn instant_of(at: SystemTime) -> Timestamp {
    let since = at.duration_since(SystemTime::UNIX_EPOCH);
    let at = Timestamp::UNIX_EPOCH.checked_add(since.unwrap_or_default());
    at.unwrap_or(Timestamp::MAX)
}

#[cfg(test)]
#[path = "time.test.rs"]
mod tests;
