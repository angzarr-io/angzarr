//! [`TokioTime`]: the host's [`Time`] on its tokio runtime, the
//! [`App`](crate::App)'s and a [`Launcher`](crate::Launcher)'s default.

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use angzarr_embedded::angzarr_ports::BoxFuture;
use angzarr_embedded::{hasher_draw, Time, UnixTime};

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
/// Its clock is the wall clock read once, when it is made, moved on by
/// tokio's since: monotonic, so a supervisor's grace never runs backwards
/// when the system clock is set, and paused with the runtime's clock. Its
/// jitter is drawn by [`hasher_draw`] unless the host hands its own
/// randomness ([`TokioTime::drawing`]).
#[derive(Clone)]
pub struct TokioTime {
    draw: Option<Arc<Draw>>,
    /// The wall clock when it was made, and tokio's instant then.
    origin: (UnixTime, tokio::time::Instant),
}

impl TokioTime {
    /// On the runtime's timer, its clock the wall clock from now, its
    /// draws [`hasher_draw`]'s.
    pub fn new() -> TokioTime {
        TokioTime {
            draw: None,
            origin: (
                UnixTime::from(SystemTime::now()),
                tokio::time::Instant::now(),
            ),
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
            .field("origin", &self.origin.0)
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

    fn now(&self) -> UnixTime {
        let (wall, at) = self.origin;
        wall.checked_add(at.elapsed()).unwrap_or(wall)
    }

    fn draw(&self) -> f64 {
        match &self.draw {
            Some(draw) => draw(),
            None => hasher_draw(),
        }
    }
}

#[cfg(test)]
#[path = "time.test.rs"]
mod tests;
