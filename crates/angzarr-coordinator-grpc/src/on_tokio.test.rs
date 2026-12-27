//! The host's time as a test of the server gives it: tokio's timer,
//! so a test on tokio's paused clock moves it, and its clock read from
//! one wall time on, so it moves with tokio's. Its draw is the middle,
//! moving no delay. Shared by the unit tests and the integration tests
//! (`tests/it/main.rs` includes it).

use std::time::{Duration, SystemTime};

use angzarr_ports::{BoxFuture, Time};

/// Tokio's time, from when it was made.
pub struct OnTokio {
    wall: SystemTime,
    origin: tokio::time::Instant,
}

impl OnTokio {
    /// Tokio's time, from now.
    pub fn new() -> OnTokio {
        OnTokio {
            wall: SystemTime::now(),
            origin: tokio::time::Instant::now(),
        }
    }
}

impl Time for OnTokio {
    /// Counted from now, when it is made, not from its first poll.
    fn sleep(&self, after: Duration) -> BoxFuture<'_, ()> {
        let deadline = tokio::time::Instant::now().checked_add(after);
        Box::pin(async move {
            match deadline {
                Some(deadline) => tokio::time::sleep_until(deadline).await,
                None => std::future::pending().await,
            }
        })
    }

    fn now(&self) -> angzarr_ports::Timestamp {
        let read = self.wall + self.origin.elapsed();
        let since = read.duration_since(std::time::UNIX_EPOCH);
        angzarr_ports::Timestamp::UNIX_EPOCH + since.expect("a clock past 1970")
    }

    fn steady(&self) -> Duration {
        self.origin.elapsed()
    }

    fn draw(&self) -> f64 {
        0.5
    }
}
