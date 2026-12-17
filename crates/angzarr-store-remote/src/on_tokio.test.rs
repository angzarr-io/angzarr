//! The host's time as a test of the transport gives it: tokio's timer,
//! so a test on tokio's paused clock moves it, and its clock read from
//! one wall time on, so it moves with tokio's. Its draw is the middle,
//! moving no delay. Shared by the unit tests and the integration tests
//! (`tests/it/main.rs` includes it).

use std::time::{Duration, SystemTime};

use angzarr_ports::{BoxFuture, Time, UnixTime};

/// Tokio's time, from when it was made.
pub struct OnTokio {
    wall: UnixTime,
    origin: tokio::time::Instant,
}

impl OnTokio {
    /// Tokio's time, from now.
    pub fn new() -> OnTokio {
        OnTokio {
            wall: UnixTime::from(SystemTime::now()),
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

    fn now(&self) -> UnixTime {
        let elapsed = self.origin.elapsed();
        self.wall
            .checked_add(elapsed)
            .expect("a test's clock stays in range")
    }

    fn draw(&self) -> f64 {
        0.5
    }
}
