//! The host's time as a test gives it: tokio's timer, and its clock read from
//! one wall time on, so it moves with tokio's. Its draw is the middle,
//! moving no delay.

use std::time::{Duration, SystemTime};

use angzarr_ports::{BoxFuture, Time, Timestamp};

/// Tokio's time, from when it was made.
pub struct OnTokio {
    wall: Timestamp,
    origin: tokio::time::Instant,
}

impl OnTokio {
    /// Tokio's time, from now.
    pub fn new() -> OnTokio {
        OnTokio {
            wall: {
                let since = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
                Timestamp::UNIX_EPOCH + since.expect("a clock past 1970")
            },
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

    fn now(&self) -> Timestamp {
        let elapsed = self.origin.elapsed();
        self.wall
            .checked_add(elapsed)
            .expect("a test's clock stays in range")
    }

    fn steady(&self) -> Duration {
        self.origin.elapsed()
    }

    fn draw(&self) -> f64 {
        0.5
    }
}
