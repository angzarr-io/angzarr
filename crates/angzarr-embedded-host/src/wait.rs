//! [`TokioWait`]: the kernel's [`Wait`] on the host's tokio runtime, the
//! [`App`](crate::App)'s default.

use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_ports::BoxFuture;
use angzarr_embedded::{hasher_draw, Wait};

/// The jitter's randomness: a draw uniform in `[0, 1)`.
pub type Draw = dyn Fn() -> f64 + Send + Sync;

/// Each backoff waited out on the timer of the tokio runtime the wait is
/// polled on (`tokio::time::sleep`): no thread of its own, no runtime of
/// its own, and a runtime whose clock is paused advances it. It is polled
/// within a tokio runtime with its time driver enabled, as every [`App`]
/// call is. Its jitter is drawn by [`hasher_draw`] unless the host hands
/// its own randomness ([`TokioWait::drawing`]).
///
/// [`App`]: crate::App
#[derive(Clone)]
pub struct TokioWait {
    draw: Option<Arc<Draw>>,
}

impl TokioWait {
    /// Waits on the runtime's timer, draws by [`hasher_draw`].
    pub fn new() -> TokioWait {
        TokioWait { draw: None }
    }

    /// Waits on the runtime's timer, draws by `draw` (uniform in `[0, 1)`):
    /// the host's randomness.
    pub fn drawing(draw: Arc<Draw>) -> TokioWait {
        TokioWait { draw: Some(draw) }
    }
}

impl Default for TokioWait {
    fn default() -> TokioWait {
        TokioWait::new()
    }
}

impl std::fmt::Debug for TokioWait {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TokioWait")
            .field("host_draw", &self.draw.is_some())
            .finish()
    }
}

impl Wait for TokioWait {
    fn wait(&self, backoff: Duration) -> BoxFuture<'_, ()> {
        Box::pin(async move { tokio::time::sleep(backoff).await })
    }

    fn draw(&self) -> f64 {
        match &self.draw {
            Some(draw) => draw(),
            None => hasher_draw(),
        }
    }
}

#[cfg(test)]
#[path = "wait.test.rs"]
mod tests;
