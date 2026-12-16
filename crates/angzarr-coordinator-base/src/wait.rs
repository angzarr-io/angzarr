//! [`Wait`]: how a retry waits out a backoff and draws its jitter.

use std::time::Duration;

use angzarr_ports::{BoxFuture, MaybeSend, MaybeSync};

/// How a retry waits out a backoff, and draws its jitter: the application's
/// timer and randomness, injected, so a test's waits are exact and wasm32
/// (no threads, no clock of its own) brings its own timer. The
/// coordinators' retries take it (ending an edition's all-or-retry
/// driver). The embedded kernel's is angzarr-embedded's own `Wait`, the
/// same shape: that crate cannot link this one.
pub trait Wait: MaybeSend + MaybeSync {
    /// A future that completes once `backoff` has passed.
    fn wait(&self, backoff: Duration) -> BoxFuture<'_, ()>;

    /// A draw uniform in `[0, 1)`: the jitter's randomness.
    fn draw(&self) -> f64;

    /// `backoff` moved either side by up to `jitter` of it, the draw from
    /// [`Wait::draw`]: every backoff's jitter
    /// ([`angzarr_ports::jitter::jittered`]: a draw of 0 the least, 0.5
    /// none, near 1 the most). A jitter or a draw outside `[0, 1]` is the
    /// nearer end; a NaN jitter is none and a NaN draw moves nothing.
    fn jittered(&self, backoff: Duration, jitter: f64) -> Duration {
        angzarr_ports::jitter::jittered(backoff, jitter, self.draw())
    }

    /// Wait out `backoff` moved by its jitter ([`Wait::jittered`], then
    /// [`Wait::wait`]).
    fn pause(&self, backoff: Duration, jitter: f64) -> BoxFuture<'_, ()> {
        self.wait(self.jittered(backoff, jitter))
    }
}

#[cfg(test)]
#[path = "wait.test.rs"]
mod tests;
