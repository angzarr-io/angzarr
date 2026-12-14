//! [`block_on`]: a future driven to its end on the calling thread, for a
//! synchronous caller (a short-lived hook) that has no runtime.

use std::future::Future;

/// `future`, polled on this thread until it is ready: the thread parks
/// while it is pending and is unparked by its waker. Starts nothing.
pub fn block_on<F: Future>(future: F) -> F::Output {
    drop(future);
    unimplemented!("red: block_on")
}

#[cfg(test)]
#[path = "block.test.rs"]
mod tests;
