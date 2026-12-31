//! Futures made on the heap, for a step that goes through many others in one poll.

use std::pin::Pin;

/// The future that `make` makes, on the heap: its caller has no more of it on the stack
/// than a pointer.
///
/// A handler's command goes from the handler's turn through the kernel to the store in one
/// poll, each step's poll inside the one before. A build without optimisation gives a
/// function's stack frame room for every value that it makes, and `Box::pin(step())` makes
/// the step's whole future there before it is moved to the heap: each frame would hold the
/// futures of all the steps under it, for as long as they run. Made in here, a future is
/// off the stack before it is polled.
pub(crate) fn on_heap<F>(make: impl FnOnce() -> F) -> Pin<Box<F>> {
    Box::pin(make())
}
