//! The stop signal: how a caller ends what it runs, an attachment of the hub's
//! or an ingester's loop.
//!
//! [`stop`] makes the pair: the [`StopHandle`] the caller fires (from any
//! task), and the [`Stop`] what it ends is given. Firing is one way and once; it
//! needs no runtime (a waker list under a lock), so it serves wasm and
//! native alike.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};

/// What the handle and every stop share.
#[derive(Default)]
struct Shared {
    fired: bool,
    next_waiter: u64,
    waiting: BTreeMap<u64, Waker>,
}

fn lock(shared: &Mutex<Shared>) -> MutexGuard<'_, Shared> {
    // Nothing panics under the lock with the state half-changed.
    shared.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A new stop: the handle that fires it, and the stop it fires.
pub fn stop() -> (StopHandle, Stop) {
    let shared = Arc::new(Mutex::new(Shared::default()));
    (
        StopHandle {
            shared: shared.clone(),
        },
        Stop { shared },
    )
}

/// What fires a [`Stop`]: cloneable, any task, any number of times (the
/// first fires it).
#[derive(Clone)]
pub struct StopHandle {
    shared: Arc<Mutex<Shared>>,
}

impl StopHandle {
    /// Tell what holds this stop to end.
    pub fn fire(&self) {
        let waiting = {
            let mut shared = lock(&self.shared);
            shared.fired = true;
            std::mem::take(&mut shared.waiting)
        };
        // Woken outside the lock: a waker may run what it wakes inline.
        waiting.into_values().for_each(Waker::wake);
    }
}

/// What says that its handle has fired: cloneable, each clone told.
#[derive(Clone)]
pub struct Stop {
    shared: Arc<Mutex<Shared>>,
}

impl Stop {
    /// Whether the handle has fired.
    pub fn is_fired(&self) -> bool {
        lock(&self.shared).fired
    }

    /// Resolves once the handle fires (at once, if it already has).
    pub fn fired(&self) -> Fired {
        Fired {
            shared: self.shared.clone(),
            waiter: None,
        }
    }
}

/// [`Stop::fired`]'s future.
pub struct Fired {
    shared: Arc<Mutex<Shared>>,
    /// Its place among the waiting, once polled and found not fired.
    waiter: Option<u64>,
}

impl Future for Fired {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = &mut *self;
        let mut shared = lock(&this.shared);
        if shared.fired {
            this.waiter = None;
            return Poll::Ready(());
        }
        let waiter = match this.waiter {
            Some(waiter) => waiter,
            None => {
                let waiter = shared.next_waiter;
                shared.next_waiter = waiter.wrapping_add(1);
                this.waiter = Some(waiter);
                waiter
            }
        };
        shared.waiting.insert(waiter, cx.waker().clone());
        Poll::Pending
    }
}

impl Drop for Fired {
    fn drop(&mut self) {
        if let Some(waiter) = self.waiter {
            lock(&self.shared).waiting.remove(&waiter);
        }
    }
}

#[cfg(test)]
#[path = "stop.test.rs"]
mod tests;
