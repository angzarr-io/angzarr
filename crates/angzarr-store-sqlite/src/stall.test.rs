//! A hold inside a transaction, for the tests that cancel, panic or race a
//! call while it is between its `BEGIN` and its `COMMIT`: no timing. The
//! store's [`Midway`] port, as a test implements it.

use std::sync::{Arc, Mutex, PoisonError};

use angzarr_ports::BoxFuture;
use tokio::sync::Notify;

pub(crate) use super::Point;
use super::{Midway, SqliteStore};

/// What a held transaction does once it is let go.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Then {
    /// Runs on to its end.
    Continue,
    /// Panics, still inside the transaction.
    Panic,
}

/// The one hold armed, if any: the first transaction to reach its point
/// takes it, and every other passes.
#[derive(Default)]
pub(crate) struct Stall(Mutex<Option<(Point, Arc<Held>)>>);

/// A hold: `reached` once a transaction is held, `release` to let it go.
pub(crate) struct Held {
    pub(crate) reached: Notify,
    pub(crate) release: Notify,
    then: Then,
}

impl Stall {
    /// Hold the next transaction to reach `point`.
    pub(crate) fn arm(&self, point: Point, then: Then) -> Arc<Held> {
        let held = Arc::new(Held {
            reached: Notify::new(),
            release: Notify::new(),
            then,
        });
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some((point, Arc::clone(&held)));
        held
    }

    /// Hold here if a hold is armed at `point`.
    async fn at(&self, point: Point) {
        let taken = {
            let mut armed = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            match armed.take() {
                Some((at, held)) if at == point => Some(held),
                other => {
                    *armed = other;
                    None
                }
            }
        };
        let Some(held) = taken else {
            return;
        };
        held.reached.notify_one();
        held.release.notified().await;
        assert!(held.then == Then::Continue, "held at {point:?} to panic");
    }
}

impl Midway for Stall {
    fn reached(&self, point: Point) -> BoxFuture<'_, ()> {
        Box::pin(self.at(point))
    }
}

impl SqliteStore {
    /// The store, its transactions told to the stall returned, which holds
    /// none until it is armed.
    pub(crate) fn stalled(mut self) -> (SqliteStore, Arc<Stall>) {
        let stall = Arc::new(Stall::default());
        self.midway = Some(Arc::clone(&stall) as Arc<dyn Midway>);
        (self, stall)
    }
}
