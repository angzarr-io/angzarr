//! The deliveries of an event handler that are under way ([`Deliveries`]): a stream's
//! events that it is handed one after the other, each in a turn of its own, are of
//! one delivery, so that logic elsewhere takes them on one gRPC stream
//! (handler-contract.md section 9.1).

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};

use angzarr_proto::v1::Cover;
use angzarr_router::cpb::Delivery;

/// The delivery under way on each stream, and where it ends.
#[derive(Default)]
pub(crate) struct Deliveries(Mutex<HashMap<Cover, (u64, Delivery)>>);

impl Deliveries {
    /// The delivery that `stream`'s event at `sequence` is of: the one under way, or one
    /// that begins with it and ends where the stream does as far as is known, at `end`.
    pub(crate) fn of(&self, stream: &Cover, (sequence, end): (u64, u64)) -> Delivery {
        let mut open = self.open();
        let under_way = open.get(stream).filter(|(until, _)| sequence < *until);
        let (until, delivery) = match under_way {
            Some((until, delivery)) => (*until, delivery.clone()),
            None => (end, Delivery::default()),
        };
        open.insert(stream.clone(), (until, delivery.clone()));
        delivery.at(sequence.saturating_add(1) < until)
    }

    /// `stream`'s events before `next` are handled: its delivery is over, unless it goes on.
    pub(crate) fn handled(&self, stream: &Cover, next: u64) {
        let mut open = self.open();
        if open.get(stream).is_some_and(|(until, _)| *until <= next) {
            open.remove(stream);
        }
    }

    /// No delivery is under way on `stream`.
    pub(crate) fn over(&self, stream: &Cover) {
        self.open().remove(stream);
    }

    fn open(&self) -> MutexGuard<'_, HashMap<Cover, (u64, Delivery)>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
#[path = "deliveries.test.rs"]
mod tests;
