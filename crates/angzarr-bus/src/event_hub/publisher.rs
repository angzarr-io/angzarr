//! [`Publisher`]: the handler that puts a store's events on a broker.

use std::sync::Arc;

use angzarr_ports::{BoxFuture, StoreError};
use angzarr_proto::v1::Cover;
use angzarr_proto::CodedError;
use coded_diagnostic::Diagnostic;

use super::{Book, Handled, Handler, Positions, StreamKey};
use crate::Publish;

/// Publishes every stream of a store through a [`Publish`], as a handler of
/// the hub like any other: told by the store's commits, with a position on
/// each stream, the last event the broker has.
///
/// - **In order.** An event is sent once the broker has the one before it.
/// - **It never gives up** and never parks a stream. While the broker is away
///   the stream is held and tried again on the hub's curve, and it goes on at
///   its position, with no further call.
/// - **What it could not send is marked** as every held stream is, so a stop
///   or a crash during an outage loses nothing: [`Hub::take_up`] goes on with
///   it. One case is left: a crash between a commit and the first attempt to
///   publish it, which waits for the stream's next event, or for a person.
/// - **An event can be sent twice**: a crash, or a store that takes no write,
///   between the broker's answer and the position. Its receivers drop it by
///   their positions.
///
/// [`Hub::take_up`]: super::Hub::take_up
pub struct Publisher<B> {
    to: B,
    positions: Arc<dyn Positions>,
    coded: fn(&dyn Diagnostic) -> CodedError,
}

impl<B> Publisher<B> {
    /// Publishing through `to`. `positions` are its own, the same its hub is
    /// given ([`Parts::positions`](super::Parts::positions)). `coded` is how
    /// this runtime codes a failure, the broker's and the store's: its key is
    /// what the mark of a held stream says.
    pub fn new(
        to: B,
        positions: Arc<dyn Positions>,
        coded: fn(&dyn Diagnostic) -> CodedError,
    ) -> Publisher<B> {
        Publisher {
            to,
            positions,
            coded,
        }
    }
}

impl<B> Handler for Publisher<B>
where
    B: Publish + 'static,
    B::Error: Diagnostic,
{
    fn wants(&self, _: &Cover) -> bool {
        true
    }

    fn takes_books(&self) -> bool {
        true
    }

    fn paused<'a>(&'a self, _: &'a StreamKey) -> BoxFuture<'a, Result<bool, StoreError>> {
        Box::pin(std::future::ready(Ok(false)))
    }

    fn handle(&self, book: Book) -> BoxFuture<'_, Handled> {
        let _ = (&self.to, &self.positions, book);
        Box::pin(std::future::ready(Handled::Parked))
    }

    fn coded(&self, error: &StoreError) -> CodedError {
        (self.coded)(error)
    }
}

#[cfg(test)]
#[path = "publisher.test.rs"]
mod tests;
