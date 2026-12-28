//! [`Publisher`]: the handler that puts a store's events on a broker.

use std::pin::pin;
use std::sync::Arc;

use angzarr_ports::trace::brought;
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
/// - **It never gives up** and leaves no dead letter. While the broker is away the
///   stream is held and tried again on the hub's curve, and it goes on at its
///   position, with no further call. A stop or a crash meanwhile leaves the
///   event to its stream's next one, or to a person. So a [`Publish`] whose
///   broker is known to be away fails at once: one that waits keeps its
///   instance, and every stream behind it goes untried for as long.
/// - **An event can be sent twice**: a crash, or a store that takes no write,
///   between the broker's answer and the position. Its receivers drop it by
///   their positions.
/// - **What was deleted is not sent**: it is looked at before each send, so only the
///   one under way as the delete is told still goes out. The delete follows it.
/// - **With its trace.** The [`Publish`] finds the trace that the event was recorded in
///   beside its call ([`taken`](angzarr_ports::trace::taken)), to go beside the message.
pub struct Publisher<B> {
    to: B,
    positions: Arc<dyn Positions>,
    coded: fn(&dyn Diagnostic) -> CodedError,
}

impl<B> Publisher<B> {
    /// Publishing through `to`. `positions` are its own, the same its hub is
    /// given ([`Parts::positions`](super::Parts::positions)). `coded` is how
    /// this runtime codes a failure, the broker's and the store's.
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
    type Answer = ();

    fn wants(&self, _: &Cover) -> bool {
        true
    }

    fn takes_books(&self) -> bool {
        true
    }

    fn paused<'a>(&'a self, _: &'a StreamKey) -> BoxFuture<'a, Result<bool, StoreError>> {
        Box::pin(std::future::ready(Ok(false)))
    }

    /// One event after another: what the broker took before one it refused is
    /// kept by the position, and is not sent again with each attempt at that
    /// one.
    fn handle(&self, book: Book) -> BoxFuture<'_, Handled> {
        Box::pin(async move {
            let stream = book.stream.cover();
            let mut next = book.next();
            for (sent, page) in book.pages.iter().enumerate() {
                if book.is_deleted() {
                    return Handled::Moved;
                }
                let trace = book.trace(page.plain_sequence()).cloned().map(Arc::new);
                let published = pin!(self.to.publish(stream, std::slice::from_ref(page)));
                match brought(trace, published).await {
                    Ok(()) => {}
                    Err(error) if sent == 0 => return Handled::Away((self.coded)(&error), 1),
                    // The next turn begins with this one, and says why.
                    Err(_) => {
                        next = page.plain_sequence();
                        break;
                    }
                }
            }
            let Some(mark) = book.mark(next) else {
                return Handled::Moved;
            };
            match self.positions.save(&[mark]).await {
                Ok(()) => Handled::To { next, answer: () },
                Err(error) => match error.first() {
                    StoreError::PositionMoved { .. } => Handled::Moved,
                    _ => Handled::Away(self.coded(&error), 1),
                },
            }
        })
    }

    fn coded(&self, error: &StoreError) -> CodedError {
        (self.coded)(error)
    }
}

#[cfg(test)]
#[path = "publisher.test.rs"]
mod tests;
