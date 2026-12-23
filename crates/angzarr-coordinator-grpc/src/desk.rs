//! What the subscriptions of one edge share, so a commit costs the store one
//! read however many follow the stream it wrote.
//!
//! Every subscription is told of a commit by itself, and reads for itself; it
//! asks the [`Desk`] first, which keeps the last read that reached the head
//! of each of the few streams written most recently. It decides nothing: who
//! may be sent a stream, and from where, is each subscription's, asked before
//! it comes here.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, PoisonError, Weak};

use angzarr_proto::v1::{Cover, EventBook};
use angzarr_reads::ReadError;

use crate::subscribe::{head, reached, Position, WINDOW};
use crate::Queries;

/// How many streams' last reads are kept: a subscription this many streams
/// behind the first to read is behind enough to read for itself.
const STREAMS: usize = 16;

/// One read of a stream that reached its head.
struct Read {
    from: u64,
    head: u64,
    books: Vec<EventBook>,
}

/// One stream's last read. Whoever reads holds it, so that the others wait
/// for that read and not make their own.
type Kept = Arc<tokio::sync::Mutex<Option<Read>>>;

/// The desk. It holds no event once no subscription does it ([`Shared`]).
#[derive(Default)]
pub(crate) struct Desk {
    /// The streams read last, the latest at the back.
    streams: Mutex<VecDeque<(Cover, Kept)>>,
}

/// An edge's desk, while a subscription holds it.
#[derive(Clone, Default)]
pub(crate) struct Shared(Arc<Mutex<Weak<Desk>>>);

impl Shared {
    /// The desk the edge's subscriptions share, a new one for the first.
    pub(crate) fn desk(&self) -> Arc<Desk> {
        let mut held = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        held.upgrade().unwrap_or_else(|| {
            let desk = Arc::new(Desk::default());
            *held = Arc::downgrade(&desk);
            desk
        })
    }
}

impl Desk {
    /// A read of `position`'s stream, told of at `told`, from its watermark
    /// or before it, as far as `told` or past it: the one kept, or a new one,
    /// kept in its place. A purge is an event more, so no read made before it
    /// answers for it.
    pub(crate) async fn read<R: Queries>(
        &self,
        reads: &R,
        position: &Position,
        told: u64,
    ) -> Result<Vec<EventBook>, ReadError> {
        let from = position.next;
        let kept = self.kept(&position.cover);
        let mut kept = kept.lock().await;
        if let Some(read) = kept.as_ref() {
            if read.from <= from && read.head >= told {
                return Ok(read.books.clone());
            }
        }
        let books = reads.events(&position.window(from)).await?;
        let head = head(&books);
        if reached(from, head) {
            let books = books.clone();
            *kept = Some(Read { from, head, books });
        }
        Ok(books)
    }

    /// Whether a subscription at `from`, told of `told`, is near enough to
    /// the head for its read to be another's as well.
    pub(crate) fn serves(from: u64, told: u64) -> bool {
        told.saturating_sub(from) <= WINDOW
    }

    /// `stream`'s place, now the latest.
    fn kept(&self, stream: &Cover) -> Kept {
        let mut streams = self.streams.lock().unwrap_or_else(PoisonError::into_inner);
        let at = streams.iter().position(|(kept, _)| kept == stream);
        let place = at.and_then(|at| streams.remove(at));
        let (cover, kept) = place.unwrap_or_else(|| (stream.clone(), Kept::default()));
        if streams.len() == STREAMS {
            streams.pop_front();
        }
        streams.push_back((cover, Arc::clone(&kept)));
        kept
    }
}

#[cfg(test)]
#[path = "desk.test.rs"]
mod tests;
