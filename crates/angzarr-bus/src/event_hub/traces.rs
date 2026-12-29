//! The traces that a stream's events are handled in, and the step of one that has to
//! be read first.

use std::future::Future;
use std::sync::Arc;

use angzarr_ports::trace::{failed, Causes, TraceContext, EVENTS, LAST_SEQUENCE, SEQUENCE};
use angzarr_ports::StoreError;
use tracing::instrument::Instrument;
use tracing::Span;

use super::events::Read;

/// Where somebody stands in a trace, if anybody traces.
pub(super) type Trace = Option<Arc<TraceContext>>;

/// The traces of the events of a book.
#[derive(Clone, Debug, Default)]
pub(super) struct Traces {
    /// Those that the stream was told of in.
    pub(super) told: Causes,
    /// That of who asked for the events: of one that nobody told of.
    pub(super) asked: Trace,
}

impl Traces {
    pub(super) fn of(&self, sequence: u64) -> Option<&TraceContext> {
        let told = self.told.of(sequence);
        told.or(self.asked.as_ref()).map(|trace| &**trace)
    }
}

/// The steps begun for an event that a handler missed, before it is read
/// ([`Handler::missed`](super::Handler::missed)): the event's own, and under it the
/// loading. The default is none.
#[derive(Debug)]
pub struct Missed {
    /// The event at the handler, which goes on once it is read: its first try.
    pub step: Span,
    /// The loading, which has the fields [`SEQUENCE`], [`LAST_SEQUENCE`] and [`EVENTS`],
    /// and, as the event's, those of a step that [`failed`].
    pub load: Span,
}

impl Default for Missed {
    fn default() -> Missed {
        Missed {
            step: Span::none(),
            load: Span::none(),
        }
    }
}

impl Missed {
    /// `read`, in the step of the loading, which ends with it and says what came.
    pub(super) async fn reading(
        &mut self,
        read: impl Future<Output = Result<Read, StoreError>>,
    ) -> Result<Read, StoreError> {
        let load = std::mem::replace(&mut self.load, Span::none());
        let read = read.instrument(load.clone()).await;
        match &read {
            Ok(Read::Book(book, _)) => {
                let sequences = || book.pages.iter().map(|page| page.plain_sequence());
                load.record(SEQUENCE, sequences().next());
                load.record(LAST_SEQUENCE, sequences().next_back());
                load.record(EVENTS, book.pages.len());
            }
            Ok(Read::End) => {}
            Err(error) => {
                failed(&load, error.cause_code());
                failed(&self.step, error.cause_code());
            }
        }
        read
    }
}
