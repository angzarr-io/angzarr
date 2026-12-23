//! The tombstone: what a purge leaves of a stream.
//!
//! A purge deletes a stream's events but keeps the stream. It appends ONE
//! event, [`StreamClosed`], at the stream's next sequence, so sequence
//! numbers never restart and a later write continues after it. A stream is
//! dense from sequence 0, or from its latest tombstone: the events before a
//! tombstone are gone, the tombstone itself is read like any event, and
//! whoever folds the stream restarts from its default state at it: the
//! framework does it for an aggregate's state and for a projection the
//! router holds, and hands the tombstone to a projector that keeps state
//! of its own. A stream whose last event is a tombstone is
//! destroyed.
//!
//! The tombstone is an ordinary [`EventPage`] whose body is the event arm,
//! an `Any` of [`StreamClosed`] (the spec's `io.angzarr.v1.StreamClosed`,
//! decision 14.68) under [`StreamClosed::type_url`]. It carries no `meta`:
//! a purge has no cause, clock or rules of its own. It names no purge event:
//! none is recorded.

pub use angzarr_proto::v1::StreamClosed;
use angzarr_proto::v1::{event_page, EventPage, Sequence};
use angzarr_proto::Any;
use prost::Name;

/// The reason a purge gives.
pub const PURGED: &str = "purged";

/// The tombstone at `sequence`.
pub fn page(sequence: u64) -> EventPage {
    let closed = StreamClosed {
        reason: PURGED.to_string(),
        purge_event: None,
    };
    EventPage {
        meta: None,
        sequence: Some(Sequence::at(sequence)),
        body: Some(event_page::Body::Event(
            Any::from_msg(&closed).unwrap_or_default(),
        )),
    }
}

/// Whether `page` is a tombstone.
pub fn is(page: &EventPage) -> bool {
    matches!(
        &page.body,
        Some(event_page::Body::Event(any)) if any.type_url == StreamClosed::type_url()
    )
}
