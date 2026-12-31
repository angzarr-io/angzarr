//! The tombstone: what a delete leaves of a stream.
//!
//! A delete removes a stream's events but keeps the stream. It appends ONE
//! event, [`StreamDeleted`], at the stream's next sequence, so sequence
//! numbers never restart. The root is spent: a coordinator refuses every later
//! command and fact to it. A stream is
//! dense from sequence 0, or from its latest tombstone: the events before a
//! tombstone are gone, the tombstone itself is read like any event, and
//! whoever folds the stream restarts from its default state at it: the
//! framework does it for an aggregate's state and for a projection the
//! router holds, and hands the tombstone to a projector that keeps state
//! of its own. A stream whose last event is a tombstone is
//! destroyed.
//!
//! The tombstone is an ordinary [`EventPage`] whose body is the event arm,
//! an `Any` of [`StreamDeleted`] (the spec's `io.angzarr.v1.StreamDeleted`,
//! decision 14.68) under [`StreamDeleted::type_url`]. It is empty; its `meta`
//! is the delete's own, as any event's is its write's: what caused it, the
//! correlation, and when. It names no program version, for no business logic
//! decided it.

pub use angzarr_proto::v1::StreamDeleted;
use angzarr_proto::v1::{event_page, EventMeta, EventPage, Sequence};
use angzarr_proto::Any;
use prost::Name;

/// The tombstone at `sequence`, of a delete that `meta` tells of.
pub fn page(sequence: u64, meta: EventMeta) -> EventPage {
    EventPage {
        meta: Some(meta),
        sequence: Some(Sequence::at(sequence)),
        body: Some(event_page::Body::Event(
            Any::from_msg(&StreamDeleted {}).unwrap_or_default(),
        )),
        serialization: None,
    }
}

/// Whether `page` is a tombstone.
pub fn is(page: &EventPage) -> bool {
    matches!(
        &page.body,
        Some(event_page::Body::Event(any)) if any.type_url == StreamDeleted::type_url()
    )
}
