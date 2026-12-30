//! Projectors: ONE port, run two ways.
//!
//! A projector is a [`ProjectorService`]: handed a book of
//! one stream's events, it answers once they are projected. A hand-written one, a
//! generated one (through [`markup::Projected`](super::markup::Projected)) and a
//! remote one (a child's `ProjectorService`, the host's) are the same
//! port, and run any of these ways:
//!
//! - **registered** in the [`Registry`](super::Registry)
//!   ([`Registry::projector`](super::Registry::projector),
//!   [`Registry::described_projector`](super::Registry::described_projector)):
//!   it is handed its sources' events, an event at a time, from the
//!   position it records per stream in the store, as a policy is;
//!   a start hands it what was saved for it and it has not had, and any
//!   other stream no event arrives on is caught up only when an operator
//!   triggers it ([`Kernel::catch_up`](super::Kernel::catch_up), decision
//!   14.166);
//! - **named by a SIMPLE call**
//!   ([`Kernel::handle_sync`](super::Kernel::handle_sync)), which waits for
//!   the running projector to answer the call's events.
//!
//! What a projector is handed, any way, is per stream; no order crosses
//! streams, and nothing numbers across them:
//!
//! - one stream's events, one at a time in sequence order, after the last it
//!   was handed of that stream;
//! - a TOMBSTONE ([`angzarr_ports::tombstone`]), the event a delete leaves
//!   of a stream, is an ordinary event: it resets that stream.
//!   Whatever the projector held of it before is gone, and the events
//!   after it are the stream's again. Sequences never restart, so a
//!   projector's position on a deleted stream stays valid and it is handed
//!   the tombstone, then what is written after it. A stream whose last
//!   event is a tombstone is destroyed.

use angzarr_proto::v1::{Cover, EventPage};
use angzarr_router::cpb::EventCall;

use super::attempts::Attempts;
use super::catalog::Catalog;
use super::error::KernelError;

/// `page`, the event of `tries`, read from `cover`'s stream, as a projector is
/// handed it: upcast through its aggregate's upcast port, the stream's delete
/// and its end like any other. None for a page that hands no event over
/// ([`angzarr_router::page_event`]). Refused with the upcast's error.
pub(super) async fn event_call(
    catalog: &Catalog,
    (cover, tries): (&Cover, &Attempts<'_>),
    page: EventPage,
) -> Result<Option<EventCall>, KernelError> {
    let upcast = catalog
        .upcast_event(&cover.aggregate, page, tries.step)
        .await;
    let pages = upcast.map_err(|error| KernelError::Upcast {
        stream: Box::new(cover.clone()),
        error,
    })?;
    let mut events = pages.into_iter();
    let event = events.find(|page| angzarr_router::page_event(page).is_some());
    Ok(event.map(|event| EventCall {
        cover: cover.clone(),
        event,
        delivery: tries.delivery.clone(),
    }))
}
