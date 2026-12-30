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
//! - a book of one stream's events, in sequence order, after the last it
//!   was handed of that stream, `next_sequence` one past the last of them;
//! - a TOMBSTONE ([`angzarr_ports::tombstone`]), the event a delete leaves
//!   of a stream, is an ordinary event in a book: it resets that stream.
//!   Whatever the projector held of it before is gone, and the events
//!   after it are the stream's again. Sequences never restart, so a
//!   projector's position on a deleted stream stays valid and it is handed
//!   the tombstone, then what is written after it. A stream whose last
//!   event is a tombstone is destroyed.

use angzarr_proto::v1::{Cover, EventBook, EventPage};
use angzarr_router::cpb::ProjectRequest;

use super::catalog::Catalog;
use super::error::KernelError;
use super::open_calls::Step;

/// The request handing a projector `page`, the event of `step`, read from `cover`'s
/// stream, `next_sequence` long, upcast through its aggregate's upcast port: the
/// event a page hands over ([`angzarr_router::page_event`]), the stream's delete
/// and its end among them. Refused with the upcast's error.
pub(super) async fn project_request(
    catalog: &Catalog,
    (cover, step): (&Cover, &Step),
    page: EventPage,
    next_sequence: u64,
) -> Result<ProjectRequest, KernelError> {
    let pages = (catalog.upcast_event(&cover.aggregate, page, step).await).map_err(|error| {
        KernelError::Upcast {
            stream: Box::new(cover.clone()),
            error,
        }
    })?;
    let pages = pages
        .into_iter()
        .filter(|page| angzarr_router::page_event(page).is_some())
        .collect();
    let book = EventBook {
        cover: Some(cover.clone()),
        pages,
        next_sequence: Some(angzarr_proto::v1::Sequence::at(next_sequence)),
        snapshot: None,
    };
    Ok(ProjectRequest { events: Some(book) })
}
