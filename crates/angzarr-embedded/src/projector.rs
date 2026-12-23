//! Projectors: ONE port, run two ways.
//!
//! A projector is a [`ProjectorService`]: handed a book of
//! one stream's events, it answers a `Projection`. A hand-written one, a
//! generated one (through [`markup::Projected`](super::markup::Projected)) and a
//! remote one (a child's `ProjectorService`, the host's) are the same
//! port, and run any of these ways:
//!
//! - **registered** in the [`Registry`](super::Registry)
//!   ([`Registry::projector`](super::Registry::projector),
//!   [`Registry::described_projector`](super::Registry::described_projector)):
//!   it is handed its sources' events, an event at a time, from the
//!   position it records per stream in the store, as a policy is;
//!   a stream no event arrives on is caught up only when an operator
//!   triggers it ([`Kernel::catch_up`](super::Kernel::catch_up), decision
//!   14.166);
//! - **on the bus**, a [`Subscription`](super::Subscription) of a
//!   [`Bus`](super::Bus): handed one event at a time by each of a pool of
//!   instances (the bus's module).
//!
//! What a projector is handed, any way, is per stream; no order crosses
//! streams, and nothing numbers across them:
//!
//! - a book of one stream's events, in sequence order, after the last it
//!   was handed of that stream, `next_sequence` the stream's length (on
//!   the bus, one event, and out of order only when several of a stream
//!   are asked for at once);
//! - a TOMBSTONE ([`angzarr_ports::tombstone`]), the event a purge leaves
//!   of a stream, is an ordinary event in a book: it resets that stream.
//!   Whatever the projector held of it before is gone, and the events
//!   after it are the stream's again. Sequences never restart, so a
//!   projector's position on a purged stream stays valid and it is handed
//!   the tombstone, then what is written after it. A stream whose last
//!   event is a tombstone is destroyed.

use angzarr_proto::v1::{event_page, Cover, EventBook, EventPage};
use angzarr_router::cpb::ProjectRequest;

use super::catalog::Catalog;
use super::error::KernelError;

/// The request handing a projector `pages` read from `cover`'s stream,
/// `next_sequence` long, each upcast through its aggregate's upcast port: the
/// event arm, and an edition's `EditionEnded` in its meta-event arm (how an
/// event handler learns the edition is over, decision 14.129). A fork page
/// is the system layer's and is never handed, though its sequence counts.
/// Refused with the upcast's error.
pub(super) async fn project_request(
    catalog: &Catalog,
    cover: &Cover,
    pages: Vec<EventPage>,
    next_sequence: u64,
) -> Result<ProjectRequest, KernelError> {
    let pages = (catalog.upcast_pages(&cover.aggregate, pages).await).map_err(|error| {
        KernelError::Upcast {
            stream: Box::new(cover.clone()),
            error,
        }
    })?;
    let pages = pages
        .into_iter()
        .filter(|page| {
            matches!(page.body, Some(event_page::Body::Event(_))) || angzarr_ports::is_ended(page)
        })
        .collect();
    let book = EventBook {
        cover: Some(cover.clone()),
        pages,
        next_sequence: Some(angzarr_proto::v1::Sequence::at(next_sequence)),
        snapshot: None,
    };
    Ok(ProjectRequest {
        events: Some(book),
        resequenced: false,
    })
}
