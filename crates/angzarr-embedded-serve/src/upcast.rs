//! [`AppUpcast`]: an application's upcasters as the read engine's upcast
//! port.

use std::sync::Arc;

use angzarr_coordinator::angzarr_coordinator_base::{
    Code, CodedError, DiagnosticToWire, Input, Key, Upcast, UpcastError, Upcasted,
};
use angzarr_embedded::angzarr_ports::BoxFuture;
use angzarr_embedded::v1::{event_page, EventPage, Sequence};
use angzarr_embedded_host::{App, Stores};

/// An application's upcasters, each aggregate's one upcaster as its
/// registry holds it (in process, or a sidecar), as angzarr-reads'
/// [`Upcast`] port: what the read half ([`reads`](crate::reads)) passes
/// every page it answers through, so a client of GetEvents or Subscribe is
/// handed the shapes the kernel's own readers are (decision 14.39;
/// upcasting.md §2), never a stored older one.
///
/// It is the kernel's one mechanism, not a second:
/// [`Catalog::upcast_pages`](angzarr_embedded::Catalog::upcast_pages)
/// routes the pages by the rules (decision 14.155), holds each answer to
/// them and splices it, and every resulting event is answered keyed by its
/// page's sequence, a split's parts by theirs (decision 14.123); a
/// meta-event is not answered, and stays as it was. A lone payload, which
/// the read half never sends, goes the same way as one page and is
/// answered keyed no sequence: a split of it is answered as several, which
/// the driver ([`upcast_input`](angzarr_coordinator::angzarr_coordinator_base::upcast_input))
/// refuses as the rule bug it is. An upcaster that cannot be reached (a
/// sidecar down or not yet described) is [`UpcastError::Unavailable`], to
/// retry; any other failure is the upcaster's bug, answered INTERNAL under
/// its own code, as the kernel's command path answers it.
pub struct AppUpcast<R: Stores> {
    app: Arc<App<R>>,
}

impl<R: Stores> AppUpcast<R> {
    /// `app`'s upcasters.
    pub fn new(app: Arc<App<R>>) -> AppUpcast<R> {
        AppUpcast { app }
    }
}

impl<R: Stores + 'static> Upcast for AppUpcast<R> {
    fn upcast<'a>(
        &'a self,
        aggregate: &'a str,
        input: Input<'a>,
    ) -> BoxFuture<'a, Result<Vec<Upcasted>, UpcastError>> {
        Box::pin(async move {
            let (pages, lone) = match input {
                Input::Pages(pages) => (pages.to_vec(), false),
                Input::Lone(payload) => (vec![lone_page(payload.clone())], true),
            };
            let catalog = self.app.registry().catalog();
            let upcast = catalog.upcast_pages(aggregate, pages).await;
            Ok(answered(upcast.map_err(failed)?, lone))
        })
    }
}

/// `payload` as the one page of a stream, at sequence 0.
fn lone_page(payload: angzarr_embedded::Any) -> EventPage {
    EventPage {
        sequence: Some(Sequence::at(0)),
        body: Some(event_page::Body::Event(payload)),
        meta: None,
    }
}

/// Each event of `pages`, upcast, keyed by its page's sequence (no sequence
/// for a `lone` payload's); a meta-event is not answered.
fn answered(pages: Vec<EventPage>, lone: bool) -> Vec<Upcasted> {
    (pages.into_iter())
        .filter_map(|page| match page.body {
            Some(event_page::Body::Event(payload)) => Some(Upcasted {
                key: match lone {
                    true => Key::NoSequence,
                    false => Key::Sequence(page.sequence.unwrap_or_default()),
                },
                payload,
            }),
            _ => None,
        })
        .collect()
}

/// The kernel's upcast failure as the port's: an unreachable upcaster
/// unavailable, with its cause; any other the upcaster's bug, INTERNAL
/// under its own code, as the kernel answers it.
fn failed(error: angzarr_embedded::UpcastError) -> UpcastError {
    match error {
        angzarr_embedded::UpcastError::Unavailable { cause } => UpcastError::Unavailable { cause },
        other => UpcastError::Refused(CodedError::from_diagnostic(
            Code::Internal,
            &other.to_wire(),
        )),
    }
}

#[cfg(test)]
#[path = "upcast.test.rs"]
mod tests;
