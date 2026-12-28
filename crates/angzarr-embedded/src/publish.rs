//! Publishing: a store's events put on a broker, for the handlers of other
//! processes ([`Settings::publish_to`](crate::Settings::publish_to)).
//!
//! The publisher is one more reader of the store, run beside its event handlers
//! as they are ([`EventHandlers`](crate::EventHandlers)): told by the commits, on
//! tasks of its own. A call's step ends with its write and never waits for the
//! broker. It keeps one position for each stream, under the name [`PUBLISHER`],
//! in the store that holds the events: the last one that the broker has. The
//! events come to it with their commits; the store is read only for those before
//! the position's next that nobody told it of, after a crash, a stop or a long outage.
//!
//! - **While the broker is away** it goes on trying, each stream at its place, and
//!   sends what waited in order once the broker is back. It gives nothing up,
//!   and leaves no dead letter. The host is told of each failed try, with an
//!   alert once the few quick ones are spent, and the metrics count each one that the
//!   broker refused ([`Metrics::publish_failed`]).
//! - **What a crash or a stop left** is sent with its stream's next event, or as an operator
//!   catches the publisher up ([`Kernel::catch_up`](crate::Kernel::catch_up) of
//!   [`PUBLISHER`]). An event whose position was not saved is sent again: a
//!   handler drops what its own position covers.
//! - **In its present form.** An old event is upcast first, for its handler
//!   elsewhere has no upcaster of this store's aggregates. One that cannot be is
//!   announced without its content ([`angzarr_bus::Publish`]): its handler reads it
//!   from here, and meets the failure there, so no other stream waits for it.
//!
//! [`Metrics::publish_failed`]: angzarr_ports::metrics::Metrics::publish_failed

use std::borrow::Cow;
use std::sync::Arc;

use angzarr_bus::event_hub::{
    positions_of, Book, Handled, Handler, Positions, Publisher, StreamKey,
};
use angzarr_bus::Publish;
use angzarr_ports::trace::{brought, taken};
use angzarr_ports::{BoxFuture, EventStore, MaybeSend, MaybeSync, PositionStore, StoreError};
use angzarr_router::error::{Code, CodedError};
use coded_diagnostic::{Diagnostic, Report};

use crate::event_handler::{coded, held, Answered, Telling};
use crate::event_handlers::Runnable;
use crate::handle::Kernel;
use crate::v1::{Cover, EventPage};
use crate::{DiagnosticToWire as _, KernelError};

/// The name that the publisher's positions are kept under, that its reports give,
/// and that an operator catches it up by. No component can have it.
pub const PUBLISHER: &str = "angzarr.publisher";

/// A broker's error as [`Publishes`] answers it, erased: its code and args
/// ([`Diagnostic`]) and its `source` chain ([`std::error::Error`]) kept as
/// the broker gave them. Every such error, `Send` and `Sync` on every
/// target but wasm32, is one.
pub trait PublishFailure: Diagnostic + std::error::Error + MaybeSend + MaybeSync {}

impl<E: Diagnostic + std::error::Error + MaybeSend + MaybeSync> PublishFailure for E {}

/// A [`Publish`] as the settings hold it: object-safe, the broker's error
/// erased once, here ([`PublishFailure`]). Every [`Publish`] whose error is
/// a [`PublishFailure`] is one.
pub trait Publishes: MaybeSend + MaybeSync {
    /// Publish `pages`, committed on `stream`, in their order: `Ok` once
    /// the broker holds every one, else the broker's error.
    fn publish_committed<'a>(
        &'a self,
        stream: &'a Cover,
        pages: &'a [EventPage],
    ) -> BoxFuture<'a, Result<(), Box<dyn PublishFailure + 'a>>>;
}

impl<T> Publishes for T
where
    T: Publish,
    T::Error: PublishFailure,
{
    fn publish_committed<'a>(
        &'a self,
        stream: &'a Cover,
        pages: &'a [EventPage],
    ) -> BoxFuture<'a, Result<(), Box<dyn PublishFailure + 'a>>> {
        Box::pin(async move {
            let published = self.publish(stream, pages).await;
            published.map_err(|failure| Box::new(failure) as Box<dyn PublishFailure + 'a>)
        })
    }
}

/// The host's [`Publishes`], given each event in its present form.
struct Outlet {
    kernel: Kernel,
    to: Arc<dyn Publishes>,
}

impl Outlet {
    /// `pages` of `stream` as they are now; without their content, where they
    /// cannot be put so.
    async fn present<'p>(&self, stream: &Cover, pages: &'p [EventPage]) -> Cow<'p, [EventPage]> {
        let catalog = self.kernel.registry().catalog();
        let upcast = catalog.upcast_lent(&stream.aggregate, Cow::Borrowed(pages));
        match upcast.await {
            Ok(present) => present,
            Err(_) => pages.iter().map(EventPage::announced).collect(),
        }
    }
}

impl Publish for Outlet {
    type Error = Report;

    async fn publish<'a>(
        &'a self,
        stream: &'a Cover,
        pages: &'a [EventPage],
    ) -> Result<(), Report> {
        // The broker's, and not an upcaster's.
        let trace = taken();
        let pages = self.present(stream, pages).await;
        let published = self.to.publish_committed(stream, &pages);
        brought(trace, published).await.map_err(|failure| {
            let metrics = self.kernel.measured_by();
            metrics.publish_failed(&stream.aggregate, failure.code());
            Report::of(&*failure)
        })
    }
}

/// The publisher as a hub of an application runs it: [`Publisher`], what holds a
/// stream told to the host.
pub(crate) struct Publishing {
    publisher: Publisher<Outlet>,
    kernel: Kernel,
    told: Telling,
}

impl Publishing {
    /// `kernel`'s publisher of what `store` holds, and its positions there; none, where
    /// the host publishes nowhere.
    pub(crate) fn of<S: EventStore + PositionStore + 'static>(
        kernel: &Kernel,
        store: &Arc<S>,
        told: &Telling,
    ) -> Option<(Publishing, Arc<dyn Positions>)> {
        let to = Arc::clone(kernel.settings().publishes()?);
        let kernel = kernel.clone();
        let outlet = Outlet {
            kernel: kernel.clone(),
            to,
        };
        let positions = positions_of(Arc::clone(store), PUBLISHER);
        let away = |error: &dyn Diagnostic| {
            CodedError::from_diagnostic(Code::Unavailable, &error.to_wire())
        };
        let publishing = Publishing {
            publisher: Publisher::new(outlet, Arc::clone(&positions), away),
            kernel,
            told: Arc::clone(told),
        };
        Some((publishing, positions))
    }
}

impl Handler for Publishing {
    type Answer = Answered;

    fn wants(&self, stream: &Cover) -> bool {
        self.publisher.wants(stream)
    }

    fn takes_books(&self) -> bool {
        self.publisher.takes_books()
    }

    fn traces(&self) -> bool {
        self.kernel.settings().traced_by().is_on()
    }

    fn paused<'a>(&'a self, stream: &'a StreamKey) -> BoxFuture<'a, Result<bool, StoreError>> {
        self.publisher.paused(stream)
    }

    fn handle(&self, book: Book) -> BoxFuture<'_, Handled<Answered>> {
        Box::pin(async move {
            match self.publisher.handle(book).await {
                Handled::To { next, answer: () } => Handled::To {
                    next,
                    answer: Answered::Nothing,
                },
                Handled::Moved => Handled::Moved,
                Handled::Away(error, tries) => Handled::Away(error, tries),
                Handled::Elsewhere(error, left) => Handled::Elsewhere(error, left),
                Handled::Stopped(error) => Handled::Stopped(error),
            }
        })
    }

    fn held(&self, stream: &StreamKey, next: Option<u64>, error: &CodedError, failures: u32) {
        let alert = failures > self.kernel.retryable().max_retries;
        let failed = held(PUBLISHER, (stream, next), error, alert);
        (self.told)(&angzarr_bus::Report::Failed(&failed));
    }

    fn coded(&self, error: &StoreError) -> CodedError {
        coded(&KernelError::Store(error.clone()))
    }
}

/// It writes nothing but its position, after the broker has the event: while the
/// disk is full it tries again as for a broker that is away.
impl Runnable for Publishing {}

#[cfg(test)]
#[path = "publish.test.rs"]
mod tests;
