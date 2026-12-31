//! Publishing: a store's events put on a broker, for the handlers of other
//! processes ([`Settings::publish_to`](crate::Settings::publish_to)).
//!
//! The publisher runs beside the store's event handlers
//! ([`EventHandlers`](crate::EventHandlers)), on tasks of its own. To the store it is one more
//! hearer of every event saved here, by the name [`PUBLISHER`]: an event waits for it until
//! the broker has it. A call's step ends with its write and never waits for the broker. The
//! events come to the publisher with their saves; the store is read only for those that a crash,
//! a stop or another copy of the application left ([`Publisher`]). Who may reach the broker with
//! what, and in what order, is said there.
//!
//! - **While the broker is away**, or does not take an event, it goes on trying. It gives nothing
//!   up, and leaves no dead letter. The host is told of each try of a stream that left something,
//!   with an alert once the few quick ones are spent, and once more as nothing is left there
//!   that was alerted ([`Report::Released`](angzarr_bus::Report::Released)). No measure counts the tries: what waits
//!   is in the outbox's, under this name.
//! - **What a crash or a stop left** is sent at the next start, or by another copy that runs.
//!   Nobody catches the publisher up: it has no place on a stream that could be behind.
//! - **In its present form.** An old event is upcast first, for its handler
//!   elsewhere has no upcaster of this store's aggregates. One that cannot be is
//!   announced without its content ([`angzarr_bus::Publish`]): its handler reads it
//!   from here, and meets the failure there, so no other stream waits for it.

use std::borrow::Cow;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};

use angzarr_bus::event_hub::{self, AnyFeed, Publisher, StreamKey};
use angzarr_bus::{Publish, PublishFailure, PublishFault, StopHandle};
use angzarr_ports::trace::{brought, taken};
use angzarr_ports::{BoxFuture, EventStore, MaybeSend, MaybeSync, Spawn, Time, Touched};
use angzarr_router::error::{Code, CodedError};
use angzarr_router::Deadline;
use coded_diagnostic::{Diagnostic, Report};

use crate::event_handler::held;
use crate::event_handlers::{asked_of, now, stopped, Asked, OnTasks, Runs, State};
use crate::handle::Kernel;
use crate::v1::{Cover, EventPage};
use crate::DiagnosticToWire as _;

/// The name by which events wait for the publisher in a store, and that its reports give. No
/// component can have it.
pub const PUBLISHER: &str = "angzarr.publisher";

/// Of how many streams the publisher sends events at once.
const AT_ONCE: NonZeroUsize = match NonZeroUsize::new(8) {
    Some(streams) => streams,
    None => NonZeroUsize::MIN,
};

/// A [`Publish`] as the settings hold it: object-safe, the broker's error
/// erased once, here ([`PublishFailure`]). Every [`Publish`] is one.
pub trait Publishes: MaybeSend + MaybeSync {
    /// Publish `pages`, committed on `stream`, in their order: `Ok` once
    /// the broker holds every one, else the broker's error.
    fn publish_committed<'a>(
        &'a self,
        stream: &'a Cover,
        pages: &'a [EventPage],
    ) -> BoxFuture<'a, Result<(), Box<dyn PublishFailure + 'a>>>;
}

impl<T: Publish> Publishes for T {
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

/// A broker's error, that of a [`Publishes`] whose borrow is over.
#[derive(Debug)]
struct Untaken {
    why: Report,
    fault: PublishFault,
}

impl std::fmt::Display for Untaken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.why.fmt(f)
    }
}

impl std::error::Error for Untaken {}

impl Diagnostic for Untaken {
    fn code(&self) -> &str {
        self.why.code()
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        self.why.args()
    }
}

impl PublishFailure for Untaken {
    fn fault(&self) -> PublishFault {
        self.fault
    }
}

impl Publish for Outlet {
    type Error = Untaken;

    async fn publish<'a>(
        &'a self,
        stream: &'a Cover,
        pages: &'a [EventPage],
    ) -> Result<(), Untaken> {
        // The broker's, and not an upcaster's.
        let trace = taken();
        let pages = self.present(stream, pages).await;
        let published = self.to.publish_committed(stream, &pages);
        brought(trace, published).await.map_err(|failure| Untaken {
            why: Report::of(&*failure),
            fault: failure.fault(),
        })
    }
}

/// The publisher, not started yet.
pub(crate) struct Publishing<S>(event_hub::Publishing<Outlet, S>);

impl<S: EventStore + 'static> Publishing<S> {
    /// `kernel`'s publisher of what is saved in `store`; none, where the host publishes
    /// nowhere.
    pub(crate) fn of(kernel: &Kernel, store: &Arc<S>, on: &OnTasks<'_>) -> Option<Publishing<S>> {
        let to = Arc::clone(kernel.settings().publishes()?);
        let (told, quick) = (Arc::clone(&on.told), kernel.retryable().max_retries);
        let alerts = Arc::clone(kernel.memory().alerts());
        let raised = Arc::clone(&alerts);
        let hears = Arc::clone(&told);
        let left = move |stream: &StreamKey, at: Option<u64>, error: &CodedError, failures: u32| {
            let alert = failures > quick;
            if alert {
                raised.raised(PUBLISHER, stream.cover(), at);
            }
            let failed = held(PUBLISHER, (stream, at), error, alert);
            told(&angzarr_bus::Report::Failed(&failed));
        };
        // @spec BUS-AWAY-002
        let over = move |stream: &StreamKey, next: u64| {
            let stream = stream.cover();
            if let Some(sequence) = alerts.released(PUBLISHER, stream, (next, false)) {
                hears(&angzarr_bus::Report::Released {
                    subscription: PUBLISHER,
                    stream,
                    sequence,
                });
            }
        };
        Some(Publishing(event_hub::Publishing {
            to: Outlet {
                kernel: kernel.clone(),
                to,
            },
            store: Arc::clone(store),
            instances: AT_ONCE,
            retry: on.retry,
            coded: |error| CodedError::from_diagnostic(Code::Unavailable, &error.to_wire()),
            held: Arc::new(left),
            over: Arc::new(over),
        }))
    }

    /// Started: its tasks go to `spawn`. It hears of each save here if it is `woken`.
    pub(crate) fn runs(self, spawn: &dyn Spawn, time: Arc<dyn Time>, woken: bool) -> Sending {
        let publisher = Publisher::start(PUBLISHER, self.0, spawn, time);
        Sending {
            publisher: Mutex::new(State::Runs(publisher)),
            woken,
        }
    }
}

/// The publisher, running or stopped, as the kernel reaches it: it is told of saves, and asked
/// for no event.
pub(crate) struct Sending {
    publisher: Mutex<State<Publisher>>,
    woken: bool,
}

impl Runs for Sending {
    fn told(&self, saved: Touched) {
        if self.woken {
            asked_of(&self.publisher, |on| on.told(saved), ());
        }
    }

    fn call(&self, _: &StreamKey, _: u64, _: Deadline) -> Asked {
        None
    }

    fn backfill(&self, _: &StreamKey, _: u64) -> Asked {
        None
    }

    fn put_back(&self, _: &StreamKey, _: u64) -> Asked {
        None
    }

    fn quiet(&self) -> BoxFuture<'static, u64> {
        asked_of(&self.publisher, |on| Box::pin(on.quiet()), now(0))
    }

    fn attach(&self, _: AnyFeed) -> BoxFuture<'static, Result<(), Report>> {
        now(Ok(()))
    }

    /// It takes nothing of a broker.
    fn leave(&self) {}

    fn cut(&self) {
        let steps: Option<StopHandle> = asked_of(&self.publisher, |on| Some(on.cut()), None);
        steps.iter().for_each(StopHandle::fire);
    }

    fn stop(&self) -> BoxFuture<'static, usize> {
        stopped(&self.publisher, |on| Box::pin(on.stop()))
    }
}

#[cfg(test)]
#[path = "publish.test.rs"]
mod tests;
