//! [`AnyFeed`]: a feed of any driver, as one type; and [`Feeds`], what opens one for
//! each handler that a host runs.

use std::any::Any;
use std::convert::Infallible;
use std::sync::Arc;

use angzarr_ports::{BoxFuture, MaybeSend, MaybeSync, Time};
use coded_diagnostic::Report as Cause;

use super::feed::{Answer, Brought, Feed, Notice, Unreadable};
use crate::Scope;

/// Where the event handlers of a program are fed from: a broker, or another process's
/// own event stream. It is asked once for each handler, and again whenever the feed
/// it gave has ended.
pub trait Feeds: MaybeSend + MaybeSync {
    /// Whether it is a broker, which shares a handler's events among its copies: known
    /// before any connection stands.
    fn is_a_broker(&self) -> bool;

    /// The events of `scope` for `component`, whose copies all ask under this one name:
    /// a broker brings each event to one of them. `time` is what the feed waits on.
    ///
    /// # Errors
    ///
    /// The connection cannot be made: it is asked again, after a delay.
    fn open<'a>(
        &'a self,
        component: &'a str,
        scope: &'a Scope,
        time: Arc<dyn Time>,
    ) -> BoxFuture<'a, Result<AnyFeed, Cause>>;
}

/// A feed of whichever driver.
pub struct AnyFeed(Box<dyn DynFeed>);

impl AnyFeed {
    /// `feed`, whatever its ticket and its failure.
    pub fn new<F: Feed + 'static>(feed: F) -> AnyFeed {
        AnyFeed(Box::new(feed))
    }
}

/// The ticket of a feed of whichever driver: only that feed knows what it is.
pub struct AnyTicket(Box<dyn Ticket>);

trait Ticket: MaybeSend {
    fn any(self: Box<Self>) -> Box<dyn Any>;
}

impl<T: MaybeSend + 'static> Ticket for T {
    fn any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

/// [`Feed`], object-safe.
trait DynFeed: MaybeSend + MaybeSync {
    fn is_a_brokers(&self) -> bool;
    fn next(&self) -> BoxFuture<'_, Result<Brought<AnyTicket>, Cause>>;
    fn answer(&self, ticket: AnyTicket, answer: Answer) -> BoxFuture<'_, Result<(), Cause>>;
    fn leave(&self) -> BoxFuture<'_, Result<(), Cause>>;
    fn keep(&self) -> BoxFuture<'_, Result<Infallible, Cause>>;
}

impl<F: Feed> DynFeed for F {
    fn is_a_brokers(&self) -> bool {
        Feed::is_a_brokers(self)
    }

    fn next(&self) -> BoxFuture<'_, Result<Brought<AnyTicket>, Cause>> {
        Box::pin(async move {
            let brought = Feed::next(self).await.map_err(|error| Cause::of(&error))?;
            Ok(any_brought(brought))
        })
    }

    fn answer(&self, ticket: AnyTicket, answer: Answer) -> BoxFuture<'_, Result<(), Cause>> {
        // Another feed's names no message of this one.
        let own = ticket.0.any().downcast::<F::Ticket>().ok();
        Box::pin(async move {
            let Some(own) = own else { return Ok(()) };
            let answered = Feed::answer(self, *own, answer).await;
            answered.map_err(|error| Cause::of(&error))
        })
    }

    fn leave(&self) -> BoxFuture<'_, Result<(), Cause>> {
        Box::pin(async move { Feed::leave(self).await.map_err(|error| Cause::of(&error)) })
    }

    fn keep(&self) -> BoxFuture<'_, Result<Infallible, Cause>> {
        Box::pin(async move { Feed::keep(self).await.map_err(|error| Cause::of(&error)) })
    }
}

fn any_brought<T: MaybeSend + 'static>(brought: Brought<T>) -> Brought<AnyTicket> {
    let any = |ticket| AnyTicket(Box::new(ticket));
    match brought {
        Brought::Notice(notice) => Brought::Notice(Notice {
            stream: notice.stream,
            head: notice.head,
            pages: notice.pages,
            trace: notice.trace,
            redelivered: notice.redelivered,
            ticket: notice.ticket.map(any),
        }),
        Brought::Unreadable(Unreadable { event, ticket }) => Brought::Unreadable(Unreadable {
            event,
            ticket: any(ticket),
        }),
    }
}

impl Feed for AnyFeed {
    type Ticket = AnyTicket;
    type Error = Cause;

    fn is_a_brokers(&self) -> bool {
        self.0.is_a_brokers()
    }

    async fn next(&self) -> Result<Brought<AnyTicket>, Cause> {
        self.0.next().await
    }

    async fn answer(&self, ticket: AnyTicket, answer: Answer) -> Result<(), Cause> {
        self.0.answer(ticket, answer).await
    }

    async fn leave(&self) -> Result<(), Cause> {
        self.0.leave().await
    }

    async fn keep(&self) -> Result<Infallible, Cause> {
        self.0.keep().await
    }
}
