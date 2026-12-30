//! What a broker is told of the events that it brings: its feeds as they are, but for
//! a note of each answer that a coordinator gives.

use std::convert::Infallible;
use std::sync::{Arc, Mutex};

use angzarr_embedded::angzarr_bus::event_hub::{
    Answer, AnyFeed, AnyTicket, Brought, Feed, Feeds, Notice,
};
use angzarr_embedded::angzarr_bus::{Scope, Time};
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::coded_diagnostic::Report;
use angzarr_embedded::v1::Cover;

use crate::tests::policy::locked;

/// What a broker said and was told, in order.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Said {
    /// It brought the event of the stream at the sequence.
    Brought(Cover, u64),
    /// It is asked to bring that one again.
    Again(Cover, u64),
    /// It is told that that one is done.
    Done(Cover, u64),
}

type Noted = Arc<Mutex<Vec<Said>>>;

/// A broker's feeds, each answer noted.
pub(crate) struct Watched {
    feeds: Arc<dyn Feeds>,
    noted: Noted,
}

impl Watched {
    pub(crate) fn over(feeds: Arc<dyn Feeds>) -> Watched {
        Watched {
            feeds,
            noted: Noted::default(),
        }
    }

    /// Where what it says and is told is noted.
    pub(crate) fn noted(&self) -> Noted {
        Arc::clone(&self.noted)
    }
}

impl Feeds for Watched {
    fn is_a_broker(&self) -> bool {
        self.feeds.is_a_broker()
    }

    fn open<'a>(
        &'a self,
        component: &'a str,
        scope: &'a Scope,
        time: Arc<dyn Time>,
    ) -> BoxFuture<'a, Result<AnyFeed, Report>> {
        Box::pin(async move {
            let feed = self.feeds.open(component, scope, time).await?;
            let noted = self.noted();
            Ok(AnyFeed::new(OneFeed { feed, noted }))
        })
    }
}

struct OneFeed {
    feed: AnyFeed,
    noted: Noted,
}

/// A message's own ticket, and its event.
type Ticket = (AnyTicket, Cover, u64);

impl OneFeed {
    fn notes(&self, said: Said) {
        locked(&self.noted).push(said);
    }
}

impl Feed for OneFeed {
    type Ticket = Ticket;
    type Error = Report;

    fn is_a_brokers(&self) -> bool {
        self.feed.is_a_brokers()
    }

    async fn next(&self) -> Result<Brought<Ticket>, Report> {
        let Brought::Notice(notice) = self.feed.next().await? else {
            panic!("no scenario here damages what the broker keeps");
        };
        let (stream, sequence) = (notice.stream.cover().clone(), notice.head - 1);
        self.notes(Said::Brought(stream.clone(), sequence));
        Ok(Brought::Notice(Notice {
            stream: notice.stream,
            head: notice.head,
            pages: notice.pages,
            trace: notice.trace,
            redelivered: notice.redelivered,
            ticket: notice.ticket.map(|own| (own, stream, sequence)),
        }))
    }

    async fn answer(&self, (own, stream, at): Ticket, answer: Answer) -> Result<(), Report> {
        self.notes(match answer {
            Answer::Done => Said::Done(stream, at),
            Answer::Again(_) | Answer::Left => Said::Again(stream, at),
        });
        self.feed.answer(own, answer).await
    }

    async fn leave(&self) -> Result<(), Report> {
        self.feed.leave().await
    }

    async fn keep(&self) -> Result<Infallible, Report> {
        self.feed.keep().await
    }
}
