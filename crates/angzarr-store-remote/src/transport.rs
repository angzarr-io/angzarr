//! [`SubscribeTransport`]: the writer's events, read through
//! `EventStreamService.Subscribe`, as a push `Transport` for angzarr-bus.
//!
//! The subscriptions are served as a feed ([`Subscribed`]) and pumped
//! ([`Pumped`]), so the credit's instances, one delivery of a stream at a
//! time, and a held delivery's redelivery are the bus's own.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use crate::remote::cursor;
use crate::RemoteStore;
use angzarr_bus::{
    Body, Delivery, Feed, MaybeSend, Opening, OrderingKey, PullTransport, Pumped, Settle, Sink,
    Start, Stop, Transport,
};
use angzarr_ports::{EventRead, ListStreams, StoreError, StreamRef};
use angzarr_proto::v1::{Cover, EventBook};
use tokio::sync::{Mutex as AsyncMutex, Notify};
use tonic::codegen::tokio_stream::{self, Stream, StreamExt, StreamMap};
use tonic::Status;

/// How a [`SubscribeTransport`] paces its reads: each a host's to set,
/// each at its documented default until set.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SubscribeSettings {
    /// How many received events a run holds unhandled before it stops
    /// reading its subscriptions: the transport's own flow control then
    /// closes, and the writer drops the subscriber as too slow, which
    /// resubscribes from its cursors losing nothing
    /// (queries-and-subscriptions.md section 5). More holds more memory and
    /// rides out a longer stall without a resubscribe. Default
    /// [`SubscribeSettings::DEFAULT_HOLD`].
    pub hold: NonZeroUsize,
    /// How long a delivery held without a delay of its own waits before it
    /// is offered again. Default [`SubscribeSettings::DEFAULT_HELD`].
    pub held: Duration,
}

impl SubscribeSettings {
    /// The hold by default: 64 events.
    pub const DEFAULT_HOLD: NonZeroUsize = match NonZeroUsize::new(64) {
        Some(hold) => hold,
        None => NonZeroUsize::MIN,
    };
    /// The wait of a delivery held without a delay, by default: 50 ms.
    pub const DEFAULT_HELD: Duration = Duration::from_millis(50);
}

impl Default for SubscribeSettings {
    fn default() -> SubscribeSettings {
        SubscribeSettings {
            hold: SubscribeSettings::DEFAULT_HOLD,
            held: SubscribeSettings::DEFAULT_HELD,
        }
    }
}

/// Subscribes to the writer's events. A run lists the streams of each
/// aggregate of its scope (`ListStreams`, its aggregate filter), then subscribes
/// to each aggregate on every timeline it found (main, and each edition
/// listed), each stream from its mark in the opening ([`Opening::marks`],
/// read by the bus from the subscriber's tracker, wherever it keeps them),
/// a stream not marked from its start, or, opened [now](Start::Now), from
/// the head it holds when listed. The writer catches each stream up from
/// there, then sends what commits after, per stream in order. When the
/// writer drops a subscription (too slow) or the connection ends, the run
/// subscribes again from the next sequence of each stream it has not
/// received: what it missed is recovered from the writer's store by the
/// bus, never lost, and what it already handled is de-duplicated by stream
/// sequence. A stop takes nothing new once the delivery in its handler
/// settles.
pub struct SubscribeTransport {
    pumped: Pumped<Subscribed>,
}

impl SubscribeTransport {
    /// A transport over `store` (where the bus reads, too), on the default
    /// [`SubscribeSettings`].
    pub fn new(store: &RemoteStore) -> SubscribeTransport {
        SubscribeTransport::with(store, SubscribeSettings::default())
    }

    /// A transport over `store` (where the bus reads, too), paced as
    /// `settings` say.
    pub fn with(store: &RemoteStore, settings: SubscribeSettings) -> SubscribeTransport {
        SubscribeTransport {
            pumped: Pumped::new(Subscribed {
                store: store.clone(),
                settings,
            }),
        }
    }
}

impl Transport for SubscribeTransport {
    type Error = StoreError;

    fn run<'a, K: Sink>(
        &'a self,
        opening: Opening<'a>,
        sink: &'a K,
        stop: Stop,
    ) -> impl Future<Output = Result<(), StoreError>> + MaybeSend + 'a {
        self.pumped.run(opening, sink, stop)
    }
}

/// The subscriptions as a pull transport: opens a [`Books`] feed per run.
struct Subscribed {
    store: RemoteStore,
    settings: SubscribeSettings,
}

impl PullTransport for Subscribed {
    type Token = Delivery;
    type Error = StoreError;
    type Feed<'t>
        = Books<'t>
    where
        Self: 't;

    async fn open<'t>(&'t self, opening: Opening<'_>) -> Result<Books<'t>, StoreError> {
        let mut state = State::default();
        for (cover, mark) in opening.marks {
            state
                .received
                .insert(OrderingKey::of(cover), (cover.clone(), *mark));
        }
        let mut timelines = BTreeSet::new();
        for aggregate in opening.scope.aggregates() {
            timelines.insert(Timeline {
                aggregate: aggregate.clone(),
                edition: None,
            });
            for stream in self.store.list_streams(Some(aggregate)).await? {
                timelines.insert(Timeline::of(&stream));
                let key = OrderingKey::of(&stream);
                if opening.unmarked == Start::Now && !state.received.contains_key(&key) {
                    let head = self.store.head(StreamRef::try_from(&stream)?).await?;
                    state.received.insert(key, (stream, head.next_sequence));
                }
            }
        }
        let feed = Books {
            store: &self.store,
            timelines: timelines.into_iter().collect(),
            calls: AsyncMutex::new(StreamMap::new()),
            state: Mutex::new(state),
            changed: Notify::new(),
            settings: self.settings,
        };
        for at in 0..feed.timelines.len() {
            feed.join(at).await?;
        }
        Ok(feed)
    }
}

/// One aggregate's streams on one timeline: what one subscription covers.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Timeline {
    aggregate: String,
    edition: Option<String>,
}

impl Timeline {
    /// The timeline `stream` is on.
    fn of(stream: &Cover) -> Timeline {
        Timeline {
            aggregate: stream.aggregate.clone(),
            edition: stream.edition.clone(),
        }
    }
}

/// A subscription's answers, then `None` once it ends: an end is told, not
/// lost, so the run subscribes again.
type Answers = Pin<Box<dyn Stream<Item = Option<Result<EventBook, Status>>> + Send>>;

/// What is received and what is out.
#[derive(Default)]
struct State {
    /// Each stream's next sequence to receive, with its cover: its mark at
    /// the opening, then past each event received.
    received: BTreeMap<OrderingKey, (Cover, u64)>,
    /// Deliveries not yet handed out, in arrival order, each with the
    /// instant before which it is not offered (a held one's delay).
    queue: VecDeque<(Delivery, Option<Instant>)>,
    /// The streams with a delivery out, unsettled.
    out: BTreeSet<OrderingKey>,
}

/// One run's deliveries.
struct Books<'s> {
    store: &'s RemoteStore,
    /// What the run subscribes to, one subscription each, keyed by index.
    timelines: Vec<Timeline>,
    /// The live subscriptions, by index into `timelines`.
    calls: AsyncMutex<StreamMap<usize, Answers>>,
    state: Mutex<State>,
    /// A settlement freed a stream or returned a delivery.
    changed: Notify,
    settings: SubscribeSettings,
}

/// `after` past `now`, or, past the furthest instant the clock holds
/// (a retry policy with no ceiling), as far as an instant can be.
fn due(now: Instant, after: Duration) -> Instant {
    let mut wait = after;
    loop {
        if let Some(when) = now.checked_add(wait) {
            return when;
        }
        wait /= 2;
    }
}

/// A delivery of `page` of `stream`.
fn delivery(stream: &Cover, page: angzarr_proto::v1::EventPage) -> Delivery {
    Delivery {
        key: OrderingKey::of(stream),
        stream: stream.clone(),
        sequence: page.plain_sequence(),
        attempt: None,
        body: Body::Event(Box::new(page)),
    }
}

impl Books<'_> {
    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The resume points of `timeline`'s streams: each stream's next
    /// sequence to receive.
    fn seen(
        &self,
        timeline: &Timeline,
    ) -> Vec<angzarr_proto_transport_distributed::v1::StreamCursor> {
        (self.state().received.values())
            .filter(|(cover, _)| Timeline::of(cover) == *timeline)
            .map(|(cover, next)| cursor(cover, *next))
            .collect()
    }

    /// Subscribe to timeline `at` from what is received so far.
    async fn join(&self, at: usize) -> Result<(), StoreError> {
        let timeline = &self.timelines[at];
        let seen = self.seen(timeline);
        let books = (self.store)
            .subscribe(&timeline.aggregate, timeline.edition.as_deref(), seen)
            .await?;
        let answers: Answers = Box::pin(books.map(Some).chain(tokio_stream::once(None)));
        self.calls.lock().await.insert(at, answers);
        Ok(())
    }

    /// The first queued delivery whose stream has none out and whose delay
    /// has passed, handed out; else, when one waits on its delay, the
    /// instant the earliest becomes due.
    fn ready(&self) -> Result<Delivery, Option<Instant>> {
        let mut guard = self.state();
        let state = &mut *guard;
        let now = Instant::now();
        let mut due = None;
        let mut backing_off = BTreeSet::new();
        let mut found = None;
        for (at, (queued, not_before)) in state.queue.iter().enumerate() {
            if state.out.contains(&queued.key) || backing_off.contains(&queued.key) {
                continue;
            }
            match not_before {
                Some(when) if *when > now => {
                    // Nothing of its stream is offered before it: a later
                    // event would have the hub recover this one at once.
                    backing_off.insert(queued.key.clone());
                    due = Some(due.map_or(*when, |earliest: Instant| earliest.min(*when)));
                }
                _ => {
                    found = Some(at);
                    break;
                }
            }
        }
        let (next, _) = found.and_then(|at| state.queue.remove(at)).ok_or(due)?;
        state.out.insert(next.key.clone());
        Ok(next)
    }

    /// Whether the settings' hold of received events wait to be handed out: the run
    /// reads its subscriptions no further until a delivery is handed out.
    fn holds_enough(&self) -> bool {
        self.state().queue.len() >= self.settings.hold.get()
    }

    /// Queue the events of a received `book` not received before, each
    /// stream's cursor moved past them.
    fn received(&self, book: EventBook) {
        let Some(stream) = book.cover else { return };
        let key = OrderingKey::of(&stream);
        let mut state = self.state();
        let mut next = state.received.get(&key).map_or(0, |(_, next)| *next);
        for page in book.pages {
            let sequence = page.plain_sequence();
            if sequence < next {
                continue;
            }
            next = sequence + 1;
            state.queue.push_back((delivery(&stream, page), None));
        }
        state.received.insert(key, (stream, next));
    }
}

impl Feed for Books<'_> {
    type Token = Delivery;
    type Error = StoreError;

    async fn next(&self) -> Result<(Delivery, Box<Delivery>), StoreError> {
        loop {
            let due = match self.ready() {
                Ok(ready) => return Ok((ready.clone(), Box::new(ready))),
                Err(due) => due,
            };
            // Nothing is ready: wait for a book, a settlement, or a held
            // delivery's delay. A run holding enough events it has not
            // handed out reads no more. Dropped to stop, it loses nothing:
            // what it took is in the state, and `StreamMap::next` is
            // cancel-safe.
            let reading = !self.holds_enough();
            let delay = async {
                match due {
                    Some(when) => tokio::time::sleep_until(when.into()).await,
                    None => std::future::pending().await,
                }
            };
            let mut calls = self.calls.lock().await;
            let ended = tokio::select! {
                () = self.changed.notified() => None,
                () = delay => None,
                answer = calls.next(), if reading => match answer {
                    Some((_, Some(Ok(book)))) => {
                        self.received(book);
                        None
                    }
                    // Ended, dropped or refused: subscribe again from the
                    // cursors; a refusal surfaces from that subscription.
                    Some((at, Some(Err(_)) | None)) => Some(at),
                    None => None,
                },
            };
            if let Some(at) = ended {
                calls.remove(&at);
                drop(calls);
                self.join(at).await?;
            }
        }
    }

    async fn settle(&self, token: Delivery, settle: Settle) -> Result<(), StoreError> {
        let mut state = self.state();
        if let Settle::Held { after } = settle {
            // Offered again once it has waited, its stream kept in order so
            // nothing of the stream overtakes it. The wait is its own, never
            // the settlement's: a stop is not made to wait for it.
            let when = due(Instant::now(), after.unwrap_or(self.settings.held));
            state.queue.push_front((token.clone(), Some(when)));
        }
        state.out.remove(&token.key);
        drop(state);
        self.changed.notify_one();
        Ok(())
    }

    /// The subscriptions are left: dropping them cancels the writer's side.
    /// Every delivery taken has been settled; what was queued and not handed
    /// out is delivered again by the next run, from the subscriber's marks.
    // Equivalent mutant: `self` is dropped on return, which cancels the
    // subscriptions exactly as the explicit drop does; a body of `Ok(())`
    // is the same code.
    #[cfg_attr(test, mutants::skip)]
    async fn close(self) -> Result<(), StoreError> {
        drop(self.calls);
        Ok(())
    }
}

#[cfg(test)]
#[path = "transport.test.rs"]
mod tests;
