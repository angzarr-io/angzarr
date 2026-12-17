//! [`SubscribeTransport`]: the writer's events, read through
//! `EventStreamService.Subscribe`, as a push `Transport` for angzarr-bus.
//!
//! The subscriptions are served as a feed ([`Subscribed`]) and pumped
//! ([`Pumped`]), so the credit's instances, one delivery of a stream at a
//! time, and a held delivery's redelivery are the bus's own.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime};

use crate::remote::{cursor, unavailable};
use crate::RemoteStore;
use angzarr_bus::{
    Body, Codec, Delivery, Feed, MaybeSend, Opaque, Opening, OrderingKey, Page, PullTransport,
    Pumped, RetryPolicy, Settle, Sink, Start, Stop, Transport,
};
use angzarr_ports::{ListStreams, StoreError, Time};
use angzarr_proto::v1::{Cover, EventBook};
use tokio::sync::{Mutex as AsyncMutex, Notify};
use tonic::codegen::tokio_stream::{self, Stream, StreamExt, StreamMap};
use tonic::service::Interceptor;
use tonic::Status;

/// How a [`SubscribeTransport`] paces its reads: each a host's to set,
/// each at its documented default until set.
#[derive(Clone, Copy, Debug, PartialEq)]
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
    /// How a subscription the writer ended is subscribed again, by the
    /// bus's retry policy: the `n`th end in a row with no new event
    /// received since waits the policy's backoff's delay `n`, its jitter
    /// drawn from the host's time ([`Time::backoff`]), and an end with the writer's
    /// status at the policy's cap ends the run in that status, so the host
    /// is told why the writer keeps ending it. An end without a status
    /// never ends the run: it is subscribed again after the same delays,
    /// and a writer gone refuses that call, which ends the run. Default
    /// [`SubscribeSettings::DEFAULT_RESUBSCRIBE`].
    pub resubscribe: RetryPolicy,
}

impl SubscribeSettings {
    /// The hold by default: 64 events.
    pub const DEFAULT_HOLD: NonZeroUsize = match NonZeroUsize::new(64) {
        Some(hold) => hold,
        None => NonZeroUsize::MIN,
    };
    /// The wait of a delivery held without a delay, by default: 50 ms.
    pub const DEFAULT_HELD: Duration = Duration::from_millis(50);
    /// The resubscription by default: 100 ms doubling to 5 s, and the run
    /// ended at the eighth end in a row with nothing new (about eleven
    /// seconds of trying). A writer dropping a subscriber too slow sent it
    /// events first, so that is never a run's end.
    pub const DEFAULT_RESUBSCRIBE: RetryPolicy = RetryPolicy {
        cap: Some(7),
        backoff: angzarr_ports::Backoff {
            initial: Duration::from_millis(100),
            multiplier: 2.0,
            max: Duration::from_secs(5),
            jitter: 0.0,
        },
    };
}

impl Default for SubscribeSettings {
    fn default() -> SubscribeSettings {
        SubscribeSettings {
            hold: SubscribeSettings::DEFAULT_HOLD,
            held: SubscribeSettings::DEFAULT_HELD,
            resubscribe: SubscribeSettings::DEFAULT_RESUBSCRIBE,
        }
    }
}

/// Subscribes to the writer's events. A run subscribes to each aggregate of
/// its scope once, on every timeline (main and each edition, an edition
/// forked while the run goes on included; decision 14.142), each stream
/// from its mark in the opening ([`Opening::marks`], read by the bus from
/// the subscriber's tracker, wherever it keeps them), a stream not marked
/// from its start (an edition's stream from its fork: the pages below are
/// its parent's), or, opened [now](Start::Now), from the head it holds
/// when listed (`ListStreams`, its aggregate filter). The writer catches
/// each stream up from there, then sends what commits after, per stream in
/// order. When the writer drops a subscription (too slow) or the
/// connection ends, the run subscribes again from the next sequence of
/// each stream it has not received: what it missed is recovered from the
/// writer's store by the bus, never lost, and what it already handled is
/// de-duplicated by stream sequence. Ended again and again with nothing new
/// between, it backs off ([`SubscribeSettings::resubscribe`]), and at the
/// policy's cap the run ends in the writer's status. A stop takes nothing
/// new once the delivery in its handler settles.
pub struct SubscribeTransport<I = fn(tonic::Request<()>) -> Result<tonic::Request<()>, Status>> {
    pumped: Pumped<Subscribed<I>>,
}

impl<I: Interceptor + Clone + Send + Sync> SubscribeTransport<I> {
    /// A transport over `store` (where the bus reads, too, through the same
    /// interceptor), on the default [`SubscribeSettings`], waiting and
    /// drawing on `time`, the host's.
    pub fn new(store: &RemoteStore<I>, time: Arc<dyn Time>) -> SubscribeTransport<I> {
        SubscribeTransport::with(store, SubscribeSettings::default(), time)
    }

    /// A transport over `store` (where the bus reads, too, through the same
    /// interceptor), paced as `settings` say, waiting and drawing on
    /// `time`, the host's: a held delivery's delay and a resubscription's
    /// backoff are waited out on it, and the backoff's jitter is drawn
    /// from it.
    pub fn with(
        store: &RemoteStore<I>,
        settings: SubscribeSettings,
        time: Arc<dyn Time>,
    ) -> SubscribeTransport<I> {
        SubscribeTransport {
            pumped: Pumped::new(Subscribed {
                store: store.clone(),
                settings,
                time,
                codec: Arc::new(Opaque),
            }),
        }
    }

    /// Each event received decoded through `codec`, the application's,
    /// inside the transport: the bus is handed it in memory. Until told,
    /// every event is carried as its bytes ([`Opaque`]).
    pub fn decoding(self, codec: Arc<dyn Codec>) -> SubscribeTransport<I> {
        let subscribed = self.pumped.into_inner();
        SubscribeTransport {
            pumped: Pumped::new(Subscribed {
                codec,
                ..subscribed
            }),
        }
    }
}

impl<I: Interceptor + Clone + Send + Sync + 'static> Transport for SubscribeTransport<I> {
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
struct Subscribed<I> {
    store: RemoteStore<I>,
    settings: SubscribeSettings,
    time: Arc<dyn Time>,
    codec: Arc<dyn Codec>,
}

impl<I: Interceptor + Clone + Send + Sync> PullTransport for Subscribed<I> {
    type Token = Delivery;
    type Error = StoreError;
    type Feed<'t>
        = Books<'t, I>
    where
        Self: 't;

    async fn open<'t>(&'t self, opening: Opening<'_>) -> Result<Books<'t, I>, StoreError> {
        let mut state = State::default();
        for (cover, mark) in opening.marks {
            state
                .received
                .insert(OrderingKey::of(cover), (cover.clone(), *mark));
        }
        let aggregates = opening.scope.aggregates().to_vec();
        if opening.unmarked == Start::Now {
            for aggregate in &aggregates {
                self.received_to_heads(aggregate, &mut state).await?;
            }
        }
        let feed = Books {
            store: &self.store,
            aggregates,
            calls: AsyncMutex::new(StreamMap::new()),
            state: Mutex::new(state),
            changed: Notify::new(),
            settings: self.settings,
            time: &*self.time,
            codec: &*self.codec,
        };
        for at in 0..feed.aggregates.len() {
            feed.join(at).await?;
        }
        Ok(feed)
    }
}

impl<I: Interceptor + Clone + Send + Sync> Subscribed<I> {
    /// Each stream of `aggregate` the writer lists, every timeline's, that
    /// `state` holds no mark for, received up to the head the listing
    /// answered for it (`StreamHead`, decision 14.166).
    async fn received_to_heads(
        &self,
        aggregate: &str,
        state: &mut State,
    ) -> Result<(), StoreError> {
        for (stream, head) in self.store.list_streams(Some(aggregate)).await? {
            if let Entry::Vacant(unmarked) = state.received.entry(OrderingKey::of(&stream)) {
                unmarked.insert((stream, head));
            }
        }
        Ok(())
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
    /// time, on the host's clock, before which it is not offered (a held
    /// one's delay).
    queue: VecDeque<(Delivery, Option<SystemTime>)>,
    /// The streams with a delivery out, unsettled.
    out: BTreeSet<OrderingKey>,
    /// Each subscription's ends in a row (by index) with no new event
    /// received since.
    ended: BTreeMap<usize, u32>,
}

/// One run's deliveries.
struct Books<'s, I> {
    store: &'s RemoteStore<I>,
    /// The aggregates the run subscribes to, one subscription each (every
    /// timeline), keyed by index.
    aggregates: Vec<String>,
    /// The live subscriptions, by index into `aggregates`.
    calls: AsyncMutex<StreamMap<usize, Answers>>,
    state: Mutex<State>,
    /// A settlement freed a stream or returned a delivery.
    changed: Notify,
    settings: SubscribeSettings,
    /// The host's time: what a delay is waited out on and a backoff's
    /// jitter drawn from.
    time: &'s dyn Time,
    /// What each event received is decoded through.
    codec: &'s dyn Codec,
}

/// `after` past `now`, or, past the furthest time the clock holds (a
/// retry policy with no ceiling), as far as a time can be.
fn due(now: SystemTime, after: Duration) -> SystemTime {
    let mut wait = after;
    loop {
        if let Some(when) = now.checked_add(wait) {
            return when;
        }
        wait /= 2;
    }
}

/// A delivery of `page` of `stream`, decoded through `codec`.
fn delivery(stream: &Cover, page: angzarr_proto::v1::EventPage, codec: &dyn Codec) -> Delivery {
    Delivery {
        key: OrderingKey::of(stream),
        stream: stream.clone(),
        sequence: page.plain_sequence(),
        attempt: None,
        body: Body::Event(Box::new(Page::decoded(page, codec))),
    }
}

impl<I: Interceptor + Clone + Send + Sync> Books<'_, I> {
    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The resume points of `aggregate`'s streams, every timeline's: each
    /// stream's next sequence to receive.
    fn seen(&self, aggregate: &str) -> Vec<angzarr_proto_transport_distributed::v1::StreamCursor> {
        (self.state().received.values())
            .filter(|(cover, _)| cover.aggregate == aggregate)
            .map(|(cover, next)| cursor(cover, *next))
            .collect()
    }

    /// Subscribe to aggregate `at` from what is received so far.
    async fn join(&self, at: usize) -> Result<(), StoreError> {
        let aggregate = &self.aggregates[at];
        let seen = self.seen(aggregate);
        let books = self.store.subscribe(aggregate, seen).await?;
        let answers: Answers = Box::pin(books.map(Some).chain(tokio_stream::once(None)));
        self.calls.lock().await.insert(at, answers);
        Ok(())
    }

    /// The first queued delivery whose stream has none out and whose delay
    /// has passed, handed out; else, when one waits on its delay, the
    /// time the earliest becomes due.
    fn ready(&self) -> Result<Delivery, Option<SystemTime>> {
        let now = self.time.now();
        let mut guard = self.state();
        let state = &mut *guard;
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
                    due = Some(due.map_or(*when, |earliest: SystemTime| earliest.min(*when)));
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
    /// stream's cursor moved past them: whether any was new.
    fn received(&self, book: EventBook) -> bool {
        let Some(stream) = book.cover else {
            return false;
        };
        let key = OrderingKey::of(&stream);
        let mut state = self.state();
        let mut next = state.received.get(&key).map_or(0, |(_, next)| *next);
        let mut new = false;
        for page in book.pages {
            let sequence = page.plain_sequence();
            if sequence < next {
                continue;
            }
            next = sequence + 1;
            new = true;
            state
                .queue
                .push_back((delivery(&stream, page, self.codec), None));
        }
        state.received.insert(key, (stream, next));
        new
    }

    /// A `book` received on subscription `at`: queued, and, if it held a
    /// new event, the subscription's ends in a row forgotten.
    fn took(&self, at: usize, book: EventBook) {
        if self.received(book) {
            self.state().ended.remove(&at);
        }
    }

    /// Subscribe to aggregate `at` again after the writer ended it
    /// (`status`: why, if it said), once the settings' resubscription
    /// delay for its ends in a row has passed; at the policy's cap, an end
    /// with a status ends the run in it.
    async fn rejoin(&self, at: usize, status: Option<Status>) -> Result<(), StoreError> {
        let policy = self.settings.resubscribe;
        let ends = {
            let mut state = self.state();
            let ends = state.ended.entry(at).or_default();
            let before = *ends;
            *ends = before.saturating_add(1);
            before
        };
        if let Some(status) = status.filter(|_| policy.last(ends)) {
            return Err(unavailable(&status));
        }
        self.time.backoff(&policy.backoff, ends).await;
        self.join(at).await
    }
}

impl<I: Interceptor + Clone + Send + Sync> Feed for Books<'_, I> {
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
                    Some(when) => {
                        let left = when.duration_since(self.time.now()).unwrap_or_default();
                        self.time.sleep(left).await;
                    }
                    None => std::future::pending().await,
                }
            };
            let mut calls = self.calls.lock().await;
            let ended = tokio::select! {
                () = self.changed.notified() => None,
                () = delay => None,
                answer = calls.next(), if reading => match answer {
                    Some((at, Some(Ok(book)))) => {
                        self.took(at, book);
                        None
                    }
                    // Ended or dropped: subscribe again from the cursors,
                    // backing off while nothing new comes between; a
                    // refusal surfaces from that subscription.
                    Some((at, Some(Err(status)))) => Some((at, Some(status))),
                    Some((at, None)) => Some((at, None)),
                    None => None,
                },
            };
            if let Some((at, status)) = ended {
                calls.remove(&at);
                drop(calls);
                self.rejoin(at, status).await?;
            }
        }
    }

    async fn settle(&self, token: Delivery, settle: Settle) -> Result<(), StoreError> {
        let mut state = self.state();
        if let Settle::Held { after } = settle {
            // Offered again once it has waited, its stream kept in order so
            // nothing of the stream overtakes it. The wait is its own, never
            // the settlement's: a stop is not made to wait for it.
            let when = due(self.time.now(), after.unwrap_or(self.settings.held));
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
