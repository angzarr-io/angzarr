//! [`RemoteProjectorTransport`]: a remote projector's deliveries, as a push
//! `Transport` for angzarr-bus.
//!
//! The writer's push is served as a feed ([`Followed`]) and pumped
//! ([`Pumped`]), so the credit's instances, one delivery of a stream at a
//! time, and a held delivery's redelivery are the bus's own.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use crate::remote::Call;
use crate::RemoteStore;
use angzarr_bus::{
    Body, Delivery, Feed, MaybeSend, Opening, OrderingKey, PullTransport, Pumped, Settle, Sink,
    Start, Stop, Transport,
};
use angzarr_ports::{EventRead, StoreError, StreamRef};
use angzarr_proto::v1::{Cover, EventBook};
use tokio::sync::{Mutex as AsyncMutex, Notify};

/// The credit a run opens its call with: how many books the writer may hold
/// unsent for it, and how many pushed books it holds unhandled before it
/// stops reading the call (follow-credit.md §3).
const CREDIT: u32 = 64;

/// How long a delivery held without a delay waits before it is offered again.
const HELD: Duration = Duration::from_millis(50);

/// Follows the writer's remote projector. A run joins the push (`Follow`),
/// then announces, stream by stream and one sequence at a time, what the
/// subscriber has not yet handled: from its mark in the opening
/// ([`Opening::marks`], read by the bus from the subscriber's tracker,
/// wherever it keeps them; for a stream not listed, 0, or the head it joins
/// at when opened [now](Start::Now)) to the head the writer
/// lists, each a `Body::Reference` the bus fills through
/// `RemoteStore`. A stop therefore takes nothing new once the delivery in
/// its handler settles, however far behind the subscriber was. Pushed
/// events follow in commit order per stream, and when the writer drops it
/// (too slow) or the connection ends, the run rejoins and announces
/// what is still owed: what it missed is recovered from the writer's store
/// by the bus, never lost, and what it already handled is de-duplicated by
/// stream sequence.
pub struct RemoteProjectorTransport {
    pumped: Pumped<Followed>,
}

impl RemoteProjectorTransport {
    /// A transport over `store` (where the bus reads, too).
    pub fn new(store: &RemoteStore) -> RemoteProjectorTransport {
        RemoteProjectorTransport {
            pumped: Pumped::new(Followed {
                store: store.clone(),
            }),
        }
    }
}

impl Transport for RemoteProjectorTransport {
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

/// The push as a pull transport: opens a [`Pushes`] feed per run.
struct Followed {
    store: RemoteStore,
}

impl PullTransport for Followed {
    type Token = Delivery;
    type Error = StoreError;
    type Feed<'t>
        = Pushes<'t>
    where
        Self: 't;

    async fn open<'t>(&'t self, opening: Opening<'_>) -> Result<Pushes<'t>, StoreError> {
        let marks = (opening.marks.iter())
            .map(|(cover, mark)| (OrderingKey::of(cover), *mark))
            .collect();
        let feed = Pushes {
            store: &self.store,
            marks,
            unmarked: opening.unmarked,
            name: opening.name.to_string(),
            domains: opening.scope.domains().to_vec(),
            books: AsyncMutex::new(None),
            state: Mutex::default(),
            changed: Notify::new(),
        };
        feed.join().await?;
        Ok(feed)
    }
}

/// A stream's announcement: the sequences from `cursor` to `last` are owed,
/// one at a time.
struct Lane {
    cover: Cover,
    cursor: u64,
    last: u64,
}

impl Lane {
    fn owes(&self) -> bool {
        self.cursor <= self.last
    }
}

/// What is owed and what is out.
#[derive(Default)]
struct State {
    /// The streams being announced, by ordering key.
    lanes: BTreeMap<OrderingKey, Lane>,
    /// Deliveries not yet handed out, in arrival order, each with the
    /// instant before which it is not offered (a held one's delay).
    queue: VecDeque<(Delivery, Option<Instant>)>,
    /// The streams with a delivery out, unsettled.
    out: BTreeSet<OrderingKey>,
}

/// One run's deliveries.
struct Pushes<'s> {
    store: &'s RemoteStore,
    /// The subscriber's mark on each stream it holds one on, as opened.
    marks: BTreeMap<OrderingKey, u64>,
    /// Where a stream with no mark starts.
    unmarked: Start,
    name: String,
    domains: Vec<String>,
    /// The joined push; `None` before the first join and after it ended.
    books: AsyncMutex<Option<Call>>,
    state: Mutex<State>,
    /// A settlement freed a stream or returned a delivery.
    changed: Notify,
}

/// A delivery of `stream` at `sequence`.
fn delivery(stream: &Cover, sequence: u64, body: Body) -> Delivery {
    Delivery {
        key: OrderingKey::of(stream),
        stream: stream.clone(),
        sequence,
        attempt: None,
        body,
    }
}

/// Whether `queued` is a pushed event of a stream still being announced up
/// to a head below it: it is offered once the announcement reaches the head.
fn waits_for_lane(lanes: &BTreeMap<OrderingKey, Lane>, queued: &Delivery) -> bool {
    matches!(queued.body, Body::Event(_))
        && lanes
            .get(&queued.key)
            .is_some_and(|lane| lane.owes() && queued.sequence > lane.last)
}

impl Pushes<'_> {
    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Join the push, then list the streams of the scope and owe each the
    /// sequences from the subscriber's mark to its head, announced one
    /// at a time (see [`Lane`]). Joined before the heads are listed: nothing
    /// committed between the two is missed.
    async fn join(&self) -> Result<(), StoreError> {
        let call = self.store.follow(&self.name, &self.domains, CREDIT).await?;
        *self.books.lock().await = Some(call);
        let mut owed = Vec::new();
        for domain in &self.domains {
            for stream in self.store.list_streams(Some(domain)).await? {
                let sref = StreamRef::try_from(&stream)?;
                let head = self.store.head(sref).await?;
                let Some(last) = head.next_sequence.checked_sub(1) else {
                    continue;
                };
                let marked = self.marks.get(&OrderingKey::of(&stream)).copied();
                let from = marked.unwrap_or(match self.unmarked {
                    Start::Beginning => 0,
                    Start::Now => head.next_sequence,
                });
                owed.push((stream, from, last));
            }
        }
        let mut state = self.state();
        for (cover, position, last) in owed {
            let key = OrderingKey::of(&cover);
            // A rejoin keeps what was already announced.
            let cursor = state
                .lanes
                .get(&key)
                .map_or(position, |lane| lane.cursor.max(position));
            state.lanes.insert(
                key,
                Lane {
                    cover,
                    cursor,
                    last,
                },
            );
        }
        Ok(())
    }

    /// The first queued delivery whose stream has none out and whose delay
    /// has passed, else the next sequence a stream owes, handed out; else,
    /// when one waits on its delay, the instant the earliest becomes due.
    /// A pushed event waits while its stream is still being announced.
    fn ready(&self) -> Result<Delivery, Option<Instant>> {
        let mut guard = self.state();
        let state = &mut *guard;
        let now = Instant::now();
        let mut due = None;
        let mut found = None;
        let mut backing_off = BTreeSet::new();
        for (at, (queued, not_before)) in state.queue.iter().enumerate() {
            if state.out.contains(&queued.key)
                || backing_off.contains(&queued.key)
                || waits_for_lane(&state.lanes, queued)
            {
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
        if let Some(at) = found {
            let (next, _) = state.queue.remove(at).ok_or(None)?;
            state.out.insert(next.key.clone());
            return Ok(next);
        }
        let key = state
            .lanes
            .iter()
            .find(|(key, lane)| {
                lane.owes()
                    && !state.out.contains(*key)
                    && state
                        .queue
                        .iter()
                        .all(|(held, _)| held.key != **key || waits_for_lane(&state.lanes, held))
            })
            .map(|(key, _)| key.clone());
        let Some(lane) = key.and_then(|key| state.lanes.get_mut(&key)) else {
            return Err(due);
        };
        let next = delivery(&lane.cover, lane.cursor, Body::Reference);
        lane.cursor += 1;
        state.out.insert(next.key.clone());
        Ok(next)
    }

    /// Whether `CREDIT` pushed events wait to be handed out: the run reads
    /// the call no further until a settlement frees a place. Counted in
    /// events, which a book has at least one of, so a run never holds more
    /// than its credit in books.
    fn holds_credit(&self) -> bool {
        self.state().queue.len() >= CREDIT as usize
    }

    /// Queue the events of a pushed `book`.
    fn pushed(&self, book: EventBook) {
        let Some(stream) = book.cover else { return };
        let mut state = self.state();
        let covered = state
            .lanes
            .get(&OrderingKey::of(&stream))
            .map(|lane| lane.last);
        for page in book.pages {
            let sequence = page.sequence;
            // What the stream's announcement reaches is announced.
            if covered.is_some_and(|last| sequence <= last) {
                continue;
            }
            let body = Body::Event(Box::new(page));
            state
                .queue
                .push_back((delivery(&stream, sequence, body), None));
        }
    }
}

impl Feed for Pushes<'_> {
    type Token = Delivery;
    type Error = StoreError;

    async fn next(&self) -> Result<(Delivery, Box<Delivery>), StoreError> {
        loop {
            let due = match self.ready() {
                Ok(ready) => return Ok((ready.clone(), Box::new(ready))),
                Err(due) => due,
            };
            let mut joined = self.books.lock().await;
            let Some(call) = joined.as_mut() else {
                drop(joined);
                self.join().await?;
                continue;
            };
            // Nothing is ready: wait for a push, a settlement, or a held
            // delivery's delay. A run holding its credit's worth of pushed
            // events it has not handed out reads no more: the call's flow
            // control closes and the writer's bound takes over (a drop, and a
            // rejoin that recovers what was missed). Dropped to stop, it
            // loses nothing: what it took is in the state, and
            // `call.books.message` is cancel-safe.
            let reading = !self.holds_credit();
            let delay = async {
                match due {
                    Some(when) => tokio::time::sleep_until(when.into()).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                () = self.changed.notified() => {}
                () = delay => {}
                message = call.books.message(), if reading => match message {
                    Ok(Some(book)) => self.pushed(book),
                    // Ended or dropped: rejoin, and hear the heads again.
                    Ok(None) => *joined = None,
                    // A refusal (revoked, no right to follow) surfaces from the
                    // rejoin, which the writer refuses in its turn.
                    Err(_) => *joined = None,
                },
            }
        }
    }

    async fn settle(&self, token: Delivery, settle: Settle) -> Result<(), StoreError> {
        let mut state = self.state();
        if let Settle::Held { after } = settle {
            // Offered again once it has waited, its stream kept in order so
            // nothing of the stream overtakes it. The wait is its own, never
            // the settlement's: a stop is not made to wait for it.
            let when = Instant::now() + after.unwrap_or(HELD);
            state.queue.push_front((token.clone(), Some(when)));
        }
        state.out.remove(&token.key);
        drop(state);
        self.changed.notify_one();
        Ok(())
    }

    /// The push is left: dropping the stream cancels the writer's side. Every
    /// delivery taken has been settled; what was queued and not handed out is
    /// announced again by the next run's heads.
    // Equivalent mutant: `self` is dropped on return, which cancels the push
    // exactly as the explicit drop does; a body of `Ok(())` is the same code.
    #[cfg_attr(test, mutants::skip)]
    async fn close(self) -> Result<(), StoreError> {
        drop(self.books);
        Ok(())
    }
}

#[cfg(test)]
#[path = "transport.test.rs"]
mod tests;
