//! The store transport's feed, driven directly: which streams it keeps and
//! delivers its tombstone, what it owes while its credit is full, and how a held
//! delivery is released, by its delay or by the poll.

use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use angzarr_ports::memory::MemoryStore;
#[cfg(feature = "purge")]
use angzarr_ports::Purge;
use angzarr_ports::{EventStore, Mark, PositionKey, PositionStore, StreamRef, Write};
use angzarr_proto::v1::{
    event_page, meta_event, EditionCreated, EventPage, MetaEvent, Sequence, Uuid,
};
use angzarr_proto::Any;

use super::*;
use crate::{Credit, Following};

const NAME: &str = "feed";
const AGGREGATE: &str = "stored";

/// A timer: a delay of a millisecond or less passes after one yield, a
/// longer one never does.
struct Clock;

impl Time for Clock {
    fn sleep(&self, after: Duration) -> BoxFuture<'_, ()> {
        match after <= Duration::from_millis(1) {
            true => Box::pin(tokio::task::yield_now()),
            false => Box::pin(std::future::pending()),
        }
    }

    fn now(&self) -> angzarr_ports::time::UnixTime {
        angzarr_ports::time::UnixTime::EPOCH
    }

    fn draw(&self) -> f64 {
        0.5
    }
}

/// A timer on which nothing ever passes.
struct Frozen;

impl Time for Frozen {
    fn sleep(&self, _: Duration) -> BoxFuture<'_, ()> {
        Box::pin(std::future::pending())
    }

    fn now(&self) -> angzarr_ports::time::UnixTime {
        angzarr_ports::time::UnixTime::EPOCH
    }

    fn draw(&self) -> f64 {
        0.5
    }
}

fn stream(n: u8) -> Cover {
    Cover {
        aggregate: AGGREGATE.to_string(),
        root: Some(Uuid::from_bytes([n; 16])),
        edition: None,
    }
}

fn page(sequence: u64) -> EventPage {
    EventPage {
        sequence: Some(Sequence::at(sequence)),
        body: Some(event_page::Body::Event(Any {
            type_url: "type.googleapis.com/angzarr.bus.test.Happened".to_string(),
            value: Default::default(),
        })),
        ..EventPage::default()
    }
}

async fn append(store: &MemoryStore, stream: &Cover, count: u64) {
    let sref = StreamRef::try_from(stream).unwrap();
    let head = store.head(sref).await.unwrap().next_sequence;
    let pages: Vec<EventPage> = (head..head + count).map(page).collect();
    store
        .write(Write::append(sref.aggregate, sref, head, &pages))
        .await
        .unwrap();
}

/// Fork edition stream `stream` at its head (main's, while it is unforked).
async fn fork(store: &MemoryStore, stream: &Cover) {
    let sref = StreamRef::try_from(stream).unwrap();
    let head = store.head(sref).await.unwrap().next_sequence;
    let created = EventPage {
        sequence: Some(Sequence::at(head)),
        body: Some(event_page::Body::MetaEvent(MetaEvent {
            kind: Some(meta_event::Kind::Created(EditionCreated { parent: None })),
        })),
        ..EventPage::default()
    };
    store
        .write(Write::append(sref.aggregate, sref, head, &[created]))
        .await
        .unwrap();
}

#[cfg(feature = "purge")]
async fn purge(store: &MemoryStore, stream: &Cover) {
    let sref = StreamRef::try_from(stream).unwrap();
    let head = store.head(sref).await.unwrap().next_sequence;
    store.purge(sref, head).await.unwrap();
}

async fn record(store: &MemoryStore, stream: &Cover, mark: u64) {
    let sref = StreamRef::try_from(stream).unwrap();
    let at = PositionKey {
        handler: NAME,
        stream: sref,
    };
    let marks = [Mark {
        stream: sref,
        expected: store.position(at).await.unwrap().next,
        next: mark,
        waiting: None,
    }];
    store.write(Write::marks(NAME, &marks)).await.unwrap();
}

fn scope() -> Scope {
    Scope::aggregate(AGGREGATE)
}

fn credit(instances: usize) -> Credit {
    Credit::new(NonZeroUsize::new(instances).unwrap())
}

async fn open<'t, S, W>(
    transport: &'t StoreTransport<'t, S, W>,
    scope: &Scope,
    instances: usize,
) -> StoreFeed<'t, S, W>
where
    S: angzarr_ports::ReadStore + angzarr_ports::Processed + angzarr_ports::Watch,
    W: Time + ?Sized,
{
    open_at(transport, scope, instances, &[]).await
}

/// A feed opened with `marks`, the subscription's tracker's.
async fn open_at<'t, S, W>(
    transport: &'t StoreTransport<'t, S, W>,
    scope: &Scope,
    instances: usize,
    marks: &[(Cover, u64)],
) -> StoreFeed<'t, S, W>
where
    S: angzarr_ports::ReadStore + angzarr_ports::Processed + angzarr_ports::Watch,
    W: Time + ?Sized,
{
    let opening = Opening {
        name: NAME,
        scope,
        credit: credit(instances),
        marks,
        unmarked: Start::Beginning,
    };
    transport.open(opening).await.unwrap()
}

/// What a feed hands: the handle a delivery is settled by, and the delivery.
type Handed<F> = Result<(<F as Feed>::Token, Box<Delivery>), <F as Feed>::Error>;

/// What the feed answers when polled once, if it answers at once.
fn now<F: Feed>(feed: &F) -> Option<Handed<F>> {
    let mut next = pin!(feed.next());
    match next.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(answer) => Some(answer),
        Poll::Pending => None,
    }
}

/// The feed's next delivery, within a deadline.
async fn delivery<F: Feed>(feed: &F) -> (F::Token, Delivery)
where
    F::Error: std::fmt::Debug,
{
    let next = tokio::time::timeout(Duration::from_secs(300), feed.next());
    let (token, delivery) = next
        .await
        .expect("a delivery comes")
        .expect("it does not fail");
    (token, *delivery)
}

/// Whether the feed delivers nothing while it is asked, and the runtime
/// yields, `yields` times: it waits, as a broker's consumer does, and says
/// nothing. The ask is dropped after, as a stop drops it.
async fn stays_quiet<F: Feed>(feed: &F, yields: usize) -> bool {
    let mut next = pin!(feed.next());
    for _ in 0..yields {
        if next
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_ready()
        {
            return false;
        }
        tokio::task::yield_now().await;
    }
    true
}

#[cfg(feature = "purge")]
#[tokio::test]
async fn a_stream_delivered_and_then_purged_is_delivered_its_tombstone() {
    let store = MemoryStore::default();
    append(&store, &stream(1), 1).await;
    let transport = StoreTransport::new(
        &store,
        &Clock,
        Duration::from_millis(1),
        Following::FullScan,
    );
    let feed = open(&transport, &scope(), 1).await;
    let (token, first) = delivery(&feed).await;
    assert_eq!(first.sequence, 0);
    assert!(matches!(first.body, Body::Reference));
    feed.settle(token, Settle::Handled).await.unwrap();
    purge(&store, &stream(1)).await;
    let (_, next) = delivery(&feed).await;
    assert_eq!(
        (next.stream, next.sequence),
        (stream(1), 1),
        "the tombstone, at the next sequence"
    );
    assert!(matches!(next.body, Body::Reference));
}

/// Why: a purged stream's tombstone stands at the sequence after the last
/// event its subscriber handled, so a feed opened at the tracker's mark must
/// deliver the tombstone first, then what was written after it; opened
/// anywhere else it repeats the purged history or skips the tombstone. The
/// mark is the opening's alone: the store holds no position for it.
#[cfg(feature = "purge")]
#[tokio::test]
async fn a_purged_stream_opened_at_its_mark_is_delivered_its_tombstone_next() {
    let store = MemoryStore::default();
    append(&store, &stream(1), 2).await;
    purge(&store, &stream(1)).await;
    append(&store, &stream(1), 1).await;
    let transport = StoreTransport::new(
        &store,
        &Clock,
        Duration::from_millis(1),
        Following::FullScan,
    );
    let feed = open_at(&transport, &scope(), 1, &[(stream(1), 2)]).await;
    for expected in [2, 3] {
        let (token, next) = delivery(&feed).await;
        assert_eq!(next.sequence, expected, "the tombstone, then what follows");
        feed.settle(token, Settle::Handled).await.unwrap();
    }
    assert!(stays_quiet(&feed, 3).await);
}

/// A feed of two instances' worth of streams with its one slot taken, and
/// another stream owing: it waits (it owes what its credit does not allow).
#[tokio::test]
async fn a_stream_owing_new_events_while_the_credit_is_full_keeps_the_feed_waiting() {
    let store = MemoryStore::default();
    append(&store, &stream(1), 1).await;
    append(&store, &stream(2), 1).await;
    let transport = StoreTransport::new(
        &store,
        &Frozen,
        Duration::from_secs(3600),
        Following::FullScan,
    );
    let feed = open(&transport, &scope(), 1).await;
    let _out = delivery(&feed).await;
    assert!(
        now(&feed).is_none(),
        "owed, but its credit is full: it waits"
    );
}

#[tokio::test]
async fn a_stream_owing_a_redelivery_while_the_credit_is_full_keeps_the_feed_waiting() {
    let store = MemoryStore::default();
    for n in 1..=3 {
        append(&store, &stream(n), 1).await;
    }
    let transport = StoreTransport::new(
        &store,
        &Frozen,
        Duration::from_secs(3600),
        Following::FullScan,
    );
    let feed = open(&transport, &scope(), 2).await;
    let (first, a) = delivery(&feed).await;
    let (second, _) = delivery(&feed).await;
    let held = Settle::Held {
        after: Some(Duration::ZERO),
    };
    feed.settle(first, held).await.unwrap();
    let (_, again) = delivery(&feed).await;
    assert_eq!(again.stream, a.stream, "delivered again, at once");
    let _ = second;
    assert!(now(&feed).is_none(), "owed more, its credit full");
}

#[tokio::test]
async fn a_delivery_held_with_no_delay_is_delivered_again_at_the_next_poll() {
    let store = MemoryStore::default();
    append(&store, &stream(1), 2).await;
    let transport = StoreTransport::new(
        &store,
        &Clock,
        Duration::from_millis(1),
        Following::FullScan,
    );
    let feed = open(&transport, &scope(), 1).await;
    let (token, first) = delivery(&feed).await;
    feed.settle(token, Settle::Held { after: None })
        .await
        .unwrap();
    let (_, again) = delivery(&feed).await;
    assert_eq!(
        (again.stream, again.sequence),
        (first.stream, first.sequence)
    );
}

#[tokio::test]
async fn a_delivery_held_for_a_delay_is_not_released_by_the_poll() {
    let store = MemoryStore::default();
    append(&store, &stream(1), 2).await;
    let transport = StoreTransport::new(
        &store,
        &Clock,
        Duration::from_millis(1),
        Following::FullScan,
    );
    let feed = open(&transport, &scope(), 1).await;
    let (token, _) = delivery(&feed).await;
    let held = Settle::Held {
        after: Some(Duration::from_secs(3600)),
    };
    feed.settle(token, held).await.unwrap();
    assert!(
        stays_quiet(&feed, 10).await,
        "polls pass, its delay does not"
    );
}

#[tokio::test]
async fn a_delivery_held_for_a_short_delay_is_delivered_again_when_it_passes() {
    let store = MemoryStore::default();
    append(&store, &stream(1), 1).await;
    let transport = StoreTransport::new(
        &store,
        &Clock,
        Duration::from_secs(3600),
        Following::FullScan,
    );
    let feed = open(&transport, &scope(), 1).await;
    let (token, first) = delivery(&feed).await;
    let held = Settle::Held {
        after: Some(Duration::from_millis(1)),
    };
    feed.settle(token, held).await.unwrap();
    let (_, again) = delivery(&feed).await;
    assert_eq!(again.sequence, first.sequence);
}

#[tokio::test]
async fn a_delivery_held_for_no_time_is_delivered_again_at_once() {
    let store = MemoryStore::default();
    append(&store, &stream(1), 1).await;
    let transport = StoreTransport::new(
        &store,
        &Frozen,
        Duration::from_secs(3600),
        Following::FullScan,
    );
    let feed = open(&transport, &scope(), 1).await;
    let (token, first) = delivery(&feed).await;
    let held = Settle::Held {
        after: Some(Duration::ZERO),
    };
    feed.settle(token, held).await.unwrap();
    match now(&feed).expect("it answers at once") {
        Ok((_, again)) => assert_eq!(again.sequence, first.sequence),
        Err(_) => panic!("delivered again at once, on a timer that never fires"),
    }
}

#[tokio::test]
async fn a_poll_without_a_push_notices_what_was_committed_by_the_change_token() {
    let store = MemoryStore::default();
    append(&store, &stream(1), 1).await;
    let transport = StoreTransport::new(
        &store,
        &Clock,
        Duration::from_millis(1),
        Following::FullScan,
    );
    let feed = open(&transport, &scope(), 1).await;
    let (token, _) = delivery(&feed).await;
    feed.settle(token, Settle::Handled).await.unwrap();
    assert!(stays_quiet(&feed, 2).await);
    append(&store, &stream(1), 1).await;
    let (_, next) = delivery(&feed).await;
    assert_eq!(next.sequence, 1, "the commit is noticed by the poll");
}

#[tokio::test]
async fn a_settlement_of_a_delivery_not_out_changes_nothing() {
    let store = MemoryStore::default();
    append(&store, &stream(1), 1).await;
    let transport = StoreTransport::new(
        &store,
        &Clock,
        Duration::from_millis(1),
        Following::FullScan,
    );
    let feed = open(&transport, &scope(), 1).await;
    let (token, first) = delivery(&feed).await;
    feed.settle(token.clone(), Settle::Handled).await.unwrap();
    feed.settle(token, Settle::Held { after: None })
        .await
        .unwrap();
    assert!(
        stays_quiet(&feed, 3).await,
        "{} is settled once; a second settlement is nothing",
        first.sequence
    );
}

/// Why: a projector that keeps its own durable marks (its own database,
/// view and marks in one transaction) was re-offered every old sequence,
/// because the feed started at the store's position records or at 0, never
/// at the tracker's. The feed starts each stream at the mark it is opened
/// with: not at 0, and not at what the store records under the name.
#[tokio::test]
async fn a_feed_starts_each_stream_at_the_mark_it_is_opened_with_not_at_the_stores() {
    let store = MemoryStore::default();
    append(&store, &stream(1), 4).await;
    append(&store, &stream(2), 2).await;
    record(&store, &stream(1), 1).await;
    let transport = StoreTransport::new(
        &store,
        &Clock,
        Duration::from_millis(1),
        Following::FullScan,
    );
    let feed = open_at(&transport, &scope(), 2, &[(stream(1), 3)]).await;
    let (_, first) = delivery(&feed).await;
    let (_, second) = delivery(&feed).await;
    let mut starts = [
        (first.stream.root.clone(), first.sequence),
        (second.stream.root.clone(), second.sequence),
    ];
    starts.sort_by_key(|(root, _)| root.as_ref().map(|root| root.value.to_vec()));
    assert_eq!(
        starts,
        [(stream(1).root, 3), (stream(2).root, 0)],
        "the first stream at its tracker's mark, the unmarked one at its start"
    );
}

/// Why: the store's position records are one tracker's, not the
/// transport's. A feed opened with no marks (an ephemeral subscription, or
/// a durable one that has handled nothing) starts at the beginning, even
/// when the store holds a position under the subscription's name.
#[tokio::test]
async fn a_feed_opened_with_no_marks_starts_at_the_beginning_whatever_is_stored() {
    let store = MemoryStore::default();
    append(&store, &stream(1), 3).await;
    record(&store, &stream(1), 2).await;
    let transport = StoreTransport::new(
        &store,
        &Clock,
        Duration::from_millis(1),
        Following::FullScan,
    );
    let fresh = open(&transport, &scope(), 1).await;
    let (_, from_start) = delivery(&fresh).await;
    assert_eq!(from_start.sequence, 0, "at the beginning");
}

/// Why: an edition is a stream of its own, its sequences apart from
/// main's. Two covers that differ only in edition each start at their own
/// mark; a feed that keys marks by aggregate and root alone starts one of them
/// at the other's.
#[tokio::test]
async fn two_editions_of_one_root_start_each_at_its_own_mark() {
    let store = MemoryStore::default();
    let main = stream(1);
    let edition = Cover {
        edition: Some("what-if".to_string()),
        ..stream(1)
    };
    append(&store, &main, 4).await;
    fork(&store, &edition).await;
    append(&store, &edition, 2).await;
    let transport = StoreTransport::new(
        &store,
        &Clock,
        Duration::from_millis(1),
        Following::FullScan,
    );
    let marks = [(main.clone(), 3), (edition.clone(), 5)];
    let feed = open_at(&transport, &scope(), 2, &marks).await;
    let (_, first) = delivery(&feed).await;
    let (_, second) = delivery(&feed).await;
    let mut starts = [
        (first.stream.edition.clone(), first.sequence),
        (second.stream.edition.clone(), second.sequence),
    ];
    starts.sort();
    assert_eq!(
        starts,
        [(None, 3), (edition.edition.clone(), 5)],
        "each edition at its own mark"
    );
}

// ---------------------------------------------------------------- the cost of a commit

/// The store operations a feed makes, counted.
#[derive(Clone, Default)]
struct Ops {
    covers: Arc<AtomicUsize>,
    heads: Arc<AtomicUsize>,
    tokens: Arc<AtomicUsize>,
}

impl Ops {
    fn take(&self) -> (usize, usize, usize) {
        let swap = |counter: &AtomicUsize| counter.swap(0, Ordering::SeqCst);
        (swap(&self.covers), swap(&self.heads), swap(&self.tokens))
    }
}

/// A store whose listings, head reads and change tokens are counted.
struct Counting {
    inner: MemoryStore,
    ops: Ops,
}

struct CountedUnit<U> {
    inner: U,
    ops: Ops,
}

impl angzarr_ports::ReadStore for Counting {
    type Reads<'s> = CountedUnit<<MemoryStore as angzarr_ports::ReadStore>::Reads<'s>>;

    async fn begin_read(&self) -> Result<Self::Reads<'_>, angzarr_ports::StoreError> {
        Ok(CountedUnit {
            inner: self.inner.begin_read().await?,
            ops: self.ops.clone(),
        })
    }
}

impl<U: angzarr_ports::ReadUnit> angzarr_ports::ReadUnit for CountedUnit<U> {
    async fn covers(&mut self, aggregate: &str) -> Result<Vec<Cover>, angzarr_ports::StoreError> {
        self.ops.covers.fetch_add(1, Ordering::SeqCst);
        self.inner.covers(aggregate).await
    }

    async fn read(
        &mut self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<angzarr_ports::Slice, angzarr_ports::StoreError> {
        self.inner.read(stream, from, to).await
    }

    async fn head(
        &mut self,
        stream: StreamRef<'_>,
    ) -> Result<angzarr_ports::Head, angzarr_ports::StoreError> {
        self.ops.heads.fetch_add(1, Ordering::SeqCst);
        self.inner.head(stream).await
    }

    async fn read_snapshot(
        &mut self,
        stream: StreamRef<'_>,
    ) -> Result<Option<angzarr_proto::v1::Snapshot>, angzarr_ports::StoreError> {
        self.inner.read_snapshot(stream).await
    }
}

impl angzarr_ports::Processed for Counting {
    async fn processed(
        &self,
        handler: &str,
    ) -> Result<Vec<(Cover, u64)>, angzarr_ports::StoreError> {
        self.inner.processed(handler).await
    }
}

impl angzarr_ports::Watch for Counting {
    async fn change_token(&self) -> Result<angzarr_ports::ChangeToken, angzarr_ports::StoreError> {
        self.ops.tokens.fetch_add(1, Ordering::SeqCst);
        self.inner.change_token().await
    }
}

/// `n` streams of one event each, all delivered and settled; then one more
/// event on one of them. What the commit cost the feed in store operations
/// (listings, head reads, change tokens).
async fn commit_cost(n: usize, incremental: bool) -> (usize, usize, usize, usize) {
    let counting = Counting {
        inner: MemoryStore::default(),
        ops: Ops::default(),
    };
    for stream in 0..n {
        let cover = Cover {
            aggregate: AGGREGATE.to_string(),
            root: Some(Uuid::from_bytes((stream as u128 + 1).to_be_bytes())),
            edition: None,
        };
        append(&counting.inner, &cover, 1).await;
    }
    let following = match incremental {
        true => Following::Changes(&counting.inner),
        false => Following::FullScan,
    };
    let transport = StoreTransport::new(&counting, &Frozen, Duration::from_secs(3600), following)
        .pushed_by(&counting.inner);
    let feed = open(&transport, &scope(), 4).await;
    for _ in 0..n {
        let (token, _) = delivery(&feed).await;
        feed.settle(token, Settle::Handled).await.unwrap();
    }
    let touched = Cover {
        aggregate: AGGREGATE.to_string(),
        root: Some(Uuid::from_bytes((n as u128 / 2 + 1).to_be_bytes())),
        edition: None,
    };
    counting.ops.take();
    let visits = feed.lock().visits;
    let commit = async {
        for _ in 0..5 {
            tokio::task::yield_now().await;
        }
        append(&counting.inner, &touched, 1).await;
    };
    let (_, (_, next)) = tokio::join!(commit, delivery(&feed));
    assert_eq!((next.stream, next.sequence), (touched, 1));
    let (covers, heads, tokens) = counting.ops.take();
    let used = feed.lock().visits - visits;
    assert!(used >= 1, "the touched lane was looked at");
    (covers, heads, tokens, used)
}

#[tokio::test]
async fn a_commit_costs_the_feed_nothing_for_the_streams_it_did_not_touch() {
    for n in [100, 2000] {
        let (covers, heads, tokens, visits) = commit_cost(n, true).await;
        assert!(
            covers == 0 && heads == 0 && tokens <= 2 && visits <= 6,
            "{n} streams, one touched: {covers} listings, {heads} head reads (the feed carries the head), {tokens} tokens, {visits} lane visits"
        );
    }
}

#[tokio::test]
async fn without_a_change_feed_a_commit_lists_and_reads_every_stream() {
    let (covers, heads, _, _) = commit_cost(100, false).await;
    assert_eq!((covers, heads), (1, 100), "the fallback is the full scan");
}

// ---------------------------------------------------------------- the same, told what a commit touched

fn incremental<'s>(store: &'s MemoryStore) -> StoreTransport<'s, MemoryStore, Clock> {
    StoreTransport::new(
        store,
        &Clock,
        Duration::from_secs(3600),
        Following::Changes(store),
    )
    .pushed_by(store)
}

#[tokio::test]
async fn told_what_a_commit_touched_a_new_stream_is_delivered_from_its_start() {
    let store = MemoryStore::default();
    let transport = incremental(&store);
    let feed = open(&transport, &scope(), 2).await;
    let commit = async {
        for _ in 0..5 {
            tokio::task::yield_now().await;
        }
        append(&store, &stream(4), 2).await;
    };
    let (_, (_, first)) = tokio::join!(commit, delivery(&feed));
    assert_eq!((first.stream, first.sequence), (stream(4), 0));
}

#[cfg(feature = "purge")]
#[tokio::test]
async fn told_what_a_commit_touched_a_stream_delivered_and_purged_is_delivered_its_tombstone() {
    let store = MemoryStore::default();
    append(&store, &stream(1), 1).await;
    let transport = incremental(&store);
    let feed = open(&transport, &scope(), 1).await;
    let (token, _) = delivery(&feed).await;
    feed.settle(token, Settle::Handled).await.unwrap();
    let purging = async {
        for _ in 0..5 {
            tokio::task::yield_now().await;
        }
        purge(&store, &stream(1)).await;
    };
    let (_, (_, next)) = tokio::join!(purging, delivery(&feed));
    assert_eq!((next.stream, next.sequence), (stream(1), 1));
}

#[cfg(feature = "purge")]
#[tokio::test]
async fn told_what_a_commit_touched_a_purged_and_written_again_stream_continues_after_its_tombstone(
) {
    let store = MemoryStore::default();
    append(&store, &stream(1), 3).await;
    let transport = incremental(&store);
    let feed = open(&transport, &scope(), 1).await;
    for _ in 0..3 {
        let (token, _) = delivery(&feed).await;
        feed.settle(token, Settle::Handled).await.unwrap();
    }
    let rewriting = async {
        for _ in 0..5 {
            tokio::task::yield_now().await;
        }
        purge(&store, &stream(1)).await;
        append(&store, &stream(1), 1).await;
    };
    let (_, (token, tombstone)) = tokio::join!(rewriting, delivery(&feed));
    assert_eq!(
        tombstone.sequence, 3,
        "its tombstone, past what was delivered"
    );
    feed.settle(token, Settle::Handled).await.unwrap();
    let (_, again) = delivery(&feed).await;
    assert_eq!((again.stream, again.sequence), (stream(1), 4));
}

// ---------------------------------------------------------------- a change feed that takes time

/// A change feed that pauses, mid-answer, once it has answered "caught up":
/// the time a real store's feed spends on I/O, in which a commit can land.
struct Pausing<'s> {
    store: &'s MemoryStore,
    /// The feed answered "caught up" and is paused.
    paused: std::sync::atomic::AtomicBool,
    /// The test lets it go on.
    resume: std::sync::atomic::AtomicBool,
}

impl angzarr_ports::Changes for Pausing<'_> {
    async fn changes_cursor(&self) -> Result<angzarr_ports::ChangeCursor, StoreError> {
        self.store.changes_cursor().await
    }

    async fn changed_since(
        &self,
        since: &angzarr_ports::ChangeCursor,
        limit: usize,
    ) -> Result<angzarr_ports::Changed, StoreError> {
        let answer = self.store.changed_since(since, limit).await?;
        let caught_up = matches!(
            &answer,
            angzarr_ports::Changed::Streams { changes, .. } if changes.is_empty()
        );
        if caught_up && !self.resume.load(Ordering::SeqCst) {
            self.paused.store(true, Ordering::SeqCst);
            while !self.resume.load(Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
        }
        Ok(answer)
    }
}

#[tokio::test]
async fn a_commit_landing_while_the_change_feed_is_answering_is_not_lost() {
    use std::sync::atomic::AtomicBool;
    let store = MemoryStore::default();
    let pausing = Pausing {
        store: &store,
        paused: AtomicBool::new(false),
        resume: AtomicBool::new(false),
    };
    let transport = StoreTransport::new(
        &store,
        &Frozen,
        Duration::from_secs(3600),
        Following::Changes(&pausing),
    )
    .pushed_by(&store);
    let feed = open(&transport, &scope(), 1).await;
    let committing = async {
        for _ in 0..5 {
            tokio::task::yield_now().await;
        }
        append(&store, &stream(1), 1).await;
        while !pausing.paused.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
        // The feed has answered "caught up" and not returned yet.
        append(&store, &stream(2), 1).await;
        pausing.resume.store(true, Ordering::SeqCst);
    };
    let following = async {
        let mut streams = Vec::new();
        for _ in 0..2 {
            let (token, delivered) = delivery(&feed).await;
            streams.push(delivered.stream);
            feed.settle(token, Settle::Handled).await.unwrap();
        }
        streams
    };
    let (_, mut delivered) = tokio::join!(committing, following);
    delivered.sort_by_key(|cover| cover.root.as_ref().map(|root| root.value.to_vec()));
    let expected = vec![stream(1), stream(2)];
    assert_eq!(delivered, expected, "both commits were delivered");
}

/// A change feed that yields a pseudo-random number of times around each
/// answer, as a store's I/O does.
struct Yielding<'s> {
    store: &'s MemoryStore,
    seed: AtomicUsize,
}

impl Yielding<'_> {
    async fn pause(&self) {
        let next = (self.seed.load(Ordering::SeqCst))
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.seed.store(next, Ordering::SeqCst);
        for _ in 0..(next >> 33) % 4 {
            tokio::task::yield_now().await;
        }
    }
}

impl angzarr_ports::Changes for Yielding<'_> {
    async fn changes_cursor(&self) -> Result<angzarr_ports::ChangeCursor, StoreError> {
        self.pause().await;
        let cursor = self.store.changes_cursor().await;
        self.pause().await;
        cursor
    }

    async fn changed_since(
        &self,
        since: &angzarr_ports::ChangeCursor,
        limit: usize,
    ) -> Result<angzarr_ports::Changed, StoreError> {
        self.pause().await;
        let answer = self.store.changed_since(since, limit).await;
        self.pause().await;
        answer
    }
}

#[tokio::test]
async fn every_event_committed_while_the_change_feed_yields_is_delivered_once() {
    const STREAMS: u8 = 64;
    const EVENTS: u64 = 2;
    for seed in 0..20 {
        let store = MemoryStore::default();
        let yielding = Yielding {
            store: &store,
            seed: AtomicUsize::new(seed),
        };
        let transport = StoreTransport::new(
            &store,
            &Frozen,
            Duration::from_secs(3600),
            Following::Changes(&yielding),
        )
        .pushed_by(&store);
        let feed = open(&transport, &scope(), 8).await;
        let committing = async {
            for n in (0..EVENTS).flat_map(|round| (0..STREAMS).map(move |n| (round, n))) {
                append(&store, &stream(n.1), 1).await;
                if (n.1 as u64 + n.0).is_multiple_of(3) {
                    tokio::task::yield_now().await;
                }
            }
        };
        let following = async {
            let mut seen = BTreeSet::new();
            while seen.len() < STREAMS as usize * EVENTS as usize {
                let (token, delivered) = delivery(&feed).await;
                let root = delivered.stream.root.as_ref().unwrap().value.to_vec();
                assert!(
                    seen.insert((root, delivered.sequence)),
                    "delivered twice, seed {seed}"
                );
                tokio::task::yield_now().await;
                feed.settle(token, Settle::Handled).await.unwrap();
            }
        };
        tokio::join!(committing, following);
    }
}

#[tokio::test]
async fn a_call_dropped_while_the_change_feed_is_answering_loses_no_commit() {
    use std::sync::atomic::AtomicBool;
    let store = MemoryStore::default();
    let pausing = Pausing {
        store: &store,
        paused: AtomicBool::new(false),
        resume: AtomicBool::new(false),
    };
    let transport = StoreTransport::new(
        &store,
        &Frozen,
        Duration::from_secs(3600),
        Following::Changes(&pausing),
    )
    .pushed_by(&store);
    let feed = open(&transport, &scope(), 1).await;
    // Waiting first, so the next call waits for a commit.
    assert!(stays_quiet(&feed, 5).await);
    append(&store, &stream(1), 1).await;
    {
        // Polled until the change feed pauses mid-answer, then dropped.
        let mut next = pin!(feed.next());
        let mut cx = Context::from_waker(Waker::noop());
        for _ in 0..1000 {
            if pausing.paused.load(Ordering::SeqCst) {
                break;
            }
            assert!(next.as_mut().poll(&mut cx).is_pending());
            tokio::task::yield_now().await;
        }
        assert!(
            pausing.paused.load(Ordering::SeqCst),
            "the call read the feed"
        );
    }
    pausing.resume.store(true, Ordering::SeqCst);
    let (_, delivered) = delivery(&feed).await;
    assert_eq!(
        delivered.stream,
        stream(1),
        "the commit read by a dropped call"
    );
}

#[tokio::test]
async fn a_commit_landed_during_the_feeds_read_is_delivered_not_left_unread() {
    use std::sync::atomic::AtomicBool;
    let store = MemoryStore::default();
    let pausing = Pausing {
        store: &store,
        paused: AtomicBool::new(false),
        resume: AtomicBool::new(false),
    };
    let transport = StoreTransport::new(
        &store,
        &Frozen,
        Duration::from_secs(3600),
        Following::Changes(&pausing),
    )
    .pushed_by(&store);
    let feed = open(&transport, &scope(), 1).await;
    assert!(stays_quiet(&feed, 5).await);
    let elsewhere = Cover {
        aggregate: "elsewhere".to_string(),
        ..stream(9)
    };
    let committing = async {
        // A commit the feed's scope does not hold wakes it; while it reads
        // that, a commit it does hold lands.
        append(&store, &elsewhere, 1).await;
        while !pausing.paused.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
        append(&store, &stream(1), 1).await;
        pausing.resume.store(true, Ordering::SeqCst);
    };
    let (_, (_, next)) = tokio::join!(committing, delivery(&feed));
    assert_eq!(
        next.stream,
        stream(1),
        "delivered, not left with a commit unread"
    );
}

#[test]
fn a_lane_is_kept_while_it_has_a_cursor_or_a_delivery_out() {
    let fresh = Lane::new(stream(1), 0);
    assert!(!fresh.kept(), "nothing delivered, nothing out");
    let marked = Lane::new(stream(1), 3);
    assert!(marked.kept(), "a mark past the start");
    let mut out = Lane::new(stream(1), 0);
    out.out = Some(0);
    assert!(out.kept(), "a delivery unsettled");
}

/// WHY: a [`ChangeSource`] as a trait object is the feed it wraps, so a
/// follower given one reads what the store's own feed would: its cursor
/// is the store's, and what it tells since is the store's answer.
#[tokio::test]
async fn a_change_source_is_its_stores_feed() {
    let store = MemoryStore::default();
    append(&store, &stream(1), 1).await;
    let source: &dyn ChangeSource = &store;
    let cursor = source.changes_cursor().await.unwrap();
    assert_eq!(cursor, store.changes_cursor().await.unwrap());
    append(&store, &stream(2), 1).await;
    assert_eq!(
        source.changed_since(&cursor, 8).await.unwrap(),
        store.changed_since(&cursor, 8).await.unwrap()
    );
}
