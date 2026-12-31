//! The suite's checks of the outbox ([`EventStore`]'s documentation): the entries that come
//! and go in a store's writes, and what is read of them. Sections of
//! [`store_contract!`](crate::store_contract) as any others.
//!
//! What is left is read by name, never by asking for a hearer that no entry names.

use angzarr_proto::uuid::Uuid;
use angzarr_proto::v1::{event_page, meta_event, Cover, EventPage, MetaEvent, StreamEnded};

#[cfg(feature = "delete")]
use super::deleting;
use super::{
    at, every_letter, export_of, fails, key, main_stream, mark, page, page_rows, Exported, Fails,
};
use crate::error::StoreError;
use crate::outbox::{Backlog, Hearer, Waiting, WAITING_PAGE};
use crate::runtime_store::{RuntimeStore as _, Suspended, Suspension};
#[cfg(feature = "delete")]
use crate::store::Delete;
use crate::store::{
    Append, DeadLetterStore, EventStore, Export, Import, ImportRow, Store, Write, Written,
};
use crate::stream::StreamRef;
use crate::time::WireTime;

const ACCOUNT: &str = "account";
/// More than any check leaves for one hearer on one stream.
const ALL: usize = 1_000;

/// `name`, which hears of the account's events.
const fn hears(name: &str) -> Hearer<'_> {
    Hearer {
        name,
        aggregate: ACCOUNT,
    }
}

const A: Hearer<'static> = hears("a");
const B: Hearer<'static> = hears("b");
const C: Hearer<'static> = hears("c");
const BROKER: Hearer<'static> = hears("broker");

/// `count` events of `stream` from `from` on, `hearers` to hear of them.
pub async fn recorded<S: EventStore>(
    store: &S,
    stream: StreamRef<'_>,
    (from, count): (u64, u64),
    hearers: &[Hearer<'_>],
) -> Result<Written, StoreError> {
    let pages: Vec<EventPage> = (from..from + count).map(|at| page(at, 1)).collect();
    let write = Write::append(stream.aggregate, stream, from, &pages);
    store.write(heard(write, hearers)).await
}

/// `write` of events that `hearers` have to hear of.
pub fn heard<'a>(write: Write<'a>, hearers: &'a [Hearer<'a>]) -> Write<'a> {
    let events = write.events.map(|events| Append { hearers, ..events });
    Write { events, ..write }
}

/// `by` moved from `from` to `to` on `stream`, in its own write.
pub async fn passes<S: EventStore>(
    store: &S,
    by: &str,
    stream: StreamRef<'_>,
    (from, to): (u64, u64),
) -> Result<Written, StoreError> {
    let marks = [mark(key(by, stream), from, to)];
    store.write(Write::marks(by, &marks)).await
}

/// `by` failed on an event, in its own write.
async fn failed<S: EventStore>(store: &S, by: &str, failure: &Fails) {
    let write = Write {
        failure: Some(failure.failed()),
        ..Write::by(by)
    };
    store.write(write).await.expect("a dead letter is kept");
}

/// Every stream on which something waits for `by`, each with the sequence after its last.
async fn open<S: EventStore>(store: &S, by: &str) -> Vec<(Cover, u64)> {
    let open = store.open_streams(by, None, ALL).await;
    open.expect("the open streams are read")
}

/// `stream`, open to `next`.
fn to(stream: StreamRef<'_>, next: u64) -> Vec<(Cover, u64)> {
    vec![(stream.to_cover(), next)]
}

/// What waits for `by` on `stream`.
async fn left<S: EventStore>(store: &S, stream: StreamRef<'_>, by: &str) -> Vec<u64> {
    let left = store.waiting(stream, by, 0, ALL).await;
    left.expect("what waits is read")
}

/// Every entry of `stream`, whoever it is for, as the store exports them.
pub async fn entries<S: Export>(store: &S, stream: StreamRef<'_>) -> Vec<(String, u64)> {
    let on = stream.to_cover();
    let exported = export_of(store, "the outbox").await.into_iter();
    exported
        .filter_map(|row| match row {
            Exported::Outbox(stream, hearer, sequence) if stream == on => Some((hearer, sequence)),
            _ => None,
        })
        .collect()
}

/// `of`, as [`entries`] gives them.
fn named<const N: usize>(of: [(&str, u64); N]) -> Vec<(String, u64)> {
    of.map(|(name, at)| (name.to_string(), at)).to_vec()
}

/// `events` wait for `hearer`, as a write answers it.
fn waits(hearer: &str, events: impl IntoIterator<Item = u64>) -> Waiting {
    Waiting {
        hearer: hearer.to_string(),
        events: events.into_iter().collect(),
    }
}

// ------------------------------------------------------- entries that come

/// S1 (STORE-KEEP-002, C-1802). Why: an event with no entry is one that a crash can keep
/// from its handler for good. A hearer named twice is one, or it would be given the event
/// again after it had it.
pub async fn an_event_saved_has_an_entry_for_each_who_has_to_hear_of_it<S>(store: S)
where
    S: Store + Export,
{
    let s = main_stream(ACCOUNT, 1);
    recorded(&store, s, (0, 2), &[A, B, A]).await.unwrap();
    let all = named([("a", 0), ("a", 1), ("b", 0), ("b", 1)]);
    assert_eq!(entries(&store, s).await, all);
    assert_eq!(open(&store, "a").await, to(s, 2));
    assert_eq!(open(&store, "b").await, to(s, 2));
}

/// S2 (STORE-KEEP-002, C-1802). Why: an entry whose event was not saved has the next start
/// look for something that never was. The refusal here is of the last thing that a write is
/// judged by; one of the medium's is each store's own to force.
pub async fn a_write_that_is_refused_leaves_no_entry<S: Store>(store: S) {
    let (s, other) = (main_stream(ACCOUNT, 1), main_stream(ACCOUNT, 2));
    recorded(&store, other, (0, 1), &[A]).await.unwrap();
    let pages = [page(0, 1), page(1, 1)];
    let stale = [mark(key(ACCOUNT, other), 5, 6)];
    let write = Write {
        marks: &stale,
        ..Write::append(ACCOUNT, s, 0, &pages)
    };
    let refused = store.write(heard(write, &[A])).await;
    assert!(matches!(refused, Err(StoreError::PositionMoved { .. })));
    assert_eq!(store.head(s).await.unwrap().next_sequence, 0);
    assert_eq!(open(&store, "a").await, to(other, 1), "the other's alone");
}

/// S3 (STORE-KEEP-003). Why: the same, for the refusal that happens every day: the
/// stream has grown since it was read.
pub async fn a_write_at_a_stale_length_leaves_no_entry<S: Store>(store: S) {
    let s = main_stream(ACCOUNT, 1);
    recorded(&store, s, (0, 1), &[A]).await.unwrap();
    let refused = recorded(&store, s, (0, 2), &[A]).await;
    assert!(matches!(refused, Err(StoreError::Conflict { .. })));
    assert_eq!(left(&store, s, "a").await, [0]);
}

/// S4 (BUS-RUN-005). Why: an entry that nobody will ever take away is there for good, and
/// every start reads it. A handler has no position on a stream of an aggregate that it does
/// not follow, which must not read as one that it has yet to begin.
pub async fn an_event_waits_for_those_alone_who_follow_its_aggregate<S>(store: S)
where
    S: Store + Export,
{
    let ledgers = Hearer {
        aggregate: "ledger",
        ..B
    };
    let hearers = [A, ledgers];
    let (account, booked) = (main_stream(ACCOUNT, 1), main_stream("ledger", 1));
    let unread = main_stream("audit", 1);
    for s in [account, booked, unread] {
        recorded(&store, s, (0, 1), &hearers).await.unwrap();
    }
    assert_eq!(entries(&store, account).await, named([("a", 0)]));
    assert_eq!(entries(&store, booked).await, named([("b", 0)]));
    assert_eq!(entries(&store, unread).await, []);
    assert_eq!(store.head(unread).await.unwrap().next_sequence, 1);
    assert_eq!(open(&store, "a").await, to(account, 1));
    assert_eq!(open(&store, "b").await, to(booked, 1));
}

/// S15 (C-1548). Why: nothing follows an end, so without an entry nobody hears of one that
/// a crash cut off.
pub async fn the_end_of_a_stream_has_an_entry<S: Store>(store: S) {
    let s = main_stream(ACCOUNT, 1);
    recorded(&store, s, (0, 1), &[A]).await.unwrap();
    passes(&store, "a", s, (0, 1)).await.unwrap();
    let end = MetaEvent {
        kind: Some(meta_event::Kind::Ended(StreamEnded {})),
    };
    let end = [EventPage {
        body: Some(event_page::Body::MetaEvent(end)),
        ..page(1, 1)
    }];
    let write = Write::append(ACCOUNT, s, 1, &end);
    store.write(heard(write, &[A])).await.unwrap();
    assert_eq!(left(&store, s, "a").await, [1]);
}

// --------------------------------------------------------- entries that go

/// S5 and S10 (BUS-RUN-005, STORE-KEEP-002). Why: an entry that went with another's
/// position would leave this one untold: a handler that a crash kept from the first event
/// of a stream has no position there, which must not read as "nothing to do".
pub async fn a_position_takes_its_own_hearers_entries_and_no_others<S: Store>(store: S) {
    let s = main_stream(ACCOUNT, 1);
    recorded(&store, s, (0, 3), &[A, B]).await.unwrap();
    passes(&store, "a", s, (0, 2)).await.unwrap();
    assert_eq!(left(&store, s, "a").await, [2]);
    assert_eq!(left(&store, s, "b").await, [0, 1, 2]);
    passes(&store, "a", s, (2, 3)).await.unwrap();
    assert_eq!(open(&store, "a").await, []);
    assert_eq!(open(&store, "b").await, to(s, 3));
}

/// S30 (BUS-RUN-005). Why: two streams of one root, in two editions, are two histories. A
/// position on the one that took the other's entries would leave its events untold.
pub async fn an_entry_is_of_one_edition<S: Store>(store: S) {
    let main = main_stream(ACCOUNT, 1);
    let what_if = StreamRef {
        edition: Some("what-if"),
        ..main
    };
    recorded(&store, main, (0, 2), &[A]).await.unwrap();
    recorded(&store, what_if, (0, 1), &[A]).await.unwrap();
    let both = [to(main, 2), to(what_if, 1)].concat();
    assert_eq!(open(&store, "a").await, both);
    passes(&store, "a", what_if, (0, 1)).await.unwrap();
    assert_eq!(open(&store, "a").await, to(main, 2));
    assert_eq!(left(&store, main, "a").await, [0, 1]);
}

/// S31 (the same). Why: two handlers may differ in the case of a letter alone, as their
/// positions do. One that took the other's entries would keep its events from it.
pub async fn an_entry_is_of_one_hearer_to_the_letter<S: Store>(store: S) {
    let s = main_stream(ACCOUNT, 1);
    recorded(&store, s, (0, 1), &[A, hears("A")]).await.unwrap();
    passes(&store, "A", s, (0, 1)).await.unwrap();
    assert_eq!(open(&store, "A").await, []);
    assert_eq!(open(&store, "a").await, to(s, 1));
    assert_eq!(left(&store, s, "a").await, [0]);
}

/// S32 (the same). Why: one write may move a handler on several streams, or take what a
/// broker took of several runs. What only the first of them took would be given again at
/// every start.
pub async fn every_position_and_every_run_of_a_write_takes_its_entries<S: Store>(store: S) {
    let (one, other) = (main_stream(ACCOUNT, 1), main_stream(ACCOUNT, 2));
    for s in [one, other] {
        recorded(&store, s, (0, 3), &[A, BROKER]).await.unwrap();
    }
    let marks = [one, other].map(|s| mark(key("a", s), 0, 3));
    store.write(Write::marks("a", &marks)).await.unwrap();
    assert_eq!(open(&store, "a").await, []);
    let taken = [(one, 0..1), (one, 2..3), (other, 1..3)];
    let write = Write {
        taken: &taken,
        ..Write::by("broker")
    };
    store.write(write).await.unwrap();
    assert_eq!(left(&store, one, "broker").await, [1]);
    assert_eq!(left(&store, other, "broker").await, [0]);
}

/// S6 (the same). Why: gone before the position is saved, the entry is missing after a
/// crash between the two; staying after it, the outbox grows with every event.
pub async fn an_entry_goes_in_its_hearers_write_or_not_at_all<S: Store>(store: S) {
    let s = main_stream(ACCOUNT, 1);
    recorded(&store, s, (0, 1), &[A]).await.unwrap();
    let refused = passes(&store, "a", s, (3, 4)).await;
    assert!(matches!(refused, Err(StoreError::PositionMoved { .. })));
    assert_eq!(store.position(key("a", s)).await.unwrap(), 0);
    assert_eq!(left(&store, s, "a").await, [0], "the write failed");
    passes(&store, "a", s, (0, 1)).await.unwrap();
    assert_eq!(left(&store, s, "a").await, []);
}

/// S12 (BUS-RUN-005). Why: a handler taken out of the program goes on where it was if it
/// comes back, and gathers nothing while it is away.
pub async fn a_hearer_that_left_keeps_what_it_had_and_gets_no_more<S: Store>(store: S) {
    let s = main_stream(ACCOUNT, 1);
    recorded(&store, s, (0, 1), &[A, B]).await.unwrap();
    passes(&store, "b", s, (0, 1)).await.unwrap();
    let written = recorded(&store, s, (1, 1), &[B]).await.unwrap();
    assert_eq!(written.waiting, [waits("b", [1])], "of those in the write");
    assert_eq!(left(&store, s, "a").await, [0]);
    assert_eq!(left(&store, s, "b").await, [1]);
}

/// S25 (BUS-FEED-007, C-2479). Why: a broker can take 6 and refuse 5. An entry that took
/// those below it with it would lose 5 there; and a hearer without a position must not be
/// given one, which would say that it had all before it.
pub async fn an_entry_taken_goes_alone_and_moves_no_position<S: Store>(store: S) {
    let s = main_stream(ACCOUNT, 1);
    recorded(&store, s, (0, 8), &[A, BROKER]).await.unwrap();
    for (events, then) in [(0..5, vec![5, 6, 7]), (6..7, vec![5, 7])] {
        let taken = [(s, events)];
        let write = Write {
            taken: &taken,
            ..Write::by("broker")
        };
        let written = store.write(write).await.unwrap();
        assert_eq!(written, Written::default());
        assert_eq!(left(&store, s, "broker").await, then);
    }
    assert_eq!(left(&store, s, "a").await, [0, 1, 2, 3, 4, 5, 6, 7]);
    assert_eq!(store.position(key("broker", s)).await, Ok(0));
}

/// S7 and S12a (C-1478, C-2476). Why: a start that gave every handler every stream with an
/// entry would try dead letters again that nothing waits behind, and find nothing for the
/// others.
pub async fn a_stream_is_open_for_no_hearer_that_has_its_event_as_a_dead_letter<S>(store: S)
where
    S: Store + Export + DeadLetterStore,
{
    let s = main_stream(ACCOUNT, 1);
    recorded(&store, s, (0, 6), &[A, B, C]).await.unwrap();
    passes(&store, "a", s, (0, 6)).await.unwrap();
    passes(&store, "b", s, (0, 5)).await.unwrap();
    failed(&store, "b", &fails(s, 5, 1)).await;
    passes(&store, "c", s, (0, 5)).await.unwrap();
    assert_eq!(open(&store, "a").await, []);
    assert_eq!(open(&store, "b").await, []);
    assert_eq!(open(&store, "c").await, to(s, 6));
    assert_eq!(entries(&store, s).await, named([("c", 5)]));
}

/// S12b (C-2477). Why: a suspension has no rule of its own for entries. A dead letter's
/// event that kept one while its handler is suspended would come back at the start after
/// the resume, though nothing waits behind it.
pub async fn a_dead_letter_of_a_suspended_handler_keeps_no_entry<S>(store: S)
where
    S: Store + Export + DeadLetterStore,
{
    let suspended = Suspended {
        suspension: Suspension::of_handler("a"),
        since: at(1),
    };
    for (n, before) in [(1, true), (2, false)] {
        let s = main_stream(ACCOUNT, n);
        recorded(&store, s, (0, 1), &[A]).await.unwrap();
        if before {
            store.runtime_store().suspend(&suspended).await.unwrap();
        }
        assert_eq!(open(&store, "a").await, to(s, 1), "a suspension takes none");
        failed(&store, "a", &fails(s, 0, 1)).await;
        store.runtime_store().suspend(&suspended).await.unwrap();
        let first = format!("suspended first: {before}");
        assert_eq!(open(&store, "a").await, [], "{first}");
        assert_eq!(entries(&store, s).await, [], "{first}");
        let lifted = store
            .runtime_store()
            .resume_suspension(&suspended.suspension);
        lifted.await.unwrap();
    }
}

/// S8 (C-2468). Why: what waits behind a dead letter needs its entries, or a corrected
/// release never goes on with a quiet stream; the dead letter's own would have it
/// tried at every start.
pub async fn a_dead_letter_takes_its_own_entry_and_none_behind_it<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let s = main_stream(ACCOUNT, 1);
    recorded(&store, s, (0, 8), &[A]).await.unwrap();
    assert_eq!(left(&store, s, "a").await, [0, 1, 2, 3, 4, 5, 6, 7]);
    passes(&store, "a", s, (0, 5)).await.unwrap();
    failed(&store, "a", &fails(s, 5, 1)).await;
    assert_eq!(left(&store, s, "a").await, [6, 7]);
    assert_eq!(open(&store, "a").await, to(s, 8));
}

/// S9 (C-2468). Why: the stream goes on in one write for each event, and stops again at
/// the next one that fails: what is behind that one still waits.
pub async fn a_mended_event_and_the_next_that_fails_leave_the_entries_behind_them<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let s = main_stream(ACCOUNT, 1);
    recorded(&store, s, (0, 8), &[A]).await.unwrap();
    passes(&store, "a", s, (0, 5)).await.unwrap();
    failed(&store, "a", &fails(s, 5, 1)).await;
    passes(&store, "a", s, (5, 6)).await.unwrap();
    assert_eq!(left(&store, s, "a").await, [6, 7], "5 is handled");
    failed(&store, "a", &fails(s, 6, 1)).await;
    assert_eq!(left(&store, s, "a").await, [7]);
}

/// S13 and S14 (STORE-DELETE-001, C-1548). Why: a deleted stream has no next event, so
/// the delete needs entries of its own; and an entry of an event that is gone would have a
/// start look for it, whoever it is for: one who is no longer in the program too.
#[cfg(feature = "delete")]
pub async fn a_delete_takes_every_entry_of_its_events_and_the_tombstone_has_its_own<S>(store: S)
where
    S: Store + Export + Delete,
{
    let (s, unread) = (main_stream(ACCOUNT, 1), main_stream("ledger", 1));
    recorded(&store, s, (0, 3), &[A, B, C]).await.unwrap();
    recorded(&store, unread, (0, 1), &[A]).await.unwrap();
    for (stream, head) in [(s, 3), (unread, 1)] {
        let deleted = store.delete(stream, head, &deleting(), &[A, B]).await;
        assert_eq!(deleted, Ok(head));
    }
    assert_eq!(entries(&store, s).await, named([("a", 3), ("b", 3)]));
    assert_eq!(entries(&store, unread).await, [], "nobody hears of it");
    passes(&store, "a", s, (0, 4)).await.unwrap();
    assert_eq!(entries(&store, s).await, named([("b", 3)]));
    // Deleted again: nothing is removed, and what waits stays.
    let again = store.delete(s, 4, &deleting(), &[A, B]).await;
    assert_eq!(again, Ok(0));
    assert_eq!(entries(&store, s).await, named([("b", 3)]));
    passes(&store, "b", s, (0, 4)).await.unwrap();
    assert_eq!(entries(&store, s).await, []);
}

// ------------------------------------------------------- what is read of it

/// S21 (BUS-RUN-005). Why: the sweep after a save begins with the lowest that waits, not
/// with the event just saved, or an older one would stay behind it.
pub async fn a_write_answers_what_waits_lowest_first<S: Store>(store: S) {
    let s = main_stream(ACCOUNT, 1);
    recorded(&store, s, (0, 5), &[A]).await.unwrap();
    passes(&store, "a", s, (0, 3)).await.unwrap();
    let written = recorded(&store, s, (5, 2), &[A, B]).await.unwrap();
    assert_eq!(written.next_sequence, Some(7));
    let waiting = [waits("a", [3, 4, 5, 6]), waits("b", [5, 6])];
    assert_eq!(written.waiting, waiting);
}

/// S22 (BUS-RUN-005). Why: after an hour without a broker the lowest of a stream are all
/// the broker's. A page for the stream would hide the event just saved from its handler.
pub async fn a_write_answers_a_page_for_each_hearer<S: Store>(store: S) {
    let s = main_stream(ACCOUNT, 1);
    recorded(&store, s, (0, 100), &[BROKER]).await.unwrap();
    let written = recorded(&store, s, (100, 1), &[A, BROKER]).await.unwrap();
    let page = 0..WAITING_PAGE as u64;
    assert_eq!(written.waiting, [waits("a", [100]), waits("broker", page)]);
}

/// S23 (BUS-RUN-005). Why: a sweep acts on whatever it is given. Another stream's events
/// would be taken for this one's, a dead letter's would be tried at every save, and a write
/// that says nothing of a failure that it met would hide it.
pub async fn a_write_answers_of_its_own_stream_alone_and_no_dead_letter<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let (s, other) = (main_stream(ACCOUNT, 1), main_stream(ACCOUNT, 2));
    recorded(&store, other, (0, 3), &[A, B]).await.unwrap();
    recorded(&store, s, (0, 6), &[A, B]).await.unwrap();
    passes(&store, "a", s, (0, 5)).await.unwrap();
    failed(&store, "a", &fails(s, 5, 1)).await;
    let moved = passes(&store, "b", s, (0, 6)).await.unwrap();
    assert_eq!(moved.waiting, [], "no event was saved");
    let written = recorded(&store, s, (6, 1), &[A, B]).await.unwrap();
    assert_eq!(written.waiting, [waits("a", [6]), waits("b", [6])]);
    let empty = recorded(&store, s, (7, 0), &[A, B]).await.unwrap();
    assert_eq!(empty.waiting, [], "a check of the length saves nothing");
    let refused = recorded(&store, s, (6, 1), &[A, B]).await;
    assert_eq!(refused, Err(StoreError::conflict(s, 6, 7)));
}

/// S24 (BUS-RUN-005). Why: what is behind the first page is read by key as the sweep gets
/// there, while entries go. One skipped is lost, and one given twice is handled twice.
pub async fn what_waits_is_read_page_by_page<S: Store>(store: S) {
    let s = main_stream(ACCOUNT, 1);
    let hearers = [A, BROKER];
    recorded(&store, main_stream(ACCOUNT, 2), (0, 200), &hearers)
        .await
        .unwrap();
    recorded(&store, s, (0, 100), &hearers).await.unwrap();
    let page = async |from| {
        let page = store.waiting(s, "broker", from, WAITING_PAGE).await;
        page.expect("a page is read")
    };
    assert_eq!(page(0).await, Vec::from_iter(0..64));
    let taken = [(s, 10..11)];
    let write = Write {
        taken: &taken,
        ..Write::by("broker")
    };
    store.write(write).await.unwrap();
    assert_eq!(page(64).await, Vec::from_iter(64..100));
    assert_eq!(page(100).await, []);
}

/// The account's stream `n`, in the order of `n`.
fn nth(n: u32) -> StreamRef<'static> {
    let mut root = [0; 16];
    root[..4].copy_from_slice(&n.to_be_bytes());
    StreamRef::main(ACCOUNT, Uuid::from_bytes(root))
}

/// S16 (BUS-RUN-006). Why: a start takes a handler's streams up page by page while the
/// first of them are handled and new ones come. One that is skipped is lost, and one that
/// comes twice counts against those that wait.
pub async fn open_streams_come_page_by_page_each_once<S: Store>(store: S) {
    const PAGE: usize = 256;
    // The even ones: there is a place between any two of them.
    recorded(&store, nth(0), (0, 300), &[A]).await.unwrap();
    for n in 1..600 {
        recorded(&store, nth(2 * n), (0, 1), &[A]).await.unwrap();
    }
    assert_eq!(open(&store, "b").await, []);
    let page = async |after: Option<&Cover>| {
        let after = after.map(|cover| StreamRef::try_from(cover).expect("a stream"));
        let page = store.open_streams("a", after, PAGE).await;
        page.expect("a page is read")
    };
    let one = page(None).await;
    // The first is handled, and another begins before the last of this page.
    passes(&store, "a", nth(2), (0, 1)).await.unwrap();
    recorded(&store, nth(3), (0, 1), &[A]).await.unwrap();
    let two = page(one.last().map(|(stream, _)| stream)).await;
    let three = page(two.last().map(|(stream, _)| stream)).await;
    assert_eq!([one.len(), two.len(), three.len()], [PAGE, PAGE, 88]);
    let given: Vec<_> = [one, two, three].concat();
    let all = (0..600).map(|n| (nth(2 * n).to_cover(), if n == 0 { 300 } else { 1 }));
    assert_eq!(given, all.collect::<Vec<_>>(), "by key, each once");
}

// ------------------------------------------------------------ what is left to do

/// `hearer`'s backlog.
async fn backlog<S: EventStore>(store: &S, hearer: &str) -> Backlog {
    let backlog = store.backlog(&[hearer]).await.expect("it is read");
    let [one] = &backlog[..] else {
        panic!("one answer for {hearer}: {backlog:?}");
    };
    one.clone()
}

/// `count` entries, the oldest of an event recorded at [`at`] `oldest`; no dead letter.
fn owes(hearer: &str, count: u64, oldest: u64) -> Backlog {
    Backlog {
        hearer: hearer.to_string(),
        entries: count,
        oldest: Some(at(oldest)),
        ..Backlog::default()
    }
}

/// Why (MANAGE-MEASURE-003, C-2483): an operator sees by it that a handler is behind, and
/// for how long. Counted by stream, one with a thousand events would look like nothing; a
/// hearer left out where nothing waits would look like one that nobody measures; and the
/// oldest is the first recorded, on whatever stream and at whatever place.
pub async fn the_backlog_counts_each_hearers_entries_and_says_the_oldest<S: Store>(store: S) {
    let (one, two) = (main_stream(ACCOUNT, 1), main_stream(ACCOUNT, 2));
    recorded(&store, one, (0, 3), &[A]).await.unwrap();
    passes(&store, "a", one, (0, 2)).await.unwrap();
    // As an imported event may be: older than the one before it.
    let mut late = page(0, 1);
    late.meta.as_mut().expect("meta").recorded_at = Some(WireTime::of(at(7)));
    let pages = [late, page(1, 1)];
    let write = Write::append(ACCOUNT, two, 0, &pages);
    store.write(heard(write, &[A, B])).await.unwrap();

    let asked = store.backlog(&["nobody", "b", "a"]).await;
    let nobody = Backlog {
        hearer: "nobody".to_string(),
        ..Backlog::default()
    };
    let all = [nobody, owes("b", 2, 1), owes("a", 3, 1)];
    assert_eq!(asked.expect("it is read"), all, "one answer each, as asked");
    assert_eq!(store.backlog(&[]).await, Ok(Vec::new()));
    passes(&store, "a", two, (0, 2)).await.unwrap();
    assert_eq!(backlog(&store, "a").await, owes("a", 1, 2));
}

/// Why (MANAGE-MEASURE-003): the store takes an event that does not say when it was
/// recorded. It waits as any other, and hides no other's age.
pub async fn an_event_without_a_time_counts_and_has_no_age<S: Store>(store: S) {
    let s = main_stream(ACCOUNT, 1);
    let mut untimed = page(0, 1);
    untimed.meta.as_mut().expect("meta").recorded_at = None;
    let write = Write::append(ACCOUNT, s, 0, std::slice::from_ref(&untimed));
    store.write(heard(write, &[A])).await.unwrap();
    let alone = backlog(&store, "a").await;
    assert_eq!((alone.entries, alone.oldest), (1, None));
    recorded(&store, s, (1, 2), &[A]).await.unwrap();
    assert_eq!(backlog(&store, "a").await, owes("a", 3, 1));
}

/// Why (C-2484, C-2250): what waits goes on by itself, and a dead letter needs a person.
/// Counted in both, one failure would look like two troubles; in neither, like none. An
/// event that is given again waits, since it was given: it is no dead letter until it
/// fails for good again.
pub async fn the_backlog_has_an_event_waiting_or_dead_and_never_both<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let (one, two) = (main_stream(ACCOUNT, 1), main_stream(ACCOUNT, 2));
    recorded(&store, one, (0, 3), &[A, B]).await.unwrap();
    recorded(&store, two, (0, 1), &[A]).await.unwrap();
    let dead = |entries, oldest, dead_letters, first: &Fails| Backlog {
        entries,
        oldest,
        dead_letters,
        oldest_dead_letter: Some(first.failure.at),
        hearer: "a".to_string(),
    };
    let (first, second) = (fails(one, 0, 5), fails(two, 0, 2));
    failed(&store, "a", &first).await;
    is_owed(&store, &dead(3, Some(at(0)), 1, &first)).await;
    assert_eq!(backlog(&store, "b").await, owes("b", 3, 0));
    failed(&store, "a", &second).await;
    let both = dead(2, Some(at(1)), 2, &first);
    is_owed(&store, &both).await;
    let ids = every_letter(&store).await;
    assert_eq!(store.give_again(ids[0].id, at(9)).await, Ok(true));
    let one_given = dead(3, Some(at(1)), 1, &second);
    is_owed(&store, &one_given).await;
    assert_eq!(store.give_again(ids[1].id, at(8)).await, Ok(true));
    let both_given = Backlog {
        dead_letters: 0,
        oldest_dead_letter: None,
        ..dead(4, Some(at(1)), 0, &second)
    };
    is_owed(&store, &both_given).await;
    let again = fails(one, 0, 8);
    failed(&store, "a", &again).await;
    failed(&store, "a", &second).await;
    let both = dead(2, Some(at(1)), 2, &again);
    is_owed(&store, &both).await;
    passes(&store, "a", one, (0, 3)).await.unwrap();
    is_owed(&store, &dead(0, None, 1, &second)).await;
    passes(&store, "a", two, (0, 1)).await.unwrap();
    let nothing = Backlog {
        hearer: "a".to_string(),
        ..Backlog::default()
    };
    is_owed(&store, &nothing).await;
}

/// What handler "a" has yet to handle is `expected`.
async fn is_owed(store: &impl Store, expected: &Backlog) {
    assert_eq!(backlog(store, "a").await, *expected);
}

// ----------------------------------------------------------------- a store moved

/// `hearer`'s entry for the event of `stream` at `sequence`.
fn entry(stream: StreamRef<'_>, hearer: &str, sequence: u64) -> ImportRow {
    ImportRow::Outbox {
        stream: stream.to_cover(),
        hearer: hearer.to_string(),
        sequence,
    }
}

/// S17 (STORE-MOVE-001, C-1210). Why: a moved store goes on where the old one was; an
/// import that made entries would give every handler that is new the whole history.
pub async fn an_import_lands_the_entries_it_is_given_and_makes_none<S>(store: S)
where
    S: Store + Import + Export,
{
    let s = main_stream(ACCOUNT, 1);
    let mut given = page_rows(s, &[page(0, 1), page(1, 1)]);
    given.extend([entry(s, "a", 1), entry(s, "b", 1)]);
    let imported = store.import(&given).await.expect("it lands");
    assert_eq!((imported.pages, imported.outbox), (2, 2));
    assert_eq!(entries(&store, s).await, named([("a", 1), ("b", 1)]));
    assert_eq!(
        backlog(&store, "a").await,
        owes("a", 1, 1),
        "its event's time"
    );
}

/// S28 and S29 (STORE-MOVE-001). Why: a file that says one thing twice, or that somebody
/// has yet to have an event which it does not hold, is no store's. Taken, the second would
/// have every start look for an event that never comes.
pub async fn an_import_refuses_an_entry_twice_or_without_its_event<S>(store: S)
where
    S: Store + Import + Export,
{
    let s = main_stream(ACCOUNT, 1);
    let missing = |stream: StreamRef<'_>, sequence| StoreError::ImportEventMissing {
        stream: Box::new(stream.to_cover()),
        sequence,
        hearer: "a".to_string(),
    };
    let twice = StoreError::import_duplicate_row(s, "outbox", "a 1");
    let nowhere = main_stream(ACCOUNT, 2);
    for (rows, refused) in [
        (vec![entry(s, "a", 1), entry(s, "a", 1)], twice),
        (vec![entry(s, "a", 2)], missing(s, 2)),
        (vec![entry(nowhere, "a", 0)], missing(nowhere, 0)),
    ] {
        let mut given = page_rows(s, &[page(0, 1), page(1, 1)]);
        given.extend(rows);
        assert_eq!(store.import(&given).await, Err(refused));
        assert!(export_of(&store, "nothing landed").await.is_empty());
    }
}
