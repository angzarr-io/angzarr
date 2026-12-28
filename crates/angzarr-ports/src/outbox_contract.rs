//! The suite's checks of the outbox ([`EventStore`]'s documentation): the rows that come
//! and go in a store's writes, and what is read of them. Sections of
//! [`store_contract!`](crate::store_contract) as any others.

use angzarr_proto::uuid::Uuid;
use angzarr_proto::v1::{event_page, meta_event, Cover, EventPage, MetaEvent, StreamEnded};

#[cfg(feature = "purge")]
use super::deleting;
use super::{at, export_of, fails, key, main_stream, mark, page, page_rows, Exported, Fails};
use crate::error::StoreError;
use crate::runtime_store::{RuntimeStore as _, Suspended, Suspension};
#[cfg(feature = "purge")]
use crate::store::Purge;
use crate::store::{
    DeadLetterStore, EventStore, Export, Hearer, Import, ImportRow, Store, Write, Written,
};
use crate::stream::StreamRef;

const ACCOUNT: &str = "account";

/// `handler`, which follows the account's events.
const fn hears(handler: &str) -> Hearer<'_> {
    Hearer {
        handler,
        aggregate: ACCOUNT,
        from: None,
    }
}

const A: Hearer<'static> = hears("a");
const B: Hearer<'static> = hears("b");
const C: Hearer<'static> = hears("c");

/// `count` events of `stream` from `from` on, `hearers` to hear of them.
async fn recorded<S: EventStore>(
    store: &S,
    stream: StreamRef<'_>,
    (from, count): (u64, u64),
    hearers: &[Hearer<'_>],
) -> Result<Written, StoreError> {
    let pages: Vec<EventPage> = (from..from + count).map(|at| page(at, 1)).collect();
    let write = Write {
        hearers,
        ..Write::append(stream.aggregate, stream, from, &pages)
    };
    store.write(write).await
}

/// `by` moved from `from` to `to` on `stream`, in its own write.
async fn passes<S: EventStore>(
    store: &S,
    by: Hearer<'_>,
    stream: StreamRef<'_>,
    (from, to): (u64, u64),
    hearers: &[Hearer<'_>],
) -> Result<Written, StoreError> {
    let marks = [mark(key(by.handler, stream), from, to)];
    let write = Write {
        hearers,
        ..Write::marks(by.handler, &marks)
    };
    store.write(write).await
}

/// `by` failed on an event, in its own write.
async fn failed<S: EventStore>(
    store: &S,
    by: Hearer<'_>,
    failure: &Fails,
    hearers: &[Hearer<'_>],
) -> Result<Written, StoreError> {
    let write = Write {
        failure: Some(failure.failed()),
        hearers,
        ..Write::by(by.handler)
    };
    store.write(write).await
}

/// Every stream open for `by`, each with the sequence after its last open event.
async fn open<S: EventStore>(
    store: &S,
    by: Hearer<'_>,
    hearers: &[Hearer<'_>],
) -> Vec<(Cover, u64)> {
    let open = store.open_streams(by.handler, hearers, None, 1_000).await;
    open.expect("the open streams are read")
}

/// `stream`, open to `next`.
fn to(stream: StreamRef<'_>, next: u64) -> Vec<(Cover, u64)> {
    vec![(stream.to_cover(), next)]
}

/// The sequences of `stream`'s rows, as the store exports them.
async fn rows<S: Export>(store: &S, stream: StreamRef<'_>) -> Vec<u64> {
    let on = stream.to_cover();
    let exported = export_of(store, "the outbox").await.into_iter();
    exported
        .filter_map(|row| match row {
            Exported::Outbox(stream, sequence) if stream == on => Some(sequence),
            _ => None,
        })
        .collect()
}

// ---------------------------------------------------------- rows that come

/// S1 (STORE-KEEP-002, C-1802). Why: an event with no row is one that a crash can keep
/// from its handler for good.
pub async fn an_event_saved_is_open_for_who_has_to_hear_of_it<S: Store>(store: S) {
    let s = main_stream(ACCOUNT, 1);
    recorded(&store, s, (0, 1), &[A]).await.unwrap();
    assert_eq!(open(&store, A, &[A]).await, to(s, 1));
    recorded(&store, s, (1, 2), &[A]).await.unwrap();
    assert_eq!(
        open(&store, A, &[A]).await,
        to(s, 3),
        "two events of one write"
    );
}

/// S2 (STORE-KEEP-002, C-1802). Why: a row whose event was not saved has the next start
/// look for something that never was. The refusal here is of the last thing that a write is
/// judged by; one of the medium's is each store's own to force.
pub async fn a_write_that_is_refused_leaves_no_row<S: Store>(store: S) {
    let (s, other) = (main_stream(ACCOUNT, 1), main_stream(ACCOUNT, 2));
    recorded(&store, other, (0, 1), &[A]).await.unwrap();
    let pages = [page(0, 1), page(1, 1)];
    let stale = [mark(key(ACCOUNT, other), 5, 6)];
    let write = Write {
        marks: &stale,
        hearers: &[A],
        ..Write::append(ACCOUNT, s, 0, &pages)
    };
    let refused = store.write(write).await;
    assert!(matches!(refused, Err(StoreError::PositionMoved { .. })));
    assert_eq!(store.head(s).await.unwrap().next_sequence, 0);
    assert_eq!(
        open(&store, A, &[A]).await,
        to(other, 1),
        "the other's alone"
    );
}

/// S3 (STORE-KEEP-003). Why: the same, for the refusal that happens every day: the
/// stream has grown since it was read.
pub async fn a_write_at_a_stale_length_leaves_no_row<S: Store>(store: S) {
    let s = main_stream(ACCOUNT, 1);
    recorded(&store, s, (0, 1), &[A]).await.unwrap();
    let refused = recorded(&store, s, (0, 2), &[A]).await;
    assert!(matches!(refused, Err(StoreError::Conflict { .. })));
    assert_eq!(open(&store, A, &[A]).await, to(s, 1));
}

/// S4 (BUS-RUN-005). Why: a row that nobody will ever take away is there for good, and
/// every start reads it.
pub async fn an_event_that_nobody_has_to_hear_of_has_no_row<S: Store>(store: S) {
    let (s, unread) = (main_stream(ACCOUNT, 1), main_stream("ledger", 1));
    recorded(&store, unread, (0, 2), &[A]).await.unwrap();
    recorded(&store, s, (0, 2), &[A]).await.unwrap();
    assert_eq!(store.head(unread).await.unwrap().next_sequence, 2);
    // One who follows the ledger from now on finds nothing there.
    let new = Hearer {
        aggregate: "ledger",
        ..C
    };
    assert_eq!(open(&store, C, &[A, new]).await, []);
    assert_eq!(open(&store, A, &[A, new]).await, to(s, 2));
}

/// S15 (C-1548). Why: nothing follows an end, so without a row nobody hears of one that
/// a crash cut off.
pub async fn the_end_of_a_stream_has_a_row<S: Store>(store: S) {
    let s = main_stream(ACCOUNT, 1);
    recorded(&store, s, (0, 1), &[A]).await.unwrap();
    passes(&store, A, s, (0, 1), &[A]).await.unwrap();
    let end = MetaEvent {
        kind: Some(meta_event::Kind::Ended(StreamEnded {})),
    };
    let end = [EventPage {
        body: Some(event_page::Body::MetaEvent(end)),
        ..page(1, 1)
    }];
    let write = Write {
        hearers: &[A],
        ..Write::append(ACCOUNT, s, 1, &end)
    };
    store.write(write).await.unwrap();
    assert_eq!(open(&store, A, &[A]).await, to(s, 2));
}

// ------------------------------------------------------------ rows that go

/// S5 (BUS-RUN-005, STORE-KEEP-002). Why: a row that went with the first of two
/// handlers would leave the second untold.
pub async fn a_row_stays_until_the_last_hearer_is_past_it<S: Store>(store: S) {
    let (s, hearers) = (main_stream(ACCOUNT, 1), [A, B]);
    recorded(&store, s, (0, 1), &hearers).await.unwrap();
    passes(&store, A, s, (0, 1), &hearers).await.unwrap();
    assert_eq!(open(&store, A, &hearers).await, []);
    assert_eq!(open(&store, B, &hearers).await, to(s, 1));
}

/// S6 (the same). Why: gone before the position is saved, the row is missing after a
/// crash between the two; staying after it, the outbox grows with every event.
pub async fn a_row_goes_in_the_write_of_the_last_hearer_or_not_at_all<S: Store>(store: S) {
    let (s, hearers) = (main_stream(ACCOUNT, 1), [A, B]);
    recorded(&store, s, (0, 1), &hearers).await.unwrap();
    passes(&store, A, s, (0, 1), &hearers).await.unwrap();
    let refused = passes(&store, B, s, (3, 4), &hearers).await;
    assert!(matches!(refused, Err(StoreError::PositionMoved { .. })));
    assert_eq!(store.position(key(B.handler, s)).await.unwrap(), 0);
    assert_eq!(
        open(&store, B, &hearers).await,
        to(s, 1),
        "the write failed"
    );
    passes(&store, B, s, (0, 1), &hearers).await.unwrap();
    // One who never had a position there has every row open that is left.
    assert_eq!(open(&store, C, &[A, B, C]).await, []);
}

/// S10 (BUS-RUN-005). Why: a handler that a crash kept from the first event of a stream
/// has no position there, which must not read as "nothing to do".
pub async fn a_hearer_that_never_began_the_stream_keeps_its_rows<S: Store>(store: S) {
    let (s, hearers) = (main_stream(ACCOUNT, 1), [A, B]);
    recorded(&store, s, (0, 3), &hearers).await.unwrap();
    passes(&store, B, s, (0, 3), &hearers).await.unwrap();
    assert_eq!(open(&store, A, &hearers).await, to(s, 3));
    assert_eq!(open(&store, B, &hearers).await, []);
}

/// S11 (BUS-RUN-005). Why: a handler with a start time saves no position for what it
/// passes over, so rows that waited for it there would never go.
pub async fn an_event_before_a_start_time_does_not_wait_for_that_hearer<S: Store>(store: S) {
    let (older, both) = (main_stream(ACCOUNT, 1), main_stream(ACCOUNT, 2));
    let hearers = [
        Hearer {
            from: Some(at(1)),
            ..A
        },
        B,
    ];
    recorded(&store, older, (0, 1), &hearers).await.unwrap();
    recorded(&store, both, (0, 2), &hearers).await.unwrap();
    assert_eq!(open(&store, B, &hearers).await.len(), 2);
    passes(&store, B, older, (0, 1), &hearers).await.unwrap();
    passes(&store, B, both, (0, 2), &hearers).await.unwrap();
    assert_eq!(
        open(&store, A, &hearers).await,
        to(both, 2),
        "it began at 1"
    );
    assert_eq!(
        open(&store, C, &[A, B, C]).await,
        to(both, 2),
        "all rows left"
    );
}

/// S12 (BUS-RUN-005). Why: a handler taken out of the program comes back to no event, so
/// nothing may wait for it.
pub async fn a_handler_that_left_the_program_keeps_no_row<S: Store>(store: S) {
    let s = main_stream(ACCOUNT, 1);
    recorded(&store, s, (0, 1), &[A, B]).await.unwrap();
    assert_eq!(open(&store, C, &[B, C]).await, to(s, 1));
    passes(&store, B, s, (0, 1), &[B]).await.unwrap();
    assert_eq!(open(&store, C, &[B, C]).await, []);
}

/// S7 and S12a (C-1478, C-2476). Why: a start that gave every handler every stream with a
/// row would try dead letters again that nothing waits behind, and find nothing for the
/// others.
pub async fn a_row_is_open_for_no_hearer_that_has_its_event_as_a_dead_letter<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let (s, hearers) = (main_stream(ACCOUNT, 1), [A, B, C]);
    recorded(&store, s, (0, 6), &hearers).await.unwrap();
    passes(&store, A, s, (0, 6), &hearers).await.unwrap();
    passes(&store, B, s, (0, 5), &hearers).await.unwrap();
    failed(&store, B, &fails(s, 5, 1, 1), &hearers)
        .await
        .unwrap();
    passes(&store, C, s, (0, 5), &hearers).await.unwrap();
    assert_eq!(open(&store, A, &hearers).await, []);
    assert_eq!(open(&store, B, &hearers).await, []);
    assert_eq!(open(&store, C, &hearers).await, to(s, 6));
    passes(&store, C, s, (5, 6), &hearers).await.unwrap();
    let new = hears("d");
    assert_eq!(
        open(&store, new, &[A, B, C, new]).await,
        [],
        "the last row is gone"
    );
}

/// S12b (C-2477). Why: a suspension has no rule of its own for rows. A dead letter's
/// event that kept one while its handler is suspended would come back at the start after
/// the resume, though nothing waits behind it.
pub async fn a_dead_letter_of_a_suspended_handler_keeps_no_row<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let suspended = Suspended {
        suspension: Suspension::of_handler(A.handler),
        since: at(1),
    };
    for (n, before) in [(1, true), (2, false)] {
        let s = main_stream(ACCOUNT, n);
        recorded(&store, s, (0, 1), &[A]).await.unwrap();
        assert_eq!(
            open(&store, A, &[A]).await,
            to(s, 1),
            "suspended first: {before}"
        );
        if before {
            store.runtime_store().suspend(&suspended).await.unwrap();
        }
        assert_eq!(
            open(&store, A, &[A]).await,
            to(s, 1),
            "the suspension takes none"
        );
        failed(&store, A, &fails(s, 0, 1, 1), &[A]).await.unwrap();
        store.runtime_store().suspend(&suspended).await.unwrap();
        assert_eq!(open(&store, A, &[A]).await, [], "suspended first: {before}");
        assert_eq!(open(&store, C, &[A, C]).await, [], "no row is left");
        let lifted = store
            .runtime_store()
            .resume_suspension(&suspended.suspension);
        lifted.await.unwrap();
    }
}

/// S8 (C-2468). Why: what waits behind a dead letter needs its rows, or a corrected
/// release never goes on with a quiet stream; the dead letter's own row would have it
/// tried at every start.
pub async fn a_dead_letter_takes_its_own_row_and_none_behind_it<S>(store: S)
where
    S: Store + Export + DeadLetterStore,
{
    let s = main_stream(ACCOUNT, 1);
    recorded(&store, s, (0, 8), &[A]).await.unwrap();
    assert_eq!(rows(&store, s).await, [0, 1, 2, 3, 4, 5, 6, 7]);
    passes(&store, A, s, (0, 5), &[A]).await.unwrap();
    failed(&store, A, &fails(s, 5, 1, 1), &[A]).await.unwrap();
    assert_eq!(rows(&store, s).await, [6, 7]);
    assert_eq!(open(&store, A, &[A]).await, to(s, 8));
}

/// S9 (C-2468). Why: the stream goes on in one write for each event, and stops again at
/// the next one that fails: what is behind that one still waits.
pub async fn a_mended_event_and_the_next_that_fails_leave_the_rows_behind_them<S>(store: S)
where
    S: Store + Export + DeadLetterStore,
{
    let s = main_stream(ACCOUNT, 1);
    recorded(&store, s, (0, 8), &[A]).await.unwrap();
    passes(&store, A, s, (0, 5), &[A]).await.unwrap();
    failed(&store, A, &fails(s, 5, 1, 1), &[A]).await.unwrap();
    passes(&store, A, s, (5, 6), &[A]).await.unwrap();
    assert_eq!(rows(&store, s).await, [6, 7], "5 is handled");
    failed(&store, A, &fails(s, 6, 1, 1), &[A]).await.unwrap();
    assert_eq!(rows(&store, s).await, [7]);
}

/// S13 and S14 (STORE-DELETE-001, C-1548). Why: a deleted stream has no next event, so
/// the delete needs a row of its own; and a row of an event that is gone would have a start
/// look for it.
#[cfg(feature = "purge")]
pub async fn a_purge_takes_the_rows_of_its_events_and_the_tombstone_has_one<S>(store: S)
where
    S: Store + Export + Purge,
{
    let (s, unread) = (main_stream(ACCOUNT, 1), main_stream("ledger", 1));
    recorded(&store, s, (0, 3), &[A]).await.unwrap();
    recorded(&store, unread, (0, 1), &[A]).await.unwrap();
    assert_eq!(rows(&store, s).await, [0, 1, 2]);
    for (stream, head) in [(s, 3), (unread, 1)] {
        let purged = store.purge(stream, head, &deleting(), &[A]).await;
        assert_eq!(purged, Ok(head));
    }
    assert_eq!(rows(&store, s).await, [3]);
    assert_eq!(rows(&store, unread).await, [], "nobody has to hear of it");
    assert_eq!(open(&store, A, &[A]).await, to(s, 4));
    passes(&store, A, s, (0, 4), &[A]).await.unwrap();
    assert_eq!(rows(&store, s).await, []);
}

// ------------------------------------------------------- what is read of it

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
    let hearers = [A, B];
    // The even ones: there is a place between any two of them.
    let first = nth(0);
    recorded(&store, first, (0, 300), &hearers).await.unwrap();
    for n in 1..600 {
        recorded(&store, nth(2 * n), (0, 1), &hearers)
            .await
            .unwrap();
    }
    for n in 0..600 {
        let next = if n == 0 { 300 } else { 1 };
        let passed = passes(&store, B, nth(2 * n), (0, next), &hearers).await;
        passed.unwrap();
    }
    let page = async |after: Option<&Cover>| {
        let after = after.map(|cover| StreamRef::try_from(cover).expect("a stream"));
        let page = store.open_streams(A.handler, &hearers, after, PAGE).await;
        page.expect("a page is read")
    };
    let one = page(None).await;
    // The first is handled, and another begins before the last of this page.
    passes(&store, A, nth(2), (0, 1), &hearers).await.unwrap();
    recorded(&store, nth(3), (0, 1), &hearers).await.unwrap();
    let two = page(one.last().map(|(stream, _)| stream)).await;
    let three = page(two.last().map(|(stream, _)| stream)).await;
    assert_eq!([one.len(), two.len(), three.len()], [PAGE, PAGE, 88]);
    let given: Vec<_> = [one, two, three].concat();
    let all = (0..600).map(|n| (nth(2 * n).to_cover(), if n == 0 { 300 } else { 1 }));
    assert_eq!(given, all.collect::<Vec<_>>(), "by key, each once");
    assert_eq!(
        open(&store, B, &hearers).await,
        to(nth(3), 1),
        "the new one"
    );
}

/// Why: a handler has no position on a stream of an aggregate that it does not follow,
/// which reads as one it has yet to begin. A start would give it what it cannot read.
pub async fn open_streams_are_of_the_aggregates_that_the_handler_follows<S: Store>(store: S) {
    let ledger = Hearer {
        aggregate: "ledger",
        ..B
    };
    let hearers = [A, ledger];
    let (account, booked) = (main_stream(ACCOUNT, 1), main_stream("ledger", 1));
    recorded(&store, account, (0, 1), &hearers).await.unwrap();
    recorded(&store, booked, (0, 1), &hearers).await.unwrap();
    assert_eq!(open(&store, A, &hearers).await, to(account, 1));
    assert_eq!(open(&store, B, &hearers).await, to(booked, 1));
}

/// B19's part of the store (BUS-RUN-005). Why: the write that would have taken the row
/// away never comes once its handler has left the program.
pub async fn clearing_takes_the_rows_that_nobody_needs_and_no_other<S: Store>(store: S) {
    let (done, waits) = (main_stream(ACCOUNT, 1), main_stream(ACCOUNT, 2));
    for s in [done, waits] {
        recorded(&store, s, (0, 1), &[A, B]).await.unwrap();
    }
    passes(&store, B, done, (0, 1), &[A, B]).await.unwrap();
    assert_eq!(
        store.clear_outbox(&[A, B]).await,
        Ok(0),
        "A has yet to hear"
    );
    assert_eq!(store.clear_outbox(&[B]).await, Ok(1));
    assert_eq!(open(&store, C, &[C]).await, to(waits, 1));
    assert_eq!(store.clear_outbox(&[]).await, Ok(1), "nobody is left");
    assert_eq!(open(&store, C, &[C]).await, []);
}

/// S17 (STORE-MOVE-001, C-1210). Why: a moved store goes on where the old one was; an
/// import that made rows would give every handler that is new the whole history.
pub async fn an_import_lands_the_rows_it_is_given_and_makes_none<S>(store: S)
where
    S: Store + Import + Export,
{
    let s = main_stream(ACCOUNT, 1);
    let mut given = page_rows(s, &[page(0, 1), page(1, 1)]);
    given.push(ImportRow::Outbox {
        stream: s.to_cover(),
        sequence: 1,
    });
    let imported = store.import(&given).await.expect("it lands");
    assert_eq!((imported.pages, imported.outbox), (2, 1));
    assert_eq!(rows(&store, s).await, [1]);
}
