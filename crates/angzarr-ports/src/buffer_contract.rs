//! The suite's checks of an ingester's [`Buffer`]: what is taken in, how it leaves, and what
//! is read of it. Sections of [`store_contract!`](crate::store_contract) as any others.

use angzarr_proto::uuid::Uuid;
use angzarr_proto::v1::{Cover, DeliveryOutcome, EventPage, FactPage, ReferenceBook};
use angzarr_proto::Any;

use super::outbox::recorded;
use super::{at, export_of, fails, futures_join, page, Exported, Fails};
use crate::buffer::{fact_of, fact_page, numbered, Buffer, Ids, Line, Place, TakeIn, TakenIn};
use crate::error::StoreError;
use crate::outbox::{Backlog, Hearer};
use crate::runtime_store::Suspension;
use crate::store::{
    DeadLetterStore, EventStore, Export, Import, ImportRow, Mark, Pending, SeenFact, Store, Write,
    Written,
};
use crate::stream::{PositionKey, StreamRef};
use crate::time::{Timestamp, WireTime};

const FEED: &str = "ledger-feed";
const OTHER: &str = "stock-feed";

/// What is taken in here is known from the epoch on, for ever.
const IDS: Ids = Ids {
    at: Timestamp::UNIX_EPOCH,
    forget_before: None,
};

/// `ingester`'s line `n`.
fn line(ingester: &'static str, n: u8) -> StreamRef<'static> {
    StreamRef::main(ingester, Uuid::from_bytes([n; 16]))
}

/// The fact `n`, taken in at [`at`] `n`, as its line holds it but for its number. It has no
/// id, and so is always new.
fn fact(n: u8) -> EventPage {
    let sent = ReferenceBook {
        cover: Some(line("account", n).to_cover()),
        ..ReferenceBook::default()
    };
    let mut meta = page(0, n).meta.expect("a page has its meta");
    meta.recorded_at = Some(WireTime::of(at(u64::from(n))));
    EventPage {
        sequence: None,
        ..fact_page("orders", sent, meta)
    }
}

const DEBITED: &str = "bank.v1.RecordDebited";
const CREDITED: &str = "bank.v1.RecordCredited";

/// The fact with the id `n`, of `type_name`.
fn known(type_name: &str, n: u8) -> EventPage {
    let sent = ReferenceBook {
        cover: Some(line("account", n).to_cover()),
        page: Some(FactPage {
            payload: Some(Any {
                type_url: format!("type.googleapis.com/{type_name}"),
                ..Any::default()
            }),
            fact_id: Some(Uuid::from_bytes([n; 16]).into()),
            ..FactPage::default()
        }),
    };
    let meta = page(0, n).meta.expect("a page has its meta");
    EventPage {
        sequence: None,
        ..fact_page("orders", sent, meta)
    }
}

/// What became of `facts`, handed in on `on` for no feed under `ids`, one letter each: `A`
/// for one taken in, `D` for one known; and that the line got just those taken in.
async fn told<S: Buffer>(store: &S, on: StreamRef<'_>, facts: &[EventPage], ids: Ids) -> String {
    let lines = [Line { stream: on, facts }];
    let taken = store.take_in(TakeIn::Unplaced(&lines), ids).await;
    outcomes(taken.expect("it is taken in"))
}

/// The outcomes of `taken` as [`told`] says them.
fn outcomes(taken: TakenIn) -> String {
    let TakenIn::Saved { touched, outcomes } = taken else {
        panic!("it is saved: {taken:?}");
    };
    let new = outcomes
        .iter()
        .filter(|one| **one == DeliveryOutcome::Applied);
    let landed: usize = touched.iter().map(|line| line.pages.len()).sum();
    assert_eq!(landed, new.count(), "what is new lands: {outcomes:?}");
    let letter = |one: &DeliveryOutcome| match one {
        DeliveryOutcome::Applied => 'A',
        DeliveryOutcome::Duplicate => 'D',
        DeliveryOutcome::Unspecified => '?',
    };
    outcomes.iter().map(letter).collect()
}

fn facts(of: impl IntoIterator<Item = u8>) -> Vec<EventPage> {
    of.into_iter().map(fact).collect()
}

/// `store`'s taking in of the facts `of` on `line`, a feed that is held to stand at `held`
/// and stands at `through` after.
async fn hand_in<S: Buffer>(
    store: &S,
    line: StreamRef<'_>,
    of: impl IntoIterator<Item = u8>,
    (held, through): (Option<&str>, &str),
) -> TakenIn {
    let facts = facts(of);
    let line = Line {
        stream: line,
        facts: &facts,
    };
    let place = Place {
        held: held.map(str::as_bytes),
        through: through.as_bytes(),
    };
    let taken = store.take_in(TakeIn::Feed(line, place), IDS).await;
    taken.unwrap_or_else(|error| panic!("the store takes it: {error}"))
}

/// Each line of `taken` as (stream, first number, the number after its last), its facts
/// being those numbers'.
fn saved(taken: TakenIn) -> Vec<(Cover, u64, u64)> {
    let TakenIn::Saved { touched: lines, .. } = taken else {
        panic!("it is saved: {taken:?}");
    };
    let of = |one: crate::Touched| {
        let named: Vec<u64> = one.pages.iter().map(|page| page.plain_sequence()).collect();
        assert_eq!(named, Vec::from_iter(one.from..one.head), "its facts");
        (one.stream, one.from, one.head)
    };
    lines.into_iter().map(of).collect()
}

/// Where it stands, by one that is refused as moved.
fn stands(taken: TakenIn) -> Option<String> {
    let TakenIn::Moved { stands } = taken else {
        panic!("the feed is held to stand where it does not: {taken:?}");
    };
    text(stands)
}

fn text(place: Option<Vec<u8>>) -> Option<String> {
    place.map(|place| String::from_utf8(place).expect("a check's place is text"))
}

async fn feed_place<S: Buffer>(store: &S, line: StreamRef<'_>) -> Option<String> {
    text(store.feed_place(line).await.expect("the place is read"))
}

/// The numbers and the facts that `line` has from `from` to `to`, and its next number.
async fn read<S: Buffer>(
    store: &S,
    line: StreamRef<'_>,
    (from, to): (u64, Option<u64>),
) -> (Vec<EventPage>, u64) {
    let slice = store.buffered_facts(line, from, to).await;
    let slice = slice.expect("the facts are read");
    (slice.pages, slice.next_sequence)
}

/// The numbers of what `line` holds.
async fn held<S: Buffer>(store: &S, line: StreamRef<'_>) -> Vec<u64> {
    let (facts, _) = read(store, line, (0, None)).await;
    facts.iter().map(EventPage::plain_sequence).collect()
}

/// `ingester`'s lines with a fact in the buffer.
async fn open<S: Buffer>(store: &S, ingester: &str) -> Vec<(Cover, u64)> {
    let open = store.open_lines(ingester, None, usize::MAX).await;
    open.expect("the lines are read")
}

/// `ingester`'s write that its facts on `line` up to `next` are sent, from `expected` on.
async fn sent<S: EventStore>(
    store: &S,
    ingester: &str,
    line: StreamRef<'_>,
    (expected, next): (u64, u64),
) -> Result<Written, StoreError> {
    let marks = [Mark {
        stream: line,
        expected,
        next,
    }];
    let write = Write {
        pending: Pending::Buffer,
        ..Write::marks(ingester, &marks)
    };
    store.write(write).await
}

/// `ingester`'s write that its fact `failed`.
async fn refused<S: EventStore>(store: &S, ingester: &str, failed: &Fails) {
    let write = Write {
        pending: Pending::Buffer,
        failure: Some(failed.failed()),
        ..Write::by(ingester)
    };
    store.write(write).await.expect("the failure is kept");
}

/// That the fact `n`, at `sequence` of `line`, was refused.
fn fails_at(line: StreamRef<'static>, sequence: u64, n: u8) -> Fails {
    let [event] = &numbered(&[fact(n)], sequence)[..] else {
        unreachable!("one fact is numbered");
    };
    Fails {
        event: event.clone(),
        ..fails(line, sequence, 1, n)
    }
}

// ----------------------------------------------------------------- what is taken in

/// Why (BUS-INGEST, C-2518): the facts and the place land together, or a crash between them
/// loses the facts or doubles them. And a line's numbers are what the ingester's position on it
/// counts: numbered from 0 again once it is empty, a new fact would count as sent.
pub async fn facts_land_with_their_feeds_place_numbered_on<S: Store + Buffer>(store: S) {
    let s = line(FEED, 1);
    assert_eq!(feed_place(&store, s).await, None);
    let taken = hand_in(&store, s, [1, 2], (None, "p1")).await;
    assert_eq!(saved(taken), [(s.to_cover(), 0, 2)]);
    assert_eq!(feed_place(&store, s).await.as_deref(), Some("p1"));
    let given = numbered(&facts([1, 2]), 0);
    assert_eq!(read(&store, s, (0, None)).await, (given, 2));
    sent(&store, FEED, s, (0, 2)).await.unwrap();
    assert_eq!(read(&store, s, (0, None)).await, (vec![], 2));
    let taken = hand_in(&store, s, [3, 4, 5], (Some("p1"), "p2")).await;
    assert_eq!(saved(taken), [(s.to_cover(), 2, 5)]);
    let given = numbered(&facts([3, 4, 5]), 2);
    assert_eq!(read(&store, s, (0, None)).await, (given.clone(), 5));
    assert_eq!(
        read(&store, s, (3, Some(4))).await,
        (given[1..2].to_vec(), 5)
    );
    let other = hand_in(&store, line(FEED, 2), [6], (None, "p1")).await;
    assert_eq!(saved(other), [(line(FEED, 2).to_cover(), 0, 1)]);
}

/// Why (C-2518): of two copies that read one feed from one place, the later has to go on from
/// where the first left it. Its facts taken all the same would be sent twice, and its place
/// taken alone would lose what lies between.
pub async fn a_feed_that_stands_elsewhere_takes_nothing_and_says_where<S>(store: S)
where
    S: Store + Buffer,
{
    let s = line(FEED, 1);
    assert_eq!(
        stands(hand_in(&store, s, [1], (Some("p0"), "p1")).await),
        None
    );
    assert_eq!(read(&store, s, (0, None)).await, (vec![], 0));
    saved(hand_in(&store, s, [1], (None, "p1")).await);
    for held_at in [None, Some("p0"), Some("P1"), Some("")] {
        let moved = hand_in(&store, s, [2], (held_at, "p2")).await;
        assert_eq!(stands(moved).as_deref(), Some("p1"), "held at {held_at:?}");
    }
    assert_eq!(feed_place(&store, s).await.as_deref(), Some("p1"));
    let given = numbered(&facts([1]), 0);
    assert_eq!(read(&store, s, (0, None)).await, (given, 1));
}

/// Why (C-2518): a stretch of a feed may hold nothing for anybody. Its place refused, the
/// feed would be read from there for ever; and a place may be of no byte, which is not none.
pub async fn a_feeds_place_moves_with_no_fact<S: Store + Buffer>(store: S) {
    let s = line(FEED, 1);
    assert_eq!(saved(hand_in(&store, s, [], (None, "")).await), []);
    assert_eq!(feed_place(&store, s).await.as_deref(), Some(""));
    assert_eq!(open(&store, FEED).await, []);
    assert_eq!(saved(hand_in(&store, s, [], (Some(""), "p1")).await), []);
    let taken = hand_in(&store, s, [1], (Some("p1"), "p2")).await;
    assert_eq!(saved(taken), [(s.to_cover(), 0, 1)]);
}

/// Why (C-2519): a source that keeps its own place hands in facts for several targets at
/// once. Each target's are in order among themselves, and none is saved without the rest,
/// for the source hands all of them in again.
pub async fn facts_of_no_feed_are_numbered_by_their_lines<S: Store + Buffer>(store: S) {
    let (one, two) = (line(FEED, 1), line(FEED, 2));
    let (first, second) = (facts([1, 2]), facts([3]));
    let lines = [
        Line {
            stream: two,
            facts: &first,
        },
        Line {
            stream: one,
            facts: &second,
        },
    ];
    let taken = store.take_in(TakeIn::Unplaced(&lines), IDS).await.unwrap();
    let on = |s: StreamRef<'_>, from, head| (s.to_cover(), from, head);
    assert_eq!(saved(taken), [on(two, 0, 2), on(one, 0, 1)], "as handed in");
    let taken = store
        .take_in(TakeIn::Unplaced(&lines[..1]), IDS)
        .await
        .unwrap();
    assert_eq!(saved(taken), [on(two, 2, 4)]);
    assert_eq!(feed_place(&store, two).await, None);
    let nothing = store.take_in(TakeIn::Unplaced(&[]), IDS).await.unwrap();
    assert_eq!(saved(nothing), []);
}

/// Why (ruling 747, BUS-INGEST): a fact is the ingester's to send, and nobody's event. One
/// in a log would be handed to handlers, read as a stream and kept for good.
pub async fn a_fact_in_the_buffer_is_no_event<S: Store + Buffer>(store: S) {
    let s = line(FEED, 1);
    saved(hand_in(&store, s, [1, 2], (None, "p1")).await);
    let read = store.read(s, 0, None).await.unwrap();
    assert_eq!((read.pages, read.next_sequence), (vec![], 0));
    assert_eq!(store.covers(FEED).await, Ok(vec![]));
    assert_eq!(store.open_streams(FEED, None, 9).await, Ok(vec![]));
    assert_eq!(store.waiting(s, FEED, 0, 9).await, Ok(vec![]));
}

// ------------------------------------------------------------------- how it leaves

/// Why (ruling 747): what was sent is purged in the write that says so. Gone before, a crash
/// loses it; left behind, the buffer grows for ever. And a write that another copy was
/// quicker than says nothing of what is there.
pub async fn a_fact_sent_goes_in_the_write_of_the_position<S: Store + Buffer>(store: S) {
    let (s, other) = (line(FEED, 1), line(FEED, 2));
    saved(hand_in(&store, s, [1, 2, 3], (None, "p1")).await);
    saved(hand_in(&store, other, [4], (None, "p1")).await);
    saved(hand_in(&store, line(OTHER, 1), [5], (None, "p1")).await);
    sent(&store, FEED, s, (0, 2)).await.unwrap();
    assert_eq!(held(&store, s).await, [2]);
    let late = sent(&store, FEED, s, (0, 3)).await;
    assert_eq!(late, Err(StoreError::position_moved(FEED, s, 0, 2)));
    assert_eq!(held(&store, s).await, [2]);
    sent(&store, FEED, s, (2, 3)).await.unwrap();
    assert_eq!(held(&store, s).await, []);
    let key = PositionKey {
        handler: FEED,
        stream: s,
    };
    assert_eq!(store.position(key).await, Ok(3));
    assert_eq!(held(&store, other).await, [0], "another line's");
    assert_eq!(
        held(&store, line(OTHER, 1)).await,
        [0],
        "another ingester's"
    );
}

/// Why (ruling 747): one write says one of the two tables. A handler's step that took a fact,
/// or an ingester's that took an event's entry, would lose what somebody waits for; and
/// nobody takes a fact from an ingester's buffer but itself.
pub async fn a_write_takes_from_the_buffer_only_where_it_says_so<S>(store: S)
where
    S: Store + Buffer,
{
    let s = line(FEED, 1);
    let hearers = [Hearer {
        name: FEED,
        aggregate: FEED,
    }];
    recorded(&store, s, (0, 2), &hearers).await.unwrap();
    saved(hand_in(&store, s, [1, 2], (None, "p1")).await);
    let marks = [Mark {
        stream: s,
        expected: 0,
        next: 1,
    }];
    store.write(Write::marks(FEED, &marks)).await.unwrap();
    assert_eq!(held(&store, s).await, [0, 1]);
    assert_eq!(store.waiting(s, FEED, 0, 9).await, Ok(vec![1]));
    sent(&store, FEED, s, (1, 2)).await.unwrap();
    assert_eq!(held(&store, s).await, []);
    assert_eq!(store.waiting(s, FEED, 0, 9).await, Ok(vec![1]));
    saved(hand_in(&store, s, [3], (Some("p1"), "p2")).await);
    sent(&store, OTHER, s, (0, 3)).await.unwrap();
    assert_eq!(held(&store, s).await, [2], "it is not theirs");
}

/// Why (C-2509): the one copy of a refused fact is its dead letter's. Left in the buffer too,
/// it is handed out at every start; and out of sight for its reader, it could never be sent
/// again from where it is.
pub async fn a_fact_refused_is_in_its_dead_letter_alone_and_is_read_there<S>(store: S)
where
    S: Store + Buffer + DeadLetterStore,
{
    let s = line(FEED, 1);
    saved(hand_in(&store, s, [1, 2, 3], (None, "p1")).await);
    let failed = fails_at(s, 0, 1);
    refused(&store, FEED, &failed).await;
    let letters = store.letters(Some(FEED), None, None, 9).await.unwrap();
    let [letter] = &letters[..] else {
        panic!("one dead letter: {letters:?}");
    };
    let feed = fact_of(&letter.event).map(|kept| kept.feed);
    assert_eq!(feed.as_deref(), Some("orders"), "what was handed in");
    let given = numbered(&facts([1, 2, 3]), 0);
    assert_eq!(read(&store, s, (0, None)).await, (given.clone(), 3));
    assert_eq!(read(&store, s, (1, None)).await, (given[1..].to_vec(), 3));
    assert_eq!(
        read(&store, s, (0, Some(1))).await,
        (given[..1].to_vec(), 3)
    );
    assert_eq!(open(&store, FEED).await, [(s.to_cover(), 3)]);
    let waits = backlog(&store, FEED).await;
    assert_eq!((waits.entries, waits.dead_letters), (2, 1));
    // The two behind it went; nothing of it is a row of the buffer.
    let taken = [(s, 1..3)];
    let write = Write {
        pending: Pending::Buffer,
        taken: &taken,
        ..Write::by(FEED)
    };
    store.write(write).await.unwrap();
    assert_eq!(open(&store, FEED).await, []);
    assert_eq!(held(&store, s).await, [0]);
    sent(&store, FEED, s, (0, 3)).await.unwrap();
    assert_eq!(held(&store, s).await, [], "its dead letter went too");
}

/// Why (rulings 748 and 750): a fact for a stream that is over is a dead letter at once and
/// its line goes on. It has to be found again there, long after the line is past it.
pub async fn a_fact_left_behind_is_read_at_its_place<S>(store: S)
where
    S: Store + Buffer + DeadLetterStore,
{
    let s = line(FEED, 1);
    saved(hand_in(&store, s, [1, 2], (None, "p1")).await);
    let failed = fails_at(s, 0, 1).behind();
    let marks = [Mark {
        stream: s,
        expected: 0,
        next: 1,
    }];
    let write = Write {
        pending: Pending::Buffer,
        marks: &marks,
        failure: Some(failed.failed()),
        ..Write::by(FEED)
    };
    store.write(write).await.unwrap();
    assert_eq!(held(&store, s).await, [0, 1]);
    assert_eq!(open(&store, FEED).await, [(s.to_cover(), 2)]);
    sent(&store, FEED, s, (1, 2)).await.unwrap();
    assert_eq!(held(&store, s).await, [0]);
    assert_eq!(open(&store, FEED).await, []);
}

// ----------------------------------------------------------------- what is read of it

/// Why (BUS-RUN-006): a start takes up what waits, page by page. A line that is skipped is
/// never sent, one of another ingester's is sent by whoever may not, and one with nothing to
/// send has every start read it.
pub async fn an_ingesters_open_lines_come_page_by_page<S: Store + Buffer>(store: S) {
    for n in [3, 1, 5, 2, 4] {
        saved(hand_in(&store, line(FEED, n), [1, 2], (None, "p1")).await);
    }
    saved(hand_in(&store, line(OTHER, 1), [1], (None, "p1")).await);
    sent(&store, FEED, line(FEED, 2), (0, 2)).await.unwrap();
    sent(&store, FEED, line(FEED, 3), (0, 1)).await.unwrap();
    let page = async |after| {
        let page = store.open_lines(FEED, after, 2).await;
        page.expect("a page is read")
    };
    let on = |n| (line(FEED, n).to_cover(), 2);
    assert_eq!(page(None).await, [on(1), on(3)]);
    assert_eq!(page(Some(line(FEED, 3))).await, [on(4), on(5)]);
    assert_eq!(page(Some(line(FEED, 5))).await, []);
}

/// `ingester`'s backlog.
async fn backlog<S: Buffer>(store: &S, ingester: &str) -> Backlog {
    let backlog = store.buffer_backlog(&[ingester]).await;
    let backlog = backlog.expect("it is read");
    let [one] = &backlog[..] else {
        panic!("one answer for {ingester}: {backlog:?}");
    };
    one.clone()
}

/// Why (MANAGE-MEASURE-003): a target that is away for a day is seen by what waits for it,
/// and since when.
pub async fn the_buffers_backlog_is_each_ingesters_facts_and_the_oldest<S>(store: S)
where
    S: Store + Buffer,
{
    saved(hand_in(&store, line(FEED, 1), [7, 5, 6], (None, "p1")).await);
    saved(hand_in(&store, line(FEED, 2), [8], (None, "p1")).await);
    let owes = |hearer: &str, entries, oldest: Option<u64>| Backlog {
        hearer: hearer.to_string(),
        entries,
        oldest: oldest.map(at),
        ..Backlog::default()
    };
    let asked = store.buffer_backlog(&[OTHER, FEED]).await;
    let all = [owes(OTHER, 0, None), owes(FEED, 4, Some(5))];
    assert_eq!(asked.expect("it is read"), all, "one answer each, as asked");
    assert_eq!(store.buffer_backlog(&[]).await, Ok(vec![]));
    sent(&store, FEED, line(FEED, 1), (0, 3)).await.unwrap();
    assert_eq!(backlog(&store, FEED).await, owes(FEED, 1, Some(8)));
}

/// Why (C-2518): two copies read one feed at one place at one time, and both hand in. Of
/// them one lands, whichever; both would send every fact twice.
pub async fn two_copies_handing_in_at_one_place_land_one<S>((a, b): (S, S))
where
    S: Store + Buffer,
{
    let s = line(FEED, 1);
    let mut held_at: Option<String> = None;
    for turn in 0..8u8 {
        let through = format!("p{turn}");
        let at = (held_at.as_deref(), through.as_str());
        let (one, two) = futures_join(hand_in(&a, s, [1, 2], at), hand_in(&b, s, [3], at)).await;
        let landed = [&one, &two];
        let landed = landed.map(|taken| matches!(taken, TakenIn::Saved { .. }));
        assert_eq!(landed.iter().filter(|landed| **landed).count(), 1);
        held_at = Some(through);
    }
    let (facts, next) = read(&a, s, (0, None)).await;
    let numbers: Vec<u64> = facts.iter().map(EventPage::plain_sequence).collect();
    assert_eq!(numbers, Vec::from_iter(0..next), "none is missing");
}

/// Why (C-2519): two copies of a source of no feed hand in facts for one target at one time.
/// Both land, each under numbers of its own: under one, one of them would be lost.
pub async fn two_copies_handing_in_of_no_feed_land_both<S>((a, b): (S, S))
where
    S: Store + Buffer,
{
    let s = line(FEED, 1);
    let (first, second) = (facts([1, 2]), facts([3]));
    let of = |facts| [Line { stream: s, facts }];
    let (first, second) = (of(&first), of(&second));
    for _ in 0..8 {
        let (one, two) = futures_join(
            a.take_in(TakeIn::Unplaced(&first), IDS),
            b.take_in(TakeIn::Unplaced(&second), IDS),
        )
        .await;
        saved(one.expect("it lands"));
        saved(two.expect("it lands"));
    }
    assert_eq!(held(&a, s).await, Vec::from_iter(0..24));
}

// ----------------------------------------------------------------- what is known

/// Why (C-2590, C-2594; ruling 785): a record that its source tells again would be recorded
/// again wherever its stream is another, for no aggregate knows another's. It is known by
/// its id alone, whatever its type, as an aggregate knows it: were two types two facts, both
/// would be confirmed, and the second be dropped in the stream that they share. Another
/// ingester's are new to it. Its feed's place moves on, or the source would
/// tell it for ever.
pub async fn a_fact_that_is_known_is_confirmed_and_not_taken_in_again<S: Store + Buffer>(store: S) {
    let (s, other) = (line(FEED, 1), line(FEED, 2));
    let one = |n| known(DEBITED, n);
    assert_eq!(told(&store, s, &[one(1), one(2)], IDS).await, "AA");
    sent(&store, FEED, s, (0, 2)).await.unwrap();
    assert_eq!(told(&store, s, &[one(1), one(3), one(2)], IDS).await, "DAD");
    assert_eq!(held(&store, s).await, [2], "numbered on without a gap");
    assert_eq!(told(&store, other, &[one(1)], IDS).await, "D");
    assert_eq!(told(&store, other, &[one(4), one(4)], IDS).await, "AD");
    let two = [known(DEBITED, 5), known(CREDITED, 5)];
    assert_eq!(told(&store, other, &two, IDS).await, "AD", "two types");
    let other_type = [known(CREDITED, 1)];
    assert_eq!(told(&store, s, &other_type, IDS).await, "D", "a type later");
    assert_eq!(told(&store, line(OTHER, 1), &[one(1)], IDS).await, "A");
    let feed = line(FEED, 3);
    let known = [one(1)];
    let again = Line {
        stream: feed,
        facts: &known,
    };
    let place = Place {
        held: None,
        through: b"p1",
    };
    let taken = store.take_in(TakeIn::Feed(again, place), IDS).await;
    assert_eq!(outcomes(taken.unwrap()), "D");
    assert_eq!(feed_place(&store, feed).await.as_deref(), Some("p1"));
    assert_eq!(read(&store, feed, (0, None)).await, (vec![], 0));
}

/// Why: a copy that hands in at a place that has moved has saved nothing. Were its facts
/// known from then on, it would hand them in where the feed stands, and lose them.
pub async fn a_feed_that_moved_learns_nothing<S: Store + Buffer>(store: S) {
    let s = line(FEED, 1);
    saved(hand_in(&store, s, [], (None, "p1")).await);
    let facts = [known(DEBITED, 1)];
    let line = Line {
        stream: s,
        facts: &facts,
    };
    let at = |held: Option<&'static [u8]>| Place {
        held,
        through: b"p2",
    };
    let moved = store.take_in(TakeIn::Feed(line, at(None)), IDS).await;
    assert_eq!(stands(moved.unwrap()).as_deref(), Some("p1"));
    let taken = store.take_in(TakeIn::Feed(line, at(Some(b"p1"))), IDS);
    assert_eq!(outcomes(taken.await.unwrap()), "A");
}

/// Why (C-2592): an id can say something of a person, and a table that only grows fills the
/// disk. What is not older than it may be stays, or the source's repeat is recorded twice.
pub async fn what_is_known_goes_once_it_is_old<S: Store + Buffer>(store: S) {
    let s = line(FEED, 1);
    let one = |n| [known(DEBITED, n)];
    let on = |day, forget_before: Option<u64>| Ids {
        at: at(day),
        forget_before: forget_before.map(at),
    };
    assert_eq!(told(&store, s, &one(1), on(1, None)).await, "A");
    assert_eq!(told(&store, s, &one(2), on(2, None)).await, "A");
    assert_eq!(
        told(&store, line(OTHER, 1), &one(1), on(1, None)).await,
        "A"
    );
    assert_eq!(told(&store, s, &one(3), on(3, None)).await, "A");
    assert_eq!(told(&store, s, &one(1), on(3, None)).await, "D", "for ever");
    assert_eq!(told(&store, s, &one(4), on(4, Some(2))).await, "A");
    assert_eq!(told(&store, s, &one(2), on(4, None)).await, "D");
    assert_eq!(told(&store, s, &one(1), on(4, None)).await, "A", "gone");
    assert_eq!(
        told(&store, line(OTHER, 1), &one(1), on(4, None)).await,
        "D"
    );
}

/// Why (C-2593): whoever throws a fact's dead letter out has the source send the record again,
/// corrected; it would be told that it is there already, and lost. Until then it is, and
/// after its dead letter went for it was recorded: it would be recorded once more.
pub async fn a_fact_whose_dead_letter_is_thrown_out_is_new_again<S>(store: S)
where
    S: Store + Buffer + DeadLetterStore,
{
    let (s, other) = (line(FEED, 1), line(FEED, 2));
    let facts = [known(DEBITED, 1), known(DEBITED, 2)];
    assert_eq!(told(&store, s, &facts, IDS).await, "AA");
    let failed = Fails {
        event: numbered(&facts, 0)[0].clone(),
        ..fails(s, 0, 1, 1)
    };
    for (forgets, then) in [(false, "DD"), (true, "AD")] {
        refused(&store, FEED, &failed).await;
        assert_eq!(told(&store, other, &facts, IDS).await, "DD");
        let letters = store.letters(Some(FEED), None, None, 9).await.unwrap();
        assert_eq!(store.discard(letters[0].id, forgets).await, Ok(true));
        assert_eq!(told(&store, other, &facts, IDS).await, then, "{forgets}");
    }
}

/// Why (C-2591): a webhook's sender that waits too long sends again while the first is still
/// being saved, to another copy perhaps. Each on a line of its own, as for two streams.
pub async fn two_copies_handing_in_one_fact_take_it_in_once<S>((a, b): (S, S))
where
    S: Store + Buffer,
{
    for n in 1..9 {
        let facts = [known(DEBITED, n), known(CREDITED, 100 + n)];
        let turned = [facts[1].clone(), facts[0].clone()];
        let (one, two) = futures_join(
            told(&a, line(FEED, 1), &facts, IDS),
            told(&b, line(FEED, 2), &turned, IDS),
        )
        .await;
        let both = [one, two].concat();
        assert_eq!(both.matches('A').count(), 2, "each once: {both}");
    }
}

// ------------------------------------------------------------------- a store moved

fn feed_row(line: StreamRef<'_>, next: u64, place: Option<&str>) -> ImportRow {
    ImportRow::Feed {
        stream: line.to_cover(),
        next,
        place: place.map(|place| place.as_bytes().to_vec()),
    }
}

fn fact_rows(line: StreamRef<'_>, facts: &[EventPage]) -> Vec<ImportRow> {
    let row = |fact: &EventPage| ImportRow::Fact {
        stream: line.to_cover(),
        page: Box::new(fact.clone()),
    };
    facts.iter().map(row).collect()
}

/// That the ingester knows the fact `n` since [`at`] `n`.
fn seen(n: u8) -> SeenFact {
    SeenFact {
        ingester: FEED.to_string(),
        fact: Uuid::from_bytes([n; 16]),
        at: at(u64::from(n)),
    }
}

/// Why (STORE-MOVE-001): a store moved without its buffer loses every fact that waits, and
/// one without a feed's place has the whole feed read and sent again; and one that does not
/// know what came in takes the source's repeats in.
pub async fn an_export_has_the_facts_that_wait_and_where_the_feeds_stand<S>(store: S)
where
    S: Store + Buffer + Export,
{
    let (feed, target) = (line(FEED, 1), line(FEED, 2));
    saved(hand_in(&store, feed, [1, 2, 3], (None, "p1")).await);
    sent(&store, FEED, feed, (0, 1)).await.unwrap();
    let own = facts([4]);
    let lines = [Line {
        stream: target,
        facts: &own,
    }];
    store.take_in(TakeIn::Unplaced(&lines), IDS).await.unwrap();
    let ids = Ids { at: at(7), ..IDS };
    let known = [known(DEBITED, 7)];
    assert_eq!(told(&store, target, &known, ids).await, "A");
    sent(&store, FEED, target, (0, 2)).await.unwrap();
    assert_eq!(export_of(&store, "what is moved").await, moved());
}

/// What a store holds of two lines: one of a feed that sent its first fact of three, and one
/// of none, which sent all.
fn moved() -> Vec<Exported> {
    let (feed, target) = (line(FEED, 1), line(FEED, 2));
    let waiting = numbered(&facts([2, 3]), 1);
    vec![
        Exported::Position(feed.to_cover(), FEED.to_string(), 1),
        Exported::Feed(feed.to_cover(), 3, Some("p1".into())),
        Exported::Fact(feed.to_cover(), Box::new(waiting[0].clone())),
        Exported::Fact(feed.to_cover(), Box::new(waiting[1].clone())),
        Exported::Position(target.to_cover(), FEED.to_string(), 2),
        Exported::Feed(target.to_cover(), 2, None),
        Exported::SeenFact(seen(7)),
    ]
}

/// Why (STORE-MOVE-001): as above; and the numbers go on where they were, or the new store
/// would give a fact the number of one that its ingester's position is past.
pub async fn an_imported_buffer_goes_on_where_it_was<S>(store: S)
where
    S: Store + Buffer + Import + Export,
{
    let (feed, target) = (line(FEED, 1), line(FEED, 2));
    let mut rows = vec![ImportRow::SeenFact(seen(7))];
    rows.extend(fact_rows(feed, &numbered(&facts([2, 3]), 1)));
    let sent = |line: StreamRef<'_>, next| ImportRow::Position {
        stream: line.to_cover(),
        handler: FEED.to_string(),
        next,
    };
    rows.extend([sent(feed, 1), sent(target, 2)]);
    rows.extend([feed_row(feed, 3, Some("p1")), feed_row(target, 2, None)]);
    let imported = store.import(&rows).await.expect("it lands");
    let landed = (imported.feeds, imported.facts, imported.seen_facts);
    assert_eq!((imported.streams, landed), (2, (2, 2, 1)));
    assert_eq!(export_of(&store, "what came").await, moved());
    let taken = hand_in(&store, feed, [5], (Some("p1"), "p2")).await;
    assert_eq!(saved(taken), [(feed.to_cover(), 3, 4)], "it goes on");
    let again = [known(DEBITED, 7)];
    assert_eq!(told(&store, target, &again, IDS).await, "D");
}

/// Why (STORE-MOVE-001): a file that has a fact twice, or one that its line never numbered,
/// is no store's: the line would give its number to another fact.
pub async fn an_import_refuses_a_fact_twice_or_that_its_line_never_had<S>(store: S)
where
    S: Store + Buffer + Import + Export,
{
    let s = line(FEED, 1);
    let one = |sequence| fact_rows(s, &numbered(&facts([1]), sequence));
    let rows = |more: Vec<Vec<ImportRow>>| more.concat();
    let feed = || vec![feed_row(s, 2, Some("p1"))];
    let duplicate = StoreError::import_duplicate_row;
    for (rows, refused) in [
        (rows(vec![feed(), feed()]), duplicate(s, "feed", "")),
        (
            rows(vec![feed(), one(1), one(1)]),
            duplicate(s, "fact", "1"),
        ),
        (
            rows(vec![feed(), one(0), one(2)]),
            StoreError::discontinuous(s, 2, 2),
        ),
        (one(0), StoreError::discontinuous(s, 0, 0)),
        (
            vec![ImportRow::SeenFact(seen(7)), ImportRow::SeenFact(seen(7))],
            StoreError::import_duplicate_row(
                Suspension::of_aggregate(FEED, FEED).scope(),
                "seen-fact",
                "07070707-0707-0707-0707-070707070707",
            ),
        ),
    ] {
        assert_eq!(store.import(&rows).await, Err(refused));
        assert!(export_of(&store, "nothing landed").await.is_empty());
    }
}

/// Why (STORE-MOVE-001): an import into a store that is in use would take its feeds back.
pub async fn an_import_into_a_store_holding_only_a_feed_is_refused<S>(store: S)
where
    S: Store + Buffer + Import,
{
    saved(hand_in(&store, line(FEED, 1), [], (None, "p1")).await);
    let rows = [feed_row(line(FEED, 2), 0, None)];
    let refused = store.import(&rows).await;
    assert_eq!(refused, Err(StoreError::ImportTargetNotEmpty));
}
