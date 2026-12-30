//! What the ports' suite cannot force of an ingester's buffer here: a statement that
//! Postgres itself refuses in the middle of a write, and what the calls cost. Two copies on
//! one feed are in `races.rs`.

use angzarr_ports::angzarr_proto::v1::{
    DeliveryOutcome, EventMeta, EventPage, FactPage, ReferenceBook,
};
use angzarr_ports::buffer::{fact_page, Buffer, Ids, Line, Place, TakeIn, TakenIn};
use angzarr_ports::contract::{main_stream, mark, page};
use angzarr_ports::{
    EventStore, Pending, PositionKey, PositionStore, StoreError, Timestamp, Uuid, Write,
};
use angzarr_store_postgres::PostgresStore;

use crate::server::Database;

const FEED: &str = "feeder";

const IDS: Ids = Ids {
    at: Timestamp::UNIX_EPOCH,
    forget_before: None,
};

/// `n` facts of the feed, handed in at `held`, which it stands `through` with.
pub(crate) async fn hands_in(
    store: &PostgresStore,
    n: usize,
    (held, through): (Option<&str>, &str),
) -> Result<TakenIn, StoreError> {
    let facts: Vec<_> = (0..n).map(|_| page(0, 1)).collect();
    let line = Line {
        stream: main_stream(FEED, 1),
        facts: &facts,
    };
    let place = Place {
        held: held.map(str::as_bytes),
        through: through.as_bytes(),
    };
    store.take_in(TakeIn::Feed(line, place), IDS).await
}

/// The position of the ingester moved past the feed's first `next` facts, which go.
async fn sends(store: &PostgresStore, (expected, next): (u64, u64)) -> Result<(), StoreError> {
    let key = PositionKey {
        handler: FEED,
        stream: main_stream(FEED, 1),
    };
    let marks = [mark(key, expected, next)];
    let write = Write {
        pending: Pending::Buffer,
        ..Write::marks(FEED, &marks)
    };
    store.write(write).await.map(drop)
}

/// Where the feed stands, the numbers of its facts that wait, and the position.
pub(crate) async fn stands(store: &PostgresStore) -> (Option<String>, Vec<u64>, u64) {
    let line = main_stream(FEED, 1);
    let place = store.feed_place(line).await.expect("read");
    let waits = store.buffered_facts(line, 0, None).await.expect("read");
    let key = PositionKey {
        handler: FEED,
        stream: line,
    };
    (
        place.map(|place| String::from_utf8(place).expect("a text")),
        waits
            .pages
            .iter()
            .map(|fact| fact.plain_sequence())
            .collect(),
        store.position(key).await.expect("read"),
    )
}

/// The facts `of`, each an id's, handed in on `line` for no feed.
pub(crate) async fn tells<const N: usize>(
    store: &PostgresStore,
    line: u8,
    of: [u8; N],
) -> Result<TakenIn, StoreError> {
    tells_lines(store, [(line, of)]).await
}

/// The facts of each of `lines`, as [`tells`] has them, handed in in one call.
pub(crate) async fn tells_lines<const L: usize, const N: usize>(
    store: &PostgresStore,
    lines: [(u8, [u8; N]); L],
) -> Result<TakenIn, StoreError> {
    let lines = lines.map(|(line, of)| (line, of.map(told)));
    let lines = lines.each_ref().map(|(line, facts)| Line {
        stream: main_stream(FEED, *line),
        facts,
    });
    store.take_in(TakeIn::Unplaced(&lines), IDS).await
}

/// The fact with the id `n`.
fn told(n: u8) -> EventPage {
    let fact = ReferenceBook {
        page: Some(FactPage {
            fact_id: Some(Uuid::from_bytes([n; 16]).into()),
            ..FactPage::default()
        }),
        ..ReferenceBook::default()
    };
    fact_page("", fact, EventMeta::default())
}

/// What became of each fact.
pub(crate) fn outcomes(taken: Result<TakenIn, StoreError>) -> Vec<DeliveryOutcome> {
    match taken {
        Ok(TakenIn::Saved { outcomes, .. }) => outcomes,
        other => panic!("they are taken in: {other:?}"),
    }
}

/// `store`'s database, which refuses `what` from now on, as `asked`.
async fn refuses(database: &Database, what: &'static str) {
    database
        .run(
            "CREATE FUNCTION refuses() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN RAISE EXCEPTION 'refused here'; END $$",
        )
        .await;
    database.run(what).await;
}

/// INGEST-TAKE-001. Why: a place that moves without its facts loses them, for the feed is never read
/// there again; and facts without their place come twice. Postgres refuses at each
/// statement of the write in turn, and the same is then handed in again.
#[tokio::test]
async fn facts_and_their_feeds_place_land_together_or_not_at_all() {
    for (refusal, mended) in [
        (
            "CREATE TRIGGER refuse BEFORE INSERT ON feeds \
             FOR EACH ROW EXECUTE FUNCTION refuses()",
            "DROP TRIGGER refuse ON feeds",
        ),
        (
            "CREATE TRIGGER refuse BEFORE INSERT ON buffered_facts \
             FOR EACH ROW EXECUTE FUNCTION refuses()",
            "DROP TRIGGER refuse ON buffered_facts",
        ),
    ] {
        let database = Database::new().await;
        let store = database.open().await;
        refuses(&database, refusal).await;
        let refused = hands_in(&store, 2, (None, "p1")).await;
        assert!(refused.is_err(), "{refusal}: {refused:?}");
        assert_eq!(stands(&store).await, (None, vec![], 0), "{refusal}");
        database.run(mended).await;
        hands_in(&store, 2, (None, "p1")).await.expect("lands");
        let p1 = Some("p1".to_string());
        assert_eq!(stands(&store).await, (p1, vec![0, 1], 0), "{refusal}");
    }
}

/// C-1298. Why: a fact that goes while the position stays is lost to a crash, and one that
/// stays behind a position is never sent, and never goes. Postgres refuses at each
/// statement of the write that says it was sent.
#[tokio::test]
async fn a_fact_goes_with_the_position_or_neither_does() {
    for (refusal, mended) in [
        (
            "CREATE TRIGGER refuse BEFORE INSERT ON positions \
             FOR EACH ROW EXECUTE FUNCTION refuses()",
            "DROP TRIGGER refuse ON positions",
        ),
        (
            "CREATE TRIGGER refuse BEFORE DELETE ON buffered_facts \
             FOR EACH ROW EXECUTE FUNCTION refuses()",
            "DROP TRIGGER refuse ON buffered_facts",
        ),
    ] {
        let database = Database::new().await;
        let store = database.open().await;
        hands_in(&store, 2, (None, "p1")).await.expect("lands");
        refuses(&database, refusal).await;
        let refused = sends(&store, (0, 1)).await;
        assert!(refused.is_err(), "{refusal}: {refused:?}");
        let p1 = || Some("p1".to_string());
        assert_eq!(stands(&store).await, (p1(), vec![0, 1], 0), "{refusal}");
        database.run(mended).await;
        sends(&store, (0, 1)).await.expect("lands");
        assert_eq!(stands(&store).await, (p1(), vec![1], 1), "{refusal}");
    }
}

/// Why: every call of an ingester pays for its save in statements, each a round trip to the
/// server, and every fact for its removal: two facts of no feed with their ids, the same again,
/// a feed's hundred, a call for a feed that stands elsewhere, and what was sent. One more would be paid by every fact.
#[tokio::test]
async fn taking_in_and_sending_cost_these_statements() {
    let store = Database::new().await.open().await;
    let mut trips = Vec::new();
    let mut before = store.round_trips();
    let mut paid = |now| trips.push(now - std::mem::replace(&mut before, now));
    tells(&store, 1, [1, 2]).await.expect("taken in");
    paid(store.round_trips());
    tells(&store, 1, [1, 2]).await.expect("known");
    paid(store.round_trips());
    hands_in(&store, 100, (None, "p1")).await.expect("lands");
    paid(store.round_trips());
    hands_in(&store, 1, (Some("p0"), "p2")).await.expect("told");
    paid(store.round_trips());
    sends(&store, (0, 2)).await.expect("lands");
    paid(store.round_trips());
    assert_eq!(trips, [7, 5, 6, 6, 6]);
}
