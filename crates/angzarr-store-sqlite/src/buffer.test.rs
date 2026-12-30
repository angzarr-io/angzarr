//! What the ports' suite cannot force of an ingester's buffer: a statement that SQLite
//! itself refuses in the middle of a write, and a file that is closed and opened again.

use angzarr_ports::angzarr_proto::v1::{EventMeta, FactPage, ReferenceBook};
use angzarr_ports::buffer::{
    fact_page, forgotten_at_once, Buffer, Ids, Line, Place, TakeIn, TakenIn,
};
use angzarr_ports::contract::{main_stream, mark, page};
use angzarr_ports::{
    EventStore, Export, ExportRow, Pending, PositionKey, PositionStore, StoreError, Timestamp,
    Uuid, Write,
};

use super::outbox_tests::run;
use super::SqliteStore;
use crate::test_database::{database, open};

const FEED: &str = "feeder";

const IDS: Ids = Ids {
    at: Timestamp::UNIX_EPOCH,
    forget_before: None,
};

/// `n` facts of the feed, handed in at `held`, which it stands `through` with.
async fn hands_in(
    store: &SqliteStore,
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
async fn sends(store: &SqliteStore, (expected, next): (u64, u64)) -> Result<(), StoreError> {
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
async fn stands(store: &SqliteStore) -> (Option<String>, Vec<u64>, u64) {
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

/// SQL that refuses `what` from now on.
const REFUSALS: [&str; 4] = [
    "CREATE TRIGGER refuse BEFORE INSERT ON feeds \
     BEGIN SELECT RAISE(ABORT, 'refused here'); END",
    "CREATE TRIGGER refuse BEFORE INSERT ON buffered_facts \
     BEGIN SELECT RAISE(ABORT, 'refused here'); END",
    "CREATE TRIGGER refuse BEFORE INSERT ON positions \
     BEGIN SELECT RAISE(ABORT, 'refused here'); END",
    "CREATE TRIGGER refuse BEFORE DELETE ON buffered_facts \
     BEGIN SELECT RAISE(ABORT, 'refused here'); END",
];

/// INGEST-TAKE-001. Why: a place that moves without its facts loses them, for the feed is never read
/// there again; and facts without their place come twice. SQLite refuses at each statement
/// of the write in turn, and the same is then handed in again.
#[tokio::test]
async fn facts_and_their_feeds_place_land_together_or_not_at_all() {
    for refusal in &REFUSALS[..2] {
        let path = database();
        let store = open(&path).await.unwrap();
        run(&path, refusal).await;
        let refused = hands_in(&store, 2, (None, "p1")).await;
        assert!(refused.is_err(), "{refusal}: {refused:?}");
        assert_eq!(stands(&store).await, (None, vec![], 0), "{refusal}");
        run(&path, "DROP TRIGGER refuse").await;
        hands_in(&store, 2, (None, "p1")).await.unwrap();
        let p1 = Some("p1".to_string());
        assert_eq!(stands(&store).await, (p1, vec![0, 1], 0), "{refusal}");
    }
}

/// C-1298. Why: a fact that goes while the position stays is lost to a crash, and one that
/// stays behind a position is never sent, and never goes. SQLite refuses at each statement
/// of the write that says it was sent.
#[tokio::test]
async fn a_fact_goes_with_the_position_or_neither_does() {
    for refusal in &REFUSALS[2..] {
        let path = database();
        let store = open(&path).await.unwrap();
        hands_in(&store, 2, (None, "p1")).await.unwrap();
        run(&path, refusal).await;
        let refused = sends(&store, (0, 1)).await;
        assert!(refused.is_err(), "{refusal}: {refused:?}");
        let p1 = || Some("p1".to_string());
        assert_eq!(stands(&store).await, (p1(), vec![0, 1], 0), "{refusal}");
        run(&path, "DROP TRIGGER refuse").await;
        sends(&store, (0, 1)).await.unwrap();
        assert_eq!(stands(&store).await, (p1(), vec![1], 1), "{refusal}");
    }
}

/// Why: nothing at the source has the facts any more once they are taken in. A new process
/// on the file finds them, and numbers on.
#[tokio::test]
async fn a_file_opened_again_has_its_facts_and_its_feeds_place() {
    let path = database();
    let store = open(&path).await.unwrap();
    hands_in(&store, 2, (None, "p1")).await.unwrap();
    sends(&store, (0, 2)).await.unwrap();
    drop(store);
    let store = open(&path).await.unwrap();
    hands_in(&store, 1, (Some("p1"), "p2")).await.unwrap();
    assert_eq!(stands(&store).await, (Some("p2".to_string()), vec![2], 2));
}

/// Why: a host that shortens how long ids are kept has very many old ones at once, and no
/// ingester waits until all of them are gone. Each write takes some, the oldest first.
#[tokio::test]
async fn old_ids_go_a_few_at_a_time() {
    let path = database();
    let store = open(&path).await.unwrap();
    run(
        &path,
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 100) \
         INSERT INTO seen_facts SELECT 'feeder', 't', randomblob(16), i FROM n",
    )
    .await;
    let ids = Ids {
        at: Timestamp::from_second(9).unwrap(),
        forget_before: Timestamp::from_second(9).ok(),
    };
    let fact = ReferenceBook {
        page: Some(FactPage {
            fact_id: Some(Uuid::from_bytes([1; 16]).into()),
            ..FactPage::default()
        }),
        ..ReferenceBook::default()
    };
    let facts = [fact_page("", fact, EventMeta::default())];
    let lines = [Line {
        stream: main_stream(FEED, 1),
        facts: &facts,
    }];
    let taken = store.take_in(TakeIn::Unplaced(&lines), ids).await;
    assert!(matches!(taken, Ok(TakenIn::Saved { .. })), "{taken:?}");
    let left = store.export().await.unwrap().into_iter();
    let left = left.filter_map(|row| match row {
        ExportRow::SeenFact(seen) => Some(seen.at.as_nanosecond()),
        _ => None,
    });
    let mut left: Vec<_> = left.collect();
    left.sort_unstable();
    let gone = i128::try_from(forgotten_at_once(1)).unwrap();
    let young = std::iter::once(ids.at.as_nanosecond());
    assert_eq!(left, Vec::from_iter((gone + 1..=100).chain(young)));
}
