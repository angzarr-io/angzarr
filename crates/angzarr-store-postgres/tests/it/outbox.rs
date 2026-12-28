//! What the ports' suite cannot force of the outbox here: a statement that Postgres
//! itself refuses in the middle of a write, and a store that a release without an outbox
//! made.

use angzarr_ports::contract::{append, heard, main_stream, mark, page};
use angzarr_ports::{EventStore, Hearer, Migrations, PositionKey, StreamRef, Write};
use angzarr_store_postgres::{sqlx, PostgresSchema, PostgresStore};

use crate::server::Database;

const A: Hearer<'static> = Hearer {
    name: "a",
    aggregate: "account",
    from: None,
};

/// The first event of `stream`, and A's position on `beside` moved in the same write.
async fn first_of(
    store: &PostgresStore,
    stream: StreamRef<'_>,
    beside: StreamRef<'_>,
) -> Result<angzarr_ports::Written, angzarr_ports::StoreError> {
    let at = PositionKey {
        handler: A.name,
        stream: beside,
    };
    let (pages, marks) = ([page(0, 1)], [mark(at, 0, 1)]);
    let write = Write {
        marks: &marks,
        ..Write::append(A.name, stream, 0, &pages)
    };
    store.write(heard(write, &[A])).await
}

/// S2 (STORE-KEEP-002, C-1802). Why: an event that lands without its entry is one that a
/// crash keeps from its handler for good, and an entry without its event has a start look
/// for what never was. Postgres refuses first at the entry, then at a statement behind it.
#[tokio::test]
async fn a_statement_that_postgres_refuses_leaves_neither_event_nor_entry() {
    let (s, other) = (main_stream("account", 1), main_stream("ledger", 1));
    for (trigger, mended) in [
        (
            "CREATE TRIGGER refuse BEFORE INSERT ON outbox \
             FOR EACH ROW EXECUTE FUNCTION refuses()",
            "DROP TRIGGER refuse ON outbox",
        ),
        (
            "CREATE TRIGGER refuse BEFORE INSERT ON positions \
             FOR EACH ROW EXECUTE FUNCTION refuses()",
            "DROP TRIGGER refuse ON positions",
        ),
    ] {
        let database = Database::new().await;
        let store = database.open().await;
        database
            .run(
                "CREATE FUNCTION refuses() RETURNS trigger LANGUAGE plpgsql AS $$ \
                 BEGIN RAISE EXCEPTION 'refused here'; END $$",
            )
            .await;
        database.run(trigger).await;
        let refused = first_of(&store, s, other).await;
        assert!(refused.is_err(), "{trigger}: {refused:?}");
        assert_eq!(store.head(s).await.expect("read").next_sequence, 0);
        let open = store.open_streams("a", None, 10).await;
        assert_eq!(open, Ok(vec![]), "{trigger}");
        database.run(mended).await;
        first_of(&store, s, other).await.expect("lands");
        assert_eq!(store.waiting(s, "a", 0, 10).await, Ok(vec![0]));
    }
}

/// Why (BUS-RUN-005): a store of a release that kept no entries has none for its
/// history, whatever its handlers have still to hear of: made up here they would hand a
/// handler that is new every event there is, and a backfill is what gives them. From then
/// on each event has its own.
#[tokio::test]
async fn an_upgrade_adds_an_empty_outbox_and_leaves_the_events() {
    let database = Database::bare().await;
    let schema = PostgresSchema::new(database.connections(1).await);
    schema.run_to(1).await.expect("as that release made it");
    let (s, kept) = (main_stream("account", 1), page(0, 1));
    let another = Database::new().await;
    let written = append(&another.open().await, s, 0, std::slice::from_ref(&kept)).await;
    assert_eq!(written, Ok(1));
    let stored: Vec<u8> = sqlx::query_scalar("SELECT page FROM events")
        .fetch_one(&mut another.connect().await)
        .await
        .expect("a page as a store keeps it");
    sqlx::query(
        "INSERT INTO events (domain, edition, root, sequence, page, wire, payload_format) \
         VALUES ('account', '', $1, 0, $2, 1, 'protobuf')",
    )
    .bind(s.root.as_bytes().to_vec())
    .bind(stored)
    .execute(&mut database.connect().await)
    .await
    .expect("lands");
    schema.run().await.expect("migrated");
    let store = database.open().await;
    let read = store.read(s, 0, None).await.expect("reads");
    assert_eq!(read.pages, [kept]);
    assert_eq!(store.open_streams("a", None, 10).await, Ok(vec![]));
    let pages = [page(1, 1)];
    let write = Write::append("account", s, 1, &pages);
    store.write(heard(write, &[A])).await.expect("lands");
    let open = store.open_streams("a", None, 10).await;
    assert_eq!(open, Ok(vec![(s.to_cover(), 2)]));
}

/// Why: every command that a handler hears of adds entries and is answered what waits. On
/// a server each statement is a round trip while the command holds its stream, so the two
/// are one, however many hear.
#[tokio::test]
async fn a_save_answers_what_waits_in_the_round_trip_that_adds_its_entries() {
    let database = Database::new().await;
    let store = database.open().await;
    let names: Vec<String> = (0..300).map(|n| format!("h{n:03}")).collect();
    let hearers: Vec<Hearer<'_>> = (names.iter()).map(|name| Hearer { name, ..A }).collect();
    let mut trips = Vec::new();
    for (n, hearers) in [(1, &[][..]), (2, &[A][..]), (3, &hearers[..])] {
        let (s, pages) = (main_stream("account", n), [page(0, 1)]);
        let before = store.round_trips();
        let write = heard(Write::append("account", s, 0, &pages), hearers);
        let written = store.write(write).await.expect("saved");
        assert_eq!(written.waiting.len(), hearers.len());
        trips.push(store.round_trips() - before);
    }
    assert_eq!(trips, [trips[0], trips[0] + 1, trips[0] + 1]);
}
