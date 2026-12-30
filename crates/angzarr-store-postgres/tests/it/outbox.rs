//! What the ports' suite cannot force of the outbox here: a statement that Postgres
//! itself refuses in the middle of a write, and a store that a release without an outbox
//! made.

use angzarr_ports::contract::{append, heard, main_stream, mark, page};
use angzarr_ports::{
    EventStore, Hearer, Import, ImportRow, Migrations, PositionKey, StreamRef, Write,
};
use angzarr_store_postgres::{sqlx, PostgresSchema, PostgresStore};

use crate::server::Database;

const A: Hearer<'static> = Hearer {
    name: "a",
    aggregate: "account",
};

const B: Hearer<'static> = Hearer { name: "b", ..A };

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

/// Ruling 696. Why: an entry without its event has every start look for what never was, and
/// none of the store's own writes makes one. Whoever else writes to the database, a repair
/// by hand say, is refused by the database itself.
#[tokio::test]
async fn the_database_refuses_an_entry_without_its_event() {
    let database = Database::new().await;
    let store = database.open().await;
    let (s, other) = (main_stream("account", 1), main_stream("ledger", 1));
    first_of(&store, s, other).await.expect("lands");
    let mut conn = database.connect().await;
    for sql in ["UPDATE outbox SET sequence = 1", "DELETE FROM events"] {
        let refused = sqlx::query(sql).execute(&mut conn).await.expect_err(sql);
        let refused = refused.into_database_error().expect("Postgres's own");
        assert!(refused.is_foreign_key_violation(), "{sql}: {refused}");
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

/// Why (ruling 725): how long the oldest entry has waited is told by the time that its
/// event was recorded, and to look each up among the events takes eight times as long. An
/// entry that came without it, once the store is in use, would never have it.
#[tokio::test]
async fn an_entry_keeps_when_its_event_was_recorded() {
    let s = main_stream("account", 1);
    let timeless = angzarr_ports::angzarr_proto::v1::EventPage {
        meta: None,
        ..page(1, 1)
    };
    let pages = [page(0, 1), timeless, page(2, 1)];
    let entry = |sequence| ImportRow::Outbox {
        stream: s.to_cover(),
        hearer: A.name.to_string(),
        sequence,
    };
    let rows = pages.iter().map(|page| ImportRow::Page {
        stream: s.to_cover(),
        page: Box::new(page.clone()),
    });
    let rows: Vec<_> = rows.chain((0..3).map(entry)).collect();
    for imports in [false, true] {
        let database = Database::new().await;
        let store = database.open().await;
        if imports {
            store.import(&rows).await.expect("lands");
        } else {
            let write = heard(Write::append("account", s, 0, &pages), &[A]);
            store.write(write).await.expect("lands");
        }
        let expected = [Some(nanos(&pages[0])), None, Some(nanos(&pages[2]))];
        assert_eq!(times(&database).await, expected, "imported: {imports}");
        #[cfg(feature = "delete")]
        {
            use angzarr_ports::contract::deleting;
            let deleted = angzarr_ports::Delete::delete(&store, s, 3, &deleting(), &[A]).await;
            assert_eq!(deleted, Ok(3));
            let tombstone = angzarr_ports::tombstone::page(3, deleting());
            assert_eq!(times(&database).await, [Some(nanos(&tombstone))]);
        }
    }
}

/// When `page` was recorded, in nanoseconds since the epoch.
fn nanos(page: &angzarr_ports::angzarr_proto::v1::EventPage) -> i64 {
    let at = page
        .meta
        .as_ref()
        .and_then(|meta| meta.recorded_at.as_ref());
    let at = at.expect("a time");
    at.seconds * 1_000_000_000 + i64::from(at.nanos)
}

/// What each entry says of when its event was recorded, lowest sequence first.
async fn times(database: &Database) -> Vec<Option<i64>> {
    sqlx::query_scalar("SELECT recorded_at FROM outbox ORDER BY sequence")
        .fetch_all(&mut database.connect().await)
        .await
        .expect("read")
}

/// A hub told of what this store's saves answer.
mod saves {
    use crate::server::store;
    angzarr_bus::bus_contract!(saves, #[tokio::test], store().await);
}

/// Why: each command pays for its save, and a publisher and each handler for a sweep, in
/// statements, each a round trip to the server. One more would be paid at every event.
#[tokio::test]
async fn a_save_and_a_sweep_cost_these_statements() {
    let database = Database::new().await;
    let store = database.open().await;
    let (s, pages) = (main_stream("account", 1), [page(0, 1), page(1, 2)]);
    let mut trips = Vec::new();
    let mut before = store.round_trips();
    let mut paid = |now| trips.push(now - std::mem::replace(&mut before, now));
    let write = heard(Write::append("account", s, 0, &pages), &[A, B]);
    store.write(write).await.expect("saved");
    paid(store.round_trips());
    let open = store.open_streams("a", None, 10).await;
    assert_eq!(open.expect("read").len(), 1);
    paid(store.round_trips());
    let waits = store.waiting(s, "a", 0, 10).await;
    assert_eq!(waits.expect("read"), [0, 1]);
    paid(store.round_trips());
    let taken = [(s, 0..1), (s, 1..2)];
    let swept = Write {
        taken: &taken,
        ..Write::by("a")
    };
    store.write(swept).await.expect("removed");
    paid(store.round_trips());
    let left = store.backlog(&["a", "b"]).await.expect("read");
    assert_eq!(
        left.iter().map(|one| one.entries).collect::<Vec<_>>(),
        [0, 2]
    );
    paid(store.round_trips());
    assert_eq!(trips, [7, 1, 1, 6, 1]);
}
