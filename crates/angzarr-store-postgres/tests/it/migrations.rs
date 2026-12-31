//! The schema is the host's to migrate: an open never migrates, it refuses a database whose schema is not the build's, and
//! an explicit run makes it so, once, however many migrators race.

use angzarr_ports::angzarr_proto::v1::Diagnostic;
use angzarr_ports::contract::{edition_stream, every_letter, fails, main_stream, put, put_failure};
use angzarr_ports::{Import, Letter, LetterId, Migrations, PositionKey, StoreError, Why};
use angzarr_store_postgres::sqlx::postgres::PgPoolOptions;
use angzarr_store_postgres::sqlx::{query, query_as};
use angzarr_store_postgres::{PostgresSchema, PostgresStore, Settings};

use crate::server::{self, Database};

/// A database with its migrations pending is refused at open, naming how
/// many, and the open changes nothing: the ledger is still not made, so
/// a store cannot migrate behind the operator's back.
#[tokio::test]
async fn an_open_with_a_migration_pending_is_refused_and_changes_nothing() {
    let database = Database::bare().await;
    let connections = database.connections(2).await;
    let refused = PostgresStore::open(connections.clone(), Settings::default()).await;
    assert!(
        matches!(refused, Err(StoreError::MigrationsPending { pending: 6 })),
        "refused, naming how many are pending"
    );
    let schema = PostgresSchema::new(connections.clone());
    assert!(
        schema.applied().await.expect("the ledger reads").is_empty(),
        "nothing applied by the open"
    );
    let applied = schema.run().await.expect("the run applies the set");
    assert_eq!(
        applied.iter().map(|m| m.version).collect::<Vec<_>>(),
        [1, 2, 3, 4, 5, 6]
    );
    PostgresStore::open(connections, Settings::default())
        .await
        .expect("a migrated database opens");
}

/// Migrators racing on one database take turns under the advisory lock:
/// each run succeeds, the set is applied once, and every one after the
/// first finds nothing to do.
#[tokio::test]
async fn migrators_racing_apply_the_set_once() {
    let database = Database::bare().await;
    let mut runs = Vec::new();
    for _ in 0..4 {
        let connections = database.connections(1).await;
        runs.push(tokio::spawn(async move {
            PostgresSchema::new(connections).run().await
        }));
    }
    let mut applied = 0;
    for run in runs {
        applied += run.await.expect("joined").expect("each run succeeds").len();
    }
    assert_eq!(applied, 6, "each migration applied once");
}

/// Why (ruling 848): the components of an application share a database, each in a schema
/// that nobody has made by hand, and two runs for one of them may meet at the first
/// installation.
#[tokio::test]
async fn migrators_racing_make_the_schema_that_they_are_told_once() {
    let database = Database::bare().await;
    let pool = |schema: &str| {
        let within = [("search_path", format!("\"{schema}\""))];
        PgPoolOptions::new().connect_lazy_with(server::options(&database.0).options(within))
    };
    let mut runs = Vec::new();
    for name in ["agg-order", "agg-stock"].repeat(3) {
        let schema = PostgresSchema::new(server::over(pool(name))).made_in(name);
        runs.push(tokio::spawn(async move { schema.run().await }));
    }
    let mut applied = 0;
    for run in runs {
        applied += run.await.expect("joined").expect("each run succeeds").len();
    }
    assert_eq!(applied, 12, "each migration once in each of the two");
    for name in ["agg-order", "agg-stock"] {
        let opened = PostgresStore::open(server::over(pool(name)), Settings::default()).await;
        opened.expect("its tables are where the store looks");
    }
}

/// A database a newer build migrated is refused at open, never written
/// by an older one.
#[tokio::test]
async fn a_database_newer_than_the_build_is_refused() {
    let database = Database::new().await;
    database
        .run(
            "INSERT INTO _sqlx_migrations \
             (version, description, success, checksum, execution_time) \
             VALUES (7, 'later', true, '\\x00', 0)",
        )
        .await;
    let refused = PostgresStore::open(database.connections(1).await, Settings::default()).await;
    assert!(
        matches!(
            refused,
            Err(StoreError::NewerThanBuild {
                applied: 7,
                build: 6
            })
        ),
        "refused as newer"
    );
}

/// The set has no down migration: an undo below it is refused, changing
/// nothing.
#[tokio::test]
async fn an_undo_is_refused_as_irreversible() {
    let database = Database::new().await;
    let schema = PostgresSchema::new(database.connections(1).await);
    assert!(matches!(
        schema.undo_to(0).await,
        Err(StoreError::MigrationIrreversible { version: 6 })
    ));
    assert_eq!(schema.applied().await.expect("reads").len(), 6);
}

/// A dead letter's id is never given to another, one that is gone included: who
/// asks for the dead letters after the last it saw would miss the new one. An
/// import moves the next id past those it lands, and never back.
#[tokio::test]
async fn an_import_never_gives_an_id_again() {
    let database = Database::new().await;
    let store = database.open().await;
    for n in 1..=3 {
        put_failure(&store, "h", &fails(main_stream("task", n), 0, 1, 1))
            .await
            .expect("kept");
    }
    let last = every_letter(&store).await.last().expect("three").id;
    database.run("DELETE FROM dead_letters").await;
    store.import(&[]).await.expect("into a store that is empty");
    put_failure(&store, "h", &fails(main_stream("task", 4), 0, 1, 1))
        .await
        .expect("kept");
    let LetterId(next) = every_letter(&store).await[0].id;
    assert!(next > last.0, "{next} after {last:?}");
}

/// A migrator that waited for another reads what that one left, whatever isolation
/// the database gives a transaction that names none.
#[tokio::test]
async fn migrators_racing_take_turns_under_any_default_isolation() {
    let database = Database::bare().await;
    let mut admin = database.connect().await;
    let alter = format!(
        "ALTER DATABASE {} SET default_transaction_isolation = 'repeatable read'",
        database.0
    );
    use angzarr_store_postgres::sqlx::{raw_sql, AssertSqlSafe};
    raw_sql(AssertSqlSafe(alter))
        .execute(&mut admin)
        .await
        .expect("altered");
    let whole = "BEGIN; SELECT pg_advisory_xact_lock(\
         hashtextextended(concat(current_schema(), ' angzarr format'), 0))";
    raw_sql(whole).execute(&mut admin).await.expect("held");
    let mut runs = Vec::new();
    for _ in 0..2 {
        let schema = PostgresSchema::new(database.connections(1).await);
        runs.push(tokio::spawn(async move { schema.run().await }));
    }
    let waiting = "SELECT count(*) FROM pg_stat_activity \
         WHERE datname = current_database() AND wait_event_type = 'Lock'";
    let both = async { while database.number(waiting).await < 2 {} };
    tokio::time::timeout(crate::server::HANGS, both)
        .await
        .expect("both wait, each with a transaction begun");
    raw_sql("COMMIT").execute(&mut admin).await.expect("let go");
    let mut applied = 0;
    for run in runs {
        applied += run.await.expect("joined").expect("each run succeeds").len();
    }
    assert_eq!(applied, 6);
}

/// The columns of a dead letter as every release before 0003 kept it, but for its id's.
type Kept = (
    (String, i64, String, String, Vec<u8>, Vec<u8>, i64),
    (Vec<u8>, String, Vec<u8>),
    (Vec<u8>, String, Vec<u8>),
    (i64, Option<i64>, String),
);

/// Why a try failed, as every release before 0003 kept it: the one reason of the list
/// alone, whose tag and length are in front of it here; a transport's as now.
fn as_before((at, kind, why): (Vec<u8>, String, Vec<u8>)) -> (Vec<u8>, String, Vec<u8>) {
    if kind != "reasons" {
        return (at, kind, why);
    }
    let length_ends = why[1..].iter().position(|byte| *byte < 128);
    let reason = why[length_ends.expect("a length") + 2..].to_vec();
    (at, "reason".to_string(), reason)
}

/// A database of a release before 0003, with a dead letter of each kind there was, under
/// the ids 1 to 3, as they are to read back; the id 4 was one that is gone.
async fn with_letters_of_each_kind() -> (Database, Vec<Letter>) {
    let written = Database::new().await;
    let store = written.open().await;
    let mut other = fails(edition_stream("task", 1, "early"), 0, 1, 1);
    let long = "why ".repeat(5_000);
    other.first.why = Diagnostic::with_text_args("shop-refused", [("why".into(), long)]).into();
    other.latest.why = Why::Transport(Default::default());
    let each = [
        ("h", fails(main_stream("task", 1), 0, 3, 1).counting(9)),
        ("p", fails(main_stream("task", 1), 0, 1, 5).passing()),
        ("h", other),
    ];
    for (handler, fails) in &each {
        put_failure(&store, handler, fails).await.expect("kept");
    }
    let letters = every_letter(&store).await;
    let kept = "SELECT (handler, handler_kind, domain, edition, root, event, failures), \
                (first_at, first_why_kind, first_why), (latest_at, latest_why_kind, latest_why), \
                (counts, passing_at, payload_format) FROM dead_letters ORDER BY id";
    let kept: Vec<Kept> = query_as(kept)
        .fetch_all(&mut written.connect().await)
        .await
        .expect("read");

    let older = Database::bare().await;
    let schema = PostgresSchema::new(older.connections(1).await);
    schema.run_to(2).await.expect("the older release's");
    let mut conn = older.connect().await;
    for (of, first, latest, how) in kept {
        let (first, latest) = (as_before(first), as_before(latest));
        let insert = "INSERT INTO dead_letters (handler, handler_kind, domain, edition, root, \
                      event, failures, first_at, first_why_kind, first_why, latest_at, \
                      latest_why_kind, latest_why, counts, passing_at, payload_format) VALUES \
                      ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)";
        let insert = (query(insert).bind(of.0).bind(of.1).bind(of.2).bind(of.3))
            .bind(of.4)
            .bind(of.5)
            .bind(of.6);
        let insert = insert.bind(first.0).bind(first.1).bind(first.2);
        let insert = insert.bind(latest.0).bind(latest.1).bind(latest.2);
        let insert = insert.bind(how.0).bind(how.1).bind(how.2);
        insert.execute(&mut conn).await.expect("kept");
    }
    let gone = "SELECT nextval(pg_get_serial_sequence('dead_letters', 'id'))";
    query(gone).execute(&mut conn).await.expect("one more id");
    (older, letters)
}

/// Why (BUS-STUCK-008): an operator holds a dead letter by its id, and each still says
/// what is unhandled. So an upgrade leaves each as it was, holding its handler up, and
/// gives no id again.
#[tokio::test]
async fn an_upgrade_keeps_each_dead_letter_and_gives_no_id_again() {
    let (database, letters) = with_letters_of_each_kind().await;
    let schema = PostgresSchema::new(database.connections(1).await);
    assert_eq!(schema.run().await.expect("the upgrade").len(), 4);
    let store = database.open().await;
    assert_eq!(every_letter(&store).await, letters);
    put_failure(&store, "h", &fails(main_stream("task", 4), 0, 1, 1))
        .await
        .expect("kept");
    assert_eq!(every_letter(&store).await[3].id, LetterId(5));
    let first = PositionKey {
        handler: "h",
        stream: main_stream("task", 1),
    };
    put(&store, first, 1).await.expect("its event handled");
    assert_eq!(every_letter(&store).await[..2], letters[1..]);
}

/// Why: whatever stops an upgrade part of the way, an open afterwards finds the older
/// release's tables and every dead letter, and the next run does all of it. Here a table
/// that has the name of the new key stops it after the column is there.
#[tokio::test]
async fn an_upgrade_cut_off_leaves_the_dead_letters_as_they_were() {
    let (database, letters) = with_letters_of_each_kind().await;
    let schema = PostgresSchema::new(database.connections(1).await);
    database
        .run("CREATE TABLE dead_letters_of_an_event ()")
        .await;
    schema.run().await.expect_err("cut off");
    let left = "SELECT count(*) FROM information_schema.columns \
                WHERE table_name = 'dead_letters' AND column_name = 'behind'";
    assert_eq!(database.number(left).await, 0);
    let held = "SELECT count(*) FROM pg_constraint \
                WHERE conname = 'dead_letters_domain_edition_root_handler_key'";
    assert_eq!(database.number(held).await, 1);
    assert_eq!(schema.applied().await.expect("reads").len(), 2);
    database.run("DROP TABLE dead_letters_of_an_event").await;
    schema.run().await.expect("the upgrade");
    assert_eq!(every_letter(&database.open().await).await, letters);
}
