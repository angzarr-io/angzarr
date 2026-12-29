//! The schema is the host's to migrate: an open never migrates, it refuses a database whose schema is not the build's, and
//! an explicit run makes it so, once, however many migrators race.

use angzarr_ports::contract::{every_letter, fails, main_stream, put_failure};
use angzarr_ports::{Import, LetterId, Migrations, StoreError};
use angzarr_store_postgres::{PostgresSchema, PostgresStore, Settings};

use crate::server::Database;

/// A database with its migrations pending is refused at open, naming how
/// many, and the open changes nothing: the ledger is still not made, so
/// a store cannot migrate behind the operator's back.
#[tokio::test]
async fn an_open_with_a_migration_pending_is_refused_and_changes_nothing() {
    let database = Database::bare().await;
    let connections = database.connections(2).await;
    let refused = PostgresStore::open(connections.clone(), Settings::default()).await;
    assert!(
        matches!(refused, Err(StoreError::MigrationsPending { pending: 3 })),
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
        [1, 2, 3]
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
    assert_eq!(applied, 3, "each migration applied once");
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
             VALUES (4, 'later', true, '\\x00', 0)",
        )
        .await;
    let refused = PostgresStore::open(database.connections(1).await, Settings::default()).await;
    assert!(
        matches!(
            refused,
            Err(StoreError::NewerThanBuild {
                applied: 4,
                build: 3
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
        Err(StoreError::MigrationIrreversible { version: 3 })
    ));
    assert_eq!(schema.applied().await.expect("reads").len(), 3);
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
    assert_eq!(applied, 3);
}
