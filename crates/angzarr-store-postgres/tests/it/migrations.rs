//! The schema is the host's to migrate: an open never migrates (the owner,
//! 2026-12-16), it refuses a database whose schema is not the build's, and
//! an explicit run makes it so, once, however many migrators race.

use angzarr_ports::{Migrations, StoreError};
use angzarr_store_postgres::{PostgresSchema, PostgresStore, Settings};

use crate::server::{run, server};

/// A database with its migration pending is refused at open, naming how
/// many, and the open changes nothing: the ledger is still not made, so
/// a store cannot migrate behind the operator's back.
#[tokio::test]
async fn an_open_with_a_migration_pending_is_refused_and_changes_nothing() {
    let server = server().await;
    let database = server.bare_database().await;
    let connections = server.connections(&database, 2).await;
    let refused = PostgresStore::open(connections.clone(), Settings::default()).await;
    assert!(
        matches!(refused, Err(StoreError::MigrationsPending { pending: 1 })),
        "refused, naming the one pending"
    );
    let schema = PostgresSchema::new(connections.clone());
    assert!(
        schema.applied().await.expect("the ledger reads").is_empty(),
        "nothing applied by the open"
    );
    let applied = schema.run().await.expect("the run applies the set");
    assert_eq!(applied.iter().map(|m| m.version).collect::<Vec<_>>(), [1]);
    PostgresStore::open(connections, Settings::default())
        .await
        .expect("a migrated database opens");
}

/// Migrators racing on one database take turns under the advisory lock:
/// each run succeeds, the set is applied once, and every one after the
/// first finds nothing to do.
#[tokio::test]
async fn migrators_racing_apply_the_set_once() {
    let server = server().await;
    let database = server.bare_database().await;
    let mut runs = Vec::new();
    for _ in 0..4 {
        let connections = server.connections(&database, 1).await;
        runs.push(tokio::spawn(async move {
            PostgresSchema::new(connections).run().await
        }));
    }
    let mut applied = 0;
    for run in runs {
        applied += run.await.expect("joined").expect("each run succeeds").len();
    }
    assert_eq!(applied, 1, "the one migration applied once");
}

/// A database a newer build migrated is refused at open, never written
/// by an older one.
#[tokio::test]
async fn a_database_newer_than_the_build_is_refused() {
    let server = server().await;
    let database = server.database().await;
    run(
        &server,
        &database,
        "INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time) \
         VALUES (2, 'later', true, '\\x00', 0)",
    )
    .await;
    let refused =
        PostgresStore::open(server.connections(&database, 1).await, Settings::default()).await;
    assert!(
        matches!(
            refused,
            Err(StoreError::NewerThanBuild {
                applied: 2,
                build: 1
            })
        ),
        "refused as newer"
    );
}

/// The set has no down migration: an undo below it is refused, changing
/// nothing.
#[tokio::test]
async fn an_undo_is_refused_as_irreversible() {
    let server = server().await;
    let database = server.database().await;
    let schema = PostgresSchema::new(server.connections(&database, 1).await);
    assert!(matches!(
        schema.undo_to(0).await,
        Err(StoreError::MigrationIrreversible { version: 1 })
    ));
    assert_eq!(schema.applied().await.expect("reads").len(), 1);
}
