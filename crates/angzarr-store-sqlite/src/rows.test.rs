//! The store held to the ports' suite of a store whose rows others can reach (sections
//! `rows*` and `races_delete`): a test reaches them on a connection of its own to the
//! store's file, under the store's feet. Then what is SQLite's alone: a column takes a
//! value of any type.

use std::path::Path;

use angzarr_ports::contract::{RowsFixture, Value};
use angzarr_ports::{StoreError, StreamRef};
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection};
use sqlx::{AssertSqlSafe, ConnectOptions, Connection};

use super::SqliteStore;
use crate::test_database::{database, open, Database};

/// SQLite's extended result code for a constraint a trigger raised: told
/// from a key's (`SQLITE_CONSTRAINT_PRIMARYKEY`, 1555), so a refusal is the
/// rule's that a stream runs on (migration 0010) and not the key's.
const SQLITE_CONSTRAINT_TRIGGER: &str = "1811";

/// Stores, each on a file of its own.
struct Files;

async fn raw(path: &Path) -> SqliteConnection {
    let options = SqliteConnectOptions::new().filename(path);
    options.connect().await.unwrap()
}

impl RowsFixture for Files {
    type Store = SqliteStore;
    type Location = Database;

    async fn store(&self) -> (Database, SqliteStore) {
        let path = database();
        let store = open(&path).await.unwrap();
        (path, store)
    }

    async fn insert(
        &self,
        at: &Database,
        stream: StreamRef<'_>,
        events: &[(u64, Vec<u8>)],
    ) -> bool {
        let values = vec!["(?, ?, ?, ?, NULL, ?, 1)"; events.len()].join(", ");
        let sql = format!(
            "INSERT INTO events (domain, edition, root, sequence, command_id, page, wire) \
             VALUES {values}"
        );
        let mut query = sqlx::query(AssertSqlSafe(sql));
        for (sequence, page) in events {
            query = query
                .bind(stream.aggregate.to_string())
                .bind(stream.edition.unwrap_or_default().to_string())
                .bind(stream.root.as_bytes().to_vec())
                .bind(i64::try_from(*sequence).unwrap())
                .bind(page.clone());
        }
        let mut conn = raw(at).await;
        let inserted = query.execute(&mut conn).await;
        conn.close().await.unwrap();
        let Err(refused) = inserted else {
            return true;
        };
        let code = refused.as_database_error().and_then(|error| error.code());
        assert_eq!(
            code.as_deref(),
            Some(SQLITE_CONSTRAINT_TRIGGER),
            "{refused}"
        );
        false
    }

    async fn remove(&self, at: &Database, sequence: u64) {
        let gone = format!("DELETE FROM events WHERE sequence = {sequence}");
        changed(at, gone).await;
    }

    /// Every column here takes a value of any type.
    async fn damage(&self, at: &Database, table: &str, column: &str, value: Value) -> bool {
        let value = match value {
            Value::Bytes(bytes) => {
                let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
                format!("x'{hex}'")
            }
            Value::Text(text) => format!("'{text}'"),
            Value::Number(number) => number.to_string(),
        };
        changed(at, format!("UPDATE {table} SET {column} = {value}")).await;
        true
    }

    async fn keep_snapshots(&self, at: &Database) {
        let kept = "CREATE TRIGGER keep_snapshots BEFORE DELETE ON snapshots \
                    BEGIN SELECT RAISE(ABORT, 'snapshots are kept'); END";
        let mut conn = raw(at).await;
        sqlx::query(kept).execute(&mut conn).await.unwrap();
        conn.close().await.unwrap();
    }
}

/// `sql` run on the store at `path`, some row changed by it.
async fn changed(path: &Path, sql: String) {
    let mut conn = raw(path).await;
    let done = sqlx::query(AssertSqlSafe(sql.clone()));
    let done = done.execute(&mut conn).await.unwrap();
    assert!(done.rows_affected() > 0, "{sql}");
    conn.close().await.unwrap();
}

mod rows {
    use super::*;
    angzarr_ports::store_contract!(rows, #[tokio::test], Files);
}

mod rows_import {
    use super::*;
    angzarr_ports::store_contract!(rows_import, #[tokio::test], Files);
}

mod rows_dead_letters {
    use super::*;
    angzarr_ports::store_contract!(rows_dead_letters, #[tokio::test], Files);
}

mod rows_suspensions {
    use super::*;
    angzarr_ports::store_contract!(rows_suspensions, #[tokio::test], Files);
}

#[cfg(feature = "delete")]
mod rows_delete {
    use super::*;
    angzarr_ports::store_contract!(rows_delete, #[tokio::test], Files);
}

#[cfg(feature = "delete")]
mod rows_list_streams_delete {
    use super::*;
    angzarr_ports::store_contract!(rows_list_streams_delete, #[tokio::test], Files);
}

/// Why: a fraction is a number to SQLite, and read as a whole one it would say of a dead
/// letter what nobody wrote.
#[tokio::test]
async fn a_fraction_in_a_dead_letter_is_damage() {
    use angzarr_ports::contract::{fails, main_stream, put_failure};
    use angzarr_ports::DeadLetterStore as _;
    let (path, store) = Files.store().await;
    let failure = fails(main_stream("tasks", 1), 0, 1);
    put_failure(&store, "wallet", &failure).await.unwrap();
    changed(
        &path,
        "UPDATE dead_letters SET passing_at = 2.5".to_string(),
    )
    .await;
    let read = store.letters_given_again(None, None, None, 9).await;
    assert!(
        matches!(read, Err(StoreError::DeadLetterUnreadable { .. })),
        "{read:?}"
    );
}

/// Two calls to the store on one file, each on a handle of its own.
#[cfg(feature = "delete")]
mod races_delete {
    use super::*;
    use crate::sqlite::{Midway, Point};
    use crate::test_database::pause;
    use angzarr_ports::{BoxFuture, MaybeSend};
    use std::future::Future;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::Notify;

    /// Holds the first transaction that has done its work, before it commits.
    #[derive(Default)]
    struct Hold {
        held: AtomicBool,
        reached: Notify,
        release: Notify,
    }

    impl Midway for Hold {
        fn reached(&self, point: Point) -> BoxFuture<'_, ()> {
            Box::pin(async move {
                if point == Point::Read || self.held.swap(true, Ordering::SeqCst) {
                    return;
                }
                self.reached.notify_one();
                self.release.notified().await;
            })
        }
    }

    struct OneFile(Database);

    impl angzarr_ports::contract::RaceFixture for OneFile {
        type Store = SqliteStore;

        async fn store(&self) -> SqliteStore {
            open(&self.0).await.unwrap()
        }

        /// The second waits for the file's write lock, which the first holds.
        async fn race<A, B, FA, FB>(
            &self,
            first: impl FnOnce(SqliteStore) -> FA,
            second: impl FnOnce(SqliteStore) -> FB,
        ) -> (A, B)
        where
            A: MaybeSend + 'static,
            B: MaybeSend + 'static,
            FA: Future<Output = A> + MaybeSend + 'static,
            FB: Future<Output = B> + MaybeSend + 'static,
        {
            let hold = Arc::new(Hold::default());
            let mut held = self.store().await;
            held.midway = Some(Arc::clone(&hold) as Arc<dyn Midway>);
            let first = tokio::spawn(first(held));
            hold.reached.notified().await;
            let second = second(self.store().await);
            let (second, ()) = tokio::join!(second, async {
                pause(Duration::from_millis(20)).await;
                hold.release.notify_one();
            });
            (first.await.unwrap(), second)
        }
    }

    angzarr_ports::store_contract!(races_delete, #[tokio::test], OneFile(database()));
}
