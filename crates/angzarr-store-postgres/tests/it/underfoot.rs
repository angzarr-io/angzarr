//! The store held to the ports' suite of a store whose rows others can reach (sections
//! `rows*`): a test reaches them on a connection of its own to the store's database.
//! The races are in `races.rs`.

use angzarr_ports::contract::{RowsFixture, Value};
use angzarr_ports::StreamRef;
use angzarr_store_postgres::sqlx::{self, AssertSqlSafe};
use angzarr_store_postgres::PostgresStore;

use crate::server::Database;

/// Stores, each on a database of its own.
struct Databases;

/// What the server says of a value that a column's type or a table's rule does not
/// take: datatype_mismatch, check_violation, and data_exception's class.
const NOT_TAKEN: [&str; 3] = ["42804", "23514", "22"];

/// `ran`'s SQLSTATE where the server refused the statement.
fn refused<T>(ran: Result<T, sqlx::Error>) -> Option<(String, String)> {
    let refused = ran.err()?;
    let database = refused.as_database_error().expect("the server's refusal");
    let state = database.code().unwrap_or_default().into_owned();
    Some((state, database.message().to_string()))
}

impl RowsFixture for Databases {
    type Store = PostgresStore;
    type Location = Database;

    async fn store(&self) -> (Database, PostgresStore) {
        let database = Database::new().await;
        let store = database.open().await;
        (database, store)
    }

    async fn insert(
        &self,
        at: &Database,
        stream: StreamRef<'_>,
        events: &[(u64, Vec<u8>)],
    ) -> bool {
        let sequences: Vec<i64> = (events.iter())
            .map(|(sequence, _)| i64::try_from(*sequence).expect("small"))
            .collect();
        let pages: Vec<Vec<u8>> = events.iter().map(|(_, page)| page.clone()).collect();
        let inserted = sqlx::query(
            "INSERT INTO events (domain, edition, root, sequence, page, wire, payload_format) \
             SELECT $1, $2, $3, one.sequence, one.page, 1, 'protobuf' \
             FROM unnest($4::bigint[], $5::bytea[]) WITH ORDINALITY AS one(sequence, page, at) \
             ORDER BY one.at",
        )
        .bind(stream.aggregate.to_string())
        .bind(stream.edition.unwrap_or_default().to_string())
        .bind(stream.root.as_bytes().to_vec())
        .bind(sequences)
        .bind(pages)
        .execute(&mut at.connect().await)
        .await;
        let Some((_, message)) = refused(inserted) else {
            return true;
        };
        assert!(message.contains("sequence-not-contiguous"), "{message}");
        false
    }

    async fn remove(&self, at: &Database, sequence: u64) {
        let gone = format!("DELETE FROM events WHERE sequence = {sequence}");
        assert_eq!(changed(at, &gone).await, Some(1), "{gone}");
    }

    /// A value of another type than the column's is not taken: the server would make a
    /// text of bytes, which is a sound one.
    async fn damage(&self, at: &Database, table: &str, column: &str, value: Value) -> bool {
        let value = match value {
            Value::Bytes(bytes) => {
                let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
                format!("'\\x{hex}'::bytea")
            }
            Value::Text(text) => format!("'{text}'::text"),
            Value::Number(number) => format!("({number})::bigint"),
        };
        let damaged = format!(
            "UPDATE {table} SET {column} = {value} \
             WHERE pg_typeof({column}) = pg_typeof({value})"
        );
        changed(at, &damaged).await.is_some_and(|rows| rows > 0)
    }

    async fn keep_snapshots(&self, at: &Database) {
        at.run(
            "CREATE FUNCTION keep_snapshots() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN RAISE EXCEPTION 'snapshots are kept'; END $$; \
             CREATE TRIGGER keep_snapshots BEFORE DELETE ON snapshots \
             FOR EACH ROW EXECUTE FUNCTION keep_snapshots();",
        )
        .await;
    }
}

/// How many rows `sql` changed; none where the server did not take its value.
async fn changed(at: &Database, sql: &str) -> Option<u64> {
    let ran = sqlx::query(AssertSqlSafe(sql.to_string()))
        .execute(&mut at.connect().await)
        .await;
    let changed = ran.as_ref().ok().map(|done| done.rows_affected());
    if let Some((state, message)) = refused(ran) {
        let not_taken = NOT_TAKEN.iter().any(|class| state.starts_with(class));
        assert!(not_taken, "{sql}: {state} {message}");
    }
    changed
}

mod rows {
    use super::*;
    angzarr_ports::store_contract!(rows, #[tokio::test], Databases);
}

mod rows_import {
    use super::*;
    angzarr_ports::store_contract!(rows_import, #[tokio::test], Databases);
}

mod rows_dead_letters {
    use super::*;
    angzarr_ports::store_contract!(rows_dead_letters, #[tokio::test], Databases);
}

mod rows_suspensions {
    use super::*;
    angzarr_ports::store_contract!(rows_suspensions, #[tokio::test], Databases);
}

#[cfg(feature = "delete")]
mod rows_delete {
    use super::*;
    angzarr_ports::store_contract!(rows_delete, #[tokio::test], Databases);
}

#[cfg(feature = "delete")]
mod rows_list_streams_delete {
    use super::*;
    angzarr_ports::store_contract!(rows_list_streams_delete, #[tokio::test], Databases);
}
