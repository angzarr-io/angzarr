//! Tables that are no store's, over a pool of the host's.

use angzarr_ports::StoreError;
use angzarr_store_sql::{SqlRunner, SqlStatement, SqlTables};
use sea_query::{IndexCreateStatement, SqliteQueryBuilder, TableCreateStatement};
use sqlx::sqlite::{SqlitePool, SqliteRow};
use sqlx::AssertSqlSafe;

use crate::error::unavailable;
use crate::sqlite::SqliteDialect;
use crate::statements;

/// What a component of the host's keeps a table of its own through
/// ([`SqlTables`]), over the host's pool. The file may be the event store's: no
/// migration of the store's knows the table, and the store passes over it.
///
/// Each statement is one transaction, and waits for another's lock for as long as
/// the pool's options say.
#[derive(Clone, Debug)]
pub struct SqliteTables {
    pool: SqlitePool,
}

impl SqliteTables {
    /// Tables in the database of `pool`, the host's. Nothing is asked of it yet.
    pub fn on(pool: SqlitePool) -> SqliteTables {
        SqliteTables { pool }
    }
}

impl SqlRunner for SqliteTables {
    type Dialect = SqliteDialect;
    type Row = SqliteRow;

    async fn rows(&mut self, statement: impl SqlStatement) -> Result<Vec<SqliteRow>, StoreError> {
        let (sql, values) = statements::sqlite(&statement);
        let asked = sqlx::query_with(sql, values).fetch_all(&self.pool).await;
        asked.map_err(unavailable)
    }

    async fn execute(&mut self, statement: impl SqlStatement) -> Result<u64, StoreError> {
        let (sql, values) = statements::sqlite(&statement);
        let done = sqlx::query_with(sql, values).execute(&self.pool).await;
        Ok(done.map_err(unavailable)?.rows_affected())
    }
}

impl SqlTables for SqliteTables {
    /// A column holds what its type says (`STRICT`), and the rows are kept by their
    /// key alone (`WITHOUT ROWID`). SQLite lets one writer in at a time, so of two
    /// programs one makes them and the other finds them.
    async fn make(
        &self,
        table: TableCreateStatement,
        index: IndexCreateStatement,
    ) -> Result<(), StoreError> {
        let (table, index) = (
            table
                .to_owned()
                .if_not_exists()
                .extra("STRICT, WITHOUT ROWID")
                .to_string(SqliteQueryBuilder),
            index
                .to_owned()
                .if_not_exists()
                .to_string(SqliteQueryBuilder),
        );
        let made = sqlx::raw_sql(AssertSqlSafe(format!("{table}; {index}")));
        made.execute(&self.pool)
            .await
            .map(drop)
            .map_err(unavailable)
    }
}

#[cfg(test)]
#[path = "tables.test.rs"]
mod tests;
