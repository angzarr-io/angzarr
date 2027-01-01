//! Tables that are no store's, over the host's connections.

use angzarr_ports::StoreError;
use angzarr_store_sql::{SqlRunner, SqlStatement, SqlTables};
use sea_query::{
    IndexCreateStatement, PostgresQueryBuilder, TableCreateStatement, TableName, TableRef,
};
use sqlx::postgres::PgRow;
use sqlx::{raw_sql, AssertSqlSafe};

use crate::error::{unavailable, untabled};
use crate::pooled::keeps_names_apart;
use crate::statements;
use crate::store::{begin_write, locked, Locks, PostgresConnections, PostgresDialect, Settings};

/// What a component of the host's keeps a table of its own through
/// ([`SqlTables`]), over the host's connections. The table is in the
/// connections' schema, and no migration of the store's knows it.
///
/// Each statement is one transaction. A server that says nothing is waited for as
/// a store waits ([`Settings::answer_timeout`]), unless the host says otherwise
/// ([`PostgresTables::with_settings`]).
#[derive(Clone)]
pub struct PostgresTables {
    held: PostgresConnections,
    settings: Settings,
}

impl PostgresTables {
    /// Tables in the database of `connections`, the host's. Nothing is asked of it
    /// yet.
    pub fn on(connections: PostgresConnections) -> PostgresTables {
        PostgresTables {
            held: connections,
            settings: Settings::default(),
        }
    }

    /// These tables, whose calls wait as `settings` say: a store's, until given. A
    /// statement here is a small one, so [`Settings::answer_timeout`] may be far
    /// shorter than a store's, whose delete can take long.
    #[must_use]
    pub fn with_settings(self, settings: Settings) -> PostgresTables {
        PostgresTables { settings, ..self }
    }
}

impl SqlRunner for PostgresTables {
    type Dialect = PostgresDialect;
    type Row = PgRow;

    /// `statement` only reads.
    async fn rows(&mut self, statement: impl SqlStatement) -> Result<Vec<PgRow>, StoreError> {
        let statement = statements::postgres(&statement);
        let mut conn = self.held.one_read(&self.settings).await?;
        conn.rows(statement).await.map_err(untabled)
    }

    async fn execute(&mut self, statement: impl SqlStatement) -> Result<u64, StoreError> {
        let statement = statements::postgres(&statement);
        let begin = begin_write(&self.settings);
        let mut conn = self.held.begin(begin, &self.settings).await?;
        let changed = conn.execute(statement).await.map_err(untabled)?;
        conn.commit().await.map_err(untabled)?;
        Ok(changed)
    }
}

impl SqlTables for PostgresTables {
    /// Looked for first: a user who may not make a table can have had it made by one who
    /// may. The index came with it, in one transaction.
    ///
    /// One program at a time makes tables: `IF NOT EXISTS` looks at what is
    /// committed, so of two at once the second would fail on the name.
    async fn make(
        &self,
        table: TableCreateStatement,
        index: IndexCreateStatement,
    ) -> Result<(), StoreError> {
        if let Some(TableRef::Table(TableName(_, name), _)) = table.get_table_name() {
            let made = statements::made(name.to_string());
            if !self.clone().rows(made).await?.is_empty() {
                return Ok(());
            }
        }
        keeps_names_apart(&self.held, &self.settings).await?;
        let (table, index) = (
            table
                .to_owned()
                .if_not_exists()
                .to_string(PostgresQueryBuilder),
            index
                .to_owned()
                .if_not_exists()
                .to_string(PostgresQueryBuilder),
        );
        let made = raw_sql(AssertSqlSafe(format!("{table}; {index}")));
        let mut tx = self
            .held
            .begin(begin_write(&self.settings), &self.settings)
            .await?;
        locked(&mut tx, Locks::tables()).await?;
        let (conn, patience) = tx.asks();
        patience
            .until(made.execute(conn))
            .await
            .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)
    }
}
