//! What runs a statement: a store's connection, and a pool that a table of its own
//! is reached by.

use std::future::Future;

use angzarr_ports::StoreError;
use sea_query::{IndexCreateStatement, QueryStatementWriter, TableCreateStatement};
use sqlx::{ColumnIndex, Decode, Row, Type};

use crate::statements::Built;
use crate::Dialect;

/// A statement sea-query built, to be rendered as the database's text.
pub trait SqlStatement: QueryStatementWriter + Send {}

impl<T: QueryStatementWriter + Send> SqlStatement for T {}

/// One row a statement answered: the values in its columns, by place.
pub trait Stored: Send {
    fn text(&self, at: usize) -> Result<String, sqlx::Error>;
    fn bytes(&self, at: usize) -> Result<Vec<u8>, sqlx::Error>;
    fn bytes_or_none(&self, at: usize) -> Result<Option<Vec<u8>>, sqlx::Error>;
    fn number(&self, at: usize) -> Result<i64, sqlx::Error>;
    fn number_or_none(&self, at: usize) -> Result<Option<i64>, sqlx::Error>;
    /// The name of the column at `at`.
    fn column(&self, at: usize) -> &str;
}

impl<R> Stored for R
where
    R: Row + Send,
    usize: ColumnIndex<R>,
    for<'r> String: Decode<'r, R::Database> + Type<R::Database>,
    for<'r> Vec<u8>: Decode<'r, R::Database> + Type<R::Database>,
    for<'r> i64: Decode<'r, R::Database> + Type<R::Database>,
{
    fn text(&self, at: usize) -> Result<String, sqlx::Error> {
        self.try_get(at)
    }
    fn bytes(&self, at: usize) -> Result<Vec<u8>, sqlx::Error> {
        self.try_get(at)
    }
    fn bytes_or_none(&self, at: usize) -> Result<Option<Vec<u8>>, sqlx::Error> {
        self.try_get(at)
    }
    fn number(&self, at: usize) -> Result<i64, sqlx::Error> {
        self.try_get(at)
    }
    fn number_or_none(&self, at: usize) -> Result<Option<i64>, sqlx::Error> {
        self.try_get(at)
    }
    fn column(&self, at: usize) -> &str {
        sqlx::Column::name(Row::column(self, at))
    }
}

/// What runs statements in one database, and answers in the port's errors.
pub trait SqlRunner: Send {
    type Dialect: Dialect;
    type Row: Stored;

    /// The rows `statement` answers.
    fn rows(
        &mut self,
        statement: impl SqlStatement,
    ) -> impl Future<Output = Result<Vec<Self::Row>, StoreError>> + Send;

    /// `statement` run: how many rows it changed.
    fn execute(
        &mut self,
        statement: impl SqlStatement,
    ) -> impl Future<Output = Result<u64, StoreError>> + Send;

    /// `insert`, as sea-query built it, run.
    fn insert(&mut self, insert: Built) -> impl Future<Output = Result<u64, StoreError>> + Send {
        async move {
            let insert = insert.map_err(Self::Dialect::unbuildable)?;
            self.execute(insert).await
        }
    }
}

/// A table of a component's own, outside any store, in whichever database the host
/// gives it: what makes the table, and runs statements on it, each in a transaction
/// of its own.
pub trait SqlTables: SqlRunner + Clone + Sync {
    /// `table` and its `index` made, those that are not there. Several programs may
    /// ask for them at once. The table has a primary key.
    fn make(
        &self,
        table: TableCreateStatement,
        index: IndexCreateStatement,
    ) -> impl Future<Output = Result<(), StoreError>> + Send;
}
