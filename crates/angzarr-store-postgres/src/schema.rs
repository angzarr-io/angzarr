//! Postgres's own tables and columns, as sea-query identifiers, beside the
//! SQL stores' shared ones (angzarr-store-sql's `schema`, re-exported
//! here): the stream heads, the change feed, the commit log, the events'
//! tombstone flag. Every statement names them through these, never as
//! strings. The migrations create them (`migrations/postgres/`), but for
//! sqlx's ledger of migrations, which it makes.

use sea_query::Iden;

pub(crate) use angzarr_store_sql::schema::*;

/// Each stream with rows of its own and the sequence past its last
/// (migration 0001): what orders appends, kept by a trigger.
#[derive(Iden, Clone, Copy)]
pub(crate) enum StreamHeads {
    Table,
    Domain,
    Edition,
    Root,
    NextSequence,
}

/// The events' tombstone flag (migration 0001): whether a page holds the
/// tombstone's type URL, generated from it.
#[cfg(feature = "purge")]
#[derive(Iden, Clone, Copy)]
pub(crate) enum EventsTombstone {
    #[iden = "tombstone"]
    Tombstone,
}

/// The change feed (migration 0001): a row per stream a transaction wrote
/// or purged, keyed by the transaction's full id and its place.
#[derive(Iden, Clone, Copy)]
pub(crate) enum Changes {
    Table,
    Tx,
    Seq,
    Domain,
    Edition,
    Root,
    Purged,
}

/// The change feed's identity and the last change it forgot, one row.
#[derive(Iden, Clone, Copy)]
pub(crate) enum Feed {
    Table,
    Identity,
    FloorTx,
    FloorSeq,
}

/// The commit log (migration 0001): a row per committed transaction that
/// changed anything.
#[derive(Iden, Clone, Copy)]
pub(crate) enum Commits {
    Table,
    Seq,
}

/// The commit log's trim epoch, one row.
#[derive(Iden, Clone, Copy)]
pub(crate) enum CommitEpoch {
    Table,
    Epoch,
}

/// The catalog's view of the tables, `pg_catalog.pg_tables`: where sqlx's
/// ledger is looked for.
#[derive(Iden, Clone, Copy)]
pub(crate) enum PgTables {
    #[iden = "pg_tables"]
    Table,
    #[iden = "pg_catalog"]
    Schema,
    Schemaname,
    Tablename,
}
