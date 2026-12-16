//! SQLite's own tables and columns, as sea-query identifiers, beside the
//! SQL stores' shared ones (angzarr-store-sql's `schema`, re-exported
//! here): its change feed, the backfills its older migrations run once,
//! and what SQLite reads as tables (its pragmas, its schema table). Every
//! statement names them through these, never as strings. The migrations
//! create the tables (`migrations/sqlite/`), but for SQLite's schema table
//! and sqlx's ledger of migrations, which are read.

use sea_query::Iden;

pub(crate) use angzarr_store_sql::schema::*;

/// The change feed (migration 0007): a row per stream written or purged.
#[derive(Iden, Clone, Copy)]
pub(crate) enum Changes {
    Table,
    Seq,
    Domain,
    Edition,
    Root,
    Purged,
}

/// The change feed's identity, one row.
#[derive(Iden, Clone, Copy)]
pub(crate) enum Feed {
    Table,
    Identity,
}

/// The backfills a migration runs once.
#[derive(Iden, Clone, Copy)]
pub(crate) enum Backfills {
    Table,
    Name,
    Done,
}

/// SQLite's `data_version` pragma, as a table.
#[derive(Iden, Clone, Copy)]
pub(crate) enum PragmaDataVersion {
    Table,
    DataVersion,
}

/// SQLite's `integrity_check` pragma, as a table: one row per problem
/// found, or the one row `ok`.
#[derive(Iden, Clone, Copy)]
pub(crate) enum PragmaIntegrityCheck {
    Table,
    IntegrityCheck,
}

/// SQLite's schema table.
#[derive(Iden, Clone, Copy)]
pub(crate) enum SqliteMaster {
    Table,
    Type,
    Name,
}
