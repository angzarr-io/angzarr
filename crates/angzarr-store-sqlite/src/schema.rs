//! The tables and columns, as sea-query identifiers: the SQL stores' shared
//! ones (angzarr-store-sql's `schema`, re-exported here) and SQLite's own.
//! Every statement names them through these, never as strings. The migrations
//! create the tables (`migrations/sqlite/`), but for SQLite's schema table and
//! sqlx's ledger of migrations, which are read.

use sea_query::Iden;

pub(crate) use angzarr_store_sql::schema::*;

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
    Sql,
}

/// Each table of the store's, at the build's last migration, with its columns.
pub(crate) const TABLES: [(&str, &[&str]); 13] = [
    ("backfills", &["name", "done"]),
    (
        "buffered_facts",
        &[
            "domain",
            "edition",
            "root",
            "sequence",
            "recorded_at",
            "page",
            "wire",
        ],
    ),
    ("bulk_load", &["id"]),
    (
        "dead_letters",
        &[
            "id",
            "handler",
            "handler_kind",
            "domain",
            "edition",
            "root",
            "event",
            "failures",
            "first_at",
            "first_why_kind",
            "first_why",
            "latest_at",
            "latest_why_kind",
            "latest_why",
            "counts",
            "passing_at",
            "behind",
        ],
    ),
    (
        "events",
        &[
            "domain",
            "edition",
            "root",
            "sequence",
            "command_id",
            "page",
            "correlation_id",
            "recorded_at",
            "parent",
            "wire",
        ],
    ),
    ("feeds", &["domain", "edition", "root", "next", "place"]),
    (
        "outbox",
        &[
            "hearer",
            "domain",
            "edition",
            "root",
            "sequence",
            "recorded_at",
        ],
    ),
    (
        "positions",
        &[
            "domain",
            "edition",
            "root",
            "handler",
            "next",
            "starts",
            "start_until",
            "compensates",
        ],
    ),
    (
        "runtime_state",
        &["kind", "domain", "edition", "root", "component", "since"],
    ),
    ("seen_facts", &["domain", "fact_id", "seen_at"]),
    (
        "snapshots",
        &["domain", "edition", "root", "snapshot", "wire"],
    ),
    ("store_identity", &["id", "identity"]),
    ("wire_stamp", &["id", "oldest", "newest"]),
];

/// The indexes and triggers of those tables.
pub(crate) const RULES: [&str; 16] = [
    "a_first_event_handled_takes_its_letter",
    "a_moved_position_takes_its_letter",
    "buffered_facts_wire_newest",
    "dead_letters_by_handler",
    "dead_letters_that_can_pass",
    "dead_letters_that_count",
    "events_by_command",
    "events_by_correlation",
    "events_by_time",
    "events_of_editions",
    "events_run_on",
    "events_wire_newest",
    "outbox_by_event",
    "seen_facts_by_age",
    "snapshots_wire_newest_insert",
    "snapshots_wire_newest_update",
];
