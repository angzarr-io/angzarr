//! The tables and columns, as sea-query identifiers: the SQL stores' shared
//! ones (angzarr-store-sql's `schema`, re-exported here) and Postgres's own.
//! Every statement names them through these, never as strings. The migrations
//! create the tables (`migrations/postgres/`), but for the catalog's and sqlx's
//! ledger of migrations, which are read.

use sea_query::Iden;

pub(crate) use angzarr_store_sql::schema::*;

/// The catalog's list of tables, `pg_catalog.pg_tables`: where sqlx's ledger is
/// looked for.
#[derive(Iden, Clone, Copy)]
pub(crate) enum PgTables {
    #[iden = "pg_tables"]
    Table,
    #[iden = "pg_catalog"]
    Schema,
    Schemaname,
    Tablename,
}

/// What the migrations make, as [`crate::statements::MADE_IN`] names it: each table
/// with its columns, and the indexes and triggers beside the tables' own keys. It is
/// by name alone: a primary key dropped, a column's type, or the body of a function
/// or an index is not seen.
pub(crate) const MADE: [&str; 22] = [
    "bulk_load(id)",
    "dead_letters(id handler handler_kind domain edition root event failures first_at \
     first_why_kind first_why latest_at latest_why_kind latest_why counts passing_at \
     payload_format)",
    "events(domain edition root sequence command_id page correlation_id recorded_at wire \
     payload_format)",
    "outbox(hearer domain edition root sequence recorded_at)",
    "positions(domain edition root handler next starts start_until)",
    "runtime_state(kind domain edition root component since)",
    "snapshots(domain edition root snapshot wire payload_format)",
    "store_identity(id identity)",
    "wire_stamp(id newest)",
    "dead_letters_by_handler",
    "dead_letters_domain_edition_root_handler_key",
    "dead_letters_that_can_pass",
    "dead_letters_that_count",
    "events_by_command",
    "events_by_time",
    "outbox_by_event",
    "positions_by_handler",
    "a_first_event_handled_takes_its_dead_letter",
    "a_moved_position_takes_its_dead_letter",
    "events_run_on",
    "events_wire_newest",
    "snapshots_wire_newest",
];
