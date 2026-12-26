//! The tables and columns, as sea-query identifiers: every statement names
//! them through these, never as strings. Each backend's migrations create
//! the tables (`migrations/<backend>/`), but for SQLite's schema table and
//! sqlx's ledger of migrations, which are read. The column `domain` holds a
//! stream's aggregate (`Cover.aggregate`): the name is the stored schema's,
//! which the spec does not dictate.

use sea_query::Iden;

#[derive(Iden, Clone, Copy)]
pub(crate) enum Events {
    Table,
    Domain,
    Edition,
    Root,
    Sequence,
    CommandId,
    Page,
    CorrelationId,
    RecordedAt,
    Wire,
}

#[derive(Iden, Clone, Copy)]
pub(crate) enum Snapshots {
    Table,
    Domain,
    Edition,
    Root,
    Snapshot,
    Wire,
}

/// Each reactor's state on each stream it reacts to (migration 0019).
#[derive(Iden, Clone, Copy)]
pub(crate) enum ReactorStates {
    Table,
    Domain,
    Edition,
    Root,
    Reactor,
    State,
    Version,
    Wire,
}

#[derive(Iden, Clone, Copy)]
pub(crate) enum Positions {
    Table,
    Domain,
    Edition,
    Root,
    Handler,
    Next,
}

/// Dead letters (migrations 0023 to 0025): one of a handler and a stream at
/// most, `id` the store's row number.
#[derive(Iden, Clone, Copy, PartialEq)]
pub(crate) enum DeadLetters {
    Table,
    Id,
    Handler,
    HandlerKind,
    Domain,
    Edition,
    Root,
    Event,
    Failures,
    FirstAt,
    FirstWhyKind,
    FirstWhy,
    LatestAt,
    LatestWhyKind,
    LatestWhy,
    Counts,
    PassingAt,
}

/// The runtime's operational state (migrations 0013, 0020 and 0024): a row
/// per record, its kind first. A suspension's row: edition `''` for main, root
/// `x''` and edition `''` for the whole aggregate, and domain `''` too for the
/// whole handler.
#[derive(Iden, Clone, Copy)]
pub(crate) enum RuntimeState {
    Table,
    Kind,
    Domain,
    Edition,
    Root,
    Component,
    Since,
}

/// The store's identity (migration 0017), one row.
#[derive(Iden, Clone, Copy)]
pub(crate) enum StoreIdentity {
    Table,
    Identity,
}

/// An import's mark (migration 0011), a row while its rows land.
#[derive(Iden, Clone, Copy)]
pub(crate) enum BulkLoad {
    Table,
    Id,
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
    Sql,
}

/// The store's wire stamp (migration 0009), one row.
#[derive(Iden, Clone, Copy)]
pub(crate) enum WireStamp {
    Table,
    Id,
    Oldest,
    Newest,
}

/// sqlx's ledger of the migrations applied.
#[derive(Iden, Clone, Copy)]
pub(crate) enum SqlxMigrations {
    #[iden = "_sqlx_migrations"]
    Table,
    Version,
    Description,
    InstalledOn,
    Success,
    Checksum,
    ExecutionTime,
}

/// A table whose rows are keyed by stream.
pub(crate) trait Keyed: Iden + Copy + 'static {
    /// The key's columns: domain (the aggregate), edition, root.
    const KEY: [Self; 3];
}

impl Keyed for Events {
    const KEY: [Self; 3] = [Events::Domain, Events::Edition, Events::Root];
}

impl Keyed for Snapshots {
    const KEY: [Self; 3] = [Snapshots::Domain, Snapshots::Edition, Snapshots::Root];
}

impl Keyed for ReactorStates {
    const KEY: [Self; 3] = [
        ReactorStates::Domain,
        ReactorStates::Edition,
        ReactorStates::Root,
    ];
}

/// A table of encoded `Snapshot`s, each with the wire version that wrote
/// it: the statements over them are the same.
pub(crate) trait KeepsSnapshots: Keyed {
    const TABLE: Self;
    /// The column telling a stream's rows apart by reactor; none where a
    /// stream has one row, its own.
    const REACTOR: Option<Self>;
    /// The column counting a row's writes; none where they are not counted.
    const VERSION: Option<Self>;
    const SNAPSHOT: Self;
    const WIRE: Self;
}

impl KeepsSnapshots for Snapshots {
    const TABLE: Self = Snapshots::Table;
    const REACTOR: Option<Self> = None;
    const VERSION: Option<Self> = None;
    const SNAPSHOT: Self = Snapshots::Snapshot;
    const WIRE: Self = Snapshots::Wire;
}

impl KeepsSnapshots for ReactorStates {
    const TABLE: Self = ReactorStates::Table;
    const REACTOR: Option<Self> = Some(ReactorStates::Reactor);
    const VERSION: Option<Self> = Some(ReactorStates::Version);
    const SNAPSHOT: Self = ReactorStates::State;
    const WIRE: Self = ReactorStates::Wire;
}

impl Keyed for Positions {
    const KEY: [Self; 3] = [Positions::Domain, Positions::Edition, Positions::Root];
}

impl Keyed for DeadLetters {
    const KEY: [Self; 3] = [DeadLetters::Domain, DeadLetters::Edition, DeadLetters::Root];
}

/// Each table of the store's, at the build's last migration, with its columns.
pub(crate) const TABLES: [(&str, &[&str]); 10] = [
    ("backfills", &["name", "done"]),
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
    (
        "positions",
        &["domain", "edition", "root", "handler", "next"],
    ),
    (
        "reactor_states",
        &[
            "domain", "edition", "root", "reactor", "state", "version", "wire",
        ],
    ),
    (
        "runtime_state",
        &["kind", "domain", "edition", "root", "component", "since"],
    ),
    (
        "snapshots",
        &["domain", "edition", "root", "snapshot", "wire"],
    ),
    ("store_identity", &["id", "identity"]),
    ("wire_stamp", &["id", "oldest", "newest"]),
];

/// The indexes and triggers of those tables.
pub(crate) const RULES: [&str; 15] = [
    "a_first_event_handled_takes_its_letter",
    "a_moved_position_takes_its_letter",
    "dead_letters_by_handler",
    "dead_letters_that_can_pass",
    "dead_letters_that_count",
    "events_by_command",
    "events_by_correlation",
    "events_by_time",
    "events_of_editions",
    "events_run_on",
    "events_wire_newest",
    "reactor_states_wire_newest_insert",
    "reactor_states_wire_newest_update",
    "snapshots_wire_newest_insert",
    "snapshots_wire_newest_update",
];
