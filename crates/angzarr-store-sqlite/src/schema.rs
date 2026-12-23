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
    Parent,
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
    Waiting,
    Target,
}

#[derive(Iden, Clone, Copy)]
pub(crate) enum Outbox {
    Table,
    Id,
    Origin,
    Message,
    Edition,
    Domain,
    StreamEdition,
    Root,
    Sequence,
    Place,
    Trigger,
}

/// Dead letters (migrations 0006 and 0014): `id` the store's row number,
/// the rest the letter's key and its bytes.
#[derive(Iden, Clone, Copy)]
pub(crate) enum DeadLetters {
    Table,
    Id,
    Domain,
    Edition,
    Root,
    AtKind,
    At,
    Component,
    Letter,
}

/// Each replay of a dead letter (migration 0014), `n` its place among the
/// letter's.
#[derive(Iden, Clone, Copy)]
pub(crate) enum DeadLetterReplays {
    Table,
    Letter,
    N,
    ReplayedAt,
    Outcome,
    OutcomeAt,
    WhyKind,
    Why,
    Warnings,
    Preview,
    HeldBy,
}

/// The park marks (migration 0016): a row per letter in a receiver's mark
/// on a stream.
#[derive(Iden, Clone, Copy)]
pub(crate) enum ParkMarks {
    Table,
    Letter,
    Component,
    Domain,
    Edition,
    Root,
}

/// The feed park marks (migration 0018): a row per letter in an
/// ingester's mark on a feed.
#[derive(Iden, Clone, Copy)]
pub(crate) enum FeedParkMarks {
    Table,
    Letter,
    Component,
    Feed,
    Held,
    Past,
}

/// The runtime's operational state (migrations 0013 and 0020): a row per
/// record, its kind first. A suspension's row: `''` for every handler,
/// edition `''` for main, and `x''` for the whole aggregate, its edition
/// `''`.
#[derive(Iden, Clone, Copy)]
pub(crate) enum RuntimeState {
    Table,
    Kind,
    Domain,
    Edition,
    Root,
    Component,
}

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

/// The store's identity (migration 0017), one row.
#[derive(Iden, Clone, Copy)]
pub(crate) enum StoreIdentity {
    Table,
    Identity,
}

/// Each follower's place in the change feed (migration 0015), by key.
#[derive(Iden, Clone, Copy)]
pub(crate) enum FeedCursors {
    Table,
    Key,
    Cursor,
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

/// The timeline a stream reads in its edition, a common table expression
/// of the reads (`statements::chain`): each edition back to main, with the
/// sequence its rows are read below.
#[derive(Iden, Clone, Copy)]
pub(crate) enum Chain {
    Table,
    Edition,
    Upto,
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

impl Keyed for ParkMarks {
    const KEY: [Self; 3] = [ParkMarks::Domain, ParkMarks::Edition, ParkMarks::Root];
}
