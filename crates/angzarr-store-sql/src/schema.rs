//! The tables and columns that every SQL store has, as sea-query identifiers:
//! every statement names them through these, never as strings. Each store's
//! migrations create the tables, but for sqlx's ledger of migrations, which is
//! read. The column `domain` holds a stream's aggregate (`Cover.aggregate`): the
//! name is the stored schema's, which the spec does not dictate.

use sea_query::Iden;

#[derive(Iden, Clone, Copy)]
pub enum Events {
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
    PayloadFormat,
}

#[derive(Iden, Clone, Copy)]
pub enum Snapshots {
    Table,
    Domain,
    Edition,
    Root,
    Snapshot,
    Wire,
    PayloadFormat,
}

#[derive(Iden, Clone, Copy)]
pub enum Positions {
    Table,
    Domain,
    Edition,
    Root,
    Handler,
    Next,
    Starts,
    StartUntil,
    Compensates,
}

/// Dead letters: one that holds a handler at a stream's event at most, and one of each
/// event behind it, `id` the store's row number.
#[derive(Iden, Clone, Copy, PartialEq)]
pub enum DeadLetters {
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
    Behind,
    PayloadFormat,
}

/// Who has yet to have which event.
#[derive(Iden, Clone, Copy)]
pub enum Outbox {
    Table,
    Hearer,
    Domain,
    Edition,
    Root,
    Sequence,
    RecordedAt,
}

/// The runtime's operational state: a row
/// per record, its kind first. A suspension's row: edition `''` for main, root
/// `x''` and edition `''` for the whole aggregate, and domain `''` too for the
/// whole handler.
#[derive(Iden, Clone, Copy)]
pub enum RuntimeState {
    Table,
    Kind,
    Domain,
    Edition,
    Root,
    Component,
    Since,
}

/// The store's identity, one row.
#[derive(Iden, Clone, Copy)]
pub enum StoreIdentity {
    Table,
    Identity,
}

/// An import's mark, a row while its rows land.
#[derive(Iden, Clone, Copy)]
pub enum BulkLoad {
    Table,
    Id,
}

/// The store's wire stamp, one row.
#[derive(Iden, Clone, Copy)]
pub enum WireStamp {
    Table,
    Id,
    Oldest,
    Newest,
}

/// sqlx's ledger of the migrations applied.
#[derive(Iden, Clone, Copy)]
pub enum SqlxMigrations {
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
pub trait Keyed: Iden + Copy + 'static {
    /// The key's columns: domain (the aggregate), edition, root.
    const KEY: [Self; 3];
}

impl Keyed for Events {
    const KEY: [Self; 3] = [Events::Domain, Events::Edition, Events::Root];
}

impl Keyed for Snapshots {
    const KEY: [Self; 3] = [Snapshots::Domain, Snapshots::Edition, Snapshots::Root];
}

impl Keyed for Positions {
    const KEY: [Self; 3] = [Positions::Domain, Positions::Edition, Positions::Root];
}

impl Keyed for Outbox {
    const KEY: [Self; 3] = [Outbox::Domain, Outbox::Edition, Outbox::Root];
}

/// A table of entries: a row for each event that waits for a hearer. The statements that read
/// and remove entries are of the one they are given.
pub trait EntryTable: Keyed {
    const TABLE: Self;
    const HEARER: Self;
    const SEQUENCE: Self;
    /// When the event was recorded.
    const RECORDED_AT: Self;
}

impl EntryTable for Outbox {
    const TABLE: Self = Outbox::Table;
    const HEARER: Self = Outbox::Hearer;
    const SEQUENCE: Self = Outbox::Sequence;
    const RECORDED_AT: Self = Outbox::RecordedAt;
}

impl Keyed for DeadLetters {
    const KEY: [Self; 3] = [DeadLetters::Domain, DeadLetters::Edition, DeadLetters::Root];
}
