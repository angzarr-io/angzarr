//! The tables and columns every SQL backend's schema holds, as sea-query
//! identifiers: every shared statement names them through these, never as
//! strings. Each backend's migrations create them; a backend's own tables
//! (its change feed, its catalog) are its own identifiers. The column
//! `domain` holds a stream's aggregate (`Cover.aggregate`): the name is the
//! stored schema's, which the spec does not dictate.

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
    Parent,
}

#[derive(Iden, Clone, Copy)]
pub enum Snapshots {
    Table,
    Domain,
    Edition,
    Root,
    Snapshot,
    Wire,
}

#[derive(Iden, Clone, Copy)]
pub enum Positions {
    Table,
    Domain,
    Edition,
    Root,
    Handler,
    Next,
}

#[derive(Iden, Clone, Copy)]
pub enum Outbox {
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

/// Dead letters: `id` the store's row number, the rest the letter's key
/// and its bytes.
#[derive(Iden, Clone, Copy)]
pub enum DeadLetters {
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

/// Each replay of a dead letter, `n` its place among the letter's.
#[derive(Iden, Clone, Copy)]
pub enum DeadLetterReplays {
    Table,
    Letter,
    N,
    ReplayedAt,
    Outcome,
    OutcomeAt,
    WhyKind,
    Why,
}

/// The runtime's operational state: a row per record, its kind first. A
/// suspension's row: `''` for every handler, an empty root for every root.
#[derive(Iden, Clone, Copy)]
pub enum RuntimeState {
    Table,
    Kind,
    Domain,
    Root,
    Component,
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

/// The timeline a stream reads in its edition, a common table expression
/// of the reads (`statements::chain`): each edition back to main, with the
/// sequence its rows are read below.
#[derive(Iden, Clone, Copy)]
pub enum Chain {
    Table,
    Edition,
    Upto,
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

impl Keyed for DeadLetters {
    const KEY: [Self; 3] = [DeadLetters::Domain, DeadLetters::Edition, DeadLetters::Root];
}
