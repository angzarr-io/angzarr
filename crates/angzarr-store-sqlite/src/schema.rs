//! The tables and columns, as sea-query identifiers: every statement names
//! them through these, never as strings. Each backend's migrations create
//! the tables (`migrations/<backend>/`). The column `domain` holds a
//! stream's aggregate (`Cover.aggregate`): the name is the stored schema's,
//! which the spec does not dictate.

use sea_query::Iden;

#[derive(Iden)]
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

#[derive(Iden)]
pub(crate) enum Snapshots {
    Table,
    Domain,
    Edition,
    Root,
    Snapshot,
    Wire,
}
