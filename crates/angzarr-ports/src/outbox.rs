//! The outbox's rules, once for every store and with no I/O: who hears of an event, and
//! which entries a step makes and which go with it. What an entry is, and when a store
//! keeps and removes them, is the port's ([`EventStore`](crate::EventStore)).

use crate::time::Timestamp;

/// How many events a write answers for each hearer ([`Written::waiting`]), lowest first.
/// For each, and not for the stream: after an hour without a broker the lowest of a stream
/// are all the broker's, and a handler would not see the event just saved.
///
/// [`Written::waiting`]: crate::Written::waiting
pub const WAITING_PAGE: usize = 64;

/// One who has to hear of an aggregate's events: a handler beside the store that
/// follows it, or what sends its events to a broker. A handler that follows several
/// aggregates is one for each.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Hearer<'a> {
    /// What its entries are kept under: a handler's registered name, as its positions are.
    pub name: &'a str,
    pub aggregate: &'a str,
    /// The start time that it was given: an event recorded before it is nothing that
    /// it has to hear of. Judged once, as the event is saved.
    pub from: Option<Timestamp>,
}

/// What waits for one hearer on the stream that was written.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Waiting {
    pub hearer: String,
    /// The sequences, lowest first, at least one and at most [`WAITING_PAGE`]. As many as
    /// that: there may be more ([`EventStore::waiting`](crate::EventStore::waiting)).
    pub events: Vec<u64>,
}
