//! The command half: what a frontend implements to take commands and facts
//! (and to end an edition, the one administration that writes), and why a
//! request was not served.

use angzarr_coordinator_base::{Answer, Answered, Code, Coded, Refusal};
use angzarr_ports::{BoxFuture, MaybeSend, MaybeSync};
use angzarr_proto::v1::{CommandBook, Cover, Projection, ReferenceBook};

use crate::{Arrival, Hidden, Reach, Served, Unimplemented};

/// What a sync form answers when accepted: the input's [`Answered`] and the
/// named projectors' projections, one per projector named.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Synced {
    pub answered: Answered,
    pub projections: Vec<Projection>,
}

/// The command half of a coordinator, the server direction of its input
/// RPCs (command-handling.md §1, decision 14.121): what a frontend (the
/// embedded host's `App`, a distributed pipeline) implements. Commands take
/// `Handle`, `HandleAsync` and `HandleSync`, each answered accepted or
/// refused ([`Answer`], both OK); facts take `Record` and `RecordSync`,
/// answered accepted alone (a fact is never refused). Each takes either
/// provenance: there is no framework-only entry point. `handle` is
/// required; the others answer UNIMPLEMENTED with a key
/// ([`Unimplemented`]) until the frontend takes them. Object-safe: the
/// futures are boxed, `Send` on every target but wasm32.
pub trait Commands: MaybeSend + MaybeSync {
    /// What a failed input is: it answers as a [`Coded`] status (never a
    /// refusal, which is an OK [`Answer`]), and a refusal of the edge's own
    /// (an unimplemented operation, a malformed input) is one.
    type Failure: Refusal + From<Coded> + MaybeSend;

    /// The frontend's own answer for an aggregate it does not serve: what a
    /// hidden aggregate is answered as, so a caller cannot tell hidden from
    /// missing.
    fn unknown_aggregate(&self, aggregate: &str) -> Self::Failure;

    /// DECISION: one command, answered accepted or refused.
    fn handle<'a>(&'a self, book: CommandBook) -> BoxFuture<'a, Result<Answer, Self::Failure>>;

    /// ASYNC: validate, assign ids, enqueue and return; no decision comes
    /// back.
    fn handle_async<'a>(&'a self, book: CommandBook) -> BoxFuture<'a, Result<(), Self::Failure>> {
        let _ = book;
        unimplemented("handle_async")
    }

    /// SIMPLE: as `handle`, and waits for the named projectors.
    fn handle_sync<'a>(
        &'a self,
        book: CommandBook,
        projectors: Vec<String>,
    ) -> BoxFuture<'a, Result<Answer<Synced>, Self::Failure>> {
        let _ = (book, projectors);
        unimplemented("handle_sync")
    }

    /// One fact, recorded and answered accepted.
    fn record<'a>(&'a self, book: ReferenceBook) -> BoxFuture<'a, Result<Answered, Self::Failure>> {
        let _ = book;
        unimplemented("record")
    }

    /// As `record`, and waits for the named projectors.
    fn record_sync<'a>(
        &'a self,
        book: ReferenceBook,
        projectors: Vec<String>,
    ) -> BoxFuture<'a, Result<Synced, Self::Failure>> {
        let _ = (book, projectors);
        unimplemented("record_sync")
    }

    /// `EndEdition`: every stream of edition `name` ended, all or none
    /// ([`angzarr_coordinator_base::end_edition`] is the store side).
    fn end_edition<'a>(&'a self, name: String) -> BoxFuture<'a, Result<(), Self::Failure>> {
        let _ = name;
        unimplemented("end_edition")
    }
}

/// `operation` answered UNIMPLEMENTED, keyed.
fn unimplemented<'a, T: 'a, F: From<Coded> + 'a>(
    operation: &'static str,
) -> BoxFuture<'a, Result<T, F>> {
    Box::pin(async move { Err(Unimplemented { operation }.coded().into()) })
}

/// A coordinator with no command half: what the edge is generic over where a
/// frontend serves reads alone. Every input answers UNIMPLEMENTED,
/// `DISTRIBUTED_REASON_COMMANDS_NOT_SERVED`, with the aggregate, and so does
/// `EndEdition` (with no aggregate).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NoCommands;

/// A coordinator with no command half serves no aggregate: every input is
/// refused as unserved, and answered `commands-not-served` with its aggregate.
impl Served for NoCommands {
    fn reach(&self, aggregate: &str) -> Reach {
        let _ = aggregate;
        Reach::None
    }
}

impl Commands for NoCommands {
    type Failure = Coded;

    fn unknown_aggregate(&self, aggregate: &str) -> Coded {
        not_served(aggregate)
    }

    fn handle<'a>(&'a self, book: CommandBook) -> BoxFuture<'a, Result<Answer, Coded>> {
        refuse(book.cover.as_ref())
    }

    fn handle_async<'a>(&'a self, book: CommandBook) -> BoxFuture<'a, Result<(), Coded>> {
        refuse(book.cover.as_ref())
    }

    fn handle_sync<'a>(
        &'a self,
        book: CommandBook,
        projectors: Vec<String>,
    ) -> BoxFuture<'a, Result<Answer<Synced>, Coded>> {
        let _ = projectors;
        refuse(book.cover.as_ref())
    }

    fn record<'a>(&'a self, book: ReferenceBook) -> BoxFuture<'a, Result<Answered, Coded>> {
        refuse(book.cover.as_ref())
    }

    fn record_sync<'a>(
        &'a self,
        book: ReferenceBook,
        projectors: Vec<String>,
    ) -> BoxFuture<'a, Result<Synced, Coded>> {
        let _ = projectors;
        refuse(book.cover.as_ref())
    }

    fn end_edition<'a>(&'a self, name: String) -> BoxFuture<'a, Result<(), Coded>> {
        let _ = name;
        refuse(None)
    }
}

/// The input to `cover` refused as not served.
fn refuse<'a, T: 'a>(cover: Option<&Cover>) -> BoxFuture<'a, Result<T, Coded>> {
    let refused = not_served(aggregate_of(cover));
    Box::pin(async move { Err(refused) })
}

/// The aggregate a cover names; none is the empty aggregate.
fn aggregate_of(cover: Option<&Cover>) -> &str {
    cover.map_or("", |cover| cover.aggregate.as_str())
}

/// The key a coordinator with no command half answers every command under:
/// `DISTRIBUTED_REASON_COMMANDS_NOT_SERVED` (UNIMPLEMENTED, arg `aggregate`),
/// the spec's key for a server that takes no commands. The edge links no
/// transport, so the key is spelled here.
pub const COMMANDS_NOT_SERVED: &str = "DISTRIBUTED_REASON_COMMANDS_NOT_SERVED";

fn not_served(aggregate: &str) -> Coded {
    Coded::new(
        Code::Unimplemented,
        COMMANDS_NOT_SERVED,
        [("aggregate".to_string(), aggregate.to_string())],
    )
}

/// Why a request was not served: what its caller is answered, and, for a
/// hidden aggregate, why, which only the frontend's own log may say.
#[derive(Clone, Debug, PartialEq)]
pub enum Unserved<F> {
    /// Its aggregate is not served to where it arrived from: answered
    /// `answer`, exactly as an unknown aggregate is; `hidden` is the real
    /// reason, the frontend's to log, never the caller's.
    Hidden { answer: F, hidden: Hidden },
    /// The endpoint's own failure, answered as it is.
    Failed(F),
}

impl<F> Unserved<F> {
    /// What the caller is answered.
    pub fn answer(&self) -> &F {
        match self {
            Unserved::Hidden { answer, .. } | Unserved::Failed(answer) => answer,
        }
    }

    /// Why the aggregate was hidden, for the frontend's own log: `None` for
    /// the endpoint's own failure.
    pub fn hidden(&self) -> Option<&Hidden> {
        match self {
            Unserved::Hidden { hidden, .. } => Some(hidden),
            Unserved::Failed(_) => None,
        }
    }
}

/// `endpoint` serves `aggregate` to `arrival`, or the request is
/// [`Unserved::Hidden`]: answered as the endpoint's own unknown aggregate, the
/// real reason beside it.
pub fn route_command<E: Commands + Served>(
    endpoint: &E,
    aggregate: &str,
    arrival: Arrival,
) -> Result<(), Unserved<E::Failure>> {
    endpoint
        .route(aggregate, arrival)
        .map_err(|hidden| Unserved::Hidden {
            answer: endpoint.unknown_aggregate(aggregate),
            hidden,
        })
}

#[cfg(test)]
#[path = "commands.test.rs"]
mod tests;
