//! The command half: what a frontend implements to take commands and facts
//! (and to end an edition, the one administration that writes), and why a
//! request was not served.

use angzarr_coordinator_base::{Answer, Answered, Code, CodedError, Refusal};
use angzarr_ports::{BoxFuture, MaybeSend, MaybeSync};
use angzarr_proto::v1::{CommandBook, Cover, Projection, ReferenceBook};

use crate::{Reach, Served, Unimplemented};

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
    /// What a failed input is: it answers as a [`CodedError`] status (never a
    /// refusal, which is an OK [`Answer`]), and a refusal of the edge's own
    /// (an unimplemented operation, a malformed input) is one.
    type Failure: Refusal + From<CodedError> + MaybeSend;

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
    /// (the store side is its `Editions::end_edition`, retried within the
    /// call, edition-meta-events.md §4).
    fn end_edition<'a>(&'a self, name: String) -> BoxFuture<'a, Result<(), Self::Failure>> {
        let _ = name;
        unimplemented("end_edition")
    }
}

/// `operation` answered UNIMPLEMENTED, keyed.
fn unimplemented<'a, T: 'a, F: From<CodedError> + 'a>(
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
    type Failure = CodedError;

    fn unknown_aggregate(&self, aggregate: &str) -> CodedError {
        not_served(aggregate)
    }

    fn handle<'a>(&'a self, book: CommandBook) -> BoxFuture<'a, Result<Answer, CodedError>> {
        refuse(book.cover.as_ref())
    }

    fn handle_async<'a>(&'a self, book: CommandBook) -> BoxFuture<'a, Result<(), CodedError>> {
        refuse(book.cover.as_ref())
    }

    fn handle_sync<'a>(
        &'a self,
        book: CommandBook,
        projectors: Vec<String>,
    ) -> BoxFuture<'a, Result<Answer<Synced>, CodedError>> {
        let _ = projectors;
        refuse(book.cover.as_ref())
    }

    fn record<'a>(&'a self, book: ReferenceBook) -> BoxFuture<'a, Result<Answered, CodedError>> {
        refuse(book.cover.as_ref())
    }

    fn record_sync<'a>(
        &'a self,
        book: ReferenceBook,
        projectors: Vec<String>,
    ) -> BoxFuture<'a, Result<Synced, CodedError>> {
        let _ = projectors;
        refuse(book.cover.as_ref())
    }

    fn end_edition<'a>(&'a self, name: String) -> BoxFuture<'a, Result<(), CodedError>> {
        let _ = name;
        refuse(None)
    }
}

/// The input to `cover` refused as not served.
fn refuse<'a, T: 'a>(cover: Option<&Cover>) -> BoxFuture<'a, Result<T, CodedError>> {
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

fn not_served(aggregate: &str) -> CodedError {
    CodedError::new(
        Code::Unimplemented,
        COMMANDS_NOT_SERVED,
        [("aggregate".to_string(), aggregate.to_string())],
    )
}

#[cfg(test)]
#[path = "commands.test.rs"]
mod tests;
