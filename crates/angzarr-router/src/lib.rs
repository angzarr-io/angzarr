//! angzarr-router — the Rust client library's router, and the reference
//! router (decision 14.42).
//!
//! It keeps dispatch only, on the component contract's messages
//! (`io.angzarr.component.v1`, decision 14.118): it routes a command
//! (`Handle`) or a fact (`Record`; two verbs, decision 14.121) by its type
//! to business code, folds the starting state and the pages it is given,
//! runs a handler's [`Emit`] (continuations included, as one decision;
//! decision 14.104), runs a policy's and a process manager's reaction to one
//! stream's book of events, naming each output's cause, and their one
//! refusal callback (decision 14.89), runs a projector and an upcaster's
//! rules, and turns whatever escapes business code into a key and its args.
//! A business answer is an OK answer (decision 14.124): a command's is
//! accepted or refused with its typed [`error::Refusal`]; every outcome with
//! no business answer is an [`error::CodedError`], a gRPC status. Everything
//! generic beside it (upcasting on the read paths, snapshots, admission,
//! descriptor validation, the reason catalog and classification, output
//! checks and stamping, refusal addressing, envelope guards, conflict
//! modes) is the coordinator's. angzarr-project's handler-contract tier is
//! its complete contract, and every router in every language is held to it.
//!
//! [`Emit`]: aggregate::Emit

#![forbid(unsafe_code)]

pub mod aggregate;
pub mod context;
pub mod error;
pub mod policy;
pub mod process_manager;
pub mod projector;
pub mod rebuild;
pub mod router;
pub mod send;
pub mod upcaster;

/// The io.angzarr.v1 wire types: angzarr-core's angzarr-proto, core's
/// records and envelopes (the books, pages and covers the component
/// contract's requests carry). The router generates none; `pb::X` is
/// `angzarr_proto::v1::X`, the one type under two names.
pub use angzarr_proto::v1 as pb;

/// The component contract's messages (`io.angzarr.component.v1`, decision
/// 14.118): angzarr-core's angzarr-proto-component, what each kind of
/// business logic is handed and answers. `cpb::X` is
/// `angzarr_proto_component::v1::X`. The services that carry them are
/// generated beside them; the router serves none (its host does).
pub use angzarr_proto_component::v1 as cpb;

/// angzarr-core's wire-type crates, re-exported so a dependent names the
/// very crates this router was built with (their types are `pb`'s and
/// `cpb`'s).
pub use angzarr_proto;
pub use angzarr_proto_component;

use angzarr_proto::Any;

/// angzarr's canonical type-URL prefix: a bare `/` (the empty type-domain
/// the `Any` spec blesses, and prost's `Name::type_url()` default). The
/// segment after it is the fully-qualified proto name — no resolver host.
pub const TYPE_URL_PREFIX: &str = "/";

/// Constructs a canonical (bare) type URL from a fully-qualified type name.
pub fn type_url(full_name: &str) -> String {
    format!("{TYPE_URL_PREFIX}{full_name}")
}

/// Extracts the fully qualified type name from a type URL: what follows
/// its last `/`, whatever the prefix, or the whole URL when it has none.
/// For "type.googleapis.com/examples.CardsDealt", returns "examples.CardsDealt".
pub fn type_name_from_url(type_url: &str) -> &str {
    error::type_name(type_url)
}

/// The next sequence of a stream, from its EventBook: the plain sequence
/// of `next_sequence`, which the framework precomputes on load (snapshots
/// mean counting pages gives the wrong answer); handlers MUST use this
/// value. 0 for no book.
pub fn next_sequence(book: Option<&pb::EventBook>) -> u64 {
    book.and_then(|b| b.next_sequence)
        .map_or(0, |at| at.sequence)
}

/// The aggregate event of a page: its body's `event` arm. A framework
/// meta-event (the `meta_event` arm, decision 14.106) is never business
/// code's, so it has none.
pub fn page_event(page: &pb::EventPage) -> Option<&Any> {
    match &page.body {
        Some(pb::event_page::Body::Event(event)) => Some(event),
        _ => None,
    }
}

/// Decodes bytes a host handed the router as the message `M`: bytes that do
/// not decode are ANGZARR_REASON_ANY_DECODE_FAILED naming `M` as `message_type`
/// ([`error::CodedError::undecodable`]; decision 14.37), one condition
/// whatever the message.
pub fn decode_message<M: prost::Message + prost::Name + Default>(
    bytes: &[u8],
) -> Result<M, error::CodedError> {
    M::decode(bytes).map_err(|e| error::CodedError::undecodable(&M::full_name(), &e))
}

/// Where a folded or handled event sits: its book's cover (aggregate, root)
/// and the page's sequence, with its part when an upcast split it
/// (docs/design/upcasting.md §7). Projector folds, state appliers and event
/// handlers receive it, e.g. for idempotent per-page handling.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PageContext<'a> {
    pub cover: Option<&'a pb::Cover>,
    pub sequence: pb::Sequence,
    /// The page's metadata (types.proto, EventMeta): its causation (the
    /// command or fact arm, decision 14.102), correlation_id, recorded_at
    /// and rules version. An applier sees the same meta for an event at
    /// decide time and on replay:
    ///
    /// - A persisted page (a rebuild's history, a projector's or a policy's
    ///   delivered events) carries the meta its coordinator stamped when it
    ///   recorded the event, passed through: `None` only when the page
    ///   carries none.
    /// - A page folded at decide time ([`rebuild::Rebuilder::apply_emitted`],
    ///   [`rebuild::PageOrigin::Emitted`]: the decision's own events, every
    ///   step's) is folded with the meta its coordinator will stamp on it,
    ///   built from the request the router was handed
    ///   ([`context::CommandContext::event_meta`], the one builder a
    ///   coordinator stamps with too). The answered events themselves are
    ///   payloads only: the coordinator wraps and stamps them.
    ///
    /// A policy reads its trigger's correlation here (decision 14.36: it
    /// may name that correlation as the root).
    pub meta: Option<&'a pb::EventMeta>,
}

impl<'a> PageContext<'a> {
    /// The context of `page`, a page of a book with `cover`: its sequence
    /// (sequence 0 when unset) and its meta, as delivered.
    pub fn of(cover: Option<&'a pb::Cover>, page: &'a pb::EventPage) -> Self {
        PageContext {
            cover,
            sequence: page.sequence.unwrap_or_default(),
            meta: page.meta.as_ref(),
        }
    }
}

#[cfg(test)]
#[path = "test_support.rs"]
pub(crate) mod test_support;

#[cfg(test)]
#[path = "lib.test.rs"]
mod lib_tests;

#[cfg(test)]
#[path = "snapshot.test.rs"]
mod snapshot_tests;

#[cfg(test)]
#[path = "chain.test.rs"]
mod chain_tests;
