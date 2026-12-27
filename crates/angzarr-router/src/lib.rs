//! angzarr-router — the Rust client library's router, and the reference
//! router (decision 14.42).
//!
//! It keeps dispatch only, on the component contract's messages
//! (`io.angzarr.component.v1`, decision 14.118): it routes a command (`Handle`)
//! or a fact (`Record`; two verbs, decision 14.121) by its type to business
//! code, folds the starting state and the pages it is given, runs a handler's
//! [`Emit`] (continuations included, as one decision; decision 14.104), runs a
//! policy's reaction to one stream's book of events, naming each output's
//! cause, and its one refusal callback (decision 14.89), runs a projector and
//! an upcaster's rules, and turns whatever escapes business code into a key and
//! its args. A business answer is an OK answer (decision 14.124): a command's
//! is accepted or refused with its typed [`error::Refusal`]; every outcome with
//! no business answer is an [`error::CodedError`], a gRPC status. Everything
//! generic beside it (upcasting on the read paths, snapshots, admission,
//! descriptor validation, the reason catalog and classification, output checks
//! and stamping, refusal addressing, envelope guards, conflict modes) is the
//! coordinator's. angzarr-project's handler-contract tier is its complete
//! contract, and every router in every language is held to it.
//!
//! [`Emit`]: aggregate::Emit

#![forbid(unsafe_code)]

pub mod aggregate;
pub mod context;
pub mod error;
pub mod policy;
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
/// generated beside them, each as one trait that names no transport
/// (`cpb::CommandHandlerService`, `cpb::PolicyService`,
/// `cpb::ProjectorService`, `cpb::ReactorService`, ...): what a component
/// written by hand implements, this crate's dispatchers do, and a runtime
/// calls. The router serves none over gRPC (its host does).
pub use angzarr_proto_component::v1 as cpb;

/// angzarr-core's wire-type crates, re-exported so a dependent names the
/// very crates this router was built with (their types are `pb`'s and
/// `cpb`'s).
pub use angzarr_proto;
pub use angzarr_proto_component;

/// How long a call of a component may take: what every service's trait
/// takes beside its message.
pub use angzarr_proto::Deadline;

use angzarr_proto::time::{StoredInstant, Timestamp};
use std::sync::LazyLock;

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

/// The event of a page as an event handler is handed it (event-receivers.md
/// §2.2): an event of its stream, the stream's delete
/// ([`StreamDeleted`](pb::StreamDeleted)) among them, or its end
/// ([`StreamEnded`](pb::StreamEnded)), which the `meta_event` arm carries. An
/// aggregate's own reader takes [`stream_event`].
pub fn page_event(page: &pb::EventPage) -> Option<&Any> {
    static ENDED: LazyLock<Any> =
        LazyLock::new(|| Any::from_msg(&pb::StreamEnded {}).unwrap_or_default());
    match &page.body {
        Some(pb::event_page::Body::MetaEvent(meta)) => match &meta.kind {
            Some(pb::meta_event::Kind::Ended(_)) => Some(&ENDED),
            None => None,
        },
        _ => stream_event(page),
    }
}

/// The event of a page as its aggregate reads it: its body's `event` arm. A
/// framework meta-event (the `meta_event` arm, decision 14.106) is never an
/// aggregate's business code's, so it has none.
pub fn stream_event(page: &pb::EventPage) -> Option<&Any> {
    match &page.body {
        Some(pb::event_page::Body::Event(event)) => Some(event),
        _ => None,
    }
}

/// Whether `event`, of an aggregate's answer, ends its stream.
fn is_end(event: &Any) -> bool {
    use prost::Name;
    type_name_from_url(&event.type_url) == pb::StreamEnded::full_name()
}

/// How a handler with no function for the delete or the end of a stream
/// answers `event`, when it is one: UNIMPLEMENTED,
/// `angzarr-router-answer-unwritten` naming its type (event-receivers.md §2.2:
/// it is never passed over in silence). `None` for any other event, which a
/// handler that does not name it has nothing to do for.
pub fn unwritten(event: &Any) -> Option<error::CodedError> {
    use prost::Name;
    let name = type_name_from_url(&event.type_url);
    let ends = [pb::StreamDeleted::full_name(), pb::StreamEnded::full_name()];
    ends.iter().any(|end| end == name).then(|| {
        error::CodedError::new(
            error::Code::Unimplemented,
            concat!(env!("CARGO_PKG_NAME"), "-answer-unwritten"),
            [("event_type".to_string(), name.to_string())],
        )
    })
}

/// Refused if any of `covers` names an edition ([`pb::Cover::unknown_edition`]):
/// INVALID_ARGUMENT, `angzarr-router-unknown-edition`, before any business code,
/// which would take a trial for the real thing.
pub fn known_edition<'a>(
    covers: impl IntoIterator<Item = Option<&'a pb::Cover>>,
) -> Result<(), error::CodedError> {
    let mut covers = covers.into_iter().flatten();
    match covers.find_map(pb::Cover::unknown_edition) {
        Some(edition) => Err(error::CodedError::new(
            error::Code::InvalidArgument,
            concat!(env!("CARGO_PKG_NAME"), "-unknown-edition"),
            [("edition".to_string(), edition.to_string())],
        )),
        None => Ok(()),
    }
}

/// Decodes the payload `any`, a `kind`, as the message `M`: bytes that do
/// not decode are ANGZARR_REASON_PAYLOAD_UNDECODABLE naming `kind`, the
/// Any's type URL and `M` as `message_type`
/// ([`error::CodedError::undecodable`]; decision 14.160), one condition
/// whatever the message.
pub fn decode_message<M: prost::Message + prost::Name + Default>(
    kind: error::PayloadKind,
    any: &Any,
) -> Result<M, error::CodedError> {
    M::decode(&any.value[..]).map_err(|e| {
        error::CodedError::undecodable(kind, &any.type_url, &M::full_name(), &e.to_string())
    })
}

/// The ANGZARR_REASON_NO_REFUSAL_HANDLER of a hand-written event handler
/// with no refusal callback, naming the refused command's type URL (C-0670).
pub(crate) fn no_refusal_handler(command: &Any) -> error::CodedError {
    error::CodedError::spec(
        error::AngzarrReason::NoRefusalHandler,
        [(
            angzarr_proto::v1::reason_args::COMMAND_TYPE.to_string(),
            command.type_url.clone(),
        )],
    )
}

/// Where a folded or handled event sits: its book's cover (aggregate, root)
/// and the page's sequence. Projector folds, state appliers and event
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
    ///   built from the request the router was handed by the one builder a
    ///   coordinator stamps with too: [`context::CommandContext::event_meta`]. The answered events themselves
    ///   are payloads only: the coordinator wraps and stamps them.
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

    /// When the event was recorded, as its meta says; none where that says
    /// nothing of it.
    pub fn recorded_at(&self) -> Option<Timestamp> {
        let recorded = self.meta?.recorded_at.as_ref()?;
        Some(recorded.nearest())
    }
}

/// `outputs`, each naming `cause` as the handed event that caused it
/// (policies.md §1): what its derived id and its produced provenance name.
/// Business code never names a cause: the router names the event it handed
/// the handler.
pub fn caused_by(outputs: Vec<cpb::Output>, cause: pb::Sequence) -> Vec<cpb::Output> {
    outputs
        .into_iter()
        .map(|output| cpb::Output {
            cause: Some(cause),
            ..output
        })
        .collect()
}

/// What the router reads of an event's meta (types.proto, EventMeta).
pub trait EventMetaExt {
    /// The causation depth of the input that recorded the event: a
    /// produced command's or fact's; else 0 (a client's command, an
    /// external fact; decision 14.126). What the event causes is one deeper.
    fn depth(&self) -> u32;
}

impl EventMetaExt for pb::EventMeta {
    fn depth(&self) -> u32 {
        use pb::event_meta::Causation;
        let produced = match &self.causation {
            Some(Causation::Command(cause)) => match &cause.provenance {
                Some(pb::command_cause::Provenance::Produced(produced)) => Some(produced),
                _ => None,
            },
            Some(Causation::Fact(cause)) => match &cause.provenance {
                Some(pb::fact_cause::Provenance::Produced(produced)) => Some(produced),
                _ => None,
            },
            Some(Causation::Request(_)) | None => None,
        };
        produced.map_or(0, |produced| produced.depth)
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
