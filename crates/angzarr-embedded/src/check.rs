//! Steps 1 and 2 of the pipeline: **validate** an input once, then
//! **identify** it.
//!
//! An input is one of two books (decision 14.119): a [`CommandBook`]
//! (Handle: a command its aggregate decides and may refuse) or a
//! [`ReferenceBook`] (Record: a fact its aggregate records and cannot
//! refuse), together an [`Input`]. Each page carries exactly one
//! provenance arm: a command a client's (with its Handling) or a produced
//! one; a fact an external one (its `FactOrigin`) or a produced one.
//!
//! [`check`] is the one place an input is checked. It is business-blind: it
//! knows no aggregate's types, only the [`Catalog`]'s entry for
//! `cover.aggregate` (is it registered here or remote). Everything it refuses
//! is [`Malformed`], before anything is looked up or any
//! business code runs (docs/design/pipeline.md §3). What it accepts is a
//! [`Checked`]: the same input, its required parts taken out of their prost
//! `Option`s, so nothing downstream unwraps one.
//!
//! [`Checked::identify`] then assigns the ids, as angzarr's
//! `command_identity` region says, and yields an [`Identified`], whose
//! input and correlation ids are never absent. The order is in the types:
//! only a `Checked` can be identified, and only an `Identified`
//! deduplicated.
//!
//! **Produced inputs.** An input an event handler sent carries `Produced`
//! provenance (its cause, the sending component, its causation depth) and
//! its derived id, stamped by the handler's coordinator. The kernel's own
//! chain builds them for its policies' outputs and refusal facts, and so
//! may any caller of Handle or Record: who may claim `produced` is the
//! deployment's to enforce, not the kernel's (decision 14.119).

use std::fmt;

use super::payload::type_name;
use angzarr_proto::ids::{self, UuidError};
use angzarr_proto::v1::{
    command_page, fact_page, ClientProvenance, CommandBook, CommandPage, Cover, EventRef,
    FactOrigin, FactPage, Handling, Produced, ReferenceBook, Sequence, Uuid,
};
use angzarr_proto::Any;
use coded_diagnostic::{code, Arg, Diagnostic};

use super::catalog::Catalog;

/// One input to the kernel: a command (Handle) or a fact (Record).
#[derive(Clone, PartialEq, Debug)]
pub enum Input {
    Command(CommandBook),
    Fact(ReferenceBook),
}

impl From<CommandBook> for Input {
    fn from(book: CommandBook) -> Input {
        Input::Command(book)
    }
}

impl From<ReferenceBook> for Input {
    fn from(book: ReferenceBook) -> Input {
        Input::Fact(book)
    }
}

impl Input {
    /// The addressed stream, as sent.
    pub fn cover(&self) -> Option<&Cover> {
        match self {
            Input::Command(book) => book.cover.as_ref(),
            Input::Fact(book) => book.cover.as_ref(),
        }
    }

    /// The payload, as sent.
    pub fn payload(&self) -> Option<&Any> {
        match self {
            Input::Command(book) => book.page.as_ref()?.payload.as_ref(),
            Input::Fact(book) => book.page.as_ref()?.payload.as_ref(),
        }
    }

    /// The input's arm.
    pub fn arm(&self) -> Arm {
        match self {
            Input::Command(_) => Arm::Command,
            Input::Fact(_) => Arm::Fact,
        }
    }
}

/// Why an input was refused before anything was looked up or
/// decided: angzarr's INVALID_ARGUMENT for a caller's input. For one the
/// kernel built of a handler's answer, it is that handler's bug.
/// Listed in the order [`check`] tries them; the first that applies is the
/// answer.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Malformed {
    /// The book has no cover.
    NoCover,
    /// `cover.aggregate` is not registered: angzarr-embedded can decode
    /// nothing for it.
    UnknownAggregate { aggregate: String },
    /// The cover has no root.
    NoRoot,
    /// The root is not a UUID's 16 bytes.
    BadRoot { len: usize },
    /// `cover.edition` names an edition: none is known, the empty name's
    /// included, and the main timeline is the unset one.
    UnknownEdition { edition: String },
    /// The book has no page.
    NoPage,
    /// The page has no provenance arm (the owner's ruling Q10).
    NoProvenance,
    /// The command or fact has no payload.
    NoPayload,
    /// A client's command without its id: only its sender knows whether a second
    /// command is meant as a second one.
    // @spec AGG-REPEAT-002
    NoCommandId,
    /// A set command or fact id that is not 16 bytes.
    BadCommandId { len: usize },
    /// A set `correlation_id` that is not 16 bytes.
    BadCorrelationId { len: usize },
    /// A produced input's cause cannot name an id
    /// ([`ids::reaction_id`]): no stream, root or sequence, a bad root, an
    /// empty edition or component.
    BadCause(UuidError),
    /// A produced input without its id: derived by the sending handler's
    /// coordinator, never minted by the receiver.
    ProducedWithoutId,
    /// An external fact that nothing identifies: its `external_id` is empty, and
    /// the fields that its type marks as the parts of its id make none
    /// ([`ids::marked_fact_id`]).
    EmptyExternalId,
    /// An external fact whose `fact_id` is set to anything but its
    /// derivation, [`ids::external_fact_id`] of its external id or, without
    /// one, [`ids::marked_fact_id`].
    FactIdNotDerived,
}

impl fmt::Display for Malformed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for Malformed {
    fn code(&self) -> &str {
        match self {
            Malformed::NoCover => code!("malformed-no-cover"),
            Malformed::UnknownAggregate { .. } => code!("malformed-unknown-aggregate"),
            Malformed::NoRoot => code!("malformed-no-root"),
            Malformed::BadRoot { .. } => code!("malformed-bad-root"),
            Malformed::UnknownEdition { .. } => code!("malformed-unknown-edition"),
            Malformed::NoPage => code!("malformed-no-page"),
            Malformed::NoProvenance => code!("malformed-no-provenance"),
            Malformed::NoPayload => code!("malformed-no-payload"),
            Malformed::NoCommandId => code!("malformed-no-command-id"),
            Malformed::BadCommandId { .. } => code!("malformed-bad-command-id"),
            Malformed::BadCorrelationId { .. } => code!("malformed-bad-correlation-id"),
            Malformed::BadCause(_) => code!("malformed-bad-cause"),
            Malformed::ProducedWithoutId => code!("malformed-produced-without-id"),
            Malformed::EmptyExternalId => code!("malformed-empty-external-id"),
            Malformed::FactIdNotDerived => code!("malformed-fact-id-not-derived"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match self {
            Malformed::UnknownAggregate { aggregate } => {
                vec![("aggregate", aggregate.as_str().into())]
            }
            Malformed::UnknownEdition { edition } => vec![("edition", edition.as_str().into())],
            Malformed::BadRoot { len }
            | Malformed::BadCommandId { len }
            | Malformed::BadCorrelationId { len } => vec![("len", (*len).into())],
            Malformed::BadCause(error) => {
                let reason = match error {
                    UuidError::Length(_) => "bad-root",
                    UuidError::Text => "text",
                    UuidError::AggregateContainsColon => "aggregate-contains-colon",
                    UuidError::MissingCause => "missing-cause",
                    UuidError::EmptyComponent => "empty-component",
                };
                vec![("reason", reason.into())]
            }
            _ => Vec::new(),
        }
    }
}

/// A command's provenance, checked: a client's or an event handler's.
#[derive(Clone, PartialEq, Debug)]
pub enum CommandFrom {
    /// A client's command.
    Client {
        /// The stream's next sequence it decided against, when it states one
        /// in its Handling.
        expected_sequence: Option<u64>,
    },
    /// An event handler's.
    Produced(Produced),
}

/// A fact's provenance, checked: an outside system's, or an event
/// handler's.
#[derive(Clone, PartialEq, Debug)]
pub enum FactFrom {
    External(FactOrigin),
    Produced(Produced),
}

/// What an input's page carries, checked: a command with its provenance,
/// or a fact with its own (decision 14.119), so a fact never has an
/// expected sequence.
#[derive(Clone, PartialEq, Debug)]
pub enum Body {
    /// Asks the aggregate to decide; may be refused.
    Command { payload: Any, from: CommandFrom },
    /// Records something that already happened; never refused.
    Fact { payload: Any, from: FactFrom },
}

impl Body {
    /// The payload, either arm.
    pub fn payload(&self) -> &Any {
        match self {
            Body::Command { payload, .. } | Body::Fact { payload, .. } => payload,
        }
    }

    /// An external fact's origin; `None` otherwise.
    pub fn source(&self) -> Option<&FactOrigin> {
        match self {
            Body::Fact {
                from: FactFrom::External(origin),
                ..
            } => Some(origin),
            _ => None,
        }
    }

    /// A produced input's provenance; `None` for a client's command and an
    /// external fact.
    pub fn produced(&self) -> Option<&Produced> {
        match self {
            Body::Command {
                from: CommandFrom::Produced(produced),
                ..
            }
            | Body::Fact {
                from: FactFrom::Produced(produced),
                ..
            } => Some(produced),
            _ => None,
        }
    }

    /// The body's arm, by itself.
    pub fn arm(&self) -> Arm {
        match self {
            Body::Command { .. } => Arm::Command,
            Body::Fact { .. } => Arm::Fact,
        }
    }

    /// A client's command's expected sequence; `None` for one that states
    /// none, for an event handler's command and for a fact.
    pub fn expected_sequence(&self) -> Option<u64> {
        match self {
            Body::Command {
                from: CommandFrom::Client { expected_sequence },
                ..
            } => *expected_sequence,
            _ => None,
        }
    }

    /// This body carrying `payload` in its own's place, its arm and
    /// provenance kept.
    pub(crate) fn with_payload(&self, payload: Any) -> Body {
        match self {
            Body::Command { from, .. } => Body::Command {
                payload,
                from: from.clone(),
            },
            Body::Fact { from, .. } => Body::Fact {
                payload,
                from: from.clone(),
            },
        }
    }
}

/// An input's kind, by its book: a command (refusable) or a fact (never
/// refused).
#[derive(Clone, Copy, PartialEq, Eq, Debug, Hash)]
pub enum Arm {
    Command,
    Fact,
}

/// An input that passed [`check`]. Every accessor that the input had to
/// provide is non-optional; the ones that stay `Option` are the sender's
/// genuine choices (a correlation to be assigned).
#[derive(Clone, PartialEq, Debug)]
pub struct Checked {
    cover: Cover,
    root: Uuid,
    body: Body,
    command_id: Uuid,
    correlation_id: Option<Uuid>,
}

/// Validate `input`: step 1. Aggregate-blind; the catalog answers only
/// whether `cover.aggregate` is registered (here or remote). Refuses, in [`Malformed`]'s order, every case
/// docs/design/pipeline.md §3 lists as malformed.
pub fn check(input: impl Into<Input>, catalog: &Catalog) -> Result<Checked, Malformed> {
    let ((cover, root), (body, command_id, correlation_id)) = match input.into() {
        Input::Command(CommandBook { cover, page }) => (
            checked_cover(cover, catalog)?,
            command_body(page.ok_or(Malformed::NoPage)?)?,
        ),
        Input::Fact(ReferenceBook { cover, page }) => (
            checked_cover(cover, catalog)?,
            fact_body(page.ok_or(Malformed::NoPage)?)?,
        ),
    };
    well_formed(command_id.as_ref(), |len| Malformed::BadCommandId { len })?;
    well_formed(correlation_id.as_ref(), |len| Malformed::BadCorrelationId {
        len,
    })?;
    let unnamed = (body.source()).is_some_and(|origin| origin.external_id.is_empty());
    let command_id = if unnamed && catalog.is_remote(&cover.aggregate) {
        // Which fields its type marks is known where its aggregate is.
        command_id.unwrap_or_default()
    } else {
        identity_checked(&body, command_id, || {
            let payload = body.payload();
            let name = type_name(&payload.type_url);
            let parts = catalog.id_parts(&cover.aggregate, name);
            // Its bytes are read, so made, only for a type that marks some.
            if parts.is_empty() {
                return None;
            }
            ids::marked_fact_id(&cover.aggregate, &root, name, &payload.value, &parts)
        })?
    };
    // A set correlation is kept, whatever it is (decision 14.36).
    Ok(Checked {
        cover,
        root,
        body,
        command_id,
        correlation_id,
    })
}

/// A command page's body and its ids, as sent.
fn command_body(page: CommandPage) -> Result<(Body, Option<Uuid>, Option<Uuid>), Malformed> {
    let CommandPage {
        payload,
        provenance,
        command_id,
        correlation_id,
    } = page;
    let from = match provenance.ok_or(Malformed::NoProvenance)? {
        command_page::Provenance::Client(client) => {
            let stated = client.handling.and_then(|h| h.expected_sequence);
            CommandFrom::Client {
                expected_sequence: stated.map(|at| at.sequence),
            }
        }
        command_page::Provenance::Produced(produced) => CommandFrom::Produced(produced),
    };
    let body = Body::Command {
        payload: payload.ok_or(Malformed::NoPayload)?,
        from,
    };
    Ok((body, command_id, correlation_id))
}

/// A fact page's body and its ids, as sent.
fn fact_body(page: FactPage) -> Result<(Body, Option<Uuid>, Option<Uuid>), Malformed> {
    let FactPage {
        payload,
        provenance,
        fact_id,
        correlation_id,
    } = page;
    let from = match provenance.ok_or(Malformed::NoProvenance)? {
        fact_page::Provenance::External(origin) => FactFrom::External(origin),
        fact_page::Provenance::Produced(produced) => FactFrom::Produced(produced),
    };
    let payload = payload.ok_or(Malformed::NoPayload)?;
    Ok((Body::Fact { payload, from }, fact_id, correlation_id))
}

/// The identity rules of docs/design/identity-and-streams.md §6.5: an
/// client's command carries its id; an
/// external fact's id is the derivation of its external id or, without one, of
/// the parts that its type marks (`marked`), and equal to it when sent; a produced input names a cause that can derive an id, and
/// carries the id its sender's coordinator derived. The input's id.
fn identity_checked(
    body: &Body,
    id: Option<Uuid>,
    marked: impl FnOnce() -> Option<Uuid>,
) -> Result<Uuid, Malformed> {
    if let Some(origin) = body.source() {
        let derived = match origin.external_id.as_str() {
            "" => marked().ok_or(Malformed::EmptyExternalId)?,
            external_id => ids::external_fact_id(external_id),
        };
        return match id.is_none_or(|id| id == derived) {
            true => Ok(derived),
            false => Err(Malformed::FactIdNotDerived),
        };
    }
    let Some(produced) = body.produced() else {
        return id.ok_or(Malformed::NoCommandId);
    };
    cause_named(produced)?;
    id.ok_or(Malformed::ProducedWithoutId)
}

/// `produced` names an event and a handler that an id can be derived of.
pub(crate) fn cause_named(produced: &Produced) -> Result<(), Malformed> {
    let cause = produced.causation.clone().unwrap_or_default();
    let key = ids::trigger_key(&cause, &produced.component);
    key.map(drop).map_err(Malformed::BadCause)
}

/// The book's cover, and its root: an aggregate here or a remote one's, a
/// well-formed root, and no edition ([`known_edition`]).
fn checked_cover(cover: Option<Cover>, catalog: &Catalog) -> Result<(Cover, Uuid), Malformed> {
    let cover = cover.ok_or(Malformed::NoCover)?;
    if !catalog.is_here(&cover.aggregate) && !catalog.is_remote(&cover.aggregate) {
        return Err(Malformed::UnknownAggregate {
            aggregate: cover.aggregate,
        });
    }
    let root = cover.root.clone().ok_or(Malformed::NoRoot)?;
    well_formed(Some(&root), |len| Malformed::BadRoot { len })?;
    known_edition(&cover)?;
    Ok((cover, root))
}

/// `cover` names no edition; else it is refused ([`Cover::unknown_edition`]), an
/// input's as a read's.
pub fn known_edition(cover: &Cover) -> Result<(), Malformed> {
    match cover.unknown_edition() {
        Some(edition) => Err(Malformed::UnknownEdition {
            edition: edition.to_string(),
        }),
        None => Ok(()),
    }
}

/// `id`, when there is one, is 16 bytes; else it is `malformed` of its
/// length.
pub(crate) fn well_formed(
    id: Option<&Uuid>,
    malformed: fn(usize) -> Malformed,
) -> Result<(), Malformed> {
    match id {
        Some(id) if !id.is_well_formed() => Err(malformed(id.value.len())),
        _ => Ok(()),
    }
}

impl Checked {
    /// The target stream, as sent: aggregate, root (16 bytes), edition (unset
    /// for main, never empty).
    pub fn cover(&self) -> &Cover {
        &self.cover
    }

    pub fn aggregate(&self) -> &str {
        &self.cover.aggregate
    }

    /// The root: always present, always 16 bytes.
    pub fn root(&self) -> &Uuid {
        &self.root
    }

    /// `None`: the main timeline. Never `Some("")`.
    pub fn edition(&self) -> Option<&str> {
        self.cover.edition.as_deref()
    }

    pub fn body(&self) -> &Body {
        &self.body
    }

    /// The payload: always present.
    pub fn payload(&self) -> &Any {
        self.body.payload()
    }

    /// The input's arm.
    pub fn arm(&self) -> Arm {
        self.body.arm()
    }

    /// The input's id, 16 bytes: a command's as its client sent it, an external
    /// fact's [`ids::external_fact_id`] of its external id or, without one,
    /// [`ids::marked_fact_id`], a produced input's as its sender's coordinator
    /// derived it. An external fact to an aggregate elsewhere that has no external
    /// id has the one it was sent with, or an empty one: that aggregate's
    /// coordinator makes it.
    pub fn command_id(&self) -> &Uuid {
        &self.command_id
    }

    /// The sender's correlation, 16 bytes when set. `None`: one is
    /// assigned at [`Checked::identify`].
    pub fn correlation_id(&self) -> Option<&Uuid> {
        self.correlation_id.as_ref()
    }

    /// A client's command's expected sequence; `None` for one that states
    /// none, for an event handler's command and for a fact.
    pub fn expected_sequence(&self) -> Option<u64> {
        self.body.expected_sequence()
    }

    /// Whether an event handler sent it.
    pub fn is_reaction(&self) -> bool {
        self.body.produced().is_some()
    }

    /// Step 2: its correlation assigned (angzarr's `command_identity` region):
    /// as sent, else the input's own id.
    pub fn identify(self) -> Identified {
        let Checked {
            cover,
            root,
            body,
            command_id,
            correlation_id,
        } = self;
        let correlation_sent = correlation_id.is_some();
        let correlation_id = correlation_id.unwrap_or_else(|| command_id.clone());
        Identified {
            cover,
            root,
            body,
            command_id,
            correlation_id,
            correlation_sent,
        }
    }
}

/// A [`Checked`] input with its ids assigned: what deduplication looks up
/// and what every event it produces is stamped with
/// ([`CommandContext::event_meta`](angzarr_router::aggregate::CommandContext::event_meta)
/// of its request's context).
#[derive(Clone, PartialEq, Debug)]
pub struct Identified {
    cover: Cover,
    root: Uuid,
    body: Body,
    command_id: Uuid,
    correlation_id: Uuid,
    /// Whether the correlation was the sender's, not a default filled in
    /// here.
    correlation_sent: bool,
}

impl Identified {
    pub fn cover(&self) -> &Cover {
        &self.cover
    }

    pub fn aggregate(&self) -> &str {
        &self.cover.aggregate
    }

    pub fn root(&self) -> &Uuid {
        &self.root
    }

    pub fn edition(&self) -> Option<&str> {
        self.cover.edition.as_deref()
    }

    pub fn body(&self) -> &Body {
        &self.body
    }

    pub fn payload(&self) -> &Any {
        self.body.payload()
    }

    /// The input's arm: a command or a fact.
    pub fn arm(&self) -> Arm {
        self.body.arm()
    }

    /// The deduplication key on the addressed stream (a command's `command_id`, a
    /// fact's `fact_id`): always assigned, but for a fact whose id its coordinator
    /// elsewhere makes ([`Checked::command_id`]), which has an empty one.
    pub fn command_id(&self) -> &Uuid {
        &self.command_id
    }

    /// Assigned as [`Identified::command_id`] is, where the sender gave none.
    pub fn correlation_id(&self) -> &Uuid {
        &self.correlation_id
    }

    /// A produced input's provenance; `None` for a client's command and an
    /// external fact.
    pub fn produced(&self) -> Option<&Produced> {
        self.body.produced()
    }

    /// A produced input's cause, the event its handler reacted to; `None`
    /// otherwise. Recorded in its events' causation, as its provenance.
    pub fn causation(&self) -> Option<&EventRef> {
        self.produced()?.causation.as_ref()
    }

    /// A produced input's sending component; `None` otherwise.
    pub fn component(&self) -> Option<&str> {
        self.produced().map(|produced| produced.component.as_str())
    }

    /// The input's causation depth: a produced one's, else 0 (a client's
    /// command and an external fact; decision 14.126).
    pub fn depth(&self) -> u32 {
        self.produced().map_or(0, |produced| produced.depth)
    }

    /// Whether an event handler sent it.
    pub fn is_reaction(&self) -> bool {
        self.produced().is_some()
    }

    /// A client's command's expected sequence; `None` for one that states
    /// none, for an event handler's command and for a fact.
    pub fn expected_sequence(&self) -> Option<u64> {
        self.body.expected_sequence()
    }

    /// This input carrying `payload` in its own's place (its upcast), its
    /// arm, identity and provenance kept.
    pub(crate) fn with_payload(&self, payload: Any) -> Identified {
        Identified {
            body: self.body.with_payload(payload),
            ..self.clone()
        }
    }

    /// The input with its ids filled in, provenance as sent: what business
    /// code is handed (`HandleRequest.command`, `RecordRequest.fact`) and an
    /// audit line names.
    pub fn to_input(&self) -> Input {
        let cover = Some(self.cover.clone());
        let command_id = Some(self.command_id.clone());
        let correlation_id = Some(self.correlation_id.clone());
        let payload = Some(self.body.payload().clone());
        match &self.body {
            Body::Command { from, .. } => {
                let provenance = match from {
                    CommandFrom::Client { expected_sequence } => {
                        let handling = expected_sequence.map(|at| Handling {
                            expected_sequence: Some(Sequence::at(at)),
                        });
                        command_page::Provenance::Client(ClientProvenance { handling })
                    }
                    CommandFrom::Produced(produced) => {
                        command_page::Provenance::Produced(produced.clone())
                    }
                };
                Input::Command(CommandBook {
                    cover,
                    page: Some(CommandPage {
                        payload,
                        provenance: Some(provenance),
                        command_id,
                        correlation_id,
                    }),
                })
            }
            Body::Fact { from, .. } => Input::Fact(ReferenceBook {
                cover,
                page: Some(FactPage {
                    payload,
                    provenance: Some(match from {
                        FactFrom::External(origin) => {
                            fact_page::Provenance::External(origin.clone())
                        }
                        FactFrom::Produced(produced) => {
                            fact_page::Provenance::Produced(produced.clone())
                        }
                    }),
                    fact_id: command_id,
                    correlation_id,
                }),
            }),
        }
    }

    /// The command book, when the input is a command (`None` for a fact).
    pub fn to_command(&self) -> Option<CommandBook> {
        match self.to_input() {
            Input::Command(book) => Some(book),
            Input::Fact(_) => None,
        }
    }

    /// The input handed to a remote aggregate's coordinator: as
    /// [`Identified::to_input`], its id fixed here, but a client's correlation
    /// the sender left unset is unset still, so the remote coordinator applies
    /// its own default (decision 14.31; owner ruling): remote
    /// defaults are the remote's. So is the id of a fact that is the remote's to
    /// make: sent again, its bytes are the same, and so is its id.
    pub fn to_remote_input(&self) -> Input {
        let mut input = self.to_input();
        if let Input::Fact(book) = &mut input {
            if let Some(page) = book.page.as_mut() {
                page.fact_id = page.fact_id.take().filter(Uuid::is_well_formed);
            }
        }
        if !self.correlation_sent && !self.is_reaction() {
            match &mut input {
                Input::Command(book) => {
                    if let Some(page) = book.page.as_mut() {
                        page.correlation_id = None;
                    }
                }
                Input::Fact(book) => {
                    if let Some(page) = book.page.as_mut() {
                        page.correlation_id = None;
                    }
                }
            }
        }
        input
    }
}

#[cfg(test)]
#[path = "check.test.rs"]
mod tests;
