//! Policies: committed events → the commands and facts their target
//! declares.
//!
//! - [`Policy`] (Event Storming's term; an *automation* in Event
//!   Modeling): event → **commands and facts** to target streams. ONE
//!   trait, whether written by hand or generated (a generated
//!   adapter), registered in ONE list
//!   ([`Registry::policy`](super::Registry::policy)) and run in
//!   registration order. Each output goes through the target's five steps.
//!   **A policy emits what its target declares** (angzarr decision 14.69):
//!   a command for a command type, which the target may refuse, and a fact
//!   for a fact type, which it records and never refuses. Propagating one
//!   aggregate's changes into another (hatpick's list into its draw
//!   systems) is a policy whose target records the change in its own
//!   events.
//!
//! A policy's output is a Cover, whose root alone is the policy's, and a
//! payload in the arm of its kind (`io.angzarr.component.v1.Output`;
//! decision 14.179). The kernel addresses it (the aggregate whose
//! declaration takes its type, at the root, in the trigger's edition) and stamps it with produced provenance (decision
//! 14.119), either arm alike: its id [`ids::reaction_id`](super::ids::reaction_id)(trigger,
//! the policy's name, its stream, type and rank there), the trigger's correlation, the trigger as its cause, the policy
//! as its component and the trigger's depth + 1; a command goes in a
//! `CommandBook`, a fact in a `ReferenceBook`, each checked like any
//! input. Its events name it as their causation (`EventMeta.causation`'s
//! id), with its provenance, so the trigger edge is in the store.
//!
//! A target's cover is the target aggregate's, in **the source's edition**: a
//! policy never crosses timelines.
//!
//! **Targeting from the event.** [`Policy::on_event`] receives the event
//! with its trigger and correlation, so a policy may forward **only some
//! events**: hatpick's list forwards content changes to its draw systems
//! and keeps its invites to itself. A target is sent commands for the
//! source events it was targeted for, in source order.

use std::collections::BTreeMap;
use std::sync::Arc;

use angzarr_coordinator_base::Written;
use angzarr_proto::ids::{callback_output_id, reaction_id, Placed};
use angzarr_proto::v1::{
    command_page, fact_page, CommandBook, CommandPage, ComponentDescriptor, ComponentKind, Cover,
    DeleteStreamRequest, EventBook, EventMeta, EventRef, FactPage, Produced, ReferenceBook,
    RefusedCommand, Sequence, Serialization, StreamDeleted, StreamEnded, Uuid,
};
use angzarr_proto::Any;
use angzarr_router::cpb;
use angzarr_router::error::{AngzarrReason, Bug, Code, CodedError};
use angzarr_router::policy::{PolicyDispatch, RefusalContext};
use angzarr_router::EventMetaExt as _;
use prost::Name as _;

use super::aggregate::Aggregate;
use super::catalog::Catalog;
use super::check::{check, Arm, Checked, Input, Malformed};
use super::handle::deletes::{is_named, Undeletable};
use super::hatch::policy_of;
use super::markup::{AggregateRoot, DomainMessage, PolicyContext, Received};
use super::misconfigured::Misconfigured;
use super::payload::{type_name, Payload};
use crate::DiagnosticToWire as _;

// ---------------------------------------------------------------- policies

/// A policy's output with neither a command nor a fact: the policy's bug,
/// the cause of its ANGZARR_REASON_UNHANDLED_HANDLER_ERROR.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct OutputNoBody;

impl std::fmt::Display for OutputNoBody {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl coded_diagnostic::Diagnostic for OutputNoBody {
    fn code(&self) -> &str {
        coded_diagnostic::code!("policy-output-no-body")
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        Vec::new()
    }
}

/// An output whose cause is not the event its handler was handed, or is unset:
/// its sender's bug, the cause of its ANGZARR_REASON_UNHANDLED_HANDLER_ERROR.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct OutputOfAnotherEvent {
    /// The sequence it names, if any.
    pub(crate) named: Option<u64>,
    /// The handed event's.
    pub(crate) handed: u64,
}

impl std::fmt::Display for OutputOfAnotherEvent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl coded_diagnostic::Diagnostic for OutputOfAnotherEvent {
    fn code(&self) -> &str {
        coded_diagnostic::code!("output-of-another-event")
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        let named = self.named.map_or_else(String::new, |at| at.to_string());
        vec![("named", named.into()), ("handed", self.handed.into())]
    }
}

/// A refusal callback's compensation of a type that the aggregate whose event
/// caused the refused command takes as no fact: its sender's bug, the cause of
/// its ANGZARR_REASON_UNHANDLED_HANDLER_ERROR.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(crate) struct CompensationNoFactOf {
    /// The aggregate of the trigger's stream.
    pub(crate) aggregate: String,
    /// The compensation's type, a full name.
    pub(crate) payload_type: String,
}

impl std::fmt::Display for CompensationNoFactOf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl coded_diagnostic::Diagnostic for CompensationNoFactOf {
    fn code(&self) -> &str {
        coded_diagnostic::code!("compensation-no-fact-of")
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        vec![
            ("aggregate", self.aggregate.as_str().into()),
            ("payload_type", self.payload_type.as_str().into()),
        ]
    }
}

/// What an event handler's outputs are held to: its name, its `sends`
/// (decision 14.126), the full names of the commands and facts it may
/// send, and those of them that any aggregate may take.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Declared<'a> {
    pub(crate) name: &'a str,
    pub(crate) sends: &'a [String],
    pub(crate) shared_facts: &'a [String],
}

impl Declared<'_> {
    /// Whether `output_type`, a full name, is a fact that any aggregate may
    /// take.
    pub(crate) fn shares(&self, output_type: &str) -> bool {
        self.shared_facts.iter().any(|fact| fact == output_type)
    }

    /// Whether `order` is a fact that any aggregate may take, to one that runs
    /// neither here nor elsewhere.
    pub(crate) fn is_to_nobody(&self, catalog: &Catalog, order: &Order) -> bool {
        let aggregate = &order.cover().aggregate;
        let shared = (order.input.payload())
            .is_some_and(|payload| self.shares(type_name(&payload.type_url)));
        let known = catalog.is_here(aggregate) || catalog.is_remote(aggregate);
        order.arm() == Arm::Fact && shared && !known
    }
}

/// An event handler's `outputs`, a policy's or a reactor's, for one trigger,
/// checked and addressed by the kernel (decisions 14.42 and
/// 14.179): the one addressing of an output. One failure refuses the whole
/// answer as the handler's bug, INTERNAL:
/// - **cause**: the event it was handed ([`OutputOfAnotherEvent`]);
/// - **body**: a command or a fact, with its payload;
/// - **root**: its Cover's, 16 bytes (`ANGZARR_REASON_POLICY_COMMAND_NO_ROOT`,
///   naming the destination aggregate and the output's type; decision
///   14.36, as amended);
/// - **declared**: its type one the handler lists in its `sends`
///   (`ANGZARR_REASON_UNDECLARED_OUTPUT`; decision 14.126), so never one
///   whose payload names no type (C-0992);
/// - **aggregate**: one is known
///   (`ANGZARR_REASON_POLICY_COMMAND_UNKNOWN_AGGREGATE`).
///
/// A delete ([`DeleteStreamRequest`]) is addressed by the stream in it
/// ([`delete_address`]).
///
/// Its trigger's own stream is a destination as any other. Each passes as the
/// stream it is for, with its body. Of its Cover only the root is the
/// handler's: the aggregate is the one here whose declaration takes its type
/// ([`Catalog::taker`]), and the Cover's own only for a type nothing here
/// declares (decision 14.187) and for a fact that any aggregate may take, whose
/// sender alone knows which it is for; the edition is the `trigger` stream's.
pub(crate) fn addressed(
    declared: Declared<'_>,
    catalog: &Catalog,
    trigger: &EventRef,
    outputs: Vec<cpb::Output>,
) -> Result<Vec<(Cover, OutputBody)>, CodedError> {
    let source = trigger.stream.clone().unwrap_or_default();
    let address = |output: cpb::Output| {
        caused_by(trigger, output.cause.as_ref())?;
        address(declared, catalog, &source, output)
    };
    outputs.into_iter().map(address).collect()
}

/// Whether `cause`, an output's, is the event `trigger`.
fn caused_by(trigger: &EventRef, cause: Option<&Sequence>) -> Result<(), CodedError> {
    if cause.is_some() && cause == trigger.sequence.as_ref() {
        return Ok(());
    }
    let another = OutputOfAnotherEvent {
        named: cause.map(|at| at.sequence),
        handed: trigger.sequence.unwrap_or_default().sequence,
    };
    let another = crate::DiagnosticToWire::to_wire(&another);
    Err(CodedError::bug(&another.code, another.flat_args()))
}

/// One of [`addressed`]'s outputs.
fn address(
    declared: Declared<'_>,
    catalog: &Catalog,
    trigger: &Cover,
    output: cpb::Output,
) -> Result<(Cover, OutputBody), CodedError> {
    use angzarr_proto::v1::reason_args as args;
    let body = output_body(output.body, output.serialization)?;
    let output_type = type_name(&body.payload().type_url).to_string();
    if output_type == DeleteStreamRequest::full_name() {
        return delete_address(declared, trigger, (output.cover, body));
    }
    let named = output.cover.unwrap_or_default();
    let aggregate = match declared.shares(&output_type) {
        true => named.aggregate,
        false => catalog.taker(&output_type).unwrap_or(named.aggregate),
    };
    let refused = |reason, first: (&str, String)| {
        let first = (first.0.to_string(), first.1);
        let command_type = (args::COMMAND_TYPE.to_string(), output_type.clone());
        super::route::spec_coded(reason, [first, command_type])
    };
    let Some(root) = named.root.filter(Uuid::is_well_formed) else {
        let aggregate = (args::AGGREGATE, aggregate);
        return Err(refused(AngzarrReason::PolicyCommandNoRoot, aggregate));
    };
    angzarr_coordinator_base::rules::output(declared.name, declared.sends, &output_type)
        .map_err(super::route::verdict)?;
    if aggregate.is_empty() {
        let reason = AngzarrReason::PolicyCommandUnknownAggregate;
        return Err(refused(reason, (args::AGGREGATE, aggregate)));
    }
    Ok((cover_in(&aggregate, trigger, &root), body))
}

/// The delete `body` of an answer to an event of `trigger`, as [`address`] has
/// an output, declared as one: it is for the stream that its request names,
/// which its own `cover`, where it has one, names too. A handler states no
/// expected sequence and names no handler to be waited for:
/// it is told nothing of what became of it ([`Undeletable`]).
fn delete_address(
    declared: Declared<'_>,
    trigger: &Cover,
    (cover, body): (Option<Cover>, OutputBody),
) -> Result<(Cover, OutputBody), CodedError> {
    let delete = DeleteStreamRequest::full_name();
    angzarr_coordinator_base::rules::output(declared.name, declared.sends, &delete)
        .map_err(super::route::verdict)?;
    let malformed = |field| {
        CodedError::from_diagnostic(Code::Internal, &Undeletable::Malformed { field }.to_wire())
    };
    let OutputBody::Command(payload) = &body else {
        return Err(malformed("body"));
    };
    let request = <DeleteStreamRequest as prost::Message>::decode(&payload.payload.value[..]);
    let request = request.map_err(|_| malformed("body"))?;
    let stream = request.stream.unwrap_or_default();
    let faults = [
        ("stream", !is_named(&stream)),
        ("stream.edition", stream.unknown_edition().is_some()),
        ("cover", cover.is_some_and(|cover| cover != stream)),
        ("expected_sequence", request.expected_sequence.is_some()),
        ("handlers", !request.handlers.is_empty()),
    ];
    if let Some((field, _)) = faults.iter().find(|(_, fault)| *fault) {
        return Err(malformed(field));
    }
    let root = stream.root.unwrap_or_default();
    Ok((cover_in(&stream.aggregate, trigger, &root), body))
}

/// An output's `body`: one with neither arm ([`OutputNoBody`]) is its
/// sender's bug.
fn output_body(
    body: Option<cpb::output::Body>,
    serialization: Option<Serialization>,
) -> Result<OutputBody, CodedError> {
    use coded_diagnostic::Diagnostic as _;
    let written = |payload| Written {
        payload,
        serialization,
    };
    match body {
        Some(cpb::output::Body::Command(any)) => Ok(OutputBody::Command(written(any))),
        Some(cpb::output::Body::Fact(any)) => Ok(OutputBody::Fact(written(any))),
        None => Err(CodedError::bug(OutputNoBody.code(), [])),
    }
}

/// One output's payload, in the arm of its kind: a command for its
/// destination's Handle; a fact for its Record.
#[derive(Clone, PartialEq, Debug)]
pub(crate) enum OutputBody {
    Command(Written),
    Fact(Written),
}

impl OutputBody {
    /// The payload, either arm.
    pub(crate) fn payload(&self) -> &angzarr_proto::Any {
        match self {
            OutputBody::Command(written) | OutputBody::Fact(written) => &written.payload,
        }
    }
}

/// What typed [`Commands`](super::markup::Commands) go to: an aggregate known by
/// its name and the commands it decides, wherever it is decided. Every [`Aggregate`] is one, so a policy
/// targets an aggregate registered here by its own type; an aggregate a coordinator
/// elsewhere owns ([`Registry::remote`](super::Registry::remote)), or one
/// served by a child process, is targeted by a command set written for it,
/// with no stand-in aggregate:
///
/// ```ignore
/// pub struct Bank;
///
/// impl CommandTarget for Bank {
///     const AGGREGATE: &'static str = "bank";
///     fn command_types() -> Vec<String> {
///         vec![TypeName::of::<wire::Deposit>().full_name()]
///     }
/// }
///
/// impl Decides<Deposit> for Bank {} // what `Commands<Bank>::to` takes
/// ```
pub trait CommandTarget: 'static {
    /// The aggregate's name: the `Cover.aggregate` of the streams its commands
    /// go to. Not `NAME`, so an aggregate's own [`Aggregate::NAME`] is never
    /// ambiguous where both traits are in scope.
    const AGGREGATE: &'static str;

    /// The full names (`"pkg.v1.Deposit"`) of the commands it decides.
    fn command_types() -> Vec<String>;
}

/// An aggregate is the target of its own commands: its name, and its
/// [`Aggregate::Command`]'s types.
impl<D: Aggregate> CommandTarget for D {
    const AGGREGATE: &'static str = D::NAME;

    fn command_types() -> Vec<String> {
        <D::Command as Payload>::type_urls()
            .iter()
            .map(|url| type_name(url).to_string())
            .collect()
    }
}

/// What a policy reads events of ([`Policy::Sources`]): an aggregate known by
/// its name and the events it records, wherever it is decided. Every
/// [`Aggregate`] is one, so a policy is sourced from an aggregate registered here
/// by its own type; an aggregate served by a child process (registered by
/// [`Registry::command_handler`](super::Registry::command_handler), not
/// written in Rust) is named by an event set written for it, with no
/// stand-in aggregate:
///
/// ```ignore
/// pub struct Player;
///
/// impl EventSource for Player {
///     const AGGREGATE: &'static str = "player";
///     fn event_types() -> Vec<String> {
///         vec![TypeName::of::<wire::MoveDecided>().full_name()]
///     }
/// }
///
/// impl Ingests<Seated> for Player {} // a fact a policy may send it
/// ```
///
/// A remote aggregate ([`Registry::remote`](super::Registry::remote)) is a
/// policy's source here where its events are read and fed from its own process
/// ([`Remote::events`](super::Remote::events),
/// [`Settings::fed_by`](super::Settings::fed_by)).
///
/// Its `AGGREGATE` is [`CommandTarget::AGGREGATE`]'s twin: for a type that is
/// both (every [`Aggregate`]), name the one meant,
/// `<Counter as EventSource>::AGGREGATE`.
pub trait EventSource: 'static {
    /// The aggregate's name: the `Cover.aggregate` of the streams whose events
    /// the policy reads.
    const AGGREGATE: &'static str;

    /// The full names (`"pkg.v1.MoveDecided"`) of the events it records:
    /// each handed to a policy reading it.
    fn event_types() -> Vec<String>;
}

/// The aggregates a policy reads events of ([`Policy::Sources`]): one
/// [`EventSource`], or two to four of them as a tuple, `(Order, Returns)`.
pub trait EventSources: 'static {
    /// Each source's aggregate and the full names of the events it records,
    /// in order.
    fn sources() -> Vec<(&'static str, Vec<String>)>;
}

impl<S: EventSource> EventSources for S {
    fn sources() -> Vec<(&'static str, Vec<String>)> {
        vec![(S::AGGREGATE, S::event_types())]
    }
}

/// [`EventSources`] for a tuple of sources.
macro_rules! sources {
    ($($source:ident),+) => {
        impl<$($source: EventSource),+> EventSources for ($($source,)+) {
            fn sources() -> Vec<(&'static str, Vec<String>)> {
                vec![$(($source::AGGREGATE, $source::event_types())),+]
            }
        }
    };
}

sources!(A, B);
sources!(A, B, C);
sources!(A, B, C, D);

/// An aggregate is the source of its own events: its name, and its
/// [`Aggregate::Event`]'s types.
impl<D: Aggregate> EventSource for D {
    const AGGREGATE: &'static str = D::NAME;

    fn event_types() -> Vec<String> {
        <D::Event as Payload>::type_urls()
            .iter()
            .map(|url| type_name(url).to_string())
            .collect()
    }
}

/// The request a refusal callback is handed for `command`, as delivered,
/// sent for `trigger` and refused with `refusal`.
pub(crate) fn refusal_request(
    refusal: &Written,
    trigger: EventBook,
    command: Option<CommandBook>,
) -> RefusedCommand {
    RefusedCommand {
        trigger: Some(trigger),
        command,
        refusal: Some(refusal.payload.clone()),
        serialization: refusal.serialization.clone(),
    }
}

/// A refusal of a command a policy sent, as its ONE HandleRefusal callback
/// reads it ([`Policy::on_refused`]; decision 14.89): the refused command
/// as it was sent (its cover, its produced provenance and the id the
/// kernel derived), the target's typed refusal, and the trigger the
/// command was the policy's reaction to, whole, with its metadata
/// (`io.angzarr.v1.RefusedCommand`).
#[derive(Clone, PartialEq, Debug)]
pub struct Refused {
    command: CommandBook,
    refusal: Any,
    cause: Cause,
    meta: EventMeta,
}

/// The event that led to what a handler is told of.
#[derive(Clone, PartialEq, Debug)]
pub(crate) struct Cause {
    pub(crate) at: EventRef,
    /// Its payload, packed; none where its stream was deleted meanwhile.
    pub(crate) event: Option<Any>,
}

impl Cause {
    /// The cause of the refused `command`, whose refusal came with the event `at`,
    /// `held`. Where the stream was deleted meanwhile that is its delete, which
    /// the command does not name as its cause: it names the event.
    pub(crate) fn of_refused(at: EventRef, held: Option<&Any>, command: &CommandBook) -> Cause {
        let event = held.cloned().unwrap_or_default();
        let is_delete = type_name(&event.type_url) == <StreamDeleted as prost::Name>::full_name();
        let provenance = (command.page.as_ref()).and_then(|page| page.provenance.as_ref());
        let named = match provenance {
            Some(command_page::Provenance::Produced(produced)) => produced.causation.as_ref(),
            _ => None,
        };
        match named.filter(|named| is_delete && named.sequence != at.sequence) {
            Some(named) => Cause {
                at: named.clone(),
                event: None,
            },
            None => Cause {
                at,
                event: Some(event),
            },
        }
    }

    /// The event, as a `T`.
    pub(crate) fn event<T: DomainMessage>(&self) -> Result<Option<Arc<T>>, super::PayloadError> {
        super::markup::event_of(self.event.as_ref())
    }
}

impl Refused {
    /// A refusal for a callback's own unit tests: `command`, refused with
    /// `refusal`, the reaction to `trigger`, recorded with `meta`; the event
    /// itself is given beside it ([`Refused::because_of`]). The
    /// kernel builds the real one from the HandleRefusal request.
    pub fn new(command: CommandBook, refusal: Any, trigger: EventRef, meta: EventMeta) -> Refused {
        let cause = Cause {
            at: trigger,
            event: Some(Any::default()),
        };
        Refused {
            command,
            refusal,
            cause,
            meta,
        }
    }

    /// A refusal for a callback's own unit tests, of what the first event of the
    /// stream that `root` names led to. The callback is handed the command and its
    /// refusal beside it.
    pub fn about<R: AggregateRoot>(root: &R) -> Refused {
        let trigger = PolicyContext::about(root).trigger().clone();
        let (command, meta) = (CommandBook::default(), EventMeta::default());
        Refused::new(command, Any::default(), trigger, meta)
    }

    /// The same, `event` having led to the command.
    pub fn because_of<T: DomainMessage>(mut self, event: T) -> Refused {
        self.cause.event = Some(super::markup::pack_message(event));
        self
    }

    /// The same, the event's stream deleted before the handler is told of it.
    pub fn because_deleted(mut self) -> Refused {
        self.cause.event = None;
        self
    }

    /// `refusal` of `command`, which `cause`, recorded with `meta`, led to.
    pub(crate) fn caused(
        command: CommandBook,
        refusal: Any,
        (cause, meta): (Cause, EventMeta),
    ) -> Refused {
        Refused {
            command,
            refusal,
            cause,
            meta,
        }
    }

    /// What the router hands a HandleRefusal callback, as a [`Refused`].
    pub(crate) fn of(refusal: &Any, ctx: &RefusalContext<'_>) -> Refused {
        let at = EventRef {
            stream: ctx.trigger.cover.cloned(),
            sequence: Some(ctx.trigger.sequence),
        };
        let cause = Cause::of_refused(at, ctx.event, ctx.command);
        let meta = ctx.trigger.meta.cloned().unwrap_or_default();
        Refused::caused(ctx.command.clone(), refusal.clone(), (cause, meta))
    }

    /// The refused command, packed, as sent.
    pub fn command_payload(&self) -> &Any {
        static NONE: std::sync::OnceLock<Any> = std::sync::OnceLock::new();
        (self.command.page.as_ref())
            .and_then(|page| page.payload.as_ref())
            .unwrap_or_else(|| NONE.get_or_init(Any::default))
    }

    /// The refused command, as `C`, if it is one and it decodes: `None`
    /// for another type and for a payload of `C`'s that does not decode
    /// alike; [`Refused::try_command`] tells them apart.
    pub fn command<C: DomainMessage>(&self) -> Option<Arc<C>> {
        self.try_command().ok().flatten()
    }

    /// The refused command, as `C`: `Ok(None)` for a command of another
    /// type, and a command of `C`'s type that does not decode is its
    /// [`PayloadError`](super::PayloadError).
    pub fn try_command<C: DomainMessage>(&self) -> Result<Option<Arc<C>>, super::PayloadError> {
        super::markup::decode_message(self.command_payload())
    }

    /// The refused command as it was sent: its destination stream, its
    /// provenance and the id the kernel derived.
    pub fn command_book(&self) -> &CommandBook {
        &self.command
    }

    /// The target's typed refusal object, packed.
    pub fn refusal_object(&self) -> &Any {
        &self.refusal
    }

    /// The target's typed refusal, as `T`, if it is one and it decodes:
    /// `None` for another type and for a refusal of `T`'s that does not
    /// decode alike; [`Refused::try_refusal`] tells them apart.
    pub fn refusal<T: DomainMessage>(&self) -> Option<Arc<T>> {
        self.try_refusal().ok().flatten()
    }

    /// The target's typed refusal, as `T`: `Ok(None)` for a refusal of
    /// another type, and one of `T`'s type that does not decode is its
    /// [`PayloadError`](super::PayloadError).
    pub fn try_refusal<T: DomainMessage>(&self) -> Result<Option<Arc<T>>, super::PayloadError> {
        super::markup::decode_message(self.refusal_object())
    }

    /// The event that led to the refused command, whole, as the `T` that it is; none
    /// where its stream was deleted meanwhile
    /// ([`event_deleted`](Refused::event_deleted)), for a deleted stream's
    /// contents are given to nobody. An end or a delete that led to it is such an
    /// event too, and holds nothing.
    ///
    /// # Errors
    ///
    /// The event is of another type, or cannot be read: a fault of the program, which
    /// `?` hands on as its [`Bug`](super::markup::Bug).
    pub fn event<T: DomainMessage>(&self) -> Result<Option<Arc<T>>, super::PayloadError> {
        self.cause.event()
    }

    /// Whether the stream of the event was deleted before the handler was told of
    /// the refusal.
    pub fn event_deleted(&self) -> bool {
        self.cause.event.is_none()
    }

    /// The event the policy reacted to: the refused command's causation, a
    /// page of the policy's source.
    pub fn trigger(&self) -> &EventRef {
        &self.cause.at
    }

    /// The root of the trigger's stream, where its compensation goes. The
    /// kernel's trigger always names its stream;
    /// a refusal built by hand whose trigger names none has the empty root.
    pub fn source_root(&self) -> Uuid {
        (self.cause.at.stream.as_ref())
            .and_then(|cover| cover.root.clone())
            .unwrap_or_default()
    }

    /// The trigger's metadata, as delivered: the delete's, where its stream was
    /// deleted meanwhile.
    pub fn meta(&self) -> &EventMeta {
        &self.meta
    }
}

/// The refusal a policy without a HandleRefusal callback answers (decision
/// 14.89: a bug by default): `ANGZARR_REASON_NO_REFUSAL_HANDLER` itself,
/// under its declared status, naming the refused command's type, as the
/// router answers a handler with no callback. What [`Policy::on_refused`]
/// answers unless a policy translates.
pub fn no_refusal_handler(refused: &Refused) -> Bug {
    Bug::from_error(no_handler_of(&refused.command_payload().type_url))
}

/// `error`, an answer to `callback` (the refusal callback's call) handed
/// `refused`: [`no_refusal_handler`]'s key where the service has no such
/// call, itself otherwise.
pub(crate) fn or_no_callback(
    error: CodedError,
    callback: &str,
    refused: &angzarr_proto::v1::RefusedCommand,
) -> CodedError {
    match error.is_missing(callback) {
        true => no_callback(refused),
        false => error,
    }
}

/// [`no_refusal_handler`]'s key, for `refused` as its coordinator hands it
/// on.
fn no_callback(refused: &angzarr_proto::v1::RefusedCommand) -> CodedError {
    let page = refused.command.as_ref().and_then(|book| book.page.as_ref());
    let payload = page.and_then(|page| page.payload.as_ref());
    no_handler_of(payload.map_or("", |payload| payload.type_url.as_str()))
}

/// `ANGZARR_REASON_NO_REFUSAL_HANDLER` for a command of `type_url`.
fn no_handler_of(type_url: &str) -> CodedError {
    let command_type = (
        angzarr_proto::v1::reason_args::COMMAND_TYPE.to_string(),
        type_url.to_string(),
    );
    super::route::spec_coded(AngzarrReason::NoRefusalHandler, [command_type])
}

/// Event → commands and facts: its source aggregates (the aggregates of the
/// events it names, decision 14.118), and what each source event is owed,
/// each with the Cover of the target stream it is for. Stateless: what it owes is a function of the event.
///
/// **Policies should not fail for business reasons**: they react to events the
/// application's own aggregates created, so an `Err` from [`Policy::on_event`]
/// is a bug, tried once, and its event the dead letter; one
/// the policy marks retryable (a dependency down for now:
/// [`Bug::retryable`](angzarr_router::error::Bug::retryable)) is reacted to
/// again first, with capped backoff ([`OnRetryable`](super::OnRetryable)). A
/// fact is recorded by its target and never refused. A message its target
/// fails on, a fact or a command, is sent again the same way, and then it too
/// leaves the event unhandled. Each command is decided by its
/// target and may be refused with a typed refusal: the policy's ONE
/// HandleRefusal callback ([`Policy::on_refused`]) answers it with a
/// compensation, one fact for the stream of the event, or with nothing; a
/// policy that does not answer one answers a bug.
///
/// **Each output commits on its own, and all hold their event.**
/// A policy's outputs for one event have no order among them: each is a step
/// of its own, sent whatever came of the others. The event is handled, and
/// the policy handed the stream's next one, once each is answered: taken, or
/// refused and the refusal's compensation, if any, recorded. One that is not holds the event, which
/// is handed again: every output is sent again under its id, and a target
/// that has one records nothing twice. Code that needs one output committed
/// before another chains them: it sends the first, and reacts to the
/// event that output records by sending the second.
///
/// What it is declared as is its generated descriptor's, never its Rust's
/// (ruling R9): its name, the `component` its commands' ids are derived
/// from and its position's handler; its input aggregates; and its `sends` (decision 14.126), any other output its bug, refused before
/// anything is delivered (`ANGZARR_REASON_UNDECLARED_OUTPUT`). It is
/// registered with that descriptor
/// ([`Registry::policy`](super::Registry::policy)).
pub trait Policy: Send + Sync + 'static {
    /// The aggregates whose events it reads ([`EventSources`]): one
    /// [`EventSource`] (an aggregate here, by its own type, or a child-hosted
    /// one's event set) or several, as a tuple. Each event of each is handed
    /// to [`Policy::on_event`], and the delete and the end of its streams; it
    /// answers `None` for one it does not handle; a refusal's fact goes to the stream of the event that caused
    /// the refused command.
    type Sources: EventSources;
    /// The commands and facts this policy sends for `event` (an event of
    /// its source, packed, the one trigger it is called for: decision 46,
    /// Q3), each a Cover and a payload in the arm its type declares, to any
    /// aggregate its `sends` lists ([`Commands::into_outputs`](crate::markup::Commands::into_outputs) and
    /// [`Outputs::into_outputs`](super::outputs::Outputs::into_outputs)
    /// answer them); `None` for an event it does not handle, which for a
    /// stream's delete or its end fails unimplemented (ruling 421); or why it cannot answer the event, a bug (an event that
    /// cannot happen, or one of a type it handles that does not decode):
    /// its event is dead-lettered for a handler's bug (its reason
    /// `ANGZARR_REASON_UNHANDLED_HANDLER_ERROR`, the error's code and args
    /// its `cause`); a retryable one is reacted to again first, to the
    /// kernel's cap.
    fn on_event(
        &self,
        event: &Received<'_>,
        ctx: &PolicyContext,
    ) -> Result<Option<Vec<cpb::Output>>, Bug>;

    /// angzarr's `PolicyService.HandleRefusal`, the policy's ONE refusal
    /// callback (decision 14.89), for a command it sent that its target's
    /// business refused. It answers its compensation, packed, or none: one fact
    /// of the aggregate whose event caused the command, which its `sends`
    /// lists. It names no target: the kernel addresses it to the trigger's
    /// stream, and identifies it from the refused command's id (decision
    /// 14.145). There is no pass-through: by default a
    /// policy translates nothing, a bug ([`no_refusal_handler`],
    /// `ANGZARR_REASON_NO_REFUSAL_HANDLER`). A refusal the callback does not
    /// handle is its bug, as `on_event`'s error is. Either way, and for an
    /// answer that fails the kernel's checks, the trigger is dead-lettered.
    /// A bug it marks retryable is run again with capped backoff first
    /// ([`OnRetryable`](super::OnRetryable)), as `on_event`'s is.
    fn on_refused(&self, refused: &Refused) -> Result<Option<Any>, Bug> {
        Err(no_refusal_handler(refused))
    }
}

// ---------------------------------------------------------------- dispatch

/// One command or fact a policy owes one target, addressed and stamped by
/// the kernel: a book with produced provenance (its cause, the policy, its
/// causation depth) and its derived id, before its check. Built only by
/// the kernel, from a committed event.
pub struct Order {
    pub(crate) input: Input,
    pub(crate) trigger: EventRef,
}

impl Order {
    /// The target's stream.
    pub fn cover(&self) -> &Cover {
        static NONE: std::sync::OnceLock<Cover> = std::sync::OnceLock::new();
        self.input
            .cover()
            .unwrap_or_else(|| NONE.get_or_init(Cover::default))
    }

    /// Its arm: a command, which its target may refuse, or a fact, which it
    /// records and never refuses.
    pub fn arm(&self) -> Arm {
        self.input.arm()
    }

    /// The source event: the reaction's causation.
    pub fn trigger(&self) -> &EventRef {
        &self.trigger
    }

    /// The order as the kernel checks any input. Malformed only by a bug
    /// (a policy or kernel one).
    pub(crate) fn check(&self, catalog: &Catalog) -> Result<Checked, Malformed> {
        check(self.input.clone(), catalog)
    }
}

/// `aggregate`'s stream at `root`, in `source`'s edition.
pub(crate) fn cover_in(aggregate: &str, source: &Cover, root: &Uuid) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        root: Some(root.clone()),
        edition: source.edition.clone(),
    }
}

/// The orders policy `policy` owes for `trigger` (recorded with
/// `trigger_meta`): each addressed output, in order, stamped with produced
/// provenance (decision 14.119): its id derived from the trigger, the policy
/// and its place ([`stamped`]), the
/// trigger's correlation, the trigger as its cause, the policy as its
/// component, and the trigger's depth + 1.
pub(crate) fn answered(
    policy: &str,
    trigger: &EventRef,
    trigger_meta: &EventMeta,
    outputs: Vec<(Cover, OutputBody)>,
) -> Vec<Order> {
    let id = |placed: Placed<'_>| reaction_id(trigger, policy, placed).ok();
    stamped(policy, (trigger, trigger_meta), outputs, id)
}

/// `outputs`, each stamped with produced provenance naming `trigger` and
/// `policy` at the trigger's depth + 1, the trigger's correlation, and its
/// id: `id` of its [`Placed`], the place its rank among the answer's outputs
/// of its type to its stream.
fn stamped(
    policy: &str,
    (trigger, trigger_meta): (&EventRef, &EventMeta),
    outputs: Vec<(Cover, OutputBody)>,
    id: impl Fn(Placed<'_>) -> Option<Uuid>,
) -> Vec<Order> {
    let correlation_id = &trigger_meta.correlation_id;
    let produced = Produced {
        causation: Some(trigger.clone()),
        component: policy.to_string(),
        depth: trigger_meta.depth().saturating_add(1),
    };
    let mut places = Places::default();
    (outputs.into_iter())
        .map(|(cover, body)| {
            let id = places.next(&cover, &body, &id);
            let correlation_id = correlation_id.clone();
            let input = match body {
                OutputBody::Command(written) => Input::Command(CommandBook {
                    cover: Some(cover),
                    page: Some(CommandPage {
                        payload: Some(written.payload),
                        provenance: Some(command_page::Provenance::Produced(produced.clone())),
                        command_id: id,
                        correlation_id,
                        serialization: written.serialization,
                    }),
                }),
                OutputBody::Fact(written) => Input::Fact(ReferenceBook {
                    cover: Some(cover),
                    page: Some(FactPage {
                        payload: Some(written.payload),
                        provenance: Some(fact_page::Provenance::Produced(produced.clone())),
                        fact_id: id,
                        correlation_id,
                        serialization: written.serialization,
                    }),
                }),
            };
            Order {
                input,
                trigger: trigger.clone(),
            }
        })
        .collect()
}

/// How many of one answer's outputs of each type went to each stream so far.
#[derive(Default)]
struct Places(BTreeMap<(String, Vec<u8>, String), u32>);

impl Places {
    /// The next output's id: `id` of `body` to `cover`, at its rank.
    fn next(
        &mut self,
        cover: &Cover,
        body: &OutputBody,
        id: impl Fn(Placed<'_>) -> Option<Uuid>,
    ) -> Option<Uuid> {
        let root = cover.root.as_ref()?;
        let type_name = type_name(&body.payload().type_url);
        let of = (
            cover.aggregate.clone(),
            root.value.to_vec(),
            type_name.to_string(),
        );
        let next = self.0.entry(of).or_default();
        let place = *next;
        *next += 1;
        id(Placed {
            aggregate: &cover.aggregate,
            root,
            type_name,
            place,
        })
    }
}

/// The order for `fact`, the compensation that `declared`'s refusal callback
/// answers for the refusal of `refused` (its id), the reaction to `trigger`
/// (recorded with `trigger_meta`): addressed to the trigger's stream, and
/// stamped as [`answered`] stamps React's outputs, but its id derived from the
/// refused command's ([`callback_output_id`]; decision 14.145), so it never
/// shares an id with an output of React's. One of a type that the handler's
/// `sends` do not list (`ANGZARR_REASON_UNDECLARED_OUTPUT`), or that is no fact
/// of the trigger's aggregate ([`CompensationNoFactOf`]), is the handler's bug.
pub(crate) fn compensation(
    declared: Declared<'_>,
    catalog: &Catalog,
    refused: &Uuid,
    (trigger, trigger_meta): (&EventRef, &EventMeta),
    fact: Written,
) -> Result<Option<Order>, CodedError> {
    let cover = trigger.stream.clone().unwrap_or_default();
    let payload_type = type_name(&fact.payload.type_url).to_string();
    angzarr_coordinator_base::rules::output(declared.name, declared.sends, &payload_type)
        .map_err(super::route::verdict)?;
    if !catalog.takes_fact(&cover.aggregate, &payload_type) {
        let aggregate = cover.aggregate;
        let foreign = CompensationNoFactOf {
            aggregate,
            payload_type,
        };
        let foreign = foreign.to_wire();
        return Err(CodedError::bug(&foreign.code, foreign.flat_args()));
    }
    let id = |placed: Placed<'_>| callback_output_id(refused, declared.name, placed).ok();
    let addressed = vec![(cover, OutputBody::Fact(fact))];
    Ok(stamped(declared.name, (trigger, trigger_meta), addressed, id).pop())
}

/// The id that each compensation has with which `declared`'s refusal callback may
/// have answered the refusal of `refused` (its id), the reaction to an event of
/// `trigger`: one for each fact that the handler sends and the event's aggregate
/// takes ([`compensation`]).
pub(crate) fn compensation_ids(
    declared: Declared<'_>,
    catalog: &Catalog,
    refused: &Uuid,
    trigger: &Cover,
) -> Vec<Uuid> {
    let Some(root) = trigger.root.as_ref() else {
        return Vec::new();
    };
    let facts = declared.sends.iter();
    let facts = facts.filter(|fact| catalog.takes_fact(&trigger.aggregate, fact));
    let id = |type_name: &String| {
        let placed = Placed {
            aggregate: &trigger.aggregate,
            root,
            type_name,
            place: 0,
        };
        callback_output_id(refused, declared.name, placed).ok()
    };
    facts.filter_map(id).collect()
}

/// The aggregate and full name of each event a policy is handed of each of
/// `P`'s sources: those the source records, and the delete and the end of its
/// streams, which every handler is told of (ruling 421).
fn sourced_events<P: Policy>() -> Vec<(&'static str, String)> {
    use prost::Name;
    let ends = || [StreamDeleted::full_name(), StreamEnded::full_name()];
    let sources = <P::Sources as EventSources>::sources();
    let every = sources.into_iter().flat_map(|(aggregate, events)| {
        let handed = events.into_iter().chain(ends());
        handed.map(move |event| (aggregate, event))
    });
    every.collect()
}

/// `policy`'s service as `descriptor`, its generated descriptor, declares
/// it: a policy's, whose input aggregates are among `P`'s sources. Refused for a
/// descriptor that is not a policy's
/// ([`Misconfigured::DescriptorNoKind`]) and for one naming a source `P`
/// does not read
/// ([`Misconfigured::DescriptorNotItsComponent`]): the descriptor of another
/// policy.
pub(crate) fn described<P: Policy>(
    descriptor: &ComponentDescriptor,
    policy: P,
) -> Result<PolicyDispatch, Misconfigured> {
    let sources = <P::Sources as EventSources>::sources();
    let declared = policy_of(descriptor)?;
    let unread = (declared.input_aggregates.iter())
        .any(|input| !sources.iter().any(|(source, _)| source == input));
    if unread {
        return Err(Misconfigured::DescriptorNotItsComponent {
            component: descriptor.name.clone(),
            kind: ComponentKind::Policy.as_str_name().to_string(),
            described: descriptor.name.clone(),
        });
    }
    Ok(dispatch(policy))
}

/// `policy` as angzarr-router's table: each event of its sources, with
/// the aggregate recording it ([`sourced_events`]), runs
/// [`Policy::on_event`] with the trigger's place and its whole metadata,
/// each output for the stream its Cover names; `None` for a stream's delete or
/// its end fails unimplemented ([`angzarr_router::unwritten`]); and its one
/// HandleRefusal callback runs [`Policy::on_refused`]. Either's error is
/// carried as a handler's bug (`ANGZARR_REASON_UNHANDLED_HANDLER_ERROR`,
/// its code and args the cause; `on_event`'s under its status when it is
/// retryable), but for the default translation, which is
/// answered as the router answers a policy with no callback,
/// `ANGZARR_REASON_NO_REFUSAL_HANDLER`. The kernel addresses and checks the
/// outputs ([`addressed`]).
/// Its name and sends are its descriptor's ([`described`]).
fn dispatch<P: Policy>(policy: P) -> PolicyDispatch {
    let policy = Arc::new(policy);
    let mut table = PolicyDispatch::new("");
    for (aggregate, event_type) in sourced_events::<P>() {
        let policy = Arc::clone(&policy);
        table = table.on_event(aggregate, &event_type, move |event, page| {
            let trigger = EventRef {
                stream: page.cover.cloned(),
                sequence: Some(page.sequence),
            };
            let ctx = PolicyContext::of(trigger, page.meta.cloned().unwrap_or_default());
            let outputs = policy
                .on_event(&Received::packed(event), &ctx)
                .map_err(angzarr_router::error::HandlerError::from)?;
            match (outputs, angzarr_router::unwritten(event)) {
                (Some(outputs), _) => Ok(outputs),
                (None, Some(unwritten)) => Err(unwritten.into()),
                (None, None) => Ok(Vec::new()),
            }
        });
    }
    let translating = Arc::clone(&policy);
    table.on_refused(move |_command, refusal, ctx| {
        translating
            .on_refused(&Refused::of(refusal, ctx))
            .map_err(angzarr_router::error::HandlerError::from)
    })
}

#[cfg(test)]
#[path = "policy.test.rs"]
mod tests;
