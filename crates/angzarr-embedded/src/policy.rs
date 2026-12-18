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
//! A policy's output is a root and a payload in the arm of its kind
//! (`io.angzarr.component.v1.Output`; decision 14.78). The kernel
//! addresses it (the policy's one output aggregate, at the root, in the
//! trigger's edition) and stamps it with produced provenance (decision
//! 14.119), either arm alike: its id [`ids::reaction_id`](super::ids::reaction_id)(trigger,
//! the policy's name, index), commands and facts counted in one index
//! space, the trigger's correlation, the trigger as its cause, the policy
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

use std::sync::Arc;

use angzarr_proto::v1::angzarr_dead_letter::Payload as Letter;
use angzarr_proto::v1::{
    command_page, fact_page, CommandBook, CommandPage, ComponentDescriptor, ComponentKind, Cover,
    EventBook, EventMeta, EventPage, EventRef, FactPage, Produced, ReferenceBook, Sequence, Uuid,
};
use angzarr_proto::Any;
use angzarr_router::cpb;
use angzarr_router::error::{AngzarrReason, Bug, CodedError};
use angzarr_router::policy::{PolicyDispatch, RefusalContext};
use angzarr_router::router::PolicyComponent as _;
use angzarr_router::EventMetaExt as _;

use super::aggregate::Aggregate;
use super::catalog::Catalog;
use super::check::{check, Arm, Checked, Input, Malformed};
use super::dead_letter::{self, Cause, Component, DeadLetterLog};
use super::hatch::DescribedPolicy;
use super::markup::{Commands, DomainMessage, PolicyContext, Received};
use super::misconfigured::Misconfigured;
use super::payload::{type_name, Payload};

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

/// [`OutputNoBody`], as the bug the policy's answer is refused with.
fn output_no_body() -> CodedError {
    use coded_diagnostic::Diagnostic as _;
    CodedError::bug(OutputNoBody.code(), [])
}

/// What a policy declares its outputs are held to: its name, its one
/// output aggregate and its `sends` (decision 14.126), the full names of the
/// commands and facts it may send.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Declared<'a> {
    pub(crate) name: &'a str,
    pub(crate) output_aggregate: &'a str,
    pub(crate) sends: &'a [String],
}

/// A policy's outputs for one trigger event (`ReactResponse.outputs`),
/// checked and addressed by the kernel (decision 14.42), every output
/// against these rules; one failure refuses the whole answer as the
/// policy's bug, INTERNAL:
/// - **root**: named, 16 bytes (`ANGZARR_REASON_POLICY_COMMAND_NO_ROOT`,
///   naming the destination aggregate and the output's type; decision 14.36,
///   as amended);
/// - **body**: a command or a fact, with its payload (a body-less output is
///   the same bug, `ANGZARR_REASON_POLICY_COMMAND_NO_ROOT` cannot name its
///   type, so it is refused as a handler's bug);
/// - **declared**: its type one the policy lists in its `sends`
///   (`ANGZARR_REASON_UNDECLARED_OUTPUT`, naming the policy and the
///   output's type; decision 14.126);
/// - **not the trigger's own stream**: its own aggregate at another root is
///   allowed, the trigger's root never, its edition being the trigger's
///   (`ANGZARR_REASON_POLICY_TARGETS_ITS_TRIGGER`, naming the stream and its
///   type; decision 14.71).
///
/// Each passes as the stream it is for: the declared output aggregate at its
/// root, in the `trigger` stream's edition (an Output names none, decision
/// 14.78), with its body.
pub(crate) fn check_outputs(
    declared: Declared<'_>,
    trigger: &Cover,
    outputs: Vec<cpb::Output>,
) -> Result<Vec<(Cover, OutputBody)>, CodedError> {
    use angzarr_proto::v1::reason_args as args;
    let output_aggregate = declared.output_aggregate;
    let mut addressed = Vec::with_capacity(outputs.len());
    for output in outputs {
        let body = match output.body {
            Some(cpb::output::Body::Command(any)) => OutputBody::Command(any),
            Some(cpb::output::Body::Fact(any)) => OutputBody::Fact(any),
            None => return Err(output_no_body()),
        };
        let command_type = type_name(&body.payload().type_url).to_string();
        let root = output
            .root
            .filter(|root| root.is_well_formed())
            .ok_or_else(|| {
                super::route::spec_coded(
                    AngzarrReason::PolicyCommandNoRoot,
                    [
                        (args::AGGREGATE.to_string(), output_aggregate.to_string()),
                        (args::COMMAND_TYPE.to_string(), command_type.clone()),
                    ],
                )
            })?;
        angzarr_coordinator_base::rules::output(declared.name, declared.sends, &command_type)
            .map_err(super::route::verdict)?;
        let cover = cover_in(output_aggregate, trigger, &root);
        if cover.aggregate == trigger.aggregate && cover.root == trigger.root {
            return Err(super::route::spec_coded(
                AngzarrReason::PolicyTargetsItsTrigger,
                [
                    (args::STREAM.to_string(), super::error::cover_text(&cover)),
                    (args::COMMAND_TYPE.to_string(), command_type),
                ],
            ));
        }
        addressed.push((cover, body));
    }
    Ok(addressed)
}

/// A policy's ReactToRefusal outputs for one refusal (decision 14.140),
/// checked and addressed as React's are ([`check_outputs`]): each with a
/// body and a root, its type one the policy's `sends` lists; but each for
/// any aggregate, the one handled here whose descriptor declares its type
/// ([`Catalog::taker`]), else the trigger's own (a compensation back to the
/// source), and the trigger's own stream allowed: a compensation goes
/// there. An output whose payload names no type is not the policy's
/// declaration's to judge: it goes to the trigger's aggregate, which
/// refuses it as a fact no handler takes (C-1076). Each in the `trigger`
/// stream's edition.
pub(crate) fn check_refusal_outputs(
    declared: Declared<'_>,
    catalog: &Catalog,
    trigger: &Cover,
    outputs: Vec<cpb::Output>,
) -> Result<Vec<(Cover, OutputBody)>, CodedError> {
    use angzarr_proto::v1::reason_args as args;
    let mut addressed = Vec::with_capacity(outputs.len());
    for output in outputs {
        let body = match output.body {
            Some(cpb::output::Body::Command(any)) => OutputBody::Command(any),
            Some(cpb::output::Body::Fact(any)) => OutputBody::Fact(any),
            None => return Err(output_no_body()),
        };
        let output_type = type_name(&body.payload().type_url).to_string();
        let aggregate = catalog
            .taker(&output_type)
            .unwrap_or_else(|| trigger.aggregate.clone());
        let root = (output.root)
            .filter(|root| root.is_well_formed())
            .ok_or_else(|| {
                super::route::spec_coded(
                    AngzarrReason::PolicyCommandNoRoot,
                    [
                        (args::AGGREGATE.to_string(), aggregate.clone()),
                        (args::COMMAND_TYPE.to_string(), output_type.clone()),
                    ],
                )
            })?;
        if !output_type.is_empty() {
            angzarr_coordinator_base::rules::output(declared.name, declared.sends, &output_type)
                .map_err(super::route::verdict)?;
        }
        addressed.push((cover_in(&aggregate, trigger, &root), body));
    }
    Ok(addressed)
}

/// One output's payload, in the arm of its kind: a command for its
/// destination's Handle, a fact for its Record.
#[derive(Clone, PartialEq, Debug)]
pub(crate) enum OutputBody {
    Command(angzarr_proto::Any),
    Fact(angzarr_proto::Any),
}

impl OutputBody {
    /// The payload, either arm.
    pub(crate) fn payload(&self) -> &angzarr_proto::Any {
        match self {
            OutputBody::Command(any) | OutputBody::Fact(any) => any,
        }
    }
}

/// What a policy sends commands to ([`Policy::Target`]): an aggregate known by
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

    /// The full names (`"pkg.v1.Deposit"`) of the commands it decides:
    /// what a compensation's undo is held to, never one of them (decision
    /// 14.83).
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

/// What a policy reads events of ([`Policy::Source`]): an aggregate known by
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
/// A remote aggregate ([`Registry::remote`](super::Registry::remote)) is
/// never a policy's source here: its events are its coordinator's, and
/// registering such a policy is refused
/// ([`Misconfigured::RemoteSource`](super::Misconfigured::RemoteSource)).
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

/// A refusal of a command a policy sent, as its ONE ReactToRefusal callback
/// reads it ([`Policy::on_refused`]; decision 14.89): the refused command
/// as it was sent (its cover, its produced provenance and the id the
/// kernel derived), the target's typed refusal, and the trigger the
/// command was the policy's reaction to, with its metadata
/// (`io.angzarr.v1.RefusedCommand`).
#[derive(Clone, PartialEq, Debug)]
pub struct Refused {
    command: CommandBook,
    refusal: Any,
    trigger: EventRef,
    meta: EventMeta,
}

impl Refused {
    /// A refusal for a callback's own unit tests: `command`, refused with
    /// `refusal`, the reaction to `trigger`, recorded with `meta`. The
    /// kernel builds the real one from the ReactToRefusal request.
    pub fn new(command: CommandBook, refusal: Any, trigger: EventRef, meta: EventMeta) -> Refused {
        Refused {
            command,
            refusal,
            trigger,
            meta,
        }
    }

    /// What the router hands a ReactToRefusal callback, as a [`Refused`].
    pub(crate) fn of(refusal: &Any, ctx: &RefusalContext<'_>) -> Refused {
        Refused {
            command: ctx.command.clone(),
            refusal: refusal.clone(),
            trigger: EventRef {
                stream: ctx.trigger.cover.cloned(),
                sequence: Some(ctx.trigger.sequence),
            },
            meta: ctx.trigger.meta.cloned().unwrap_or_default(),
        }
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
    pub fn command<C: DomainMessage>(&self) -> Option<C> {
        self.try_command().ok().flatten()
    }

    /// The refused command, as `C`: `Ok(None)` for a command of another
    /// type, and a command of `C`'s type that does not decode is its
    /// [`PayloadError`](super::PayloadError).
    pub fn try_command<C: DomainMessage>(&self) -> Result<Option<C>, super::PayloadError> {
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
    pub fn refusal<T: DomainMessage>(&self) -> Option<T> {
        self.try_refusal().ok().flatten()
    }

    /// The target's typed refusal, as `T`: `Ok(None)` for a refusal of
    /// another type, and one of `T`'s type that does not decode is its
    /// [`PayloadError`](super::PayloadError).
    pub fn try_refusal<T: DomainMessage>(&self) -> Result<Option<T>, super::PayloadError> {
        super::markup::decode_message(self.refusal_object())
    }

    /// The event the policy reacted to: the refused command's causation, a
    /// page of the policy's source.
    pub fn trigger(&self) -> &EventRef {
        &self.trigger
    }

    /// The root of the trigger's stream: where a compensation to the
    /// policy's source goes. The kernel's trigger always names its stream;
    /// a refusal built by hand whose trigger names none has the empty root.
    pub fn source_root(&self) -> Uuid {
        (self.trigger.stream.as_ref())
            .and_then(|cover| cover.root.clone())
            .unwrap_or_default()
    }

    /// The trigger's metadata, as delivered.
    pub fn meta(&self) -> &EventMeta {
        &self.meta
    }
}

/// The refusal a policy without a ReactToRefusal callback answers (decision
/// 14.89: a bug by default): `ANGZARR_REASON_NO_REFUSAL_HANDLER` itself,
/// under its declared status, naming the refused command's type, as the
/// router answers a handler with no callback. What [`Policy::on_refused`]
/// answers unless a policy translates.
pub fn no_refusal_handler(refused: &Refused) -> Bug {
    let command_type = (
        angzarr_proto::v1::reason_args::COMMAND_TYPE.to_string(),
        refused.command_payload().type_url.clone(),
    );
    let key = super::route::spec_coded(AngzarrReason::NoRefusalHandler, [command_type]);
    Bug::from_error(key)
}

/// Event → commands and facts: its source aggregates (the aggregates of the
/// events it names, decision 14.118), one target aggregate, and what each
/// source event is owed, each with the root of the target stream it is
/// for. Stateless: what it owes is a function of the event.
///
/// **Policies should not fail for business reasons**: they react to events
/// the application's own aggregates created, so an `Err` from
/// [`Policy::on_event`] is a bug. It fails the step as
/// [`StepError::PolicyFailed`](super::StepError::PolicyFailed), a defect,
/// dead-lettered by its code and args, its position as its failure
/// setting says
/// ([`Kernel::on_handler_failure`](super::Kernel::on_handler_failure)); one the
/// policy marks retryable (a dependency down for now:
/// [`Bug::retryable`](angzarr_router::error::Bug::retryable)) is reacted
/// to again with capped backoff ([`OnRetryable`](super::OnRetryable)), and
/// at the cap dead-lettered the same way. A fact is
/// recorded by its target and never refused: one that fails holds the
/// policy's position, whatever the failure setting, so it is sent again
/// (decision 14.120); one refused because its edition ended is skipped;
/// one its destination's own bug keeps from being recorded is retried to
/// the cap, then parked there as rejected_fact, and the position moves on
/// (decision 14.147); one its destination refuses as malformed is the
/// policy's bad output, its trigger dead-lettered and its position moved as
/// the bug setting says. Each command is decided by
/// its target and may be refused with a typed refusal: the policy's ONE
/// ReactToRefusal callback ([`Policy::on_refused`]) answers it as React
/// answers an event, with outputs (decision 14.140), a compensation to its
/// source among them; a policy that does not answer one answers a bug,
/// and the request the callback was handed is dead-lettered whole
/// (rejected_refusal; decision 14.151).
///
/// **Each output commits on its own, holding only its target.**
/// A policy's outputs for one event are dispatched in the order it answers them, each a step of
/// its own. One whose step fails past the kernel's retries and is held
/// to send again (a fact not recorded) stays owed in the outbox, never
/// dead-lettered, and holds only its own target: later outputs to that
/// target wait behind it, unsent, so a target records them in order,
/// while outputs to other targets, and the source stream's later events,
/// go on. It is resent at the next step, first, when the
/// subscription is next opened, and at each resend the host drives on
/// its own clock ([`Kernel::resend_owed`](crate::Kernel::resend_owed)). Code that needs one output committed
/// before another chains them: it sends the first, and reacts to the
/// event that output records by sending the second.
///
/// What it is declared as is its generated descriptor's, never its Rust's
/// (ruling R9): its name, the `component` its commands' ids are derived
/// from and its position's handler; its input aggregates; its target; and
/// its `sends` (decision 14.126), any other output its bug, refused before
/// anything is delivered (`ANGZARR_REASON_UNDECLARED_OUTPUT`). It is
/// registered with that descriptor
/// ([`Registry::policy`](super::Registry::policy)).
pub trait Policy: Send + Sync + 'static {
    /// The aggregates whose events it reads ([`EventSources`]): one
    /// [`EventSource`] (an aggregate here, by its own type, or a child-hosted
    /// one's event set) or several, as a tuple. Each event of each is handed
    /// to [`Policy::on_event`], which answers `None` for one it does not
    /// handle; a refusal's fact goes to the stream of the event that caused
    /// the refused command.
    type Sources: EventSources;
    /// The one aggregate it sends commands and facts to, known by its name
    /// ([`CommandTarget`]): an aggregate here, by its own type, or a remote
    /// one's command set. Its descriptor's output aggregate.
    type Target: CommandTarget;

    /// The commands and facts this policy sends for `event` (an event of
    /// its source, packed, the one trigger it is called for: decision 46,
    /// Q3), each with its target stream's root; `None` for an event it does
    /// not handle; or why it cannot answer the event, a bug (an event that
    /// cannot happen, or one of a type it handles that does not decode):
    /// its step fails as
    /// [`StepError::PolicyFailed`](super::StepError::PolicyFailed), is
    /// dead-lettered as a handler's bug (its reason
    /// `ANGZARR_REASON_UNHANDLED_HANDLER_ERROR`, the error's code and args
    /// its `cause`), and its position moves past the event; a retryable
    /// one is reacted to again first, to the kernel's cap.
    fn on_event(
        &self,
        event: &Received<'_>,
        ctx: &PolicyContext,
    ) -> Result<Option<Commands<Self::Target>>, Bug>;

    /// angzarr's `PolicyService.ReactToRefusal`, the policy's ONE refusal
    /// callback (decision 14.89), for the refusal of a command it sent: its
    /// outputs, React's shape (decision 14.140), each a root and a payload
    /// in the arm its type declares, possibly none, to any aggregate its
    /// `sends` lists (a compensation to its source among them), which the
    /// kernel addresses by the declaration of each one's type and
    /// identifies from the refused command's id (decision 14.145). There is
    /// no pass-through: by default a policy translates nothing, a bug
    /// ([`no_refusal_handler`], `ANGZARR_REASON_NO_REFUSAL_HANDLER`). A
    /// refusal the callback does not handle is its bug, as `on_event`'s
    /// error is. Either way, and for an answer that fails the kernel's
    /// checks, the request it was handed is dead-lettered whole, as
    /// rejected_refusal: the trigger's book, the refused command as sent and
    /// its refusal (decision 14.151), so a redrive re-runs this callback. A
    /// bug it marks retryable is run again with capped backoff first
    /// ([`OnRetryable`](super::OnRetryable)), as `on_event`'s is, and at
    /// the cap dead-lettered under its status with its retries.
    fn on_refused(&self, refused: &Refused) -> Result<Vec<cpb::Output>, Bug> {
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
    pub(crate) component: String,
}

/// The produced provenance `input`'s page carries: `None` for a client's
/// command, an external fact, or a book with no page.
fn produced_by(input: &Input) -> Option<Produced> {
    match input {
        Input::Command(book) => match book.page.as_ref()?.provenance.as_ref()? {
            command_page::Provenance::Produced(produced) => Some(produced.clone()),
            command_page::Provenance::Client(_) => None,
        },
        Input::Fact(book) => match book.page.as_ref()?.provenance.as_ref()? {
            fact_page::Provenance::Produced(produced) => Some(produced.clone()),
            fact_page::Provenance::External(_) => None,
        },
    }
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

    /// The order as an outbox entry carries it: its book, packed, a
    /// `CommandBook` or a `ReferenceBook` by its type URL.
    pub(crate) fn packed(&self) -> Any {
        match &self.input {
            Input::Command(book) => super::payload::pack(book),
            Input::Fact(book) => super::payload::pack(book),
        }
    }

    /// The order an outbox entry carries (`packed`), its trigger and
    /// component its produced provenance's. `Ok(None)` for a message that
    /// is neither book, or a book without produced provenance; for a book
    /// whose bytes do not decode, the router's
    /// ANGZARR_REASON_PAYLOAD_UNDECODABLE, its kind the book's (`command`
    /// or `fact`; decision 14.160).
    pub(crate) fn unpacked(packed: &Any) -> Result<Option<Order>, CodedError> {
        use angzarr_router::error::PayloadKind;
        use prost::{Message as _, Name as _};
        let name = type_name(&packed.type_url);
        let undecodable = |kind, error: prost::DecodeError| {
            CodedError::undecodable(kind, &packed.type_url, name, &error.to_string())
        };
        let input = if name == CommandBook::full_name() {
            let book = CommandBook::decode(packed.value.clone());
            Input::Command(book.map_err(|e| undecodable(PayloadKind::Command, e))?)
        } else if name == ReferenceBook::full_name() {
            let book = ReferenceBook::decode(packed.value.clone());
            Input::Fact(book.map_err(|e| undecodable(PayloadKind::Fact, e))?)
        } else {
            return Ok(None);
        };
        Ok(produced_by(&input).map(|produced| Order {
            input,
            trigger: produced.causation.unwrap_or_default(),
            component: produced.component,
        }))
    }

    /// Its id, the receiver's deduplication key: the derived one stamped.
    pub(crate) fn id(&self) -> Option<&Uuid> {
        match &self.input {
            Input::Command(book) => book.page.as_ref()?.command_id.as_ref(),
            Input::Fact(book) => book.page.as_ref()?.fact_id.as_ref(),
        }
    }

    /// The order as the kernel checks any input. Malformed only by a bug
    /// (a policy or kernel one).
    pub(crate) fn check(&self, catalog: &Catalog) -> Result<Checked, Malformed> {
        check(self.input.clone(), catalog)
    }

    /// [`Order::check`], a malformed reaction being the answer of its
    /// sender, of kind `kind`, refused: only a bug makes one, and the event
    /// it answered, `trigger`, is dead-lettered with it (`rejected_events`),
    /// from its sender, never the reaction, which was never delivered. One
    /// for an aggregate the kernel cannot route is one
    /// (`ANGZARR_REASON_POLICY_COMMAND_UNKNOWN_AGGREGATE`, C-0736).
    pub(crate) fn check_logged(
        &self,
        catalog: &Catalog,
        (dead_letters, trigger, kind): (&dyn DeadLetterLog, &EventBook, ComponentKind),
    ) -> Result<Checked, Malformed> {
        self.check(catalog).inspect_err(|malformed| {
            let command_type = self
                .input
                .payload()
                .map_or("", |any| type_name(&any.type_url));
            dead_letter::write(
                dead_letters,
                Letter::RejectedEvents(trigger.clone()),
                Component {
                    name: &self.component,
                    kind,
                },
                Cause::MalformedReaction {
                    malformed,
                    named: (self.cover().aggregate.as_str(), command_type),
                },
            )
        })
    }
}

/// The stream a policy's command for `root` goes to, for a source event in
/// `source`: the target aggregate's, in the source's edition.
pub fn target_cover<P: Policy>(source: &Cover, root: &Uuid) -> Cover {
    cover_in(<P::Target as CommandTarget>::AGGREGATE, source, root)
}

/// `aggregate`'s stream at `root`, in `source`'s edition.
pub(crate) fn cover_in(aggregate: &str, source: &Cover, root: &Uuid) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        root: Some(root.clone()),
        edition: source.edition.clone(),
    }
}

/// `outputs` of `component`'s answer to `event` (one stored event: its
/// page, or a split's parts), grouped by the page each names as its cause
/// (`Output.cause`; decisions 14.118 and 14.141), in page order: each
/// output's trigger is that page, so a split's parts' outputs derive
/// distinct ids (decision 14.123). An output whose cause is unset or names
/// no page of the book is the component's bug ([`cause_not_in_book`]).
pub(crate) fn by_cause<'e>(
    component: &str,
    event: &'e EventBook,
    outputs: Vec<cpb::Output>,
) -> Result<Vec<(&'e EventPage, Vec<cpb::Output>)>, CodedError> {
    let mut grouped: Vec<(&EventPage, Vec<cpb::Output>)> =
        event.pages.iter().map(|page| (page, Vec::new())).collect();
    for output in outputs {
        let named = page_of(event, output.cause.as_ref())
            .ok_or_else(|| cause_not_in_book(component, event, output.cause.as_ref()))?;
        grouped[named].1.push(output);
    }
    grouped.retain(|(_, outputs)| !outputs.is_empty());
    Ok(grouped)
}

/// The index of the page of `event` that `cause` names, if it names one.
pub(crate) fn page_of(event: &EventBook, cause: Option<&Sequence>) -> Option<usize> {
    let cause = cause?;
    (event.pages.iter()).position(|page| page.sequence.as_ref() == Some(cause))
}

/// `component`'s answer to `event` refused: an output (or a process
/// manager's event) whose `cause` is unset or names no page of the book,
/// INTERNAL `ANGZARR_REASON_CAUSE_NOT_IN_BOOK` naming the component, the
/// book's stream and the sequence named, empty when unset (decision 14.141).
pub(crate) fn cause_not_in_book(
    component: &str,
    event: &EventBook,
    cause: Option<&Sequence>,
) -> CodedError {
    use angzarr_proto::v1::reason_args as args;
    let sequence = cause.map_or_else(String::new, |at| match at.sub {
        0 => at.sequence.to_string(),
        sub => format!("{}.{sub}", at.sequence),
    });
    let stream = event.cover.as_ref().map(super::error::cover_text);
    super::route::spec_coded(
        AngzarrReason::CauseNotInBook,
        [
            (args::COMPONENT.to_string(), component.to_string()),
            (args::STREAM.to_string(), stream.unwrap_or_default()),
            (args::SEQUENCE.to_string(), sequence),
        ],
    )
}

/// The orders policy `policy` owes for `trigger` (recorded with
/// `trigger_meta`): each addressed output, in order, stamped with produced
/// provenance (decision 14.119): its id derived from (trigger, policy,
/// index), commands and facts in one index space (decision 14.69), the
/// trigger's correlation, the trigger as its cause, the policy as its
/// component, and the trigger's depth + 1.
pub(crate) fn answered(
    policy: &str,
    trigger: &EventRef,
    trigger_meta: &EventMeta,
    outputs: Vec<(Cover, OutputBody)>,
) -> Vec<Order> {
    let id = |index| super::ids::reaction_id(trigger, policy, index).ok();
    stamped(policy, (trigger, trigger_meta), outputs, id)
}

/// `outputs`, each stamped with produced provenance naming `trigger` and
/// `policy` at the trigger's depth + 1, the trigger's correlation, and its
/// id `id(index)`, commands and facts in one index space.
fn stamped(
    policy: &str,
    (trigger, trigger_meta): (&EventRef, &EventMeta),
    outputs: Vec<(Cover, OutputBody)>,
    id: impl Fn(u32) -> Option<Uuid>,
) -> Vec<Order> {
    let correlation_id = trigger_meta.correlation_id.clone().unwrap_or_default();
    let produced = Produced {
        causation: Some(trigger.clone()),
        component: policy.to_string(),
        depth: trigger_meta.depth() + 1,
    };
    (0..)
        .zip(outputs)
        .map(|(index, (cover, body))| {
            let id = id(index);
            let correlation_id = Some(correlation_id.clone());
            let input = match body {
                OutputBody::Command(payload) => Input::Command(CommandBook {
                    cover: Some(cover),
                    page: Some(CommandPage {
                        payload: Some(payload),
                        provenance: Some(command_page::Provenance::Produced(produced.clone())),
                        command_id: id,
                        correlation_id,
                    }),
                }),
                OutputBody::Fact(payload) => Input::Fact(ReferenceBook {
                    cover: Some(cover),
                    page: Some(FactPage {
                        payload: Some(payload),
                        provenance: Some(fact_page::Provenance::Produced(produced.clone())),
                        fact_id: id,
                        correlation_id,
                    }),
                }),
            };
            Order {
                input,
                trigger: trigger.clone(),
                component: policy.to_string(),
            }
        })
        .collect()
}

/// The orders `component`'s refusal callback owes for the refusal of
/// `refused` (its id), the reaction to `trigger` (recorded with
/// `trigger_meta`): each addressed output, in order, stamped as
/// [`answered`] stamps React's, produced provenance naming the trigger, but
/// its id [`ids::refusal_output_id`](super::ids::refusal_output_id) of
/// (the refused command's id, component, index) (decision 14.145), so it
/// never shares an id with React's output of the same index.
pub(crate) fn refusal_answered(
    component: &str,
    refused: &Uuid,
    (trigger, trigger_meta): (&EventRef, &EventMeta),
    outputs: Vec<(Cover, OutputBody)>,
) -> Vec<Order> {
    let id = |index| super::ids::refusal_output_id(refused, component, index).ok();
    stamped(component, (trigger, trigger_meta), outputs, id)
}

/// The aggregate and full name of each event of each of `P`'s sources.
fn sourced_events<P: Policy>() -> Vec<(&'static str, String)> {
    let sources = <P::Sources as EventSources>::sources();
    let every = sources
        .into_iter()
        .flat_map(|(aggregate, events)| events.into_iter().map(move |event| (aggregate, event)));
    every.collect()
}

/// `policy` as `descriptor`, its generated descriptor, declares it: a
/// policy's, whose output aggregate is `P`'s target and whose input
/// aggregates are among `P`'s sources. Refused for a descriptor that is not
/// a policy's ([`Misconfigured::DescriptorOfAnotherKind`]) and for one
/// naming another target or a source `P` does not read
/// ([`Misconfigured::DescriptorNotItsComponent`]): the descriptor of another
/// policy.
pub(crate) fn described<P: Policy>(
    descriptor: ComponentDescriptor,
    policy: P,
) -> Result<(DescribedPolicy<PolicyDispatch>, String), Misconfigured> {
    let target = <P::Target as CommandTarget>::AGGREGATE;
    let sources = <P::Sources as EventSources>::sources();
    let (described, output_aggregate) = DescribedPolicy::new(descriptor, dispatch(policy, target))?;
    let unread = described
        .input_aggregates()
        .iter()
        .any(|input| !sources.iter().any(|(source, _)| source == input));
    if output_aggregate != target || unread {
        return Err(Misconfigured::DescriptorNotItsComponent {
            component: described.name().to_string(),
            kind: ComponentKind::Policy.as_str_name().to_string(),
        });
    }
    Ok((described, output_aggregate))
}

/// `policy` as angzarr-router's table: each event of its sources, with
/// the aggregate recording it ([`sourced_events`]), runs
/// [`Policy::on_event`] with the trigger's place and its whole metadata,
/// each output for the target's stream at the root it names; and its one
/// ReactToRefusal callback runs [`Policy::on_refused`]. Either's error is
/// carried as a handler's bug (`ANGZARR_REASON_UNHANDLED_HANDLER_ERROR`,
/// its code and args the cause; `on_event`'s under its status when it is
/// retryable), but for the default translation, which is
/// answered as the router answers a policy with no callback,
/// `ANGZARR_REASON_NO_REFUSAL_HANDLER`. The kernel addresses and checks the
/// outputs ([`check_outputs`]).
/// Its name and sends are its descriptor's ([`described`]).
fn dispatch<P: Policy>(policy: P, target: &str) -> PolicyDispatch {
    let policy = Arc::new(policy);
    let mut table = PolicyDispatch::new("", target);
    for (aggregate, event_type) in sourced_events::<P>() {
        let policy = Arc::clone(&policy);
        table = table.on_event(aggregate, &event_type, move |event, page| {
            let trigger = EventRef {
                stream: page.cover.cloned(),
                sequence: Some(page.sequence),
            };
            let ctx = PolicyContext::of(trigger, page.meta.cloned().unwrap_or_default());
            let typed = super::route::handed(&page.sequence, &event.type_url);
            let outputs = policy
                .on_event(&Received::of(event, typed), &ctx)
                .map_err(angzarr_router::error::HandlerError::from)?
                .map_or_else(Vec::new, Commands::into_outputs);
            Ok(outputs)
        });
    }
    let translating = Arc::clone(&policy);
    table.on_refused(move |_command, refusal, ctx| {
        let refused = Refused::of(refusal, ctx);
        translating
            .on_refused(&refused)
            .map_err(angzarr_router::error::HandlerError::from)
    })
}

#[cfg(test)]
#[path = "policy.test.rs"]
mod tests;
