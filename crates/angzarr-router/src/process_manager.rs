//! ProcessManagerDispatch — an event handler with its own state and its own
//! stream, which decides through the aggregate pipeline (decision 14.168;
//! docs/design/process-managers.md). Its business process serves
//! `CommandHandlerService` and is called on `Record` only: its coordinator
//! wraps each event it receives, with no business logic, as an
//! always-accepted fact, `RecordTrigger` (one stored event of a source
//! stream, every part of it when an upcast split it) or `RecordRefusal`
//! (one refusal of a command it sent), and the answer is the aggregate's
//! `Accepted`: its own events, its state with them folded in, and the
//! commands and facts it sends (`Accepted.outputs`). It never refuses.
//!
//! Its state is rebuilt from its own stream (the request's `history`) as
//! an aggregate's is ([`Rebuilder`]). Each page of the trigger of a
//! declared event type runs its handler on the state with every earlier
//! page's events folded in, and answers a [`Reaction`]: its own events and
//! its outputs; a page of an undeclared type answers nothing. Each output
//! names the handed event that caused it ([`crate::caused_by`]), as a
//! policy's does, and so does each of its events, in `Accepted.causes`
//! (decision 14.174).
//!
//! Its one refusal callback ([`ProcessManagerDispatch::on_refused`]) is
//! handed the refused command's payload, what came back of it
//! ([`Refused`]: the destination's typed refusal, or that its target moved)
//! and the instance's state, and answers as a trigger's handler does (the
//! owner's ruling Q3, 2026-12-09): its events and its outputs name the
//! trigger event. A
//! process manager written by hand with no callback answers
//! ANGZARR_REASON_NO_REFUSAL_HANDLER.
//!
//! Which instance an event belongs to, whether it may start one, its
//! outbox, deduplication and the stamping of its events and outputs are
//! the coordinator's (decision 14.42): the router folds and dispatches.

use std::collections::HashMap;

use angzarr_proto::Any;

use crate::context::{refusal_context, RefusalContext};
use crate::cpb;
use crate::error::{call_handler, AngzarrReason, CodedError, HandlerError, PayloadKind};
use crate::pb;
use crate::rebuild::Rebuilder;
use crate::{caused_by, no_refusal_handler, PageContext};

/// What a process manager's handler answers for one event, or its refusal
/// callback for one refusal: its own events, payloads in order, for its own
/// stream, and the commands and facts it sends, built with
/// [`crate::policy::command`] and [`crate::policy::fact`] (the router names
/// their cause).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Reaction {
    pub events: Vec<Any>,
    pub outputs: Vec<cpb::Output>,
}

/// Reacts to one source event on the instance's state. Generated thunks
/// unmarshal to the typed event and call the typed business method; the
/// event's place and metadata arrive as a [`PageContext`].
pub type EventFn<S> =
    Box<dyn for<'a> Fn(&Any, &S, &PageContext<'a>) -> Result<Reaction, HandlerError> + Send + Sync>;

/// What came back of a command a process manager sent (decision 14.196):
/// exactly one of the two ways a sent command can end without being done.
#[derive(Debug, Clone, PartialEq)]
pub enum Refused {
    /// The destination's business refused it: its typed refusal, packed.
    ByBusiness(Any),
    /// The destination's stream has moved past the sequence the command
    /// stated it expected.
    Moved {
        expected: pb::Sequence,
        actual: pb::Sequence,
    },
}

impl Refused {
    /// What `refused` says came back.
    fn of(refused: &pb::RefusedCommand) -> Refused {
        match refused.moved {
            Some(pb::TargetMoved { expected, actual }) => Refused::Moved {
                expected: expected.unwrap_or_default(),
                actual: actual.unwrap_or_default(),
            },
            None => Refused::ByBusiness(refused.refusal.clone().unwrap_or_default()),
        }
    }
}

/// The process manager's ONE refusal callback: the refused command's
/// payload, what came back of it, the instance's state and the context;
/// answers as its event handlers do, or a bug for a refusal it does not
/// handle.
pub type RefusalFn<S> = Box<
    dyn for<'a> Fn(&Any, &Refused, &S, &RefusalContext<'a>) -> Result<Reaction, HandlerError>
        + Send
        + Sync,
>;

/// The dispatch table for one process manager.
pub struct ProcessManagerDispatch<S> {
    name: String,
    aggregate: String,
    rebuilder: Rebuilder<S>,
    handlers: HashMap<String, EventFn<S>>,
    refused: Option<RefusalFn<S>>,
    rules_version: String,
}

/// A process manager's answer as it is built: its events so far, its
/// outputs so far, and the state with its events folded in.
struct Answering<S> {
    state: S,
    events: Vec<Any>,
    /// Each event's cause, in the events' order.
    causes: Vec<pb::Sequence>,
    outputs: Vec<cpb::Output>,
}

impl<S> ProcessManagerDispatch<S> {
    /// An empty process-manager table over a Rebuilder of its own state,
    /// its own stream in `aggregate` (ProcessManagerDecl.aggregate).
    pub fn new(
        name: impl Into<String>,
        aggregate: impl Into<String>,
        rebuilder: Rebuilder<S>,
    ) -> Self {
        ProcessManagerDispatch {
            name: name.into(),
            aggregate: aggregate.into(),
            rebuilder,
            handlers: HashMap::new(),
            refused: None,
            rules_version: String::new(),
        }
    }

    /// The rules version reported on every answer (decision 14.56). Empty
    /// until declared.
    pub fn with_rules_version(mut self, rules_version: impl Into<String>) -> Self {
        self.rules_version = rules_version.into();
        self
    }

    /// Registers the reaction to a fully-qualified event type, of any of its
    /// source aggregates.
    pub fn on_event(
        mut self,
        full_name: &str,
        thunk: impl for<'a> Fn(&Any, &S, &PageContext<'a>) -> Result<Reaction, HandlerError>
            + Send
            + Sync
            + 'static,
    ) -> Self {
        self.handlers.insert(full_name.to_string(), Box::new(thunk));
        self
    }

    /// Registers the process manager's ONE refusal callback, replacing any
    /// earlier one: every refusal of a command it sent reaches it.
    pub fn on_refused(
        mut self,
        thunk: impl for<'a> Fn(&Any, &Refused, &S, &RefusalContext<'a>) -> Result<Reaction, HandlerError>
            + Send
            + Sync
            + 'static,
    ) -> Self {
        self.refused = Some(Box::new(thunk));
        self
    }

    /// The component name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The aggregate of its own stream.
    pub fn aggregate(&self) -> &str {
        &self.aggregate
    }

    /// The registered fully-qualified event type names.
    pub fn event_types(&self) -> Vec<String> {
        self.handlers.keys().cloned().collect()
    }

    /// The instance's state, rebuilt from its own stream, before any
    /// answer.
    fn start(&self, history: Option<&pb::EventBook>) -> Result<Answering<S>, CodedError> {
        let (state, _) = self.rebuilder.rebuild(history)?;
        Ok(Answering {
            state,
            events: Vec::new(),
            causes: Vec::new(),
            outputs: Vec::new(),
        })
    }

    /// Folds `reaction`'s events into the state, each seen as it will be
    /// persisted on the instance's stream: at its sequence on from the
    /// history's head, with the meta its coordinator stamps on an event
    /// `cause` caused ([`PageContext::caused_meta`]: the causation, the
    /// correlation, the acceptance instant and the rules version it will
    /// carry); then adds them, and its outputs, each naming `cause`, the
    /// page whose handler answered them, to the answer.
    fn take(
        &self,
        answering: &mut Answering<S>,
        reaction: Reaction,
        cause: &PageContext<'_>,
        stream: &Stream<'_>,
    ) -> Result<(), CodedError> {
        let at = stream.next_sequence + answering.events.len() as u64;
        let meta = cause.caused_meta(&self.name, stream.recorded_at, &self.rules_version);
        self.rebuilder.apply_emitted(
            &mut answering.state,
            &reaction.events,
            stream.cover,
            at,
            &meta,
        )?;
        (answering.causes).extend(reaction.events.iter().map(|_| cause.sequence));
        answering.events.extend(reaction.events);
        answering
            .outputs
            .extend(caused_by(reaction.outputs, cause.sequence));
        Ok(())
    }

    /// The answer: the events, the state with them folded in (when the
    /// state has a codec) and the outputs, with the rules version.
    fn answer(&self, answering: Answering<S>) -> cpb::RecordResponse {
        cpb::RecordResponse {
            accepted: Some(cpb::Accepted {
                events: answering.events,
                state: self.rebuilder.encode_state(&answering.state),
                outputs: answering.outputs,
                causes: answering.causes,
            }),
            rules_version: self.rules_version.clone(),
        }
    }

    /// `CommandHandlerService.Record` (decision 14.168): the fact its
    /// coordinator wrapped, `RecordTrigger` ([`Self::on_trigger`]) or
    /// `RecordRefusal` ([`Self::on_refusal`]), answered accepted only. Any
    /// other fact is ANGZARR_REASON_NO_FACT_HANDLER naming its type URL, as
    /// an aggregate's unregistered fact is; bytes that do not decode as the
    /// fact named are ANGZARR_REASON_PAYLOAD_UNDECODABLE.
    pub fn record(&self, req: &cpb::RecordRequest) -> Result<cpb::RecordResponse, CodedError> {
        let unsent = Any::default();
        let fact = (req.fact.as_ref())
            .and_then(|book| book.page.as_ref())
            .and_then(|page| page.payload.as_ref())
            .unwrap_or(&unsent);
        let fact_type = crate::type_name_from_url(&fact.type_url);
        if fact_type == <cpb::RecordTrigger as prost::Name>::full_name() {
            let wrapped: cpb::RecordTrigger = crate::decode_message(PayloadKind::Fact, fact)?;
            return self.on_trigger(wrapped.trigger.as_ref(), req);
        }
        if fact_type == <cpb::RecordRefusal as prost::Name>::full_name() {
            let wrapped: cpb::RecordRefusal = crate::decode_message(PayloadKind::Fact, fact)?;
            return self.on_refusal(wrapped.refused.as_ref(), req);
        }
        Err(CodedError::unknown_type(
            AngzarrReason::NoFactHandler,
            &fact.type_url,
        ))
    }

    /// A `RecordTrigger`: rebuilds the instance's state from its stream,
    /// then runs each page of the trigger whose type it declares, in
    /// order, each on the state with the earlier pages' events folded in;
    /// answers every page's events and outputs, in order, each naming its
    /// page as its cause. A page of
    /// an undeclared type, or a meta-event, answers nothing. A failing
    /// handler fails the whole trigger: a bug, nothing answered.
    fn on_trigger(
        &self,
        trigger: Option<&pb::EventBook>,
        req: &cpb::RecordRequest,
    ) -> Result<cpb::RecordResponse, CodedError> {
        let mut answering = self.start(req.history.as_ref())?;
        let Some(book) = trigger else {
            return Ok(self.answer(answering));
        };
        for page in &book.pages {
            let Some(event) = crate::page_event(page) else {
                continue;
            };
            let Some(thunk) = self
                .handlers
                .get(crate::type_name_from_url(&event.type_url))
            else {
                continue;
            };
            let context = PageContext::of(book.cover.as_ref(), page);
            let reaction = call_handler(|| thunk(event, &answering.state, &context))?;
            let stream = Stream::of(req.history.as_ref(), req.recorded_at);
            self.take(&mut answering, reaction, &context, &stream)?;
        }
        Ok(self.answer(answering))
    }

    /// A `RecordRefusal`: rebuilds the instance's state, then runs the one
    /// refusal callback on the refused command's payload and what came
    /// back of it; answers as a trigger does, its events and outputs
    /// naming the trigger event (the one the refused command's provenance
    /// names). With no callback (a process manager written by hand),
    /// ANGZARR_REASON_NO_REFUSAL_HANDLER naming the refused command's type
    /// URL.
    fn on_refusal(
        &self,
        refused: Option<&pb::RefusedCommand>,
        req: &cpb::RecordRequest,
    ) -> Result<cpb::RecordResponse, CodedError> {
        let unrefused = pb::RefusedCommand::default();
        let refused = refused.unwrap_or(&unrefused);
        let unsent = pb::CommandBook::default();
        let sent = refused.command.as_ref().unwrap_or(&unsent);
        let untyped = Any::default();
        let command = sent
            .page
            .as_ref()
            .and_then(|page| page.payload.as_ref())
            .unwrap_or(&untyped);
        let Some(callback) = self.refused.as_ref() else {
            return Err(no_refusal_handler(command));
        };
        let came_back = Refused::of(refused);
        let context = refusal_context(refused.trigger.as_ref(), sent);
        let mut answering = self.start(req.history.as_ref())?;
        let reaction = call_handler(|| callback(command, &came_back, &answering.state, &context))?;
        let stream = Stream::of(req.history.as_ref(), req.recorded_at);
        self.take(&mut answering, reaction, &context.trigger, &stream)?;
        Ok(self.answer(answering))
    }
}

/// The instance's stream as the events it answers will be persisted on it:
/// its cover and head, from its history, and the acceptance instant they
/// will carry.
struct Stream<'a> {
    cover: Option<&'a pb::Cover>,
    next_sequence: u64,
    recorded_at: Option<prost_types::Timestamp>,
}

impl<'a> Stream<'a> {
    fn of(history: Option<&'a pb::EventBook>, recorded_at: Option<prost_types::Timestamp>) -> Self {
        Stream {
            cover: history.and_then(|b| b.cover.as_ref()),
            next_sequence: crate::next_sequence(history),
            recorded_at,
        }
    }
}

#[cfg(test)]
#[path = "process_manager.test.rs"]
mod process_manager_tests;
