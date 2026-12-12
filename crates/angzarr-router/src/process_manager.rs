//! ProcessManagerDispatch — an event handler with its own state and its own
//! stream (decision 14.118; docs/design/process-managers.md): React to one
//! source stream's book of events, ReactToRefusal one refusal of a command it
//! sent, each answering the PM's own events, its state with them folded in,
//! and the commands and facts it sends.
//!
//! A process manager handles events only, from one or more source aggregates,
//! and never takes a command or a fact. Its state is rebuilt from its own
//! stream (the request's `history`) as an aggregate's is ([`Rebuilder`]).
//! Each page of a declared event type runs its handler on the state with
//! every earlier page's events folded in, and answers a [`Reaction`]: its
//! own events and its outputs; a page of an undeclared type answers
//! nothing. Each output names the handed event that caused it
//! ([`crate::policy::caused_by`]), as a policy's does.
//!
//! Its one refusal callback ([`ProcessManagerDispatch::on_refused`]) is
//! handed the refused command's payload, the destination's typed refusal
//! and the instance's state, and answers as React does (the owner's ruling
//! Q3, 2026-12-09): its outputs name the trigger event. A process manager
//! written by hand with no callback answers
//! ANGZARR_REASON_NO_REFUSAL_HANDLER.
//!
//! Which instance an event belongs to, whether it may start one, its
//! outbox, deduplication and the stamping of its events and outputs are
//! the coordinator's (decision 14.42): the router folds and dispatches.

use std::collections::HashMap;

use angzarr_proto::Any;

use crate::cpb;
use crate::error::{call_handler, CodedError, HandlerError};
use crate::pb;
use crate::policy::{caused_by, no_refusal_handler, refusal_context, RefusalContext};
use crate::rebuild::Rebuilder;
use crate::PageContext;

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

/// The process manager's ONE refusal callback: the refused command's
/// payload, the destination's typed refusal, packed, the instance's state
/// and the context; answers as React does, or a bug for a refusal it does
/// not handle.
pub type RefusalFn<S> = Box<
    dyn for<'a> Fn(&Any, &Any, &S, &RefusalContext<'a>) -> Result<Reaction, HandlerError>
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
    events: Vec<cpb::ProcessManagerEvent>,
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
        thunk: impl for<'a> Fn(&Any, &Any, &S, &RefusalContext<'a>) -> Result<Reaction, HandlerError>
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
            outputs: Vec::new(),
        })
    }

    /// Folds `reaction`'s events into the state, each seen as it will be
    /// persisted on the instance's stream (at its sequence on from the
    /// history's head, with the correlation, rules version and acceptance
    /// instant it will carry), then adds them and its outputs, each naming
    /// `cause`, to the answer.
    fn take(
        &self,
        answering: &mut Answering<S>,
        reaction: Reaction,
        cause: pb::Sequence,
        stream: &Stream<'_>,
    ) -> Result<(), CodedError> {
        let at = stream.next_sequence + answering.events.len() as u64;
        let meta = pb::EventMeta {
            causation: None,
            correlation_id: stream.correlation_id.cloned(),
            recorded_at: stream.recorded_at,
            rules_version: self.rules_version.clone(),
        };
        self.rebuilder.apply_emitted(
            &mut answering.state,
            &reaction.events,
            stream.cover,
            at,
            &meta,
        )?;
        answering
            .events
            .extend(
                reaction
                    .events
                    .into_iter()
                    .map(|event| cpb::ProcessManagerEvent {
                        event: Some(event),
                        cause: Some(cause),
                    }),
            );
        answering.outputs.extend(caused_by(reaction.outputs, cause));
        Ok(())
    }

    /// The answer: the events, the state with them folded in (when the
    /// state has a codec) and the outputs, with the rules version.
    fn answer(&self, answering: Answering<S>) -> cpb::ProcessManagerResponse {
        cpb::ProcessManagerResponse {
            events: answering.events,
            state: self.rebuilder.encode_state(&answering.state),
            outputs: answering.outputs,
            rules_version: self.rules_version.clone(),
        }
    }

    /// `ProcessManagerService.React`: rebuilds the instance's state from its
    /// stream, then runs each page of the handed book whose type it
    /// declares, in order, each on the state with the earlier pages' events
    /// folded in; answers every page's events and outputs, in order, each
    /// event and output naming its page. A page of an undeclared type, or a
    /// meta-event, answers nothing. A failing handler fails the whole book:
    /// a bug, nothing answered.
    pub fn react(
        &self,
        req: &cpb::ProcessManagerRequest,
    ) -> Result<cpb::ProcessManagerResponse, CodedError> {
        let mut answering = self.start(req.history.as_ref())?;
        let Some(book) = req.events.as_ref() else {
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
            let stream = Stream::of(req.history.as_ref(), context.meta, req.recorded_at);
            self.take(&mut answering, reaction, context.sequence, &stream)?;
        }
        Ok(self.answer(answering))
    }

    /// `ProcessManagerService.ReactToRefusal`: rebuilds the instance's state,
    /// then runs the one refusal callback on the refused command's payload
    /// and the destination's refusal; answers as React does, its outputs
    /// naming the trigger event (the one the refused command's provenance
    /// names). With no callback (a process manager written by hand),
    /// ANGZARR_REASON_NO_REFUSAL_HANDLER naming the refused command's type
    /// URL.
    pub fn react_to_refusal(
        &self,
        req: &cpb::ProcessManagerReactToRefusalRequest,
    ) -> Result<cpb::ProcessManagerResponse, CodedError> {
        let unrefused = crate::pb::RefusedCommand::default();
        let refused = req.refused.as_ref().unwrap_or(&unrefused);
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
        let refusal = refused.refusal.as_ref().unwrap_or(&untyped);
        let context = refusal_context(refused.trigger.as_ref(), sent);
        let mut answering = self.start(req.history.as_ref())?;
        let reaction = call_handler(|| callback(command, refusal, &answering.state, &context))?;
        let stream = Stream::of(req.history.as_ref(), context.trigger.meta, req.recorded_at);
        self.take(&mut answering, reaction, context.trigger.sequence, &stream)?;
        Ok(self.answer(answering))
    }
}

/// The instance's stream as the events it answers will be persisted on it:
/// its cover and head, from its history, and the correlation (the trigger's,
/// which is the instance's root) and acceptance instant they will carry.
struct Stream<'a> {
    cover: Option<&'a pb::Cover>,
    next_sequence: u64,
    correlation_id: Option<&'a pb::Uuid>,
    recorded_at: Option<prost_types::Timestamp>,
}

impl<'a> Stream<'a> {
    fn of(
        history: Option<&'a pb::EventBook>,
        trigger: Option<&'a pb::EventMeta>,
        recorded_at: Option<prost_types::Timestamp>,
    ) -> Self {
        Stream {
            cover: history.and_then(|b| b.cover.as_ref()),
            next_sequence: crate::next_sequence(history),
            correlation_id: trigger.and_then(|meta| meta.correlation_id.as_ref()),
            recorded_at,
        }
    }
}

#[cfg(test)]
#[path = "process_manager.test.rs"]
mod process_manager_tests;
