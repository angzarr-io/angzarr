//! AggregateDispatch — an aggregate's input → events table.
//!
//! One call per input, pure: [`AggregateDispatch::handle`] runs a command's
//! handler and [`AggregateDispatch::record`] a fact's. The runtime (the
//! angzarr-embedded kernel, or core's coordinator) owns the store reads and
//! writes around it, and admits the input first.
//!
//! The router never sees a meta-event and has no edition-lifecycle outcome
//! (owner ruling): purging is the runtime's. The runtime refuses an
//! input that names an edition before it calls the router, and the router
//! refuses it as well (ruling 417), whoever called it.
//!
//! `CommandHandlerService` has two verbs (decision 14.121): `Handle` runs
//! a command handler and `Record` a fact handler, the payload's type URL
//! picking the handler in the verb's own table. The type is checked BEFORE
//! state is rebuilt (an unknown command must report
//! ANGZARR_REASON_UNKNOWN_COMMAND_TYPE, not whatever the rebuild would
//! surface).
//!
//! A command handler returns an [`Emit`] (decision 14.104): events, and
//! optionally a continuation run on the state with them folded in, all of
//! it one decision, or the command's typed [`Refusal`], the business's OK
//! answer (decision 14.124). There is no step cap. A fact handler returns a
//! [`FactEmit`], the same but for its failures: its handler and steps fail
//! only with a [`Bug`] (a classified bug, never a refusal), lowered to the
//! same `Emit` core.
//!
//! The router admits nothing (decision 14.42): deduplication and the
//! expected-sequence check under the command's conflict mode are the
//! coordinator's, done before it calls the router (decision 14.122). An
//! AGGREGATE_HANDLES command's window is handed to its handler as
//! [`CommandContext::window`]. No admit rules:
//!
//! ```compile_fail
//! use angzarr_router::aggregate::admit_rules;
//! ```

use std::collections::HashMap;

use angzarr_proto::{payload, Any};

use crate::cpb;
use crate::error::{
    call_command, call_handler, AngzarrReason, Bug, CodedError, HandlerError, Refusal,
};
use crate::pb;
use crate::rebuild::Rebuilder;

pub use crate::context::{command_context, fact_context, CommandContext, InputArm};

/// A continuation step: run on the state with every earlier event of the
/// decision folded in, it answers an [`Emit`] of its own.
pub type StepFn<S> = Box<dyn FnOnce(&S, &CommandContext) -> Result<Emit<S>, HandlerError>>;

/// What every command and fact handler returns (decision 14.104;
/// docs/design/command-handling.md §9): events, applied in order, and
/// optionally a continuation run on the state with them folded in, which
/// returns an `Emit` of its own, and so on.
///
/// A [`StreamEnded`](crate::pb::StreamEnded), packed, as the last event ends the
/// stream (decision 14.177). It needs no declaration, and is never folded.
///
/// All of it is **one decision**: a refusal from the handler or any step
/// refuses it all, a bug fails it all, and what is accepted is every step's
/// events, in order, as one list (the wire's `Accepted.events`). There is no
/// step cap: a step that always continues never terminates, a handler bug
/// with no framework guard; a step must be idempotent on its own result,
/// which [`AggregateDispatch::check_step_idempotent`] checks.
pub struct Emit<S> {
    events: Vec<Any>,
    next: Option<StepFn<S>>,
}

impl<S> Emit<S> {
    /// These events, in order, and no continuation.
    pub fn of(events: impl IntoIterator<Item = Any>) -> Self {
        Emit {
            events: events.into_iter().collect(),
            next: None,
        }
    }

    /// No events and no continuation: a decision that records nothing.
    pub fn none() -> Self {
        Emit::of([])
    }

    /// Run `step` on the state once these events (and any continuation
    /// already added) are folded in. The step may itself return an `Emit`
    /// with a continuation.
    pub fn then(
        self,
        step: impl FnOnce(&S, &CommandContext) -> Result<Emit<S>, HandlerError> + 'static,
    ) -> Self
    where
        S: 'static,
    {
        self.push(Box::new(step))
    }

    /// `step` after this emit's continuation, if it has one, else as it.
    fn push(self, step: StepFn<S>) -> Self
    where
        S: 'static,
    {
        let next: StepFn<S> = match self.next {
            None => step,
            Some(first) => {
                Box::new(move |state, ctx| first(state, ctx).map(|emit| emit.push(step)))
            }
        };
        Emit {
            events: self.events,
            next: Some(next),
        }
    }

    /// This step's own events, in order.
    pub fn events(&self) -> &[Any] {
        &self.events
    }

    /// Whether a continuation follows: [`Continues::Somewhere`] when one
    /// does.
    pub fn continues(&self) -> Continues {
        match self.next {
            Some(_) => Continues::Somewhere,
            None => Continues::Nowhere,
        }
    }
}

impl<S> std::fmt::Debug for Emit<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Emit")
            .field("events", &self.events)
            .field("continues", &self.continues())
            .finish()
    }
}

/// What every fact handler returns: events and optionally a continuation,
/// as an [`Emit`], one decision all the same, but its steps fail only with a
/// [`Bug`]: a fact never refuses (decision 14.121, amending 14.104 for
/// facts). It lowers to an [`Emit`] (`From<FactEmit<S>> for Emit<S>`), so a
/// fact runs through the one step-running core a command's does.
///
/// A fact step cannot refuse, nor fail with any [`HandlerError`]:
///
/// ```compile_fail
/// use angzarr_router::aggregate::FactEmit;
/// use angzarr_router::error::{HandlerError, Refusal};
/// let _ = FactEmit::<()>::none().then(|_, _| {
///     Err(HandlerError::from(Refusal::new(angzarr_proto::Any::default())))
/// });
/// ```
///
/// nor with a [`Refusal`]:
///
/// ```compile_fail
/// use angzarr_router::aggregate::FactEmit;
/// use angzarr_router::error::Refusal;
/// let _ = FactEmit::<()>::none().then(|_, _| Err(Refusal::new(angzarr_proto::Any::default())));
/// ```
///
/// and a step cannot return a command's [`Emit`]:
///
/// ```compile_fail
/// use angzarr_router::aggregate::{Emit, FactEmit};
/// let _ = FactEmit::<()>::none().then(|_, _| Ok(Emit::none()));
/// ```
pub struct FactEmit<S>(Emit<S>);

impl<S> FactEmit<S> {
    /// These events, in order, and no continuation.
    pub fn of(events: impl IntoIterator<Item = Any>) -> Self {
        FactEmit(Emit::of(events))
    }

    /// No events and no continuation.
    pub fn none() -> Self {
        FactEmit(Emit::none())
    }

    /// Run `step` on the state once these events are folded in; a step
    /// fails only with a [`Bug`].
    pub fn then(
        self,
        step: impl FnOnce(&S, &CommandContext) -> Result<FactEmit<S>, Bug> + 'static,
    ) -> Self
    where
        S: 'static,
    {
        FactEmit(self.0.then(move |state, ctx| lower(step(state, ctx))))
    }

    /// This step's own events, in order.
    pub fn events(&self) -> &[Any] {
        self.0.events()
    }

    /// Whether a continuation follows.
    pub fn continues(&self) -> Continues {
        self.0.continues()
    }
}

/// A fact step's answer as the shared step-running core takes it: its
/// [`Emit`], or its [`Bug`] as the handler error it lowers to.
fn lower<S>(answer: Result<FactEmit<S>, Bug>) -> Result<Emit<S>, HandlerError> {
    answer.map(Emit::from).map_err(HandlerError::from)
}

impl<S> From<FactEmit<S>> for Emit<S> {
    fn from(fact: FactEmit<S>) -> Self {
        fact.0
    }
}

impl<S> std::fmt::Debug for FactEmit<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("FactEmit").field(&self.0).finish()
    }
}

/// Whether an [`Emit`] continues.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Continues {
    Nowhere,
    Somewhere,
}

/// Why a step is not idempotent on its own result
/// ([`AggregateDispatch::check_step_idempotent`]).
#[derive(Debug, Clone, PartialEq)]
pub enum NotIdempotent {
    /// A run of the step failed.
    Failed(CodedError),
    /// Run again on the state its own events produce, the step emitted
    /// these events.
    EmittedAgain(Vec<Any>),
    /// Run again, the step emitted nothing but continued.
    ContinuedAgain,
}

/// Handles one command (or records one fact) against the rebuilt state.
/// Generated thunks unmarshal to the typed input and call the typed business
/// method.
pub type HandlerFn<S> =
    Box<dyn Fn(&Any, &S, &CommandContext) -> Result<Emit<S>, HandlerError> + Send + Sync>;

/// A decision's business answer: every step's events, or the typed
/// refusal that refused it.
type Decided = Result<Vec<Any>, Refusal>;

/// The next step of a decision being run: the handler, then each
/// continuation, bound to the input and its context.
type Step<'a, S> = Box<dyn FnOnce(&S) -> Result<Emit<S>, HandlerError> + 'a>;

/// The dispatch table for one aggregate.
pub struct AggregateDispatch<S> {
    name: String,
    aggregate: String,
    rebuilder: Rebuilder<S>,
    handlers: HashMap<String, HandlerFn<S>>,
    facts: HashMap<String, HandlerFn<S>>,
    rules_version: String,
}

impl<S> AggregateDispatch<S> {
    /// An empty aggregate table over a Rebuilder.
    pub fn new(
        name: impl Into<String>,
        aggregate: impl Into<String>,
        rebuilder: Rebuilder<S>,
    ) -> Self {
        AggregateDispatch {
            name: name.into(),
            aggregate: aggregate.into(),
            rebuilder,
            handlers: HashMap::new(),
            facts: HashMap::new(),
            rules_version: String::new(),
        }
    }

    /// The rules version reported on every answer (`rules_version`;
    /// decision 14.56): the business binary's full version string, baked in
    /// at build. Empty until declared.
    pub fn with_rules_version(mut self, rules_version: impl Into<String>) -> Self {
        self.rules_version = rules_version.into();
        self
    }

    /// Registers the handler for a fully-qualified command type name: a
    /// command of that type delivered through Handle runs this handler,
    /// which answers an [`Emit`] or the command's typed [`Refusal`]
    /// (`Err(refusal.into())`).
    pub fn on_command(
        mut self,
        full_name: &str,
        thunk: impl Fn(&Any, &S, &CommandContext) -> Result<Emit<S>, HandlerError>
            + Send
            + Sync
            + 'static,
    ) -> Self {
        self.handlers.insert(full_name.to_string(), Box::new(thunk));
        self
    }

    /// Registers the fact handler for a fully-qualified fact type name: a
    /// fact of that type delivered through Record runs this handler, which
    /// records the fact (typically as its first event, possibly with events
    /// that flag it). A fact's handling never refuses: it returns a
    /// [`FactEmit`], and fails only with a [`Bug`], lowered to the one
    /// step-running core a command's [`Emit`] runs through.
    pub fn on_fact(
        mut self,
        full_name: &str,
        thunk: impl Fn(&Any, &S, &CommandContext) -> Result<FactEmit<S>, Bug> + Send + Sync + 'static,
    ) -> Self {
        self.facts.insert(
            full_name.to_string(),
            Box::new(move |any, state, ctx| lower(thunk(any, state, ctx))),
        );
        self
    }

    /// The component name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The aggregate's name.
    pub fn aggregate(&self) -> &str {
        &self.aggregate
    }

    /// The registered fully-qualified command type names.
    pub fn command_types(&self) -> Vec<String> {
        self.handlers.keys().cloned().collect()
    }

    /// The registered fully-qualified fact type names.
    pub fn fact_types(&self) -> Vec<String> {
        self.facts.keys().cloned().collect()
    }

    /// The handler `table` registers for `payload`'s type, else `reason`
    /// (ANGZARR_REASON_UNKNOWN_COMMAND_TYPE for Handle,
    /// ANGZARR_REASON_NO_FACT_HANDLER for Record, so a fact never reaches a
    /// command handler or the reverse) naming the type URL it was given:
    /// the coordinator upcast it, and relays the type as sent beside it
    /// (decision 14.39). A page with no payload is an input of no type: the
    /// router guards no envelope (decision 14.42).
    fn route<'a>(
        table: &'a HashMap<String, HandlerFn<S>>,
        payload: &Any,
        reason: AngzarrReason,
    ) -> Result<&'a HandlerFn<S>, CodedError> {
        table
            .get(crate::type_name_from_url(&payload.type_url))
            .ok_or_else(|| CodedError::unknown_type(reason, &payload.type_url))
    }

    /// `CommandHandlerService.Handle` (decision 14.121): routes the command
    /// ([`Self::route`]) before rebuild, rebuilds the state from the
    /// history (a corrupt persisted event fails the input), runs the
    /// handler's [`Emit`] to its end ([`Self::decide`]), and answers OK
    /// (decision 14.124): accepted, with the events, payloads only, in
    /// order (the coordinator wraps and stamps them) and the state after
    /// them, when the state has a codec (decision 14.12); or refused, with
    /// the typed refusal. Either carries the rules version. Every outcome
    /// with no business answer is the error, a bug.
    pub fn handle(&self, req: &cpb::HandleRequest) -> Result<cpb::HandleResponse, CodedError> {
        crate::known_edition([req.command.as_ref().and_then(|b| b.cover.as_ref())])?;
        let unsent = Any::default();
        let payload = req
            .command
            .as_ref()
            .and_then(|b| b.page.as_ref())
            .and_then(|p| p.payload.as_ref())
            .unwrap_or(&unsent);
        let thunk = Self::route(&self.handlers, payload, AngzarrReason::UnknownCommandType)?;
        let ctx = command_context(req);
        let answer = match self.decide(thunk, payload, req.history.as_ref(), &ctx)? {
            (Ok(events), state) => cpb::handle_response::Answer::Accepted(cpb::Accepted {
                events,
                state: self.rebuilder.encode_state(&state),
            }),
            (Err(refusal), _) => cpb::handle_response::Answer::Refused(refusal.into_packed()),
        };
        Ok(cpb::HandleResponse {
            answer: Some(answer),
            rules_version: self.rules_version.clone(),
        })
    }

    /// `CommandHandlerService.Record` (decision 14.121): as [`Self::handle`]
    /// for a fact, through the fact handlers, answering accepted only: a
    /// fact's handling fails only with a bug, so a refused fact cannot be
    /// expressed.
    pub fn record(&self, req: &cpb::RecordRequest) -> Result<cpb::RecordResponse, CodedError> {
        crate::known_edition([req.fact.as_ref().and_then(|b| b.cover.as_ref())])?;
        let unsent = Any::default();
        let payload = req
            .fact
            .as_ref()
            .and_then(|b| b.page.as_ref())
            .and_then(|p| p.payload.as_ref())
            .unwrap_or(&unsent);
        let thunk = Self::route(&self.facts, payload, AngzarrReason::NoFactHandler)?;
        let ctx = fact_context(req);
        let (decided, state) = self.decide(thunk, payload, req.history.as_ref(), &ctx)?;
        // A fact handler is lowered from a `Bug`, so it never refuses.
        let events = decided.map_err(|refusal| refusal.as_bug())?;
        Ok(cpb::RecordResponse {
            accepted: Some(cpb::Accepted {
                events,
                state: self.rebuilder.encode_state(&state),
            }),
            rules_version: self.rules_version.clone(),
        })
    }

    /// Rebuilds the state from `history`, then runs `thunk` on `any` and
    /// its [`Emit`] to its end, as one decision: each step's events are
    /// folded into the state, seen as they will be persisted (at their
    /// sequences on from the history's head, with the meta the coordinator
    /// will stamp), before the next step runs on it. Answers every step's
    /// events, in order, or the refusal of the step that refused, beside
    /// the state with every accepted event folded in.
    fn decide(
        &self,
        thunk: &HandlerFn<S>,
        any: &Any,
        history: Option<&pb::EventBook>,
        ctx: &CommandContext,
    ) -> Result<(Decided, S), CodedError> {
        let (mut state, _) = self.rebuilder.rebuild(history)?;
        let cover = history
            .and_then(|b| b.cover.as_ref())
            .or(ctx.cover.as_ref());
        let meta = ctx.event_meta(&self.rules_version);
        let mut answered = Vec::new();
        let mut step: Step<'_, S> = Box::new(|state| thunk(any, state, ctx));
        loop {
            let decided = call_command(|| {
                let emit = step(&state)?;
                payload::encode(&emit.events);
                Ok(emit)
            });
            let emit = match decided? {
                Ok(emit) => emit,
                Err(refusal) => return Ok((Err(refusal), state)),
            };
            let at = ctx.next_sequence + answered.len() as u64;
            self.rebuilder
                .apply_emitted(&mut state, &emit.events, cover, at, &meta)?;
            answered.extend(emit.events);
            let Some(next) = emit.next else {
                return Ok((Ok(answered), state));
            };
            step = Box::new(move |state| next(state, ctx));
        }
    }
    /// [`Self::check_step_idempotent`] for a fact's step.
    pub fn check_fact_step_idempotent(
        &self,
        state: &S,
        ctx: &CommandContext,
        step: impl Fn(&S, &CommandContext) -> Result<FactEmit<S>, Bug>,
    ) -> Result<(), NotIdempotent>
    where
        S: Clone,
    {
        self.check_step_idempotent(state, ctx, |state, ctx| lower(step(state, ctx)))
    }

    /// The client library's step-idempotence test helper (decision 14.104):
    /// runs `step` on `state`, folds its own events into a copy, and runs it
    /// again there. Idempotent when the second run emits nothing and
    /// continues nowhere; otherwise the events the second run emitted
    /// ([`NotIdempotent::EmittedAgain`]), or that it continued
    /// ([`NotIdempotent::ContinuedAgain`]), or a run's failure.
    pub fn check_step_idempotent(
        &self,
        state: &S,
        ctx: &CommandContext,
        step: impl Fn(&S, &CommandContext) -> Result<Emit<S>, HandlerError>,
    ) -> Result<(), NotIdempotent>
    where
        S: Clone,
    {
        let first = call_handler(|| step(state, ctx)).map_err(NotIdempotent::Failed)?;
        let mut after = state.clone();
        let meta = ctx.event_meta(&self.rules_version);
        self.rebuilder
            .apply_emitted(
                &mut after,
                &first.events,
                ctx.cover.as_ref(),
                ctx.next_sequence,
                &meta,
            )
            .map_err(NotIdempotent::Failed)?;
        let again = call_handler(|| step(&after, ctx)).map_err(NotIdempotent::Failed)?;
        match (again.events.is_empty(), again.continues()) {
            (false, _) => Err(NotIdempotent::EmittedAgain(again.events)),
            (true, Continues::Somewhere) => Err(NotIdempotent::ContinuedAgain),
            (true, Continues::Nowhere) => Ok(()),
        }
    }
}

#[cfg(test)]
#[path = "aggregate.test.rs"]
mod aggregate_tests;
