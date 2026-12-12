//! PolicyDispatch — a stateless policy: React to one source stream's book
//! of events, ReactToRefusal one refusal of a command it sent (decision 14.118;
//! docs/design/policies.md §6).
//!
//! A policy may read events of several aggregates: its sources are the
//! aggregates of the events it names (decision 14.118; the descriptor's
//! `input_aggregates`), each event registered with the aggregate that records
//! it. A policy holds NO state and rebuilds nothing. React is handed ONE
//! stream's EventBook of one or more pages (decision 14.118): each page of a
//! declared event type answers its outputs, an undeclared one nothing
//! (C-0051, C-0710). An output is the destination stream's root, the payload
//! in the arm of its kind, a command or a fact (decisions 14.78 and 14.91),
//! and its cause: the router names the handed event that caused it, by its
//! sequence (and part), so batching keeps derived ids and the refusal path
//! working. Everything else (its aggregate, edition, identity, correlation and
//! provenance) is the coordinator's, which also checks every output
//! (decision 14.42). The router passes the outputs through as business code
//! returned them, in order.
//!
//! Refusals take ONE path through ONE callback per policy (decision 14.89,
//! [`PolicyDispatch::on_refused`]): it takes the refused command's payload
//! and the destination's typed refusal, and answers as React does
//! (decision 14.140): outputs, commands or facts, to any aggregate its sends
//! lists (a compensation back to the source among them), or a bug for a
//! refusal it does not handle. There is no
//! pass-through and no policy that declines; a policy written by hand with
//! no callback answers ANGZARR_REASON_NO_REFUSAL_HANDLER.

use std::collections::HashMap;

use angzarr_proto::Any;

use crate::cpb;
use crate::error::{call_handler, AngzarrReason, CodedError, HandlerError};
use crate::pb;
use crate::PageContext;
use angzarr_proto::v1::reason_args;

/// Reacts to one source event. Generated thunks unmarshal to the typed
/// event and call the typed business method; the event's place and
/// metadata arrive as a [`PageContext`]. It answers the outputs, built with
/// [`command`] and [`fact`]; the router names their cause.
pub type EventFn = Box<
    dyn for<'a> Fn(&Any, &PageContext<'a>) -> Result<Vec<cpb::Output>, HandlerError> + Send + Sync,
>;

/// A command for the destination stream rooted at `root`: an Output in the
/// command arm (decision 14.91), what generated code builds for a type its
/// destination declares `(command)`. Its cause is the router's to name
/// ([`caused_by`]).
pub fn command(root: Option<pb::Uuid>, payload: Any) -> cpb::Output {
    cpb::Output {
        root,
        body: Some(cpb::output::Body::Command(payload)),
        cause: None,
    }
}

/// A fact for the destination stream rooted at `root`: an Output in the
/// fact arm (decision 14.91), what generated code builds for a type its
/// destination declares `(fact)`. Its cause is the router's to name
/// ([`caused_by`]).
pub fn fact(root: Option<pb::Uuid>, payload: Any) -> cpb::Output {
    cpb::Output {
        root,
        body: Some(cpb::output::Body::Fact(payload)),
        cause: None,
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

/// What an event handler's one refusal callback is handed beside the
/// refused command's payload and its refusal: the full context, read-only
/// (decision 46, Q1).
#[derive(Debug, Clone, Copy)]
pub struct RefusalContext<'a> {
    /// The triggering event the handler reacted to: its cover, sequence and
    /// metadata (the event the refused command's provenance names).
    pub trigger: PageContext<'a>,
    /// The refused command exactly as it was sent: its cover (the
    /// destination and root), its provenance and the identity the
    /// coordinator stamped.
    pub command: &'a pb::CommandBook,
}

/// The page of `trigger` that caused `command`: the one at the sequence its
/// produced provenance names, else the book's first. The coordinator hands
/// a book holding it (policies.md §6).
pub(crate) fn trigger_page<'a>(
    trigger: &'a pb::EventBook,
    command: &pb::CommandBook,
) -> Option<&'a pb::EventPage> {
    let cause = command
        .page
        .as_ref()
        .and_then(|page| match &page.provenance {
            Some(pb::command_page::Provenance::Produced(produced)) => produced.causation.as_ref(),
            _ => None,
        })
        .and_then(|causation| causation.sequence);
    trigger
        .pages
        .iter()
        .find(|page| cause.is_some() && page.sequence == cause)
        .or_else(|| trigger.pages.first())
}

/// The refused command's payload and its [`RefusalContext`], from a
/// ReactToRefusal request's trigger book and command (either may be absent: the
/// router guards no envelope).
pub(crate) fn refusal_context<'a>(
    trigger: Option<&'a pb::EventBook>,
    command: &'a pb::CommandBook,
) -> RefusalContext<'a> {
    let page = trigger.and_then(|book| trigger_page(book, command));
    let cover = trigger.and_then(|book| book.cover.as_ref());
    RefusalContext {
        trigger: match page {
            Some(page) => PageContext::of(cover, page),
            None => PageContext {
                cover,
                sequence: pb::Sequence::default(),
                meta: None,
            },
        },
        command,
    }
}

/// The ANGZARR_REASON_NO_REFUSAL_HANDLER of a hand-written event handler
/// with no refusal callback, naming the refused command's type URL (C-0670).
pub(crate) fn no_refusal_handler(command: &Any) -> CodedError {
    CodedError::keyed(
        AngzarrReason::NoRefusalHandler,
        [(
            reason_args::COMMAND_TYPE.to_string(),
            command.type_url.clone(),
        )],
    )
}

/// The policy's ONE refusal callback (decision 14.89): the refused
/// command's payload (one of the commands it sends), the destination's
/// typed refusal, packed, and the context; answers as React does (decision
/// 14.140), its outputs built with [`command`] and [`fact`], each for any
/// aggregate the policy's sends lists, or a bug for a refusal it does not
/// handle. The router names their cause.
pub type RefusalFn = Box<
    dyn for<'a> Fn(&Any, &Any, &RefusalContext<'a>) -> Result<Vec<cpb::Output>, HandlerError>
        + Send
        + Sync,
>;

/// The dispatch table for one policy component.
pub struct PolicyDispatch {
    name: String,
    /// The aggregates of the events it names, each once, in the order first
    /// named.
    input_aggregates: Vec<String>,
    output_aggregate: String,
    sends: Vec<String>,
    handlers: HashMap<String, EventFn>,
    refused: Option<RefusalFn>,
}

impl PolicyDispatch {
    /// An empty policy table with commands and facts for its one
    /// destination aggregate, `output_aggregate` (decision 14.24). Its sources
    /// are the aggregates of the events it names ([`PolicyDispatch::on_event`]).
    pub fn new(name: impl Into<String>, output_aggregate: impl Into<String>) -> Self {
        PolicyDispatch {
            name: name.into(),
            input_aggregates: Vec::new(),
            output_aggregate: output_aggregate.into(),
            sends: Vec::new(),
            handlers: HashMap::new(),
            refused: None,
        }
    }

    /// Registers the reaction to a fully-qualified event type that
    /// `aggregate` records, which makes `aggregate` one of its sources; it
    /// receives the event's [`PageContext`]: the source book's cover, the
    /// event's sequence and its metadata.
    pub fn on_event(
        mut self,
        aggregate: &str,
        full_name: &str,
        thunk: impl for<'a> Fn(&Any, &PageContext<'a>) -> Result<Vec<cpb::Output>, HandlerError>
            + Send
            + Sync
            + 'static,
    ) -> Self {
        if !self.input_aggregates.iter().any(|held| held == aggregate) {
            self.input_aggregates.push(aggregate.to_string());
        }
        self.handlers.insert(full_name.to_string(), Box::new(thunk));
        self
    }

    /// Declares the commands and facts it sends, by full name, beside
    /// those declared already: its descriptor's `sends` (decision 14.126).
    /// It sends nothing it does not declare: the coordinator refuses any
    /// other output as its bug, ANGZARR_REASON_UNDECLARED_OUTPUT.
    pub fn sending<S: Into<String>>(mut self, full_names: impl IntoIterator<Item = S>) -> Self {
        self.sends.extend(full_names.into_iter().map(Into::into));
        self
    }

    /// Registers the policy's ONE refusal callback (decision 14.89),
    /// replacing any earlier one: every refusal of a command the policy
    /// sent reaches it.
    pub fn on_refused(
        mut self,
        thunk: impl for<'a> Fn(&Any, &Any, &RefusalContext<'a>) -> Result<Vec<cpb::Output>, HandlerError>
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

    /// The aggregates whose events this policy consumes: those of the events
    /// it names, each once, in the order first named.
    pub fn input_aggregates(&self) -> &[String] {
        &self.input_aggregates
    }

    /// The one aggregate its commands and facts go to: the descriptor's
    /// output aggregate, which the coordinator addresses them to and checks
    /// them against (decision 14.42).
    pub fn output_aggregate(&self) -> &str {
        &self.output_aggregate
    }

    /// The full names of the commands and facts it declares it sends
    /// ([`PolicyDispatch::sending`]).
    pub fn sends(&self) -> &[String] {
        &self.sends
    }

    /// The registered fully-qualified event type names.
    pub fn event_types(&self) -> Vec<String> {
        self.handlers.keys().cloned().collect()
    }

    /// `PolicyService.React`: the outputs for each event of the handed
    /// book, in page order, each output naming the event that caused it
    /// ([`caused_by`]), as business code returned them, commands and facts
    /// in one index space and in order (decision 14.69); none for an
    /// undeclared event type, a meta-event or a book with no page. The
    /// router guards no envelope (decision 14.42).
    pub fn react(&self, req: &cpb::ReactRequest) -> Result<cpb::ReactResponse, CodedError> {
        let mut outputs = Vec::new();
        let Some(book) = req.events.as_ref() else {
            return Ok(cpb::ReactResponse { outputs });
        };
        for page in &book.pages {
            let Some(event) = crate::page_event(page) else {
                continue;
            };
            // A policy reacts to its declared types only (C-0051).
            let Some(thunk) = self
                .handlers
                .get(crate::type_name_from_url(&event.type_url))
            else {
                continue;
            };
            let context = PageContext::of(book.cover.as_ref(), page);
            let answered = call_handler(|| thunk(event, &context))?;
            outputs.extend(caused_by(answered, context.sequence));
        }
        Ok(cpb::ReactResponse { outputs })
    }

    /// `PolicyService.ReactToRefusal`: the policy's one refusal callback run on
    /// the refused command's payload and the destination's refusal, its
    /// answer React's (decision 14.140): its outputs, as business code
    /// returned them, in order, each caused by the trigger event: the
    /// coordinator checks, addresses, identifies and delivers them. A failing callback, or one
    /// answering a bug for a refusal it does not handle, is a policy bug
    /// (dead-lettered and alerted; C-0854). With no callback (a policy
    /// written by hand), ANGZARR_REASON_NO_REFUSAL_HANDLER naming the
    /// refused command's type URL (C-0670).
    pub fn react_to_refusal(
        &self,
        req: &crate::pb::RefusedCommand,
    ) -> Result<cpb::ReactResponse, CodedError> {
        let unsent = pb::CommandBook::default();
        let sent = req.command.as_ref().unwrap_or(&unsent);
        let untyped = Any::default();
        let command = sent
            .page
            .as_ref()
            .and_then(|page| page.payload.as_ref())
            .unwrap_or(&untyped);
        let Some(refused) = self.refused.as_ref() else {
            return Err(no_refusal_handler(command));
        };
        let refusal = req.refusal.as_ref().unwrap_or(&untyped);
        let context = refusal_context(req.trigger.as_ref(), sent);
        let outputs = call_handler(|| refused(command, refusal, &context))?;
        Ok(cpb::ReactResponse {
            outputs: caused_by(outputs, context.trigger.sequence),
        })
    }
}

#[cfg(test)]
#[path = "policy.test.rs"]
mod policy_tests;

#[cfg(test)]
#[path = "refusal.test.rs"]
mod refusal_tests;
