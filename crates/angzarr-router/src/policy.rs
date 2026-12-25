//! PolicyDispatch — a stateless policy: React to one source stream's book
//! of events, HandleRefusal one refusal of a command it sent (decision 14.118;
//! docs/design/policies.md §6).
//!
//! A policy holds NO state and rebuilds nothing. React is handed ONE
//! stream's EventBook of one or more pages (decision 14.118): each page of a
//! declared event type answers its outputs, an undeclared one nothing
//! (C-0051, C-0710). An output is a Cover naming the destination stream's
//! root (decision 14.179), the payload in the arm of its kind, a command or a
//! fact (decision 14.91), and its cause: the router names the handed event that caused it, by its
//! sequence, so batching keeps derived ids and the refusal path
//! working. Everything else (its Cover's aggregate and edition, its identity, correlation and
//! provenance) is the coordinator's, which also checks every output
//! (decision 14.42). The router passes the outputs through as business code
//! returned them, in order.
//!
//! Refusals take ONE path through ONE callback per policy (decision 14.89,
//! [`PolicyDispatch::on_refused`]): it takes the refused command's payload
//! and what came back of it ([`Refused`]), and answers as React does
//! (decision 14.140): outputs, commands or facts, to any aggregate its sends
//! lists (a compensation back to the source among them), or a bug for a
//! refusal it does not handle. There is no
//! pass-through and no policy that declines; a policy written by hand with
//! no callback answers ANGZARR_REASON_NO_REFUSAL_HANDLER.

use std::collections::HashMap;

use angzarr_proto::Any;

use crate::context::refusal_context;
use crate::cpb;
use crate::error::{call_handler, CodedError, HandlerError};
use crate::pb;
use crate::pb::refused_command::Answer;
use crate::{no_refusal_handler, PageContext};

/// The kernel's [`caused_by`], which names the cause of a policy's
/// outputs, under the policy's path too.
pub use crate::caused_by;
/// The kernel's [`RefusalContext`], which a policy's refusal callback is
/// handed, under the policy's path too.
pub use crate::context::RefusalContext;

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
/// ([`caused_by`]). Its Cover names the root alone: the coordinator stamps
/// the aggregate its type's declaration names, where its process has one
/// (decision 14.187).
pub fn command(root: Option<pb::Uuid>, payload: Any) -> cpb::Output {
    to_root(root, cpb::output::Body::Command(payload))
}

/// `body` for the stream rooted at `root`.
fn to_root(root: Option<pb::Uuid>, body: cpb::output::Body) -> cpb::Output {
    cpb::Output {
        cover: Some(pb::Cover {
            root,
            ..pb::Cover::default()
        }),
        body: Some(body),
        cause: None,
        expected_sequence: None,
    }
}

/// A fact for the destination stream rooted at `root`: an Output in the
/// fact arm (decision 14.91), what generated code builds for a type its
/// destination declares `(fact)`. Its cause is the router's to name
/// ([`caused_by`]).
pub fn fact(root: Option<pb::Uuid>, payload: Any) -> cpb::Output {
    to_root(root, cpb::output::Body::Fact(payload))
}

/// What came back of a command a policy sent (decision 14.196): exactly
/// one of the two ways a sent command can end without being done.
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
        match &refused.answer {
            Some(Answer::Moved(pb::TargetMoved { expected, actual })) => Refused::Moved {
                expected: expected.unwrap_or_default(),
                actual: actual.unwrap_or_default(),
            },
            Some(Answer::Refusal(refusal)) => Refused::ByBusiness(refusal.clone()),
            None => Refused::ByBusiness(Any::default()),
        }
    }
}

/// The policy's ONE refusal callback (decision 14.89): the refused command's
/// payload (one of the commands it sends), what came back of it and the
/// context; answers as React does (decision 14.140), its outputs built with
/// [`command`] and [`fact`], each for any aggregate the policy's sends lists,
/// or a bug for a refusal it does not handle. The router names their cause.
pub type RefusalFn = Box<
    dyn for<'a> Fn(&Any, &Refused, &RefusalContext<'a>) -> Result<Vec<cpb::Output>, HandlerError>
        + Send
        + Sync,
>;

/// The dispatch table for one policy component.
pub struct PolicyDispatch {
    name: String,
    /// The aggregates of the events it names, each once, in the order first
    /// named.
    input_aggregates: Vec<String>,
    sends: Vec<String>,
    handlers: HashMap<String, EventFn>,
    refused: Option<RefusalFn>,
}

impl PolicyDispatch {
    /// An empty policy table. It declares no destination (decision
    /// 14.180): each output's is its type's. Its sources are the aggregates of the events it names ([`PolicyDispatch::on_event`]).
    pub fn new(name: impl Into<String>) -> Self {
        PolicyDispatch {
            name: name.into(),
            input_aggregates: Vec::new(),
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
        thunk: impl for<'a> Fn(
                &Any,
                &Refused,
                &RefusalContext<'a>,
            ) -> Result<Vec<cpb::Output>, HandlerError>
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
    /// undeclared event type or a book with no page. A stream's delete or its
    /// end that the policy has no thunk for fails UNIMPLEMENTED. The router
    /// guards no envelope (decision 14.42) but a named edition.
    pub fn react(&self, req: &cpb::ReactRequest) -> Result<cpb::ReactResponse, CodedError> {
        let mut outputs = Vec::new();
        let Some(book) = req.events.as_ref() else {
            return Ok(cpb::ReactResponse { outputs });
        };
        crate::known_edition([book.cover.as_ref()])?;
        for page in &book.pages {
            let Some(event) = crate::page_event(page) else {
                continue;
            };
            // A policy reacts to its declared types only (C-0051).
            let Some(thunk) = self
                .handlers
                .get(crate::type_name_from_url(&event.type_url))
            else {
                match crate::unwritten(event) {
                    Some(unwritten) => return Err(unwritten),
                    None => continue,
                }
            };
            let context = PageContext::of(book.cover.as_ref(), page);
            let answered = call_handler(|| thunk(event, &context))?;
            outputs.extend(caused_by(answered, context.sequence));
        }
        Ok(cpb::ReactResponse { outputs })
    }

    /// `PolicyService.HandleRefusal`: the policy's one refusal callback run on
    /// the refused command's payload and what came back of it, its answer
    /// React's (decision 14.140): its outputs, as business code returned them,
    /// in order, each caused by the trigger event: the coordinator checks,
    /// addresses, identifies and delivers them. A failing callback, or one
    /// answering a bug for a refusal it does not handle, is a policy bug
    /// (dead-lettered and alerted; C-0854). With no callback (a policy written
    /// by hand), ANGZARR_REASON_NO_REFUSAL_HANDLER naming the refused command's
    /// type URL (C-0670).
    pub fn handle_refusal(
        &self,
        req: &crate::pb::RefusedCommand,
    ) -> Result<cpb::HandleRefusalResponse, CodedError> {
        let unsent = pb::CommandBook::default();
        let sent = req.command.as_ref().unwrap_or(&unsent);
        let trigger = req.trigger.as_ref().and_then(|b| b.cover.as_ref());
        crate::known_edition([sent.cover.as_ref(), trigger])?;
        let untyped = Any::default();
        let command = sent
            .page
            .as_ref()
            .and_then(|page| page.payload.as_ref())
            .unwrap_or(&untyped);
        let Some(refused) = &self.refused else {
            return Err(no_refusal_handler(command));
        };
        let context = refusal_context(req.trigger.as_ref(), sent);
        let outputs = call_handler(|| refused(command, &Refused::of(req), &context))?;
        Ok(cpb::HandleRefusalResponse {
            outputs: caused_by(outputs, context.trigger.sequence),
            state: None,
        })
    }
}

#[cfg(test)]
#[path = "policy.test.rs"]
mod policy_tests;

#[cfg(test)]
#[path = "refusal.test.rs"]
mod refusal_tests;
