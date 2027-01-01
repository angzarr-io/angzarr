//! A policy's business process, as its coordinator sees it: a scripted
//! `PolicyService`, registered with
//! `Registry::described_policy` as a child's would be, by the descriptor
//! its definition stands in for. It answers each
//! trigger with the outputs its reactions name, as business code returns
//! them (a root and a payload in the arm of its kind, decision 14.78), and
//! answers a refusal with the compensation its HandleRefusal callback makes
//! (decision 14.89), or, with no callback,
//! ANGZARR_REASON_NO_REFUSAL_HANDLER.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use angzarr_embedded::angzarr_router::cpb::{
    self, EventCall, HandleRefusalResponse, ReactResponse,
};
use angzarr_embedded::angzarr_router::cpb::{PolicyService, ReactorService};
use angzarr_embedded::angzarr_router::error::{AngzarrReason, Code, CodedError};
use angzarr_embedded::angzarr_router::pb::RefusedCommand;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::v1::{Cover, DeleteStreamRequest, EventBook};
use angzarr_embedded::{type_name, Any};

use crate::tests::hold::Hold;
use crate::tests::projecting::Broken;
use crate::tests::world::{package, root as root_of, Waits};

/// The full name of a delete, as a sender lists it.
pub(crate) const DELETE: &str = "io.angzarr.v1.DeleteStreamRequest";

/// Where a reaction's command is addressed.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Root {
    /// The root a scenario names.
    Named(String),
    /// The trigger's correlation, as a policy whose target is keyed by it may.
    TriggerCorrelation,
    /// Another root than the trigger's, a new one for each trigger: its
    /// root's text with `+`, named. A policy's React never addresses its
    /// trigger's own stream (C-0784).
    Another,
    /// None at all: a policy bug.
    Unnamed,
}

/// An output's arm (decisions 14.78 and 14.91): a command, which its
/// destination may refuse, or a fact, which it records.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Arm {
    Command,
    Fact,
}

/// One reaction: on an event of type `on`, an output of `arm` of type
/// `command` for the policy's destination, at `root`. `aggregate` names the
/// destination's package the type is in.
#[derive(Clone, Debug)]
pub(crate) struct Reaction {
    pub(crate) on: String,
    pub(crate) aggregate: String,
    /// Empty: an output with no payload.
    pub(crate) command: String,
    pub(crate) arm: Arm,
    pub(crate) root: Root,
    /// The aggregate its Cover names, when not the destination.
    pub(crate) covering: Option<String>,
    /// The bytes its payload holds: what a scenario tells two of a type
    /// apart by.
    pub(crate) holding: Vec<u8>,
    /// The streams whose events it is for; none, every one's.
    pub(crate) only: Vec<Cover>,
    /// A delete, its request this one, in place of a `command`.
    pub(crate) deleting: Option<DeleteStreamRequest>,
}

/// What the policy's HandleRefusal callback answers.
#[derive(Clone, Debug)]
pub(crate) enum Translation {
    /// The fact of this type in the source aggregate.
    Fact(String),
    /// A fact with no payload.
    Empty,
    /// No compensation.
    Nothing,
    /// It fails so.
    Fails(CodedError),
    /// It never answers; told once it was asked.
    Never(Arc<tokio::sync::Notify>),
}

/// A policy's script, and what it was handed.
#[derive(Default)]
pub(crate) struct Script {
    pub(crate) reactions: Vec<Reaction>,
    /// Its HandleRefusal callback; none: a policy with no callback.
    pub(crate) translation: Option<Translation>,
    /// Every handled source failing so.
    pub(crate) fails: Option<CodedError>,
    /// How it fails its first tries, each once, the last of these first.
    pub(crate) fails_first: Vec<CodedError>,
    /// The events, by stream and bare type name, it fails on with its bug.
    pub(crate) fails_on: Vec<(angzarr_embedded::v1::Cover, String)>,
    /// The streams it fails on, whatever they hold, and how.
    pub(crate) stuck: Vec<(Cover, Broken)>,
    /// The bare names of what it lists in its sends, when a scenario names
    /// them; otherwise it lists what its reactions send.
    pub(crate) sends: Option<Vec<String>>,
    /// What it lists in its sends beside those, each a type of another
    /// aggregate than its destination, by its aggregate and bare name: a
    /// compensation its refusal callback sends (decision 14.140).
    pub(crate) also_sends: Vec<(String, String)>,
    /// It declares that it sends deletes, though `sends` names what it sends.
    pub(crate) sends_deletes: bool,
    /// Its verdict, as a reactor: the effect is already done.
    pub(crate) done: bool,
    /// Every event it was asked for its verdict on, each with how many it had
    /// been handed by then.
    pub(crate) asked: Vec<(EventBook, usize)>,
    /// Every refusal it was asked for its verdict on.
    pub(crate) asked_of_refusals: Vec<RefusedCommand>,
    /// What happens before its next answer.
    pub(crate) meanwhile: Option<BoxFuture<'static, ()>>,
    /// Where it hangs before each answer.
    pub(crate) hangs: Option<Arc<Hold>>,
    /// How many events it answers before it does.
    pub(crate) hangs_after: usize,
    /// Every trigger it was handed, one event each.
    pub(crate) sources: Vec<EventBook>,
    /// Every refusal it was handed.
    pub(crate) refusals: Vec<RefusedCommand>,
    /// The cause every output of its React names in place of the page that
    /// caused it: unset (`Some(None)`) or another sequence (C-1080).
    pub(crate) cause: Option<Option<angzarr_embedded::v1::Sequence>>,
    /// The deepest trigger it answers, for a chain the scenario leaves
    /// unending (a policy answering each event with a command for a new
    /// stream): past it business code answers nothing, so the call
    /// returns. No limit of the kernel's; the scenario's own horizon.
    pub(crate) horizon: Option<u32>,
    /// How long business code is at work on an event, on the clock it passes on.
    pub(crate) works: Option<(Arc<Waits>, Duration)>,
}

/// The failure `script` answers `source` with of its own: its bug on an
/// event a scenario made it fail on there, or, for an event whose bytes do
/// not decode, ANGZARR_REASON_PAYLOAD_UNDECODABLE, as its router answers a
/// payload it cannot decode (a scenario's events otherwise carry no bytes).
fn own_failure(script: &Script, source: &EventBook) -> Option<CodedError> {
    use angzarr_embedded::angzarr_router::error::PayloadKind;
    let stream = source.cover.as_ref()?;
    match script.stuck.iter().find(|(at, _)| at == stream) {
        Some((_, Broken::Fails(why) | Broken::FailsOnce(why))) => return Some(why.clone()),
        Some((_, Broken::Crashes)) => panic!("it crashes"),
        None => {}
    }
    let events = || {
        source
            .pages
            .iter()
            .filter_map(angzarr_embedded::angzarr_router::page_event)
    };
    if let Some(bad) = events().find(|any| !any.value.is_empty()) {
        let full = bad.type_url.rsplit('/').next().unwrap_or_default();
        let text = "the bytes are not the type's";
        return Some(CodedError::undecodable(
            PayloadKind::Event,
            &bad.type_url,
            full,
            text,
        ));
    }
    let fails = (script.fails_on.iter())
        .any(|(s, event)| s == stream && events().any(|any| bare(any) == *event));
    fails.then(|| internal("ANGZARR_REASON_UNHANDLED_HANDLER_ERROR"))
}

/// One policy.
pub(crate) struct Policy {
    pub(crate) script: Arc<Mutex<Script>>,
}

impl Script {
    /// The full names the policy into `output` lists in its sends: those a
    /// scenario names, in the destination's package, or else every type its
    /// reactions send.
    pub(crate) fn sends(&self, output: &str) -> Vec<String> {
        let also = (self.also_sends.iter())
            .map(|(aggregate, name)| format!("{}{name}", package(aggregate)));
        let sends: Vec<String> = match &self.sends {
            None => self.reactions.iter().map(Reaction::type_name).collect(),
            Some(named) => (named.iter())
                .map(|name| format!("{}{name}", package(output)))
                .collect(),
        };
        let deletes = (self.sends_deletes).then(|| DELETE.to_string());
        sends.into_iter().chain(also).chain(deletes).collect()
    }

    /// `source` handed to it, and what it answers.
    fn answers(&mut self, source: &EventBook) -> Result<Vec<cpb::Output>, CodedError> {
        self.sources.push(source.clone());
        if let Some((clock, span)) = &self.works {
            clock.passes(*span);
        }
        if let Some(fails) = &self.fails {
            return Err(fails.clone());
        }
        if let Some(first) = self.fails_first.pop() {
            return Err(first);
        }
        if let Some(failure) = own_failure(self, source) {
            return Err(failure);
        }
        let horizon = self.horizon.unwrap_or(u32::MAX);
        let pages = source.pages.iter().filter(|page| depth(page) < horizon);
        let outputs = pages.flat_map(|page| self.reacting(source, page));
        Ok(outputs.collect())
    }

    /// `request` handed to its callback, and what that answers.
    fn refused(&mut self, request: &RefusedCommand) -> Result<HandleRefusalResponse, CodedError> {
        self.refusals.push(request.clone());
        let compensation = match &self.translation {
            None => {
                let page = (request.command.as_ref()).and_then(|book| book.page.as_ref());
                let command = page.and_then(|page| page.payload.as_ref());
                let command_type = command.map_or_else(String::new, |any| any.type_url.clone());
                return Err(angzarr_embedded::spec_coded(
                    AngzarrReason::NoRefusalHandler,
                    [("command_type".to_string(), command_type)],
                ));
            }
            Some(Translation::Fails(error)) => return Err(error.clone()),
            Some(Translation::Nothing | Translation::Never(_)) => None,
            Some(Translation::Empty) => Some(Any::default()),
            // A fact of the trigger's own aggregate.
            Some(Translation::Fact(name)) => {
                let source = request
                    .trigger
                    .as_ref()
                    .and_then(|book| book.cover.as_ref());
                source.map(|cover| payload(&cover.aggregate, name))
            }
        };
        Ok(HandleRefusalResponse {
            compensation,
            serialization: None,
        })
    }

    /// What it answers `page` of `source` with.
    fn reacting(
        &self,
        source: &EventBook,
        page: &angzarr_embedded::v1::EventPage,
    ) -> Vec<cpb::Output> {
        let name = angzarr_embedded::angzarr_router::page_event(page).map(bare);
        let reactions = self.reactions.iter();
        let on_it = reactions.filter(|r| name.as_ref() == Some(&r.on));
        let of = source.cover.as_ref();
        let on_it = on_it.filter(|r| r.only.is_empty() || r.only.iter().any(|o| Some(o) == of));
        let outputs = on_it.map(|r| r.output(source, page));
        let caused = outputs.map(|output| match self.cause {
            Some(cause) => cpb::Output { cause, ..output },
            None => output,
        });
        caused.collect()
    }
}

pub(crate) fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The bare type name of a payload: `OrderPlaced` for
/// `/orders.v1.OrderPlaced`.
pub(crate) fn bare(any: &Any) -> String {
    type_name(&any.type_url)
        .rsplit('.')
        .next()
        .unwrap_or_default()
        .to_string()
}

/// `name`'s payload in `aggregate`'s package, empty.
pub(crate) fn payload(aggregate: &str, name: &str) -> Any {
    Any {
        type_url: format!("/{}{name}", package(aggregate)),
        value: Default::default(),
    }
}

impl Reaction {
    /// The full name of what it sends.
    pub(crate) fn type_name(&self) -> String {
        match &self.deleting {
            Some(_) => DELETE.to_string(),
            None => format!("{}{}", package(&self.aggregate), self.command),
        }
    }

    /// The output business code returns for `page` of `source`.
    pub(crate) fn output(
        &self,
        source: &EventBook,
        page: &angzarr_embedded::v1::EventPage,
    ) -> cpb::Output {
        let meta = page.meta.clone().unwrap_or_default();
        let root = match &self.root {
            Root::Named(name) => Some(root_of(name)),
            Root::TriggerCorrelation => meta.correlation_id.clone(),
            Root::Another => (source.cover.as_ref())
                .and_then(|c| c.root.as_ref())
                .map(|trigger| root_of(&format!("{trigger}+"))),
            Root::Unnamed => None,
        };
        let payload = match (&self.deleting, self.command.as_str()) {
            (Some(request), _) => angzarr_embedded::pack(request),
            (None, "") => Any::default(),
            (None, command) => Any {
                value: self.holding.clone().into(),
                ..payload(&self.aggregate, command)
            },
        };
        let aggregate = (self.covering.as_ref()).unwrap_or(&self.aggregate).clone();
        cpb::Output {
            cover: Some(angzarr_embedded::v1::Cover {
                aggregate,
                root,
                edition: None,
            }),
            cause: page.sequence,
            body: Some(match self.arm {
                Arm::Fact => cpb::output::Body::Fact(payload),
                Arm::Command => cpb::output::Body::Command(payload),
            }),
            serialization: None,
        }
    }
}

impl Policy {
    /// What it answers `source` with, once it no longer hangs and what is to
    /// happen meanwhile has.
    async fn answers(&self, source: &EventBook) -> Result<Vec<cpb::Output>, CodedError> {
        let outputs = locked(&self.script).answers(source);
        let hangs = {
            let script = locked(&self.script);
            let hangs = script.hangs.clone();
            hangs.filter(|_| script.sources.len() > script.hangs_after)
        };
        if let Some(hold) = hangs {
            hold.block();
        }
        let outputs = outputs?;
        let meanwhile = locked(&self.script).meanwhile.take();
        if let Some(meanwhile) = meanwhile {
            meanwhile.await;
        }
        Ok(outputs)
    }

    /// What its callback answers `refused` with.
    async fn refused(&self, refused: &RefusedCommand) -> Result<HandleRefusalResponse, CodedError> {
        let translation = locked(&self.script).translation.clone();
        if let Some(Translation::Never(asked)) = translation {
            asked.notify_one();
            std::future::pending::<()>().await;
        }
        locked(&self.script).refused(refused)
    }
}

impl PolicyService for Policy {
    fn react<'a>(
        &'a self,
        request: &'a EventCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<ReactResponse, CodedError>> {
        Box::pin(async move {
            let source = crate::tests::business::handed(request);
            let outputs = self.answers(&source).await?;
            Ok(ReactResponse {
                outputs,
                ..Default::default()
            })
        })
    }

    fn handle_refusal<'a>(
        &'a self,
        request: &'a RefusedCommand,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<HandleRefusalResponse, CodedError>> {
        Box::pin(self.refused(request))
    }
}

/// The policy's script run as a reactor: its reactions are its effect's
/// outputs, or its verdict's where the scenario has the effect done.
impl ReactorService for Policy {
    fn react<'a>(
        &'a self,
        request: &'a cpb::ReactorTrigger,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactorResponse, CodedError>> {
        Box::pin(async move {
            let source = request.trigger.clone().unwrap_or_default();
            let outputs = self.answers(&source).await?;
            Ok(cpb::ReactorResponse { outputs })
        })
    }

    fn verdict<'a>(
        &'a self,
        request: &'a cpb::VerdictRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::VerdictResponse, CodedError>> {
        Box::pin(async move {
            use cpb::verdict_request::Cause;
            let mut script = locked(&self.script);
            if let Some(Cause::Trigger(trigger)) = &request.cause {
                let handed = script.sources.len();
                let on = trigger.trigger.clone().unwrap_or_default();
                script.asked.push((on, handed));
            }
            if let Some(Cause::Refusal(refusal)) = &request.cause {
                let refused = refusal.refusal.clone().unwrap_or_default();
                script.asked_of_refusals.push(refused);
            }
            let (verdict, outputs) = match &request.cause {
                Some(Cause::Trigger(trigger)) if script.done => {
                    let source = trigger.trigger.clone().unwrap_or_default();
                    (cpb::ReactorVerdict::Skip, script.answers(&source)?)
                }
                _ => (cpb::ReactorVerdict::Deliver, Vec::new()),
            };
            Ok(cpb::VerdictResponse {
                verdict: verdict.into(),
                outputs,
            })
        })
    }

    fn handle_refusal<'a>(
        &'a self,
        request: &'a cpb::ReactorRefusal,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<HandleRefusalResponse, CodedError>> {
        Box::pin(async move {
            let refusal = request.refusal.clone().unwrap_or_default();
            self.refused(&refusal).await
        })
    }
}

/// The causation depth of the input that recorded `page`: its produced
/// provenance's, else 0.
pub(crate) fn depth(page: &angzarr_embedded::v1::EventPage) -> u32 {
    use angzarr_embedded::v1::{command_cause, event_meta, fact_cause};
    let causation = page.meta.as_ref().and_then(|meta| meta.causation.as_ref());
    match causation {
        Some(event_meta::Causation::Command(cause)) => match &cause.provenance {
            Some(command_cause::Provenance::Produced(produced)) => produced.depth,
            _ => 0,
        },
        Some(event_meta::Causation::Fact(cause)) => match &cause.provenance {
            Some(fact_cause::Provenance::Produced(produced)) => produced.depth,
            _ => 0,
        },
        Some(event_meta::Causation::Request(_)) | None => 0,
    }
}

/// A policy bug of `code`, INTERNAL.
pub(crate) fn internal(code: &str) -> CodedError {
    CodedError {
        errors: Vec::new(),
        key: code.to_string(),
        args: BTreeMap::new(),
        code: Code::Internal,
    }
}
