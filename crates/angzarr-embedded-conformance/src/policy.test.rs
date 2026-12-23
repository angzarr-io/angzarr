//! A policy's business process, as its coordinator sees it: a scripted
//! `PolicyService`, registered with
//! `Registry::described_policy` as a child's would be, by the descriptor
//! its definition stands in for. It answers each
//! trigger with the outputs its reactions name, as business code returns
//! them (a root and a payload in the arm of its kind, decision 14.78), and
//! answers a refusal with the outputs its HandleRefusal callback makes, as
//! React answers (decisions 14.89 and 14.140), or, with no callback,
//! ANGZARR_REASON_NO_REFUSAL_HANDLER.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use angzarr_embedded::angzarr_router::cpb::PolicyService;
use angzarr_embedded::angzarr_router::cpb::{
    self, HandleRefusalResponse, ReactRequest, ReactResponse,
};
use angzarr_embedded::angzarr_router::error::{AngzarrReason, Code, CodedError};
use angzarr_embedded::angzarr_router::pb::RefusedCommand;
use angzarr_embedded::angzarr_router::policy;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::v1::{command_page, EventBook};
use angzarr_embedded::{type_name, Any};

use crate::tests::world::{package, root as root_of};

/// Where a reaction's command is addressed.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Root {
    /// The root a scenario names.
    Named(String),
    /// The trigger's correlation, as a policy to a process manager may.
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
    pub(crate) command: String,
    pub(crate) arm: Arm,
    pub(crate) root: Root,
    /// The aggregate and the edition its Cover names, when not the
    /// destination and none.
    pub(crate) covering: Option<(String, Option<String>)>,
    /// The sequence it expects its target to be at (decision 14.196).
    pub(crate) expecting: Option<u64>,
}

/// What the policy's HandleRefusal callback answers, each output caused
/// by the trigger event.
#[derive(Clone, Debug)]
pub(crate) enum Translation {
    /// The fact of this type in the source aggregate, for the trigger's
    /// root.
    Fact(String),
    /// These outputs, each a type of its `aggregate`'s package at its root.
    Outputs(Vec<Reaction>),
    /// A fact with no payload, its Cover naming this aggregate and the
    /// trigger's root (C-1076).
    Empty(String),
    /// A failure.
    Fails(CodedError),
}

/// A policy's script, and what it was handed.
#[derive(Default)]
pub(crate) struct Script {
    pub(crate) reactions: Vec<Reaction>,
    /// Its HandleRefusal callback; none: a policy with no callback.
    pub(crate) translation: Option<Translation>,
    /// Every handled source failing so.
    pub(crate) fails: Option<CodedError>,
    /// The events, by stream and bare type name, it fails on with its bug.
    pub(crate) fails_on: Vec<(angzarr_embedded::v1::Cover, String)>,
    /// The bare names of what it lists in its sends, when a scenario names
    /// them; otherwise it lists what its reactions send.
    pub(crate) sends: Option<Vec<String>>,
    /// What it lists in its sends beside those, each a type of another
    /// aggregate than its destination, by its aggregate and bare name: a
    /// compensation its refusal callback sends (decision 14.140).
    pub(crate) also_sends: Vec<(String, String)>,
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
}

/// The failure `script` answers `source` with of its own: its bug on an
/// event a scenario made it fail on there, or, for an event whose bytes do
/// not decode, ANGZARR_REASON_PAYLOAD_UNDECODABLE, as its router answers a
/// payload it cannot decode (a scenario's events otherwise carry no bytes).
fn own_failure(script: &Script, source: &EventBook) -> Option<CodedError> {
    use angzarr_embedded::angzarr_router::error::PayloadKind;
    let stream = source.cover.as_ref()?;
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
            None => (self.reactions.iter())
                .map(|r| format!("{}{}", package(&r.aggregate), r.command))
                .collect(),
            Some(named) => (named.iter())
                .map(|name| format!("{}{name}", package(output)))
                .collect(),
        };
        sends.into_iter().chain(also).collect()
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
        let payload = payload(&self.aggregate, &self.command);
        let (aggregate, edition) =
            (self.covering.clone()).unwrap_or_else(|| (self.aggregate.clone(), None));
        cpb::Output {
            cover: Some(angzarr_embedded::v1::Cover {
                aggregate,
                root,
                edition,
            }),
            cause: page.sequence,
            body: Some(match self.arm {
                Arm::Fact => cpb::output::Body::Fact(payload),
                Arm::Command => cpb::output::Body::Command(payload),
            }),
            expected_sequence: self.expecting.map(angzarr_embedded::v1::Sequence::at),
        }
    }
}

impl PolicyService for Policy {
    fn react<'a>(
        &'a self,
        request: &'a ReactRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<ReactResponse, CodedError>> {
        Box::pin(async move {
            let mut script = locked(&self.script);
            let source = request.events.clone().unwrap_or_default();
            script.sources.push(source.clone());
            if let Some(fails) = &script.fails {
                return Err(fails.clone());
            }
            if let Some(failure) = own_failure(&script, &source) {
                return Err(failure);
            }
            let horizon = script.horizon.unwrap_or(u32::MAX);
            let outputs = source
                .pages
                .iter()
                .filter(|page| depth(page) < horizon)
                .filter_map(|page| {
                    let name = bare(angzarr_embedded::angzarr_router::page_event(page)?);
                    let outputs: Vec<cpb::Output> = (script.reactions.iter())
                        .filter(|r| r.on == name)
                        .map(|r| r.output(&source, page))
                        .collect();
                    Some(outputs)
                })
                .flatten()
                .map(|output| match script.cause {
                    Some(cause) => cpb::Output { cause, ..output },
                    None => output,
                })
                .collect();
            Ok(ReactResponse { outputs })
        })
    }

    fn handle_refusal<'a>(
        &'a self,
        request: &'a RefusedCommand,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<HandleRefusalResponse, CodedError>> {
        Box::pin(async move {
            let mut script = locked(&self.script);
            script.refusals.push(request.clone());
            // The trigger: the page the refused command's provenance names.
            let cause = (request.command.as_ref())
                .and_then(|book| book.page.as_ref())
                .and_then(|page| match &page.provenance {
                    Some(command_page::Provenance::Produced(produced)) => {
                        produced.causation.clone()
                    }
                    _ => None,
                })
                .and_then(|trigger| trigger.sequence)
                .unwrap_or_default();
            match &script.translation {
                None => {
                    let command_type = (request.command.as_ref())
                        .and_then(|c| c.page.as_ref())
                        .and_then(|page| page.payload.as_ref())
                        .map_or_else(String::new, |any| any.type_url.clone());
                    Err(angzarr_embedded::spec_coded(
                        AngzarrReason::NoRefusalHandler,
                        [("command_type".to_string(), command_type)],
                    ))
                }
                // A fact of the trigger's own aggregate, for its root.
                Some(Translation::Fact(name)) => {
                    let trigger = (request.trigger.as_ref()).and_then(|book| book.cover.as_ref());
                    let output = |cover: &angzarr_embedded::v1::Cover| {
                        policy::fact(cover.root.clone(), payload(&cover.aggregate, name))
                    };
                    Ok(HandleRefusalResponse {
                        state: None,
                        outputs: policy::caused_by(
                            trigger.map(output).into_iter().collect(),
                            cause,
                        ),
                    })
                }
                Some(Translation::Outputs(reactions)) => {
                    let source = request.trigger.clone().unwrap_or_default();
                    let page = (source.pages.iter()).find(|page| page.sequence == Some(cause));
                    let outputs = (reactions.iter())
                        .zip(std::iter::repeat(page.cloned().unwrap_or_default()))
                        .map(|(reaction, page)| reaction.output(&source, &page))
                        .collect();
                    Ok(HandleRefusalResponse {
                        state: None,
                        outputs: policy::caused_by(outputs, cause),
                    })
                }
                // For the trigger's root, of no type.
                Some(Translation::Empty(aggregate)) => {
                    let root = (request.trigger.as_ref())
                        .and_then(|book| book.cover.as_ref())
                        .and_then(|cover| cover.root.clone());
                    let mut fact = policy::fact(root, Any::default());
                    fact.cover.get_or_insert_default().aggregate = aggregate.clone();
                    Ok(HandleRefusalResponse {
                        state: None,
                        outputs: policy::caused_by(vec![fact], cause),
                    })
                }
                Some(Translation::Fails(error)) => Err(error.clone()),
            }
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
        Some(event_meta::Causation::Event(cause)) => {
            cause.produced.as_ref().map_or(0, |produced| produced.depth)
        }
        None => 0,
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
