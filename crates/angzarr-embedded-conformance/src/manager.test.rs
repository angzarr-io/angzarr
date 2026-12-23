//! A process manager's business process, as its coordinator sees it: a
//! scripted `CommandHandlerService`, registered with
//! `Registry::described_process_manager` by the descriptor its definition
//! stands in for (decision 14.136). It is handed events only, each wrapped
//! as the fact `RecordTrigger` (a refusal of a command it sent as
//! `RecordRefusal`; decision 14.168), with its instance's history, and
//! answers accepted: for each page it has a reaction to, its own events and
//! the outputs the reaction names, each output naming that page as its
//! cause; a page with no reaction answers one `Noted` event, so every
//! handed event leaves a trace on its stream.

use std::sync::{Arc, Mutex};

use angzarr_embedded::angzarr_router::cpb::CommandHandlerService;
use angzarr_embedded::angzarr_router::cpb::{self, RecordRequest, RecordResponse};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::v1::{
    component_descriptor, ComponentDescriptor, EventBook, ProcessManagerDescriptor, RefusedCommand,
    Sequence, StateDescriptor,
};

use crate::tests::policy::{bare, locked, payload, Reaction};
use crate::tests::world::package;

/// The own event a page with no reaction answers.
pub(crate) const NOTED: &str = "Noted";

/// One reaction: on an event of type `on`, these own events and outputs.
#[derive(Clone, Debug, Default)]
pub(crate) struct Answering {
    pub(crate) on: String,
    pub(crate) events: Vec<String>,
    pub(crate) outputs: Vec<Reaction>,
}

/// A trigger a process manager was handed to record: its RecordTrigger
/// unwrapped, beside the request's own parts.
#[derive(Clone, Debug)]
pub(crate) struct Handed {
    /// The trigger the fact wraps.
    pub(crate) events: Option<EventBook>,
    pub(crate) history: Option<EventBook>,
}

/// A refusal a process manager was handed to record: its RecordRefusal
/// unwrapped, beside the request's own parts.
#[derive(Clone, Debug)]
pub(crate) struct RefusalHanded {
    pub(crate) refused: Option<RefusedCommand>,
    /// The instance's history it is recorded over.
    pub(crate) history: Option<EventBook>,
}

/// A process manager's script, and what it was handed.
#[derive(Default)]
pub(crate) struct ManagerScript {
    pub(crate) reactions: Vec<Answering>,
    /// Every trigger it was handed.
    pub(crate) handed: Vec<Handed>,
    /// Every refusal it was handed.
    pub(crate) refusals: Vec<RefusalHanded>,
    /// What its refusal callback answers the refusal of a command of type
    /// `on`, each naming the event that caused the command as its cause.
    pub(crate) refusal_answers: Vec<Answering>,
    /// Its refusal callback's failure, in place of its answer.
    pub(crate) refusal_fails: Option<CodedError>,
    pub(crate) fails: Option<CodedError>,
    /// The rules version it reports, when not the one it is registered at.
    pub(crate) reported: Option<String>,
    /// The cause every output names in place of its page: unset
    /// (`Some(None)`) or another sequence.
    pub(crate) cause: Option<Option<Sequence>>,
    /// The bare names its sends lists, when a scenario names them (in the
    /// destination's package of the first reaction naming each); else
    /// every type its reactions send.
    pub(crate) sends: Option<Vec<(String, String)>>,
    /// The bare names of its own events, when a scenario names them; else
    /// every event its reactions answer, and `Noted`.
    pub(crate) events: Option<Vec<String>>,
}

/// One process manager, as a scenario defines it.
pub(crate) struct ManagerDef {
    pub(crate) name: String,
    pub(crate) aggregate: String,
    /// Each source aggregate, with the bare names of the events of it it
    /// handles.
    pub(crate) inputs: Vec<(String, String)>,
    /// The (aggregate, bare name) of each event that may start an instance.
    pub(crate) starting: Vec<(String, String)>,
    pub(crate) rules_version: String,
    pub(crate) script: Arc<Mutex<ManagerScript>>,
}

impl ManagerDef {
    /// Its descriptor, as its generator would write it.
    pub(crate) fn descriptor(&self) -> ComponentDescriptor {
        let script = locked(&self.script);
        let mut inputs: Vec<String> = Vec::new();
        for (aggregate, _) in &self.inputs {
            if !inputs.contains(aggregate) {
                inputs.push(aggregate.clone());
            }
        }
        let sends = match &script.sends {
            Some(named) => (named.iter())
                .map(|(aggregate, name)| format!("{}{name}", package(aggregate)))
                .collect(),
            None => (script.reactions.iter())
                .chain(script.refusal_answers.iter())
                .flat_map(|r| r.outputs.iter())
                .map(|o| format!("{}{}", package(&o.aggregate), o.command))
                .collect(),
        };
        let own = package(&self.aggregate);
        let events = match &script.events {
            Some(named) => named.iter().map(|name| format!("{own}{name}")).collect(),
            None => (script.reactions.iter())
                .chain(script.refusal_answers.iter())
                .flat_map(|r| r.events.iter())
                .chain(std::iter::once(&NOTED.to_string()))
                .map(|name| format!("{own}{name}"))
                .collect(),
        };
        ComponentDescriptor {
            name: self.name.clone(),
            rules_version: self.rules_version.clone(),
            kind: Some(component_descriptor::Kind::ProcessManager(
                ProcessManagerDescriptor {
                    aggregate: self.aggregate.clone(),
                    state: Some(StateDescriptor {
                        type_name: format!("{own}State"),
                    }),
                    input_aggregates: inputs,
                    starting_types: (self.starting.iter())
                        .map(|(aggregate, name)| format!("{}{name}", package(aggregate)))
                        .collect(),
                    sends,
                    events,
                    per_call: 0,
                },
            )),
        }
    }

    /// Its handler, answering its script.
    pub(crate) fn handler(&self) -> Manager {
        Manager {
            aggregate: self.aggregate.clone(),
            rules_version: self.rules_version.clone(),
            script: Arc::clone(&self.script),
        }
    }
}

/// A process manager's handler.
pub(crate) struct Manager {
    aggregate: String,
    rules_version: String,
    script: Arc<Mutex<ManagerScript>>,
}

impl CommandHandlerService for Manager {
    fn record<'a>(
        &'a self,
        request: &'a RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<RecordResponse, CodedError>> {
        Box::pin(async move {
            let payload = (request.fact.as_ref())
                .and_then(|book| book.page.as_ref())
                .and_then(|page| page.payload.clone())
                .unwrap_or_default();
            if bare(&payload) == "RecordRefusal" {
                let wrapped = <cpb::RecordRefusal as prost::Message>::decode(payload.value);
                let handed = RefusalHanded {
                    refused: wrapped.expect("a refusal").refused,
                    history: request.history.clone(),
                };
                return self.on_refusal(handed);
            }
            let wrapped = <cpb::RecordTrigger as prost::Message>::decode(payload.value);
            let handed = Handed {
                events: wrapped.expect("a trigger").trigger,
                history: request.history.clone(),
            };
            self.on_trigger(handed)
        })
    }
}

impl Manager {
    /// Its answer to a trigger, as its script says.
    fn on_trigger(&self, request: Handed) -> Result<RecordResponse, CodedError> {
        let mut script = locked(&self.script);
        script.handed.push(request.clone());
        if let Some(fails) = &script.fails {
            return Err(fails.clone());
        }
        let source = request.events.clone().unwrap_or_default();
        let rules_version = (script.reported.clone()).unwrap_or_else(|| self.rules_version.clone());
        let mut response = cpb::Accepted::default();
        for page in &source.pages {
            let Some(event) = angzarr_embedded::angzarr_router::page_event(page) else {
                continue;
            };
            let name = bare(event);
            let cause = script.cause.unwrap_or(page.sequence);
            let reactions: Vec<&Answering> =
                script.reactions.iter().filter(|r| r.on == name).collect();
            let events: Vec<String> = match reactions.is_empty() {
                true => vec![NOTED.to_string()],
                false => reactions.iter().flat_map(|r| r.events.clone()).collect(),
            };
            (response.events).extend(events.iter().map(|name| payload(&self.aggregate, name)));
            (response.causes).extend(events.iter().filter_map(|_| page.sequence));
            for reaction in reactions.iter().flat_map(|r| r.outputs.iter()) {
                response.outputs.push(cpb::Output {
                    cause,
                    ..reaction.output(&source, page)
                });
            }
        }
        Ok(RecordResponse {
            accepted: Some(response),
            rules_version,
        })
    }

    /// Its answer to a refusal, as its script says.
    fn on_refusal(&self, request: RefusalHanded) -> Result<RecordResponse, CodedError> {
        let mut script = locked(&self.script);
        script.refusals.push(request.clone());
        if let Some(fails) = &script.refusal_fails {
            return Err(fails.clone());
        }
        let refused = request.refused.clone().unwrap_or_default();
        let trigger = refused.trigger.unwrap_or_default();
        let command = (refused.command.as_ref())
            .and_then(|book| book.page.as_ref())
            .and_then(|page| page.payload.as_ref())
            .map(bare)
            .unwrap_or_default();
        let mut response = cpb::Accepted::default();
        if let Some(page) = trigger.pages.first() {
            for answering in script.refusal_answers.iter().filter(|r| r.on == command) {
                (response.events).extend(
                    answering
                        .events
                        .iter()
                        .map(|name| payload(&self.aggregate, name)),
                );
                (response.causes).extend(answering.events.iter().filter_map(|_| page.sequence));
                for output in &answering.outputs {
                    response.outputs.push(output.output(&trigger, page));
                }
            }
        }
        Ok(RecordResponse {
            accepted: Some(response),
            rules_version: self.rules_version.clone(),
        })
    }
}
