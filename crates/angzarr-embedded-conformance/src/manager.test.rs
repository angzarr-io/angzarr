//! A process manager's business process, as its coordinator sees it: a
//! scripted angzarr-router `ProcessManagerHandler`, registered with
//! `Registry::process_manager` by the descriptor its definition stands in
//! for (decision 14.136). It is handed events only, with its instance's
//! history, and answers each page it has a reaction to with its own events
//! and the outputs the reaction names, each naming that page as its
//! cause; a page with no reaction answers one `Noted` event, so every
//! handed event leaves a trace on its stream.

use std::sync::{Arc, Mutex};

use angzarr_embedded::angzarr_router::cpb::{
    self, ProcessManagerReactToRefusalRequest, ProcessManagerRequest, ProcessManagerResponse,
};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::router::ProcessManagerHandler;
use angzarr_embedded::v1::{
    component_descriptor, ComponentDescriptor, ProcessManagerDescriptor, Sequence, StateDescriptor,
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

/// A process manager's script, and what it was handed.
#[derive(Default)]
pub(crate) struct ManagerScript {
    pub(crate) reactions: Vec<Answering>,
    /// Every React request it was handed.
    pub(crate) handed: Vec<ProcessManagerRequest>,
    /// Every ReactToRefusal request it was handed.
    pub(crate) refusals: Vec<ProcessManagerReactToRefusalRequest>,
    pub(crate) fails: Option<CodedError>,
    /// The rules version it reports, when not the one it is registered at.
    pub(crate) reported: Option<String>,
    /// The cause every event and output names in place of its page:
    /// unset (`Some(None)`) or another sequence.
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
                .flat_map(|r| r.outputs.iter())
                .map(|o| format!("{}{}", package(&o.aggregate), o.command))
                .collect(),
        };
        let own = package(&self.aggregate);
        let events = match &script.events {
            Some(named) => named.iter().map(|name| format!("{own}{name}")).collect(),
            None => (script.reactions.iter())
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
                },
            )),
        }
    }

    /// Its handler, answering its script.
    pub(crate) fn handler(&self) -> Manager {
        Manager {
            name: self.name.clone(),
            aggregate: self.aggregate.clone(),
            rules_version: self.rules_version.clone(),
            script: Arc::clone(&self.script),
        }
    }
}

/// A process manager's handler.
pub(crate) struct Manager {
    name: String,
    aggregate: String,
    rules_version: String,
    script: Arc<Mutex<ManagerScript>>,
}

impl ProcessManagerHandler for Manager {
    fn name(&self) -> &str {
        &self.name
    }

    async fn react(
        &self,
        request: &ProcessManagerRequest,
    ) -> Result<ProcessManagerResponse, CodedError> {
        let mut script = locked(&self.script);
        script.handed.push(request.clone());
        if let Some(fails) = &script.fails {
            return Err(fails.clone());
        }
        let source = request.events.clone().unwrap_or_default();
        let mut response = ProcessManagerResponse {
            rules_version: (script.reported.clone()).unwrap_or_else(|| self.rules_version.clone()),
            ..ProcessManagerResponse::default()
        };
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
            response
                .events
                .extend(events.iter().map(|name| cpb::ProcessManagerEvent {
                    event: Some(payload(&self.aggregate, name)),
                    cause,
                }));
            for reaction in reactions.iter().flat_map(|r| r.outputs.iter()) {
                response.outputs.push(cpb::Output {
                    cause,
                    ..reaction.output(&source, page)
                });
            }
        }
        Ok(response)
    }

    async fn react_to_refusal(
        &self,
        request: &ProcessManagerReactToRefusalRequest,
    ) -> Result<ProcessManagerResponse, CodedError> {
        locked(&self.script).refusals.push(request.clone());
        Ok(ProcessManagerResponse {
            rules_version: self.rules_version.clone(),
            ..ProcessManagerResponse::default()
        })
    }
}
