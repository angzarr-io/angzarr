//! The declarations' lint warnings (the codegen tier's, decision 14.66):
//! declarations that compile, and that the generator emits from, but that
//! are unlikely to work. A warning leaves `angzarr lint app`'s exit status
//! as it is. Each carries this crate's code; the codegen tier's labels for
//! the first four (`ANZ100` to `ANZ103`) are named on their variants.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use coded_diagnostic::{Arg, Diagnostic, code};
use prost_reflect::MessageDescriptor;

use crate::error::{CodegenError, text, texts};
use crate::model::{self, Component, ComponentKind};

/// One declaration lint warning, naming the declaration to look at.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Warning {
    /// ANZ102: a handler follows an event whose aggregate is generated
    /// elsewhere (C-0516; component-options.md section 4).
    EventElsewhere { handler: String, event: String },
    /// An entry of angzarr.yaml whose name no proto of the application declares
    /// ([`crate::lint_app`]; a warning, since a package may bring it, or a hand-written
    /// component have it).
    Undeclared { component: String },
    /// A component of the application sets alarms, and angzarr.yaml does not list the
    /// scheduler, by which alone they go off (a warning, since a program in Rust may have
    /// its package without that). `entry` is what lists it.
    NoScheduler {
        component: String,
        entry: &'static str,
    },
    /// ANZ103: an aggregate that takes nothing (C-0517).
    Idle { component: String },
    /// A command with no Refuses: it is never refused, so it may
    /// be a fact (C-1046; a warning, since an explicit-sequence "set"
    /// command is legitimate).
    NeverRefused { command: String },
    /// A cycle in the graph of sends and subscriptions, named event,
    /// handler, sent input, event, back to the first (C-1045; a warning,
    /// since a cycle may be meant).
    Cycle { cycle: String },
    /// A policy or a reactor that sends to an aggregate, or follows one (`aggregate`), that
    /// no component of this generation owns, and that is not the scheduler: it is left out of the generated
    /// layer, a reference to protos generated elsewhere (decision 14.50), and
    /// the build warns of it ([`skipped`]).
    PolicySkipped { policy: String, aggregate: String },
}

impl fmt::Display for Warning {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for Warning {
    fn code(&self) -> &'static str {
        match self {
            Warning::EventElsewhere { .. } => code!("event-elsewhere"),
            Warning::Undeclared { .. } => code!("undeclared-component"),
            Warning::NoScheduler { .. } => code!("no-scheduler"),
            Warning::Idle { .. } => code!("idle-component"),
            Warning::NeverRefused { .. } => code!("never-refused"),
            Warning::Cycle { .. } => code!("cycle"),
            Warning::PolicySkipped { .. } => code!("policy-skipped"),
        }
    }

    fn args(&self) -> Vec<(&'static str, Arg)> {
        match self {
            Warning::EventElsewhere { handler, event } => texts![handler, event],
            Warning::PolicySkipped { policy, aggregate } => texts![policy, aggregate],
            Warning::Undeclared { component } | Warning::Idle { component } => texts![component],
            Warning::NoScheduler { component, entry } => vec![
                ("component", component.as_str().into()),
                ("entry", (*entry).into()),
            ],
            Warning::NeverRefused { command } => texts![command],
            Warning::Cycle { cycle } => texts![cycle],
        }
    }
}

/// The lint warnings of the components declared in `files` of
/// `descriptor_set`, in declaration order; refused as generation refuses a
/// declaration the contract forbids.
pub fn warnings(descriptor_set: &[u8], files: &[&str]) -> Result<Vec<Warning>, CodegenError> {
    let components = model::components(descriptor_set, files)?;
    let pool = model::pool_components(descriptor_set, files)?;
    let mut found = Vec::new();
    for component in &components {
        let events = elsewhere(component, &components, &pool);
        found.extend(events.map(|event| event_elsewhere(component, event.full_name())));
        found.extend(of(component));
    }
    found.extend(cycles(&components));
    Ok(found)
}

/// What a build of `files` warns of: each policy or reactor left out of the
/// generation, with each aggregate it is missing ([`Warning::PolicySkipped`]), and
/// each handler of events whose aggregate is generated elsewhere, in one warning of
/// them all ([`Warning::EventElsewhere`]); in declaration order. A projector is
/// generated wherever its aggregates are, so of its events only those are named
/// that no aggregate of the set emits.
pub fn skipped(descriptor_set: &[u8], files: &[&str]) -> Result<Vec<Warning>, CodegenError> {
    let components = model::components(descriptor_set, files)?;
    let pool = model::pool_components(descriptor_set, files)?;
    let mut found = Vec::new();
    for component in &components {
        let generated = match component.kind {
            ComponentKind::Projector => &pool,
            _ => &components,
        };
        let events: Vec<&str> = elsewhere(component, generated, &pool)
            .map(|event| event.full_name())
            .collect();
        if !events.is_empty() {
            found.push(event_elsewhere(component, &events.join(", ")));
        }
        found.extend(missing(component, &components, &pool));
    }
    Ok(found)
}

/// The events `component`'s handler follows that no aggregate of `components`
/// emits: `pool`, the whole set's, may hold the one that does.
fn elsewhere<'a>(
    component: &'a Component,
    components: &'a [Component],
    pool: &'a [Component],
) -> impl Iterator<Item = &'a MessageDescriptor> {
    let emitted = move |event: &MessageDescriptor| {
        (pool.iter())
            .find(|c| emits(c, event))
            .is_some_and(|owner| model::owner(components, &owner.aggregate).is_some())
    };
    (component.events.iter())
        .filter(|_| component.kind != ComponentKind::Aggregate)
        .filter(move |event| !emitted(event))
}

fn event_elsewhere(handler: &Component, event: &str) -> Warning {
    Warning::EventElsewhere {
        handler: handler.marker.full_name().to_string(),
        event: event.to_string(),
    }
}

/// Whether `component` is the aggregate `event` belongs to, by its name: the
/// two may be read from two readings of the set.
fn emits(component: &Component, event: &MessageDescriptor) -> bool {
    component.kind == ComponentKind::Aggregate
        && (component.events.iter()).any(|e| e.full_name() == event.full_name())
}

/// Each aggregate a policy or a reactor of `components` left out of the generation is
/// missing: one it follows or sends to that none of them owns.
fn missing(policy: &Component, components: &[Component], pool: &[Component]) -> Vec<Warning> {
    if policy.is_connected(components) {
        return Vec::new();
    }
    let targets = crate::common::sent(policy, pool)
        .filter(|(_, input)| !policy.sets_alarm(input))
        .map(|(target, _)| &target.aggregate);
    let mut missing: Vec<&String> = Vec::new();
    for aggregate in policy.sources.iter().chain(targets) {
        if model::owner(components, aggregate).is_none() && !missing.contains(&aggregate) {
            missing.push(aggregate);
        }
    }
    (missing.into_iter())
        .map(|aggregate| Warning::PolicySkipped {
            policy: policy.marker.full_name().to_string(),
            aggregate: aggregate.clone(),
        })
        .collect()
}

/// An aggregate's own warnings: a command that is never refused, or nothing
/// taken at all.
fn of(component: &Component) -> Vec<Warning> {
    if component.kind != ComponentKind::Aggregate {
        return Vec::new();
    }
    let mut found: Vec<Warning> = (component.inputs.iter())
        .filter(|input| !input.fact && input.refuses.is_empty())
        .map(|input| Warning::NeverRefused {
            command: input.message.full_name().to_string(),
        })
        .collect();
    if component.inputs.is_empty() {
        found.push(Warning::Idle {
            component: component.marker.full_name().to_string(),
        });
    }
    found
}

/// A node of the component graph: an event, a handler (by its
/// `component_name`) or an input. Events order first, so the least node of
/// a cycle, where it is named from, is an event.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Debug)]
enum Node {
    Event(String),
    Handler(String),
    Input(String),
}

impl Node {
    fn name(&self) -> &str {
        match self {
            Node::Event(n) | Node::Handler(n) | Node::Input(n) => n,
        }
    }
}

/// The graph of sends and subscriptions among `components`: each event to the
/// policies and reactors following it, each of those to the inputs it sends, each input to
/// the events its handling returns.
fn graph(components: &[Component]) -> BTreeMap<Node, BTreeSet<Node>> {
    let mut edges: BTreeMap<Node, BTreeSet<Node>> = BTreeMap::new();
    for c in components {
        if [ComponentKind::Policy, ComponentKind::Reactor].contains(&c.kind) {
            let handler = Node::Handler(c.component_name.clone());
            for event in &c.events {
                edges
                    .entry(Node::Event(event.full_name().to_string()))
                    .or_default()
                    .insert(handler.clone());
            }
            let outputs = c.sends.iter().cloned().map(Node::Input);
            edges.entry(handler).or_default().extend(outputs);
        }
        if c.kind == ComponentKind::Aggregate {
            for input in &c.inputs {
                let decided = input
                    .emits
                    .iter()
                    .map(|e| Node::Event(e.full_name().to_string()));
                edges
                    .entry(Node::Input(input.message.full_name().to_string()))
                    .or_default()
                    .extend(decided);
            }
        }
    }
    edges
}

/// Each elementary cycle of the component graph of `components`, once,
/// named from its least node (component-options.md section 10): found at
/// generation, there being no run-time cycle detection.
fn cycles(components: &[Component]) -> Vec<Warning> {
    let edges = graph(components);
    let mut found = Vec::new();
    for start in edges.keys() {
        let mut path = vec![start.clone()];
        walk(&edges, (start, start), &mut path, &mut found);
    }
    found
}

/// The cycles back to `start`, the first node of `path`, through nodes greater than it,
/// depth first from `last`, its last.
fn walk(
    edges: &BTreeMap<Node, BTreeSet<Node>>,
    (start, last): (&Node, &Node),
    path: &mut Vec<Node>,
    found: &mut Vec<Warning>,
) {
    for next in edges.get(last).into_iter().flatten() {
        if next == start {
            let names: Vec<&str> = path.iter().chain([start]).map(Node::name).collect();
            found.push(Warning::Cycle {
                cycle: names.join(" -> "),
            });
        } else if next > start && !path.contains(next) {
            path.push(next.clone());
            walk(edges, (start, next), path, found);
            path.pop();
        }
    }
}

/// One value of every [`Warning`].
pub(crate) fn samples() -> Vec<Warning> {
    vec![
        Warning::EventElsewhere {
            handler: text("handler"),
            event: text("event"),
        },
        Warning::Undeclared {
            component: text("component"),
        },
        Warning::NoScheduler {
            component: text("component"),
            entry: "entry",
        },
        Warning::Idle {
            component: text("component"),
        },
        Warning::NeverRefused {
            command: text("command"),
        },
        Warning::Cycle {
            cycle: text("cycle"),
        },
        Warning::PolicySkipped {
            policy: text("policy"),
            aggregate: text("aggregate"),
        },
    ]
}
