//! The declarations' lint warnings (the codegen tier's, decision 14.66):
//! declarations that compile, and that the generator emits from, but that
//! are unlikely to work. A warning leaves `angzarr lint app`'s exit status
//! as it is. Each carries this crate's code; the codegen tier's labels for
//! the first four (`ANZ100` to `ANZ103`) are named on their variants.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use coded_diagnostic::{Arg, Diagnostic, code};

use crate::error::{CodegenError, text, texts};
use crate::model::{self, Component, ComponentKind};

/// One declaration lint warning, naming the declaration to look at.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Warning {
    /// ANZ100: a command's `emits` lists an event no `(event)` entry for
    /// its component names: nothing folds it (C-0514).
    UnappliedEmit { command: String, event: String },
    /// ANZ101: a policy's output aggregate no aggregate or process manager of
    /// the protos owns (C-0515).
    UnownedTarget { policy: String, aggregate: String },
    /// ANZ102: a policy's input aggregate no aggregate or process manager of
    /// the protos produces (C-0516).
    UnproducedSource { policy: String, aggregate: String },
    /// ANZ103: a component no `(command)` or `(event)` entry names: it
    /// handles nothing (C-0517).
    Idle { component: String },
    /// A process manager listing no `starting_types`: it could never start
    /// an instance (C-0611).
    NoStartingInput { component: String },
    /// An `(event)` entry naming a consumer outside this generation: a
    /// reference to a component generated elsewhere, skipped (C-0858).
    ConsumerSkipped { consumer: String, event: String },
    /// A command with an empty `refuses`: it is never refused, so it may
    /// be a fact (C-1046; a warning, since an explicit-sequence "set"
    /// command is legitimate).
    NeverRefused { command: String },
    /// A cycle in the graph of sends and subscriptions, named event,
    /// handler, sent input, event, back to the first (C-1045; a warning,
    /// since a game loop is a legitimate cycle).
    Cycle { cycle: String },
    /// A policy whose input or output aggregate (`aggregate`) no aggregate
    /// or process manager of this generation owns: it is left out of the
    /// generated layer, a reference to protos generated elsewhere
    /// (component-options.md §8, decision 14.50), and the build warns of it
    /// ([`skipped`]).
    PolicySkipped { policy: String, aggregate: String },
    /// A process manager one of whose source aggregates (`aggregate`) no
    /// aggregate or process manager of this generation owns: its adapter
    /// names each source by its type, so it is left out of the generated
    /// layer as such a policy is, and the build warns of it ([`skipped`]).
    ProcessManagerSkipped {
        process_manager: String,
        aggregate: String,
    },
}

impl fmt::Display for Warning {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for Warning {
    fn code(&self) -> &'static str {
        match self {
            Warning::UnappliedEmit { .. } => code!("unapplied-emit"),
            Warning::UnownedTarget { .. } => code!("unowned-target"),
            Warning::UnproducedSource { .. } => code!("unproduced-source"),
            Warning::Idle { .. } => code!("idle-component"),
            Warning::NoStartingInput { .. } => code!("no-starting-input"),
            Warning::ConsumerSkipped { .. } => code!("consumer-skipped"),
            Warning::NeverRefused { .. } => code!("never-refused"),
            Warning::Cycle { .. } => code!("cycle"),
            Warning::PolicySkipped { .. } => code!("policy-skipped"),
            Warning::ProcessManagerSkipped { .. } => code!("process-manager-skipped"),
        }
    }

    fn args(&self) -> Vec<(&'static str, Arg)> {
        match self {
            Warning::UnappliedEmit { command, event } => texts![command, event],
            Warning::UnownedTarget { policy, aggregate }
            | Warning::UnproducedSource { policy, aggregate }
            | Warning::PolicySkipped { policy, aggregate } => texts![policy, aggregate],
            Warning::Idle { component } | Warning::NoStartingInput { component } => {
                texts![component]
            }
            Warning::ConsumerSkipped { consumer, event } => texts![consumer, event],
            Warning::NeverRefused { command } => texts![command],
            Warning::Cycle { cycle } => texts![cycle],
            Warning::ProcessManagerSkipped {
                process_manager,
                aggregate,
            } => texts![process_manager, aggregate],
        }
    }
}

/// The lint warnings of the components declared in `files` of
/// `descriptor_set`, in declaration order; refused as generation refuses a
/// declaration the contract forbids.
pub fn warnings(descriptor_set: &[u8], files: &[&str]) -> Result<Vec<Warning>, CodegenError> {
    let (components, mut warnings) = model::declarations(descriptor_set, files)?;
    warnings.extend(of_all(&components));
    Ok(warnings)
}

/// The policies and process managers of `files` left out of their
/// generation, each with each aggregate it is missing
/// ([`Warning::PolicySkipped`], [`Warning::ProcessManagerSkipped`]): the
/// build's warnings (component-options.md §8), in declaration order. A
/// policy is missing an end no component of `files` owns; a process
/// manager only a source no component of the descriptor set owns, since a
/// source outside `files` is a reference it is generated over.
pub fn skipped(descriptor_set: &[u8], files: &[&str]) -> Result<Vec<Warning>, CodegenError> {
    let (components, _) = model::declarations(descriptor_set, files)?;
    let pool = model::pool_components(descriptor_set)?;
    Ok(components
        .iter()
        .filter(|c| !model::generated(c, &components, &pool))
        .flat_map(|c| {
            let ends = crate::scaffold::ends(c, &components, &pool);
            let unowned = |aggregate: &&String| model::owner(ends, aggregate).is_none();
            let name = c.anchor.full_name().to_string();
            let missing: Vec<&String> = match c.kind {
                ComponentKind::Policy => [&c.input_aggregate, &c.output_aggregate]
                    .into_iter()
                    .filter(unowned)
                    .collect(),
                _ => c.sources.iter().filter(unowned).collect(),
            };
            missing.into_iter().map(move |aggregate| match c.kind {
                ComponentKind::Policy => Warning::PolicySkipped {
                    policy: name.clone(),
                    aggregate: aggregate.clone(),
                },
                _ => Warning::ProcessManagerSkipped {
                    process_manager: name.clone(),
                    aggregate: aggregate.clone(),
                },
            })
        })
        .collect())
}

/// The warnings of each of `components`, in their order ([`of`]), then
/// each cycle among them ([`cycles`]).
pub(crate) fn of_all(components: &[Component]) -> Vec<Warning> {
    let mut found: Vec<Warning> = components.iter().flat_map(|c| of(c, components)).collect();
    found.extend(cycles(components));
    found
}

/// `component`'s warnings among `components`: a policy whose aggregates none
/// of them owns, a component naming nothing it handles, a process manager
/// nothing starts.
fn of(component: &Component, components: &[Component]) -> Vec<Warning> {
    let name = || component.anchor.full_name().to_string();
    let mut found = Vec::new();
    if component.kind == ComponentKind::Policy {
        if model::owner(components, &component.output_aggregate).is_none() {
            found.push(Warning::UnownedTarget {
                policy: name(),
                aggregate: component.output_aggregate.clone(),
            });
        }
        for source in &component.sources {
            if model::owner(components, source).is_none() {
                found.push(Warning::UnproducedSource {
                    policy: name(),
                    aggregate: source.clone(),
                });
            }
        }
    }
    if component.kind == ComponentKind::Aggregate {
        for input in component
            .inputs
            .iter()
            .filter(|i| !i.fact && i.refuses.is_empty())
        {
            found.push(Warning::NeverRefused {
                command: input.message.full_name().to_string(),
            });
        }
    }
    if component.inputs.is_empty() && component.events.is_empty() && component.handles.is_empty() {
        found.push(Warning::Idle { component: name() });
    }
    if component.kind == ComponentKind::ProcessManager && component.starting_types.is_empty() {
        found.push(Warning::NoStartingInput { component: name() });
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

/// The graph of sends and subscriptions among `components`: each event to
/// the policies and process managers reacting to it, each of those to the
/// inputs it sends (and a process manager to its own events, which it
/// records), each input to the events its handling returns.
fn graph(components: &[Component]) -> BTreeMap<Node, BTreeSet<Node>> {
    let mut edges: BTreeMap<Node, BTreeSet<Node>> = BTreeMap::new();
    for c in components {
        let (reacts, records): (&[_], &[_]) = match c.kind {
            ComponentKind::Policy => (&c.events, &[]),
            ComponentKind::ProcessManager => (&c.handles, &c.events),
            _ => (&[], &[]),
        };
        if matches!(
            c.kind,
            ComponentKind::Policy | ComponentKind::ProcessManager
        ) {
            let handler = Node::Handler(c.component_name.clone());
            for event in reacts {
                edges
                    .entry(Node::Event(event.full_name().to_string()))
                    .or_default()
                    .insert(handler.clone());
            }
            let outputs = (c.sends.iter().cloned().map(Node::Input)).chain(
                records
                    .iter()
                    .map(|e| Node::Event(e.full_name().to_string())),
            );
            edges.entry(handler).or_default().extend(outputs);
        }
        if c.kind.is_stateful() {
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
        walk(&edges, start, &mut path, &mut found);
    }
    found
}

/// The cycles back to `path[0]` through nodes greater than it, depth
/// first from the last node of `path`.
fn walk(
    edges: &BTreeMap<Node, BTreeSet<Node>>,
    start: &Node,
    path: &mut Vec<Node>,
    found: &mut Vec<Warning>,
) {
    let last = path.last().expect("a path").clone();
    for next in edges.get(&last).into_iter().flatten() {
        if next == start {
            let names: Vec<&str> = path.iter().chain([start]).map(Node::name).collect();
            found.push(Warning::Cycle {
                cycle: names.join(" -> "),
            });
        } else if next > start && !path.contains(next) {
            path.push(next.clone());
            walk(edges, start, path, found);
            path.pop();
        }
    }
}

/// One value of every [`Warning`].
pub(crate) fn samples() -> Vec<Warning> {
    vec![
        Warning::UnappliedEmit {
            command: text("command"),
            event: text("event"),
        },
        Warning::UnownedTarget {
            policy: text("policy"),
            aggregate: text("aggregate"),
        },
        Warning::UnproducedSource {
            policy: text("policy"),
            aggregate: text("aggregate"),
        },
        Warning::Idle {
            component: text("component"),
        },
        Warning::NoStartingInput {
            component: text("component"),
        },
        Warning::ConsumerSkipped {
            consumer: text("consumer"),
            event: text("event"),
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
        Warning::ProcessManagerSkipped {
            process_manager: text("process_manager"),
            aggregate: text("aggregate"),
        },
    ]
}
