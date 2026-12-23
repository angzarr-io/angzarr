//! Each component's whole `ComponentDescriptor` (types.proto), generated
//! at build time from its protos (decision 14.42): its name in an
//! application (decision 14.87), the build's version as its rules version,
//! and, in the arm of its kind (decision 14.78), what that kind has: an
//! aggregate's name and state, a process manager's aggregate, state and
//! starting types, a policy's and a projector's derived input aggregates. Types are named by their
//! fully-qualified name, never a type URL (decision 14.101). The business
//! process answers `ComponentService.Describe` with it unchanged; the
//! coordinator validates it.
//!
//! It is built as angzarr-proto's `ComponentDescriptor` (the descriptor set
//! need not hold it: options.proto does not import types.proto) and kept
//! encoded, so each language's generated code holds the same bytes.

use angzarr_proto::v1::component_descriptor::Kind;
use angzarr_proto::v1::{
    AggregateDescriptor, CommandDescriptor, ComponentDescriptor, EventDescriptor, FactDescriptor,
    PolicyDescriptor, ProcessManagerDescriptor, ProjectorDescriptor, RootField, StateDescriptor,
};
use prost_reflect::prost::Message;
use quote::quote;

use crate::error::CodegenError;
use crate::model::{self, ALL_KINDS, Component, ComponentKind, Input};

/// One component's generated descriptor.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Descriptor {
    /// The component's anchor message, e.g. `orders.v1.OrderState`.
    pub component: String,
    /// `ComponentDescriptor.name`: the component's name in an application
    /// (its `component_name`, decision 14.87).
    pub name: String,
    /// The `ComponentDescriptor`, encoded.
    pub encoded: Vec<u8>,
}

/// The descriptor of every component declared in `files`, in declaration
/// order, `rules_version` the build's version.
pub fn descriptors(
    descriptor_set: &[u8],
    files: &[&str],
    rules_version: &str,
) -> Result<Vec<Descriptor>, CodegenError> {
    Ok(build(descriptor_set, files, rules_version)?
        .into_iter()
        .map(|(_, d)| d)
        .collect())
}

/// Each component's descriptor beside the component.
pub(crate) fn build(
    descriptor_set: &[u8],
    files: &[&str],
    rules_version: &str,
) -> Result<Vec<(Component, Descriptor)>, CodegenError> {
    let components = model::components(descriptor_set, files, ALL_KINDS)?;
    Ok(components
        .into_iter()
        .map(|component| {
            let descriptor = Descriptor {
                component: component.anchor.full_name().to_string(),
                name: component.component_name.clone(),
                encoded: encode(&component, rules_version),
            };
            (component, descriptor)
        })
        .collect())
}

/// `component`'s `ComponentDescriptor`, encoded: its name and the build's
/// version, and in the arm of its kind what that kind has.
fn encode(component: &Component, rules_version: &str) -> Vec<u8> {
    // Its declared state, the type it is snapshotted as; none for one
    // declaring none, which is never snapshotted (decision 14.170).
    let state = || {
        (component.state.as_ref()).map(|state| StateDescriptor {
            type_name: state.full_name().to_string(),
        })
    };
    let kind = match component.kind {
        ComponentKind::Aggregate => Kind::Aggregate(AggregateDescriptor {
            aggregate: component.aggregate.clone(),
            state: state(),
            commands: commands(component),
            events: events(component),
            facts: facts(component),
        }),
        ComponentKind::ProcessManager => Kind::ProcessManager(ProcessManagerDescriptor {
            aggregate: component.aggregate.clone(),
            state: state(),
            input_aggregates: component.sources.clone(),
            starting_types: component.starting_types.clone(),
            sends: component.sends.clone(),
            events: (component.events.iter())
                .map(|event| event.full_name().to_string())
                .collect(),
            per_call: component.per_call.into(),
        }),
        ComponentKind::Policy => Kind::Policy(PolicyDescriptor {
            input_aggregates: component.sources.clone(),
            sends: component.sends.clone(),
            per_call: component.per_call.into(),
        }),
        // A generated projector keeps no position of its own: a projector
        // that does (decision 14.172) is hand-written, answering its keeper.
        ComponentKind::Projector => Kind::Projector(ProjectorDescriptor {
            input_aggregates: component.sources.clone(),
            accepts_resequenced: component.accepts_resequenced,
            keeps_position: false,
            per_call: component.per_call.into(),
        }),
    };
    ComponentDescriptor {
        name: component.component_name.clone(),
        rules_version: rules_version.to_string(),
        kind: Some(kind),
    }
    .encode_to_vec()
}

/// An aggregate's commands, each with its emits, its conflict mode, the
/// names of its refusals and its root field (decisions 14.122, 14.124,
/// 14.146, 14.150): what the coordinator judges a stale command and checks
/// an answer by. Its facts are not commands.
fn commands(component: &Component) -> Vec<CommandDescriptor> {
    component
        .inputs
        .iter()
        .filter(|input| !input.fact)
        .map(|input| CommandDescriptor {
            type_name: input.message.full_name().to_string(),
            conflict: input.conflict.into(),
            refuses: input
                .refuses
                .iter()
                .map(|r| r.full_name().to_string())
                .collect(),
            emits: emits(input),
            root: root(input),
        })
        .collect()
}

/// An aggregate's facts, each with its emits and its root field (decisions
/// 14.146, 14.150): what the coordinator checks a fact's answer by.
fn facts(component: &Component) -> Vec<FactDescriptor> {
    component
        .inputs
        .iter()
        .filter(|input| input.fact)
        .map(|input| FactDescriptor {
            type_name: input.message.full_name().to_string(),
            emits: emits(input),
            root: root(input),
        })
        .collect()
}

/// The full names of the events `input` may record; empty means none.
fn emits(input: &Input) -> Vec<String> {
    (input.emits.iter())
        .map(|event| event.full_name().to_string())
        .collect()
}

/// `input`'s root field, by its number and kind.
fn root(input: &Input) -> Option<RootField> {
    input.root.as_ref().map(|root| RootField {
        number: root.field.number(),
        kind: root.kind.into(),
    })
}

/// An aggregate's events, each once, those it folds and those its inputs
/// emit, each with the events it commutes with.
fn events(component: &Component) -> Vec<EventDescriptor> {
    component
        .events
        .iter()
        .map(|event| EventDescriptor {
            type_name: event.full_name().to_string(),
            commutes_with: component
                .commutes
                .get(event.full_name())
                .cloned()
                .unwrap_or_default(),
        })
        .collect()
}

/// The Rust build layer's descriptors (`angzarr-descriptors.rs`): every
/// component's in `files` but those a child process serves, which has its
/// own: `remote` names an aggregate by its stream aggregate, a policy or a
/// projector by its name in the application.
pub fn descriptors_rs(
    descriptor_set: &[u8],
    files: &[&str],
    remote: &[&str],
    rules_version: &str,
) -> Result<String, CodegenError> {
    let entries = build(descriptor_set, files, rules_version)?
        .into_iter()
        .filter(|(c, _)| {
            !remote.contains(&c.aggregate.as_str()) && !remote.contains(&c.component_name.as_str())
        })
        .map(|(_, d)| {
            let name = d.name;
            let bytes = proc_macro2::Literal::byte_string(&d.encoded);
            quote!((#name, #bytes))
        });
    let doc = [
        " Each component's `ComponentDescriptor`, encoded, by name: generated from".to_string(),
        format!(" its protos with this build's version, {rules_version:?}, as its"),
        " rules_version (decision 14.42). It is answered to `Describe` unchanged.".to_string(),
    ];
    let source = crate::scaffold::file(quote! {
        #(#[doc = #doc])*
        pub const DESCRIPTORS: &[(&str, &[u8])] = &[#(#entries),*];
    });
    Ok(crate::headed(
        ".rs",
        format!(
            "// @generated by angzarr-codegen from {}. Do not edit.\n\n{source}",
            files.join(", ")
        ),
    ))
}
