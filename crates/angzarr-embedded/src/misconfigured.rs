//! Why a component could not be registered, and the one validator that
//! decides it (decision 14.65, the owner's ruling): an aggregate, policy or projector registered in Rust and a
//! child's descriptor are held to the same rules, each refusal under a spec
//! key, verbatim, with that key's args (decision 14.60), but for a time limit of zero
//! ([`Misconfigured::ZeroLimit`]), a name with a NUL ([`Misconfigured::NameWithNul`]) and
//! an empty one ([`Misconfigured::Unnamed`]).

use std::fmt;

use angzarr_proto::v1::reason_args as args;
use angzarr_proto::v1::{
    component_descriptor, AngzarrReason, ComponentDescriptor, ComponentKind, DeleteStreamRequest,
};
use coded_diagnostic::{Arg, Diagnostic};
use prost::Name as _;

/// Why a component could not be registered: angzarr refuses the same
/// configuration when it is loaded or the component registers. Every
/// registration answers one of these; none panics.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Misconfigured {
    /// A component named `component` (an aggregate, or a reader: a policy,
    /// reactor, projector or ingester) is registered already:
    /// `ANGZARR_REASON_DUPLICATE_COMPONENT`, naming it as the one registered
    /// and the one refused.
    DuplicateComponent { component: String },
    /// A component is given an empty name
    /// ([`Registry::with_name`](super::Registry::with_name)).
    Unnamed,
    /// An upcaster is given for `aggregate`, which is not registered:
    /// `ANGZARR_REASON_UPCASTER_UNKNOWN_AGGREGATE`.
    UpcasterUnknownAggregate { aggregate: String },
    /// The upcaster names another aggregate:
    /// `ANGZARR_REASON_UPCASTER_OTHER_AGGREGATE`.
    UpcasterForAnotherAggregate { aggregate: String, upcaster: String },
    /// An empty program version: every event is stamped with it, so it must
    /// say something. `ANGZARR_REASON_MISSING_PROGRAM_VERSION`.
    MissingProgramVersion { component: String },
    /// A descriptor that says no kind (its `kind` oneof unset), the
    /// upcaster arm, which only an upcaster sidecar answers and never a
    /// component registered for dispatch (decision 14.155), or another
    /// kind than the registration's (a policy registered by an
    /// aggregate's): `ANGZARR_REASON_DESCRIPTOR_NO_KIND`, naming
    /// `component`; the kinds are the registration's and the descriptor's
    /// to read (decision 14.157).
    DescriptorNoKind { component: String },
    /// An aggregate naming no aggregate:
    /// `ANGZARR_REASON_DESCRIPTOR_NO_AGGREGATE`.
    DescriptorNoAggregate { component: String, kind: String },
    /// A component (`component`, as it is registered; `kind`, its kind)
    /// given the descriptor of another component of its kind: one naming
    /// another component (`described`, the name in it), another aggregate, other
    /// sources or other outputs than its code reads
    /// or sends to (decision 14.157):
    /// `ANGZARR_REASON_DESCRIPTOR_NOT_ITS_COMPONENT`.
    DescriptorNotItsComponent {
        component: String,
        kind: String,
        described: String,
    },
    /// A policy or a projector that names no aggregate it reads: there is no
    /// wildcard aggregate (decision 14.53). `ANGZARR_REASON_NO_INPUT_AGGREGATE`.
    NoInputAggregate { component: String, kind: String },
    /// A policy or a reactor, `component`, handles the events of `aggregate`,
    /// which is neither here nor reached over a connection handed in: it would
    /// never run. `ANGZARR_REASON_INPUT_AGGREGATE_ABSENT`.
    InputAggregateAbsent {
        component: String,
        aggregate: String,
    },
    /// A hand-written component registered by a name its generated
    /// descriptors do not hold ([`GeneratedDescriptors`](super::GeneratedDescriptors)):
    /// its proto declares no component of that name.
    /// `ANGZARR_REASON_COMPONENT_NOT_DECLARED`.
    UnknownComponent { component: String },
    /// The generated descriptor of `component` does not decode as a
    /// `ComponentDescriptor`: prost's error is `ext_err_txt`.
    /// `ANGZARR_REASON_DESCRIPTOR_UNDECODABLE`.
    DescriptorUndecodable {
        component: String,
        ext_err_txt: String,
    },
    /// An upcaster sidecar of `component` that describes itself as no
    /// component's or another's (`described_component`) upcaster (decision
    /// 14.155):
    /// `ANGZARR_REASON_UPCASTER_NOT_ITS_COMPONENT`.
    UpcasterNotItsComponent {
        component: String,
        described_component: String,
    },
    /// An upcaster of `component` with a rule taking one of its current
    /// types, `from_type`: `ANGZARR_REASON_UPCAST_FROM_CURRENT_TYPE`.
    UpcastFromCurrentType {
        component: String,
        from_type: String,
    },
    /// An upcaster of `component` with two rules taking `from_type`:
    /// `ANGZARR_REASON_UPCAST_RULE_DUPLICATE`.
    UpcastRuleDuplicate {
        component: String,
        from_type: String,
    },
    /// An upcaster of `component` whose chain from `from_type` does not
    /// end in its current types: a rule producing nothing (`to_type`
    /// empty), a produced type `to_type` neither current nor taken by a
    /// rule, or a cycle back to `to_type`:
    /// `ANGZARR_REASON_UPCAST_CHAIN_NOT_CURRENT`.
    UpcastChainNotCurrent {
        component: String,
        from_type: String,
        to_type: String,
    },
    /// An ingester, `component`, whose sends name `output_type`, a command
    /// an aggregate here takes (decision 14.173): an ingester records facts
    /// only. `ANGZARR_REASON_UNDECLARED_OUTPUT`, naming it and the command.
    IngesterSendsCommand {
        component: String,
        output_type: String,
    },
    /// A policy or a reactor, `component`, whose sends list a delete, in a build
    /// without the feature `delete`, which could not make one: refused before any event
    /// asks for it. `ANGZARR_REASON_HANDLER_DELETES_NOT_ENABLED`.
    HandlerDeletesNotEnabled { component: String },
    /// An application started with no spawner ([`Spawn`](super::Spawn)):
    /// its tasks run on the host's executor only, and angzarr starts none
    /// of its own. `ANGZARR_REASON_NO_EXECUTOR`.
    NoSpawner,
    /// A limit of zero, which would let nothing through, neither a call nor what a
    /// policy sends: `limit` is what set it, and of which component, as
    /// `component_within(payment)`. What turns a limit off is a method of its own
    /// ([`Settings::logic_without_limit`](super::Settings::logic_without_limit)).
    /// The spec has no key for it.
    ZeroLimit { limit: String },
    /// A number of streams at once ([`Settings::component_streams_at_once`](super::Settings::component_streams_at_once))
    /// for `component`, which handles no events here: an aggregate, an upcaster or an
    /// ingester, or no component at all. The spec has no key for it.
    HandlesNoEvents { component: String },
    /// A start time ([`Settings::component_handles_from`](super::Settings::component_handles_from))
    /// for `component`, which is no policy and no reactor here. The spec has no key for it.
    NoStartTime { component: String },
    /// `component` has a NUL character in its name, or in that of an aggregate it
    /// names: not every store can hold it. The spec has no key for it.
    NameWithNul { component: String },
}

impl fmt::Display for Misconfigured {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for Misconfigured {}

impl Diagnostic for Misconfigured {
    fn code(&self) -> &str {
        use Misconfigured as M;
        let key = match self {
            M::ZeroLimit { .. } => return coded_diagnostic::code!("zero-limit"),
            M::HandlesNoEvents { .. } => return coded_diagnostic::code!("handles-no-events"),
            M::NoStartTime { .. } => return coded_diagnostic::code!("no-start-time"),
            M::NameWithNul { .. } => return coded_diagnostic::code!("name-with-nul"),
            M::Unnamed => return coded_diagnostic::code!("unnamed"),
            M::DuplicateComponent { .. } => AngzarrReason::DuplicateComponent,
            M::UpcasterUnknownAggregate { .. } => AngzarrReason::UpcasterUnknownAggregate,
            M::UpcasterForAnotherAggregate { .. } => AngzarrReason::UpcasterOtherAggregate,
            M::MissingProgramVersion { .. } => AngzarrReason::MissingProgramVersion,
            M::DescriptorNoKind { .. } => AngzarrReason::DescriptorNoKind,
            M::DescriptorNoAggregate { .. } => AngzarrReason::DescriptorNoAggregate,
            M::DescriptorNotItsComponent { .. } => AngzarrReason::DescriptorNotItsComponent,
            M::NoInputAggregate { .. } => AngzarrReason::NoInputAggregate,
            M::InputAggregateAbsent { .. } => AngzarrReason::InputAggregateAbsent,
            M::UnknownComponent { .. } => AngzarrReason::ComponentNotDeclared,
            M::DescriptorUndecodable { .. } => AngzarrReason::DescriptorUndecodable,
            M::UpcasterNotItsComponent { .. } => AngzarrReason::UpcasterNotItsComponent,
            M::UpcastFromCurrentType { .. } => AngzarrReason::UpcastFromCurrentType,
            M::UpcastRuleDuplicate { .. } => AngzarrReason::UpcastRuleDuplicate,
            M::UpcastChainNotCurrent { .. } => AngzarrReason::UpcastChainNotCurrent,
            M::NoSpawner => AngzarrReason::NoExecutor,
            M::IngesterSendsCommand { .. } => AngzarrReason::UndeclaredOutput,
            M::HandlerDeletesNotEnabled { .. } => AngzarrReason::HandlerDeletesNotEnabled,
        };
        key.as_str_name()
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        use Misconfigured as M;
        let text = |name, value: &str| (name, Arg::from(value));
        match self {
            M::DuplicateComponent { component } => {
                vec![
                    text(args::REGISTERED, component),
                    text(args::REFUSED, component),
                ]
            }
            M::UpcasterUnknownAggregate { aggregate } => vec![text(args::COMPONENT, aggregate)],
            M::UpcasterForAnotherAggregate {
                aggregate,
                upcaster,
            } => {
                vec![
                    text(args::AGGREGATE, aggregate),
                    text(args::UPCASTER, upcaster),
                ]
            }
            M::Unnamed => Vec::new(),
            M::MissingProgramVersion { component }
            | M::DescriptorNoKind { component }
            | M::HandlerDeletesNotEnabled { component } => {
                vec![text(args::COMPONENT, component)]
            }
            M::DescriptorNoAggregate { component, kind }
            | M::NoInputAggregate { component, kind } => vec![
                text(args::COMPONENT, component),
                text(args::COMPONENT_KIND, kind),
            ],
            M::DescriptorNotItsComponent {
                component,
                kind,
                described,
            } => vec![
                text(args::COMPONENT, component),
                text(args::COMPONENT_KIND, kind),
                text(args::DESCRIBED_COMPONENT, described),
            ],
            M::InputAggregateAbsent {
                component,
                aggregate,
            } => {
                vec![
                    text(args::COMPONENT, component),
                    text(args::AGGREGATE, aggregate),
                ]
            }
            M::UnknownComponent { component } => {
                vec![text(args::COMPONENT, component)]
            }
            M::DescriptorUndecodable {
                component,
                ext_err_txt,
            } => vec![
                text(args::COMPONENT, component),
                text(args::EXT_ERR_TXT, ext_err_txt),
            ],
            M::UpcasterNotItsComponent {
                component,
                described_component,
            } => vec![
                text(args::COMPONENT, component),
                text(args::DESCRIBED_COMPONENT, described_component),
            ],
            M::UpcastFromCurrentType {
                component,
                from_type,
            }
            | M::UpcastRuleDuplicate {
                component,
                from_type,
            } => vec![
                text(args::COMPONENT, component),
                text(args::FROM_TYPE, from_type),
            ],
            M::UpcastChainNotCurrent {
                component,
                from_type,
                to_type,
            } => vec![
                text(args::COMPONENT, component),
                text(args::FROM_TYPE, from_type),
                text(args::TO_TYPE, to_type),
            ],
            M::NoSpawner => Vec::new(),
            M::NameWithNul { component }
            | M::HandlesNoEvents { component }
            | M::NoStartTime { component } => {
                vec![text("component", component)]
            }
            M::ZeroLimit { limit } => vec![text("limit", limit)],
            M::IngesterSendsCommand {
                component,
                output_type,
            } => vec![
                text(args::COMPONENT, component),
                text(args::OUTPUT_TYPE, output_type),
            ],
        }
    }
}

/// The kind a descriptor's `kind` oneof says, as the bare tag
/// (`ComponentKind`); `UNSPECIFIED` for none.
pub fn kind_of(descriptor: &ComponentDescriptor) -> ComponentKind {
    use component_descriptor::Kind;
    match &descriptor.kind {
        Some(Kind::Aggregate(_)) => ComponentKind::Aggregate,
        Some(Kind::Policy(_)) => ComponentKind::Policy,
        Some(Kind::Projector(_)) => ComponentKind::Projector,
        Some(Kind::Upcaster(_)) => ComponentKind::Upcaster,
        Some(Kind::Reactor(_)) => ComponentKind::Reactor,
        Some(Kind::Ingester(_)) => ComponentKind::Ingester,
        None => ComponentKind::Unspecified,
    }
}

/// Whether no name that `descriptor` gives a store, its own or an aggregate's, has a
/// NUL.
fn names_are_storable(descriptor: &ComponentDescriptor) -> bool {
    use component_descriptor::Kind;
    let aggregates: &[String] = match &descriptor.kind {
        Some(Kind::Aggregate(own)) => std::slice::from_ref(&own.aggregate),
        Some(Kind::Policy(policy)) => &policy.input_aggregates,
        Some(Kind::Projector(projector)) => &projector.input_aggregates,
        Some(Kind::Reactor(reactor)) => &reactor.input_aggregates,
        Some(Kind::Upcaster(_) | Kind::Ingester(_)) | None => &[],
    };
    let mut names = aggregates.iter().chain([&descriptor.name]);
    !names.any(|name| name.contains('\0'))
}

/// `descriptor`, held to the coordinator's rules
/// (docs/design/component-descriptors.md §4), in order: names that every store can
/// hold; a program version; a kind
/// of component dispatched to, so neither none nor the upcaster arm, a
/// sidecar's (decision 14.155); an aggregate's aggregate; a policy's, a
/// projector's and a reactor's input aggregates (decision 14.173). A state is
/// never required: one declaring none is never snapshotted (decision 14.170). A policy
/// or a reactor that declares deletes is refused in a build that cannot delete
/// ([`Misconfigured::HandlerDeletesNotEnabled`]).
/// The one check every component meets: a Rust registration's descriptor as a
/// child's (decision 14.65).
pub fn validate_descriptor(descriptor: &ComponentDescriptor) -> Result<(), Misconfigured> {
    says_what_it_is(descriptor)?;
    deletes_enabled(descriptor, cfg!(feature = "delete"))
}

/// [`validate_descriptor`], but for what the build can do for the component.
pub(crate) fn says_what_it_is(descriptor: &ComponentDescriptor) -> Result<(), Misconfigured> {
    use component_descriptor::Kind;
    let component = || descriptor.name.clone();
    let kind_name = || kind_of(descriptor).as_str_name().to_string();
    if !names_are_storable(descriptor) {
        return Err(Misconfigured::NameWithNul {
            component: component(),
        });
    }
    if descriptor.program_version.is_empty() {
        return Err(Misconfigured::MissingProgramVersion {
            component: component(),
        });
    }
    let aggregate = match &descriptor.kind {
        None | Some(Kind::Upcaster(_)) => {
            return Err(Misconfigured::DescriptorNoKind {
                component: component(),
            })
        }
        Some(Kind::Aggregate(a)) => &a.aggregate,
        Some(Kind::Policy(policy)) => {
            if policy.input_aggregates.is_empty() {
                return Err(Misconfigured::NoInputAggregate {
                    component: component(),
                    kind: kind_name(),
                });
            }
            return Ok(());
        }
        Some(Kind::Projector(projector)) => {
            if projector.input_aggregates.is_empty() {
                return Err(Misconfigured::NoInputAggregate {
                    component: component(),
                    kind: kind_name(),
                });
            }
            return Ok(());
        }
        Some(Kind::Reactor(reactor)) => {
            if reactor.input_aggregates.is_empty() {
                return Err(Misconfigured::NoInputAggregate {
                    component: component(),
                    kind: kind_name(),
                });
            }
            return Ok(());
        }
        // An ingester has no sources (an outside feed wakes it) and no
        // aggregate; what its sends name is held to the catalog when it is
        // registered ([`Registry::described_ingester`](super::Registry::described_ingester)).
        Some(Kind::Ingester(_)) => return Ok(()),
    };
    if aggregate.is_empty() {
        return Err(Misconfigured::DescriptorNoAggregate {
            component: component(),
            kind: kind_name(),
        });
    }
    Ok(())
}

/// `descriptor` refused where its component declares deletes and the build is not
/// `enabled` to delete.
pub(crate) fn deletes_enabled(
    descriptor: &ComponentDescriptor,
    enabled: bool,
) -> Result<(), Misconfigured> {
    use component_descriptor::Kind;
    let sends = match &descriptor.kind {
        Some(Kind::Policy(policy)) => &policy.sends[..],
        Some(Kind::Reactor(reactor)) => &reactor.sends[..],
        _ => &[],
    };
    let deletes = DeleteStreamRequest::full_name();
    if enabled || !sends.contains(&deletes) {
        return Ok(());
    }
    Err(Misconfigured::HandlerDeletesNotEnabled {
        component: descriptor.name.clone(),
    })
}

#[cfg(test)]
#[path = "misconfigured.test.rs"]
mod tests;
