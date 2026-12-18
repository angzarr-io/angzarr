//! Why a component could not be registered, and the one validator that
//! decides it (decision 14.65, the owner's ruling on decision 21 of the
//! 2026-10-31 run): an aggregate, policy or projector registered in Rust and a
//! child's descriptor are held to the same rules, each refusal under a spec
//! key, verbatim, with that key's args (decision 14.60).

use std::fmt;

use angzarr_proto::v1::reason_args as args;
use angzarr_proto::v1::{component_descriptor, AngzarrReason, ComponentDescriptor, ComponentKind};
use coded_diagnostic::{Arg, Diagnostic};

/// Why a component could not be registered: angzarr refuses the same
/// configuration when it is loaded or the component registers. Every
/// registration answers one of these; none panics.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Misconfigured {
    /// `aggregate` is registered already: `ANGZARR_REASON_DUPLICATE_COMPONENT`,
    /// naming it as the one registered and the one refused.
    AlreadyRegistered { aggregate: String },
    /// A policy or a projector named `component` is registered already:
    /// `ANGZARR_REASON_DUPLICATE_COMPONENT`, as an aggregate's is.
    ComponentRegistered { component: String },
    /// An upcaster is given for `aggregate`, which is not registered:
    /// `ANGZARR_REASON_UPCASTER_UNKNOWN_AGGREGATE`.
    UpcasterUnknownAggregate { aggregate: String },
    /// The upcaster names another aggregate:
    /// `ANGZARR_REASON_UPCASTER_OTHER_AGGREGATE`.
    UpcasterForAnotherAggregate { aggregate: String, upcaster: String },
    /// An empty rules version: every event is stamped with it, so it must
    /// say something. `ANGZARR_REASON_MISSING_RULES_VERSION`.
    MissingRulesVersion { component: String },
    /// A descriptor that says no kind (its `kind` oneof unset), or the
    /// upcaster arm, which only an upcaster sidecar answers and never a
    /// component registered for dispatch (decision 14.155):
    /// `ANGZARR_REASON_DESCRIPTOR_NO_KIND`.
    DescriptorNoKind { component: String },
    /// An aggregate or process manager naming no aggregate:
    /// `ANGZARR_REASON_DESCRIPTOR_NO_AGGREGATE`.
    DescriptorNoAggregate { component: String, kind: String },
    /// A component (`component`, as it is registered; `kind`, its kind)
    /// given the descriptor of another component of its kind: one naming
    /// another aggregate, output aggregate or sources than its code reads
    /// or sends to (decision 14.157):
    /// `ANGZARR_REASON_DESCRIPTOR_NOT_ITS_COMPONENT`.
    DescriptorNotItsComponent { component: String, kind: String },
    /// A policy or a projector that names no aggregate it reads: there is no
    /// wildcard aggregate (decision 14.53). `ANGZARR_REASON_NO_INPUT_AGGREGATE`.
    NoInputAggregate { component: String, kind: String },
    /// A policy with no output aggregate:
    /// `ANGZARR_REASON_POLICY_NO_OUTPUT_AGGREGATE`.
    PolicyNoOutputAggregate { component: String },
    /// A policy or projector here, `component`, handles the events of
    /// `aggregate`, a remote aggregate ([`Registry::remote`](super::Registry::remote)):
    /// a remote aggregate's events are its coordinator's, never written or
    /// read here, so a local component of them would never run. Remote
    /// stays remote. `ANGZARR_REASON_REMOTE_SOURCE`.
    RemoteSource {
        aggregate: String,
        component: String,
    },
    /// A policy subscribed on a bus with its positions kept in memory
    /// (`Subscription::ephemeral`): a policy's position must move with its
    /// outputs in the store's one write, which a position in memory cannot
    /// (bus-interface.md section 17). `ANGZARR_REASON_POSITIONS_NOT_ATOMIC`.
    EphemeralPolicy { component: String },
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
    /// A hand-written component registered by a descriptor of another kind
    /// (`kind`) than its own (`expected`): a policy by an aggregate's, say.
    /// `ANGZARR_REASON_DESCRIPTOR_NO_KIND`, naming `component`: the kinds
    /// are the registration's and the descriptor's to read (decision
    /// 14.157).
    DescriptorOfAnotherKind {
        component: String,
        kind: String,
        expected: String,
    },
    /// An upcaster sidecar of `component` (of `aggregate`) that describes
    /// itself as another component's (`described_component`) or another
    /// aggregate's (`described_aggregate`) upcaster (decision 14.155):
    /// `ANGZARR_REASON_UPCASTER_NOT_ITS_COMPONENT`.
    UpcasterNotItsComponent {
        component: String,
        aggregate: String,
        described_component: String,
        described_aggregate: String,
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
    /// An application started with no spawner ([`Spawn`](super::Spawn)):
    /// its tasks run on the host's executor only, and angzarr starts none
    /// of its own. `ANGZARR_REASON_NO_EXECUTOR`.
    NoSpawner,
    /// A store the application resumes at start refused its open, `cause`
    /// the store's refusal, whatever its class: migrations pending, a
    /// backup it cannot create, damage, or a file it may not open
    /// (decision 14.164, `health.md` §5: refused at open, the start fails
    /// and the runtime never reports ready). The spec keys no reason for
    /// it, being no call's answer: `angzarr-embedded-store-refused`.
    StoreRefused { cause: angzarr_ports::StoreError },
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
            M::StoreRefused { .. } => return coded_diagnostic::code!("store-refused"),
            M::AlreadyRegistered { .. } | M::ComponentRegistered { .. } => {
                AngzarrReason::DuplicateComponent
            }
            M::UpcasterUnknownAggregate { .. } => AngzarrReason::UpcasterUnknownAggregate,
            M::UpcasterForAnotherAggregate { .. } => AngzarrReason::UpcasterOtherAggregate,
            M::MissingRulesVersion { .. } => AngzarrReason::MissingRulesVersion,
            M::DescriptorNoKind { .. } => AngzarrReason::DescriptorNoKind,
            M::DescriptorNoAggregate { .. } => AngzarrReason::DescriptorNoAggregate,
            M::DescriptorNotItsComponent { .. } => AngzarrReason::DescriptorNotItsComponent,
            M::NoInputAggregate { .. } => AngzarrReason::NoInputAggregate,
            M::PolicyNoOutputAggregate { .. } => AngzarrReason::PolicyNoOutputAggregate,
            M::RemoteSource { .. } => AngzarrReason::RemoteSource,
            M::EphemeralPolicy { .. } => AngzarrReason::PositionsNotAtomic,
            M::UnknownComponent { .. } => AngzarrReason::ComponentNotDeclared,
            M::DescriptorUndecodable { .. } => AngzarrReason::DescriptorUndecodable,
            M::DescriptorOfAnotherKind { .. } => AngzarrReason::DescriptorNoKind,
            M::UpcasterNotItsComponent { .. } => AngzarrReason::UpcasterNotItsComponent,
            M::UpcastFromCurrentType { .. } => AngzarrReason::UpcastFromCurrentType,
            M::UpcastRuleDuplicate { .. } => AngzarrReason::UpcastRuleDuplicate,
            M::UpcastChainNotCurrent { .. } => AngzarrReason::UpcastChainNotCurrent,
            M::NoSpawner => AngzarrReason::NoExecutor,
            M::IngesterSendsCommand { .. } => AngzarrReason::UndeclaredOutput,
        };
        key.as_str_name()
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        use Misconfigured as M;
        let text = |name, value: &str| (name, Arg::from(value));
        match self {
            M::AlreadyRegistered { aggregate: name }
            | M::ComponentRegistered { component: name } => {
                vec![text(args::REGISTERED, name), text(args::REFUSED, name)]
            }
            M::UpcasterUnknownAggregate { aggregate } => vec![text(args::AGGREGATE, aggregate)],
            M::UpcasterForAnotherAggregate {
                aggregate,
                upcaster,
            } => {
                vec![
                    text(args::AGGREGATE, aggregate),
                    text(args::UPCASTER, upcaster),
                ]
            }
            M::MissingRulesVersion { component }
            | M::DescriptorNoKind { component }
            | M::DescriptorOfAnotherKind { component, .. }
            | M::PolicyNoOutputAggregate { component } => vec![text(args::COMPONENT, component)],
            M::DescriptorNoAggregate { component, kind }
            | M::DescriptorNotItsComponent { component, kind }
            | M::NoInputAggregate { component, kind } => vec![
                text(args::COMPONENT, component),
                text(args::COMPONENT_KIND, kind),
            ],
            M::RemoteSource {
                aggregate,
                component,
            } => {
                vec![
                    text(args::COMPONENT, component),
                    text(args::AGGREGATE, aggregate),
                ]
            }
            M::EphemeralPolicy { component } | M::UnknownComponent { component } => {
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
                aggregate,
                described_component,
                described_aggregate,
            } => vec![
                text(args::COMPONENT, component),
                text(args::AGGREGATE, aggregate),
                text(args::DESCRIBED_COMPONENT, described_component),
                text(args::DESCRIBED_AGGREGATE, described_aggregate),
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
            M::IngesterSendsCommand {
                component,
                output_type,
            } => vec![
                text(args::COMPONENT, component),
                text(args::OUTPUT_TYPE, output_type),
            ],
            M::StoreRefused { cause } => vec![("cause", Arg::nested(cause))],
        }
    }
}

/// The kind a descriptor's `kind` oneof says, as the bare tag
/// (`ComponentKind`); `UNSPECIFIED` for none.
pub fn kind_of(descriptor: &ComponentDescriptor) -> ComponentKind {
    use component_descriptor::Kind;
    match &descriptor.kind {
        Some(Kind::Aggregate(_)) => ComponentKind::Aggregate,
        Some(Kind::ProcessManager(_)) => ComponentKind::ProcessManager,
        Some(Kind::Policy(_)) => ComponentKind::Policy,
        Some(Kind::Projector(_)) => ComponentKind::Projector,
        Some(Kind::Upcaster(_)) => ComponentKind::Upcaster,
        Some(Kind::Reactor(_)) => ComponentKind::Reactor,
        Some(Kind::Ingester(_)) => ComponentKind::Ingester,
        None => ComponentKind::Unspecified,
    }
}

/// `descriptor`, held to the coordinator's rules
/// (docs/design/component-descriptors.md §4), in order: a rules version; a
/// kind of component dispatched to, so neither none nor the upcaster arm,
/// a sidecar's (decision 14.155); an aggregate's or a process manager's
/// aggregate; a policy's input and output aggregates; a projector's and a
/// reactor's input aggregates (decision 14.173). A state is never required: one declaring none is never
/// snapshotted (decision 14.170). The one
/// check every component meets: a Rust registration's descriptor as a
/// child's (decision 14.65).
pub fn validate_descriptor(descriptor: &ComponentDescriptor) -> Result<(), Misconfigured> {
    use component_descriptor::Kind;
    let component = || descriptor.name.clone();
    let kind_name = || kind_of(descriptor).as_str_name().to_string();
    if descriptor.rules_version.is_empty() {
        return Err(Misconfigured::MissingRulesVersion {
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
        Some(Kind::ProcessManager(pm)) => &pm.aggregate,
        Some(Kind::Policy(policy)) => {
            if policy.input_aggregates.is_empty() {
                return Err(Misconfigured::NoInputAggregate {
                    component: component(),
                    kind: kind_name(),
                });
            }
            if policy.output_aggregate.is_empty() {
                return Err(Misconfigured::PolicyNoOutputAggregate {
                    component: component(),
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

#[cfg(test)]
#[path = "misconfigured.test.rs"]
mod tests;
