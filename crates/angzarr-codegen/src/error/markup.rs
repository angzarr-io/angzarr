//! angzarr's declarations on the protos (`(command)`, `(event)`,
//! `(component)`, `commutes_with` and the rest) breaking a rule of the
//! generated domain layer, or asking for what this generator does not emit
//! yet. Each names the declaration to change, and is refused under its spec
//! key and args (decision 14.157; reason-keys.md section 13), its English
//! the spec's catalog (`angzarr_proto::REASONS_EN_US`).

use std::fmt;

use angzarr_proto::v1::AngzarrReason;
use coded_diagnostic::{Arg, Diagnostic};

use super::text;

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum MarkupError {
    /// A `(command)` or `(event)` names a component no message declares.
    UnknownComponent { message: String, component: String },
    /// An aggregate's or a process manager's declared `state` names a
    /// message the descriptor set lacks (decision 14.170).
    UnknownState { component: String, state: String },
    /// A command's or a fact's `emits` names a message the descriptor set
    /// lacks.
    UnknownEmit { command: String, event: String },
    /// A `(root)` field no root can be derived from: neither a `string`
    /// nor an `io.angzarr.v1.UUID`, or repeated, a map or a oneof member
    /// (decision 14.150).
    RootFieldType { message: String, field: String },
    /// A `(root)` mark on a message that is neither a command nor a fact.
    RootOnNonInput { message: String, field: String },
    /// Two fields of one message marked `(root)`: the key names the
    /// second, `other`, the mark no root derives from.
    TwoRootFields {
        message: String,
        field: String,
        other: String,
    },
    /// A command's `refuses` names a message the descriptor set lacks.
    UnknownRefusal { command: String, refusal: String },
    /// A policy's `input_aggregate` names an aggregate no aggregate or
    /// process manager owns.
    UnownedAggregate { policy: String, aggregate: String },
    /// A policy's `output_aggregate` names an aggregate no aggregate or
    /// process manager owns.
    UnownedOutputAggregate { policy: String, aggregate: String },
    /// A component declaring no arm of its kind (`kind` 0).
    UnsupportedKind { component: String, kind: i32 },
    /// A component's `component_name` that is not lower-case ASCII letters,
    /// digits and `-`, starting with a letter (empty: none declared).
    ComponentName { component: String, name: String },
    /// A policy declaring no `output_aggregate`: its one destination (C-0582).
    NoOutputAggregate { component: String },
    /// A command's `refuses` naming a message of another package
    /// (`package`), another aggregate's: a command refuses with its own
    /// aggregate's types, of its package (`aggregate_package`; C-0626,
    /// decision 14.154).
    ForeignRefusal {
        command: String,
        refusal: String,
        package: String,
        aggregate_package: String,
    },
    /// A `(command)` or `(fact)` (`kind`) `message` declared in `package`,
    /// not in `aggregate_package`, its aggregate's anchor's: an aggregate's
    /// inputs are declared in its own package (decision 14.154).
    ForeignInput {
        message: String,
        kind: String,
        package: String,
        aggregate_package: String,
    },
    /// An event handler (a policy, projector or process manager; `kind` its
    /// `ComponentKind` name) naming no event: its sources are derived from
    /// the events it names, so it would handle nothing (C-0855).
    NoEvent { component: String, kind: String },
    /// An `(event)` entry's `aggregate` override on an event whose owner is in
    /// the set: it is for an owner outside the set only (C-0857).
    OverrideOnOwned {
        event: String,
        component: String,
        aggregate: String,
    },
    /// An event folded by two stateful components: two aggregates naming it,
    /// or, when no aggregate does, two process managers each naming it as
    /// its own (C-0604).
    EventFoldedTwice {
        event: String,
        first: String,
        second: String,
    },
    /// A policy's or projector's event with no owner in the set and no
    /// `aggregate` override on its entry: its source is unknown (the failure
    /// list of component-options.md section 4).
    EventWithoutSource { component: String, event: String },
    /// A process manager's `starting_types` naming a type that is no event
    /// it handles: it takes events only, so it starts from one (C-1040).
    StartingTypeNotHandled {
        component: String,
        starting_type: String,
    },
    /// A `(command)` or `(fact)` naming a process manager, which takes
    /// events only (C-1041, decision 14.118); `kind` is `command` or
    /// `fact`.
    InputToProcessManager {
        message: String,
        component: String,
        kind: String,
    },
    /// A message carrying both `(command)` and `(fact)` (C-0865).
    CommandAndFact { message: String },
    /// A policy's or process manager's `sends` entry that is no command or
    /// fact of an aggregate (C-1043).
    SendsNotInput { component: String, sends: String },
    /// A `(commutes_with)` entry naming no event of the same aggregate
    /// (C-1049).
    CommutingNotOwn { event: String, other: String },
    /// A commuting pair declared on one side only (C-1070, the owner's
    /// ruling Q8): `other` does not name `event` back; `declaration` is the
    /// option to add to `other`.
    CommutingOneSided {
        event: String,
        other: String,
        declaration: String,
    },
    /// Two components of the set with one `component_name` (C-1039): the
    /// name seeds derived ids and routing.
    DuplicateName {
        first: String,
        second: String,
        name: String,
    },
    /// `(commutes_with)` on an event a process manager folds: conflict
    /// modes are an aggregate's (C-1050).
    CommutesOnProcessManager { event: String, component: String },
}

impl fmt::Display for MarkupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for MarkupError {}

impl MarkupError {
    /// Its spec key (decision 14.157).
    fn key(&self) -> AngzarrReason {
        use AngzarrReason as K;
        use MarkupError as E;
        match self {
            E::UnknownComponent { .. }
            | E::UnknownState { .. }
            | E::UnknownEmit { .. }
            | E::UnknownRefusal { .. } => K::TypeReferenceUnresolved,
            E::RootFieldType { .. } | E::RootOnNonInput { .. } | E::TwoRootFields { .. } => {
                K::RootFieldUnusable
            }
            E::UnownedAggregate { .. } => K::InputAggregateAbsent,
            E::UnownedOutputAggregate { .. } => K::OutputAggregateAbsent,
            E::UnsupportedKind { .. } => K::DescriptorNoKind,
            E::ComponentName { .. } => K::ComponentNameInvalid,
            E::NoEvent { .. } => K::EventHandlerNoEvent,
            E::OverrideOnOwned { .. } => K::OverrideOnOwnedEvent,
            E::EventFoldedTwice { .. } => K::EventFoldedTwice,
            E::EventWithoutSource { .. } => K::EventSourceUnknown,
            E::StartingTypeNotHandled { .. } => K::StartingTypeNotHandled,
            E::InputToProcessManager { .. } => K::InputForProcessManager,
            E::CommandAndFact { .. } => K::CommandAndFact,
            E::NoOutputAggregate { .. } => K::PolicyNoOutputAggregate,
            E::ForeignRefusal { .. } | E::ForeignInput { .. } => K::OutsideAggregatePackage,
            E::SendsNotInput { .. } => K::SendsNotInput,
            E::DuplicateName { .. } => K::DuplicateComponent,
            E::CommutingNotOwn { .. } => K::CommutingNotOwnEvent,
            E::CommutingOneSided { .. } => K::CommutingOneSided,
            E::CommutesOnProcessManager { .. } => K::CommutingOnProcessManager,
        }
    }
}

impl Diagnostic for MarkupError {
    fn code(&self) -> &'static str {
        self.key().as_str_name()
    }

    /// Its key's args, by the names the key declares, in their order.
    fn args(&self) -> Vec<(&'static str, Arg)> {
        (self.key().args().iter())
            .zip(self.values())
            .map(|(name, value)| (*name, Arg::from(value.as_str())))
            .collect()
    }
}

impl MarkupError {
    /// The values of its key's args, in the order the key declares them.
    fn values(&self) -> Vec<&String> {
        use MarkupError as E;
        match self {
            E::UnknownComponent {
                message,
                component: type_name,
            }
            | E::UnknownState {
                component: message,
                state: type_name,
            }
            | E::UnknownEmit {
                command: message,
                event: type_name,
            }
            | E::UnknownRefusal {
                command: message,
                refusal: type_name,
            } => vec![message, type_name],
            E::RootFieldType { message, field }
            | E::RootOnNonInput { message, field }
            | E::TwoRootFields {
                message,
                other: field,
                ..
            } => vec![message, field],
            E::UnownedAggregate { policy, aggregate }
            | E::UnownedOutputAggregate { policy, aggregate } => vec![policy, aggregate],
            E::UnsupportedKind { component, .. }
            | E::NoOutputAggregate { component }
            | E::CommandAndFact { message: component } => vec![component],
            E::ComponentName { component, name } => vec![component, name],
            E::NoEvent { component, kind } => vec![component, kind],
            E::OverrideOnOwned {
                event,
                component,
                aggregate,
            } => vec![event, component, aggregate],
            E::EventFoldedTwice {
                event,
                first,
                second,
            } => vec![event, first, second],
            E::EventWithoutSource { component, event } => vec![component, event],
            E::StartingTypeNotHandled {
                component,
                starting_type,
            } => vec![component, starting_type],
            E::InputToProcessManager {
                message,
                component,
                kind,
            } => vec![message, component, kind],
            E::ForeignRefusal {
                refusal: message,
                package,
                aggregate_package,
                ..
            }
            | E::ForeignInput {
                message,
                package,
                aggregate_package,
                ..
            } => vec![message, package, aggregate_package],
            E::SendsNotInput { component, sends } => vec![component, sends],
            E::DuplicateName { name, .. } => vec![name, name],
            E::CommutingNotOwn { event, other } => vec![event, other],
            E::CommutingOneSided {
                event,
                other,
                declaration,
            } => vec![event, other, declaration],
            E::CommutesOnProcessManager { event, component } => vec![event, component],
        }
    }
}

/// One value of every [`MarkupError`], each text field the name of the
/// arg it fills.
pub(super) fn samples() -> Vec<MarkupError> {
    use MarkupError as E;
    let mut samples = vec![
        E::UnknownComponent {
            message: text("message"),
            component: text("type_name"),
        },
        E::UnknownState {
            component: text("message"),
            state: text("type_name"),
        },
        E::RootFieldType {
            message: text("message"),
            field: text("field"),
        },
        E::RootOnNonInput {
            message: text("message"),
            field: text("field"),
        },
        E::TwoRootFields {
            message: text("message"),
            field: text("first"),
            other: text("field"),
        },
        E::UnownedAggregate {
            policy: text("component"),
            aggregate: text("aggregate"),
        },
        E::UnownedOutputAggregate {
            policy: text("component"),
            aggregate: text("aggregate"),
        },
        E::UnsupportedKind {
            component: text("component"),
            kind: 0,
        },
        E::ComponentName {
            component: text("message"),
            name: text("component_name"),
        },
        E::NoEvent {
            component: text("component"),
            kind: text("component_kind"),
        },
        E::OverrideOnOwned {
            event: text("event_type"),
            component: text("component"),
            aggregate: text("aggregate"),
        },
        E::EventFoldedTwice {
            event: text("event_type"),
            first: text("first"),
            second: text("second"),
        },
        E::EventWithoutSource {
            component: text("component"),
            event: text("event_type"),
        },
        E::StartingTypeNotHandled {
            component: text("component"),
            starting_type: text("starting_type"),
        },
        E::NoOutputAggregate {
            component: text("component"),
        },
        E::SendsNotInput {
            component: text("component"),
            sends: text("output_type"),
        },
        E::DuplicateName {
            first: text("first"),
            second: text("second"),
            name: text("registered"),
        },
        E::CommutingNotOwn {
            event: text("event_type"),
            other: text("other_type"),
        },
        E::CommutingOneSided {
            event: text("event_type"),
            other: text("other_type"),
            declaration: text("declaration"),
        },
        E::CommutesOnProcessManager {
            event: text("event_type"),
            component: text("component"),
        },
    ];
    samples.extend(input_samples());
    samples
}

/// One value of every [`MarkupError`] of a `(command)` or `(fact)`.
fn input_samples() -> Vec<MarkupError> {
    use MarkupError as E;
    vec![
        E::UnknownEmit {
            command: text("message"),
            event: text("type_name"),
        },
        E::UnknownRefusal {
            command: text("message"),
            refusal: text("type_name"),
        },
        E::InputToProcessManager {
            message: text("message"),
            component: text("component"),
            kind: text("input_kind"),
        },
        E::CommandAndFact {
            message: text("message"),
        },
        E::ForeignRefusal {
            command: text("command"),
            refusal: text("message"),
            package: text("package"),
            aggregate_package: text("aggregate_package"),
        },
        E::ForeignInput {
            message: text("message"),
            kind: text("kind"),
            package: text("package"),
            aggregate_package: text("aggregate_package"),
        },
    ]
}
