//! angzarr's declarations on the protos (`(command)`, `(event)`,
//! `(component)`, `commutes_with` and the rest) breaking a rule of the
//! generated domain layer, or asking for what this generator does not emit
//! yet. Each names the declaration to change.

use std::fmt;

use coded_diagnostic::{Arg, Diagnostic, code};

use super::{text, texts};

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum MarkupError {
    /// A `(command)` or `(event)` names a component no message declares.
    UnknownComponent { message: String, component: String },
    /// A command's or a fact's `emits` names a message the descriptor set
    /// lacks.
    UnknownEmit { command: String, event: String },
    /// A `(root)` field no root can be derived from: neither a `string`
    /// nor an `io.angzarr.v1.UUID`, or repeated, a map or a oneof member
    /// (decision 14.150).
    RootFieldType { message: String, field: String },
    /// A `(root)` mark on a message that is neither a command nor a fact.
    RootOnNonInput { message: String, field: String },
    /// Two fields of one message marked `(root)`.
    TwoRootFields {
        message: String,
        field: String,
        other: String,
    },
    /// A command's `refuses` names a message the descriptor set lacks.
    UnknownRefusal { command: String, refusal: String },
    /// A policy's `input_aggregate` or `output_aggregate` names an aggregate no
    /// aggregate or process manager owns.
    UnownedAggregate { policy: String, aggregate: String },
    /// A component kind this generator does not emit yet.
    UnsupportedKind { component: String, kind: i32 },
    /// A component's `component_name` that is not lower-case ASCII letters,
    /// digits and `-`, starting with a letter (empty: none declared).
    ComponentName { component: String, name: String },
    /// A policy declaring no `output_aggregate`: its one destination (C-0582).
    NoOutputAggregate { component: String },
    /// A command's `refuses` naming a message of another package, another
    /// aggregate's: a command refuses with its own aggregate's types, of its
    /// package (C-0626, decision 14.154).
    ForeignRefusal { command: String, refusal: String },
    /// A `(command)` or `(fact)` (`kind`) `message` declared in `package`,
    /// not in `aggregate_package`, its aggregate's anchor's: an aggregate's
    /// inputs are declared in its own package (decision 14.154).
    ForeignInput {
        message: String,
        kind: String,
        package: String,
        aggregate_package: String,
    },
    /// An event handler (a policy, projector or process manager) naming no
    /// event: its sources are derived from the events it names, so it would
    /// handle nothing (C-0855).
    NoEvent { component: String },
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

impl Diagnostic for MarkupError {
    fn code(&self) -> &'static str {
        match self {
            MarkupError::UnknownComponent { .. } => code!("unknown-component"),
            MarkupError::UnknownEmit { .. } => code!("unknown-emit"),
            MarkupError::RootFieldType { .. } => code!("root-field-type"),
            MarkupError::RootOnNonInput { .. } => code!("root-on-non-input"),
            MarkupError::TwoRootFields { .. } => code!("two-root-fields"),
            MarkupError::UnknownRefusal { .. } => code!("unknown-refusal"),
            MarkupError::UnownedAggregate { .. } => code!("unowned-aggregate"),
            MarkupError::UnsupportedKind { .. } => code!("unsupported-kind"),
            MarkupError::ComponentName { .. } => code!("component-name"),
            MarkupError::NoEvent { .. } => code!("no-event"),
            MarkupError::OverrideOnOwned { .. } => code!("override-on-owned"),
            MarkupError::EventFoldedTwice { .. } => code!("event-folded-twice"),
            MarkupError::EventWithoutSource { .. } => code!("event-without-source"),
            MarkupError::StartingTypeNotHandled { .. } => code!("starting-type-not-handled"),
            MarkupError::InputToProcessManager { .. } => code!("input-to-process-manager"),
            MarkupError::CommandAndFact { .. } => code!("command-and-fact"),
            MarkupError::NoOutputAggregate { .. } => code!("no-output-aggregate"),
            MarkupError::ForeignRefusal { .. } => code!("foreign-refusal"),
            MarkupError::ForeignInput { .. } => code!("foreign-input"),
            MarkupError::SendsNotInput { .. } => code!("sends-not-input"),
            MarkupError::DuplicateName { .. } => code!("duplicate-name"),
            MarkupError::CommutingNotOwn { .. } => code!("commuting-not-own"),
            MarkupError::CommutingOneSided { .. } => code!("commuting-one-sided"),
            MarkupError::CommutesOnProcessManager { .. } => {
                code!("commutes-on-process-manager")
            }
        }
    }

    fn args(&self) -> Vec<(&'static str, Arg)> {
        use MarkupError as E;
        match self {
            E::UnknownComponent { message, component } => texts![message, component],
            E::UnknownEmit { command, event } => texts![command, event],
            E::RootFieldType { message, field } | E::RootOnNonInput { message, field } => {
                texts![message, field]
            }
            E::TwoRootFields {
                message,
                field,
                other,
            } => texts![message, field, other],
            E::UnknownRefusal { command, refusal } => texts![command, refusal],
            E::UnownedAggregate { policy, aggregate } => texts![policy, aggregate],
            E::UnsupportedKind { component, kind } => {
                vec![
                    ("component", component.as_str().into()),
                    ("kind", (*kind).into()),
                ]
            }
            E::ComponentName { component, name } => texts![component, name],
            E::NoEvent { component } => texts![component],
            E::OverrideOnOwned {
                event,
                component,
                aggregate,
            } => texts![event, component, aggregate],
            E::EventFoldedTwice {
                event,
                first,
                second,
            } => texts![event, first, second],
            E::EventWithoutSource { component, event } => texts![component, event],
            E::StartingTypeNotHandled {
                component,
                starting_type,
            } => texts![component, starting_type],
            E::InputToProcessManager {
                message,
                component,
                kind,
            } => texts![message, component, kind],
            E::CommandAndFact { message } => texts![message],
            E::NoOutputAggregate { component } => texts![component],
            E::ForeignRefusal { command, refusal } => texts![command, refusal],
            E::ForeignInput {
                message,
                kind,
                package,
                aggregate_package,
            } => texts![message, kind, package, aggregate_package],
            E::SendsNotInput { component, sends } => texts![component, sends],
            E::DuplicateName {
                first,
                second,
                name,
            } => texts![first, second, name],
            E::CommutingNotOwn { event, other } => texts![event, other],
            E::CommutingOneSided {
                event,
                other,
                declaration,
            } => texts![event, other, declaration],
            E::CommutesOnProcessManager { event, component } => texts![event, component],
        }
    }
}

/// One value of every [`MarkupError`].
pub(super) fn samples() -> Vec<MarkupError> {
    use MarkupError as E;
    let mut samples = vec![
        E::UnknownComponent {
            message: text("message"),
            component: text("component"),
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
            field: text("field"),
            other: text("other"),
        },
        E::UnownedAggregate {
            policy: text("policy"),
            aggregate: text("aggregate"),
        },
        E::UnsupportedKind {
            component: text("component"),
            kind: 4,
        },
        E::ComponentName {
            component: text("component"),
            name: text("name"),
        },
        E::NoEvent {
            component: text("component"),
        },
        E::OverrideOnOwned {
            event: text("event"),
            component: text("component"),
            aggregate: text("aggregate"),
        },
        E::EventFoldedTwice {
            event: text("event"),
            first: text("first"),
            second: text("second"),
        },
        E::EventWithoutSource {
            component: text("component"),
            event: text("event"),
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
            sends: text("sends"),
        },
        E::DuplicateName {
            first: text("first"),
            second: text("second"),
            name: text("name"),
        },
        E::CommutingNotOwn {
            event: text("event"),
            other: text("other"),
        },
        E::CommutingOneSided {
            event: text("event"),
            other: text("other"),
            declaration: text("declaration"),
        },
        E::CommutesOnProcessManager {
            event: text("event"),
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
            command: text("command"),
            event: text("event"),
        },
        E::UnknownRefusal {
            command: text("command"),
            refusal: text("refusal"),
        },
        E::InputToProcessManager {
            message: text("message"),
            component: text("component"),
            kind: text("kind"),
        },
        E::CommandAndFact {
            message: text("message"),
        },
        E::ForeignRefusal {
            command: text("command"),
            refusal: text("refusal"),
        },
        E::ForeignInput {
            message: text("message"),
            kind: text("kind"),
            package: text("package"),
            aggregate_package: text("aggregate_package"),
        },
    ]
}
