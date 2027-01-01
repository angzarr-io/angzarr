//! angzarr's declarations on the protos (a component's marker, a command, a
//! fact, and the words nested in them) breaking a rule of
//! component-options.md. Each names the declaration to change, and is refused
//! under its spec key and args (decision 14.157; reason-keys.md section 13),
//! its English the spec's catalog (`angzarr_proto::REASONS_EN_US`); the three
//! that the spec keys no reason for keep this crate's code.

use std::fmt;

use angzarr_proto::v1::AngzarrReason;
use coded_diagnostic::{Arg, Diagnostic, code};

use super::{text, texts};

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum MarkupError {
    /// The declaration of `message` holds or names a message (`type_name`)
    /// that it does not take there: a nested message that is none of its
    /// words, a misspelled one among them; in Takes, a message that is
    /// neither a command nor a fact, or a command that another aggregate
    /// takes; in Keeps, a second field.
    Misplaced { message: String, type_name: String },
    /// An aggregate (`message`, its declaration) that takes two facts of other
    /// packages, `first` and `second`, whose name is the same: it says by that name
    /// alone which events it records for a fact.
    FactsOfOneName {
        message: String,
        first: String,
        second: String,
    },
    /// An aggregate (`message`, its declaration) that takes a fact of another
    /// package (`type_name`) and does not say which events it records for it.
    FactEventsUndeclared { message: String, type_name: String },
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
    /// A component declaring no arm of its kind (`kind` 0).
    UnsupportedKind { component: String, kind: i32 },
    /// A component's `component_name` that is not lower-case ASCII letters,
    /// digits and `-`, starting with a letter (empty: none declared).
    ComponentName { component: String, name: String },
    /// An aggregate's name that is not ASCII letters, digits, `-` and `_`,
    /// starting with a letter (empty: none declared; C-2270).
    AggregateName {
        component: String,
        aggregate: String,
    },
    /// A command, a refusal, or a fact that names events, `message`, declared
    /// in `package`, not in `aggregate_package`, its aggregate's marker's
    /// (decision 14.154).
    OutsidePackage {
        message: String,
        package: String,
        aggregate_package: String,
    },
    /// An event handler (`kind` its `ComponentKind` name) that follows no
    /// event (C-0855).
    NoEvent { component: String, kind: String },
    /// A policy or a reactor (`kind`) whose events come from two aggregates
    /// (C-1730).
    TwoInputAggregates {
        component: String,
        kind: String,
        first: String,
        second: String,
    },
    /// An event that the commands or facts of two aggregates emit (C-1037),
    /// each by its marker's full name.
    EventFoldedTwice {
        event: String,
        first: String,
        second: String,
    },
    /// An event that a handler generated here follows and that nothing emits:
    /// one of a file that is generated too (C-0879), or, in a generation of
    /// policies alone, any.
    EventWithoutSource { component: String, event: String },
    /// A message carrying both `(command)` and `(fact)` (C-0865).
    CommandAndFact { message: String },
    /// An entry of a policy's or a reactor's Sends that is no command or fact
    /// of an aggregate, no fact that any may take and no delete (C-1043); or of an
    /// ingester's, that is no fact (C-1301).
    SendsNotInput { component: String, sends: String },
    /// An event's CommutesWith naming no event of the same aggregate
    /// (C-1049).
    CommutingNotOwn { event: String, other: String },
    /// A field marked `(id_part)` of a message that is no fact (C-2271).
    IdPartOnNonFact { message: String, field: String },
    /// A field marked `(id_part)` that is a list or a map, an Any, or a message that
    /// holds one: nothing in its bytes says where an element ends, or in which
    /// order they come.
    IdPartFieldType { message: String, field: String },
    /// Two components of an application with one `component_name` (C-1039): the
    /// name seeds derived ids and routing.
    DuplicateName {
        first: String,
        second: String,
        name: String,
    },
    /// Two components of an application, `first` and `second`, that own the streams of one
    /// `aggregate`: each would read the other's events as its own.
    AggregateTwice {
        aggregate: String,
        first: String,
        second: String,
    },
}

impl fmt::Display for MarkupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for MarkupError {}

impl MarkupError {
    /// Its spec key (decision 14.157); `None` for what the spec keys no
    /// reason for.
    fn key(&self) -> Option<AngzarrReason> {
        use AngzarrReason as K;
        use MarkupError as E;
        Some(match self {
            E::Misplaced { .. } => K::TypeReferenceUnresolved,
            E::FactEventsUndeclared { .. } => K::FactEventsUndeclared,
            E::RootFieldType { .. } | E::RootOnNonInput { .. } | E::TwoRootFields { .. } => {
                K::RootFieldUnusable
            }
            E::UnsupportedKind { .. } => K::DescriptorNoKind,
            E::ComponentName { .. } => K::ComponentNameInvalid,
            E::NoEvent { .. } => K::EventHandlerNoEvent,
            E::TwoInputAggregates { .. } => K::TwoInputAggregates,
            E::EventFoldedTwice { .. } => K::EventFoldedTwice,
            E::EventWithoutSource { .. } => K::EventSourceUnknown,
            E::CommandAndFact { .. } => K::CommandAndFact,
            E::OutsidePackage { .. } => K::OutsideAggregatePackage,
            E::SendsNotInput { .. } => K::SendsNotInput,
            E::DuplicateName { .. } => K::DuplicateComponent,
            E::CommutingNotOwn { .. } => K::CommutingNotOwnEvent,
            E::AggregateName { .. }
            | E::AggregateTwice { .. }
            | E::FactsOfOneName { .. }
            | E::IdPartOnNonFact { .. }
            | E::IdPartFieldType { .. } => {
                return None;
            }
        })
    }
}

impl Diagnostic for MarkupError {
    fn code(&self) -> &'static str {
        match self {
            MarkupError::AggregateName { .. } => code!("aggregate-name"),
            MarkupError::AggregateTwice { .. } => code!("aggregate-twice"),
            MarkupError::FactsOfOneName { .. } => code!("facts-of-one-name"),
            MarkupError::IdPartOnNonFact { .. } => code!("id-part-on-non-fact"),
            MarkupError::IdPartFieldType { .. } => code!("id-part-field-type"),
            _ => self.key().map_or("", |key| key.as_str_name()),
        }
    }

    /// Its key's args, by the names the key declares, in their order.
    fn args(&self) -> Vec<(&'static str, Arg)> {
        match self {
            MarkupError::AggregateName {
                component,
                aggregate,
            } => texts![component, aggregate],
            MarkupError::AggregateTwice {
                aggregate,
                first,
                second,
            } => texts![aggregate, first, second],
            MarkupError::FactsOfOneName {
                message,
                first,
                second,
            } => texts![message, first, second],
            MarkupError::IdPartOnNonFact { message, field }
            | MarkupError::IdPartFieldType { message, field } => texts![message, field],
            _ => (self.key().map_or(&[][..], |key| key.args()).iter())
                .zip(self.values())
                .map(|(name, value)| (*name, Arg::from(value.as_str())))
                .collect(),
        }
    }
}

impl MarkupError {
    /// The values of its key's args, in the order the key declares them.
    fn values(&self) -> Vec<&String> {
        use MarkupError as E;
        match self {
            E::FactsOfOneName {
                message,
                first,
                second,
            }
            | E::AggregateTwice {
                aggregate: message,
                first,
                second,
            } => vec![message, first, second],
            E::Misplaced { message, type_name }
            | E::FactEventsUndeclared { message, type_name } => vec![message, type_name],
            E::RootFieldType { message, field }
            | E::RootOnNonInput { message, field }
            | E::IdPartOnNonFact { message, field }
            | E::IdPartFieldType { message, field }
            | E::TwoRootFields {
                message,
                other: field,
                ..
            } => vec![message, field],
            E::UnsupportedKind { component, .. } | E::CommandAndFact { message: component } => {
                vec![component]
            }
            E::ComponentName { component, name } => vec![component, name],
            E::AggregateName {
                component,
                aggregate,
            } => vec![component, aggregate],
            E::NoEvent { component, kind } => vec![component, kind],
            E::TwoInputAggregates {
                component,
                kind,
                first,
                second,
            } => vec![component, kind, first, second],
            E::EventFoldedTwice {
                event,
                first,
                second,
            } => vec![event, first, second],
            E::EventWithoutSource { component, event } => vec![component, event],
            E::OutsidePackage {
                message,
                package,
                aggregate_package,
            } => vec![message, package, aggregate_package],
            E::SendsNotInput { component, sends } => vec![component, sends],
            E::DuplicateName { name, .. } => vec![name, name],
            E::CommutingNotOwn { event, other } => vec![event, other],
        }
    }
}

/// One value of every [`MarkupError`], each text field the name of the
/// arg it fills.
pub(super) fn samples() -> Vec<MarkupError> {
    let mut samples = component_samples();
    samples.extend(message_samples());
    samples
}

/// One value of every [`MarkupError`] of a component.
fn component_samples() -> Vec<MarkupError> {
    use MarkupError as E;
    vec![
        E::UnsupportedKind {
            component: text("component"),
            kind: 0,
        },
        E::ComponentName {
            component: text("message"),
            name: text("component_name"),
        },
        E::AggregateName {
            component: text("component"),
            aggregate: text("aggregate"),
        },
        E::NoEvent {
            component: text("component"),
            kind: text("component_kind"),
        },
        E::TwoInputAggregates {
            component: text("component"),
            kind: text("component_kind"),
            first: text("first"),
            second: text("second"),
        },
        E::EventWithoutSource {
            component: text("component"),
            event: text("event_type"),
        },
        E::SendsNotInput {
            component: text("component"),
            sends: text("output_type"),
        },
        E::AggregateTwice {
            aggregate: text("aggregate"),
            first: text("first"),
            second: text("second"),
        },
        E::DuplicateName {
            first: text("first"),
            second: text("second"),
            name: text("registered"),
        },
    ]
}

/// One value of every [`MarkupError`] of a message that a component names.
fn message_samples() -> Vec<MarkupError> {
    use MarkupError as E;
    vec![
        E::Misplaced {
            message: text("message"),
            type_name: text("type_name"),
        },
        E::FactsOfOneName {
            message: text("message"),
            first: text("first"),
            second: text("second"),
        },
        E::FactEventsUndeclared {
            message: text("message"),
            type_name: text("type_name"),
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
        E::IdPartOnNonFact {
            message: text("message"),
            field: text("field"),
        },
        E::IdPartFieldType {
            message: text("message"),
            field: text("field"),
        },
        E::EventFoldedTwice {
            event: text("event_type"),
            first: text("first"),
            second: text("second"),
        },
        E::CommandAndFact {
            message: text("message"),
        },
        E::OutsidePackage {
            message: text("message"),
            package: text("package"),
            aggregate_package: text("aggregate_package"),
        },
        E::CommutingNotOwn {
            event: text("event_type"),
            other: text("other_type"),
        },
    ]
}
