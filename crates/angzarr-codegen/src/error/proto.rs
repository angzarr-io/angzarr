//! The descriptor set as protobuf: bytes this generator cannot read, or
//! types and names the generated domain layer cannot map. Each names the
//! proto element to change. A name or type the domain layer derives from
//! the protos that it cannot map is refused under its spec key and args
//! (decision 14.157; reason-keys.md section 13.16 to 13.22); bytes that are
//! no descriptor set keep this crate's code.

use std::fmt;

use angzarr_proto::v1::{AngzarrReason, reason_args as args};
use coded_diagnostic::{Arg, Diagnostic, code};

use super::{text, texts};

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum ProtoError {
    /// The bytes are not a descriptor set protoc could have written.
    Descriptors { ext_err_txt: String },
    /// Two of a package's aggregate items taking one name: types (a nested
    /// one named after its enclosing messages), a oneof's choice
    /// (`<Message><Oneof>`, `second` the oneof's full name) or an id
    /// newtype (`second` the field declaring it); or two handlers of one
    /// component, each named after the message it takes (`created` for
    /// two events `Created` of two packages, `first` and `second` the
    /// messages). Nothing is renamed silently.
    NameTaken {
        name: String,
        first: String,
        second: String,
    },
    /// A field declaring `json_flatten` that is not a singular message
    /// field of a type written as an object.
    JsonFlatten { message: String, field: String },
    /// A well-known type the domain layer does not map: every one but
    /// `google.protobuf.Timestamp` and `google.protobuf.Duration`.
    WellKnownType {
        message: String,
        field: String,
        type_name: String,
    },
    /// An enum whose zero value is not `*_UNSPECIFIED`: zero is the wire's
    /// absence, never an aggregate value, so it must say so.
    EnumZero { enum_name: String, value: String },
    /// A message or enum named as one of the names the generated domain
    /// layer gives the runtime's types (`Context`, `PolicyContext`,
    /// `CommandContext`, `Refused`, `Bug`, `Failed`,
    /// `RetryableStatus`): the generated code would
    /// collide, and nothing is renamed silently.
    ReservedName { message: String, name: String },
    /// A domain type taking the name the domain layer gives the choice of a
    /// command refusing several types (`<Command>Refuses`).
    RefusalChoiceName {
        message: String,
        name: String,
        command: String,
    },
    /// What an aggregate's or a process manager's events fold into,
    /// `message`, in its anchor's package, does not end in `State`: its
    /// component's interface, named for its anchor less that suffix, would
    /// take its name. `name` is the one to give it.
    StateName { message: String, name: String },
    /// A domain type `message` takes `name`, which the generated domain
    /// layer gives `component`'s interface or its facts' choice.
    InterfaceName {
        message: String,
        name: String,
        component: String,
    },
}

impl fmt::Display for ProtoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for ProtoError {}

impl Diagnostic for ProtoError {
    fn code(&self) -> &'static str {
        match self {
            ProtoError::Descriptors { .. } => code!("descriptors"),
            ProtoError::NameTaken { .. }
            | ProtoError::RefusalChoiceName { .. }
            | ProtoError::InterfaceName { .. } => AngzarrReason::GeneratedNameTaken.as_str_name(),
            ProtoError::JsonFlatten { .. } => AngzarrReason::FlattenFieldUnusable.as_str_name(),
            ProtoError::WellKnownType { .. } => AngzarrReason::WellKnownTypeUnmapped.as_str_name(),
            ProtoError::EnumZero { .. } => AngzarrReason::EnumZeroNotUnspecified.as_str_name(),
            ProtoError::ReservedName { .. } => AngzarrReason::NameReserved.as_str_name(),
            ProtoError::StateName { .. } => AngzarrReason::StateNameWithoutSuffix.as_str_name(),
        }
    }

    fn args(&self) -> Vec<(&'static str, Arg)> {
        use ProtoError as E;
        match self {
            E::Descriptors { ext_err_txt } => texts![ext_err_txt],
            E::NameTaken {
                name,
                first,
                second,
            }
            | E::RefusalChoiceName {
                name,
                message: first,
                command: second,
            }
            | E::InterfaceName {
                name,
                message: first,
                component: second,
            } => vec![
                (args::NAME, name.as_str().into()),
                (args::FIRST, first.as_str().into()),
                (args::SECOND, second.as_str().into()),
            ],
            E::JsonFlatten { message, field } => texts![message, field],
            E::WellKnownType {
                message,
                field,
                type_name,
            } => texts![message, field, type_name],
            E::EnumZero { enum_name, value } => texts![enum_name, value],
            E::ReservedName { message, name } => texts![message, name],
            E::StateName { message, name } => vec![
                (args::MESSAGE, message.as_str().into()),
                (args::SUGGESTED_NAME, name.as_str().into()),
            ],
        }
    }
}

/// One value of every [`ProtoError`].
pub(super) fn samples() -> Vec<ProtoError> {
    use ProtoError as E;
    vec![
        E::Descriptors {
            ext_err_txt: text("ext_err_txt"),
        },
        E::NameTaken {
            name: text("name"),
            first: text("first"),
            second: text("second"),
        },
        E::JsonFlatten {
            message: text("message"),
            field: text("field"),
        },
        E::WellKnownType {
            message: text("message"),
            field: text("field"),
            type_name: text("type_name"),
        },
        E::EnumZero {
            enum_name: text("enum_name"),
            value: text("value"),
        },
        E::ReservedName {
            message: text("message"),
            name: text("name"),
        },
        E::RefusalChoiceName {
            message: text("first"),
            name: text("name"),
            command: text("second"),
        },
        E::InterfaceName {
            message: text("first"),
            name: text("name"),
            component: text("second"),
        },
        E::StateName {
            message: text("message"),
            name: text("suggested_name"),
        },
    ]
}
