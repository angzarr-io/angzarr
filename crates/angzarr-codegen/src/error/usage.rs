//! A use of the protos they cannot serve: what a caller asks of them (a
//! file, the wire path of a package's prost types, the Python component), or a
//! user's file read back to complete that does not match them. Each names
//! what was asked for, or the user's file.

use std::fmt;

use angzarr_proto::v1::{AngzarrReason, reason_args as args};
use coded_diagnostic::{Arg, Diagnostic, code};

use super::{text, texts};

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum UseError {
    /// A file asked for is not in the descriptor set.
    FileNotInSet { file: String },
    /// A package with domain types but no Rust path for its prost types.
    NoWirePath { package: String },
    /// A Rust path given for a package (its prost types' or its domain
    /// layer's) that does not parse as one: refused, never dropped as
    /// though none were given.
    UnparsablePath { package: String, path: String },
    /// A package whose types `message`, of another package, holds, but no
    /// Rust path for its domain layer: its types are referenced there,
    /// never duplicated.
    NoDomainPath { package: String, message: String },
    /// The protos declare no component of the aggregate, or of the name,
    /// asked for.
    PythonNoAggregate { aggregate: String },
    /// An application in Python with an ingester, which the Python client does not serve.
    PythonIngester { component: String },
    /// Components of the protos that the `angzarr.yaml` of the application in Python does
    /// not list, each by the line to add to it.
    PythonUnlisted { lines: String },
    /// An application in Python whose protos declare no component.
    PythonNoComponent,
    /// A policy asked for in Python whose Sends names a fact that any
    /// aggregate may take, or a delete: the Python client has no output that
    /// names the aggregate.
    PythonUnsendable { component: String, sends: String },
    /// A field that a component asked for in Python reaches, of a type that the
    /// generated Python has no form for: every one of google's, and those of angzarr's
    /// but for an address.
    PythonTypeUnwritten {
        message: String,
        field: String,
        type_name: String,
    },
    /// What a component asked for in Python reaches, `declared`, whose name would be
    /// `name` there, which none can be.
    PythonNameUnusable { declared: String, name: String },
    /// Two things that a component asked for in Python reaches, `first` and `second`,
    /// whose names would both be `name` there.
    PythonNameTaken {
        name: String,
        first: String,
        second: String,
    },
    /// The user's file for a component holds no decorated impl of it, so
    /// `--missing` has nowhere to add stubs; the file is left as it is.
    ScaffoldImplNotFound { path: String, component: String },
    /// The user's file takes an input as a command (`cmd`) where the proto
    /// declares a fact (`fact`), or the reverse. `expected` and `found` are
    /// the parameters' names.
    InputMismatch {
        path: String,
        message: String,
        expected: String,
        found: String,
    },
    /// Two components of one generation, `first` and `second`, one of them a
    /// policy or a reactor, declared in two packages, generate items of one
    /// name, `name` (an adapter and a `register_<component>`), which the
    /// generation's layers declare once: an ordinary generation's, or a wiring
    /// crate's one layer (decision 14.153).
    PolicyNameTaken {
        name: String,
        first: String,
        second: String,
    },
}

impl fmt::Display for UseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for UseError {}

impl Diagnostic for UseError {
    fn code(&self) -> &'static str {
        match self {
            UseError::FileNotInSet { .. } => code!("file-not-in-set"),
            UseError::NoWirePath { .. } => code!("no-wire-path"),
            UseError::UnparsablePath { .. } => code!("unparsable-path"),
            UseError::NoDomainPath { .. } => code!("no-domain-path"),
            UseError::PythonNoAggregate { .. } => code!("python-no-aggregate"),
            UseError::PythonIngester { .. } => code!("python-ingester"),
            UseError::PythonUnlisted { .. } => code!("python-unlisted"),
            UseError::PythonNoComponent => code!("python-no-component"),
            UseError::PythonUnsendable { .. } => code!("python-unsendable"),
            UseError::PythonTypeUnwritten { .. } => code!("python-type-unwritten"),
            UseError::PythonNameUnusable { .. } => code!("python-name-unusable"),
            UseError::PythonNameTaken { .. } => code!("python-name-taken"),
            UseError::ScaffoldImplNotFound { .. } => code!("scaffold-impl-not-found"),
            UseError::InputMismatch { .. } => AngzarrReason::HandlerKindMismatch.as_str_name(),
            UseError::PolicyNameTaken { .. } => AngzarrReason::GeneratedNameTaken.as_str_name(),
        }
    }

    fn args(&self) -> Vec<(&'static str, Arg)> {
        use UseError as E;
        match self {
            E::FileNotInSet { file } => texts![file],
            E::NoWirePath { package } => texts![package],
            E::UnparsablePath { package, path } => texts![package, path],
            E::NoDomainPath { package, message } => texts![package, message],
            E::PythonNoAggregate { aggregate } => texts![aggregate],
            E::PythonIngester { component } => texts![component],
            E::PythonUnlisted { lines } => texts![lines],
            E::PythonNoComponent => vec![],
            E::PythonUnsendable { component, sends } => texts![component, sends],
            E::PythonTypeUnwritten {
                message,
                field,
                type_name,
            } => texts![message, field, type_name],
            E::PythonNameUnusable { declared, name } => texts![declared, name],
            E::ScaffoldImplNotFound { path, component } => texts![path, component],
            E::InputMismatch {
                message,
                expected,
                found,
                ..
            } => {
                // A parameter's name as the kind of input it takes.
                let kind = |param: &str| match param {
                    "cmd" => "command".to_string(),
                    other => other.to_string(),
                };
                vec![
                    (args::MESSAGE, message.as_str().into()),
                    (args::INPUT_KIND, kind(expected).into()),
                    (args::HANDLER_KIND, kind(found).into()),
                ]
            }
            E::PythonNameTaken {
                name,
                first,
                second,
            }
            | E::PolicyNameTaken {
                name,
                first,
                second,
            } => texts![name, first, second],
        }
    }
}

/// One value of every [`UseError`].
pub(super) fn samples() -> Vec<UseError> {
    use UseError as E;
    vec![
        E::FileNotInSet { file: text("file") },
        E::NoWirePath {
            package: text("package"),
        },
        E::UnparsablePath {
            package: text("package"),
            path: text("path"),
        },
        E::NoDomainPath {
            package: text("package"),
            message: text("message"),
        },
        E::PythonNoAggregate {
            aggregate: text("aggregate"),
        },
        E::PythonUnlisted {
            lines: text("lines"),
        },
        E::PythonIngester {
            component: text("component"),
        },
        E::PythonNoComponent,
        E::PythonUnsendable {
            component: text("component"),
            sends: text("sends"),
        },
        E::PythonTypeUnwritten {
            message: text("message"),
            field: text("field"),
            type_name: text("type_name"),
        },
        E::PythonNameUnusable {
            declared: text("declared"),
            name: text("name"),
        },
        E::PythonNameTaken {
            name: text("name"),
            first: text("first"),
            second: text("second"),
        },
        E::ScaffoldImplNotFound {
            path: text("path"),
            component: text("component"),
        },
        E::InputMismatch {
            path: text("path"),
            message: text("message"),
            expected: text("input_kind"),
            found: text("handler_kind"),
        },
        E::PolicyNameTaken {
            name: text("name"),
            first: text("first"),
            second: text("second"),
        },
    ]
}
