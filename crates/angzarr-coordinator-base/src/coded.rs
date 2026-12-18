//! [`Coded`]: a status, a key and an argument map; [`Refusal`]: what
//! answers as one.

use std::collections::BTreeMap;
use std::fmt;

use angzarr_proto::v1::AngzarrReason;
use angzarr_proto::ReasonSurface;
use coded_diagnostic::{Arg, Diagnostic};

use crate::Code;

/// A coded refusal or failure: the form every one takes before it crosses a
/// boundary, a KEY and an ARGUMENT MAP (decision 14.37), no English. `key`
/// is the cross-language identifier (`ANGZARR_REASON_UPCASTER_UNAVAILABLE`, or
/// a crate's kebab-case code: `angzarr-ports-store-conflict`); it is the
/// `ErrorInfo` reason and the status message alike. `args` are the
/// `ErrorInfo` metadata, a wrapped cause flattened into them as `cause` and
/// `cause.<arg>`. `errors` are the errors it lists, in order, each coded
/// as it is alone, never text in `args`: on gRPC they are the status's
/// `DiagnosticList` detail, in a wire `Diagnostic` its `errors` list arm.
/// `code` is the status it travels with. This is the router's `CodedError`
/// without tonic. It is never a business refusal: a refusal is an OK
/// answer ([`Answer::Refused`](crate::Answer::Refused)).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Coded {
    pub code: Code,
    pub key: String,
    pub args: BTreeMap<String, String>,
    /// The errors it lists, in the order they happened, each coded as it
    /// is alone: a store's cascade, its failed write then its rollback's
    /// failure. Empty for an error alone.
    pub errors: Vec<Coded>,
}

impl Coded {
    /// `key` under `code`, with `args`.
    pub fn new(
        code: Code,
        key: impl Into<String>,
        args: impl IntoIterator<Item = (String, String)>,
    ) -> Coded {
        Coded {
            code,
            key: key.into(),
            args: args.into_iter().collect(),
            errors: Vec::new(),
        }
    }

    /// This listing `errors`, in the order they happened.
    pub fn with_errors(mut self, errors: impl IntoIterator<Item = Coded>) -> Coded {
        self.errors.extend(errors);
        self
    }

    /// The spec key `reason` with its args, under the status its option
    /// declares (decision 14.65). A readiness key is never answered so; it is
    /// INTERNAL here, the status of the bug answering it would be.
    pub fn spec(reason: AngzarrReason, args: impl IntoIterator<Item = (String, String)>) -> Coded {
        Coded::surfaced(reason.as_str_name(), reason.surface(), args)
    }

    /// `key` with its args, under the status `surface` names: the
    /// `(reason)` option's surface of any enum of keys (core's, or a
    /// transport's). A readiness key, or none, is INTERNAL, as for
    /// [`Coded::spec`].
    pub fn surfaced(
        key: &str,
        surface: Option<ReasonSurface>,
        args: impl IntoIterator<Item = (String, String)>,
    ) -> Coded {
        let code = match surface {
            Some(ReasonSurface::GrpcStatus(status)) => {
                Code::try_from(status).unwrap_or(Code::Internal)
            }
            Some(ReasonSurface::Readiness) | None => Code::Internal,
        };
        Coded::new(code, key, args)
    }

    /// The gRPC status message: the key itself.
    pub fn status_message(&self) -> &str {
        &self.key
    }

    /// `diagnostic` under `code`: its code as the key, its args flattened
    /// ([`flat_args`]) but a list of errors, whose errors are its
    /// [`errors`](Coded::errors), each coded the same way.
    pub fn from_diagnostic(code: Code, diagnostic: &dyn Diagnostic) -> Coded {
        let mut listed = Vec::new();
        let mut flat = Vec::new();
        for (name, arg) in diagnostic.args() {
            match arg {
                Arg::List(errors) => {
                    listed.extend(errors.iter().map(|e| Coded::from_diagnostic(code, &**e)));
                }
                arg => flatten_into(&mut flat, name, arg),
            }
        }
        Coded::new(code, diagnostic.code(), flat).with_errors(listed)
    }
}

/// A list of errors as one flat value: each error's code and its flat
/// args, ` name=value` each, a value quoted where it would not parse back,
/// `, ` between, in brackets (`[first at=3, then]`).
fn listed_text(errors: &[Box<dyn Diagnostic>]) -> String {
    let each = errors.iter().map(|error| {
        let args = flat_args(&**error).into_iter();
        let args = args.map(|(name, value)| format!(" {name}={}", coded_diagnostic::quote(&value)));
        std::iter::once(error.code().to_string())
            .chain(args)
            .collect::<String>()
    });
    format!("[{}]", each.collect::<Vec<_>>().join(", "))
}

/// A diagnostic's args, flattened as angzarr carries them (decision 14.37):
/// each by its name, a wrapped cause as its code under the arg's name and
/// each of its args under `<name>.<arg>`, a list of errors as one value
/// under its name, its errors in order in brackets (`[first at=3, then]`).
/// A coded error holds its own list typed instead
/// ([`Coded::from_diagnostic`]).
pub fn flat_args(diagnostic: &dyn Diagnostic) -> Vec<(String, String)> {
    let mut flat = Vec::new();
    for (name, arg) in diagnostic.args() {
        flatten_into(&mut flat, name, arg);
    }
    flat
}

/// The arg `name`, flattened onto `flat`.
fn flatten_into(flat: &mut Vec<(String, String)>, name: &str, arg: Arg) {
    match arg {
        Arg::Int(n) => flat.push((name.to_string(), n.to_string())),
        Arg::Uint(n) => flat.push((name.to_string(), n.to_string())),
        Arg::Str(s) => flat.push((name.to_string(), s)),
        Arg::Nested(cause) => flatten_cause(flat, name, cause.as_ref()),
        Arg::List(errors) => flat.push((name.to_string(), listed_text(&errors))),
    }
}

/// A wrapped cause under `name`: its code, then its args under `<name>.`.
fn flatten_cause(flat: &mut Vec<(String, String)>, name: &str, cause: &dyn Diagnostic) {
    flat.push((name.to_string(), cause.code().to_string()));
    flat.extend(
        flat_args(cause)
            .into_iter()
            .map(|(inner, value)| (format!("{name}.{inner}"), value)),
    );
}

/// The key, then its args, ` name=value` each, then the errors it lists,
/// each as it shows, in order, in brackets (` errors=[a x=1, b]`); never
/// English.
impl fmt::Display for Coded {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.key)?;
        self.args.iter().try_for_each(|(name, value)| {
            write!(f, " {name}={}", coded_diagnostic::quote(value))
        })?;
        if self.errors.is_empty() {
            return Ok(());
        }
        let each: Vec<String> = self.errors.iter().map(Coded::to_string).collect();
        write!(f, " errors=[{}]", each.join(", "))
    }
}

impl std::error::Error for Coded {}

/// This error as a key and args on the wire (types.proto's `Diagnostic`):
/// its args as text, then the errors it lists, if any, as its `errors`
/// list arm, every error in order (diagnostics.md §1).
impl From<&Coded> for angzarr_proto::v1::Diagnostic {
    fn from(coded: &Coded) -> Self {
        let mut wire =
            angzarr_proto::v1::Diagnostic::with_text_args(coded.key.clone(), coded.args.clone());
        if !coded.errors.is_empty() {
            wire.typed_args.push(angzarr_proto::v1::DiagnosticArg::list(
                "errors",
                coded.errors.iter().map(Into::into),
            ));
        }
        wire
    }
}

/// What answers as a [`Coded`]: a refusal or failure with a key, args and a
/// status of its own, however it is held (a store's error, an upcaster's, a
/// reads engine's). What a frontend maps to its transport's status, and
/// nothing else of it.
pub trait Refusal: fmt::Debug {
    /// This refusal as the coordinator answers it.
    fn coded(&self) -> Coded;
}

impl Refusal for Coded {
    fn coded(&self) -> Coded {
        self.clone()
    }
}

#[cfg(test)]
#[path = "coded.test.rs"]
mod tests;
