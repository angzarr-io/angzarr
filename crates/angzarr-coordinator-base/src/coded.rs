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
/// `cause.<arg>`, a list of errors as its length (`errors=[2]`). `listed`
/// are the errors each such list holds, by its name, in order, each coded
/// as it is alone: on gRPC each travels as its own `ErrorInfo`, after this
/// one's, never encoded inside one map; in a wire `Diagnostic` a list is
/// its list arm. `code` is the status it travels with. This is the
/// router's `CodedError` without tonic. It is never a business refusal: a
/// refusal is an OK answer ([`Answer::Refused`](crate::Answer::Refused)).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Coded {
    pub code: Code,
    pub key: String,
    pub args: BTreeMap<String, String>,
    /// The errors each list arg holds, by the arg's name (`errors`), in
    /// order, each coded as it is alone.
    pub listed: Vec<(String, Vec<Coded>)>,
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
            listed: Vec::new(),
        }
    }

    /// This with the list arg `name` holding `errors`, in order.
    pub fn with_listed(
        mut self,
        name: impl Into<String>,
        errors: impl IntoIterator<Item = Coded>,
    ) -> Coded {
        self.listed
            .push((name.into(), errors.into_iter().collect()));
        self
    }

    /// This, then each listed error (its own listed after it), in the
    /// order the errors happened: one `ErrorInfo` each.
    pub fn each(&self) -> Vec<&Coded> {
        std::iter::once(self)
            .chain((self.listed.iter()).flat_map(|(_, errors)| errors.iter().flat_map(Coded::each)))
            .collect()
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
    /// ([`flat_args`]) but a list of errors, which is its length there and
    /// each of its errors [`listed`](Coded::listed), coded the same way.
    pub fn from_diagnostic(code: Code, diagnostic: &dyn Diagnostic) -> Coded {
        let mut listed = Vec::new();
        let mut flat = Vec::new();
        for (name, arg) in diagnostic.args() {
            match arg {
                Arg::List(errors) => {
                    flat.push((name.to_string(), list_length(&errors)));
                    let each = errors.iter().map(|e| Coded::from_diagnostic(code, &**e));
                    listed.push((name.to_string(), each.collect()));
                }
                arg => flatten_into(&mut flat, name, arg),
            }
        }
        let mut coded = Coded::new(code, diagnostic.code(), flat);
        coded.listed = listed;
        coded
    }
}

/// A list's length as its flat value: `[2]`, as `coded_diagnostic::display`
/// writes it.
fn list_length(errors: &[Box<dyn Diagnostic>]) -> String {
    format!("[{}]", errors.len())
}

/// A diagnostic's args, flattened as angzarr carries them (decision 14.37):
/// each by its name, a wrapped cause as its code under the arg's name and
/// each of its args under `<name>.<arg>`, a list of errors as its length
/// under its name (`[2]`) and each error as a wrapped cause under
/// `<name>.<index>`, so a flat map keeps every error apart (a log line,
/// `coded_diagnostic::display`, brackets the list instead). A
/// transport with a standard item per error carries a list as several of
/// them instead ([`Coded::from_diagnostic`]).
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
        Arg::List(errors) => {
            flat.push((name.to_string(), list_length(&errors)));
            for (i, error) in errors.iter().enumerate() {
                flatten_cause(flat, &format!("{name}.{i}"), &**error);
            }
        }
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

/// The key, then its args, ` name=value` each; never English.
impl fmt::Display for Coded {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.key)?;
        self.args
            .iter()
            .try_for_each(|(name, value)| write!(f, " {name}={}", coded_diagnostic::quote(value)))
    }
}

impl std::error::Error for Coded {}

/// This error as a key and args on the wire (types.proto's `Diagnostic`):
/// its args as text, but a list's length, then each list its list arm under
/// its name, every error in order (diagnostics.md §1).
impl From<&Coded> for angzarr_proto::v1::Diagnostic {
    fn from(coded: &Coded) -> Self {
        let is_list = |name: &String| coded.listed.iter().any(|(list, _)| list == name);
        let text = (coded.args.iter()).filter(|(name, _)| !is_list(name));
        let mut wire = angzarr_proto::v1::Diagnostic::with_text_args(
            coded.key.clone(),
            text.map(|(name, value)| (name.clone(), value.clone())),
        );
        wire.typed_args
            .extend(coded.listed.iter().map(|(name, errors)| {
                angzarr_proto::v1::DiagnosticArg::list(name.clone(), errors.iter().map(Into::into))
            }));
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
