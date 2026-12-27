//! Why a wire message is not a valid aggregate value: what a generated
//! conversion from a prost message to its domain type returns
//! (`angzarr_build`, backlog CR-4). The payload or snapshot it came from is
//! then refused as [`PayloadError::Invalid`](super::PayloadError).

use std::fmt;

use coded_diagnostic::{code, Arg, Diagnostic};

/// A field of a decoded message that its domain type cannot hold.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum WireError {
    /// A field the domain type requires is absent: a message field, which
    /// the domain layer holds without an `Option`.
    Missing {
        message: &'static str,
        field: &'static str,
    },
    /// An enum field holds a value the aggregate does not define. The zero
    /// value is one: `*_UNSPECIFIED` is the wire's absence, never an aggregate
    /// value.
    UnknownEnum {
        message: &'static str,
        field: &'static str,
        value: i32,
    },
    /// An instant or a duration that is none, its nanoseconds out of range or,
    /// a duration's, of the other sign; or an instant past what jiff holds, the
    /// last day or so of the year 9999.
    NotATime {
        message: &'static str,
        field: &'static str,
    },
}

impl fmt::Display for WireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for WireError {
    fn code(&self) -> &str {
        match self {
            WireError::Missing { .. } => code!("wire-missing"),
            WireError::UnknownEnum { .. } => code!("wire-unknown-enum"),
            WireError::NotATime { .. } => code!("wire-not-a-time"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match self {
            WireError::Missing { message, field } | WireError::NotATime { message, field } => {
                vec![("message", (*message).into()), ("field", (*field).into())]
            }
            WireError::UnknownEnum {
                message,
                field,
                value,
            } => vec![
                ("message", (*message).into()),
                ("field", (*field).into()),
                ("value", (*value).into()),
            ],
        }
    }
}
