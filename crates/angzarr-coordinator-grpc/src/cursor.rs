//! [`BadCursor`]: an aggregate subscription's cursor that is malformed.

use std::fmt;

use angzarr_coordinator_base::{Code, CodedError, DiagnosticToWire, Refusal};
use coded_diagnostic::{code, Arg, Diagnostic};

/// An `AggregateFrom` that is malformed: INVALID_ARGUMENT under this crate's
/// key (the reads engine's own keys cover the aggregate and the edition).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum BadCursor {
    /// A cursor's cover is not a whole stream of the subscription's aggregate
    /// on its timeline.
    Foreign,
    /// Two cursors for one stream.
    Repeated,
}

impl BadCursor {
    fn as_str(&self) -> &'static str {
        match self {
            BadCursor::Foreign => "foreign",
            BadCursor::Repeated => "repeated",
        }
    }
}

impl fmt::Display for BadCursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for BadCursor {
    fn code(&self) -> &str {
        code!("subscribe-bad-cursor")
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        vec![("problem", self.as_str().into())]
    }
}

impl std::error::Error for BadCursor {}

impl Refusal for BadCursor {
    fn coded(&self) -> CodedError {
        CodedError::from_diagnostic(Code::InvalidArgument, &self.to_wire())
    }
}

/// One of each, for the catalog parity test.
pub(crate) fn samples() -> Vec<BadCursor> {
    vec![BadCursor::Foreign, BadCursor::Repeated]
}

#[cfg(test)]
#[path = "cursor.test.rs"]
mod tests;
