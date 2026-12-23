//! The edge's own refusals: a call to an operation the endpoint does not
//! implement (answered as a `CodedError`), an operation the caller is not
//! allowed (PERMISSION_DENIED), a credential that is not (or no longer)
//! good (UNAUTHENTICATED), and an input whose page has no provenance arm
//! (INVALID_ARGUMENT).

use std::fmt;

use angzarr_coordinator_base::{Code, CodedError, DiagnosticToWire};
use angzarr_proto::v1::{CommandBook, ReferenceBook};
use coded_diagnostic::{code, Arg, Diagnostic};

use crate::BodyKind;

/// The endpoint does not implement `operation` (`handle_async`,
/// `handle_sync`, `record`, `record_sync`, `end_edition`): UNIMPLEMENTED,
/// keyed, with the operation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Unimplemented {
    pub operation: &'static str,
}

impl Unimplemented {
    /// This refusal as the coordinator answers it.
    pub fn coded(&self) -> CodedError {
        CodedError::from_diagnostic(Code::Unimplemented, &self.to_wire())
    }
}

impl fmt::Display for Unimplemented {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for Unimplemented {
    fn code(&self) -> &str {
        code!("unimplemented")
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        vec![("operation", self.operation.into())]
    }
}

impl std::error::Error for Unimplemented {}

/// The caller is not allowed `operation` (an administration such as
/// `end_edition`, or a read such as `list_streams`): PERMISSION_DENIED,
/// keyed, with the operation (decision 14.143). The gate's real reason
/// goes to the audit sink; the caller learns only that the call is not
/// theirs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PermissionDenied {
    pub operation: &'static str,
}

impl PermissionDenied {
    /// This refusal as the coordinator answers it: PERMISSION_DENIED.
    pub fn coded(&self) -> CodedError {
        CodedError::from_diagnostic(Code::PermissionDenied, &self.to_wire())
    }
}

impl fmt::Display for PermissionDenied {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for PermissionDenied {
    fn code(&self) -> &str {
        code!("permission-denied")
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        vec![("operation", self.operation.into())]
    }
}

impl std::error::Error for PermissionDenied {}

/// The credential is missing, stale or revoked: shown to the caller as it
/// is, never answered as a hidden aggregate. It names nothing (no aggregate, no
/// arrival, no reach), so it gives a caller nothing to probe with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Unauthenticated;

impl Unauthenticated {
    /// This refusal as the coordinator answers it: UNAUTHENTICATED.
    pub fn coded(&self) -> CodedError {
        CodedError::from_diagnostic(Code::Unauthenticated, &self.to_wire())
    }
}

impl fmt::Display for Unauthenticated {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for Unauthenticated {
    fn code(&self) -> &str {
        code!("unauthenticated")
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        Vec::new()
    }
}

impl std::error::Error for Unauthenticated {}

/// An input whose page sets neither provenance arm, or has no page: a
/// command's (`client` or `produced`) or a fact's (`external` or
/// `produced`). Malformed, refused before anything else runs: INVALID_ARGUMENT
/// (pipeline.md §3; the owner's ruling Q10, C-1069), shown to the caller. The
/// spec declares no key for it, so it has the edge's own, with `input` the
/// body kind (`command` or `fact`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NoProvenance {
    pub input: BodyKind,
}

impl NoProvenance {
    /// This refusal as the coordinator answers it: INVALID_ARGUMENT.
    pub fn coded(&self) -> CodedError {
        CodedError::from_diagnostic(Code::InvalidArgument, &self.to_wire())
    }

    /// `book` refused when its page has no provenance arm.
    pub fn check_command(book: &CommandBook) -> Result<(), NoProvenance> {
        match book.page.as_ref().and_then(|page| page.provenance.as_ref()) {
            Some(_) => Ok(()),
            None => Err(NoProvenance {
                input: BodyKind::Command,
            }),
        }
    }

    /// `book` refused when its page has no provenance arm.
    pub fn check_fact(book: &ReferenceBook) -> Result<(), NoProvenance> {
        match book.page.as_ref().and_then(|page| page.provenance.as_ref()) {
            Some(_) => Ok(()),
            None => Err(NoProvenance {
                input: BodyKind::Fact,
            }),
        }
    }
}

impl fmt::Display for NoProvenance {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for NoProvenance {
    fn code(&self) -> &str {
        code!("no-provenance")
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        vec![("input", self.input.as_str().into())]
    }
}

impl std::error::Error for NoProvenance {}

/// One value of every error this module defines, for the catalog parity
/// test.
pub(crate) fn samples() -> Vec<Box<dyn Diagnostic>> {
    vec![
        Box::new(Unimplemented {
            operation: "handle_async",
        }),
        Box::new(Unauthenticated),
        Box::new(PermissionDenied {
            operation: "end_edition",
        }),
        Box::new(NoProvenance {
            input: BodyKind::Fact,
        }),
    ]
}

#[cfg(test)]
#[path = "refusal.test.rs"]
mod tests;
