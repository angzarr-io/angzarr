//! A kernel failure as the edge answers it.

use angzarr_coordinator::angzarr_coordinator_base::{by_recovery, CodedError, DiagnosticToWire};
use angzarr_embedded::KernelError;

/// `error` as the edge answers it: as the kernel codes it
/// ([`KernelError::as_coded`]: a store's failure, by the coordinators' one
/// table, and a failure with a spec key); any other with its own code and
/// args, under the status its recovery names ([`by_recovery`]).
pub fn coded(error: &KernelError) -> CodedError {
    error.as_coded().unwrap_or_else(|| {
        CodedError::from_diagnostic(by_recovery(error.recovery()), &error.to_wire())
    })
}

#[cfg(test)]
#[path = "answer.test.rs"]
mod tests;
