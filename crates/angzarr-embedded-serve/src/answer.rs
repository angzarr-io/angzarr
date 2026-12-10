//! A kernel failure as the edge answers it.

use angzarr_coordinator::angzarr_coordinator_base::{Code, Coded};
use angzarr_embedded::{KernelError, Recovery};

/// `error` as the edge answers it: a store's failure as the coordinators
/// answer every store error (an unknown edition NOT_FOUND, the store
/// unavailable `ANGZARR_REASON_STORE_UNAVAILABLE`); a failure the kernel
/// answers under a spec key ([`KernelError::as_coded`]) with that key, its
/// args and its status; any other with its own code and args, under the
/// status its recovery names (invalid INVALID_ARGUMENT, business
/// FAILED_PRECONDITION, retry UNAVAILABLE, a bug INTERNAL).
pub fn coded(error: &KernelError) -> Coded {
    if let KernelError::Store(store) = error {
        return Coded::from(store);
    }
    match error.as_coded() {
        Some(keyed) => Coded::new(
            Code::from_number(keyed.grpc as i32).unwrap_or(Code::Internal),
            keyed.code,
            keyed.extras,
        ),
        None => Coded::from_diagnostic(status_of(error.recovery()), error),
    }
}

/// The status a failure's `recovery` names.
pub(crate) fn status_of(recovery: Recovery) -> Code {
    match recovery {
        Recovery::Invalid => Code::InvalidArgument,
        Recovery::Business => Code::FailedPrecondition,
        Recovery::Retry => Code::Unavailable,
        Recovery::Bug => Code::Internal,
    }
}

#[cfg(test)]
#[path = "answer.test.rs"]
mod tests;
