//! [`by_recovery`]: the status of a failure with no key of the spec's.

use angzarr_ports::Recovery;

use crate::Code;

/// The status a failure's `recovery` names, for one that is neither a spec
/// key nor a store's ([`store`](crate::store)): an invalid input
/// INVALID_ARGUMENT, a business refusal FAILED_PRECONDITION, what a retry
/// may cure UNAVAILABLE, a bug INTERNAL.
pub fn by_recovery(recovery: Recovery) -> Code {
    match recovery {
        Recovery::Invalid => Code::InvalidArgument,
        Recovery::Business => Code::FailedPrecondition,
        Recovery::Retry => Code::Unavailable,
        Recovery::Bug => Code::Internal,
    }
}

#[cfg(test)]
#[path = "recovery.test.rs"]
mod tests;
