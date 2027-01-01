//! [`by_recovery`]: the status of a failure with no key of the spec's; and
//! [`class`]: what a status answered means for a retry.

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

/// The four classes of error (decision 14.37), decided by gRPC status
/// alone, and by the coordinator itself (decision 14.42): a business
/// process answers a status and a key and never classifies.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Class {
    /// FAILED_PRECONDITION, INVALID_ARGUMENT, NOT_FOUND, ALREADY_EXISTS,
    /// OUT_OF_RANGE, PERMISSION_DENIED: a condition the input or the
    /// framework fails, final, never retried: answered to a waiting
    /// caller; an event handler's output refused so is never handed to its
    /// refusal callback. Never a typed refusal, which is an OK answer and
    /// no status at all (decision 14.124).
    BusinessFatal,
    /// ABORTED: re-read and re-decide. Returned at once to an outside
    /// caller; a policy step, whose caller is the kernel, is run again.
    BusinessImmediate,
    /// INTERNAL, UNKNOWN, DATA_LOSS, and UNIMPLEMENTED, which no wait writes: dead-lettered
    /// and alerted at once.
    BugFatal,
    /// Every other status (UNAVAILABLE, DEADLINE_EXCEEDED,
    /// RESOURCE_EXHAUSTED, UNAUTHENTICATED, CANCELLED, ...): retried under the
    /// capped backoff, a waiting caller's a few times, an event's until it is handled.
    BugRetryable,
}

/// The class of the gRPC status `code`, by its wire number.
pub fn class(code: i32) -> Class {
    match code {
        3 | 5 | 6 | 7 | 9 | 11 => Class::BusinessFatal,
        10 => Class::BusinessImmediate,
        2 | 12 | 13 | 15 => Class::BugFatal,
        _ => Class::BugRetryable,
    }
}

#[cfg(test)]
#[path = "recovery.test.rs"]
mod tests;
