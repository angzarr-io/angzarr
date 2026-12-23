//! A failure as a `tonic::Status` (angzarr-proto-status's): its code, its
//! key as the message, its key and args as an `ErrorInfo`, and its errors
//! typed. A business refusal is never a status: it is an OK answer
//! (decision 14.124).

use angzarr_coordinator_base::Refusal;
use angzarr_proto_status::to_status;
use tonic::Status;

/// Whatever answers as a [`CodedError`](angzarr_coordinator_base::CodedError),
/// as the status it answers.
pub fn status_of(refusal: &dyn Refusal) -> Status {
    to_status(&refusal.coded())
}

#[cfg(test)]
#[path = "status.test.rs"]
mod tests;
