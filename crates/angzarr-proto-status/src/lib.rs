//! A coded error to and from a gRPC status.

use angzarr_proto::CodedError;
use tonic::Status;

/// `error` as the gRPC status it travels as.
pub fn to_status(_error: &CodedError) -> Status {
    unimplemented!()
}

/// The error `status` is.
pub fn from_status(_status: &Status) -> CodedError {
    unimplemented!()
}

#[cfg(test)]
#[path = "lib.test.rs"]
mod tests;
