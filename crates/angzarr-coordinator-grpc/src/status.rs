//! A failure as a `tonic::Status`: the status code of its [`Code`], the key
//! as the message, a `google.rpc.ErrorInfo` detail holding the key as its
//! reason and the args as its metadata (decision 14.37), then an
//! `io.angzarr.v1.DiagnosticList` detail holding its errors typed. A
//! business refusal is never a status: it is an OK answer (decision
//! 14.124).

use std::collections::BTreeMap;

use angzarr_coordinator_base::{Code, Coded, Refusal};
use angzarr_proto::v1::{Diagnostic, DiagnosticList};
use angzarr_proto::Any;
use prost::Message;
use tonic::codegen::Bytes;
use tonic::Status;

/// `google.rpc.ErrorInfo`, as googleapis defines it (field numbers and
/// types): why a request failed, in a form a program reads.
#[derive(Clone, PartialEq, Message)]
pub struct ErrorInfo {
    /// The key: `ANGZARR_REASON_...` or a crate's kebab-case code.
    #[prost(string, tag = "1")]
    pub reason: String,
    /// Where the key is defined: [`ERROR_DOMAIN`].
    #[prost(string, tag = "2")]
    pub domain: String,
    /// The args, a wrapped cause flattened as `cause` and `cause.<arg>`.
    #[prost(btree_map = "string, string", tag = "3")]
    pub metadata: BTreeMap<String, String>,
}

/// `google.rpc.Status`, the message a status's details travel in.
#[derive(Clone, PartialEq, Message)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
    #[prost(message, repeated, tag = "3")]
    details: Vec<Any>,
}

/// The `ErrorInfo.domain` of every key angzarr answers.
pub const ERROR_DOMAIN: &str = "angzarr.io";

/// The type URL of an `ErrorInfo` detail.
pub const ERROR_INFO_TYPE_URL: &str = "type.googleapis.com/google.rpc.ErrorInfo";

/// The type URL of a `DiagnosticList` detail: the errors a status answers,
/// typed.
pub const DIAGNOSTIC_LIST_TYPE_URL: &str = "type.googleapis.com/io.angzarr.v1.DiagnosticList";

/// tonic's code for a [`Code`]: the same wire number.
pub fn tonic_code(code: Code) -> tonic::Code {
    match code {
        Code::Unknown => tonic::Code::Unknown,
        Code::InvalidArgument => tonic::Code::InvalidArgument,
        Code::DeadlineExceeded => tonic::Code::DeadlineExceeded,
        Code::NotFound => tonic::Code::NotFound,
        Code::AlreadyExists => tonic::Code::AlreadyExists,
        Code::PermissionDenied => tonic::Code::PermissionDenied,
        Code::ResourceExhausted => tonic::Code::ResourceExhausted,
        Code::FailedPrecondition => tonic::Code::FailedPrecondition,
        Code::Aborted => tonic::Code::Aborted,
        Code::OutOfRange => tonic::Code::OutOfRange,
        Code::Unimplemented => tonic::Code::Unimplemented,
        Code::Internal => tonic::Code::Internal,
        Code::Unauthenticated => tonic::Code::Unauthenticated,
        Code::Unavailable => tonic::Code::Unavailable,
        Code::DataLoss => tonic::Code::DataLoss,
    }
}

/// A status of `code`, its message `coded`'s key, its details an
/// `ErrorInfo` of its key and args, then a `DiagnosticList` of its errors,
/// or of itself alone when it lists none.
fn with_details(code: tonic::Code, coded: &Coded) -> Status {
    let info = error_info_of(&coded.key, coded.args.clone());
    let items = match coded.errors.as_slice() {
        [] => vec![Diagnostic::from(coded)],
        errors => errors.iter().map(Diagnostic::from).collect(),
    };
    let details = RpcStatus {
        code: code as i32,
        message: coded.status_message().to_string(),
        details: vec![
            Any {
                type_url: ERROR_INFO_TYPE_URL.to_string(),
                value: info.encode_to_vec().into(),
            },
            Any {
                type_url: DIAGNOSTIC_LIST_TYPE_URL.to_string(),
                value: DiagnosticList { items }.encode_to_vec().into(),
            },
        ],
    };
    Status::with_details(
        code,
        coded.status_message(),
        Bytes::from(details.encode_to_vec()),
    )
}

/// An `ErrorInfo` of `key` and `metadata`, in angzarr's domain.
fn error_info_of(key: &str, metadata: BTreeMap<String, String>) -> ErrorInfo {
    ErrorInfo {
        reason: key.to_string(),
        domain: ERROR_DOMAIN.to_string(),
        metadata,
    }
}

/// `coded` as the status it answers: its code, its key as the message, one
/// `ErrorInfo` with its key and args, and a `DiagnosticList` of the errors
/// it lists ([`Coded::errors`]), typed, in the order they happened, or of
/// itself alone when it lists none: `ErrorInfo`'s metadata is a flat map
/// we do not own, so the errors travel in angzarr's own detail beside it.
/// A business refusal is never one: it is an OK answer's refused arm
/// (decision 14.124).
pub fn status(coded: &Coded) -> Status {
    with_details(tonic_code(coded.code), coded)
}

/// Whatever answers as a [`Coded`], as the status it answers.
pub fn status_of(refusal: &dyn Refusal) -> Status {
    status(&refusal.coded())
}

/// UNAUTHENTICATED under `key`, with `args`: a credential that is missing,
/// stale, revoked or malformed. Not a [`Code`] of a refusal (a refusal is
/// never unauthenticated), so it has its own constructor.
pub fn unauthenticated(key: &str, args: impl IntoIterator<Item = (String, String)>) -> Status {
    let coded = Coded::new(Code::Unknown, key, args);
    with_details(tonic::Code::Unauthenticated, &coded)
}

/// The `ErrorInfo` a status carries, if it carries one.
pub fn error_info(status: &Status) -> Option<ErrorInfo> {
    let details = RpcStatus::decode(status.details()).ok()?;
    let any = details
        .details
        .into_iter()
        .find(|any| any.type_url == ERROR_INFO_TYPE_URL)?;
    ErrorInfo::decode(any.value).ok()
}

#[cfg(test)]
#[path = "status.test.rs"]
mod tests;
