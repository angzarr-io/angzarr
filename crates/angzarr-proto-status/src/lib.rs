//! A coded error to and from a gRPC status, the one place it is written.
//!
//! On a status (docs/design/diagnostics.md, section 1; decision 14.37) an
//! error's code is the status code and its key the message. The details are
//! a `google.rpc.ErrorInfo` with the key as its reason and the args as its
//! metadata, then an `io.angzarr.v1.DiagnosticList` of the errors it lists,
//! typed, in the order they happened, or of itself alone when it lists none:
//! `ErrorInfo`'s metadata is a flat map that is not angzarr's, so the errors
//! travel in angzarr's own detail beside it. A business refusal is never a
//! status: it is an OK answer (decision 14.124).
//!
//! [`to_status`] then [`from_status`] is the same error, but for two things
//! the wire has no place for: the status of each error it lists (each comes
//! back under the status that carried it), and an error that lists one error
//! of its own key, which is that one error.
//!
//! Two sizes bound what crosses, and neither bounds a call in this process:
//!
//! - **an error** travels in the response's headers, whose size every client
//!   bounds and refuses the whole response past: its caller would have the
//!   transport's failure in its place, with no key and under another class.
//!   So [`to_status`] makes it fit the least any client takes by default
//!   (8 KiB): its longest args, and the listed errors', are cut at a
//!   character, each marked `[...]` where it ends, until it does. The code,
//!   the key and every other arg arrive as they are. This is the outermost
//!   layer: a third party's text (`ext_err_txt`) is verbatim everywhere
//!   inside, and adapted here to what carries it;
//! - **a message** past 4 MiB, tonic's default, is refused OUT_OF_RANGE by the
//!   end that is sent it. Whoever makes the tonic client that the generated
//!   client is handed, or the tonic server, lifts it there
//!   (`max_decoding_message_size`): between angzarr's own processes it is lifted
//!   at both ends, for an event may be larger.
//!
//! [`call`] is what the generated gRPC client and server of every service's
//! trait (angzarr-proto's `build_services.rs`) do around that conversion.

pub mod call;
mod fit;

use std::collections::BTreeMap;

use angzarr_proto::google::rpc::Code;
use angzarr_proto::v1::{reason_args, DiagnosticList};
use angzarr_proto::{Any, CodedError};
use prost::{Message, Name};
use tonic::codegen::Bytes;
use tonic::Status;

/// `google.rpc.ErrorInfo`, as googleapis defines it (field numbers and
/// types): why a request failed, in a form a program reads. Its metadata is
/// ordered, so an error has one encoding.
#[derive(Clone, PartialEq, Message)]
struct ErrorInfo {
    /// The key.
    #[prost(string, tag = "1")]
    reason: String,
    /// Where the key is defined: [`ERROR_DOMAIN`].
    #[prost(string, tag = "2")]
    domain: String,
    /// The args, a wrapped cause flattened as `cause` and `cause.<arg>`.
    #[prost(btree_map = "string, string", tag = "3")]
    metadata: BTreeMap<String, String>,
}

impl Name for ErrorInfo {
    const NAME: &'static str = "ErrorInfo";
    const PACKAGE: &'static str = "google.rpc";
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
const ERROR_DOMAIN: &str = "angzarr.io";

/// `error` as the gRPC status it travels as (the module's docs). A status is
/// never OK: an error under `Ok` is the bug of whoever made it, INTERNAL. One
/// too large for its caller to be sure to receive has its longest args cut.
pub fn to_status(error: &CodedError) -> Status {
    let whole = whole_status(error);
    match fit::fits(&whole) {
        true => whole,
        false => fit::cut_to_fit(error),
    }
}

/// `error` as its status, whatever its size.
fn whole_status(error: &CodedError) -> Status {
    let code = match error.code {
        Code::Ok => Code::Internal,
        code => code,
    };
    let info = ErrorInfo {
        reason: error.key.clone(),
        domain: ERROR_DOMAIN.to_string(),
        metadata: error.args.clone(),
    };
    let items = match error.errors.as_slice() {
        [] => vec![error.diagnostic()],
        errors => errors.iter().map(CodedError::diagnostic).collect(),
    };
    let details = RpcStatus {
        code: code as i32,
        message: error.key.clone(),
        details: vec![detail(&info), detail(&DiagnosticList { items })],
    };
    Status::with_details(
        tonic::Code::from(code as i32),
        error.key.as_str(),
        Bytes::from(details.encode_to_vec()),
    )
}

/// The error `status` is, whoever sent it:
///
/// - with an `ErrorInfo`, its reason and metadata, and the errors of the
///   `DiagnosticList` beside it. The status's message is not read: the key
///   and args are what crosses;
/// - with none, or details that do not decode, a failure no one classified
///   (a Python server's uncaught exception):
///   `ANGZARR_REASON_UNHANDLED_HANDLER_ERROR`, its `cause` the status code's
///   name, and the message, a third party's own text, verbatim as the
///   cause's `ext_err_txt`.
///
/// Its code is the status's own either way.
pub fn from_status(status: &Status) -> CodedError {
    let code = code_of(status);
    let details = details_of(status);
    match read::<ErrorInfo>(&details) {
        Some(info) => keyed(code, info, read::<DiagnosticList>(&details)),
        None => unclassified(code, status.message()),
    }
}

/// What tonic's client says, with no source, of an answer that ended without
/// the server's own status: it stopped, or stopped partway through a message.
const NO_CLOSE: [&str; 3] = [
    "protocol error: missing grpc-status trailer",
    "grpc-status header missing",
    "Unexpected EOF decoding stream",
];

/// The transport's own text, when `status` is one that no server sent: the
/// call failed on the way (the connection refused or reset, the server gone
/// mid-call), whatever code tonic makes up for it. tonic keeps the
/// transport's error as its source, which no status that a server sent has,
/// and has words of its own for an answer that ended without a status
/// ([`NO_CLOSE`]). `None` for a status that a server answered.
pub fn unreached(status: &Status) -> Option<String> {
    if let Some(source) = std::error::Error::source(status) {
        return Some(source.to_string());
    }
    let no_close = NO_CLOSE
        .iter()
        .any(|said| status.message().starts_with(said));
    (no_close && details_of(status).is_empty()).then(|| status.message().to_string())
}

/// `message` as a detail, under the type URL googleapis packs one with.
fn detail<M: Name>(message: &M) -> Any {
    Any {
        type_url: format!("type.googleapis.com/{}", M::full_name()),
        value: message.encode_to_vec().into(),
    }
}

/// tonic's code as the wire's: the same number.
fn code_of(status: &Status) -> Code {
    Code::try_from(status.code() as i32).unwrap_or(Code::Unknown)
}

/// The details `status` carries: none when it has none, or bytes that are no
/// `google.rpc.Status`.
fn details_of(status: &Status) -> Vec<Any> {
    RpcStatus::decode(status.details())
        .map(|rpc| rpc.details)
        .unwrap_or_default()
}

/// The first `M` among `details`, whatever its type URL's prefix, if it
/// decodes.
fn read<M: Name + Default>(details: &[Any]) -> Option<M> {
    let name = M::full_name();
    let named = |any: &&Any| any.type_url.rsplit('/').next() == Some(name.as_str());
    let any = details.iter().find(named)?;
    M::decode(any.value.clone()).ok()
}

/// A classified status's error. A list of one error under the reason is the
/// error itself, read from its item; any other list is the errors the reason
/// lists, in order. A status with no list is its `ErrorInfo` alone.
fn keyed(code: Code, info: ErrorInfo, list: Option<DiagnosticList>) -> CodedError {
    let items = list.map(|list| list.items).unwrap_or_default();
    match items.as_slice() {
        [item] if item.code == info.reason => CodedError::from_diagnostic(code, item),
        items => CodedError::new(code, info.reason, info.metadata)
            .with_errors((items.iter()).map(|item| CodedError::from_diagnostic(code, item))),
    }
}

/// The error of a status that carries no key.
fn unclassified(code: Code, message: &str) -> CodedError {
    let text =
        (!message.is_empty()).then(|| (reason_args::EXT_ERR_TXT.to_string(), message.to_string()));
    CodedError {
        code,
        ..CodedError::bug(code.as_str_name(), text)
    }
}

#[cfg(test)]
#[path = "lib.test.rs"]
mod tests;
