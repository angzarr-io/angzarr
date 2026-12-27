use angzarr_proto::google::rpc::Code;
use angzarr_proto::CodedError;
use prost::Message;
use tonic::Status;

use super::{from_status, to_status, unreached};

fn args<const N: usize>(pairs: [(&str, &str); N]) -> Vec<(String, String)> {
    pairs
        .into_iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect()
}

/// Every status an error may travel with: all of gRPC's but OK.
const CODES: [Code; 16] = [
    Code::Cancelled,
    Code::Unknown,
    Code::InvalidArgument,
    Code::DeadlineExceeded,
    Code::NotFound,
    Code::AlreadyExists,
    Code::PermissionDenied,
    Code::ResourceExhausted,
    Code::FailedPrecondition,
    Code::Aborted,
    Code::OutOfRange,
    Code::Unimplemented,
    Code::Internal,
    Code::Unavailable,
    Code::DataLoss,
    Code::Unauthenticated,
];

/// The bytes of a protobuf field holding `bytes`, its length under 128.
fn field(tag: u8, bytes: &[u8]) -> Vec<u8> {
    let length = u8::try_from(bytes.len())
        .ok()
        .filter(|length| *length < 128)
        .expect("a one-byte length");
    [&[tag << 3 | 2, length], bytes].concat()
}

/// `details` as a status carries them: a `google.rpc.Status` of `code` and
/// `message`, spelled out byte for byte, so these tests read and write what
/// any gRPC peer does and not what this crate says it does.
fn rpc_status(code: Code, message: &str, details: &[(&str, &[u8])]) -> Vec<u8> {
    let mut bytes = vec![0x08, code as u8];
    bytes.extend(field(2, message.as_bytes()));
    for (type_url, value) in details {
        bytes.extend(field(
            3,
            &[field(1, type_url.as_bytes()), field(2, value)].concat(),
        ));
    }
    bytes
}

/// A status another server sent: `details` under `code` and `message`.
fn sent(code: Code, message: &str, details: Vec<u8>) -> Status {
    Status::with_details(tonic::Code::from(code as i32), message, details.into())
}

const ERROR_INFO: &str = "type.googleapis.com/google.rpc.ErrorInfo";
const DIAGNOSTIC_LIST: &str = "type.googleapis.com/io.angzarr.v1.DiagnosticList";

/// An `ErrorInfo` of reason `K`, domain `angzarr.io` and metadata `{a: b}`.
fn error_info() -> Vec<u8> {
    let entry = [field(1, b"a"), field(2, b"b")].concat();
    [field(1, b"K"), field(2, b"angzarr.io"), field(3, &entry)].concat()
}

/// Why: a component answers the same error whether it is called in process
/// or over gRPC, so nothing of an error may be lost or changed on the way:
/// its status, its key, and its args, a flattened cause's and an empty one
/// among them.
#[test]
fn a_status_round_trips_its_code_reason_key_and_args_unchanged() {
    for code in CODES {
        let error = CodedError::new(
            code,
            "ANGZARR_REASON_HANDLER_UNAVAILABLE",
            args([
                ("aggregate", "player"),
                ("cause", "transport"),
                ("cause.ext_err_txt", "a \"quoted\" = text"),
                ("empty", ""),
            ]),
        );
        assert_eq!(from_status(&to_status(&error)), error);
        let bare = CodedError::new(code, "seat-taken", []);
        assert_eq!(from_status(&to_status(&bare)), bare);
    }
}

/// Why: a store's cascade is two failures, and a reader that got only the
/// first would not know that the rollback failed too. One listed error, and
/// an error that lists errors of its own, come back as they were sent.
#[test]
fn the_errors_an_error_lists_round_trip_in_order() {
    let error = |key: &str, at: &str| CodedError::new(Code::Aborted, key, args([("at", at)]));
    let inner = error("then", "4").with_errors([error("inner", "5")]);
    for errors in [vec![error("first", "3")], vec![error("first", "3"), inner]] {
        let cascade = error("outer", "2").with_errors(errors);
        assert_eq!(from_status(&to_status(&cascade)), cascade);
    }
}

/// Why: the wire shape is the spec's (diagnostics.md, section 1), and
/// clients in other languages read it. The key is the message; the details
/// are googleapis' `ErrorInfo`, then angzarr's `DiagnosticList` of the one
/// error.
#[test]
fn an_error_alone_is_the_specs_wire_form_byte_for_byte() {
    let status = to_status(&CodedError::new(Code::NotFound, "K", args([("a", "b")])));
    assert_eq!(status.code(), tonic::Code::NotFound);
    assert_eq!(status.message(), "K");
    let arg = [field(1, b"a"), field(2, b"b")].concat();
    let diagnostic = [field(1, b"K"), field(2, &arg)].concat();
    assert_eq!(
        status.details(),
        rpc_status(
            Code::NotFound,
            "K",
            &[
                (ERROR_INFO, &error_info()),
                (DIAGNOSTIC_LIST, &field(1, &diagnostic)),
            ],
        )
    );
}

/// Why: a caller told OK takes a failed call for done. An error under OK is
/// a bug in whoever made it, and the caller must still hear a failure.
#[test]
fn an_error_never_travels_as_ok() {
    let status = to_status(&CodedError::new(Code::Ok, "K", []));
    assert_eq!(status.code(), tonic::Code::Internal);
    assert_eq!(status.message(), "K");
}

/// Why: a server that is not angzarr's (a Python handler's uncaught
/// exception, a proxy) sends a status with no details. No one classified
/// it, so it is the spec's key for that, its status and its text kept as
/// the cause, where a person can read them: never a key made of the text.
#[test]
fn a_status_from_another_server_is_unclassified_with_its_code_and_text_the_cause() {
    let raised = "Exception calling application: KeyError('x')";
    for code in CODES {
        let error = from_status(&sent(code, raised, Vec::new()));
        assert_eq!(error.code, code, "the status is the server's own");
        assert_eq!(error.key, "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR");
        assert_eq!(
            error.args.into_iter().collect::<Vec<_>>(),
            args([("cause", code.as_str_name()), ("cause.ext_err_txt", raised),])
        );
        assert_eq!(error.errors, []);
    }
    let silent = from_status(&sent(Code::DataLoss, "", Vec::new()));
    assert_eq!(
        silent.args.into_iter().collect::<Vec<_>>(),
        args([("cause", "DATA_LOSS")]),
        "no text, no arg for it"
    );
}

/// Why: details are bytes from the network. Bytes that are no
/// `google.rpc.Status`, or whose `ErrorInfo` does not decode, hold no key
/// to trust, so the status is read as one with no details; it never panics
/// and never answers half an error.
#[test]
fn malformed_details_are_read_as_none() {
    let truncated = &error_info()[..4];
    for details in [
        vec![0xff; 3],
        rpc_status(Code::Internal, "text", &[(ERROR_INFO, truncated)]),
        rpc_status(Code::Internal, "text", &[("/google.rpc.Help", b"")]),
    ] {
        assert_eq!(
            from_status(&sent(Code::Internal, "text", details)),
            from_status(&sent(Code::Internal, "text", Vec::new())),
        );
    }
}

/// Why: a client that knows only googleapis sends the `ErrorInfo` alone,
/// and that is the whole error (diagnostics.md, section 1). A list that
/// does not decode costs its errors, never the key and args beside it.
#[test]
fn an_error_info_with_no_list_or_a_malformed_one_is_that_error_alone() {
    let expected = CodedError::new(Code::Aborted, "K", args([("a", "b")]));
    for details in [
        vec![(ERROR_INFO, error_info())],
        vec![
            (ERROR_INFO, error_info()),
            (DIAGNOSTIC_LIST, vec![0x0a, 0x7f]),
        ],
        // Another detail before it, and a type URL of another prefix.
        vec![
            ("/examples.TableFull", vec![8, 6]),
            ("/google.rpc.ErrorInfo", error_info()),
        ],
    ] {
        let details: Vec<(&str, &[u8])> = (details.iter())
            .map(|(url, value)| (*url, value.as_slice()))
            .collect();
        let status = sent(
            Code::Aborted,
            "never read: the key is the ErrorInfo's",
            rpc_status(Code::Aborted, "m", &details),
        );
        assert_eq!(from_status(&status), expected);
    }
}

/// Why: a `Diagnostic` on the wire may hold numbers and a nested cause,
/// typed, from a peer that keeps them so. An error's args are text, and
/// these are the text pairs the `ErrorInfo` beside them holds.
#[test]
fn a_lone_errors_typed_args_are_read_as_text() {
    use angzarr_proto::v1::{Diagnostic, DiagnosticArg, DiagnosticList};
    let cause = Diagnostic::with_text_args("io", args([("errno", "5")]));
    let item = Diagnostic {
        code: "K".to_string(),
        typed_args: vec![
            DiagnosticArg::text("a", "b"),
            DiagnosticArg::nested("cause", cause),
        ],
    };
    let list = DiagnosticList { items: vec![item] }.encode_to_vec();
    let status = sent(
        Code::Internal,
        "K",
        rpc_status(
            Code::Internal,
            "K",
            &[(ERROR_INFO, &error_info()), (DIAGNOSTIC_LIST, &list)],
        ),
    );
    assert_eq!(
        from_status(&status),
        CodedError::new(
            Code::Internal,
            "K",
            args([("a", "b"), ("cause", "io"), ("cause.errno", "5")])
        )
    );
}

/// Why: a call that the service never closed is worth sending again, and a
/// service's own answer is not to be taken for one, nor the reverse: whether the
/// service sent the status tells them apart, never its code
/// (handler-contract.md section 9). tonic has the transport's error as the
/// source of a status that it made up, and words of its own for an answer that
/// ended without one.
#[test]
fn a_status_no_server_sent_is_unreached_with_the_transports_text() {
    for made_up in [Code::Unknown, Code::Unavailable, Code::Internal] {
        let mut broken = Status::new(tonic::Code::from_i32(made_up as i32), "transport error");
        broken.set_source(std::sync::Arc::new(std::io::Error::other("reset by peer")));
        assert_eq!(unreached(&broken).as_deref(), Some("reset by peer"));
        let details = rpc_status(made_up, "K", &[(ERROR_INFO, &error_info())]);
        assert_eq!(unreached(&sent(made_up, "K", details)), None);
        let bare = Status::new(tonic::Code::from_i32(made_up as i32), "what");
        assert_eq!(unreached(&bare), None, "its own answer, of no reason");
    }
    for said in super::NO_CLOSE {
        let ended = Status::internal(said);
        assert_eq!(unreached(&ended).as_deref(), Some(said));
        let details = rpc_status(Code::Internal, said, &[(ERROR_INFO, &error_info())]);
        assert_eq!(unreached(&sent(Code::Internal, said, details)), None);
    }
}
