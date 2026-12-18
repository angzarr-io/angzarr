use angzarr_coordinator_base::Refusal;
use prost::Message;

use super::*;

fn coded() -> Coded {
    Coded::new(
        Code::FailedPrecondition,
        "ANGZARR_REASON_SEQUENCE_MISMATCH",
        [
            ("aggregate".to_string(), "player".to_string()),
            ("cause.errno".to_string(), "111".to_string()),
        ],
    )
}

/// A refusal travels as a status of its code, its key as the message, and
/// an `ErrorInfo` detail with the key as reason, angzarr's domain, and the
/// args as metadata.
#[test]
fn a_refusal_is_a_status_with_errorinfo_reason_and_args() {
    let status = status(&coded());
    assert_eq!(status.code(), tonic::Code::FailedPrecondition);
    assert_eq!(status.message(), "ANGZARR_REASON_SEQUENCE_MISMATCH");
    let info = error_info(&status).expect("an ErrorInfo detail");
    assert_eq!(info.reason, "ANGZARR_REASON_SEQUENCE_MISMATCH");
    assert_eq!(info.domain, "angzarr.io");
    assert_eq!(
        info.metadata.into_iter().collect::<Vec<_>>(),
        [
            ("aggregate".to_string(), "player".to_string()),
            ("cause.errno".to_string(), "111".to_string()),
        ]
    );
}

/// The detail is googleapis' own wire form, spelled out byte for byte: a
/// `google.rpc.Status` (code, message, one `Any` of `ErrorInfo`) in the
/// status's details, so any gRPC client reads it.
#[test]
fn the_detail_is_the_googleapis_wire_form() {
    let status = status(&Coded::new(
        Code::NotFound,
        "K",
        [("a".to_string(), "b".to_string())],
    ));
    // ErrorInfo: reason "K" (1), domain "angzarr.io" (2), metadata {a: b} (3).
    let mut info = vec![0x0A, 1, b'K', 0x12, 10];
    info.extend_from_slice(b"angzarr.io");
    info.extend_from_slice(&[0x1A, 6, 0x0A, 1, b'a', 0x12, 1, b'b']);
    // Any: type_url (1), value (2).
    let url = b"type.googleapis.com/google.rpc.ErrorInfo";
    let mut any = vec![0x0A, url.len() as u8];
    any.extend_from_slice(url);
    any.extend_from_slice(&[0x12, info.len() as u8]);
    any.extend_from_slice(&info);
    // DiagnosticList: items (1) of one Diagnostic, code "K" (1) and a text
    // arg (2) of name "a" (1) and text "b" (2).
    let diagnostic = [0x0A, 1, b'K', 0x12, 6, 0x0A, 1, b'a', 0x12, 1, b'b'];
    let mut list = vec![0x0A, diagnostic.len() as u8];
    list.extend_from_slice(&diagnostic);
    let url = b"type.googleapis.com/io.angzarr.v1.DiagnosticList";
    let mut listed = vec![0x0A, url.len() as u8];
    listed.extend_from_slice(url);
    listed.extend_from_slice(&[0x12, list.len() as u8]);
    listed.extend_from_slice(&list);
    // Status: code 5 (1), message "K" (2), details (3): the ErrorInfo, then
    // the DiagnosticList.
    let mut expected = vec![0x08, 5, 0x12, 1, b'K', 0x1A, any.len() as u8];
    expected.extend_from_slice(&any);
    expected.extend_from_slice(&[0x1A, listed.len() as u8]);
    expected.extend_from_slice(&listed);
    assert_eq!(status.details(), expected.as_slice());
}

/// The status code is the refusal's, number for number, for every one of
/// the fourteen.
#[test]
fn every_code_maps_to_the_grpc_code_of_its_number() {
    for code in Code::ALL {
        let mapped = tonic_code(code);
        assert_eq!(mapped as i32, code.number(), "{code:?}");
        assert_eq!(status(&Coded::new(code, "K", [])).code(), mapped);
    }
}

#[derive(Debug)]
struct Failing;

impl Refusal for Failing {
    fn coded(&self) -> Coded {
        Coded::new(Code::Unavailable, "annals-store-down", [])
    }
}

/// Anything that answers as a `Coded` is mapped as it answers.
#[test]
fn a_refusal_trait_object_is_mapped_through_its_coded() {
    let status = status_of(&Failing);
    assert_eq!(status.code(), tonic::Code::Unavailable);
    assert_eq!(status.message(), "annals-store-down");
    assert_eq!(error_info(&status).unwrap().reason, "annals-store-down");
}

#[test]
fn unauthenticated_is_grpc_unauthenticated() {
    let status = unauthenticated("auth-revoked", [("run".to_string(), "r1".to_string())]);
    assert_eq!(status.code(), tonic::Code::Unauthenticated);
    assert_eq!(status.message(), "auth-revoked");
    let info = error_info(&status).unwrap();
    assert_eq!(info.reason, "auth-revoked");
    assert_eq!(info.metadata.get("run").map(String::as_str), Some("r1"));
}

/// A status that carries no detail, or one that is not an `ErrorInfo`, has
/// none to read.
#[test]
fn a_status_without_an_errorinfo_has_none() {
    assert_eq!(error_info(&tonic::Status::internal("x")), None);
    let other = RpcStatus {
        code: 3,
        message: "x".to_string(),
        details: vec![Any {
            type_url: "type.googleapis.com/google.rpc.Help".to_string(),
            value: Default::default(),
        }],
    };
    let status = tonic::Status::with_details(
        tonic::Code::InvalidArgument,
        "x",
        Bytes::from(other.encode_to_vec()),
    );
    assert_eq!(error_info(&status), None);
}

/// The detail's list, decoded: each error's code and text args.
fn listed(status: &tonic::Status) -> Vec<(String, Vec<(String, String)>)> {
    let details = RpcStatus::decode(status.details()).expect("a google.rpc.Status");
    let any = (details.details.into_iter())
        .find(|any| any.type_url == DIAGNOSTIC_LIST_TYPE_URL)
        .expect("a DiagnosticList detail");
    let list = angzarr_proto::v1::DiagnosticList::decode(any.value).expect("a DiagnosticList");
    (list.items.into_iter())
        .map(|item| {
            let args = item.flat_args();
            (item.code, args)
        })
        .collect()
}

/// Why: every failure status carries its errors typed, so a reader of the
/// detail reads any status the one way: one `ErrorInfo` (a client reading
/// googleapis' item alone still reads the error answered), then a
/// `DiagnosticList` of the one error, itself, when it lists none. A typed
/// refusal is an OK answer's refused arm (decision 14.124), never a
/// status detail.
#[test]
fn a_status_carries_one_error_info_then_its_error_as_a_list_of_one() {
    let coded = Coded::new(
        Code::Aborted,
        "ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH",
        [("at".to_string(), "3".to_string())],
    );
    let status = status(&coded);
    let details = RpcStatus::decode(status.details()).unwrap().details;
    let urls: Vec<&str> = details.iter().map(|any| any.type_url.as_str()).collect();
    assert_eq!(urls, [ERROR_INFO_TYPE_URL, DIAGNOSTIC_LIST_TYPE_URL]);
    assert_eq!(
        listed(&status),
        [(
            "ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH".to_string(),
            vec![("at".to_string(), "3".to_string())]
        )]
    );
}

/// Why: a failure whose cleanup failed too (a store's cascade) is every
/// error: the status carries its key in the one `ErrorInfo`, and each
/// error, typed, in the order they happened, in its `DiagnosticList`, so
/// a remote reader gets the whole cascade, and no `ErrorInfo` holds a
/// count or indexed text.
#[test]
fn a_listing_errors_status_carries_each_error_in_its_list_in_order() {
    let cascade = Coded::new(Code::Aborted, "outer", []).with_errors([
        Coded::new(
            Code::Aborted,
            "first",
            [("at".to_string(), "3".to_string())],
        ),
        Coded::new(Code::Aborted, "then", []),
    ]);
    let status = status(&cascade);
    assert_eq!(status.code(), tonic::Code::Aborted);
    assert_eq!(status.message(), "outer");
    let details = RpcStatus::decode(status.details()).unwrap().details;
    let infos = (details.iter()).filter(|any| any.type_url == ERROR_INFO_TYPE_URL);
    assert_eq!(infos.count(), 1, "one ErrorInfo");
    let info = error_info(&status).expect("an ErrorInfo");
    assert_eq!(info.reason, "outer");
    assert!(info.metadata.is_empty(), "{:?}", info.metadata);
    assert_eq!(
        listed(&status),
        [
            (
                "first".to_string(),
                vec![("at".to_string(), "3".to_string())]
            ),
            ("then".to_string(), vec![]),
        ]
    );
}
