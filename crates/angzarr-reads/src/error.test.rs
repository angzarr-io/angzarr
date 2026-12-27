use angzarr_ports::StoreError;
use angzarr_proto::v1::AngzarrReason;

use super::*;
use crate::support::{cover, unavailable};

/// A refusal with args.
const TOO_LARGE: Invalid = Invalid::TooLarge {
    books: 2,
    pages: 3,
    max_pages: 2,
    max_bytes: 9,
};

fn malformed_stream() -> StoreError {
    StoreError::MalformedStream {
        stream: Box::new(cover("player", 1)),
    }
}

/// Every refusal of the request is INVALID_ARGUMENT but a unary read that
/// needs more than one book, which is RESOURCE_EXHAUSTED.
#[test]
fn each_refusal_has_its_status() {
    assert_eq!(TOO_LARGE.status(), Code::ResourceExhausted);
    for invalid in [
        Invalid::NoAggregate,
        Invalid::BadRoot,
        Invalid::UnknownEdition {
            edition: String::new(),
        },
        Invalid::NoTarget,
    ] {
        assert_eq!(invalid.status(), Code::InvalidArgument, "{invalid:?}");
    }
}

/// A refusal answers under its code as the key, its args as they are.
#[test]
fn an_invalid_request_is_coded_under_its_own_key_and_args() {
    let coded = ReadError::from(TOO_LARGE).coded();
    assert_eq!(coded.code, Code::ResourceExhausted);
    assert_eq!(coded.key, "angzarr-reads-too-large");
    assert_eq!(coded.args["books"], "2");

    let coded = ReadError::from(Invalid::NoAggregate).coded();
    assert_eq!(coded.key, "angzarr-reads-no-aggregate");
    assert!(coded.args.is_empty());
}

/// A store's failure and its malformed stream answer as the base answers
/// them; an upcaster's answers as it was given.
#[test]
fn a_stores_failure_and_an_upcasters_answer_as_the_base_answers_them() {
    let malformed = ReadError::from(malformed_stream()).coded();
    assert_eq!(malformed.code, Code::InvalidArgument);
    assert_eq!(malformed.key, "angzarr-ports-store-malformed-stream");

    let down = ReadError::from(unavailable()).coded();
    assert_eq!(down.code, Code::Unavailable);
    assert_eq!(down.key, AngzarrReason::StoreUnavailable.as_str_name());

    let upcaster = CodedError::spec(AngzarrReason::UpcasterUnavailable, []);
    assert_eq!(ReadError::from(upcaster.clone()).coded(), upcaster);
}

/// As a diagnostic: the code is the cause's, the args are its, and the
/// display is the code and args, never English.
#[test]
fn a_read_error_is_the_diagnostic_of_what_it_holds() {
    let invalid = ReadError::from(TOO_LARGE);
    assert_eq!(invalid.code(), "angzarr-reads-too-large");
    assert_eq!(
        invalid.to_string(),
        "angzarr-reads-too-large books=2 pages=3 max_pages=2 max_bytes=9"
    );

    let upcast = ReadError::from(CodedError::new(
        Code::Unavailable,
        "ANGZARR_REASON_UPCASTER_UNAVAILABLE",
        [("aggregate".to_string(), "player".to_string())],
    ));
    assert_eq!(upcast.code(), "ANGZARR_REASON_UPCASTER_UNAVAILABLE");
    assert_eq!(
        upcast.to_string(),
        "ANGZARR_REASON_UPCASTER_UNAVAILABLE aggregate=player"
    );

    let store = ReadError::from(malformed_stream());
    assert_eq!(store.code(), "angzarr-ports-store-malformed-stream");
    assert!(!store.args().is_empty());
    assert_eq!(Invalid::NoTarget.to_string(), "angzarr-reads-no-target");
}
