//! How much of an error is cut. That what is left arrives over a connection
//! is angzarr-embedded-serve's `large_errors.test.rs`.

use angzarr_proto::google::rpc::Code;
use angzarr_proto::CodedError;
use tonic::codegen::http::HeaderMap;
use tonic::Status;

use super::{fits, shortened, HEADERS, OTHERS};
use crate::{from_status, to_status};

fn error<const N: usize>(args: [(&str, usize); N]) -> CodedError {
    let args = args.map(|(name, size)| (name.to_string(), "x".repeat(size)));
    CodedError::new(Code::Internal, "ledger-write-failed", args)
}

/// What `status`'s headers count for at the client, as tonic writes them.
fn counted(status: &Status) -> usize {
    let mut headers = HeaderMap::new();
    status.add_header(&mut headers).expect("a status");
    let size = |(name, value): (
        &tonic::codegen::http::HeaderName,
        &tonic::codegen::http::HeaderValue,
    )| { name.as_str().len() + value.len() + 32 };
    headers.iter().map(size).sum()
}

/// Why: a status over the limit is lost, and one cut further than it need
/// be loses text for nothing. An error of every size near the limit fits,
/// one that fits whole is not cut, and one that is cut fills its room.
#[test]
fn a_status_fits_its_headers_and_fills_them_when_cut() {
    let room = HEADERS - OTHERS;
    for size in (0..12 * 1024).step_by(97) {
        let sent = error([("ext_err_txt", size), ("path", 40)]);
        let status = to_status(&sent);
        let counted = counted(&status);
        // `grpc-status`, which is among the others.
        assert!(counted <= room + 45, "{size}: {counted}");
        let whole = from_status(&status) == sent;
        assert!(whole || counted > room - 128, "{size}: {counted}");
    }
}

/// Why: "the longest": two long texts are cut to one length, and one shorter
/// than that is whole.
#[test]
fn the_longest_args_are_cut_to_one_length() {
    let sent = error([("a", 9000), ("b", 5000), ("c", 700)]);
    let got = from_status(&to_status(&sent));
    assert_eq!(got.args["a"].len(), got.args["b"].len());
    assert!(got.args["a"].len() > 700);
    assert_eq!(got.args["c"], sent.args["c"]);
}

/// Why: an error is answered on by each service it passes. A second cut
/// would eat into what the first left, hop by hop.
#[test]
fn an_error_cut_once_is_passed_on_as_it_is() {
    let got = from_status(&to_status(&error([("ext_err_txt", 64 * 1024)])));
    assert_eq!(from_status(&to_status(&got)), got);
}

/// Why: a caller decides on the class and the key. When no cut makes the
/// args fit, for the number of them, those two still arrive.
#[test]
fn an_error_of_too_many_args_arrives_as_its_key() {
    let args = (0..2000).map(|n| (format!("field-{n}"), "x".to_string()));
    let sent = CodedError::new(Code::NotFound, "ledger-unknown", args);
    let status = to_status(&sent);
    assert!(fits(&status));
    let alone = CodedError::new(Code::NotFound, "ledger-unknown", []);
    assert_eq!(from_status(&status), alone);
}

/// Why: a cut inside a character is no text at all.
#[test]
fn a_cut_falls_between_characters() {
    let text = "\u{20ac}\u{20ac}\u{20ac}\u{20ac}";
    assert_eq!(shortened(text, 12), text);
    assert_eq!(shortened(text, 11), "\u{20ac}\u{20ac}[...]");
    assert_eq!(shortened(text, 10), "\u{20ac}[...]");
    assert_eq!(shortened(text, 5), "[...]");
}
