use angzarr_proto::google::rpc::Code;

use super::*;

/// Why: a frontend takes any refusal; an error already coded answers as
/// itself, nothing of it re-coded or dropped.
#[test]
fn a_coded_error_answers_as_itself() {
    let coded = CodedError::new(Code::Unavailable, "K", [("a".to_string(), "1".to_string())])
        .with_errors([CodedError::new(Code::Aborted, "first", [])]);
    assert_eq!(Refusal::coded(&coded), coded);
}
