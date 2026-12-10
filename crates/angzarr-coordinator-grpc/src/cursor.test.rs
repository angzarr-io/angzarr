use super::*;

/// A malformed cursor is INVALID_ARGUMENT under this crate's key, naming
/// what is wrong with it (C-0830): the caller's to fix, never retried.
#[test]
fn a_bad_cursor_is_invalid_argument_naming_its_problem() {
    for (bad, problem) in [
        (BadCursor::Foreign, "foreign"),
        (BadCursor::Repeated, "repeated"),
    ] {
        let coded = bad.coded();
        assert_eq!(coded.code, Code::InvalidArgument);
        assert_eq!(coded.key, "angzarr-coordinator-grpc-subscribe-bad-cursor");
        assert_eq!(coded.args.get("problem").map(String::as_str), Some(problem));
    }
    assert_eq!(samples().len(), 2);
}
