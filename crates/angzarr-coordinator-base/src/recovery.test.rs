use super::*;

/// Why: a client retries by the status alone, so a failure with no key of
/// the spec's must carry the one its recovery names: retrying a bug, or
/// giving up on what a retry cures, is the harm.
#[test]
fn each_recovery_has_its_own_status() {
    assert_eq!(by_recovery(Recovery::Invalid), Code::InvalidArgument);
    assert_eq!(by_recovery(Recovery::Business), Code::FailedPrecondition);
    assert_eq!(by_recovery(Recovery::Retry), Code::Unavailable);
    assert_eq!(by_recovery(Recovery::Bug), Code::Internal);
}
