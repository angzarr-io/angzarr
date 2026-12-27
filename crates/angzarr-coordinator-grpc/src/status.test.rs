use angzarr_coordinator_base::{Code, CodedError};
use angzarr_proto_status::from_status;

use super::*;

#[derive(Debug)]
struct Failing;

impl Refusal for Failing {
    fn coded(&self) -> CodedError {
        CodedError::new(
            Code::Unavailable,
            "annals-store-down",
            [("errno".to_string(), "5".to_string())],
        )
    }
}

/// Why: a service answers whatever refused it through this one function, so
/// the client must get the refusal's own status, key and args.
#[test]
fn a_refusal_trait_object_is_mapped_through_its_coded() {
    let status = status_of(&Failing);
    assert_eq!(status.code(), tonic::Code::Unavailable);
    assert_eq!(status.message(), "annals-store-down");
    assert_eq!(from_status(&status), Failing.coded());
}
