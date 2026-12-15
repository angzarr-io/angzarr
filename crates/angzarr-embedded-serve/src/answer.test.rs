//! The edge's answer for a kernel failure: what a caller of EndEdition is
//! told, keyed as the coordinators key it.

use angzarr_coordinator::angzarr_coordinator_base::{flat_args, Code, Coded};
use angzarr_embedded::angzarr_ports::{Cause, StoreError};
use angzarr_embedded::v1::Cover;
use angzarr_embedded::{KernelError, Recovery};

/// Why: an unknown edition is NOT_FOUND (C-1055), keyed as every
/// coordinator keys the store's error, never the INVALID_ARGUMENT its
/// recovery alone would give.
#[test]
fn an_unknown_edition_is_not_found_under_the_stores_key() {
    let store = StoreError::EditionNotFound {
        name: "never".to_string(),
    };
    let answered = super::coded(&KernelError::Store(store.clone()));
    assert_eq!(answered, Coded::from(&store));
    assert_eq!(answered.code, Code::NotFound);
}

/// Why: a store that could not answer is the spec's
/// `ANGZARR_REASON_STORE_UNAVAILABLE`, UNAVAILABLE, so the caller retries.
#[test]
fn a_store_unavailable_is_the_spec_key_unavailable() {
    let store = StoreError::Unavailable(Cause::new("disk-gone", []));
    let answered = super::coded(&KernelError::Store(store));
    assert_eq!(answered.code, Code::Unavailable);
    assert_eq!(answered.key, "ANGZARR_REASON_STORE_UNAVAILABLE");
}

/// Why: a failure the kernel answers under a spec key goes out under that
/// key, its args and its status, as the kernel's own callers see it.
#[test]
fn a_spec_keyed_kernel_failure_keeps_its_key_args_and_status() {
    let error = KernelError::RetryCapExhausted {
        stream: Box::new(Cover::default()),
        attempts: 10,
        cap: 10,
    };
    let router = error.as_coded().expect("spec-keyed");
    let answered = super::coded(&error);
    assert_eq!(
        answered.code,
        Code::from_number(router.grpc as i32).unwrap()
    );
    assert_eq!(answered.key, router.code);
    assert_eq!(answered.args, router.extras);
}

/// Why: any other kernel failure keeps its own code and args, under the
/// status its recovery names.
#[test]
fn any_other_kernel_failure_is_its_own_code_under_its_recovery() {
    let error = KernelError::PredecessorMissing {
        stream: Box::new(Cover {
            aggregate: "player".to_string(),
            ..Default::default()
        }),
        sequence: 3,
        missing: 2,
    };
    assert!(error.as_coded().is_none(), "the case is not spec-keyed");
    assert_eq!(error.recovery(), Recovery::Bug);
    let answered = super::coded(&error);
    assert_eq!(answered.code, Code::Internal);
    assert_eq!(answered.key, coded_diagnostic_code(&error));
    let args: std::collections::BTreeMap<_, _> = flat_args(&error).into_iter().collect();
    assert_eq!(answered.args, args);
}

fn coded_diagnostic_code(error: &KernelError) -> String {
    angzarr_embedded::coded_diagnostic::Diagnostic::code(error).to_string()
}

/// Why: each recovery is the status a caller acts on.
#[test]
fn each_recovery_names_its_status() {
    assert_eq!(super::status_of(Recovery::Invalid), Code::InvalidArgument);
    assert_eq!(
        super::status_of(Recovery::Business),
        Code::FailedPrecondition
    );
    assert_eq!(super::status_of(Recovery::Retry), Code::Unavailable);
    assert_eq!(super::status_of(Recovery::Bug), Code::Internal);
}
