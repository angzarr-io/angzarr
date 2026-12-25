//! The edge's answer for a kernel failure: what a caller is told, keyed as the coordinators key it.

use angzarr_coordinator::angzarr_coordinator_base::{flat_args, Code, Refusal};
use angzarr_embedded::angzarr_ports::{store_error_samples, Cause, StoreError};
use angzarr_embedded::v1::Cover;
use angzarr_embedded::{KernelError, Recovery};

/// Why: one store failure reaches a client by two ways, through the edge
/// that reads the store itself and through the kernel, whose write the store
/// refused. A client that keys on the answer must meet one key, one status
/// and one set of args for one failure, whichever way it came, so every
/// store error is answered alike by both.
#[test]
fn a_store_failure_is_answered_alike_by_the_kernel_and_by_the_edge() {
    let mut apart = Vec::new();
    for error in store_error_samples() {
        let edge = error.coded();
        let kernel = KernelError::Store(error.clone());
        for by_kernel in [kernel.as_coded(), Some(super::coded(&kernel))] {
            if by_kernel.as_ref() != Some(&edge) {
                apart.push(format!("kernel {by_kernel:?}\n    edge   {edge:?}"));
            }
        }
    }
    assert!(
        apart.is_empty(),
        "answered apart:\n  {}",
        apart.join("\n  ")
    );
}

/// Why: a store that could not answer is the spec's
/// `ANGZARR_REASON_STORE_UNAVAILABLE`, UNAVAILABLE, so the caller retries.
#[test]
fn a_store_unavailable_is_the_spec_key_unavailable() {
    let store = StoreError::transient(Cause::new("disk-gone", []));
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
    assert_eq!(answered, router);
}

/// Why: any other kernel failure keeps its own code and args, under the
/// status its recovery names.
#[test]
fn any_other_kernel_failure_is_its_own_code_under_its_recovery() {
    let error = KernelError::Unreadable {
        stream: Box::new(Cover {
            aggregate: "player".to_string(),
            ..Default::default()
        }),
        sequence: 3,
        reason: angzarr_embedded::coded_diagnostic::Report::new("toy-unread".to_string()),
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
