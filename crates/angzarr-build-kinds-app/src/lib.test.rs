//! The generated domain layer's sizes, as a host's handlers return them.

use angzarr_embedded::markup::Failed;

use crate::domain::{PostRefuses, RunAuditRefuses};

/// clippy's `result_large_err` bound: an `Err` arm of this many bytes or
/// more trips it in every function that returns it.
const RESULT_LARGE_ERR: usize = 128;

/// Why: a handler returns `Result<_, Failed<{Command}Refuses>>`, and a
/// choice as large as its largest refusal message would trip clippy's
/// `result_large_err` in the application's own code once one refusal grew.
/// Every variant of the generated choice boxes its refusal (the owner's
/// ruling, 2026-12-14), so the choice, and a `Failed` of it, stays small.
#[test]
fn a_choice_of_refusals_and_its_failure_stay_under_clippys_bound() {
    use std::mem::size_of;
    let sizes = [
        ("PostRefuses", size_of::<PostRefuses>()),
        ("Failed<PostRefuses>", size_of::<Failed<PostRefuses>>()),
        ("RunAuditRefuses", size_of::<RunAuditRefuses>()),
        (
            "Failed<RunAuditRefuses>",
            size_of::<Failed<RunAuditRefuses>>(),
        ),
    ];
    for (name, size) in sizes {
        assert!(size < RESULT_LARGE_ERR, "{name} is {size} bytes");
    }
    assert_eq!(
        size_of::<PostRefuses>(),
        2 * size_of::<usize>(),
        "a tag and a box, whatever the refusals hold"
    );
}
