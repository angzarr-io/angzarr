//! The wiring layer, the adapters and register() of the policies and the
//! reactor between approvals and the scheduler, generated alone into OUT_DIR
//! (decision 14.153): both aggregates' protos and theirs, each aggregate's
//! package read at its crate's public domain layer.

const PROTOS: &[&str] = &[
    "wiring/approvals/v1/approvals.proto",
    "wiring/scheduler/v1/scheduler.proto",
    "wiring/policies/v1/policies.proto",
    "wiring/reactors/v1/reactors.proto",
];
const INCLUDES: angzarr_build::Includes<'static> =
    angzarr_build::Includes::embedded(&["../angzarr-codegen/tests/fixtures"]);

fn main() -> Result<(), angzarr_build::BuildError> {
    angzarr_build::policies(
        PROTOS,
        &INCLUDES,
        &[
            (
                "wiring.approvals.v1",
                "::angzarr_build_wiring_approvals_app::domain",
            ),
            (
                "wiring.scheduler.v1",
                "::angzarr_build_wiring_scheduler_app::domain",
            ),
        ],
    )
}
