//! The scheduler's generated code, from the specification's proto, and that proto
//! handed out to an application, whose own import it.
//!
//! Its components are written by hand: a generated policy names the aggregate that it
//! sends to when it is compiled, while Delivery reads it in each event.

fn main() -> Result<(), angzarr_build::BuildError> {
    coded_diagnostic::build::catalogs();
    angzarr_build::Generation::new()
        .include(angzarr_project::proto_dir())
        .proto("io/angzarr/scheduler/v1/scheduler.proto")
        .by_hand("agg-scheduler")
        .by_hand("projector-scheduler-list")
        .by_hand("policy-scheduler-delivery")
        .generate()
}
