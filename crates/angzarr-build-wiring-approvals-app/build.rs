//! The wire types, the markup domain layer, the adapters, the descriptors
//! and register() of the approvals aggregate, generated from its proto alone
//! into OUT_DIR. The policies naming its events are not in its protos:
//! they are the wiring crate's (decision 14.153).

const PROTOS: &[&str] = &["wiring/approvals/v1/approvals.proto"];
const INCLUDES: angzarr_build::Includes<'static> =
    angzarr_build::Includes::embedded(&["../angzarr-codegen/tests/fixtures"]);

fn main() -> Result<(), angzarr_build::BuildError> {
    angzarr_build::wire(PROTOS, &INCLUDES)?;
    angzarr_build::markup_domain(PROTOS, &INCLUDES, &[("wiring.approvals.v1", "crate::wire")])?;
    angzarr_build::adapters(PROTOS, &INCLUDES, &[])?;
    angzarr_build::descriptors(PROTOS, &INCLUDES, &[])?;
    angzarr_build::register(PROTOS, &INCLUDES, &[])
}
