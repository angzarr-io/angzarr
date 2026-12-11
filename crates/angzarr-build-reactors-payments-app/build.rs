//! The wire types, the markup domain layer, the adapters, the descriptors
//! and register() of the payments aggregate, generated from its proto alone
//! into OUT_DIR. The process manager and the projector naming its events
//! are not in its protos: each is generated in a crate of its own.

const PROTOS: &[&str] = &["reactors/payments/v1/payments.proto"];
const INCLUDES: angzarr_build::Includes<'static> =
    angzarr_build::Includes::embedded(&["../angzarr-codegen/tests/fixtures"]);

fn main() -> Result<(), angzarr_build::BuildError> {
    angzarr_build::wire(PROTOS, &INCLUDES)?;
    angzarr_build::markup_domain(
        PROTOS,
        &INCLUDES,
        &[("reactors.payments.v1", "crate::wire")],
    )?;
    angzarr_build::adapters(PROTOS, &INCLUDES, &[])?;
    angzarr_build::descriptors(PROTOS, &INCLUDES, &[])?;
    angzarr_build::register(PROTOS, &INCLUDES, &[])
}
