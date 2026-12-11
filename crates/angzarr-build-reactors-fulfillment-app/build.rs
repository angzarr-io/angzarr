//! The wire types, the markup domain layer, the adapters, the descriptors
//! and register() of the fulfillment process manager, generated from its
//! proto alone into OUT_DIR by the ordinary calls. Its sources' and its
//! targets' packages are references, each taken from its own crate: its
//! prost types (`wire_with`'s extern paths) and its domain layer (the
//! `domain` paths), so nothing of either aggregate is generated here.

const PROTOS: &[&str] = &["reactors/fulfillment/v1/fulfillment.proto"];
const INCLUDES: angzarr_build::Includes<'static> =
    angzarr_build::Includes::embedded(&["../angzarr-codegen/tests/fixtures"]);

const WIRE: &[(&str, &str)] = &[
    (
        "reactors.orders.v1",
        "::angzarr_build_reactors_orders_app::wire",
    ),
    (
        "reactors.payments.v1",
        "::angzarr_build_reactors_payments_app::wire",
    ),
];
const DOMAIN: &[(&str, &str)] = &[
    (
        "reactors.orders.v1",
        "::angzarr_build_reactors_orders_app::domain",
    ),
    (
        "reactors.payments.v1",
        "::angzarr_build_reactors_payments_app::domain",
    ),
    ("reactors.fulfillment.v1", "crate::domain"),
];

fn main() -> Result<(), angzarr_build::BuildError> {
    angzarr_build::wire_with(PROTOS, &INCLUDES, WIRE)?;
    angzarr_build::markup_domain_with(
        PROTOS,
        &INCLUDES,
        &[("reactors.fulfillment.v1", "crate::wire")],
        DOMAIN,
    )?;
    angzarr_build::adapters_with(PROTOS, &INCLUDES, &[], DOMAIN)?;
    angzarr_build::descriptors(PROTOS, &INCLUDES, &[])?;
    angzarr_build::register_with(PROTOS, &INCLUDES, &[], DOMAIN)
}
