//! The crate's generated code, from the generator's shapes fixtures: three packages,
//! one of types alone.

fn main() -> Result<(), angzarr_build::BuildError> {
    angzarr_build::Generation::new()
        .include("../../../../angzarr-codegen/tests/fixtures")
        .proto("shapes/common/v1/common.proto")
        .proto("shapes/catalog/v1/catalog.proto")
        .proto("shapes/order/v1/order.proto")
        .by_hand("catalog")
        .by_hand("orders")
        .generate()
}
