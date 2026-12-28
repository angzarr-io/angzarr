//! The aggregate's generated code, from its proto alone, one of the generator's
//! fixtures: the projector that follows it is a crate of its own, to which this hands
//! the proto out.

fn main() -> Result<(), angzarr_build::BuildError> {
    angzarr_build::Generation::new()
        .include("../angzarr-codegen/tests/fixtures")
        .proto("reactors/orders/v1/orders.proto")
        .generate()
}
