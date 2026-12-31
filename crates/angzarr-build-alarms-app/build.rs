//! The application's generated code, from the generator's offer fixture.

fn main() -> Result<(), angzarr_build::BuildError> {
    angzarr_build::Generation::new()
        .include("../angzarr-codegen/tests/fixtures")
        .proto("offer/v1/offer.proto")
        .generate()
}
