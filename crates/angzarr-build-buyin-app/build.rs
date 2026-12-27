//! The application's generated code, from the generator's buy-in fixtures.

fn main() -> Result<(), angzarr_build::BuildError> {
    angzarr_build::Generation::new()
        .include("../angzarr-codegen/tests/fixtures")
        .proto("buyin/v1/wallet.proto")
        .proto("buyin/v1/buy_in.proto")
        .proto("buyin/v1/policies.proto")
        .generate()
}
