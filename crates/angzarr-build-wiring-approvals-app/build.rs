//! The aggregate's generated code, from its proto alone, one of the generator's
//! fixtures: the policies that follow it are the wiring crate's (decision 14.153), to
//! which this hands the proto out.

fn main() -> Result<(), angzarr_build::BuildError> {
    angzarr_build::Generation::new()
        .include("../angzarr-codegen/tests/fixtures")
        .proto("wiring/approvals/v1/approvals.proto")
        .generate()
}
