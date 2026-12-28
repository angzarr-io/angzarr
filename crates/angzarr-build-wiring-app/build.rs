//! The generated code of the policies and the reactor between approvals and the
//! scheduler (decision 14.153), from the generator's fixtures: each aggregate's types
//! are its own crate's.

fn main() -> Result<(), angzarr_build::BuildError> {
    angzarr_build::Generation::new()
        .include("../angzarr-codegen/tests/fixtures")
        .proto("wiring/policies/v1/policies.proto")
        .proto("wiring/reactors/v1/reactors.proto")
        .generate()
}
