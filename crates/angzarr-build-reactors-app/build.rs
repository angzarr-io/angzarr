//! The generated code of the ledger projector, from its proto alone, one of the
//! generator's fixtures. The events that it follows are of its sources' crates, which
//! hand out their protos.

fn main() -> Result<(), angzarr_build::BuildError> {
    angzarr_build::Generation::new()
        .include("../angzarr-codegen/tests/fixtures")
        .proto("reactors/ledger/v1/ledger.proto")
        .generate()
}
