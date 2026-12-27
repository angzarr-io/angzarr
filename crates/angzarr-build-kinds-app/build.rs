//! The application's generated code, from the generator's fixture of every kind.

fn main() -> Result<(), angzarr_build::BuildError> {
    // Angzarr's protos from the spec, at the workspace's one pin of it: its
    // options.proto can be ahead of angzarr-proto's copy.
    angzarr_build::Generation::new()
        .include(angzarr_project::proto_dir())
        .include("../angzarr-codegen/tests/fixtures")
        .proto("kinds/v1/kinds.proto")
        .generate()
}
