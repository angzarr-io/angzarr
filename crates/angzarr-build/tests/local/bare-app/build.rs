//! The crate's generated code, from the generator's fixture of an aggregate with no
//! events.

fn main() -> Result<(), angzarr_build::BuildError> {
    // The spec's protos: the directory the `angzarr-project` package names,
    // which tests/local.rs hands every build here (one pin: the workspace's).
    println!("cargo:rerun-if-env-changed=ANGZARR_SPEC_PROTO");
    let spec = std::env::var("ANGZARR_SPEC_PROTO").expect("ANGZARR_SPEC_PROTO");
    angzarr_build::Generation::new()
        .include(spec)
        .include("../../../../angzarr-codegen/tests/fixtures")
        .proto("bare/v1/bare.proto")
        .generate()
}
