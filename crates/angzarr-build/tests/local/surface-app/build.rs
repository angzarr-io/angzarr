//! The wire types, the markup domain layer, the adapters, the descriptors
//! and register(), generated from the app's own protos (`proto/`) into
//! OUT_DIR. The tally (`surface/v1/tally.proto`) is written by hand: its
//! wire types and its descriptor are generated, and nothing else of it.

/// The components generated whole.
const GENERATED: &[&str] = &[
    "surface/v1/wallet.proto",
    "surface/v1/lamp.proto",
    "surface/v1/pot.proto",
    "surface/v1/buy_in.proto",
    "surface/v1/policies.proto",
    "surface/v1/projectors.proto",
];
/// Every proto: the generated components and the tally.
const ALL: &[&str] = &[
    "surface/v1/wallet.proto",
    "surface/v1/lamp.proto",
    "surface/v1/pot.proto",
    "surface/v1/buy_in.proto",
    "surface/v1/policies.proto",
    "surface/v1/projectors.proto",
    "surface/v1/tally.proto",
];

/// The spec's protos: the directory the `angzarr-project` package names,
/// which tests/local.rs hands every build here (one pin: the workspace's).
fn spec_proto() -> String {
    println!("cargo:rerun-if-env-changed=ANGZARR_SPEC_PROTO");
    std::env::var("ANGZARR_SPEC_PROTO").expect("ANGZARR_SPEC_PROTO (set by tests/local.rs)")
}

fn main() -> Result<(), angzarr_build::BuildError> {
    let spec = spec_proto();
    // The app's protos, and angzarr's from the spec.
    let includes = &angzarr_build::Includes::vendored(&["proto"], &spec);
    angzarr_build::wire(ALL, includes)?;
    angzarr_build::markup_domain(GENERATED, includes, &[("surface.v1", "crate::wire")])?;
    angzarr_build::adapters(GENERATED, includes, &[])?;
    angzarr_build::descriptors(ALL, includes, &[])?;
    angzarr_build::register(GENERATED, includes, &[])
}
