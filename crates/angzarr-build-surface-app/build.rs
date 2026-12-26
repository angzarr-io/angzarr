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
    "surface/v1/shipping.proto",
];
/// Every proto: the generated components and the tally.
const ALL: &[&str] = &[
    "surface/v1/wallet.proto",
    "surface/v1/lamp.proto",
    "surface/v1/pot.proto",
    "surface/v1/buy_in.proto",
    "surface/v1/policies.proto",
    "surface/v1/projectors.proto",
    "surface/v1/shipping.proto",
    "surface/v1/tally.proto",
];

fn main() -> Result<(), angzarr_build::BuildError> {
    // The spec's protos, at the workspace's one pin of `angzarr-project`.
    let spec = angzarr_project::proto_dir().display().to_string();
    // The app's protos, and angzarr's from the spec.
    let includes = &angzarr_build::Includes::vendored(&["proto"], &spec);
    angzarr_build::wire(ALL, includes)?;
    angzarr_build::markup_domain(GENERATED, includes, &[("surface.v1", "crate::wire")])?;
    angzarr_build::adapters(GENERATED, includes, &[])?;
    angzarr_build::descriptors(ALL, includes, &[])?;
    angzarr_build::register(GENERATED, includes, &[])
}
