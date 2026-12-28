//! The crate's generated code, from the blackjack example's protos (the spec's).

fn main() -> Result<(), angzarr_build::BuildError> {
    // The spec's protos: the directory the `angzarr-project` package names,
    // which tests/local.rs hands every build here (one pin: the workspace's).
    println!("cargo:rerun-if-env-changed=ANGZARR_SPEC_PROTO");
    let spec = std::env::var("ANGZARR_SPEC_PROTO").expect("ANGZARR_SPEC_PROTO");
    angzarr_build::Generation::new()
        .include(spec)
        .proto("io/angzarr/examples/v1/cards.proto")
        .proto("io/angzarr/examples/v1/wallet.proto")
        .proto("io/angzarr/examples/v1/buy_in.proto")
        .proto("io/angzarr/examples/v1/table.proto")
        .proto("io/angzarr/examples/v1/player.proto")
        .proto("io/angzarr/examples/v1/policies.proto")
        .proto("io/angzarr/examples/v1/ledger.proto")
        .generate()
}
