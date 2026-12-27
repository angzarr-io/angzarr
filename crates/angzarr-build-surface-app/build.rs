//! The application's generated code, from its protos. The tally is written by hand.

fn main() -> Result<(), angzarr_build::BuildError> {
    // Angzarr's protos from the spec, at the workspace's one pin of it: its
    // options.proto can be ahead of angzarr-proto's copy.
    angzarr_build::Generation::new()
        .include(angzarr_project::proto_dir())
        .by_hand("tally")
        .generate()
}
