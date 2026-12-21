//! angzarr-proto's integration tests, one binary (CLAUDE.md, Tests): a module
//! per subject, and the helpers they share.

mod build_support;
mod diagnostics;
mod editions;
mod ids;
mod messages;
mod options;
mod protos;
mod reason_args;
mod reasons;
mod roundtrip;

/// The real filesystem every test reads and writes through (rust-support's
/// seam, CLAUDE.md, Layout): the spec's files, protoc's output and a
/// TestDir's are on the disk. Its working directory is the crate's.
fn real() -> file_system::Os {
    file_system::Os::new(os::host(), std::path::Path::new(env!("CARGO_MANIFEST_DIR")))
        .expect("the manifest directory is absolute")
}
