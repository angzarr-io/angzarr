//! Generates angzarr's component contract, `io.angzarr.component.v1`
//! (decision 14.64): every `.proto` under `io/angzarr/component/v1/` of
//! angzarr-project's `proto/` (the `angzarr-project` cargo package), found by
//! walking the directory. One tonic-prost-build pass writes the package's
//! own messages (what each kind of business logic takes and answers,
//! beside the services that carry them; decision 14.78), a tonic-free trait
//! for each service and, with feature `services`, its gRPC client and server
//! and tonic's modules, with core's
//! messages extern-pathed onto angzarr-proto (`::angzarr_proto::v1`), so
//! none is generated twice.
//! No `connect` is generated (`build_transport(false)`): the caller picks
//! the transport.
//!
//! The encoded `FileDescriptorSet` of the files, with their imports, goes
//! to `$OUT_DIR/file_descriptor_set.bin` (the library's
//! `FILE_DESCRIPTOR_SET`, for a gRPC reflection server). The proto root is
//! exported to the tests as `ANGZARR_PROTO_ROOT`.
//!
//! Requires `protoc` on PATH (or `PROTOC` set).

use std::path::PathBuf;

#[path = "../angzarr-proto/build_services.rs"]
mod services;
#[path = "../angzarr-proto/build_support.rs"]
mod support;

/// The component contract's package, under the proto root.
const PACKAGE: &str = "io/angzarr/component/v1";

fn main() {
    let root = support::proto_root();
    let files = support::package_files(&root, PACKAGE);
    println!("cargo:rustc-env=ANGZARR_PROTO_ROOT={}", root.display());
    support::rerun_if_changed(&files);
    let out = PathBuf::from(std::env::var("OUT_DIR").expect("OUT_DIR"));

    let mut config = prost_build::Config::new();
    config
        .enable_type_names()
        .file_descriptor_set_path(out.join("file_descriptor_set.bin"))
        .bytes(["."]);
    // The stubs only with feature `services`: without it, the messages and
    // the services' traits alone.
    let stubs = std::env::var_os("CARGO_FEATURE_SERVICES").is_some();
    services::write_services(&mut config, stubs);
    config
        .extern_path(".io.angzarr.v1", "::angzarr_proto::v1")
        // angzarr-proto's `Any`, whose value is a `Bytes`.
        .extern_path(".google.protobuf.Any", "::angzarr_proto::Any")
        .compile_protos(&files, std::slice::from_ref(&root))
        .expect("prost: compile angzarr's io.angzarr.component.v1 services");
}
