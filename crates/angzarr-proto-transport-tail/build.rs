//! Generates `StoreTailService` (tail.proto, this crate's own proto
//! directory) as tonic client and server stubs, core's messages
//! extern-pathed onto angzarr-proto (`::angzarr_proto::v1`). Core's protos
//! are the angzarr-project submodule's (`ANGZARR_PROJECT_PROTO` overrides);
//! this crate's file joins them on the include path. Requires `protoc`.

use std::path::PathBuf;

#[path = "../angzarr-proto/build_support.rs"]
mod support;

fn main() {
    let core = support::proto_root();
    let own = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR"))
        .join("proto");
    let files = support::package_files(&own, "io/angzarr/transport/distributed/v1");
    support::rerun_if_changed(&files);
    let mut config = prost_build::Config::new();
    config.enable_type_names();
    tonic_prost_build::configure()
        .build_client(true)
        .build_server(true)
        .build_transport(false)
        .extern_path(".io.angzarr.v1", "::angzarr_proto::v1")
        .compile_with_config(config, &files, &[own, core])
        .expect("tonic: compile the store tail's proto");
}
