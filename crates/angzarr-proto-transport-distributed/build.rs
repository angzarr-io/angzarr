//! Generates angzarr's distributed transport,
//! `io.angzarr.transport.distributed.v1` (decision 14.64): every `.proto`
//! under `io/angzarr/transport/distributed/v1/` of angzarr-project's
//! `proto/` (the `angzarr-project` cargo package). One
//! tonic-prost-build pass writes the package's messages and every service's
//! client and server modules, with core's messages extern-pathed onto
//! angzarr-proto (`::angzarr_proto::v1`). No `connect` is generated
//! (`build_transport(false)`). The service protos'
//! `google/api/annotations.proto` resolves from angzarr-project's vendored
//! `proto/google/api/`; nothing included references `google.api`.
//!
//! From the encoded `FileDescriptorSet` (also the library's
//! `FILE_DESCRIPTOR_SET`): the package's reason keys' args, to
//! `$OUT_DIR/reason_args.rs`, and its en-US catalog copied to `$OUT_DIR`
//! (angzarr-proto's `build_reasons.rs`).
//!
//! The proto root is exported to the tests as `ANGZARR_PROTO_ROOT`.
//! Requires `protoc` on PATH (or `PROTOC` set).

use std::path::PathBuf;

#[path = "../angzarr-proto/build_descriptor.rs"]
mod descriptor;
#[path = "../angzarr-proto/build_reasons.rs"]
mod reasons;
#[path = "../angzarr-proto/build_services.rs"]
mod services;
#[path = "../angzarr-proto/build_support.rs"]
mod support;

/// The distributed transport's package, under the proto root.
const PACKAGE: &str = "io/angzarr/transport/distributed/v1";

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
    services::write_services(&mut config, true);
    config
        .extern_path(".io.angzarr.v1", "::angzarr_proto::v1")
        // angzarr-proto's `Any`, whose value is a `Bytes`.
        .extern_path(".google.protobuf.Any", "::angzarr_proto::Any")
        .compile_protos(&files, std::slice::from_ref(&root))
        .expect("prost: compile angzarr's io.angzarr.transport.distributed.v1 protos");

    let set = std::fs::read(out.join("file_descriptor_set.bin")).expect("read the descriptor set");
    reasons::reason_keys(&root, &out, &set, PACKAGE, &["DistributedReason"]);
}
