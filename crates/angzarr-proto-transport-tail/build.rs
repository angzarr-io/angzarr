//! Generates `RemoteProjectorService` (the spec's `tail.proto`, the one file
//! of the distributed transport package this crate owns) as tonic client and
//! server stubs, core's messages extern-pathed onto angzarr-proto
//! (`::angzarr_proto::v1`). The protos are the `angzarr-project` package's.
//! Requires `protoc`.

#[path = "../angzarr-proto/build_support.rs"]
mod support;

fn main() {
    let root = support::proto_root();
    let files: Vec<_> = support::package_files(&root, "io/angzarr/transport/distributed/v1")
        .into_iter()
        .filter(|file| file.file_name().is_some_and(|name| name == "tail.proto"))
        .collect();
    assert_eq!(files.len(), 1, "the spec's tail.proto");
    support::rerun_if_changed(&files);
    let mut config = prost_build::Config::new();
    config.enable_type_names();
    tonic_prost_build::configure()
        .build_client(true)
        .build_server(true)
        .build_transport(false)
        .extern_path(".io.angzarr.v1", "::angzarr_proto::v1")
        .compile_with_config(config, &files, &[root])
        .expect("tonic: compile the remote projector's proto");
}
