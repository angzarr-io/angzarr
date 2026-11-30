//! `StoreTailService` (`io.angzarr.transport.distributed.v1`, tail.proto):
//! a store's commit feed, its doorbell and a one-moment read unit over
//! gRPC, so a follower in another process runs the same CatchUp and store
//! transport it runs over a local store. The design is
//! docs/design/remote-tail.md. Core's messages are angzarr-proto's,
//! re-exported.

pub use angzarr_proto;

// tonic-prost-build's code, not ours: the stated exemption of
// angzarr-proto-transport-distributed, for the same generator.
#[allow(
    clippy::doc_overindented_list_items,
    clippy::doc_lazy_continuation,
    clippy::too_many_lines,
    clippy::excessive_nesting,
    clippy::cognitive_complexity
)]
pub mod v1 {
    include!(concat!(
        env!("OUT_DIR"),
        "/io.angzarr.transport.distributed.v1.rs"
    ));
}
