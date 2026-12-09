//! `RemoteProjectorService` (`io.angzarr.transport.distributed.v1`, the
//! spec's tail.proto): a remote projector's push, a bidirectional `Follow`
//! within the follower's credit, and `ListStreams`, over gRPC, so a follower
//! in another process runs the same CatchUp and store transport it runs over
//! a local store. The design is docs/design/remote-tail.md and the spec's
//! follow-credit.md. Core's messages are angzarr-proto's, re-exported.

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
