//! angzarr's distributed transport, `io.angzarr.transport.distributed.v1`
//! (decision 14.64): what only a distributed deployment of angzarr core
//! carries, on angzarr-proto's core messages, which every envelope here
//! wraps unchanged.
//!
//! - The coordinator services, each a tonic-free trait where its calls are all
//!   unary, with its gRPC client and server (`v1::<service>_grpc`) over
//!   tonic's stubs:
//!   `CommandHandlerCoordinatorService` (a command's Handle and HandleSync, answering `CommandResult` and `CommandSyncResult`, accepted
//!   or refused; a fact's Record and RecordSync, answering `Accepted` and
//!   `AcceptedSync`; decisions 14.105, 14.121 and 14.124);
//!   `EventQueryService` (`Query`, `TemporalQuery`, `ListStreams` with its
//!   aggregate filter); `EventStreamService` (`SubscribeRequest`, a stream or
//!   an aggregate, live only); `EntryService` (a projector's entry looked up)
//!   and `AliasService`; `StreamAdminService` (`EndStream`, `DeleteStream`);
//!   the readiness, suspension and admin-registry services; and
//!   `DeadLetterQueueService`. No `connect` is
//!   generated: hand a client the channel your transport made.
//! - The bus envelope and its claim check (`BusEnvelope`, `ClaimCheck`,
//!   `PayloadReference`, the URI naming the store; decision 14.107).
//! - `v1::DistributedReason`: the keys only a distributed coordinator
//!   answers, `DISTRIBUTED_REASON_*` (decision 14.104), with their `args()`
//!   and `surface()`, [`REASONS_EN_US`] and [`reason_key_args`].
//!
//! - [`BearerInterceptor`]: a client's bearer credential, as tonic's
//!   `Interceptor`, refused at construction when a header cannot carry it
//!   ([`BearerNotText`]). The clients take it, or any interceptor, from
//!   the host.
//!
//! [`angzarr_proto`] and [`angzarr_proto_component`] are re-exported; the
//! services the distributed layer calls remote handlers by are
//! angzarr-proto-component's stubs, which need its `services` feature.

pub use angzarr_proto;
pub use angzarr_proto_component;

mod bearer;

pub use bearer::{BearerInterceptor, BearerNotText};

// The spec's proto comments are prose, not rustdoc lists; and
// tonic-prost-build's code, not ours, whose routers' long, deeply nested
// `call` arms trip the shared crates' complexity lints (the root
// Cargo.toml's [workspace.lints]). The one stated exemption, at its include
// site, as angzarr-proto's `grpc` feature had it before decision 14.64 moved
// the stubs here. Core's messages are extern-pathed
// (`::angzarr_proto::v1`), so the module needs no nesting by package.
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
    // `DistributedReason::args` and `::surface` and the `reason_args` name
    // constants, from
    // reasons.proto's `(reason)` options.
    include!(concat!(env!("OUT_DIR"), "/reason_args.rs"));
}

/// The encoded `google.protobuf.FileDescriptorSet` of this package's files,
/// with their imports: what a gRPC reflection server serves for the
/// coordinator's services.
pub const FILE_DESCRIPTOR_SET: &[u8] =
    include_bytes!(concat!(env!("OUT_DIR"), "/file_descriptor_set.bin"));

/// The spec's en-US Fluent catalog of this transport's reason keys
/// (`io/angzarr/transport/distributed/v1/reasons.en-US.ftl`; decisions
/// 14.60 and 14.64): its name and its text. A distributed runtime adds it,
/// beside angzarr-proto's, to the catalogs it renders from.
pub const REASONS_EN_US: (&str, &str) = (
    "angzarr-reasons-transport-distributed",
    include_str!(concat!(env!("OUT_DIR"), "/reasons.en-US.ftl")),
);

/// The args a key of this transport declares (decision 14.60), by the
/// key's full name (`DISTRIBUTED_REASON_PAYLOAD_UNAVAILABLE`): `None` for
/// any other name, core's keys included (angzarr-proto's
/// `reason_key_args` has those).
pub fn reason_key_args(key: &str) -> Option<&'static [&'static str]> {
    v1::DistributedReason::from_str_name(key)
        .filter(|r| *r != v1::DistributedReason::Unspecified)
        .map(v1::DistributedReason::args)
}
