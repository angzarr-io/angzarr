//! prost types for angzarr's core wire contract, `io.angzarr.v1`: prost
//! only, no tonic and no service (decisions 1.12 and 14.64).
//!
//! Generated from angzarr-project's `proto/` (the `angzarr-project`
//! cargo package): every message of `io.angzarr.v1`, from every
//! file under `io/angzarr/v1/`, the coordinator's records and envelopes. That
//! is the books (`CommandBook` for a command, `ReferenceBook` for a fact;
//! decision 14.119) and their pages, each with its provenance oneof (a
//! client's `ClientProvenance` with its `Handling`, an external fact's
//! `FactOrigin`, or an event handler's `Produced`), covers, `Sequence`,
//! `EventPage` (its body an `event` or a
//! `meta_event`; decision 14.106) and `EventMeta` (its causation a `command`
//! or a `fact`, each with its input's id and provenance; decisions 14.102
//! and 14.127), `EventRef`, snapshots, `DeliveryOutcome`, `HandlerResult`,
//! dead letters (`AngzarrDeadLetter`, its first and its latest failure), `ComponentDescriptor` with its per-kind oneof (decision
//! 14.78) and `ComponentKind`, the `options.proto` option messages and
//! `ConflictMode` (prost skips the `extend` declarations, so option values
//! are read from descriptors), the meta-events (`MetaEvent`'s
//! `StreamEnded`, and `StreamDeleted`), and core's
//! reason keys from `reasons.proto`: one enum, `AngzarrReason` (decision
//! 14.104), a key travelling as its value's full name, `as_str_name()`,
//! never its number, with its args and its [`ReasonSurface`] generated from
//! its option. Every message implements [`prost::Name`] with no type-name
//! aggregate, so [`Any::from_msg`] yields type URLs of the form
//! `/io.angzarr.v1.EventPage`.
//!
//! [`Any`] is this crate's own, not taken from prost-types: its `value` reads
//! as a [`bytes::Bytes`], and a message made in this process is carried as the
//! object it is, encoded when its bytes are first read. A payload passes
//! through undecoded and uncopied. Decoded from a `Bytes` buffer it is a
//! slice of that buffer, and every clone of a page or book (one per
//! consumer of a fan-out) shares the payload's one allocation. Every
//! angzarr message that carries a payload holds this `Any`; the sibling
//! proto crates extern-path `.google.protobuf.Any` onto it. The other
//! well-known types (`Timestamp`, `Duration`, the descriptors) are
//! prost-types'. A `prost_types::Any` (an application's own message field)
//! converts either way with `From`, at that edge.
//!
//! [`google::rpc::Code`] is the vendored googleapis status code (decision
//! 14.104), the type of a key's declared status.
//!
//! The rest of the contract is in sibling crates of angzarr-core, on these
//! messages: the component services and their messages
//! (`io.angzarr.component.v1`; decision 14.78) in angzarr-proto-component; the local-process transport's constants and keys
//! in angzarr-proto-transport-embedded; the distributed transport's
//! services, envelopes and keys in angzarr-proto-transport-distributed.
//!
//! Every proto `bytes` field is a [`bytes::Bytes`]. Messages without float
//! fields (the key types `Uuid`, `Cover`, `EventRef`, `FactOrigin`,
//! `StateDescriptor`, ...) derive `Eq` and `Hash`, so they can key maps.
//!
//! [`ids`] adds the boundary helpers for the wire `UUID`: canonical text
//! through `Display`/`FromStr`, conversions to and from `[u8; 16]` and
//! [`uuid::Uuid`] (re-exported), and the UUIDv5 derivations
//! [`ids::compute_root`], [`ids::reaction_id`],
//! [`ids::external_fact_id`] and [`ids::marked_fact_id`].
//!
//! [`CodedError`] is the one coded form of an error: a status, a key, its
//! args and the errors it lists (decision 14.37). It is here, in the leaf
//! and without tonic, so a component's trait, its in-process client and its
//! gRPC client answer the one type; angzarr-proto-status turns it into a
//! gRPC status and back. [`Deadline`] is the one form of how long a call
//! may take, which every service's trait takes beside its message.
//!
//! [`time`] has the types that angzarr's public interface gives instants and
//! durations, `jiff`'s [`Timestamp`](time::Timestamp) and
//! [`SignedDuration`](time::SignedDuration), which can be compared and
//! calculated with; [`WireTime`](time::WireTime), the one way between them and
//! the wire's; and [`TimeLimit`](time::TimeLimit), what every method that
//! takes a duration takes.
//!
//! [`MaybeSend`], [`MaybeSync`] and [`BoxFuture`] are the one bound that
//! differs by target: `Send` (or `Sync`) on every target but `wasm32`, and
//! nothing there. They are hand-written, not generated, and are here, in
//! the leaf, so the sibling proto crates reach the same definition that
//! angzarr-ports and angzarr-router re-export. [`Spawn`], the host's
//! executor, is bounded by them and is here beside them, so every crate
//! that starts a task takes the one trait (angzarr-ports and
//! angzarr-embedded re-export it).
//!
//! [`protos`] embeds the `.proto` sources themselves, for dependents whose
//! own protos import angzarr's (the `component`, `command` and `fact`
//! options), and [`FILE_DESCRIPTOR_SET`] their compiled descriptors,
//! for a gRPC reflection server.
//!
//! A dependency leaf (beyond prost, only `bytes`, `uuid` and `jiff` without
//! default features and rust-support's pure `tidemark` registry) that builds for
//! `wasm32-unknown-unknown`.
//!
//! Module nesting mirrors proto package segments exactly so prost's
//! cross-package `super::` references resolve.

pub mod io {
    pub mod angzarr {
        // The spec's proto comments are prose, not rustdoc lists; and the
        // generated code, prost's and build.rs's, not hand-written, whose
        // one match per reason key (`as_str_name`, `from_str_name`, `args`,
        // `surface`) is as long as the spec's list of keys and trips the
        // shared crates' `too_many_lines` (the root Cargo.toml's
        // [workspace.lints]). The one stated exemption, at its include site,
        // as angzarr-proto-component's and
        // angzarr-proto-transport-distributed's generated code has it.
        #[allow(
            clippy::doc_overindented_list_items,
            clippy::doc_lazy_continuation,
            clippy::too_many_lines
        )]
        pub mod v1 {
            include!(concat!(env!("OUT_DIR"), "/io.angzarr.v1.rs"));
            // Each reason key's args and surface (`AngzarrReason::args`,
            // `AngzarrReason::surface`) and the `reason_args` name
            // constants, from reasons.proto's `(reason)` options (decisions
            // 14.60 and 14.104; build.rs).
            include!(concat!(env!("OUT_DIR"), "/reason_args.rs"));
        }
    }
}

/// The vendored googleapis types core's protos import: `google.rpc.Code`,
/// the type of a reason key's `grpc_status` (decision 14.104).
pub mod google {
    /// The well-known `Any` as it is on the wire (google/protobuf/any.proto),
    /// with a `Bytes` value: what [`crate::Any`] reads and writes by.
    pub(crate) mod protobuf {
        include!(concat!(env!("OUT_DIR"), "/google.protobuf.rs"));
    }

    pub mod rpc {
        // googleapis' comments are prose, not rustdoc lists.
        #[allow(clippy::doc_overindented_list_items, clippy::doc_lazy_continuation)]
        mod generated {
            include!(concat!(env!("OUT_DIR"), "/google.rpc.rs"));
        }
        pub use generated::Code;
    }
}

/// How a reason key surfaces, as its `(io.angzarr.v1.reason)` option's
/// `surfaces` oneof declares it (decisions 14.91 and 14.104): the
/// `google.rpc.Code` it travels with, or a readiness refusal, which never
/// travels as a status and is logged and alerted as the coordinator's
/// readiness (docs/design/component-registration.md §6).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum ReasonSurface {
    GrpcStatus(google::rpc::Code),
    Readiness,
}

impl ReasonSurface {
    /// The status a key of this surface travels with; none for a readiness
    /// refusal.
    pub fn status(self) -> Option<google::rpc::Code> {
        match self {
            ReasonSurface::GrpcStatus(code) => Some(code),
            ReasonSurface::Readiness => None,
        }
    }
}

pub use any::Any;
pub use coded_error::{CodedError, FoldAt, PayloadKind, RetryableStatus};
pub use deadline::Deadline;
pub use io::angzarr::v1;
pub use send::{BoxFuture, MaybeSend, MaybeSync, Spawn};

/// The encoded `google.protobuf.FileDescriptorSet` of every file this
/// crate was generated from, with their imports: what a gRPC reflection
/// server (`tonic-reflection`'s `register_encoded_file_descriptor_set`)
/// serves.
pub const FILE_DESCRIPTOR_SET: &[u8] =
    include_bytes!(concat!(env!("OUT_DIR"), "/file_descriptor_set.bin"));

/// The spec's en-US Fluent catalog of core's reason keys
/// (`io/angzarr/v1/reasons.en-US.ftl`; decisions 14.60 and 14.64): its name
/// and its text, as each crate with codes exports its `EN_US`. Every
/// message id is a live key of core's, verbatim
/// (`ANGZARR_REASON_DUPLICATE_COMPONENT`), and its variables are args the
/// key declares. A runtime adds it, and the catalog of each transport it
/// links, to the catalogs it renders from; no runtime keeps English of its
/// own for a key.
pub const REASONS_EN_US: (&str, &str) = (
    "angzarr-reasons",
    include_str!(concat!(env!("OUT_DIR"), "/reasons.en-US.ftl")),
);

/// The args a core reason key declares (decision 14.60), by the key's full
/// name (`ANGZARR_REASON_PAYLOAD_UNDECODABLE`): `None` for a name that is no
/// live key of core's `AngzarrReason` (an aggregate's own code, a transport's
/// key, or the `UNSPECIFIED`).
pub fn reason_key_args(key: &str) -> Option<&'static [&'static str]> {
    v1::AngzarrReason::from_str_name(key)
        .filter(|r| *r != v1::AngzarrReason::Unspecified)
        .map(v1::AngzarrReason::args)
}

mod any;
mod coded_error;
mod deadline;
mod diagnostic;
mod edition;
pub mod ids;
#[doc(hidden)]
pub mod payload;
pub mod protos;
mod send;
mod sequence;
pub mod time;
pub mod unreachable;
pub mod wire;
mod wire_fields;

pub use uuid;
