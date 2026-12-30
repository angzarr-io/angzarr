//! angzarr's component contract, `io.angzarr.component.v1` (decisions
//! 14.64 and 14.78): what each kind of business logic takes and answers
//! (docs/design/handler-contract.md), and the services a business process
//! serves for its one component, each a trait, and nothing tied to how they
//! are reached.
//!
//! - **Command handler** (an aggregate's): `Handle` takes a command and its
//!   stream's history ([`calls::HandleCall`], with the `window` of an
//!   AGGREGATE_HANDLES command)
//!   and answers `HandleResponse`, accepted with its events or refused with
//!   a typed refusal (decision 14.124); `Record` takes a fact
//!   ([`calls::RecordCall`]) and answers accepted only (decision 14.121).
//! - **Policy**: `React` on one event ([`calls::EventCall`]) answers `Output`s (a stream,
//!   a command or fact arm, and the event that caused it); `HandleRefusal`, the
//!   one refusal callback, answers a fact.
//! - **Reactor** (decision 14.173): `Verdict` on one trigger or refusal
//!   answers DELIVER or SKIP (with SKIP, the applied effect's outputs);
//!   `React` and `HandleRefusal` run the effect, answering as a policy's.
//! - **Projector**: `Project`. **Upcaster**: `Upcast`. **Component**:
//!   `Describe`, answering core's `ComponentDescriptor`.
//!
//! `v1::CommandHandlerService`, and so on for every service, is the trait
//! generated from it: its message and a `Deadline` in, the message or a
//! `CodedError` out, tonic-free. Each call to business logic is one gRPC
//! stream for one thing (handler-contract.md section 9), and the trait takes
//! that thing whole: only the gRPC client and server know of its parts
//! ([`calls`]). A policy and a projector have one stream for the events of one
//! delivery, and the trait is called for each. With feature `services`, the tonic stubs and,
//! over them, `v1::command_handler_service_grpc::{Client, Server}`: the trait
//! reached over gRPC, and an implementation of it served. Without it, the
//! messages and the traits alone, as angzarr-router, the business-side
//! dispatcher, takes them. Every message carries core's books read-only
//! (`angzarr_proto::v1`, re-exported as [`angzarr_proto`]). So one set of
//! types serves the kernel in process and a child or a coordinator over
//! gRPC. angzarr-embedded's host
//! uses it to reach its non-Rust children; the distributed transport uses it
//! to call remote handlers. No `connect` is generated: hand a client the
//! channel your transport made (`XClient::new(channel)`).
//! `v1::command_handler_service_calls`, and so on, name each service's calls
//! by their gRPC paths.
//!
//! A call every implementation must answer has no default, so leaving out a
//! component's main call does not compile (one the spec asks of some
//! components alone answers that it is missing):
//!
//! ```compile_fail,E0046
//! struct Nothing;
//! impl angzarr_proto_component::v1::PolicyService for Nothing {}
//! ```
//!
//! The method paths are the package's:
//! `/io.angzarr.component.v1.CommandHandlerService/Handle`.

pub use angzarr_proto;

pub mod calls;

// The spec's proto comments are prose, not rustdoc lists; and
// tonic-prost-build's code, not ours, whose routers' long, deeply nested
// `call` arms trip the shared crates' complexity lints (the root
// Cargo.toml's [workspace.lints]). The one stated exemption, at its include
// site, as angzarr-proto's `grpc` feature had it before decision 14.64 moved
// the stubs here. Core's messages are extern-pathed, so the module needs no
// nesting by package.
#[allow(
    clippy::doc_overindented_list_items,
    clippy::doc_lazy_continuation,
    clippy::too_many_lines,
    clippy::excessive_nesting,
    clippy::cognitive_complexity
)]
pub mod v1 {
    include!(concat!(env!("OUT_DIR"), "/io.angzarr.component.v1.rs"));
    pub use crate::calls::{
        Delivery, EventCall, HandleCall, History, Parts, RecordCall, UpcastCall,
    };
}

/// The encoded `google.protobuf.FileDescriptorSet` of the component
/// contract's files, with their imports: what a gRPC reflection server
/// serves for these services.
pub const FILE_DESCRIPTOR_SET: &[u8] =
    include_bytes!(concat!(env!("OUT_DIR"), "/file_descriptor_set.bin"));

#[cfg(target_arch = "wasm32")]
#[path = "service_wasm.test.rs"]
mod wasm_contract;
