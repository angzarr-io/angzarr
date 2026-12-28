//! A coordinator elsewhere, reached over gRPC, for an aggregate whose
//! streams another process owns ([`Registry::remote`]): the generated
//! client of `CommandHandlerCoordinatorService`, as every service has, and that
//! of its `StreamAdminService`, which a delete of one of those streams goes to.
//!
//! The caller makes tonic's clients: its channel (a Unix socket, TCP, TLS:
//! the transport is the composition root's), its message limits, and the
//! `Interceptor` every call goes through, if any: the credential the
//! server's gate identifies is its to add
//! (angzarr-proto-transport-distributed's `BearerInterceptor` presents a
//! bearer). Who may claim a produced provenance is that gate's to enforce
//! (decision 14.121), so a process whose kernel steps a policy into a remote
//! aggregate presents a credential its gate admits.
//!
//! The channel is to be given a time to connect in (`Endpoint::connect_timeout`, which
//! tonic leaves unset), shorter than the caller waits ([`Remote::limit`]). A machine
//! that is gone refuses nothing, so without it a call ends at the caller's limit, before
//! it is known to be connected, and counts as a try of the event that led to it; with
//! it, the coordinator was not reached, and the event waits. A connector of the host's own
//! keeps that time itself: of one that tonic cuts short it is not known what it had done.
//!
//! What comes back is read as any service's answer is
//! ([`angzarr_proto_status::call`]). A call that never reached the server is
//! `ANGZARR_REASON_HANDLER_UNAVAILABLE` for the name the client was made
//! with, which [`is_retryable`](crate::is_retryable) says to retry; one not
//! answered by its caller's deadline is `ANGZARR_REASON_DEADLINE_PASSED`.
//!
//! [`Registry::remote`]: angzarr_embedded::Registry::remote
//! [`Remote::limit`]: angzarr_embedded::Remote::limit

pub use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_grpc::Client as RemoteCoordinator;
pub use angzarr_proto_transport_distributed::v1::stream_admin_service_grpc::Client as RemoteStreams;

#[cfg(test)]
#[path = "coordinator.test.rs"]
mod tests;
