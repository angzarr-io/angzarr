//! The coordinators' gRPC server, shared by the embedded and the
//! distributed runtimes: the one core crate that links tonic and tokio. It
//! starts no runtime and no task of its own: each task it starts (a
//! listener's serve, a subscription's served half) is handed to the host's
//! spawner ([`Spawn`](angzarr_ports::Spawn)), given to [`Server::builder`]
//! and [`Edge::new`].
//!
//! - [`Edge`]: an [`angzarr_coordinator::Coordinator`] (commands, reads and
//!   gate) served. With the `commands` feature it is a
//!   `CommandHandlerCoordinatorService` (`Handle` and
//!   `HandleSync` for commands, `Record` and `RecordSync` for facts, each
//!   input of either provenance, through the gate; a business refusal is an
//!   OK answer carrying the typed refusal, never a status); with `reads`, an
//!   `EventQueryService` (`GetEvents`, and `ListStreams` with its aggregate
//!   filter, each stream one the caller may list, a caller that may not
//!   list refused PERMISSION_DENIED; `GetEventBook` and a query from a
//!   time are UNIMPLEMENTED, keyed). On every request the arrival is
//!   the one its listener declared ([`arrival_of`]) and the credential is
//!   the `authorization` bearer ([`bearer`]), handed to the gate's
//!   `identify`; a refused request is the status the gate's contract names
//!   (UNAUTHENTICATED for a bad or revoked credential; PERMISSION_DENIED,
//!   naming the operation, for a request the caller is not allowed, a
//!   denied read of a stream included; the endpoint's own unknown-aggregate,
//!   or for a read an absent stream, for an aggregate beyond the arrival's
//!   reach). [`Server::add_edge`]
//!   adds the services.
//! - With `subscribe` (off by default; it needs `reads`), an
//!   `EventStreamService`: `Subscribe` to one stream (`StreamFrom`) or to
//!   every stream of one aggregate (`AggregateFrom`), served by
//!   [`Server::add_event_stream`] for a read half that [`Follows`].
//!   - **It is live only.** A subscriber is told first that it is connected,
//!     then sent what commits once its call is answered, and nothing older:
//!     connecting asks the store for nothing, and no request names a place to begin at. History is `GetEvents`'. A
//!     subscriber that was away finds a stream's events past its own position
//!     when that stream is next written, and reads what it missed of it; one
//!     never written again, a delete missed among them, is management's
//!     backfill's to bring.
//!   - The store tells of each commit which streams it wrote, with the events
//!     (`angzarr_ports::CommitNotify::follow`); each subscription sends those
//!     alone under their stream's cover, upcast and cut as GetEvents answers
//!     them, and reads only those that the store dropped on the way. A commit of another process is not told of: the
//!     store is served by the process that writes it.
//!   - An event that cannot be upcast is told of without it: a book of its
//!     stream's cover and `next_sequence`, with no pages. The subscriber's own
//!     read of the stream fails, and holds that stream; the subscription goes
//!     on. A store that cannot be read ends it with why.
//!   - The gate is asked as for a subscribe read (`ReadOp::Subscribe`). Its
//!     `still_valid` is asked again before each book is sent, and besides every
//!     [`Follow::revalidate`], whatever the subscription waits for, and a
//!     revoked caller's stream ends UNAUTHENTICATED. A subscription the caller
//!     may not have (the operation, or the stream it names) is refused
//!     PERMISSION_DENIED at the call; a stream beyond the arrival's reach is
//!     an absent one that never grows (the call accepted, nothing of it
//!     delivered, the stream open until the caller leaves or is revoked); an
//!     aggregate subscription is sent only the streams the caller may follow,
//!     asked again before each book, and one to a stream the caller may follow
//!     no longer ends PERMISSION_DENIED.
//!   - The server's stop ends every subscription, UNAVAILABLE
//!     `ANGZARR_REASON_COMPONENT_STOPPED` naming its aggregate, as a call is
//!     then refused, after what the subscriber was sent before. A stop
//!     with no grace waits until each has read that, so one that does not read
//!     holds it up; one with a grace cuts it off.
//!   - Each subscriber's server-side buffer holds at most [`Follow::buffer`]
//!     books, bounded in number and not in size (one is up to 3 MiB, or a
//!     single larger event), beside one read of up to 1000 events; when it is
//!     full the subscription goes no further until the subscriber takes one
//!     (backpressure; what the store tells meanwhile is one entry for each
//!     stream written, however many commits, and its events up to a limit). A buffer that stays full for
//!     [`Follow::patience`] drops the subscriber: its stream ends
//!     RESOURCE_EXHAUSTED `DISTRIBUTED_REASON_SUBSCRIBER_TOO_SLOW` after the
//!     books it holds (C-0956; EventStoreDB drops a slow subscriber the same
//!     way). The system over one subscriber: no writer and no other subscriber
//!     ever waits for a slow one. The stream's last item (that drop, a
//!     revocation, a failed read) has a slot of its own, so it never waits on
//!     the subscriber either.
//!   - Each subscription's served half is a task handed to the spawner the
//!     [`Edge`] was given.
//! - [`Server`]: the builder, given the host's spawner. Each listener is
//!   served on a task handed to it; within that task tonic serves each
//!   connection (and does each TLS handshake) on a task it starts on tokio
//!   itself, tonic's server having no executor to give ([`Running`]), so
//!   the spawner runs its tasks on a tokio runtime. Services are added once and served on every
//!   [`Listener`], and can come once the server runs ([`Running::serves`]); `grpc.health.v1.Health` is always served, with the
//!   runtime's named statuses (decision 14.164): `angzarr-liveness`,
//!   `angzarr-readiness` and the overall `""`, registered before any
//!   listener serves and following the runtime's conditions
//!   ([`Server::runtime`]) until shutdown, which drains readiness first and
//!   takes liveness down last; [`Running::health`] lets the composition set
//!   any other name's status while it runs.
//! - [`RuntimeReadiness`]: `ReadinessAdminService`'s `GetRuntimeReadiness`
//!   over the same conditions, for the host to add as a service; a
//!   component's readiness and a catch-up are UNIMPLEMENTED there. [`Server::bind`] gives a
//!   [`Running`] server, its [`Bound`] endpoints reported, stopped by
//!   [`Running::shutdown`] (graceful, unbounded: it waits for a client that
//!   does not read what it is sent), by
//!   [`Running::shutdown_within`] (graceful for a grace, then every
//!   connection still open is ended) or by dropping it (every connection
//!   ended at once). No connection's task outlives a stop, so nothing a
//!   service holds is kept by a call the stop cut.
//! - Listener policy. A Unix socket is mode 0600 in a directory of mode
//!   0700 that we own (created if missing); a stale socket file is replaced,
//!   a live one refused, a file that is not a socket never touched; the
//!   socket is removed on shutdown and on drop. TCP listens where it is
//!   told. A listener the host bound itself is served through
//!   [`Listener::incoming`] (its connections, the arrival it declares): the
//!   server binds nothing for it and its socket policy is the host's. A
//!   host that serves the services from a tonic server of its own declares
//!   their arrival with [`DeclareArrival`]. The [`Arrival`] is declared per listener: loopback by default
//!   for a Unix socket, from the bind address for TCP (loopback bind:
//!   loopback, wider: ip); declaring loopback on a wider bind is a
//!   [`ListenError`] at bind, declaring wider than the bind is allowed (the
//!   container bridge is TCP declared [`Arrival::Ip`]). The arrival of a
//!   request is [`arrival_of`]; it is never derived from a peer address.
//! - TLS (the `tls` feature, off by default; tonic's `tls-ring`, ring the one
//!   crypto provider): `Listener::tcp(addr).tls(ServerTlsConfig)` makes the
//!   server do the handshake on that listener. On a Unix socket it is
//!   [`ListenError::TlsOnUds`], and a config the TLS layer rejects is
//!   [`ListenError::TlsConfig`], both at bind. Without the feature, or
//!   without the option, a listener serves as it always did.
//! - Limits, per listener, each with a default (`Listener::DEFAULT_*`) and a
//!   builder method, on TCP (plain and TLS) and Unix sockets alike:
//!   `Listener::tls_handshake_timeout`
//!   (10 s, the `tls` feature; a client that never completes its handshake
//!   is dropped), [`Listener::keepalive`] (an HTTP/2 PING every 60 s, the
//!   connection closed when one goes unanswered for 20 s),
//!   [`Listener::max_connection_age`] with its mandatory, never-zero
//!   [`Listener::max_connection_age_grace`] (1 hour plus 30 s; tonic sends
//!   no GOAWAY and hard-closes the connection then, cutting calls in flight;
//!   a zero grace is [`ListenError::ZeroConnectionAgeGrace`] at bind, since
//!   tonic panics on an age without a grace),
//!   [`Listener::request_timeout`] (none: the client's `grpc-timeout`
//!   alone; when set, the shorter of the two) and
//!   [`Listener::max_concurrent_streams`] (200 per connection, advertised in
//!   SETTINGS; a stream beyond it is REFUSED_STREAM). Against tonic's own
//!   defaults, what changes is: a handshake timeout, keepalive pings, a
//!   connection age, and a stream limit where tonic advertises none. Each is tonic's own knob.
//! - [`Keepalive`]: the pings by which a distributed coordinator notices that
//!   the machine of a component that it drives has vanished.
//! - [`status_of`]: any [`Refusal`](angzarr_coordinator_base::Refusal) as
//!   a `tonic::Status` (angzarr-proto-status's `to_status`): its code, its
//!   key as the message, and a `google.rpc.ErrorInfo` with the key as reason
//!   and the args as metadata (a business refusal is never a status: it is
//!   an OK answer's refused arm, decision 14.124).
//! - [`bearer`]: the bearer credential read from a request's metadata,
//!   opaque and redacted ([`Bearer`]).
//!
//! [`Arrival`] and [`Reach`] are the coordinator edge's own types,
//! re-exported.

mod arrival;
mod bearer;
mod current;
mod deadline;
mod edge;
mod error;
mod keepalive;
mod limits;
#[cfg(test)]
#[path = "on_tokio.test.rs"]
mod on_tokio;
mod runtime;
mod server;
mod severance;
mod status;
#[cfg(unix)]
mod uds;

#[cfg(feature = "commands")]
mod command;
#[cfg(feature = "reads")]
mod query;
#[cfg(feature = "subscribe")]
mod subscribe;

/// The read half [`Edge`] serves the query service over.
#[cfg(feature = "reads")]
pub use angzarr_coordinator::{Queries, ServedReads};
pub use arrival::{arrival_for_bind, arrival_of, Arrival, DeclareArrival, Reach};
pub use bearer::{bearer, AuthorizationError, Bearer};
pub use edge::Edge;
pub use error::ListenError;
pub use keepalive::Keepalive;
pub use runtime::RuntimeReadiness;
pub use server::{Bound, BoundEndpoint, Health, HealthStatus, Listener, Running, Server};
pub use status::status_of;
#[cfg(feature = "subscribe")]
pub use subscribe::{Follow, Follows};

/// The `tracing` target of a listener that ended: at error, naming the
/// listener (`listener`), whether the server was still running
/// (`early`) and tonic's text (`ext_err_txt`, empty for a listener whose
/// connections ended).
pub const LISTENER: &str = "angzarr_coordinator_grpc::listener";

/// This crate's en-US Fluent catalog, its name first: what a runtime that
/// shows these errors embeds to render them (`locales/en-US/messages.ftl`,
/// its ids under the crate's package name; `coded_diagnostic::build`).
pub const EN_US: (&str, &str) = (
    env!("CARGO_PKG_NAME"),
    include_str!(concat!(env!("OUT_DIR"), "/en-US.ftl")),
);

/// This crate's catalogs by locale, under the same name: every
/// `locales/<locale>/messages.ftl`. en-US alone ships.
pub const LOCALES: (&str, &[(&str, &str)]) = (
    env!("CARGO_PKG_NAME"),
    include!(concat!(env!("OUT_DIR"), "/locales.rs")),
);

/// One value of every error variant, each once, for the catalog parity
/// test: each one's code must have a message in every locale, using
/// exactly its args ([`coded_diagnostic::catalog::check`]).
pub fn diagnostic_samples() -> Vec<Box<dyn coded_diagnostic::Diagnostic>> {
    let listen = error::samples()
        .into_iter()
        .map(|e| Box::new(e) as Box<dyn coded_diagnostic::Diagnostic>);
    let authorization = bearer::samples()
        .into_iter()
        .map(|e| Box::new(e) as Box<dyn coded_diagnostic::Diagnostic>);
    let samples = listen.chain(authorization);
    #[cfg(feature = "reads")]
    let samples = samples.chain(
        query::samples()
            .into_iter()
            .map(|e| Box::new(e) as Box<dyn coded_diagnostic::Diagnostic>),
    );
    samples.collect()
}

/// The coordinators' shared vocabulary, as this crate uses it.
pub use angzarr_coordinator_base;
/// The diagnostic crate every error here implements, as this crate uses it.
pub use coded_diagnostic;
