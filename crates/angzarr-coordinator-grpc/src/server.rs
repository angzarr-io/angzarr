//! The [`Server`] builder, its [`Listener`]s, and the [`Running`] server.

use std::net::SocketAddr;
use std::num::NonZeroU32;
use std::path::PathBuf;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_ports::{SignedDuration, Spawn, Time, TimeLimit};
use angzarr_proto::v1::RuntimeCondition;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, watch};
use tokio_stream::wrappers::TcpListenerStream;
#[cfg(unix)]
use tokio_stream::wrappers::UnixListenerStream;
use tokio_stream::StreamExt;
use tonic::codegen::http;
use tonic::codegen::Service;
use tonic::server::NamedService;
use tonic::service::Routes;
use tonic_health::server::HealthReporter;
use tonic_health::ServingStatus;

use crate::arrival::arrival_for_bind;
use crate::current::Current;
use crate::deadline::Deadline;
use crate::limits::Limits;
use crate::severance::{Lease, Leased, Severable, Severance};
#[cfg(unix)]
use crate::uds::{self, OwnedSocket};
use crate::{Arrival, DeclareArrival, ListenError};

/// Where a listener listens.
#[derive(Debug)]
enum Address {
    Uds(PathBuf),
    Tcp(SocketAddr),
    /// A TCP listener that the host bound.
    Bound(std::net::TcpListener),
    /// The connections a listener the host bound accepts.
    Incoming(Incoming),
}

/// How a listener the host bound is served: its connections, handed to
/// [`Running::serve`] with the server's services, TLS and limits.
type ServeIncoming = Box<
    dyn FnOnce(&mut Running, Declared<Current>, Option<&Tls>, &Limits) -> Result<(), ListenError>
        + Send,
>;

/// The connections of a listener the host bound ([`Listener::incoming`]).
struct Incoming(ServeIncoming);

impl std::fmt::Debug for Incoming {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Incoming")
    }
}

/// One listener: a Unix socket or a TCP address the server binds, or the
/// connections of one the host bound ([`Listener::incoming`]), and the
/// [`Arrival`] its requests are declared to have.
///
/// A Unix socket declares loopback unless told otherwise; a TCP listener
/// declares what its bind address is (loopback for a loopback address,
/// ip for a wider one). Declaring wider than the bind is allowed (a
/// container bridge is a TCP listener declared [`Arrival::Ip`]); declaring
/// loopback on a bind that is not loopback is an error at bind.
///
/// Every listener has limits, each at its documented default until a
/// builder method sets it: how long a TLS handshake may take
/// (`Listener::tls_handshake_timeout`, with the `tls` feature), how a peer
/// that stopped answering is found ([`Listener::keepalive`]), how long a
/// connection may live ([`Listener::max_connection_age`] plus
/// [`Listener::max_connection_age_grace`]), how long a
/// request may take ([`Listener::request_timeout`], none by default) and
/// how many streams one connection may have open
/// ([`Listener::max_concurrent_streams`]).
#[derive(Debug)]
pub struct Listener {
    address: Address,
    declared: Option<Arrival>,
    pub(crate) limits: Limits,
    #[cfg(feature = "tls")]
    tls: Option<tonic::transport::ServerTlsConfig>,
}

impl Listener {
    /// A Unix socket at `path`: mode 0600, in a directory of mode 0700 we
    /// own (created if missing), a stale socket file replaced and a live
    /// one refused. On a platform without Unix sockets its bind is refused,
    /// [`ListenError::Io`] with the system's unsupported error.
    pub fn uds(path: impl Into<PathBuf>) -> Listener {
        Listener {
            address: Address::Uds(path.into()),
            declared: None,
            limits: Limits::default(),
            #[cfg(feature = "tls")]
            tls: None,
        }
    }

    /// A TCP listener on `addr` (port 0 takes a free one; [`Bound`] says
    /// which).
    pub fn tcp(addr: SocketAddr) -> Listener {
        Listener {
            address: Address::Tcp(addr),
            declared: None,
            limits: Limits::default(),
            #[cfg(feature = "tls")]
            tls: None,
        }
    }

    /// The TCP listener `bound`, which the host bound itself, before it had what is served
    /// there: a connection made since then waits, and is served once the server is. In all
    /// else it is as [`Listener::tcp`] on the address that it is bound to, and the server
    /// closes it as it stops.
    pub fn bound(bound: std::net::TcpListener) -> Listener {
        Listener {
            address: Address::Bound(bound),
            declared: None,
            limits: Limits::default(),
            #[cfg(feature = "tls")]
            tls: None,
        }
    }

    /// The connections `incoming` yields, from a listener the host bound
    /// itself (systemd or launchd socket activation, a descriptor passed
    /// in, a Unix socket under a policy of its own), its requests declared
    /// `arrival`: tonic's `serve_with_incoming`, the server binding
    /// nothing. The host's listener is its own to close; the server stops
    /// taking its connections at shutdown, and holds none past it.
    pub fn incoming<I, IO, IE>(incoming: I, arrival: Arrival) -> Listener
    where
        I: tokio_stream::Stream<Item = Result<IO, IE>> + Send + 'static,
        IO: tokio::io::AsyncRead
            + tokio::io::AsyncWrite
            + tonic::transport::server::Connected
            + Unpin
            + Send
            + 'static,
        IE: Into<Box<dyn std::error::Error + Send + Sync>> + 'static,
    {
        let serve: ServeIncoming = Box::new(move |running, service, tls, limits| {
            running.serve(("incoming".to_string(), service), incoming, tls, limits)
        });
        Listener {
            address: Address::Incoming(Incoming(serve)),
            declared: Some(arrival),
            limits: Limits::default(),
            #[cfg(feature = "tls")]
            tls: None,
        }
    }

    /// Serve TLS on this listener: the server does the handshake with the
    /// identity (and client-certificate policy) `config` holds. TLS is for
    /// a TCP listener; on a Unix socket it is refused at bind
    /// ([`ListenError::TlsOnUds`]), as is a config the TLS layer rejects
    /// ([`ListenError::TlsConfig`]). Needs the `tls` feature.
    #[cfg(feature = "tls")]
    pub fn tls(mut self, config: tonic::transport::ServerTlsConfig) -> Listener {
        self.tls = Some(config);
        self
    }

    /// How long a TLS handshake may take by default.
    #[cfg(feature = "tls")]
    pub const DEFAULT_TLS_HANDSHAKE_TIMEOUT: SignedDuration = SignedDuration::from_secs(10);
    /// How long a connection is quiet before the server pings it, by
    /// default.
    pub const DEFAULT_KEEPALIVE_INTERVAL: SignedDuration = SignedDuration::from_secs(60);
    /// How long the server waits for a ping's acknowledgement, by default.
    pub const DEFAULT_KEEPALIVE_TIMEOUT: SignedDuration = SignedDuration::from_secs(20);
    /// How long a connection may live by default, before its grace.
    pub const DEFAULT_MAX_CONNECTION_AGE: SignedDuration = SignedDuration::from_secs(60 * 60);
    /// The grace after a connection's age by default: 30 s, long enough for
    /// a unary call begun just before the age to end, short against the
    /// hour, and never zero (see [`Listener::max_connection_age_grace`]).
    pub const DEFAULT_MAX_CONNECTION_AGE_GRACE: SignedDuration = SignedDuration::from_secs(30);
    /// How many streams one connection may have open at once by default
    /// (hyper's own default, which tonic would otherwise lift).
    pub const DEFAULT_MAX_CONCURRENT_STREAMS: u32 = 200;

    /// Drop a connection whose TLS handshake has not completed within
    /// `timeout` (default [`Listener::DEFAULT_TLS_HANDSHAKE_TIMEOUT`]): a
    /// client that connects and never says hello is not held open.
    /// It replaces any timeout set on the listener's `ServerTlsConfig`; a
    /// listener without TLS has no handshake, so nothing to time. Zero is
    /// refused at bind ([`ListenError::ZeroLimit`]). Needs the `tls` feature.
    #[cfg(feature = "tls")]
    pub fn tls_handshake_timeout(mut self, timeout: impl Into<TimeLimit>) -> Listener {
        self.limits.tls_handshake_timeout = timeout.into().into();
        self
    }

    /// Ping a connection every `interval` (HTTP/2 PING, idle or not), and
    /// close it when a ping is not acknowledged within `timeout` (defaults
    /// [`Listener::DEFAULT_KEEPALIVE_INTERVAL`] and
    /// [`Listener::DEFAULT_KEEPALIVE_TIMEOUT`]). A peer that is alive
    /// answers and is kept, however long it is idle; one that went silent
    /// (gone, stalled, or never speaking HTTP/2 past its preface) is closed.
    /// Zero for either is refused at bind ([`ListenError::ZeroLimit`]).
    pub fn keepalive(
        mut self,
        interval: impl Into<TimeLimit>,
        timeout: impl Into<TimeLimit>,
    ) -> Listener {
        self.limits.keepalive_interval = interval.into().into();
        self.limits.keepalive_timeout = timeout.into().into();
        self
    }

    /// Close a connection once it has lived `age` plus its grace
    /// ([`Listener::max_connection_age_grace`]), busy or idle (default
    /// [`Listener::DEFAULT_MAX_CONNECTION_AGE`]): no connection lives
    /// forever, however well it answers its pings. The age is always applied
    /// with its grace.
    ///
    /// What tonic (0.14.5, and the same code in 0.14.9) does with it is
    /// cruder than its docs say: it sends no GOAWAY, and hard-closes the
    /// connection when age plus grace has passed, so a call still in flight
    /// then is cut with a transport error (the client's next call opens a
    /// new connection). That is a known tonic bug, accepted here.
    pub fn max_connection_age(mut self, age: impl Into<TimeLimit>) -> Listener {
        self.limits.max_connection_age = age.into().into();
        self
    }

    /// The grace added to the connection's age before it is closed (default
    /// [`Listener::DEFAULT_MAX_CONNECTION_AGE_GRACE`]). It is mandatory and
    /// never zero: tonic with an age and no grace panics in the
    /// connection's task once the age passes (`async fn resumed after
    /// completion`; under `panic = "abort"`, the process). A zero grace is
    /// refused at bind ([`ListenError::ZeroConnectionAgeGrace`]).
    pub fn max_connection_age_grace(mut self, grace: impl Into<TimeLimit>) -> Listener {
        self.limits.max_connection_age_grace = grace.into().into();
        self
    }

    /// Cut a request whose handler has not answered within `timeout`. By
    /// default there is none, and the client's own `grpc-timeout` is the
    /// only deadline (it still applies, the shorter one winning). A call cut
    /// at either is answered `ANGZARR_REASON_DEADLINE_PASSED`
    /// (DEADLINE_EXCEEDED; its arg `deadline`, the instant it fell, RFC 3339
    /// in UTC; decision 14.156), and its handler is dropped; except that
    /// tonic keeps a caller's `grpc-timeout` too, and where its own timer is
    /// seen first the answer is tonic's bare CANCELLED. A call with no
    /// `grpc-timeout` is always answered the key. A streaming response is
    /// timed until its headers, not over its whole body. Zero is refused at bind
    /// ([`ListenError::ZeroLimit`]).
    pub fn request_timeout(mut self, timeout: impl Into<TimeLimit>) -> Listener {
        self.limits.request_timeout = Some(timeout.into().into());
        self
    }

    /// Allow at most `max` streams open at once on one connection (HTTP/2
    /// `SETTINGS_MAX_CONCURRENT_STREAMS`, default
    /// [`Listener::DEFAULT_MAX_CONCURRENT_STREAMS`]). The client is told;
    /// a client that keeps to it holds its further calls until a stream
    /// ends, and a stream opened beyond it is reset with REFUSED_STREAM.
    pub fn max_concurrent_streams(mut self, max: NonZeroU32) -> Listener {
        self.limits.max_concurrent_streams = max;
        self
    }

    /// Declare the listener's arrival, in place of the default.
    pub fn declare(mut self, arrival: Arrival) -> Listener {
        self.declared = Some(arrival);
        self
    }

    /// The arrival this listener declares: as told, else by the default of
    /// its kind (a host's listener is always told).
    fn arrival(&self) -> Arrival {
        let by_kind = match &self.address {
            Address::Uds(_) => Arrival::Loopback,
            Address::Tcp(_) | Address::Bound(_) | Address::Incoming(_) => {
                self.tcp_addr().map_or(Arrival::Ip, arrival_for_bind)
            }
        };
        self.declared.unwrap_or(by_kind)
    }

    /// The address that it is bound to, or will be, where that is known.
    fn tcp_addr(&self) -> Option<SocketAddr> {
        match &self.address {
            Address::Tcp(addr) => Some(*addr),
            Address::Bound(bound) => bound.local_addr().ok(),
            Address::Uds(_) | Address::Incoming(_) => None,
        }
    }

    /// Refuse a zero connection-age grace, a time limit of zero, a loopback declaration on a
    /// bind that is not loopback, TLS on a Unix socket, and a TLS
    /// configuration the TLS layer rejects.
    fn check(&self) -> Result<(), ListenError> {
        if self.limits.max_connection_age_grace.is_zero() {
            return Err(ListenError::ZeroConnectionAgeGrace);
        }
        if let Some(limit) = self.limits.zero() {
            return Err(ListenError::ZeroLimit { limit });
        }
        #[cfg(feature = "tls")]
        if let Some(config) = &self.tls {
            match &self.address {
                Address::Uds(path) => {
                    return Err(ListenError::TlsOnUds {
                        path: path.display().to_string(),
                    })
                }
                Address::Tcp(_) | Address::Bound(_) | Address::Incoming(_) => {
                    tls_builder(config)?;
                }
            }
        }
        match self.tcp_addr() {
            Some(addr)
                if self.arrival() == Arrival::Loopback
                    && arrival_for_bind(addr) != Arrival::Loopback =>
            {
                Err(ListenError::LoopbackOnWideBind { addr })
            }
            _ => Ok(()),
        }
    }
}

/// A listener's TLS configuration: with the feature off, a type nothing
/// can make.
#[cfg(feature = "tls")]
type Tls = tonic::transport::ServerTlsConfig;
#[cfg(not(feature = "tls"))]
type Tls = std::convert::Infallible;

/// A tonic server builder that does the TLS handshake with `config`.
///
/// tonic panics on a config with no identity (it unwraps it), so that is
/// caught and told as the typed [`ListenError::TlsConfig`]; this relies on
/// unwinding panics.
#[cfg(feature = "tls")]
fn tls_builder(
    config: &tonic::transport::ServerTlsConfig,
) -> Result<tonic::transport::Server, ListenError> {
    let attempt = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        tonic::transport::Server::builder().tls_config(config.clone())
    }));
    match attempt {
        Ok(Ok(builder)) => Ok(builder),
        Ok(Err(error)) => Err(ListenError::TlsConfig {
            error: error.to_string(),
        }),
        Err(_) => Err(ListenError::TlsConfig {
            error: "the configuration has no identity".to_string(),
        }),
    }
}

/// One bound listener, as it is reported.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BoundEndpoint {
    /// A Unix socket.
    Uds { path: PathBuf, arrival: Arrival },
    /// A TCP listener, its address the one the system gave (a port 0 is
    /// the real port here).
    Tcp { addr: SocketAddr, arrival: Arrival },
    /// A listener the host bound ([`Listener::incoming`]): where, the host
    /// knows.
    Incoming { arrival: Arrival },
}

impl BoundEndpoint {
    /// The arrival its requests are declared to have.
    pub fn arrival(&self) -> Arrival {
        match self {
            BoundEndpoint::Uds { arrival, .. }
            | BoundEndpoint::Tcp { arrival, .. }
            | BoundEndpoint::Incoming { arrival } => *arrival,
        }
    }
}

/// Every listener a server bound, in the order they were added: what the
/// application writes to its endpoint file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Bound {
    endpoints: Vec<BoundEndpoint>,
}

impl Bound {
    /// The bound listeners.
    pub fn endpoints(&self) -> &[BoundEndpoint] {
        &self.endpoints
    }
}

/// The server's services behind its listeners: every request carries its
/// listener's declared [`Arrival`] as an extension ([`DeclareArrival`]).
/// Every copy of it, every request's future and every response's body holds
/// a lease of the server's [`Severance`], so the server knows when the last
/// of them is gone.
#[derive(Clone)]
struct Declared<S> {
    inner: DeclareArrival<S>,
    // Last, so it is dropped after the services.
    lease: Lease,
}

impl<S, B, E> Service<http::Request<B>> for Declared<S>
where
    S: Service<http::Request<B>, Response = http::Response<tonic::body::Body>, Error = E>,
{
    type Response = S::Response;
    type Error = E;
    type Future = Leased<<DeclareArrival<S> as Service<http::Request<B>>>::Future>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        Leased::new(self.inner.call(request), self.lease.clone())
    }
}

/// The server, being built: services, and the listeners they are served on.
/// It always serves `grpc.health.v1.Health`, with the runtime's named
/// statuses (decision 14.164): `angzarr-liveness`, `angzarr-readiness` and
/// the overall `""`, each following the runtime's conditions
/// ([`Server::runtime`]; a runtime with none given has none, so is ready).
pub struct Server {
    routes: Routes,
    /// The health service alone, which every server serves.
    base: Routes,
    health: HealthReporter,
    listeners: Vec<Listener>,
    spawn: Arc<dyn Spawn>,
    /// The host's time: each call's deadline and a shutdown's grace.
    time: Arc<dyn Time>,
    /// The runtime's conditions, when given ([`Server::runtime`]).
    runtime: Option<RuntimeConditions>,
    /// The server's stop ([`Running::stop`]): what serves for as long as the
    /// server does ends by it.
    pub(crate) stop: watch::Sender<bool>,
    /// The first time of a service added that is zero, by its name: refused at
    /// bind.
    pub(crate) zero_time: Option<&'static str>,
}

impl Server {
    /// A server with the health service and no listener, whose listeners
    /// are each served on a task handed to `spawn`, the host's spawner: the
    /// host's executor, never one this crate looks up. tonic serves each
    /// connection on tokio from within that task, so `spawn` runs its tasks
    /// on a tokio runtime (angzarr-embedded-host's `TokioSpawn`). Every
    /// wait the server keeps (a call's deadline, a shutdown's grace) is on
    /// `time`, the host's.
    pub fn builder(spawn: Arc<dyn Spawn>, time: Arc<dyn Time>) -> Server {
        let (health, service) = tonic_health::server::health_reporter();
        let base = Routes::new(service);
        Server {
            routes: base.clone(),
            base,
            health,
            listeners: Vec::new(),
            spawn,
            time,
            runtime: None,
            stop: watch::Sender::new(false),
            zero_time: None,
        }
    }

    /// The runtime whose health this server serves: its conditions, the
    /// runtime's own (an angzarr-embedded application's, a coordinator's),
    /// shared with it. Its statuses are set before the server serves and
    /// again at each change, until shutdown, by one task handed to the
    /// host's spawner ([`crate::runtime`]). A server given no runtime has
    /// no condition but its own STOPPING at shutdown, and follows nothing.
    pub fn runtime(mut self, conditions: RuntimeConditions) -> Server {
        self.runtime = Some(conditions);
        self
    }

    /// Serve `service` on every listener.
    pub fn add_service<S>(mut self, service: S) -> Server
    where
        S: Service<
                http::Request<tonic::body::Body>,
                Response = http::Response<tonic::body::Body>,
                Error = std::convert::Infallible,
            > + NamedService
            + Clone
            + Send
            + Sync
            + 'static,
        S::Future: Send + 'static,
    {
        self.routes = self.routes.add_service(service);
        self
    }

    /// Listen on `listener` too.
    pub fn listen(mut self, listener: Listener) -> Server {
        self.listeners.push(listener);
        self
    }

    /// Bind every listener, then serve. Every declaration is checked first
    /// (nothing is bound for a refused one), and a listener that fails to
    /// bind leaves no socket behind of the ones already bound. The
    /// runtime's three statuses are registered, as its conditions say,
    /// before any listener serves (a name not registered answers
    /// NOT_FOUND, which every probe counts a failure), and, for a runtime
    /// given ([`Server::runtime`]), followed at each change by a task
    /// handed to the host's spawner.
    pub async fn bind(self) -> Result<Running, ListenError> {
        for listener in &self.listeners {
            listener.check()?;
        }
        if let Some(limit) = self.zero_time {
            return Err(ListenError::ZeroLimit { limit });
        }
        let conditions = self.runtime.clone().unwrap_or_default();
        let seen = conditions.version();
        let served = crate::runtime::Served::new(self.health.clone(), conditions.clone());
        served.set().await;
        let current = Current::new(self.routes);
        let mut running = Running {
            base: self.base,
            current: current.clone(),
            bound: Bound {
                endpoints: Vec::new(),
            },
            health: self.health,
            conditions,
            served,
            stop: self.stop,
            severance: Severance::new(),
            spawn: self.spawn,
            time: self.time,
            tasks: Vec::new(),
            #[cfg(unix)]
            sockets: Vec::new(),
        };
        for listener in self.listeners {
            let arrival = listener.arrival();
            #[cfg(feature = "tls")]
            let tls = listener.tls.as_ref();
            #[cfg(not(feature = "tls"))]
            let tls = None;
            let service = Declared {
                inner: DeclareArrival::new(current.clone(), arrival),
                lease: running.severance.lease(),
            };
            match listener.address {
                #[cfg(unix)]
                Address::Uds(path) => {
                    let (bound, socket) = uds::bind(&path)?;
                    running.sockets.push(socket);
                    let incoming = UnixListenerStream::new(bound);
                    let named = path.display().to_string();
                    running.serve((named, service), incoming, tls, &listener.limits)?;
                    running
                        .bound
                        .endpoints
                        .push(BoundEndpoint::Uds { path, arrival });
                }
                // No Unix socket to bind: refused, and what is already
                // bound is let go with `running`.
                #[cfg(not(unix))]
                Address::Uds(path) => {
                    let _ = (service, tls);
                    return Err(ListenError::io("bind", path.display())(
                        std::io::ErrorKind::Unsupported.into(),
                    ));
                }
                Address::Tcp(addr) => {
                    let bound = TcpListener::bind(addr).await;
                    let bound = bound.map_err(ListenError::io("bind", addr))?;
                    running.serve_tcp((bound, arrival), service, tls, &listener.limits)?;
                }
                Address::Bound(bound) => {
                    let taken = bound.set_nonblocking(true);
                    let taken = taken.and_then(|()| TcpListener::from_std(bound));
                    let taken = taken.map_err(ListenError::io("bind", "bound"))?;
                    running.serve_tcp((taken, arrival), service, tls, &listener.limits)?;
                }
                Address::Incoming(Incoming(serve)) => {
                    serve(&mut running, service, tls, &listener.limits)?;
                    running
                        .bound
                        .endpoints
                        .push(BoundEndpoint::Incoming { arrival });
                }
            }
        }
        if self.runtime.is_some() {
            let follow =
                crate::runtime::follow(Arc::clone(&running.served), seen, running.stop.subscribe());
            running.spawn.spawn(Box::pin(follow));
        }
        Ok(running)
    }
}

/// `accepted`, each write to it sent at once. An answer is several small
/// writes; held back until the peer acknowledges the one before (Nagle), each
/// call would wait out the peer's delayed acknowledgement, 40 ms on Linux.
/// One that cannot be set so is one that is gone, which its first read says.
fn undelayed(accepted: std::io::Result<TcpStream>) -> std::io::Result<TcpStream> {
    accepted.inspect(|connection| {
        let _ = connection.set_nodelay(true);
    })
}

/// What a `grpc.health.v1` status says: the service answers, or it does not.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HealthStatus {
    Serving,
    NotServing,
}

impl HealthStatus {
    fn of(self) -> ServingStatus {
        match self {
            HealthStatus::Serving => ServingStatus::Serving,
            HealthStatus::NotServing => ServingStatus::NotServing,
        }
    }
}

/// A handle on the `grpc.health.v1.Health` service of a [`Running`] server,
/// for the composition to say whether what it serves is really working
/// (the listener knows only that it accepts). Cloneable and usable from any
/// task while the server runs. The server itself sets `""` SERVING once
/// bound and NOT_SERVING as shutdown begins; a status set after shutdown
/// began is answered by nothing.
#[derive(Clone, Debug)]
pub struct Health {
    reporter: HealthReporter,
}

impl Health {
    /// Set the status of `service` (`""` is the whole server; any other
    /// name is the fully qualified name of a served service) to `status`.
    /// A Check and every open Watch of that name hear it.
    pub async fn set(&self, service: &str, status: HealthStatus) {
        self.reporter.set_service_status(service, status.of()).await;
    }
}

/// A server that is serving. [`Running::shutdown`] stops it gracefully,
/// health first, waiting for open calls however long they take and for a
/// subscriber that does not read however long it does not;
/// [`Running::shutdown_within`] does the same for at most a grace, then
/// ends every connection still open. Dropping it stops the listeners and
/// ends every connection at once, not waiting for open calls, and removes
/// its sockets: its fields do that as they drop (the stop's sender gone
/// is the listeners' stop signal, the severance gone fails every
/// connection's IO, the sockets' guards remove their files), so it needs
/// no `Drop` of its own. However it stops, no connection's task outlives it: a
/// call cut by the stop is cut with its connection, and what the services
/// hold is released (at once after a shutdown returns; as the cut
/// connections' tasks end, which nothing waits for, after a drop).
///
/// Each listener is served on a task handed to the host's spawner
/// ([`Server::builder`]). Within it, tonic (0.14.9) serves each connection,
/// and does each TLS handshake, on a task of its own that it starts with
/// tokio (`tokio::spawn`, hyper-util's `TokioExecutor`, a `JoinSet`), so on
/// the tokio runtime the spawner runs the listener's task on: tonic's
/// server builder has no executor of its own to give.
pub struct Running {
    bound: Bound,
    /// The health service alone.
    base: Routes,
    /// What every listener serves.
    current: Current,
    health: HealthReporter,
    /// The runtime's conditions, whose statuses the health service serves.
    conditions: RuntimeConditions,
    /// What the health service serves, set by whichever task changes it.
    served: Arc<crate::runtime::Served>,
    stop: watch::Sender<bool>,
    severance: Severance,
    /// The host's spawner, which runs each listener's task.
    spawn: Arc<dyn Spawn>,
    /// The host's time: each call's deadline and a shutdown's grace.
    time: Arc<dyn Time>,
    /// Each listener's end: what its task sends when it ends; nothing,
    /// when the host's executor dropped it first.
    tasks: Vec<oneshot::Receiver<Result<(), tonic::transport::Error>>>,
    #[cfg(unix)]
    sockets: Vec<OwnedSocket>,
}

impl Running {
    /// Serve `service` on `bound`, its requests declared `arrival`, as
    /// [`Running::serve`] does.
    fn serve_tcp(
        &mut self,
        (bound, arrival): (TcpListener, Arrival),
        service: Declared<Current>,
        tls: Option<&Tls>,
        limits: &Limits,
    ) -> Result<(), ListenError> {
        let addr = bound.local_addr();
        let addr = addr.map_err(ListenError::io("local-addr", "bound"))?;
        let incoming = TcpListenerStream::new(bound).map(undelayed);
        self.serve((addr.to_string(), service), incoming, tls, limits)?;
        let endpoint = BoundEndpoint::Tcp { addr, arrival };
        self.bound.endpoints.push(endpoint);
        Ok(())
    }

    /// Serve `service` on `incoming`, the listener named `listener`, until
    /// [`Running::stop`] fires, within `limits`. Its end is logged at error
    /// as it ends, when it failed or the server still runs
    /// ([`listener_ended`]); ended while the server runs, it turns the
    /// server's health NOT_SERVING ([`crate::runtime::Served`]).
    fn serve<S, I, IO, IE>(
        &mut self,
        (listener, service): (String, S),
        incoming: I,
        tls: Option<&Tls>,
        limits: &Limits,
    ) -> Result<(), ListenError>
    where
        S: Service<
                http::Request<tonic::body::Body>,
                Response = http::Response<tonic::body::Body>,
                Error = std::convert::Infallible,
            > + Clone
            + Send
            + 'static,
        S::Future: Send + 'static,
        I: tokio_stream::Stream<Item = Result<IO, IE>> + Send + 'static,
        IO: tokio::io::AsyncRead
            + tokio::io::AsyncWrite
            + tonic::transport::server::Connected
            + Unpin
            + Send
            + 'static,
        IE: Into<Box<dyn std::error::Error + Send + Sync>> + 'static,
    {
        let mut stop = self.stop.subscribe();
        let signal = async move {
            let _ = stop.wait_for(|stopped| *stopped).await;
        };
        let builder = match tls {
            #[cfg(feature = "tls")]
            Some(config) => tls_builder(&limits.tls(config))?,
            _ => tonic::transport::Server::builder(),
        };
        let builder = limits.apply(builder);
        let service = Deadline::new(service, limits.request_timeout, Arc::clone(&self.time));
        let lease = self.severance.lease();
        let incoming = incoming.map(move |io| io.map(|io| Severable::new(io, lease.clone())));
        let serving = builder.serve_with_incoming_shutdown(service, incoming, signal);
        let (ended, joined) = oneshot::channel();
        let served = Arc::clone(&self.served);
        let stopping = self.stop.subscribe();
        self.spawn.spawn(Box::pin(async move {
            let outcome = serving.await;
            let early = !*stopping.borrow();
            listener_ended(&listener, early, &outcome);
            if early {
                served.listener_ended().await;
            }
            let _ = ended.send(outcome);
        }));
        self.tasks.push(joined);
        Ok(())
    }

    /// The listeners, as bound.
    pub fn bound(&self) -> &Bound {
        &self.bound
    }

    /// Serves from now on what `services` adds, on every listener and on every
    /// connection that is open, in place of all that was added before; the health
    /// service stays. For a program whose server has to answer before what it serves
    /// is there: a coordinator is asked for its health before its component has said
    /// what it is. The calls under way go on, and a stop ends what is added as it
    /// would have ended what was there at the bind. Of the server that `services` is
    /// given and answers, only the services count: it has no listener.
    ///
    /// # Errors
    ///
    /// A service added has a time of zero ([`ListenError::ZeroLimit`]): what was
    /// served stays.
    pub fn serves(&self, services: impl FnOnce(Server) -> Server) -> Result<(), ListenError> {
        let added = services(Server {
            routes: self.base.clone(),
            base: self.base.clone(),
            health: self.health.clone(),
            listeners: Vec::new(),
            spawn: Arc::clone(&self.spawn),
            time: Arc::clone(&self.time),
            runtime: None,
            stop: self.stop.clone(),
            zero_time: None,
        });
        if let Some(limit) = added.zero_time {
            return Err(ListenError::ZeroLimit { limit });
        }
        self.current.replace(added.routes);
        Ok(())
    }

    /// The handle on this server's health service.
    pub fn health(&self) -> Health {
        Health {
            reporter: self.health.clone(),
        }
    }

    /// Stop gracefully: health turns NOT_SERVING, the listeners stop
    /// accepting, every subscriber is told that the server stops, open calls
    /// finish, and the sockets are removed. Returns
    /// when every listener has stopped and nothing the services hold is
    /// left with the server, however long an open call takes: a caller or a
    /// subscriber that does not read what it was sent holds it up for as long,
    /// so a host that has to be done by some time calls
    /// [`Running::shutdown_within`]. The first
    /// listener that failed says why (each one that failed was logged as
    /// it ended, [`crate::LISTENER`]).
    pub async fn shutdown(self) -> Result<(), ListenError> {
        self.stop_within(None).await
    }

    /// Stop as [`Running::shutdown`] does for at most `grace` (on the
    /// host's time, [`Server::builder`]), then end
    /// every connection still open: a call still in its handler is cut (its
    /// caller sees the connection fail), and its handler's future is
    /// dropped. Returns when every listener has stopped and nothing the
    /// services hold is left with the server, so a store a handler held is
    /// free once this returns; that takes `grace` and the moment the cut
    /// connections take to end, never a parked handler's time.
    pub async fn shutdown_within(self, grace: impl Into<TimeLimit>) -> Result<(), ListenError> {
        self.stop_within(Some(grace.into().into())).await
    }

    /// Stop, ending every connection once `grace` (if any) has passed. The
    /// runtime is STOPPING first: readiness and `""` NOT_SERVING before a
    /// listener stops, so a client watching health stops routing to it;
    /// liveness stays SERVING through the drain, and is NOT_SERVING once
    /// the server has stopped (decision 14.164, `health.md` §2).
    async fn stop_within(mut self, grace: Option<Duration>) -> Result<(), ListenError> {
        self.conditions.set(RuntimeCondition::Stopping, "", None);
        self.served.set().await;
        let _ = self.stop.send(true);
        let mut outcome = Ok(());
        match grace {
            None => self.stopped(&mut outcome).await,
            Some(grace) => {
                let time = Arc::clone(&self.time);
                let mut graced = time.sleep(grace);
                let drained = {
                    let mut stopped = std::pin::pin!(self.stopped(&mut outcome));
                    std::future::poll_fn(|cx| {
                        if std::future::Future::poll(stopped.as_mut(), cx).is_ready() {
                            return std::task::Poll::Ready(true);
                        }
                        graced.as_mut().poll(cx).map(|()| false)
                    })
                    .await
                };
                if !drained {
                    self.severance.sever();
                    self.stopped(&mut outcome).await;
                }
            }
        }
        self.health
            .set_service_status(
                angzarr_ports::runtime_readiness::LIVENESS_SERVICE,
                ServingStatus::NotServing,
            )
            .await;
        outcome
    }

    /// Returns once every listener's task has ended and every lease is
    /// released, the first failure in `outcome`: a listener that failed, or
    /// whose task the host's executor dropped before it ended. Cancelled, it
    /// may be called again: the tasks already joined are gone, their failure
    /// kept.
    async fn stopped(&mut self, outcome: &mut Result<(), ListenError>) {
        while let Some(task) = self.tasks.last_mut() {
            let result = match task.await {
                Ok(Ok(())) => Ok(()),
                Ok(Err(error)) => Err(ListenError::io("serve", "listener")(std::io::Error::other(
                    error,
                ))),
                Err(dropped) => Err(ListenError::io("serve", "listener")(std::io::Error::other(
                    dropped,
                ))),
            };
            self.tasks.pop();
            if outcome.is_ok() {
                *outcome = result;
            }
        }
        self.severance.released().await;
    }
}

/// The end of the listener named `listener`, `outcome` tonic's: logged at
/// error under [`crate::LISTENER`] when the server still ran (`early`) or
/// it failed. A listener stopped by the server's stop, cleanly, says
/// nothing.
fn listener_ended(listener: &str, early: bool, outcome: &Result<(), tonic::transport::Error>) {
    let ext_err_txt = match outcome {
        Ok(()) if !early => return,
        Ok(()) => String::new(),
        Err(error) => error.to_string(),
    };
    tracing::error!(
        target: crate::LISTENER,
        listener = %listener,
        early,
        ext_err_txt = %ext_err_txt,
        "a listener ended",
    );
}

#[cfg(test)]
#[path = "server.test.rs"]
mod tests;
