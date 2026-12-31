//! The arrival a listener declares, as the services see it, over real
//! sockets: UDS and `127.0.0.1:0`.

use crate::support;

use std::net::SocketAddr;

use angzarr_coordinator::Exposure;
use angzarr_coordinator_grpc::{
    Arrival, BoundEndpoint, DeclareArrival, ListenError, Listener, Reach, Server,
};
use test_dir::TestDir;

fn local() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

/// The aggregates a call that arrived from `arrival` reaches, of one served
/// to nobody, one to this machine and one to the network.
fn reached_from(arrival: Arrival) -> Vec<&'static str> {
    let exposure = Exposure::new([
        ("hidden", Reach::None),
        ("inside", Reach::Loopback),
        ("public", Reach::Ip),
    ]);
    ["hidden", "inside", "public"]
        .into_iter()
        .filter(|aggregate| exposure.admits(aggregate, arrival).is_ok())
        .collect()
}

fn tcp_addr(running: &angzarr_coordinator_grpc::Running, index: usize) -> SocketAddr {
    match &running.bound().endpoints()[index] {
        BoundEndpoint::Tcp { addr, .. } => *addr,
        other => panic!("not tcp: {other:?}"),
    }
}

async fn serve(listener: Listener) -> Result<angzarr_coordinator_grpc::Running, ListenError> {
    Server::builder(support::spawner(), support::time())
        .add_service(support::Probe)
        .listen(listener)
        .bind()
        .await
}

#[tokio::test]
async fn a_loopback_bind_declared_loopback_serves_loopback_reach() {
    // Declared, and by default (a loopback bind is loopback).
    for listener in [
        Listener::tcp(local()).declare(Arrival::Loopback),
        Listener::tcp(local()),
    ] {
        let running = serve(listener).await.expect("binds");
        let addr = tcp_addr(&running, 0);
        assert!(addr.ip().is_loopback());
        assert_ne!(addr.port(), 0, "the real port is reported");
        assert_eq!(running.bound().endpoints()[0].arrival(), Arrival::Loopback);
        let arrival = support::arrival(support::tcp(addr).await).await;
        assert_eq!(arrival, "loopback");
        // What it reaches: loopback and ip aggregates, not the unexposed.
        assert_eq!(reached_from(Arrival::Loopback), ["inside", "public"]);
    }
}

/// Loopback declared on a bind that is not loopback would let the network
/// arrive as loopback: refused at bind, before anything is bound.
#[tokio::test]
async fn declaring_loopback_on_a_non_loopback_bind_is_refused_at_bind() {
    for addr in ["0.0.0.0:0", "[::]:0", "10.1.2.3:0"] {
        let addr: SocketAddr = addr.parse().unwrap();
        let error = serve(Listener::tcp(addr).declare(Arrival::Loopback))
            .await
            .err()
            .expect("refused");
        assert_eq!(error, ListenError::LoopbackOnWideBind { addr });
    }
}

/// The refusal is of the whole server: a listener after a refused one is
/// not bound either, and one before it is not left serving.
#[tokio::test]
async fn a_refused_declaration_binds_nothing() {
    let dir = TestDir::new("grpc-refuse");
    let socket = support::socket_in(&dir, "a.sock");
    let error = Server::builder(support::spawner(), support::time())
        .listen(Listener::uds(&socket))
        .listen(Listener::tcp("0.0.0.0:0".parse().unwrap()).declare(Arrival::Loopback))
        .bind()
        .await
        .err()
        .expect("refused");
    assert!(matches!(error, ListenError::LoopbackOnWideBind { .. }));
    assert!(!socket.exists(), "nothing was bound");
}

/// The container bridge: TCP declared ip. Its requests arrive as ip, even
/// when the address it listens on is loopback, and an ip arrival reaches
/// only the aggregates exposed to ip.
#[tokio::test]
async fn a_bridge_listener_declared_ip_reaches_only_ip_reach_aggregates() {
    let running = serve(Listener::tcp(local()).declare(Arrival::Ip))
        .await
        .expect("wider than the bind is allowed");
    assert_eq!(running.bound().endpoints()[0].arrival(), Arrival::Ip);
    let arrival = support::arrival(support::tcp(tcp_addr(&running, 0)).await).await;
    assert_eq!(arrival, "ip");
    assert_eq!(reached_from(Arrival::Ip), ["public"]);
}

/// A wide bind with nothing declared is ip: reached here through the
/// loopback interface, which proves the declaration is the bind's, not the
/// peer's.
#[tokio::test]
async fn a_wide_bind_declares_ip_whoever_connects() {
    let running = serve(Listener::tcp("0.0.0.0:0".parse().unwrap()))
        .await
        .expect("binds");
    assert_eq!(running.bound().endpoints()[0].arrival(), Arrival::Ip);
    let port = tcp_addr(&running, 0).port();
    let arrival =
        support::arrival(support::tcp(SocketAddr::from(([127, 0, 0, 1], port))).await).await;
    assert_eq!(arrival, "ip");
}

/// A Unix socket may declare ip (a bridge runner reaches it that way), and
/// each listener of one server declares its own.
#[tokio::test]
async fn each_listener_of_a_server_declares_its_own_arrival() {
    let dir = TestDir::new("grpc-each");
    let (a, b) = (
        support::socket_in(&dir, "a.sock"),
        support::socket_in(&dir, "b.sock"),
    );
    let running = Server::builder(support::spawner(), support::time())
        .add_service(support::Probe)
        .listen(Listener::uds(&a))
        .listen(Listener::uds(&b).declare(Arrival::Ip))
        .listen(Listener::tcp(local()))
        .bind()
        .await
        .unwrap();
    assert_eq!(support::arrival(support::uds(&a).await).await, "loopback");
    assert_eq!(support::arrival(support::uds(&b).await).await, "ip");
    let arrival = support::arrival(support::tcp(tcp_addr(&running, 2)).await).await;
    assert_eq!(arrival, "loopback");
}

/// Why: the host owns its sockets (finding F15): it binds them itself
/// (socket activation, a descriptor passed in, a policy of its own for a
/// Unix socket) and hands the server the connections it accepts. They are
/// served with the arrival the host declares for them, reported as bound.
#[tokio::test]
async fn a_listener_the_host_bound_is_served_with_the_arrival_it_declares() {
    let bound = tokio::net::TcpListener::bind(local()).await.unwrap();
    let addr = bound.local_addr().unwrap();
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(bound);
    let running = serve(Listener::incoming(incoming, Arrival::Ip))
        .await
        .expect("serves what the host bound");
    assert_eq!(
        running.bound().endpoints(),
        [BoundEndpoint::Incoming {
            arrival: Arrival::Ip
        }]
    );
    assert_eq!(support::arrival(support::tcp(addr).await).await, "ip");
    running.shutdown().await.unwrap();
}

/// Why: a host holds its port before it has what is served there, so that it does not do
/// half of its start for a port that another program has. Whoever connects in between waits
/// and is served, and the server reports and closes the port as its own.
#[tokio::test]
async fn a_port_the_host_bound_beforehand_is_served_as_the_servers_own() {
    let bound = std::net::TcpListener::bind(local()).unwrap();
    let addr = bound.local_addr().unwrap();
    let early = tokio::spawn(async move { support::arrival(support::tcp(addr).await).await });
    let running = serve(Listener::bound(bound)).await.expect("serves it");
    let arrival = Arrival::Loopback;
    assert_eq!(
        running.bound().endpoints(),
        [BoundEndpoint::Tcp { addr, arrival }]
    );
    assert_eq!(early.await.unwrap(), "loopback");
    running.shutdown().await.unwrap();
    std::net::TcpListener::bind(addr).expect("the port is free again");
}

/// Why: a host that builds its own tonic server and mounts angzarr's
/// services in it (finding F15) declares each request's arrival with the
/// same service angzarr's own listeners use; without it every request
/// arrives as ip, the arrival that reaches least.
#[tokio::test]
async fn a_hosts_own_tonic_server_declares_the_arrival_of_angzarrs_services() {
    let bound = tokio::net::TcpListener::bind(local()).await.unwrap();
    let addr = bound.local_addr().unwrap();
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(bound);
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let served = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(DeclareArrival::new(support::Probe, Arrival::Loopback))
            .serve_with_incoming_shutdown(incoming, async {
                let _ = stopped.await;
            }),
    );
    assert_eq!(support::arrival(support::tcp(addr).await).await, "loopback");
    stop.send(()).unwrap();
    served.await.unwrap().unwrap();
}
