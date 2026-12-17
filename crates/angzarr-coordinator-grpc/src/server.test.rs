//! The server's tasks are the host's: each listener is served on a task
//! handed to the spawner the host gave [`Server::builder`].

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use angzarr_ports::{BoxFuture, Spawn};
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;
use tonic_health::pb::HealthCheckRequest;

use super::{BoundEndpoint, Listener, Server};
use crate::ListenError;

/// The host's spawner, counted: each task handed to it is counted, then
/// run on the test's runtime or, `dropping`, dropped unrun, as an executor
/// shutting down drops what it is handed.
#[derive(Default)]
struct Counting {
    handed: AtomicUsize,
    dropping: bool,
}

impl Counting {
    fn handed(&self) -> usize {
        self.handed.load(Ordering::SeqCst)
    }
}

impl Spawn for Counting {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        self.handed.fetch_add(1, Ordering::SeqCst);
        if !self.dropping {
            drop(tokio::spawn(task));
        }
    }
}

fn loopback() -> Listener {
    Listener::tcp("127.0.0.1:0".parse().expect("an address"))
}

/// Why: angzarr is a library and the host is in control (CLAUDE.md, IoC).
/// A listener is served for as long as the server runs, so it is a task,
/// and that task must be one the host's executor runs, never one this
/// crate starts on whatever runtime is ambient. Each listener is one task
/// handed to the host's spawner, and it is that task that serves it; a
/// shutdown hands it none.
#[tokio::test]
async fn each_listener_is_served_on_a_task_handed_to_the_hosts_spawner() {
    let spawner = Arc::new(Counting::default());
    let running = Server::builder(spawner.clone(), Arc::new(crate::on_tokio::OnTokio::new()))
        .listen(loopback())
        .listen(loopback())
        .bind()
        .await
        .expect("binds");
    assert_eq!(spawner.handed(), 2, "one task per listener");
    for endpoint in running.bound().endpoints() {
        let BoundEndpoint::Tcp { addr, .. } = endpoint else {
            panic!("a TCP listener, not {endpoint:?}");
        };
        let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
            .expect("an endpoint")
            .connect()
            .await
            .expect("connects");
        let status = HealthClient::new(channel)
            .check(HealthCheckRequest::default())
            .await
            .expect("answered")
            .into_inner()
            .status;
        assert_eq!(status, ServingStatus::Serving as i32, "{addr} is served");
    }
    running.shutdown().await.expect("shuts down");
    assert_eq!(spawner.handed(), 2, "a shutdown spawns nothing");
}

/// Why: a host's executor may drop a task unrun (a runtime shutting down
/// drops what it holds). A listener whose task was dropped never served;
/// its shutdown says so, rather than reporting a clean stop or waiting for
/// an end that never comes.
#[tokio::test]
async fn a_listener_whose_task_the_host_dropped_fails_its_shutdown() {
    let spawner = Arc::new(Counting {
        dropping: true,
        ..Counting::default()
    });
    let running = Server::builder(spawner.clone(), Arc::new(crate::on_tokio::OnTokio::new()))
        .listen(loopback())
        .bind()
        .await
        .expect("binds");
    assert_eq!(spawner.handed(), 1, "the listener's task");
    let refused = running.shutdown().await.expect_err("it never served");
    assert!(
        matches!(refused, ListenError::Io { op: "serve", .. }),
        "{refused:?}"
    );
}

/// Why: IoC (CLAUDE.md) and decision 14.164. A runtime's statuses follow
/// its conditions while the server runs, which takes a task; it is one
/// task handed to the host's spawner, beside the listeners', never one
/// this crate starts itself; and a server given no runtime follows nothing.
#[tokio::test]
async fn a_runtimes_statuses_are_followed_on_one_task_handed_to_the_hosts_spawner() {
    let spawner = Arc::new(Counting::default());
    let conditions = angzarr_ports::runtime_readiness::RuntimeConditions::new();
    let running = Server::builder(spawner.clone(), Arc::new(crate::on_tokio::OnTokio::new()))
        .runtime(conditions)
        .listen(loopback())
        .bind()
        .await
        .expect("binds");
    assert_eq!(spawner.handed(), 2, "the listener's task and the follower");
    running.shutdown().await.expect("shuts down");
    assert_eq!(spawner.handed(), 2, "a shutdown spawns nothing");
}
