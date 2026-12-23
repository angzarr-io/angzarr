//! The server's tasks are the host's: each listener is served on a task
//! handed to the spawner the host gave [`Server::builder`].

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use angzarr_ports::{BoxFuture, Spawn};
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;
use tonic_health::pb::HealthCheckRequest;

use super::{undelayed, BoundEndpoint, Listener, Server};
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

/// One event captured: its target, its level and its fields as text.
#[derive(Clone, Debug)]
struct Captured {
    target: String,
    level: tracing::Level,
    fields: std::collections::BTreeMap<String, String>,
}

/// A subscriber keeping every event, for whichever task it is given to.
#[derive(Clone, Default)]
struct Capture(Arc<std::sync::Mutex<Vec<Captured>>>);

impl Capture {
    /// A dispatcher keeping into it, a do-nothing one registered for the
    /// process first so no callsite is cached "never" while it lives.
    fn dispatch(&self) -> tracing::Dispatch {
        static KEPT: std::sync::OnceLock<tracing::Dispatch> = std::sync::OnceLock::new();
        KEPT.get_or_init(|| tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default()));
        tracing::Dispatch::new(self.clone())
    }

    fn of(&self, target: &str) -> Vec<Captured> {
        let events = self.0.lock().unwrap();
        events
            .iter()
            .filter(|e| e.target == target)
            .cloned()
            .collect()
    }
}

struct Fields<'a>(&'a mut std::collections::BTreeMap<String, String>);

impl tracing::field::Visit for Fields<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0
            .insert(field.name().to_string(), format!("{value:?}"));
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.insert(field.name().to_string(), value.to_string());
    }
}

impl tracing::Subscriber for Capture {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        let mut fields = std::collections::BTreeMap::new();
        event.record(&mut Fields(&mut fields));
        self.0.lock().unwrap().push(Captured {
            target: event.metadata().target().to_string(),
            level: *event.metadata().level(),
            fields,
        });
    }

    fn enter(&self, _: &tracing::span::Id) {}

    fn exit(&self, _: &tracing::span::Id) {}
}

/// The host's spawner, each task run on the test's runtime under the
/// capture it holds.
struct CapturingSpawn(Capture);

impl Spawn for CapturingSpawn {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        use tracing::instrument::WithSubscriber as _;
        drop(tokio::spawn(task.with_subscriber(self.0.dispatch())));
    }
}

/// Why (silent-error audit F5): a listener that ends while the server
/// runs (a host's incoming connections that end, a serve that fails) was
/// learned of only at shutdown, and only the first failure of all: its
/// health stayed SERVING, so clients were routed to a port no one serves.
/// It is logged at error as it ends, naming the listener, and the
/// server's health turns NOT_SERVING then, before any shutdown.
#[tokio::test]
async fn a_listener_that_ends_early_is_logged_and_turns_health_not_serving() {
    use tokio_stream::StreamExt as _;

    let capture = Capture::default();
    let spawner = Arc::new(CapturingSpawn(capture.clone()));
    let ended = tokio_stream::empty::<Result<tokio::net::TcpStream, std::io::Error>>();
    let running = Server::builder(spawner, Arc::new(crate::on_tokio::OnTokio::new()))
        .runtime(angzarr_ports::runtime_readiness::RuntimeConditions::new())
        .listen(loopback())
        .listen(Listener::incoming(ended, crate::Arrival::Ip))
        .bind()
        .await
        .expect("binds");
    let addr = running
        .bound()
        .endpoints()
        .iter()
        .find_map(|endpoint| match endpoint {
            BoundEndpoint::Tcp { addr, .. } => Some(*addr),
            _ => None,
        })
        .expect("the TCP listener");
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
        .expect("an endpoint")
        .connect()
        .await
        .expect("connects");
    let mut watch = HealthClient::new(channel)
        .watch(HealthCheckRequest::default())
        .await
        .expect("watched")
        .into_inner();
    let not_serving = async {
        while let Some(status) = watch.next().await {
            if status.expect("a status").status == ServingStatus::NotServing as i32 {
                return;
            }
        }
        panic!("the watch ended");
    };
    let turned = tokio::time::timeout(std::time::Duration::from_secs(10), not_serving).await;
    // A graceful shutdown waits for open calls: the watch is one.
    drop(watch);

    assert!(turned.is_ok(), "health NOT_SERVING before any shutdown");
    let ended = capture.of(crate::LISTENER);
    assert_eq!(ended.len(), 1, "{ended:?}");
    assert_eq!(ended[0].level, tracing::Level::ERROR);
    assert_eq!(
        ended[0].fields.get("listener").map(String::as_str),
        Some("incoming")
    );
    assert_eq!(
        ended[0].fields.get("early").map(String::as_str),
        Some("true")
    );
    running.shutdown().await.expect("shuts down");
}

/// Why: a remote handler reads its events a call at a time. A connection left
/// at the system's default holds the end of an answer back until the client
/// acknowledges its beginning, 40 ms a call, however short the answer.
#[tokio::test]
async fn an_accepted_connection_sends_each_write_at_once() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let _client = tokio::net::TcpStream::connect(address).await.unwrap();
    let (accepted, _) = listener.accept().await.unwrap();
    assert!(!accepted.nodelay().unwrap(), "the system's default");
    assert!(undelayed(Ok(accepted)).unwrap().nodelay().unwrap());
}
