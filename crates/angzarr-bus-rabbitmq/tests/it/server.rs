//! The RabbitMQ that `just test-rabbitmq` started, and connections to it, opened as a host opens them.

use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use angzarr_bus::Time;
use angzarr_bus_rabbitmq::lapin::{Connection, ConnectionProperties};
use angzarr_bus_rabbitmq::{Connections, RabbitTransport, Settings};
use angzarr_ports::{BoxFuture, SignedDuration, Timestamp};
use tokio::process::Command;

/// Longer than anything here takes: past it, somebody hangs.
pub const HANGS: Duration = Duration::from_secs(90);

fn environment(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| {
        panic!("`just test-rabbitmq` starts the server and says {name}");
    })
}

/// Where the server listens for clients.
pub fn port() -> u16 {
    let port = environment("ANGZARR_TEST_RABBITMQ_PORT");
    port.parse().expect("a port")
}

/// The container engine told `args` of the server's container.
pub async fn engine(args: &[&str]) -> String {
    let mut command = Command::new(environment("ANGZARR_TEST_RABBITMQ_ENGINE"));
    command.args(args).stdin(Stdio::null()).kill_on_drop(true);
    let said = tokio::time::timeout(HANGS, command.output()).await;
    let said = said.expect("it answers").expect("it runs");
    let errors = String::from_utf8_lossy(&said.stderr);
    assert!(said.status.success(), "{args:?}: {errors}");
    String::from_utf8_lossy(&said.stdout).into_owned()
}

/// The container's name.
pub fn container() -> String {
    environment("ANGZARR_TEST_RABBITMQ_CONTAINER")
}

/// The server's own tool, as its operator runs it.
pub async fn rabbitmqctl(args: &[&str]) -> String {
    let container = container();
    let mut all = vec![
        "exec",
        "--user",
        // The server's own, by its number: `scripts/test-rabbitmq.sh` says why.
        "999",
        &container,
        "rabbitmqctl",
        "-q",
    ];
    all.extend(args);
    engine(&all).await
}

/// An exchange of a test's own, and the queues under its name.
#[derive(Clone)]
pub struct Server {
    pub exchange: String,
    /// How long the queues hold back what is given back.
    pub again_after: SignedDuration,
}

impl Server {
    pub fn fresh() -> Server {
        static COUNT: AtomicU64 = AtomicU64::new(0);
        let count = COUNT.fetch_add(1, Ordering::SeqCst);
        Server {
            exchange: format!("test-{}-{count}", std::process::id()),
            again_after: SignedDuration::from_secs(1),
        }
    }

    pub fn settings(&self) -> Settings {
        Settings {
            exchange: self.exchange.clone(),
            again_after: self.again_after,
            ..Settings::default()
        }
    }

    /// One more connection to it, through `port`, tried for as long as it takes.
    pub async fn connection_by(&self, port: u16) -> Arc<Connection> {
        let uri = format!("amqp://127.0.0.1:{port}");
        let connecting = async {
            loop {
                let connected = Connection::connect(&uri, ConnectionProperties::default());
                let connected = tokio::time::timeout(Duration::from_secs(5), connected).await;
                if let Ok(Ok(connection)) = connected {
                    return connection;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        let connected = tokio::time::timeout(HANGS, connecting).await;
        Arc::new(connected.expect("connected"))
    }

    pub async fn connections_by(&self, port: u16) -> Connections {
        Connections {
            publishes: self.connection_by(port).await,
            consumes: self.connection_by(port).await,
        }
    }

    /// An adapter over connections of its own, as another process's is.
    pub async fn transport(&self, settings: Settings) -> RabbitTransport {
        RabbitTransport::new(self.connections_by(port()).await, settings, time())
    }
}

/// The host's time.
pub fn time() -> Arc<dyn Time> {
    Arc::new(Clock)
}

struct Clock;

impl Time for Clock {
    fn sleep(&self, after: Duration) -> BoxFuture<'_, ()> {
        Box::pin(tokio::time::sleep(after))
    }

    fn now(&self) -> Timestamp {
        let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
        Timestamp::UNIX_EPOCH + since.expect("a clock past 1970")
    }

    fn steady(&self) -> Duration {
        static STARTED: std::sync::LazyLock<tokio::time::Instant> =
            std::sync::LazyLock::new(tokio::time::Instant::now);
        STARTED.elapsed()
    }

    fn draw(&self) -> f64 {
        0.5
    }
}
