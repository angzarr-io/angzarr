//! Programs started, asked for their health, and stopped as Kubernetes does.

use std::io::{BufRead as _, BufReader, Read};
use std::net::{SocketAddr, TcpListener};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tonic::transport::{Channel, Endpoint};
use tonic_health::pb::HealthCheckRequest;
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;

/// Longer than anything here takes: how a broken build fails, never how a test passes.
pub const SAFETY_NET: Duration = Duration::from_secs(100);

/// The program under test.
pub const COORDINATOR: &str = env!("CARGO_BIN_EXE_angzarr-coordinator");

/// The lines that a program, or several one after the other, wrote.
#[derive(Clone, Default)]
pub struct Lines(Arc<Mutex<Vec<String>>>);

impl Lines {
    pub fn all(&self) -> Vec<String> {
        self.0.lock().expect("no writer panics").clone()
    }

    /// Every line of `from`, until it ends, each shown with the test's output too.
    fn read(&self, from: impl Read + Send + 'static) {
        let lines = self.clone();
        std::thread::spawn(move || {
            for line in BufReader::new(from).lines().map_while(Result::ok) {
                println!("{line}");
                lines.0.lock().expect("no writer panics").push(line);
            }
        });
    }
}

/// A program that runs, killed as it is dropped.
pub struct Program(Child);

impl Program {
    /// `command`, started with an empty input; what it writes goes to `lines`.
    pub fn started(command: &mut Command, lines: &Lines) -> Program {
        let command = command.stdin(Stdio::null());
        let command = command.stdout(Stdio::piped()).stderr(Stdio::piped());
        let mut child = command.spawn().expect("started");
        lines.read(child.stdout.take().expect("piped"));
        lines.read(child.stderr.take().expect("piped"));
        Program(child)
    }

    pub fn id(&self) -> u32 {
        self.0.id()
    }

    /// Told to stop, as Kubernetes does: how it ended.
    pub async fn terminated(mut self) -> ExitStatus {
        let id = i32::try_from(self.id()).expect("a process's id");
        // SAFETY: a signal to a child of this process that is not waited for yet, so
        // its id is still its own.
        let sent = unsafe { libc::kill(id, libc::SIGTERM) };
        assert_eq!(sent, 0, "told to stop");
        self.ended().await
    }

    /// Whether it has not ended yet.
    pub fn runs(&mut self) -> bool {
        self.0.try_wait().expect("waited for").is_none()
    }

    /// How it ends by itself.
    pub async fn ended(&mut self) -> ExitStatus {
        until("a program ends", async || {
            self.0.try_wait().expect("waited for")
        })
        .await
    }
}

impl Drop for Program {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// What `seen` sees once it sees anything.
pub async fn until<T>(what: &str, mut seen: impl AsyncFnMut() -> Option<T>) -> T {
    let looked = async {
        loop {
            if let Some(seen) = seen().await {
                return seen;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    let seen = tokio::time::timeout(SAFETY_NET, looked).await;
    seen.unwrap_or_else(|_| panic!("not in time: {what}"))
}

/// An address that nothing listens on: below the ports that the system hands out by
/// itself, one of which another test's connection could have before the program that is
/// to listen there does, and of each test's process its own.
pub fn free() -> SocketAddr {
    static TAKEN: AtomicU32 = AtomicU32::new(0);
    let is_free = |port: &u16| TcpListener::bind(("127.0.0.1", *port)).is_ok();
    let mut ports = std::iter::repeat_with(|| {
        let next = TAKEN.fetch_add(1, Ordering::Relaxed);
        let own = std::process::id().wrapping_mul(64).wrapping_add(next);
        10_000 + u16::try_from(own % 10_000).expect("a port")
    });
    let port = ports.find(is_free).expect("without an end");
    SocketAddr::from(([127, 0, 0, 1], port))
}

/// A channel to `at`, which connects whenever it is used and can.
pub fn channel(at: SocketAddr) -> Channel {
    let endpoint = Endpoint::from_shared(format!("http://{at}"));
    endpoint.expect("an address").connect_lazy()
}

/// Whether `service` is served at `at`; none while nothing answers there.
pub async fn health(at: SocketAddr, service: &str) -> Option<bool> {
    let request = HealthCheckRequest {
        service: service.to_string(),
    };
    let answered = HealthClient::new(channel(at)).check(request).await.ok()?;
    Some(answered.into_inner().status() == ServingStatus::Serving)
}
