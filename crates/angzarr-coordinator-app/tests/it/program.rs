//! Programs started, asked for their health, and stopped as Kubernetes does.

use std::io::{BufRead as _, BufReader, Read};
use std::net::SocketAddr;
use std::process::{Child, Command, ExitStatus, Stdio};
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
        self.signalled(libc::SIGTERM);
        self.ended().await
    }

    /// Held by the system where it stands, or, not `held`, going on: it answers nothing
    /// and its connections stay open, as those of a program that hangs.
    #[cfg(feature = "server")]
    pub fn hangs(&self, held: bool) {
        self.signalled(if held { libc::SIGSTOP } else { libc::SIGCONT });
    }

    fn signalled(&self, signal: libc::c_int) {
        let id = i32::try_from(self.id()).expect("a process's id");
        // SAFETY: a signal to a child of this process that is not waited for yet, so
        // its id is still its own.
        let sent = unsafe { libc::kill(id, signal) };
        assert_eq!(sent, 0, "signalled");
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
