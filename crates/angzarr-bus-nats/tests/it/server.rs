//! The tests' nats-server, this crate's and angzarr-embedded-conformance's: the
//! pinned binary (`nats-server.pin`, fetched into the workspace's
//! `target/nats-server/<version>/` by every test gate before it tests either, or
//! by `just nats-server`), spawned for the harness that holds it, on a random
//! port of 127.0.0.1, its JetStream directory a fresh `TestDir`, and killed when
//! it drops. The binary is looked for under each directory above the
//! crate's, so a copy of the tree under `target/` (the hooks' staged tree)
//! finds the workspace's.
//!
//! **Not the long-term approach** (owner ruling, 2026-12-09): a fixture
//! that spawns a binary fetched beside the build is what the tests use for
//! now, until the project settles how a broker is provided to its tests,
//! hooks and CI.

use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

use test_dir::TestDir;

/// The pin, as `nats-server.pin` names it.
const PIN: &str = include_str!("../../nats-server.pin");

/// The line nats-server logs its client address on.
const LISTENING: &str = "Listening for client connections on ";

/// Its configuration file, in its directory: there only if a test wrote one.
const SETTINGS: &str = "nats.conf";

/// How long the server may take to say where it listens.
const STARTING: Duration = Duration::from_secs(20);

/// A running nats-server, killed on drop.
pub struct NatsServer {
    child: Child,
    url: String,
    store: TestDir,
}

impl NatsServer {
    /// Start one. Panics, naming the recipe, if the pinned binary was not
    /// fetched.
    pub fn start() -> NatsServer {
        NatsServer::on(TestDir::new("nats"))
    }

    /// Start one that reads `settings`, lines of its configuration file.
    pub fn set_to(settings: &str) -> NatsServer {
        let store = TestDir::new("nats");
        let written = std::fs::write(store.path().join(SETTINGS), settings);
        written.expect("its settings are written");
        NatsServer::on(store)
    }

    /// Kill it, as a crash does.
    pub fn stop(&mut self) {
        drop(self.child.kill());
        drop(self.child.wait());
    }

    /// Start one on what this one kept. Its address is another.
    pub fn start_again(mut self) -> NatsServer {
        self.stop();
        let gone = TestDir::new("nats-gone");
        NatsServer::on(std::mem::replace(&mut self.store, gone))
    }

    fn on(store: TestDir) -> NatsServer {
        let mut child = spawned(&store);
        let log = child.stderr.take().expect("its log is piped");
        let (said, address) = mpsc::channel();
        std::thread::spawn(move || {
            // Read every line, so the server never blocks on a full pipe.
            let mut said = Some(said);
            for line in BufReader::new(log).lines().map_while(Result::ok) {
                if let Some(at) = line.find(LISTENING) {
                    let address = line[at + LISTENING.len()..].trim().to_string();
                    if let Some(said) = said.take() {
                        drop(said.send(address));
                    }
                }
            }
        });
        let address = match address.recv_timeout(STARTING) {
            Ok(address) => address,
            Err(error) => {
                drop(child.kill());
                panic!("nats-server never said where it listens: {error}");
            }
        };
        NatsServer {
            child,
            url: format!("nats://{address}"),
            store,
        }
    }

    /// Where clients connect.
    pub fn url(&self) -> &str {
        &self.url
    }
}

impl Drop for NatsServer {
    fn drop(&mut self) {
        self.stop();
    }
}

/// The pinned binary, spawned from the first directory above the crate's
/// that holds it, storing under `store`.
fn spawned(store: &TestDir) -> Child {
    let version = (PIN.lines())
        .find_map(|line| line.strip_prefix("version="))
        .expect("nats-server.pin names a version");
    let manifest = PathBuf::from(std::env::var_os("CARGO_MANIFEST_DIR").expect("run by cargo"));
    let binaries = (manifest.ancestors()).map(|dir| {
        dir.join("target/nats-server")
            .join(version)
            .join("nats-server")
    });
    let settings = store.path().join(SETTINGS);
    for binary in binaries {
        let mut command = Command::new(&binary);
        if settings.exists() {
            command.arg("-c").arg(&settings);
        }
        let spawned = command
            .args(["-a", "127.0.0.1", "-p", "-1", "-js", "-sd"])
            .arg(store.path())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn();
        if let Ok(child) = spawned {
            return child;
        }
    }
    panic!(
        "no nats-server {version} above {}: run `just nats-server` to fetch the pin",
        manifest.display()
    )
}
