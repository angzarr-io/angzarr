//! The program itself, run as an operator runs it: `alone`, with nothing around it, and
//! `shop`, the example shop with a coordinator beside each of its programs, over
//! real brokers and a real database (`just test-coordinator`, feature `server`);
//! `held`, the shop with a test for its projector; `hung`, a program that hangs;
//! `receipts`, its reactor, in several copies too; `released`, what a caller sees as its
//! old pod ends; `deletes`, its streams removed, or not; `ingested`, an
//! ingester over its database; `payments`, the shop's ingester in a pod; `upcaster`, the order and the policy with a second program
//! beside each, which knows old events; `calls`, every call that the specification has,
//! each as its row says; `telemetry`, what it sends to a
//! collector; and `cluster`, that shop's pods in
//! Kubernetes (`just deploy::slice-test`, feature `cluster`).

mod alone;
#[cfg(any(feature = "server", feature = "cluster"))]
mod callers;
mod calls;
#[cfg(feature = "cluster")]
mod cluster;
#[cfg(feature = "server")]
mod deletes;
#[cfg(feature = "server")]
mod held;
#[cfg(feature = "server")]
mod hung;
#[cfg(feature = "server")]
mod ingested;
#[cfg(feature = "server")]
mod payments;
mod ports;
mod program;
#[cfg(feature = "server")]
mod receipts;
#[cfg(feature = "server")]
#[path = "../../../angzarr-otel/tests/it/received.rs"]
mod received;
#[cfg(feature = "server")]
#[path = "../../../angzarr-otel/tests/it/receiver.rs"]
mod receiver;
#[cfg(feature = "server")]
mod released;
#[cfg(feature = "server")]
mod shop;
mod telemetry;
#[cfg(feature = "server")]
mod upcaster;
#[cfg(feature = "server")]
mod world;

/// The program under test.
const COORDINATOR: &str = env!("CARGO_BIN_EXE_angzarr-coordinator");
