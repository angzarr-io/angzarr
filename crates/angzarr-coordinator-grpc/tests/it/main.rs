//! angzarr-coordinator-grpc's integration tests, one binary (CLAUDE.md, Tests): a module
//! per subject, and the helpers they share.

mod arrival;
mod catalog;
mod counter;
mod dependencies;
mod get_events;
mod handle;
mod handle_sync;
mod health;
mod limits;
#[path = "../../src/on_tokio.test.rs"]
mod on_tokio;
mod runtime_health;
mod stop;
mod subscribe;
mod support;
mod tls;
mod uds;
