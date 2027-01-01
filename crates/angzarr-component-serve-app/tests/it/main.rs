//! The crate's integration tests, in one binary.

mod launched;
mod payments;
#[path = "../../../angzarr-coordinator-app/tests/it/ports.rs"]
mod ports;
#[path = "../../../angzarr-app-program/tests/it/project.rs"]
mod project;
mod shop;
