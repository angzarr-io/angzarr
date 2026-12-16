//! The store against a real Postgres: the ports' conformance suite, the
//! races only a server with concurrent writers can show, the schema's
//! migrations and refusal at open, and the connections a store holds.
//!
//! Every test starts a Postgres of its own in a container
//! (testcontainers-modules), so the crate's `testcontainers` feature gates
//! the whole binary: `just test` needs no container engine, and
//! `just test-postgres` runs it (a Docker-compatible engine reachable as
//! testcontainers finds one: `DOCKER_HOST`, or the default socket).

#![cfg(feature = "testcontainers")]
// clippy::result_large_err: angzarr-ports' StoreError, as in the library.
#![allow(clippy::result_large_err)]

mod changes;
mod connections;
mod contract;
mod migrations;
mod races;
mod server;
