//! The store against a real Postgres: the ports' conformance suite, the
//! races only a server with concurrent writers can show, the schema's
//! migrations and refusal at open, and the connections a store holds.
//!
//! The server is `just test-postgres`'s, in a container, its address in the
//! environment ([`server`]); each test makes a database of its own on it. The
//! crate's `server` feature gates the whole binary, so `just test` needs no
//! container engine.

#![cfg(feature = "server")]
// clippy::result_large_err: angzarr-ports' StoreError, as in the library.
#![allow(clippy::result_large_err)]

mod buffer;
mod connections;
mod contract;
mod format;
mod migrations;
mod outbox;
mod pooler;
mod races;
mod relay;
mod server;
mod silence;
mod tables;
mod underfoot;
