//! angzarr-bus-rabbitmq's integration tests, one binary (CLAUDE.md, Tests): a module
//! per subject, and the helpers they share, over a real RabbitMQ.
//!
//! The server is `just test-rabbitmq`'s, in a container, its address in the
//! environment ([`server`]); each test has an exchange and queues of its own on it. The
//! crate's `server` feature gates the whole binary, so `just test` needs no container
//! engine. The tests of [`alone`] stop the server or starve it, and the recipe runs them after all
//! others, one at a time.

#![cfg(feature = "server")]

mod alone;
mod contract;
mod copies;
mod door;
mod leaving;
mod loss;
mod queue;
mod server;
mod world;
