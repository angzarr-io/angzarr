//! An application with alarms: the policy that sets an order's, generated and
//! written here, over the shop's aggregates and the scheduler, each a crate of
//! its own.

angzarr_embedded::include_generated!();

pub mod default_payment_deadline;

// The application's components, its alarms told that they are due by hand.
#[cfg(test)]
#[path = "alarms.test.rs"]
mod alarms;

// The same as a host builds it, over a stop and a start.
#[cfg(test)]
#[path = "hosted.test.rs"]
mod hosted;

// The same, its process killed and started again: the test's program, and what kills it.
#[cfg(test)]
#[path = "killed.test.rs"]
mod killed;
#[cfg(test)]
#[path = "../../angzarr-build-buyin-app/tests/it/killing.test.rs"]
mod killing;

// The same over Postgres: two copies at once, and one that crashed (`just
// test-postgres`).
#[cfg(all(test, feature = "server"))]
#[path = "postgres.test.rs"]
mod postgres;
#[cfg(all(test, feature = "server"))]
#[path = "../../angzarr-scheduler/src/server.test.rs"]
mod server;
