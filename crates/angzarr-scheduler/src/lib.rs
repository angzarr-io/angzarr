//! Alarms for an angzarr application: a stream is told that an instant it waits
//! for was reached, a [durable timer]. "If no payment arrives within 15 minutes, cancel the order."
//!
//! A policy sets the alarm, by its target, its name and its instant, and cancels
//! it ([`AlarmOutputs`]); the target takes the fact
//! [`RecordAlarm`](domain::RecordAlarm) and compares it with its own state,
//! since a cancel or a new instant can cross an alarm that has just fired.
//!
//! It is a package of ordinary components: an application adds it, and nothing
//! else of angzarr depends on it (`archlint-scheduler.toml`). [`register`] puts
//! three into the application's registry, as the specification declares them
//! (`io/angzarr/scheduler/v1/scheduler.proto`):
//!
//! - the scheduler, an aggregate with one stream for each target
//!   ([`scheduler_of`]): the alarms of it that are set;
//! - the list, a projector: every alarm that is set, by instant, in one SQLite
//!   table on a pool that the host hands in;
//! - Delivery, a policy: an alarm that fired becomes the target's fact.
//!
//! What it returns, [`Alarms`], makes the [`Clock`], which tells the scheduler
//! what is due. No alarm fires until the host runs it. This crate opens no
//! connection, starts no task and reads no time but the host's:
//!
//! ```no_run
//! # use std::{sync::Arc, time::Duration};
//! # use angzarr_embedded::Registry;
//! # use angzarr_store_sqlite::{SqliteStore, sqlx::SqlitePool};
//! # async fn run(
//! #     mut registry: Registry, store: Arc<SqliteStore>, pool: SqlitePool,
//! #     asked_to_stop: impl Future<Output = ()>,
//! # ) -> Result<(), Box<dyn std::error::Error>> {
//! use angzarr_embedded::angzarr_bus::stop;
//! use angzarr_embedded_host::{App, TokioSpawn, TokioTime};
//! use angzarr_scheduler::domain::SchedulerAggregateClient;
//!
//! let alarms = angzarr_scheduler::register(&mut registry, pool).await?;
//! let time = TokioTime::new();
//! let app = App::builder(store, registry, time.clone())
//!     .spawn_on(Arc::new(TokioSpawn::current()))
//!     .start()
//!     .await?;
//! let app = Arc::new(app);
//!
//! let (stop, stopped) = stop();
//! let clock = alarms.clock(SchedulerAggregateClient::new(app.clone()), time);
//! let clock = tokio::spawn(clock.run(stopped, |error| eprintln!("{error}")));
//!
//! asked_to_stop.await;
//! // The clock first, then the application.
//! stop.fire();
//! clock.await?;
//! app.shutdown(Duration::from_secs(10)).await;
//! # Ok(())
//! # }
//! ```
//!
//! # Never delete a scheduler's stream whose target lives on
//!
//! It ends that target's alarms for good. Those that are set go from the list and
//! do not fire, and none can be set again, as a deleted stream takes nothing more.
//! A policy's `ArmAlarm` for it is then not set, and the policy goes on as if it
//! were: no failure and no dead letter, only an error in the log, under
//! `angzarr_embedded::command`, with the reason `ANGZARR_REASON_STREAM_PURGED`.
//!
//! # An application's protos
//!
//! They import the scheduler's, for `ArmAlarm`, `CancelAlarm` and `RecordAlarm`.
//! Cargo hands the build script of a crate that depends on this one the
//! directory to import it from, in `DEP_ANGZARR_SCHEDULER_PROTO_DIR`. The
//! package's types are this crate's: its wire types [`wire`] (angzarr-build's
//! `wire_with` and the `wire` paths of `markup_domain_with`), its domain types
//! [`domain`] (the `domain` paths).
//!
//! # Dependencies
//!
//! Beside the kernel: angzarr-store-sqlite, for the sqlx that it re-exports, so
//! that a host has one; angzarr-proto, prost and prost-types, which the generated
//! wire types name; and tokio's `select!` and its watch channel, for the clock's
//! wait for whichever comes first, with none of its runtime.
//!
//! [durable timer]: https://github.com/angzarr-io/angzarr/blob/main/docs/prior-art.md#durable-timer

/// The scheduler's wire types, generated from its proto.
pub mod wire {
    include!(concat!(env!("OUT_DIR"), "/io.angzarr.scheduler.v1.rs"));
}
/// The scheduler's domain layer, generated from its proto: its messages as an
/// application's policies and aggregates hold them.
pub mod domain {
    include!(concat!(
        env!("OUT_DIR"),
        "/io.angzarr.scheduler.v1.domain.rs"
    ));
}
/// Each component's generated descriptor.
mod descriptors {
    include!(concat!(env!("OUT_DIR"), "/angzarr-descriptors.rs"));
}

mod clock;
mod delivery;
mod error;
mod list;
mod outputs;
mod register;
mod scheduler;

pub use clock::Clock;
pub use error::SchedulerError;
pub use outputs::AlarmOutputs;
pub use register::{Alarms, register, register_with_list};
pub use scheduler::scheduler_of;

/// This crate's en-US messages, its name first: the text of
/// `locales/en-US/messages.ftl`, its ids under the crate's package name
/// (`coded_diagnostic::build`).
pub const EN_US: (&str, &str) = (
    env!("CARGO_PKG_NAME"),
    include_str!(concat!(env!("OUT_DIR"), "/en-US.ftl")),
);
