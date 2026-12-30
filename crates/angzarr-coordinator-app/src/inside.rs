//! Components that a program has in itself, in place of a business process: written in
//! Rust, registered as an application of one program registers its own.

use std::fmt::Debug;
use std::sync::Arc;

use angzarr_embedded::{BoxFuture, Registry, Time};
use angzarr_embedded_host::App;
use angzarr_store_postgres::{PostgresStore, PostgresTables};
use coded_diagnostic::Report;

/// The way to tables of the components' own, in the coordinator's database.
pub type Tables = PostgresTables;

/// The application that the coordinator runs, as its other callers have it.
pub type Coordinator = Arc<App<Arc<PostgresStore>>>;

/// What runs beside the application once it is started, on its time: polled for as long
/// as the program runs, and dropped before the application is told to stop.
pub type Beside = Box<dyn FnOnce(Coordinator, Arc<dyn Time>) -> BoxFuture<'static, ()> + Send>;

/// One aggregate, and the event handlers of its own events that belong to it. The
/// aggregate is exposed and its events are published, as those of one in a business
/// process are; its handlers are fed in the program, and what they send to any other
/// aggregate goes to that one's coordinator.
pub trait Inside: Debug + Send + Sync {
    /// The en-US messages of the errors that [`Inside::register`] ends with.
    fn messages(&self) -> &'static str;

    /// Puts them into `registry`, the aggregate first. What tables they need besides the
    /// events are in the component's own database, by `tables`.
    ///
    /// # Errors
    ///
    /// Why they cannot run, which ends the program.
    fn register<'a>(
        &'a self,
        registry: &'a mut Registry,
        tables: Tables,
    ) -> BoxFuture<'a, Result<Beside, Report>>;
}
