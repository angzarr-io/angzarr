//! What the App tells its host of its event handlers.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_embedded::angzarr_bus;
use angzarr_embedded::angzarr_ports::metrics::Recorder;
use angzarr_embedded::angzarr_router::cpb;
use angzarr_embedded::angzarr_router::cpb::ProjectorService;
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::testing::Logged;
use angzarr_embedded::Registry;
use angzarr_ports::memory::MemoryStore;
use coded_diagnostic::Diagnostic as _;

use super::Report;
use crate::counted::Logging;
use crate::described::{Described as _, Named};
use crate::seating::{held, registry, sampled, send, Broken, BROKEN};
use crate::App;

/// The table and the player, and `projector` of the table.
fn projecting(projector: impl ProjectorService + Named + 'static) -> Registry {
    let mut registry = registry();
    registry.handler_projector(&["table"], projector).unwrap();
    registry
}

/// Why (silent-error audit F1): what a handler that runs beside its store
/// fails on, no call answers. It is logged under the bus's target, whatever
/// the host's report callback, or a host that gave none hears nothing.
#[tokio::test(flavor = "multi_thread")]
async fn an_event_a_handler_failed_is_logged_with_no_report_callback() {
    let store = MemoryStore::new();
    let logged = Logged::new();
    let projector = Broken;
    let registered = projecting(projector);
    let app = App::builder(Arc::new(store.clone()), registered)
        .spawn_on(Arc::new(Logging(logged.clone())))
        .start()
        .await
        .expect("the App starts");
    let at = sampled(1);
    let call = app.handle(send("table", 1, "test.table.v1.Seat"), &at);
    call.await.expect("the call's own decision stands");
    assert!(held(&app, BROKEN).await);

    let failed = logged.of(angzarr_embedded::log::BUS);
    assert_eq!(failed.len(), 1, "{failed:?}");
    assert_eq!(failed[0].field("subscription"), Some(BROKEN));
    app.shutdown(Duration::ZERO).await;
}

/// A self-positioned projector (decision 14.172) over the table that
/// answers every page handled and never records its position: its commit
/// leaves out what it answered.
struct Unmoved;

/// [`Unmoved`]'s name.
const UNMOVED: &str = "projector-seating-unmoved";

impl ProjectorService for Unmoved {
    fn project<'a>(
        &'a self,
        _: &'a cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move { Ok(cpb::ProjectResponse::default()) })
    }

    fn positions<'a>(
        &'a self,
        _: &'a cpb::PositionsRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::PositionsResponse, CodedError>> {
        Box::pin(std::future::ready(Ok(cpb::PositionsResponse::default())))
    }

    fn list_positions<'a>(
        &'a self,
        _: &'a cpb::ListPositionsRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ListPositionsResponse, CodedError>> {
        Box::pin(std::future::ready(
            Ok(cpb::ListPositionsResponse::default()),
        ))
    }

    fn clear<'a>(
        &'a self,
        _: &'a cpb::ClearRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ClearResponse, CodedError>> {
        Box::pin(std::future::ready(Ok(cpb::ClearResponse::default())))
    }

    fn advance<'a>(
        &'a self,
        _: &'a cpb::AdvanceRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::AdvanceResponse, CodedError>> {
        Box::pin(std::future::ready(Ok(cpb::AdvanceResponse::default())))
    }
}

impl Named for Unmoved {
    fn name(&self) -> &str {
        UNMOVED
    }

    fn keeps_position(&self) -> bool {
        true
    }
}

/// Why (decision 14.172 as amended): a sequencing anomaly a handler meets (a
/// self-positioned projector answering an event handled whose position
/// did not move past it) is surfaced outward, never absorbed: logged
/// under the sequencing target, counted by its
/// code, and told to the host's report callback.
#[tokio::test(flavor = "multi_thread")]
async fn a_sequencing_anomaly_is_logged_counted_and_told_to_the_host() {
    let store = MemoryStore::new();
    let logged = Logged::new();
    let metrics = Arc::new(Recorder::new());
    let told = Arc::new(Mutex::new(Vec::new()));
    let telling = told.clone();
    let projector = Unmoved;
    let registered = projecting(projector);
    let app = App::builder(Arc::new(store.clone()), registered)
        .spawn_on(Arc::new(Logging(logged.clone())))
        .metrics(metrics.clone())
        .on_serve_report(move |report| {
            if let Report::Served(angzarr_bus::Report::Anomaly(anomaly)) = report {
                telling.lock().unwrap().push(anomaly.code().to_string());
            }
        })
        .start()
        .await
        .expect("the App starts");
    let at = sampled(1);
    let call = app.handle(send("table", 1, "test.table.v1.Seat"), &at);
    call.await.expect("the call's own decision stands");
    assert!(held(&app, UNMOVED).await);
    // It is tried again for as long as it runs: counted once it has stopped.
    app.shutdown(Duration::ZERO).await;

    let unmoved = "angzarr-bus-mark-unmoved";
    let sequencing = logged.of(angzarr_embedded::log::SEQUENCING);
    let met = sequencing.len();
    assert!(met > 0);
    assert_eq!(sequencing[0].field("subscription"), Some(UNMOVED));
    assert_eq!(sequencing[0].field("reason"), Some(unmoved));
    assert_eq!(metrics.serve_failures(UNMOVED, unmoved), met as u64);
    assert_eq!(*told.lock().unwrap(), vec![unmoved; met]);
}
