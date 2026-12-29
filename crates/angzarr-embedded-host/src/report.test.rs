//! What the App tells its host of its event handlers.

use std::num::NonZeroU32;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_embedded::angzarr_router::cpb::ProjectorService;
use angzarr_embedded::testing::{Logged, LoggedEvent};
use angzarr_embedded::{angzarr_bus, Registry, StoreError, Suspension};
use angzarr_ports::memory::MemoryStore;

use super::Report;
use crate::counted::Logging;
use crate::described::{Described as _, Named};
use crate::seating::{registry, send, Broken, BROKEN};
use crate::stores::tests::Opening;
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
    let app = App::builder(Arc::new(store.clone()), registered, crate::TokioTime::new())
        .spawn_on(Arc::new(Logging(logged.clone())))
        .start()
        .await
        .expect("the App starts");
    let call = app.handle(send("table", 1, "test.table.v1.Seat"));
    call.await.expect("the call's own decision stands");
    app.quiet().await;

    let failed = logged.of(angzarr_embedded::log::BUS);
    let told = |outcome| {
        let ours = |line: &&LoggedEvent| line.field("outcome") == Some(outcome);
        let lines = failed.iter().filter(ours);
        lines
            .map(|line| line.field("subscription"))
            .collect::<Vec<_>>()
    };
    assert_eq!(told("dead_lettered"), [Some(BROKEN)], "{failed:?}");
    assert_eq!(told("tried"), [Some(BROKEN)], "{failed:?}");
    app.shutdown(Duration::ZERO).await;
}

/// Why (C-1716, C-2287, MANAGE-RESUME-001): a suspended handler waits for a
/// person, so the host is told of it apart from the failures, and it is logged
/// for the host that gave no callback. An operator's resume is the App's to
/// give, and refused where there is nothing to resume.
#[tokio::test(flavor = "multi_thread")]
async fn a_suspended_handler_is_told_and_logged_once_and_resumed_through_the_app() {
    let logged = Logged::new();
    let told = Arc::new(Mutex::new(Vec::new()));
    let hears = Arc::clone(&told);
    let app = App::builder(
        Arc::new(MemoryStore::new()),
        projecting(Broken),
        crate::TokioTime::new(),
    )
    .spawn_on(Arc::new(Logging(logged.clone())))
    .suspend_after(NonZeroU32::MIN)
    .on_serve_report(move |report| {
        let Report::Served { report, .. } = report;
        if let angzarr_bus::Report::Suspended { subscription } = report {
            hears.lock().unwrap().push(subscription.to_string());
        }
    })
    .start()
    .await
    .expect("the App starts");
    for n in [1, 2] {
        let call = app.handle(send("table", n, "test.table.v1.Seat"));
        call.await.expect("the call's own decision stands");
        app.quiet().await;
    }
    assert_eq!(*told.lock().unwrap(), [BROKEN], "once");
    let lines = logged.of(angzarr_embedded::log::BUS);
    let alerts: Vec<_> = (lines.iter())
        .filter(|line| line.field("outcome").is_none())
        .map(|line| (line.level.to_string(), line.field("subscription")))
        .collect();
    assert_eq!(alerts, [("ERROR".to_string(), Some(BROKEN))], "{lines:?}");

    let whole = Suspension::of_handler(BROKEN);
    assert_eq!(app.resume(&(), &whole).await, Ok(()));
    let again: Result<(), StoreError> = app.resume(&(), &whole).await;
    assert_eq!(again, Err(whole.not_found()));
    app.shutdown(Duration::ZERO).await;
}

/// Why (C-1716): a handler is counted and suspended in each store apart, and
/// its resume needs the store's key. Where an application has several, an alert
/// that named the handler alone would leave the operator to try each.
#[tokio::test(flavor = "multi_thread")]
async fn the_alert_of_a_suspended_handler_names_the_store_it_is_suspended_in() {
    let logged = Logged::new();
    let told = Arc::new(Mutex::new(Vec::new()));
    let hears = Arc::clone(&told);
    let app = App::builder(
        Opening::default(),
        projecting(Broken),
        crate::TokioTime::new(),
    )
    .spawn_on(Arc::new(Logging(logged.clone())))
    .suspend_after(NonZeroU32::MIN)
    .on_serve_report(move |report| {
        let Report::Served { store, report } = report;
        if let angzarr_bus::Report::Suspended { subscription } = report {
            let said = (store.to_string(), subscription.to_string());
            hears.lock().unwrap().push(said);
        }
    })
    .start()
    .await
    .expect("the App starts");
    let of = |tenant: &str| (format!("tenant {tenant}"), BROKEN.to_string());
    for tenant in ["a", "b"] {
        let key = tenant.to_string();
        let before = app.component_readiness(&key, BROKEN).await;
        assert_eq!(before.expect("read").suspensions, [], "nor by the other's");
        let call = app.handle_in(&key, send("table", 1, "test.table.v1.Seat"));
        call.await.expect("the call's own decision stands");
        app.quiet().await;
        let after = app.component_readiness(&key, BROKEN).await;
        assert_eq!(after.expect("read").suspensions.len(), 1);
    }
    assert_eq!(*told.lock().unwrap(), [of("a"), of("b")]);
    let lines = logged.of(angzarr_embedded::log::BUS);
    let alerts: Vec<_> = (lines.iter())
        .filter(|line| line.field("outcome").is_none())
        .map(|line| line.field(angzarr_embedded::log::STORE_NAME))
        .collect();
    assert_eq!(alerts, [Some("tenant a"), Some("tenant b")], "{lines:?}");
    app.shutdown(Duration::ZERO).await;
}

/// Why: while a handler's connection to another program is down nothing fails, so
/// no other line tells of it. The quick tries warn; what outlasts them is an alert.
#[tokio::test]
async fn a_connection_lost_is_logged_and_told_to_the_host() {
    let logged = Logged::new();
    let told = Arc::new(Mutex::new(0));
    let hears = Arc::clone(&told);
    let tell = super::logged(Arc::new(move |_| *hears.lock().unwrap() += 1));
    let cause = coded_diagnostic::Report::of(&StoreError::PurgeNotEnabled);
    let telling = logged.during(async {
        for alert in [false, true] {
            tell(&Report::Served {
                store: "tenant a",
                report: &angzarr_bus::Report::Disconnected {
                    subscription: BROKEN,
                    cause: &cause,
                    alert,
                },
            });
        }
    });
    telling.await;
    let lines = logged.of(angzarr_embedded::log::BUS);
    let lines: Vec<_> = (lines.iter())
        .map(|line| (line.level.to_string(), line.field("reason")))
        .collect();
    let why = Some(coded_diagnostic::Diagnostic::code(&cause));
    assert_eq!(lines, [("WARN".into(), why), ("ERROR".into(), why)]);
    assert_eq!(*told.lock().unwrap(), 2);
}

/// Why (C-2480): whoever reads the log for what waits finds the end there as they found
/// the alert, by handler, stream and event, though the host gave no callback. It is good
/// news: at error it would call a person once more.
#[test]
fn the_end_of_a_wait_is_logged_and_is_no_alert() {
    let logged = Logged::new();
    let stream = angzarr_embedded::v1::Cover {
        aggregate: "table".to_string(),
        root: Some(angzarr_embedded::v1::Uuid::from_bytes([1; 16])),
        edition: None,
    };
    let told = super::telling(&super::logged(super::unheard()), "the store");
    tracing::dispatcher::with_default(&logged.dispatch(), || {
        told(&angzarr_bus::Report::Released {
            subscription: BROKEN,
            stream: &stream,
            sequence: 7,
        });
    });
    let lines = logged.of(angzarr_embedded::log::BUS);
    let [line] = &lines[..] else {
        panic!("one line: {lines:?}");
    };
    assert_eq!(line.level.to_string(), "INFO");
    let said = ["subscription", "sequence", "outcome"].map(|field| line.field(field));
    assert_eq!(said, [Some(BROKEN), Some("7"), Some("released")]);
    let named = line.field("stream").expect("the stream");
    assert!(named.starts_with("table/"), "{named}");
}
