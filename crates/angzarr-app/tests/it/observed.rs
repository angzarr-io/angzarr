//! An application whose log, measures and traces angzarr-app sees to. What it shows on
//! stderr is held by a program's tests (angzarr-build-alarms-app).

use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use angzarr_embedded::testing::Logged;
use tracing::subscriber::NoSubscriber;

use crate::{components, deposit};

/// A collector that hangs up on whoever calls: its address, and how many did.
fn collector() -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bound");
    let at = format!("http://{}", listener.local_addr().expect("bound"));
    let called = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&called);
    std::thread::spawn(move || {
        for caller in listener.incoming() {
            count.fetch_add(1, Ordering::SeqCst);
            drop(caller);
        }
    });
    (at, called)
}

/// Why: a process has one listener for `tracing`. An author who has his own keeps it, and his
/// log; but he would look for his traces in vain, unless he is told why there are none. What
/// was measured last is sent at the stop, or a short run would be seen nowhere.
#[tokio::test(flavor = "multi_thread")]
async fn a_listener_of_the_authors_stays_and_he_is_told_of_the_traces() {
    // It may be there already: then that one is the author's.
    let _ = tracing::subscriber::set_global_default(NoSubscriber::new());
    let (at, called) = collector();
    for (variables, sent) in [
        (vec![], false),
        (vec![("OTEL_EXPORTER_OTLP_ENDPOINT", at.as_str())], true),
    ] {
        let logged = Logged::new();
        let app = angzarr_app::in_memory().env(variables).observed("casino");
        let app = logged.during(app.with(components()).start()).await;
        let app = app.expect("it starts");
        let lines = logged.of("angzarr_app::observed");
        let told = lines.iter().filter_map(|line| line.field("message"));
        let told: Vec<_> = told.collect();
        assert_eq!(told.len(), usize::from(sent), "{told:?}");
        assert!(told.iter().all(|one| one.contains("no trace is sent")));
        deposit(&app, 1, 500).await.expect("taken");
        app.stop().await.expect("stopped");
        assert_eq!(called.load(Ordering::SeqCst) > 0, sent);
    }
}

/// Why: what the author measures through is his choice, and goes before the usual one.
#[tokio::test(flavor = "multi_thread")]
async fn measures_of_the_authors_own_go_before_the_usual_ones() {
    let (at, called) = collector();
    let none = angzarr_embedded::angzarr_ports::metrics::Unmeasured;
    let app = angzarr_app::in_memory()
        .env([
            ("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", at.as_str()),
            ("OTEL_TRACES_EXPORTER", "none"),
        ])
        .settings(move |app| app.metrics(Arc::new(none)))
        .observed("casino");
    let app = app.with(components()).start().await.expect("it starts");
    deposit(&app, 1, 500).await.expect("taken");
    app.stop().await.expect("stopped");
    assert_eq!(called.load(Ordering::SeqCst), 0);
}

/// Why: a level that is misspelt would hide what it was set to show. The start tells which
/// variable it is, and what that takes.
#[tokio::test]
async fn a_level_that_is_none_ends_the_start() {
    let app = angzarr_app::in_memory().env([("ANGZARR_LOG", "loud")]);
    let Err(refused) = app.observed("casino").with(components()).start().await else {
        panic!("it started");
    };
    let told = format!("{refused:?}");
    assert!(told.contains("ANGZARR_LOG"), "{told}");
    assert!(told.contains("error,warn,info"), "{told}");
}
