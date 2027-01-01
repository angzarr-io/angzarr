//! An application whose log, measures and traces angzarr-app sees to. What it shows on
//! stderr is held by a program's tests (angzarr-build-alarms-app).

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use angzarr_app::{App, HostError};
use angzarr_build_buyin_app::domain::{TableClient, TableRoot};
use angzarr_embedded::angzarr_ports::metrics::MESSAGE_DURATION;
use angzarr_embedded::markup::AggregateRoot as _;
use angzarr_embedded::testing::Logged;
use tokio::net::TcpListener;
use tracing::subscriber::NoSubscriber;

use crate::received::{Got, Point, Step, requests};
use crate::{components, deposit};

const ENDPOINT: &str = "OTEL_EXPORTER_OTLP_ENDPOINT";
const PROTOCOL: (&str, &str) = ("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf");

/// A collector: its address, and what it was sent.
async fn collector() -> (String, Arc<Mutex<Vec<Got>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bound");
    let at = format!("http://{}", listener.local_addr().expect("bound"));
    let kept = Arc::<Mutex<Vec<Got>>>::default();
    let keeps = Arc::clone(&kept);
    tokio::spawn(async move {
        while let Ok((caller, _)) = listener.accept().await {
            let keeps = Arc::clone(&keeps);
            tokio::spawn(requests(caller, move |got| {
                keeps.lock().expect("no test panics here").push(got);
                std::future::ready(("200 OK", String::new()))
            }));
        }
    });
    (at, kept)
}

/// The casino, started with `variables`.
async fn casino(variables: &[(&str, &str)]) -> Result<App, HostError> {
    let app = angzarr_app::in_memory().env(variables.iter().copied());
    app.observed("casino").with(components()).start().await
}

/// What angzarr-app said of its listener while `logged` heard it.
fn said(logged: &Logged) -> Vec<String> {
    let lines = logged.of("angzarr_app::observed");
    let said = lines.iter().filter_map(|line| line.field("message"));
    said.map(str::to_string).collect()
}

/// Why (rulings 736 and 738): what an author is promised with one variable set. His
/// collector has the application under its name, each command with all that followed from it
/// in one trace, and the measures; and nothing of where the program was built.
///
/// Run by nextest (`just test-pkg angzarr-app`), a process for each test: a process has one
/// listener for `tracing`, and under `cargo test` another test's is there already.
#[tokio::test(flavor = "multi_thread")]
async fn a_collector_has_the_steps_in_one_trace_and_the_measures() {
    let (at, got) = collector().await;
    let told = [(ENDPOINT, at.as_str()), PROTOCOL];
    let app = casino(&told).await.expect("it starts");
    deposit(&app, 1, 500).await.expect("taken");
    let table = TableClient::new(&app).join_table(TableRoot::natural("green").expect("a name"));
    let joined = table.wallet(vec![1; 16]).cents(30).buy_in(vec![3; 16]);
    joined.send([2; 16]).await.expect("answered");
    app.quiet().await;

    // Another application of this program finds the listener there, and it is no author's.
    let logged = Logged::new();
    let second = logged.during(casino(&told)).await.expect("it starts");
    let [said] = &said(&logged)[..] else {
        panic!("one line");
    };
    assert!(
        said.contains("another application of this program was observed before"),
        "{said}"
    );
    second.stop().await.expect("stopped");
    app.stop().await.expect("stopped");

    let got = got.lock().expect("no test panics here");
    for one in &*got {
        assert_eq!(one.sender()["service.name"], "casino");
        assert!(!one.holds(".rs"), "a source's path");
        assert_eq!(one.authorization, None);
    }
    let steps: Vec<_> = got.iter().flat_map(Got::steps).collect();
    assert!(steps.iter().all(|step| step.lines == 0), "never the log");
    let traces = |aggregate: &str| {
        let of = |step: &&Step| step.attributes.get("angzarr.aggregate") == Some(&aggregate.into());
        let traces = steps.iter().filter(of).map(|step| step.trace.clone());
        traces.collect::<BTreeSet<_>>()
    };
    assert_eq!(traces("table").len(), 1, "{steps:#?}");
    assert_eq!(traces("buyin"), traces("table"), "{steps:#?}");
    let of = |point: &Point| {
        let its = point
            .attributes
            .values()
            .any(|one| one == "buyin.v1.JoinTable");
        point.measure == MESSAGE_DURATION && its && point.value == 1
    };
    let mut points = got.iter().flat_map(Got::points);
    assert!(points.any(|point| of(&point)), "how long the command took");
}

/// Why: whoever looks for why his application does not start has the steps until then at his
/// collector, and not only what a start that succeeded sends.
///
/// Run by nextest (`just test-pkg angzarr-app`), a process for each test: a process has one
/// listener for `tracing`, and under `cargo test` another test's is there already.
#[tokio::test(flavor = "multi_thread")]
async fn a_start_that_fails_sends_its_last_too() {
    let (at, got) = collector().await;
    let app = angzarr_app::in_memory().env([(ENDPOINT, at.as_str()), PROTOCOL]);
    let fails = |_: &mut angzarr_embedded::Registry| {
        let _step = tracing::info_span!("chairs put up").entered();
        Err(angzarr_embedded::Misconfigured::MissingProgramVersion {
            component: "chairs".to_string(),
        })
    };
    let refused = app.observed("casino").with(fails).start().await;
    assert!(refused.is_err());
    let got = got.lock().expect("no test panics here");
    let steps: Vec<_> = got.iter().flat_map(Got::steps).collect();
    assert!(steps.iter().any(|step| step.name == "chairs put up"));
}

/// Why: a process has one listener for `tracing`. An author who has his own keeps it, and his
/// log; but he would look for his traces in vain, unless he is told why there are none. What
/// was measured last is sent at the stop, or a short run would be seen nowhere.
#[tokio::test(flavor = "multi_thread")]
async fn a_listener_of_the_authors_stays_and_he_is_told_of_the_traces() {
    // It may be there already: then that one is the author's.
    let _ = tracing::subscriber::set_global_default(NoSubscriber::new());
    let (at, got) = collector().await;
    for (variables, sent) in [
        (&[][..], false),
        (&[(ENDPOINT, at.as_str()), PROTOCOL][..], true),
    ] {
        let logged = Logged::new();
        let app = logged.during(casino(variables)).await;
        let app = app.expect("it starts");
        let told = said(&logged);
        assert_eq!(told.len(), usize::from(sent), "{told:?}");
        assert!(told.iter().all(|one| one.contains("no trace is sent")));
        deposit(&app, 1, 500).await.expect("taken");
        app.stop().await.expect("stopped");
        let got = got.lock().expect("no test panics here");
        let measures = got.iter().flat_map(Got::points);
        assert_eq!(measures.count() > 0, sent);
    }
}

/// Why: what the author measures through is his choice, and goes before the usual one.
#[tokio::test(flavor = "multi_thread")]
async fn measures_of_the_authors_own_go_before_the_usual_ones() {
    let (at, got) = collector().await;
    let none = angzarr_embedded::angzarr_ports::metrics::Unmeasured;
    let app = angzarr_app::in_memory()
        .env([
            ("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", at.as_str()),
            ("OTEL_TRACES_EXPORTER", "none"),
            PROTOCOL,
        ])
        .settings(move |app| app.metrics(Arc::new(none)))
        .observed("casino");
    let app = app.with(components()).start().await.expect("it starts");
    deposit(&app, 1, 500).await.expect("taken");
    app.stop().await.expect("stopped");
    let got = got.lock().expect("no test panics here");
    assert_eq!(got.iter().flat_map(Got::points).count(), 0);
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
