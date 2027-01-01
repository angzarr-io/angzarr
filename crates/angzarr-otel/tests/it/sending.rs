use std::slice;
use std::time::{Duration, Instant};

use file_system::Rooted;
use tokio::net::TcpListener;
use tonic::transport::{Identity, ServerTlsConfig};
use tracing::{debug_span, info, info_span};
use tracing_subscriber::layer::SubscriberExt as _;

use crate::listener::{ORDER, heard, lines, telemetry, telemetry_on};
use crate::received::Got;
use crate::receiver::{Collector, Does, until};

const LONG: Duration = Duration::from_secs(20);
const ADDRESS: &str = "OTEL_EXPORTER_OTLP_ENDPOINT";
const PROTOCOL: (&str, &str) = ("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf");
const OFTEN: (&str, &str) = ("OTEL_METRIC_EXPORT_INTERVAL", "20");

/// A program told `told` that refuses one command in one step, and stops: what is sent of
/// it has arrived by then.
async fn refuses_one(told: &[(&str, &str)]) {
    let telemetry = telemetry(told);
    let layer = telemetry.layer();
    let sending = telemetry.begin(ORDER);
    let listener = tracing_subscriber::registry().with(layer);
    tracing::subscriber::with_default(listener, step);
    sending.metrics().refused("PlaceOrder", "OutOfStock");
    sending.stop(LONG).await;
}

/// A step, with a line of the log and a library's chatter in it.
fn step() {
    let _step = info_span!("command", root = "order-1").entered();
    let _chatter = debug_span!("frame").entered();
    info!("Mrs Miller is told");
}

/// The names of the steps in `got`, and how often it says that a command was refused.
fn told_of(got: &[Got]) -> (Vec<String>, Vec<u64>) {
    let steps = got.iter().flat_map(Got::steps).map(|step| step.name);
    let points = got.iter().flat_map(Got::points);
    let refused = points.filter(|point| {
        point.measure == "angzarr.refusals" && point.attributes["command_type"] == "PlaceOrder"
    });
    (steps.collect(), refused.map(|point| point.value).collect())
}

/// Why (C-2496): an operator who names a collector finds there, under the component's
/// name, what the program did, its last act before a stop too; and what the log says of a
/// customer is nowhere in it.
// @spec MANAGE-MEASURE-007
#[tokio::test(flavor = "multi_thread")]
async fn a_collector_receives_the_steps_and_the_measures() {
    for collector in [
        Collector::grpc(|usual| usual).await,
        Collector::http().await,
    ] {
        let address = format!("http://{}", collector.at);
        let told = [(ADDRESS, address.as_str()), PROTOCOL];
        refuses_one(&told[..if collector.is_grpc { 1 } else { 2 }]).await;

        let got = collector.got();
        assert_eq!(told_of(&got), (vec!["command".to_string()], vec![1]));
        let step = got.iter().flat_map(Got::steps).next().expect("one");
        assert_eq!(step.attributes["root"], "order-1");
        assert_eq!(step.lines, 0);
        assert_eq!(step.trace.len(), 16);
        // The folders of whoever built the program, his name among them, are nobody's affair.
        assert!(!got.iter().any(|got| got.holds(file!())), "{step:?}");
        assert!(!step.attributes.keys().any(|key| key.starts_with("code.")));
        assert!(!got.iter().any(|got| got.holds("Mrs Miller")));
        for got in &got {
            let sender = got.sender();
            assert_eq!(sender["service.name"], "agg-order");
            assert_eq!(sender["service.version"], "1.2.3");
            assert_eq!(sender["service.instance.id"].len(), 32);
            assert_eq!(sender["telemetry.sdk.name"], "opentelemetry");
        }
        let on = format!("OpenTelemetry is on: measures and traces are sent to {address} (off");
        assert_eq!(lines(&on).len(), 1, "{on}");
    }
}

/// Why (C-2496): the platform names a service as it likes, and an operator looks for it
/// under that name.
// @spec MANAGE-MEASURE-007
#[tokio::test(flavor = "multi_thread")]
async fn the_variables_name_the_service() {
    let collector = Collector::grpc(|usual| usual).await;
    let address = format!("http://{}", collector.at);
    let attributes = "service.name=listed,service.version=9,team=lamps%20%26%20more";
    let listed = [
        (ADDRESS, address.as_str()),
        ("OTEL_RESOURCE_ATTRIBUTES", attributes),
    ];
    refuses_one(&listed).await;
    let named = [listed[0], listed[1], ("OTEL_SERVICE_NAME", "named")];
    refuses_one(&named).await;
    let got = collector.got();
    let senders: Vec<_> = got.iter().map(Got::sender).collect();
    let names = senders.iter().map(|sender| sender["service.name"].as_str());
    let mut names: Vec<_> = names.collect();
    names.sort_unstable();
    assert_eq!(names, ["listed", "listed", "named", "named"]);
    assert!(
        senders
            .iter()
            .all(|sender| sender["team"] == "lamps & more")
    );
    assert!(
        senders
            .iter()
            .all(|sender| sender["service.version"] == "9")
    );
}

/// Why: traces and measures often go to two systems, each with a password of its own. One
/// that was sent the other's would have been told it.
// @spec MANAGE-MEASURE-007
#[tokio::test(flavor = "multi_thread")]
async fn each_of_the_two_goes_where_its_own_variables_say() {
    let (both, traces) = (
        Collector::grpc(|usual| usual).await,
        Collector::http().await,
    );
    let (at_both, at_traces) = (
        format!("http://{}", both.at),
        format!("http://{}", traces.at),
    );
    let own = format!("{at_traces}/v1/traces");
    let told = [
        (ADDRESS, at_both.as_str()),
        ("OTEL_EXPORTER_OTLP_HEADERS", "authorization=Basic%20both"),
        ("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", own.as_str()),
        ("OTEL_EXPORTER_OTLP_TRACES_PROTOCOL", "http/protobuf"),
        (
            "OTEL_EXPORTER_OTLP_TRACES_HEADERS",
            "authorization=Bearer traces",
        ),
    ];
    refuses_one(&told).await;
    assert_eq!(told_of(&both.got()), (vec![], vec![1]));
    assert_eq!(
        told_of(&traces.got()),
        (vec!["command".to_string()], vec![])
    );
    let shown = |of: &Collector| of.got()[0].authorization.clone().expect("shown");
    assert_eq!(shown(&both), "Basic both");
    assert_eq!(shown(&traces), "Bearer traces");
    let on = format!("measures are sent to {at_both}, traces to {at_traces} (off");
    assert_eq!(lines(&on).len(), 1, "{on}");
}

/// Why: one who has compression set for all his programs gets his measures here too, and
/// reads once why they are not compressed.
// @spec MANAGE-MEASURE-007
#[tokio::test(flavor = "multi_thread")]
async fn what_is_to_be_compressed_arrives_as_it_is() {
    let collector = Collector::http().await;
    let address = format!("http://{}/", collector.at);
    let zipped = ("OTEL_EXPORTER_OTLP_COMPRESSION", "gzip");
    refuses_one(&[(ADDRESS, &address), PROTOCOL, zipped]).await;
    let one = (vec!["command".to_string()], vec![1]);
    assert_eq!(told_of(&collector.got()), one);
    let warned = lines("OpenTelemetry: not compressed");
    assert!(
        warned.len() == 1 && warned[0].starts_with("WARN") && warned[0].contains(zipped.0),
        "{warned:?}"
    );
}

/// Why: an operator with many requests records a part of them, or none, and still wants
/// every measure.
// @spec MANAGE-MEASURE-007
#[tokio::test(flavor = "multi_thread")]
async fn traces_that_are_not_wanted_are_not_sent() {
    let collector = Collector::grpc(|usual| usual).await;
    let address = format!("http://{}", collector.at);
    refuses_one(&[(ADDRESS, &address), ("OTEL_TRACES_SAMPLER", "always_off")]).await;
    assert_eq!(told_of(&collector.got()), (vec![], vec![1]));
}

/// Why: `none` is how the standard leaves one of the two out, and platforms set it. Sent all
/// the same, an operator would pay for traces that he switched off.
// @spec MANAGE-MEASURE-007
#[tokio::test(flavor = "multi_thread")]
async fn what_is_said_to_be_none_is_not_sent() {
    for (exporter, told) in [
        ("OTEL_TRACES_EXPORTER", (vec![], vec![1])),
        (
            "OTEL_METRICS_EXPORTER",
            (vec!["command".to_string()], vec![]),
        ),
    ] {
        let collector = Collector::grpc(|usual| usual).await;
        let address = format!("http://{}", collector.at);
        refuses_one(&[(ADDRESS, &address), (exporter, "none")]).await;
        assert_eq!(told_of(&collector.got()), told, "{exporter}");
    }
}

/// Why: a collector outside the cluster is reached over an encrypted connection, and its
/// certificate is often the company's own, which no system knows. One who shows another is
/// not told anything.
// @spec MANAGE-MEASURE-007
#[tokio::test(flavor = "multi_thread")]
async fn a_collector_is_known_by_its_certificate() {
    let identity = || {
        // Its lines, which a scan for secrets would take for a real one's.
        let kind = "PRIVATE KEY";
        let key = include_str!("collector.key");
        let key = format!("-----BEGIN {kind}-----\n{key}-----END {kind}-----\n");
        Identity::from_pem(include_str!("collector.pem"), key)
    };
    let shows = |server: tonic::transport::Server| {
        let tls = ServerTlsConfig::new().identity(identity());
        server.tls_config(tls).expect("an identity")
    };
    let collector = Collector::grpc(shows).await;
    let address = format!("https://{}", collector.at);
    let fs = Rooted::temp().expect("a directory");
    let file = fs.root().join("ca.pem");
    std::fs::write(file, include_bytes!("collector.pem")).expect("written");
    let known = ("OTEL_EXPORTER_OTLP_CERTIFICATE", "/ca.pem");
    let sending = telemetry_on(&fs, &[(ADDRESS, &address), known]).begin(ORDER);
    sending.metrics().refused("PlaceOrder", "OutOfStock");
    sending.stop(LONG).await;
    assert_eq!(told_of(&collector.got()), (vec![], vec![1]));

    let stranger = Collector::grpc(shows).await;
    let address = format!("https://{}", stranger.at);
    let sending = telemetry(&[(ADDRESS, &address), OFTEN]).begin(ORDER);
    sending.metrics().refused("PlaceOrder", "OutOfStock");
    sending.stop(LONG).await;
    assert!(stranger.got().is_empty());
    let told = lines(&format!("to=\"{address}\""));
    assert!(told.len() == 1 && told[0].starts_with("WARN"), "{told:?}");
}

/// Why (C-2496, C-2497): a collector that lets nobody in is one line that an operator
/// reads, not one for each try, which would bury the others; it is no alert, as nothing of
/// the program's own work is lost; he is told when it is over; and the password that it was
/// shown, which it says again in its answer, is in no line.
// @spec MANAGE-MEASURE-007
#[tokio::test(flavor = "multi_thread")]
async fn a_refusal_is_told_once_and_without_the_password() {
    for collector in [
        Collector::grpc(|usual| usual).await,
        Collector::http().await,
    ] {
        let address = format!("http://me:marker@{}", collector.at);
        let password = ("OTEL_EXPORTER_OTLP_HEADERS", "authorization=marker");
        let told = [(ADDRESS, address.as_str()), password, OFTEN, PROTOCOL];
        let told = &told[..if collector.is_grpc { 3 } else { 4 }];
        collector.does(Does::Refuse);
        let sending = telemetry(told).begin(ORDER);
        sending.metrics().refused("PlaceOrder", "OutOfStock");
        let tries = |count| {
            collector.sees("several tries", move |got| {
                (got.len() > count).then_some(got.len())
            })
        };
        let refused = tries(4).await;
        let place = format!("to=\"http://{}\"", collector.at);
        let said = lines(&place);
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(said[0].starts_with("WARN") && said[0].contains("measures are not received"));

        collector.does(Does::Take);
        tries(refused + 3).await;
        let said = lines(&place);
        assert_eq!(said.len(), 2, "{said:?}");
        assert!(said[1].starts_with("INFO") && said[1].contains("measures are received again"));
        assert_eq!(collector.got()[0].authorization.as_deref(), Some("marker"));
        assert_eq!(lines("marker"), [""; 0]);
        sending.stop(LONG).await;
    }
}

/// Why (C-2496): most often nobody is there at all, for a time or for ever.
// @spec MANAGE-MEASURE-007
#[tokio::test(flavor = "multi_thread")]
async fn a_collector_that_comes_later_is_found() {
    let place = TcpListener::bind("127.0.0.1:0").await.expect("bound");
    let at = place.local_addr().expect("bound");
    drop(place);
    let address = format!("http://{at}");
    let sending = telemetry(&[(ADDRESS, &address), OFTEN]).begin(ORDER);
    sending.metrics().refused("PlaceOrder", "OutOfStock");
    let away = format!("to=\"{address}\"");
    until("it is told that nobody is there", || {
        (!lines(&away).is_empty()).then_some(())
    })
    .await;
    let listener = TcpListener::bind(at).await.expect("free still");
    let collector = Collector::grpc_on(listener, |usual| usual);
    let refused = |got: &[Got]| {
        got.iter()
            .any(|got| told_of(slice::from_ref(got)).1 == [1])
            .then_some(())
    };
    collector.sees("what was measured before", refused).await;
    sending.stop(LONG).await;
    assert_eq!(lines(&away).len(), 2);
}

/// Why: the pod has a fixed time for its whole stop. A collector that takes a connection
/// and never answers must not use it up, on a runtime of one thread neither, on which
/// nothing goes on while that waits.
async fn a_collector_that_hangs_holds_up_no_stop() {
    for collector in [
        Collector::grpc(|usual| usual).await,
        Collector::http().await,
    ] {
        collector.does(Does::Hang);
        let address = format!("http://{}", collector.at);
        let told = [(ADDRESS, address.as_str()), OFTEN, PROTOCOL];
        let telemetry = telemetry(&told[..if collector.is_grpc { 2 } else { 3 }]);
        let layer = telemetry.layer();
        let sending = telemetry.begin(ORDER);
        let listener = tracing_subscriber::registry().with(layer);
        tracing::subscriber::with_default(listener, step);
        sending.metrics().refused("PlaceOrder", "OutOfStock");
        let asked = |got: &[Got]| (!got.is_empty()).then_some(());
        collector
            .sees("the first, which it keeps waiting", asked)
            .await;
        let stops = Instant::now();
        sending.stop(Duration::from_millis(500)).await;
        let took = stops.elapsed();
        assert!(took < Duration::from_secs(3), "{took:?}");
    }
}

// @spec MANAGE-MEASURE-007
#[tokio::test(flavor = "multi_thread")]
async fn a_collector_that_hangs_holds_up_no_stop_of_many_threads() {
    a_collector_that_hangs_holds_up_no_stop().await;
}

// @spec MANAGE-MEASURE-007
#[tokio::test(flavor = "current_thread")]
async fn a_collector_that_hangs_holds_up_no_stop_of_one_thread() {
    a_collector_that_hangs_holds_up_no_stop().await;
}

/// Why: a program that learns only from its business process what it is hears of steps from
/// its start on. Those before are nobody's yet; those after are sent.
// @spec MANAGE-MEASURE-007
#[tokio::test(flavor = "multi_thread")]
async fn steps_are_sent_once_the_service_has_a_name() {
    let collector = Collector::grpc(|usual| usual).await;
    let address = format!("http://{}", collector.at);
    let telemetry = telemetry(&[(ADDRESS, &address)]);
    assert!(!telemetry.is_named());
    heard(&telemetry, || {
        drop(info_span!("early").entered());
    });
    let layer = telemetry.layer();
    let sending = telemetry.begin(ORDER);
    let listener = tracing_subscriber::registry().with(layer);
    tracing::subscriber::with_default(listener, step);
    sending.stop(LONG).await;
    assert_eq!(told_of(&collector.got()).0, ["command"]);
}
