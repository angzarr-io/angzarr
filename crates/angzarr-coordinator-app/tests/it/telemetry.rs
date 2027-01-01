//! What a coordinator sends of its measures and its steps, received by a collector over the
//! network. The rules of the variables themselves are held by angzarr-otel's tests.

use std::ffi::OsString;
use std::os::unix::ffi::OsStringExt as _;
use std::time::{Duration, Instant};

use tokio::net::TcpListener;

use crate::alone::elsewhere;
use crate::program::{Lines, Program, SAFETY_NET, until};

const ADDRESS: &str = "OTEL_EXPORTER_OTLP_ENDPOINT";

/// Why: the pod has a fixed time for its whole stop, in which the business process ends
/// too. A collector that takes a connection and never answers must not use that up. And a
/// coordinator whose name its platform gives is heard of from its start, which is when an
/// operator looks for one that waits for its database.
// @spec MANAGE-MEASURE-007
#[tokio::test(flavor = "multi_thread")]
async fn a_collector_that_does_not_answer_holds_up_no_stop() {
    let silent = TcpListener::bind("127.0.0.1:0").await.expect("bound");
    let address = format!("http://{}", silent.local_addr().expect("bound"));
    let told = [
        (ADDRESS, address.as_str()),
        ("OTEL_METRIC_EXPORT_INTERVAL", "20"),
        ("OTEL_SERVICE_NAME", "order-of-the-shop"),
        ("ANGZARR_STOP_WITHIN", "100ms"),
    ];
    let lines = Lines::default();
    let program = Program::started(&mut elsewhere(&told), &lines);
    let caller = tokio::time::timeout(SAFETY_NET, silent.accept()).await;
    let _caller = caller.expect("it sends").expect("called");
    let stops = Instant::now();
    assert!(program.terminated().await.success());
    let took = stops.elapsed();
    assert!(took < Duration::from_secs(4), "{took:?}");
    let said =
        async || (lines.all().into_iter()).find(|line| line.contains("not received in time"));
    let said = until("it says that it did not wait", said).await;
    assert!(said.trim_start().starts_with("WARN"), "{said}");
}

/// Why (C-2496): most coordinators have no collector. One that sent somewhere all the same
/// would try somebody else's port for as long as it runs. That OpenTelemetry is there, and
/// what turns it on, is said to whoever asks for all that is logged.
// @spec MANAGE-MEASURE-007
#[tokio::test(flavor = "multi_thread")]
async fn nothing_is_sent_that_nobody_asked_for() {
    let lines = Lines::default();
    let mut command = elsewhere(&[("ANGZARR_LOG", "debug")]);
    let program = Program::started(&mut command, &lines);
    let off = async || {
        (lines.all().iter())
            .any(|line| line.contains("built in and off"))
            .then_some(())
    };
    until("it says that nothing is sent", off).await;
    let threads = format!("/proc/{}/task", program.id());
    let threads = std::fs::read_dir(threads).expect("it runs").map(|thread| {
        let thread = thread.expect("read").path().join("comm");
        std::fs::read_to_string(thread).unwrap_or_default()
    });
    let threads: Vec<_> = threads.collect();
    assert!(threads.len() > 1, "{threads:?}");
    let sends = |thread: &String| thread.starts_with("OpenTelemetry");
    assert!(!threads.iter().any(sends), "{threads:?}");
    assert!(program.terminated().await.success());
}

/// Why: a program sends whatever is said of the collector in its environment, wrong or
/// right, and coordinates all the same.
// @spec MANAGE-MEASURE-007
#[tokio::test(flavor = "multi_thread")]
async fn a_collector_that_cannot_be_is_an_error_and_no_end() {
    let lines = Lines::default();
    let mut command = elsewhere(&[]);
    // No UTF-8, which would be passed over without a word.
    let address = [b"http://marker".as_slice(), b"\xff"].concat();
    command.env(ADDRESS, OsString::from_vec(address));
    let mut program = Program::started(&mut command, &lines);
    let told = async || (lines.all().into_iter()).find(|line| line.contains(ADDRESS));
    let told = until("it says what to mend", told).await;
    assert!(told.trim_start().starts_with("ERROR"), "{told}");
    assert!(!lines.all().join("\n").contains("marker"));
    assert!(program.runs());
    assert!(program.terminated().await.success());
}

/// Why: what is sent beside the work must not stop the work, whatever is set for it. The
/// SDK would make room for as many steps as it is told, and die of it.
// @spec MANAGE-MEASURE-007
#[tokio::test(flavor = "multi_thread")]
async fn no_value_of_the_standards_keeps_the_program_from_starting() {
    let most = u64::MAX.to_string();
    let values = [most.as_str(), "9999999999999999", "0", "-1", "marker"];
    let each = |value| [&HEEDED[..], &OTHERS[..]].map(|variables| (value, variables));
    let started = values.into_iter().flat_map(each).map(|(value, variables)| {
        let mut command = elsewhere(&[
            (ADDRESS, "http://127.0.0.1:9"),
            ("OTEL_SERVICE_NAME", "order-of-the-shop"),
        ]);
        command.envs(variables.iter().map(|variable| (variable, value)));
        let lines = Lines::default();
        (value, Program::started(&mut command, &lines), lines)
    });
    // All of them at once: each tries its database for some seconds.
    for (value, mut program, lines) in started.collect::<Vec<_>>() {
        let waits = async || {
            let mut said = lines.all().into_iter();
            said.any(|line| line.contains("database")).then_some(())
        };
        until("it waits for its database", waits).await;
        assert!(program.runs(), "{value}");
        assert!(program.terminated().await.success(), "{value}");
        assert!(!lines.all().join("\n").contains("marker"));
    }
}

/// The variables of the standard that hold a number or a word: those that are heeded, a
/// wrong one of which has its signal not sent, and the others.
const HEEDED: [&str; 5] = [
    "OTEL_BSP_SCHEDULE_DELAY",
    "OTEL_METRIC_EXPORT_INTERVAL",
    "OTEL_EXPORTER_OTLP_TIMEOUT",
    "OTEL_EXPORTER_OTLP_COMPRESSION",
    "OTEL_TRACES_SAMPLER_ARG",
];
const OTHERS: [&str; 10] = [
    "OTEL_BSP_MAX_QUEUE_SIZE",
    "OTEL_BSP_MAX_EXPORT_BATCH_SIZE",
    "OTEL_BSP_EXPORT_TIMEOUT",
    "OTEL_BSP_MAX_CONCURRENT_EXPORTS",
    "OTEL_SPAN_ATTRIBUTE_COUNT_LIMIT",
    "OTEL_SPAN_EVENT_COUNT_LIMIT",
    "OTEL_SPAN_LINK_COUNT_LIMIT",
    "OTEL_METRIC_EXPORT_TIMEOUT",
    "OTEL_EXPORTER_OTLP_INSECURE",
    "OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE",
];

/// The shop with real servers around it.
#[cfg(feature = "server")]
mod shop {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use angzarr_component_serve_app::descriptors;
    use angzarr_component_serve_app::wire::shop::v1::OrderPlaced;
    use angzarr_embedded::angzarr_router::cpb::{self, CommandHandlerService};
    use angzarr_embedded::{
        BoxFuture, CodedError, Deadline, GeneratedDescriptors as _, Registry, pack,
    };
    use angzarr_proto::unreachable::{BROKEN_OFF, NOT_RUNNING};

    use super::*;
    use crate::hung::hangs;
    use crate::ports::free;
    use crate::program::health;
    use crate::received::{Got, Step};
    use crate::receiver::{Collector, Does};
    use crate::world::{Broker, World};

    /// `order`'s coordinator started anew in `world`, told `settings` besides, and `n`
    /// ordered of it: what it says.
    async fn ordered(world: &mut World, settings: Vec<(&'static str, String)>, n: u32) -> Lines {
        world.settings = settings;
        let lines = Lines::default();
        world.restart_coordinator("order", &lines).await;
        world.callers.orders(n, "lamp", 1).await;
        lines
    }

    /// Whether the collector was told how the connection to the broker, `system`, is.
    fn is_told_of(got: &[Got], system: &str) -> Vec<u64> {
        let points = got.iter().flat_map(Got::points);
        let told = points.filter(|point| {
            point.measure == "angzarr.bus.connected"
                && point.attributes["messaging.system.name"] == system
        });
        told.map(|point| point.value).collect()
    }

    /// Who sent the collector the step of a command, in which no line of the log is, nor a
    /// path of whoever built the coordinator.
    fn who_was_asked(got: &[Got]) -> Option<String> {
        let mut got = got.iter();
        let got = got.find(|got| {
            let steps = got.steps();
            let is_it = |step: &Step| {
                let is_of_order = step.attributes["angzarr.aggregate"] == "order";
                let has_a_path = step.attributes.contains_key("code.file.path");
                let is_bare = step.lines == 0 && !has_a_path && step.trace.len() == 16;
                step.name == "command" && is_bare && is_of_order
            };
            steps.iter().any(is_it)
        })?;
        Some(got.sender()["service.name"].clone())
    }

    /// What of a command was measured, and who says so.
    fn who_measured(got: &[Got]) -> Option<String> {
        let is_it = |got: &&Got| {
            let points = got.points();
            let of = |name: &str| points.iter().any(|point| point.measure == name);
            of("angzarr.message.duration")
        };
        Some(got.iter().find(is_it)?.sender()["service.name"].clone())
    }

    fn sent_to(collector: &Collector) -> Vec<(&'static str, String)> {
        let protocol = match collector.is_grpc {
            true => "grpc",
            false => "http/protobuf",
        };
        vec![
            ("OTEL_EXPORTER_OTLP_PROTOCOL", protocol.to_string()),
            (ADDRESS, format!("http://{}", collector.at)),
            ("OTEL_METRIC_EXPORT_INTERVAL", "100".to_string()),
            ("OTEL_BSP_SCHEDULE_DELAY", "100".to_string()),
        ]
    }

    /// The lines of angzarr's that call somebody, each its target. RabbitMQ's client writes
    /// its own of a lost connection.
    fn alerts(lines: &Lines) -> Vec<String> {
        let lines = lines.all().into_iter();
        let alerts = lines.filter_map(|line| {
            let line = line.trim_start().strip_prefix("ERROR ")?;
            let target = line.split_once(": ")?.0;
            target.starts_with("angzarr").then(|| target.to_string())
        });
        alerts.collect()
    }

    /// Why (C-2496, C-2497): an operator who names a collector finds there, under the
    /// component's name or the one that he gave, what became of a command. The customer
    /// waits no longer for that, whatever the collector does: it takes what it is sent, it
    /// never answers, it lets nobody in, or it is not there. And what it is sent to let the
    /// coordinator in is told to nobody else.
    // @spec MANAGE-MEASURE-007
    #[tokio::test(flavor = "multi_thread")]
    async fn a_command_is_told_to_the_collector_and_never_waits_for_it() {
        let mut world = World::open("telemetry", Broker::nats()).await;
        world.callers.receives("lamp", 10).await;
        let collector = Collector::grpc(|usual| usual).await;
        let said = ordered(&mut world, sent_to(&collector), 1).await;
        let name = collector.sees("the order's step", who_was_asked).await;
        assert_eq!(name, "agg-order");
        let name = collector.sees("the order's measures", who_measured).await;
        assert_eq!(name, "agg-order");
        let on = format!(
            "sent to http://{} (off: OTEL_SDK_DISABLED=true)",
            collector.at
        );
        let on = |line: &&String| line.contains(&on);
        assert_eq!(said.all().iter().filter(on).count(), 1);

        let collector = Collector::grpc(|usual| usual).await;
        let mut settings = sent_to(&collector);
        settings.push(("OTEL_SERVICE_NAME", "orders-of-the-shop".to_string()));
        ordered(&mut world, settings, 2).await;
        let name = collector.sees("the order's step", who_was_asked).await;
        assert_eq!(name, "orders-of-the-shop");

        let collector = Collector::http().await;
        collector.does(Does::Hang);
        ordered(&mut world, sent_to(&collector), 3).await;
        collector.sees("the order's step", who_was_asked).await;

        let collector = Collector::grpc(|usual| usual).await;
        collector.does(Does::Refuse);
        let mut settings = sent_to(&collector);
        let password = "authorization=Basic%20marker".to_string();
        settings.push(("OTEL_EXPORTER_OTLP_HEADERS", password));
        settings.push(("OTEL_EXPORTER_OTLP_COMPRESSION", "gzip".to_string()));
        let said = ordered(&mut world, settings, 4).await;
        collector.sees("the order's step", who_was_asked).await;
        is_warned_of(&world, &said).await;
        let got = collector.got();
        let shown = |got: &Got| got.authorization.as_deref() == Some("Basic marker");
        assert!(got.iter().all(shown));
        assert!(!got.iter().any(|got| got.holds("marker")));
        assert!(!said.all().join("\n").contains("marker"));

        let nobody = vec![
            (ADDRESS, format!("http://{}", free())),
            sent_to(&collector)[2].clone(),
        ];
        let said = ordered(&mut world, nobody, 5).await;
        is_warned_of(&world, &said).await;
        world.close().await;
    }

    /// `order`'s coordinator says once of the measures that nobody receives them; it calls
    /// nobody, and is ready.
    async fn is_warned_of(world: &World, said: &Lines) {
        let away = || {
            let lines = said.all().into_iter();
            let away = lines.filter(|line| line.contains("measures are not received"));
            away.collect::<Vec<_>>()
        };
        until("it says so", async || (!away().is_empty()).then_some(())).await;
        assert_eq!(away().len(), 1);
        assert!(
            away()[0].trim_start().starts_with("WARN"),
            "{away:?}",
            away = away()
        );
        assert_eq!(alerts(said), [""; 0]);
        let ready = health(world.management("order"), "angzarr-readiness").await;
        assert_eq!(ready, Some(true));
    }

    /// Why commands to an order failed, and how many for each, as measured so far.
    fn whys(got: &[Got]) -> BTreeMap<String, u64> {
        let points = got.iter().flat_map(Got::points);
        let of_order = points.filter(|point| {
            point.measure == "angzarr.message.duration" && point.attributes["aggregate"] == "order"
        });
        let whys = of_order.filter_map(|point| {
            let why = point.attributes.get("error.type")?.clone();
            Some((why, point.value))
        });
        whys.collect()
    }

    /// Why (C-2608, ruling 889): a program that crashes on a command calls somebody, and one
    /// that is not there, as in every release, does not. In a pod only the coordinator is
    /// left to tell the two apart: by a call that had begun, and one that could not.
    // @spec MANAGE-ALERT-001
    #[tokio::test(flavor = "multi_thread")]
    async fn a_program_that_ends_under_a_command_is_measured_as_a_crash_and_one_that_is_away_not() {
        let mut world = World::open("crashes", Broker::nats()).await;
        world.callers.receives("lamp", 10).await;
        let collector = Collector::grpc(|usual| usual).await;
        ordered(&mut world, sent_to(&collector), 1).await;
        // Held, so that it ends with the command in its hands.
        hangs(world.process("order"), true);
        let ends = async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            world.process("order").signalled(libc::SIGKILL);
        };
        let (added, ()) = tokio::join!(world.callers.adds(1, "lamp", 100), ends);
        added.expect_err("its program is gone");
        world.loses("order");
        let one_more = |count: u64| {
            move |got: &[Got]| {
                let whys = whys(got);
                (whys.values().sum::<u64>() == count).then_some(whys)
            }
        };
        let mut expected = BTreeMap::from([(BROKEN_OFF.to_string(), 1)]);
        let whys = collector.sees("the crash", one_more(1)).await;
        assert_eq!(whys, expected);

        let refused = world.callers.adds(1, "lamp", 101).await;
        refused.expect_err("its program is away");
        let whys = collector.sees("the next command's end", one_more(2)).await;
        expected.insert(NOT_RUNNING.to_string(), 1);
        assert_eq!(whys, expected);
        world.close().await;
    }

    /// An order's logic that panics once.
    #[derive(Clone, Default)]
    struct PanicsOnce(Arc<AtomicBool>);

    impl CommandHandlerService for PanicsOnce {
        fn handle<'a>(
            &'a self,
            _: &'a cpb::HandleCall,
            _: Deadline,
        ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
            let has = self.0.swap(true, Ordering::Relaxed);
            Box::pin(async move {
                assert!(has, "a bug of the order's");
                let placed = pack(&OrderPlaced::default());
                let accepted = cpb::Accepted {
                    events: vec![placed],
                    state: None,
                };
                Ok(cpb::HandleResponse {
                    answer: Some(cpb::handle_response::Answer::Accepted(accepted)),
                    program_version: "0.0.0".to_string(),
                    ..Default::default()
                })
            })
        }

        fn record<'a>(
            &'a self,
            _: &'a cpb::RecordCall,
            _: Deadline,
        ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
            unreachable!("it is sent commands alone")
        }
    }

    /// Why (C-2608, ruling 907): a crash that the library catches ends no program, so
    /// nobody but the coordinator can report it; and the customer, whose command gets
    /// through on the next try, says nothing. Whoever counts his command finds it once.
    // @spec MANAGE-ALERT-001
    #[tokio::test(flavor = "multi_thread")]
    async fn a_crash_that_was_caught_is_measured_though_the_next_try_gets_through() {
        let mut world = World::open("caught", Broker::nats()).await;
        let collector = Collector::grpc(|usual| usual).await;
        world.settings = sent_to(&collector);
        world.stand_in("order", |registry: &mut Registry| {
            let order = descriptors::DESCRIPTORS.descriptor("order")?;
            registry.command_handler("order", PanicsOnce::default(), order)?;
            Ok(())
        });
        // Ready once it has reached the stand-in: a command that came before would use up
        // its tries.
        let lines = Lines::default();
        world.restart_coordinator("order", &lines).await;
        world.callers.orders(1, "lamp", 1).await;
        let ends = |got: &[Got]| {
            let points = got.iter().flat_map(Got::points);
            let of_order = points.filter(|point| point.measure == "angzarr.message.duration");
            let ends = of_order.map(|point| {
                let why = point.attributes.get("error.type").cloned();
                ((point.attributes["outcome"].clone(), why), point.value)
            });
            let ends: BTreeMap<_, _> = ends.collect();
            (ends.len() == 2).then_some(ends)
        };
        let ends = collector.sees("the try and the end", ends).await;
        let panicked = Some("ANGZARR_REASON_HANDLER_PANICKED".to_string());
        let expected = [
            (("accepted".to_string(), None), 1),
            (("tried".to_string(), panicked), 1),
        ];
        assert_eq!(ends, BTreeMap::from(expected));
        world.close().await;
    }

    /// `name`'s shop over `broker`, which goes away and comes back while nothing waits for
    /// it: the last that the collector is told follows it, and the alerts are of `alerted`.
    async fn outage(name: &str, broker: Broker, (system, alerted): (&'static str, &str)) {
        let mut world = World::open(name, broker).await;
        let collector = Collector::grpc(|usual| usual).await;
        world.settings = sent_to(&collector);
        let lines = Lines::default();
        world.restart_coordinator("order", &lines).await;
        let is = |now: u64| {
            move |got: &[Got]| (is_told_of(got, system).last() == Some(&now)).then_some(())
        };
        collector.sees("it stands", is(1)).await;
        world.broker.kill();
        collector.sees("it is away", is(0)).await;
        let called = async || (!alerts(&lines).is_empty()).then_some(());
        until("somebody is called", called).await;
        world.broker.start();
        collector.sees("it stands again", is(1)).await;
        let who = alerts(&lines);
        assert!(who.iter().all(|target| target == alerted), "{who:?}");
        let lost = |got: &[Got]| {
            let points = got.iter().flat_map(Got::points);
            let mut lost = points.filter(|point| point.measure == "angzarr.bus.disconnects");
            lost.any(|point| point.value == 1).then_some(())
        };
        collector.sees("that it was lost once", lost).await;
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(alerts(&lines), who, "it stands");
        world.close().await;
    }

    /// Why (C-2493, C-2500): a broker that stays away is told before the first event has to
    /// wait for it, while there is time to mend it; and an operator sees since when.
    // @spec MANAGE-MEASURE-005
    // @spec BUS-AWAY-001
    #[tokio::test(flavor = "multi_thread")]
    async fn a_broker_that_is_away_is_an_alert_though_nothing_waits_over_nats() {
        let told = ("nats", "angzarr_bus_nats::connection");
        outage("away_nats", Broker::nats(), told).await;
    }

    // @spec MANAGE-MEASURE-005
    // @spec BUS-AWAY-001
    #[tokio::test(flavor = "multi_thread")]
    async fn a_broker_that_is_away_is_an_alert_though_nothing_waits_over_rabbitmq() {
        let told = ("rabbitmq", "angzarr_coordinator::connection");
        outage("away_rabbitmq", Broker::RabbitMq, told).await;
    }
}
