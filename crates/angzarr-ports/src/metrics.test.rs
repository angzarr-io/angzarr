use super::*;

/// Why: a scenario reads back what a runtime measured (C-0988,
/// C-0993), so the recorder keeps each measure, in order, and counts a
/// refusal per command and refusal type only.
#[test]
fn a_recorder_keeps_every_measure_and_counts_per_type_pair() {
    let recorder = Recorder::new();
    recorder.refused("orders.v1.CancelOrder", "orders.v1.OrderUnknown");
    recorder.causation_depth("inventory", 3);
    recorder.refused("orders.v1.CancelOrder", "orders.v1.OrderUnknown");
    recorder.refused("orders.v1.CancelOrder", "orders.v1.OrderLocked");
    recorder.causation_depth("inventory", 0);
    recorder.causation_depth("order", 9);
    assert_eq!(
        recorder.refusals("orders.v1.CancelOrder", "orders.v1.OrderUnknown"),
        2
    );
    assert_eq!(
        recorder.refusals("orders.v1.CancelOrder", "orders.v1.OrderLocked"),
        1
    );
    assert_eq!(
        recorder.refusals("orders.v1.OrderLocked", "orders.v1.CancelOrder"),
        0
    );
    assert_eq!(recorder.depths("inventory"), [3, 0]);
    assert_eq!(recorder.depths("order"), [9]);
    assert_eq!(recorder.depths("payment"), Vec::<u32>::new());
    assert_eq!(recorder.measures().len(), 6);
    assert_eq!(
        recorder.measures()[1],
        Measure::CausationDepth {
            aggregate: "inventory".to_string(),
            depth: 3
        }
    );
}

/// Why: a publish given up is never dead-lettered, and what it carried
/// reaches a subscriber late, so its count is what shows a broker
/// refusing (the owner's ruling): a test reads it back per
/// aggregate and reason, and another pair's count is not it.
#[test]
fn a_recorder_counts_each_publish_given_up_per_aggregate_and_reason() {
    let recorder = Recorder::new();
    recorder.publish_failed("order", "angzarr-bus-nats-publish");
    recorder.publish_failed("order", "angzarr-bus-nats-publish");
    recorder.publish_failed("payment", "angzarr-bus-nats-publish");
    assert_eq!(
        recorder.publish_failures("order", "angzarr-bus-nats-publish"),
        2
    );
    assert_eq!(
        recorder.publish_failures("payment", "angzarr-bus-nats-publish"),
        1
    );
    assert_eq!(recorder.publish_failures("order", "other-reason"), 0);
    assert_eq!(
        recorder.measures()[2],
        Measure::PublishFailed {
            aggregate: "payment".to_string(),
            reason: "angzarr-bus-nats-publish".to_string(),
        }
    );
}

/// Why: a child launched again that fails to come up is stopped and
/// launched again after the backoff, with no status to show it
/// (`health.md` §8), so its count is what an operator alerts on: a test
/// reads it back per component and reason, and measuring nothing takes it.
#[test]
fn a_recorder_counts_each_failed_relaunch_per_component_and_reason() {
    let recorder = Recorder::new();
    recorder.relaunch_failed("player", "angzarr-embedded-host-not-serving");
    recorder.relaunch_failed("player", "angzarr-embedded-host-not-serving");
    recorder.relaunch_failed("table", "angzarr-embedded-host-not-serving");
    assert_eq!(
        recorder.relaunch_failures("player", "angzarr-embedded-host-not-serving"),
        2
    );
    assert_eq!(
        recorder.relaunch_failures("table", "angzarr-embedded-host-not-serving"),
        1
    );
    assert_eq!(recorder.relaunch_failures("player", "other"), 0);
    assert_eq!(
        recorder.measures()[2],
        Measure::RelaunchFailed {
            component: "table".to_string(),
            why: "angzarr-embedded-host-not-serving".to_string(),
        }
    );
    Unmeasured.relaunch_failed("player", "angzarr-embedded-host-not-serving");
}

/// Why (MANAGE-MEASURE-001 and -002): a test reads back what a runtime measured of how
/// long things took, and of who is suspended.
#[test]
fn a_recorder_keeps_durations_and_suspensions() {
    let recorder = Recorder::new();
    let took = Duration::from_millis(3);
    recorder.message_took("order", "orders.v1.CancelOrder", ("accepted", None), took);
    recorder.event_took("stock-levels", ("failed", Some("x-down")), took);
    recorder.suspended("stock-levels", true);
    let (handler, outcome) = ("stock-levels".to_string(), "failed".to_string());
    let expected = [
        Measure::MessageTook {
            aggregate: "order".to_string(),
            message_type: "orders.v1.CancelOrder".to_string(),
            outcome: "accepted".to_string(),
            why: None,
            took,
        },
        Measure::EventTook {
            handler: handler.clone(),
            outcome,
            why: Some("x-down".to_string()),
            took,
        },
        Measure::Suspended {
            handler,
            suspended: true,
        },
    ];
    assert_eq!(recorder.measures(), expected);
}

/// Why (MANAGE-MEASURE-004): a test tells what cost nothing from work thrown away.
#[test]
fn a_recorder_adds_up_the_events_that_came_twice_by_what_became_of_them() {
    let recorder = Recorder::new();
    recorder.duplicates("a", SKIPPED, 2);
    recorder.duplicates("a", DISCARDED, 1);
    recorder.duplicates("b", SKIPPED, 4);
    recorder.duplicates("a", SKIPPED, 1);
    assert_eq!(recorder.came_twice("a", "skipped"), 3);
    assert_eq!(recorder.came_twice("a", "discarded"), 1);
    assert_eq!(recorder.came_twice("b", "discarded"), 0);
}

/// Why (MANAGE-MEASURE-005 and -006): a test reads back how late a handler was, and how a
/// component's business logic was lost.
#[test]
fn a_recorder_keeps_how_late_a_handler_was_and_what_was_lost() {
    let recorder = Recorder::new();
    let lag = Duration::from_secs(7200);
    recorder.event_lag("a", lag);
    recorder.event_lag("b", Duration::ZERO);
    recorder.component_lost("order", UNHEALTHY);
    recorder.component_lost("stock", EXITED);
    recorder.component_lost("order", GIVEN_UP);
    assert_eq!(recorder.lags("a"), [lag]);
    assert_eq!(recorder.losses("order"), ["unhealthy", "given_up"]);
    recorder.store_took(LOAD, Some("x-down"), lag);
    recorder.bus_connected("nats", true);
    recorder.bus_disconnected("nats", "x-down");
    let (system, why) = ("nats".to_string(), "x-down".to_string());
    let expected = [
        Measure::StoreTook {
            operation: "load".to_string(),
            why: Some(why.clone()),
            took: lag,
        },
        Measure::BusConnected {
            system: system.clone(),
            connected: true,
        },
        Measure::BusDisconnected { system, why },
    ];
    assert_eq!(recorder.measures()[5..], expected);
}

/// Every condition, none held, but for `held`.
fn conditions(held: &[&str]) -> Vec<(String, bool)> {
    let all = [
        "starting",
        "stopping",
        "unwritable",
        "store_unreadable",
        "store_damaged",
        "store_locked",
        "store_lost",
        "writer_wedged",
        "unregistered",
        "upcaster_unavailable",
    ];
    let named = all.map(|name| (name.to_string(), held.contains(&name)));
    named.to_vec()
}

/// Why (MANAGE-MEASURE-005, C-2493): a series that is there only while a store is in trouble
/// cannot be told from one that nobody reports, so each is there at once, with 0. Of two
/// stores with one trouble the first to recover must not hide the other's.
#[test]
fn a_condition_is_told_from_the_start_and_while_it_holds_for_any_store() {
    use angzarr_proto::v1::RuntimeCondition::{Starting, Unwritable};
    let recorder = Recorder::new();
    assert_eq!(recorder.conditions_now(), [], "of nobody");
    let one = RuntimeConditions::starting();
    recorder.conditions(&one);
    assert_eq!(recorder.conditions_now(), conditions(&["starting"]));
    one.clear(Starting, "");
    assert_eq!(recorder.conditions_now(), conditions(&[]));
    one.set(Unwritable, "north", None);
    one.set(Unwritable, "south", None);
    one.clear(Unwritable, "north");
    assert_eq!(recorder.conditions_now(), conditions(&["unwritable"]));
    let two = RuntimeConditions::new();
    recorder.conditions(&two);
    assert_eq!(recorder.conditions_now(), conditions(&["unwritable"]));
    one.clear(Unwritable, "south");
    assert_eq!(recorder.conditions_now(), conditions(&[]));
    two.set(Unwritable, "", None);
    drop(two);
    assert_eq!(recorder.conditions_now(), conditions(&[]), "it is gone");
    drop(one);
    assert_eq!(recorder.conditions_now(), []);
}

/// A runtime's handlers, saying what a test has them say; counts how often it is asked.
#[derive(Default)]
struct Says {
    waits: Mutex<Vec<OutboxWait>>,
    asked: std::sync::atomic::AtomicU32,
}

impl Says {
    fn of(waits: Vec<OutboxWait>) -> Arc<Says> {
        Arc::new(Says {
            waits: Mutex::new(waits),
            ..Says::default()
        })
    }

    /// How often it was asked since this was last read.
    fn asked(&self) -> u32 {
        self.asked.swap(0, std::sync::atomic::Ordering::Relaxed)
    }
}

impl OutboxWaits for Says {
    fn now(&self) -> Vec<OutboxWait> {
        (self.asked).fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.waits.lock().unwrap().clone()
    }
}

/// `entries` that wait for `handler`, `minutes` old, and `dead` dead letters, an hour older.
fn owes(handler: &str, (entries, minutes): (u64, u64), dead: u64) -> OutboxWait {
    OutboxWait {
        handler: handler.to_string(),
        entries,
        oldest_age: Duration::from_secs(minutes * 60),
        dead_letters: dead,
        oldest_dead_letter_age: Duration::from_secs((minutes + 60) * 60),
    }
}

/// Why (MANAGE-MEASURE-003, C-2486): a test collects as a platform does, by asking; and a
/// runtime that is gone is asked no more, for the measures hold on to none.
#[test]
fn a_recorder_collects_what_waits_of_every_runtime_that_is_there() {
    let recorder = Recorder::new();
    let one = Says::of(vec![owes("a", (3, 2), 0)]);
    let two = Says::of(vec![owes("b", (0, 0), 1)]);
    for says in [&one, &two] {
        let says: Arc<dyn OutboxWaits> = says.clone();
        recorder.outbox(&says);
        Unmeasured.outbox(&says);
    }
    assert_eq!((one.asked(), two.asked()), (0, 0), "not by itself");
    let both = [owes("a", (3, 2), 0), owes("b", (0, 0), 1)];
    assert_eq!(recorder.waits(), both);
    drop(one);
    assert_eq!(recorder.waits(), both[1..]);
}

#[cfg(feature = "opentelemetry")]
mod opentelemetry_api {
    use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

    use opentelemetry::metrics::{
        AsyncInstrument, AsyncInstrumentBuilder, Callback, Counter, Gauge, Histogram,
        HistogramBuilder, InstrumentBuilder, InstrumentProvider, Meter, MeterProvider,
        ObservableGauge, SyncInstrument,
    };
    use opentelemetry::{InstrumentationScope, KeyValue};

    use super::super::*;
    use super::{conditions, owes, Says};

    /// One measurement an instrument took: its instrument's name, the
    /// value and the attributes, as text.
    type Taken = (String, u64, Vec<(String, String)>);

    /// An instrument provider that keeps what its instruments take: the
    /// exporter side an application would install, here in memory.
    #[derive(Clone, Default)]
    struct Taking {
        taken: Arc<Mutex<Vec<Taken>>>,
        scopes: Arc<Mutex<Vec<String>>>,
        /// What a collection calls: each gauge's name and unit, and its callbacks.
        counts: Arc<Mutex<Vec<Observed<u64>>>>,
        ages: Arc<Mutex<Vec<Observed<f64>>>>,
    }

    /// An observable gauge: its name, its unit and what it calls.
    type Observed<T> = (String, String, Vec<Callback<T>>);

    /// `builder`'s gauge, as a collection calls it.
    fn observed<I, T>(builder: AsyncInstrumentBuilder<'_, I, T>) -> Observed<T> {
        let unit = builder.unit.unwrap_or_default().into_owned();
        (builder.name.into_owned(), unit, builder.callbacks)
    }

    struct Instrument {
        name: String,
        taken: Arc<Mutex<Vec<Taken>>>,
    }

    impl SyncInstrument<u64> for Instrument {
        fn measure(&self, measurement: u64, attributes: &[KeyValue]) {
            let attributes = (attributes.iter())
                .map(|kv| (kv.key.as_str().to_string(), kv.value.as_str().into_owned()))
                .collect();
            let taken = (self.name.clone(), measurement, attributes);
            self.taken.lock().unwrap().push(taken);
        }
    }

    /// A duration's, kept in milliseconds.
    impl SyncInstrument<f64> for Instrument {
        fn measure(&self, seconds: f64, attributes: &[KeyValue]) {
            let millis = (seconds * 1000.0).round() as u64;
            SyncInstrument::<u64>::measure(self, millis, attributes);
        }
    }

    /// What a gauge says as it is called back, kept as what is measured is.
    impl AsyncInstrument<u64> for Instrument {
        fn observe(&self, measurement: u64, attributes: &[KeyValue]) {
            SyncInstrument::<u64>::measure(self, measurement, attributes);
        }
    }

    impl AsyncInstrument<f64> for Instrument {
        fn observe(&self, seconds: f64, attributes: &[KeyValue]) {
            SyncInstrument::<f64>::measure(self, seconds, attributes);
        }
    }

    impl Taking {
        /// One collection, as an SDK makes it: each gauge's callbacks, one after the
        /// other; what they said, and nothing of what came before.
        fn collected(&self) -> Vec<Taken> {
            self.taken.lock().unwrap().clear();
            self.collect(|name| name != RUNTIME_CONDITION);
            for (name, _, callbacks) in &*self.ages.lock().unwrap() {
                let instrument = self.instrument(name);
                callbacks.iter().for_each(|call| call(&*instrument));
            }
            self.taken()
        }

        /// The callbacks of the counting gauges that are `wanted`.
        fn collect(&self, wanted: impl Fn(&str) -> bool) {
            let counts = self.counts.lock().unwrap();
            for (name, _, callbacks) in counts.iter().filter(|(name, ..)| wanted(name)) {
                let instrument = self.instrument(name);
                callbacks.iter().for_each(|call| call(&*instrument));
            }
        }

        /// What a collection says of the runtimes' conditions.
        fn conditions(&self) -> Vec<(String, bool)> {
            self.taken.lock().unwrap().clear();
            self.collect(|name| name == RUNTIME_CONDITION);
            let taken = self.taken().into_iter();
            let one = |(_, value, with): Taken| match &with[..] {
                [(key, condition)] if key == "condition" => (condition.clone(), value == 1),
                _ => panic!("one attribute: {with:?}"),
            };
            taken.map(one).collect()
        }

        fn instrument(&self, name: &str) -> Arc<Instrument> {
            Arc::new(Instrument {
                name: name.to_string(),
                taken: Arc::clone(&self.taken),
            })
        }

        fn taken(&self) -> Vec<Taken> {
            self.taken.lock().unwrap().clone()
        }
    }

    impl InstrumentProvider for Taking {
        fn u64_counter(&self, builder: InstrumentBuilder<'_, Counter<u64>>) -> Counter<u64> {
            Counter::new(self.instrument(&builder.name))
        }

        fn u64_histogram(&self, builder: HistogramBuilder<'_, Histogram<u64>>) -> Histogram<u64> {
            Histogram::new(self.instrument(&builder.name))
        }

        fn f64_histogram(&self, builder: HistogramBuilder<'_, Histogram<f64>>) -> Histogram<f64> {
            assert_eq!(builder.unit.as_deref(), Some("s"));
            let least = builder.boundaries.as_ref().and_then(|all| all.first());
            assert!(least.is_some_and(|least| *least <= 0.01), "for seconds");
            Histogram::new(self.instrument(&builder.name))
        }

        fn u64_gauge(&self, builder: InstrumentBuilder<'_, Gauge<u64>>) -> Gauge<u64> {
            Gauge::new(self.instrument(&builder.name))
        }

        fn u64_observable_gauge(
            &self,
            builder: AsyncInstrumentBuilder<'_, ObservableGauge<u64>, u64>,
        ) -> ObservableGauge<u64> {
            self.counts.lock().unwrap().push(observed(builder));
            ObservableGauge::new()
        }

        fn f64_observable_gauge(
            &self,
            builder: AsyncInstrumentBuilder<'_, ObservableGauge<f64>, f64>,
        ) -> ObservableGauge<f64> {
            self.ages.lock().unwrap().push(observed(builder));
            ObservableGauge::new()
        }
    }

    impl MeterProvider for Taking {
        fn meter_with_scope(&self, scope: InstrumentationScope) -> Meter {
            self.scopes.lock().unwrap().push(scope.name().to_string());
            Meter::new(Arc::new(self.clone()))
        }
    }

    /// The global meter provider is the process's, and `cargo test` runs a
    /// binary's tests at once: a test that installs one holds this until it
    /// has read what was measured.
    fn global_provider() -> MutexGuard<'static, ()> {
        static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());
        ONE_AT_A_TIME.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn pair(key: &str, value: &str) -> (String, String) {
        (key.to_string(), value.to_string())
    }

    /// Why: the default implementation is the opentelemetry metrics API,
    /// under the names and attributes the module documents, so an
    /// operator's dashboards and alerts find them whatever exporter the
    /// application installs.
    #[test]
    fn opentelemetry_counts_refusals_and_records_depths_under_the_documented_names() {
        let taking = Taking::default();
        let metrics = OpenTelemetry::new(&Meter::new(Arc::new(taking.clone())));
        metrics.refused("orders.v1.CancelOrder", "orders.v1.OrderUnknown");
        metrics.causation_depth("inventory", 3);
        assert_eq!(
            taking.taken(),
            [
                (
                    "angzarr.refusals".to_string(),
                    1,
                    vec![
                        pair("command_type", "orders.v1.CancelOrder"),
                        pair("refusal_type", "orders.v1.OrderUnknown"),
                    ]
                ),
                (
                    "angzarr.causation_depth".to_string(),
                    3,
                    vec![pair("aggregate", "inventory")]
                ),
            ]
        );
    }

    /// Why: an application chooses its exporter by installing its meter
    /// provider; the global default measures through it, on the meter
    /// named `angzarr`.
    #[test]
    fn the_global_default_measures_through_the_installed_provider() {
        let taking = Taking::default();
        let _held = global_provider();
        opentelemetry::global::set_meter_provider(taking.clone());
        GlobalOpenTelemetry.refused("a.v1.C", "a.v1.R");
        GlobalOpenTelemetry.causation_depth("a", 2);
        assert_eq!(*taking.scopes.lock().unwrap(), ["angzarr"]);
        let names: Vec<(String, u64)> = (taking.taken().into_iter())
            .map(|(name, value, _)| (name, value))
            .collect();
        assert_eq!(
            names,
            [
                ("angzarr.refusals".to_string(), 1),
                ("angzarr.causation_depth".to_string(), 2)
            ]
        );
    }

    /// Why: an application may install its provider after angzarr's first
    /// measure (a command handled before telemetry is set up), or replace
    /// it; opentelemetry's global meter does not follow a later provider
    /// (`global::meter`'s own docs), so instruments made once would keep
    /// measuring into the provider of the first measure for the process's
    /// life. The global default measures through the provider installed
    /// when it measures.
    #[test]
    fn the_global_default_follows_a_provider_installed_after_its_first_measure() {
        let first = Taking::default();
        let _held = global_provider();
        opentelemetry::global::set_meter_provider(first.clone());
        GlobalOpenTelemetry.refused("a.v1.C", "a.v1.R");
        let later = Taking::default();
        opentelemetry::global::set_meter_provider(later.clone());
        GlobalOpenTelemetry.causation_depth("a", 7);
        GlobalOpenTelemetry.causation_depth("a", 8);
        let values = |taking: &Taking| -> Vec<u64> {
            (taking.taken().into_iter())
                .map(|(_, value, _)| value)
                .collect()
        };
        assert_eq!(values(&first), [1], "the first provider keeps its own");
        assert_eq!(values(&later), [7, 8], "the later one takes what follows");
        assert_eq!(
            *later.scopes.lock().unwrap(),
            ["angzarr"],
            "its instruments are made once, on its meter `angzarr`"
        );
    }

    /// Why: an operator alerts on publishes given up by the documented
    /// counter and its attributes (the aggregate, the broker's code),
    /// whatever exporter the application installs; one publish given up is
    /// one count.
    #[test]
    fn opentelemetry_counts_a_publish_given_up_under_the_documented_name() {
        let taking = Taking::default();
        let metrics = OpenTelemetry::new(&Meter::new(Arc::new(taking.clone())));
        metrics.publish_failed("order", "angzarr-bus-nats-publish");
        assert_eq!(
            taking.taken(),
            [(
                "angzarr.publish_failed".to_string(),
                1,
                vec![
                    pair("aggregate", "order"),
                    pair("reason", "angzarr-bus-nats-publish"),
                ]
            )]
        );
    }

    /// Why: `health.md` §8: a child that fails to come up again shows in
    /// no status, so its count is what an operator alerts on, under the
    /// documented name and attributes; one failure is one count, through
    /// the global provider too.
    #[test]
    fn opentelemetry_counts_a_failed_relaunch_under_the_documented_name() {
        let taking = Taking::default();
        let metrics = OpenTelemetry::new(&Meter::new(Arc::new(taking.clone())));
        metrics.relaunch_failed("player", "x-not-serving");
        assert_eq!(
            taking.taken(),
            [(
                "angzarr.relaunch_failed".to_string(),
                1,
                vec![
                    pair("component", "player"),
                    pair("error.type", "x-not-serving")
                ]
            )]
        );
        let global = Taking::default();
        let _held = global_provider();
        opentelemetry::global::set_meter_provider(global.clone());
        GlobalOpenTelemetry.relaunch_failed("player", "x-not-serving");
        let names: Vec<(String, u64)> = (global.taken().into_iter())
            .map(|(name, value, _)| (name, value))
            .collect();
        assert_eq!(names, [("angzarr.relaunch_failed".to_string(), 1)]);
    }

    /// Why: the kernel's default measures through the global provider, so
    /// a publish given up must reach the provider the application
    /// installed, under the same name.
    #[test]
    fn the_global_default_counts_a_publish_given_up_through_the_installed_provider() {
        let taking = Taking::default();
        let _held = global_provider();
        opentelemetry::global::set_meter_provider(taking.clone());
        GlobalOpenTelemetry.publish_failed("order", "angzarr-bus-nats-publish");
        let names: Vec<(String, u64)> = (taking.taken().into_iter())
            .map(|(name, value, _)| (name, value))
            .collect();
        assert_eq!(names, [("angzarr.publish_failed".to_string(), 1)]);
    }

    /// Why: a host that holds its own meter provider (not the global one)
    /// hands it to angzarr; the instruments are made on that provider's
    /// meter [`METER`], under the documented names.
    #[test]
    fn a_hosts_provider_measures_on_its_meter_named_angzarr() {
        let taking = Taking::default();
        let metrics = OpenTelemetry::of(&taking);
        metrics.refused("a.v1.C", "a.v1.R");
        assert_eq!(*taking.scopes.lock().unwrap(), ["angzarr"]);
        let names: Vec<String> = (taking.taken().into_iter())
            .map(|(name, _, _)| name)
            .collect();
        assert_eq!(names, ["angzarr.refusals"]);
    }

    /// Why (MANAGE-MEASURE-001, -002 and -004, ruling 625): an operator's alert on what grew
    /// slow, or on a handler that nobody has resumed, names the measure and its
    /// attributes. No root or id is among them: each would be a series of its own.
    #[test]
    fn opentelemetry_records_durations_and_suspensions_under_the_documented_names() {
        let took = Duration::from_millis(1500);
        let measured = |metrics: &dyn Metrics| {
            metrics.message_took("order", "orders.v1.CancelOrder", ("refused", None), took);
            metrics.message_took("order", "a.v1.B", ("failed", Some("x-down")), took);
            metrics.event_took("stock-levels", ("handled", None), took);
            metrics.event_took("stock-levels", (AWAY, Some("not-running")), took);
            metrics.suspended("stock-levels", true);
            metrics.suspended("stock-levels", false);
            metrics.duplicates("stock-levels", SKIPPED, 2);
        };
        let named = |name: &str, value, with: &[(&str, &str)]| {
            let with = with.iter().map(|(key, value)| pair(key, value));
            (name.to_string(), value, with.collect::<Vec<_>>())
        };
        let handler = ("handler", "stock-levels");
        let expected = [
            named(
                "angzarr.message.duration",
                1500,
                &[
                    ("aggregate", "order"),
                    ("message_type", "orders.v1.CancelOrder"),
                    ("outcome", "refused"),
                ],
            ),
            named(
                "angzarr.message.duration",
                1500,
                &[
                    ("aggregate", "order"),
                    ("message_type", "a.v1.B"),
                    ("outcome", "failed"),
                    ("error.type", "x-down"),
                ],
            ),
            named(
                "angzarr.event.duration",
                1500,
                &[handler, ("outcome", "handled")],
            ),
            named(
                "angzarr.event.duration",
                1500,
                &[handler, ("outcome", "away"), ("error.type", "not-running")],
            ),
            named("angzarr.handler.suspended", 1, &[handler]),
            named("angzarr.handler.suspended", 0, &[handler]),
            named(
                "angzarr.event.duplicates",
                2,
                &[handler, ("outcome", "skipped")],
            ),
        ];
        let taking = Taking::default();
        measured(&OpenTelemetry::of(&taking));
        assert_eq!(taking.taken(), expected);

        let global = Taking::default();
        let _held = global_provider();
        opentelemetry::global::set_meter_provider(global.clone());
        measured(&GlobalOpenTelemetry);
        assert_eq!(global.taken(), expected);
        measured(&Unmeasured);
    }

    /// Why (MANAGE-MEASURE-005 and -006): an operator's alarm on what is late, away or lost
    /// names the measure and its attributes, whichever provider the application installs.
    #[test]
    fn opentelemetry_records_what_is_late_away_or_lost_under_the_documented_names() {
        let took = Duration::from_millis(1500);
        let measured = |metrics: &dyn Metrics| {
            metrics.event_lag("stock-levels", took);
            metrics.store_took(WRITE, None, took);
            metrics.store_took(OTHER, Some("x-full"), took);
            metrics.component_lost("order", REFUSED);
            metrics.bus_connected("nats", false);
            metrics.bus_connected("nats", true);
            metrics.bus_disconnected("nats", "x-gone");
        };
        let named = |name: &str, value, with: &[(&str, &str)]| {
            let with = with.iter().map(|(key, value)| pair(key, value));
            (name.to_string(), value, with.collect::<Vec<_>>())
        };
        let nats = ("messaging.system.name", "nats");
        let full = [("operation", "other"), ("error.type", "x-full")];
        let refused = [("component", "order"), ("reason", "refused")];
        let expected = [
            named("angzarr.event.lag", 1500, &[("handler", "stock-levels")]),
            named("angzarr.store.duration", 1500, &[("operation", "write")]),
            named("angzarr.store.duration", 1500, &full),
            named("angzarr.component.lost", 1, &refused),
            named("angzarr.bus.connected", 0, &[nats]),
            named("angzarr.bus.connected", 1, &[nats]),
            named(
                "angzarr.bus.disconnects",
                1,
                &[nats, ("error.type", "x-gone")],
            ),
        ];
        let taking = Taking::default();
        measured(&OpenTelemetry::of(&taking));
        assert_eq!(taking.taken(), expected);

        let global = Taking::default();
        let _held = global_provider();
        opentelemetry::global::set_meter_provider(global.clone());
        measured(&GlobalOpenTelemetry);
        assert_eq!(global.taken(), expected);
        measured(&Unmeasured);
    }

    /// Why (MANAGE-MEASURE-005): one series for each condition, so two runtimes that both
    /// report must not hide each other; a provider that comes later is told as well, though
    /// a runtime hands its conditions over once.
    #[test]
    fn a_collection_reads_the_conditions_of_every_runtime() {
        use angzarr_proto::v1::RuntimeCondition::StoreLost;
        let taking = Taking::default();
        let metrics = OpenTelemetry::of(&taking);
        assert_eq!(taking.conditions(), [], "of nobody");
        let (one, two) = (RuntimeConditions::new(), RuntimeConditions::new());
        metrics.conditions(&one);
        assert_eq!(taking.conditions(), conditions(&[]));
        metrics.conditions(&two);
        one.set(StoreLost, "", None);
        assert_eq!(taking.conditions(), conditions(&["store_lost"]));
        drop(one);
        assert_eq!(taking.conditions(), conditions(&[]));

        let _held = global_provider();
        opentelemetry::global::set_meter_provider(Taking::default());
        two.set(StoreLost, "", None);
        GlobalOpenTelemetry.conditions(&two);
        Unmeasured.conditions(&two);
        let later = Taking::default();
        opentelemetry::global::set_meter_provider(later.clone());
        GlobalOpenTelemetry.causation_depth("a", 1);
        assert_eq!(later.conditions(), conditions(&["store_lost"]));
    }

    /// What a collection says of `waits`.
    fn reported(waits: &[OutboxWait]) -> Vec<Taken> {
        type Value = fn(&OutboxWait) -> u64;
        let gauges: [(&str, Value); 4] = [
            ("angzarr.outbox.entries", |one| one.entries),
            ("angzarr.dead_letters.entries", |one| one.dead_letters),
            ("angzarr.outbox.oldest_age", |one| {
                one.oldest_age.as_millis() as u64
            }),
            ("angzarr.dead_letters.oldest_age", |one| {
                one.oldest_dead_letter_age.as_millis() as u64
            }),
        ];
        let named = |(name, of): (&str, Value)| {
            let named = |one| {
                (
                    name.to_string(),
                    of(one),
                    vec![pair("handler", &one.handler)],
                )
            };
            waits.iter().map(named).collect::<Vec<_>>()
        };
        gauges.into_iter().flat_map(named).collect()
    }

    /// Why (MANAGE-MEASURE-003, C-2483): an operator's alarm names the measure, its unit
    /// and the handler. A count and an age of two reads would contradict each other, and
    /// four reads cost four; numbers kept from one collection to the next would stand still.
    #[test]
    fn a_collection_asks_once_and_reports_under_the_documented_names() {
        let taking = Taking::default();
        let metrics = OpenTelemetry::of(&taking);
        assert_eq!(taking.collected(), [], "of nobody");
        let says = Says::of(vec![owes("a", (3, 2), 1), owes("b", (0, 0), 0)]);
        let waits: Arc<dyn OutboxWaits> = says.clone();
        metrics.outbox(&waits);
        assert_eq!(says.asked(), 0, "nobody collects");
        let first = [owes("a", (3, 2), 1), owes("b", (0, 0), 0)];
        assert_eq!(taking.collected(), reported(&first));
        assert_eq!(says.asked(), 1, "once for the four of them");
        let next = vec![owes("a", (2, 1), 2)];
        *says.waits.lock().unwrap() = next.clone();
        assert_eq!(taking.collected(), reported(&next));
        assert_eq!(says.asked(), 1);
        let units = |(name, unit): (&String, &String)| (name.clone(), unit.clone());
        let counts = taking.counts.lock().unwrap();
        let ages = taking.ages.lock().unwrap();
        let counts = counts.iter().filter(|(name, ..)| name != RUNTIME_CONDITION);
        let counts = counts.map(|(name, unit, _)| units((name, unit)));
        let ages = ages.iter().map(|(name, unit, _)| units((name, unit)));
        let expected = [
            pair("angzarr.outbox.entries", "{entry}"),
            pair("angzarr.dead_letters.entries", "{entry}"),
            pair("angzarr.outbox.oldest_age", "s"),
            pair("angzarr.dead_letters.oldest_age", "s"),
        ];
        assert_eq!(counts.chain(ages).collect::<Vec<_>>(), expected);
    }

    /// Why (MANAGE-MEASURE-003): an application with a store for each project runs a
    /// handler over each. OpenTelemetry keeps one value for one handler, so without the
    /// sum the last store asked would hide the others; and one that is closed is not in it.
    #[test]
    fn a_handler_over_several_stores_is_added_up_and_is_as_late_as_its_latest() {
        let taking = Taking::default();
        let metrics = OpenTelemetry::of(&taking);
        let one = Says::of(vec![owes("a", (3, 2), 1), owes("b", (1, 1), 0)]);
        let two = Says::of(vec![owes("a", (4, 9), 2)]);
        for says in [&one, &two] {
            let says: Arc<dyn OutboxWaits> = says.clone();
            metrics.outbox(&says);
        }
        let both = [owes("a", (7, 9), 3), owes("b", (1, 1), 0)];
        assert_eq!(taking.collected(), reported(&both));
        drop(one);
        assert_eq!(taking.collected(), reported(&[owes("a", (4, 9), 2)]));
    }

    /// Why (MANAGE-MEASURE-003): an application may set its telemetry up after angzarr has
    /// started. The runtime hands itself over once, so what it handed over is kept for the
    /// provider that comes later, and is reported through it from its first measure on.
    #[test]
    fn what_waits_is_reported_through_a_provider_installed_after_the_start() {
        let first = Taking::default();
        let _held = global_provider();
        opentelemetry::global::set_meter_provider(first.clone());
        let says = Says::of(vec![owes("a", (3, 2), 1)]);
        let waits: Arc<dyn OutboxWaits> = says.clone();
        GlobalOpenTelemetry.outbox(&waits);
        assert_eq!(first.collected(), reported(&[owes("a", (3, 2), 1)]));
        let later = Taking::default();
        opentelemetry::global::set_meter_provider(later.clone());
        GlobalOpenTelemetry.causation_depth("a", 1);
        assert_eq!(later.collected(), reported(&[owes("a", (3, 2), 1)]));
    }
}
