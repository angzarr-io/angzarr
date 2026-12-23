use super::*;

/// Why: a scenario reads back what a runtime measured (C-0988, C-0993,
/// C-1059), so the recorder keeps each measure, in order, and counts a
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
/// refusing (the owner's ruling, 2026-12-13): a test reads it back per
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

/// Why: a test reads a failed serve's count back per subscription and
/// reason, as an operator's dashboard does (decision 14.164), and
/// measuring nothing takes it without a count.
#[test]
fn a_recorder_counts_each_failed_serve_per_subscription_and_reason() {
    let recorder = Recorder::new();
    recorder.serve_failed("projector-order-summary", "x-broker-down");
    recorder.serve_failed("projector-order-summary", "x-broker-down");
    recorder.serve_failed("saga-order-fulfillment", "x-broker-down");
    assert_eq!(
        recorder.serve_failures("projector-order-summary", "x-broker-down"),
        2
    );
    assert_eq!(
        recorder.serve_failures("saga-order-fulfillment", "x-broker-down"),
        1
    );
    assert_eq!(
        recorder.serve_failures("projector-order-summary", "other"),
        0
    );
    Unmeasured.serve_failed("projector-order-summary", "x-broker-down");
}

/// Why: C-1195, decision 14.164 (`health.md` §7): a halted handler touches
/// no health status, so its gauge is all an alert rule has; a test reads
/// back the last value set per component, and measuring nothing takes it.
#[test]
fn a_recorder_keeps_each_components_last_halted_gauge() {
    let recorder = Recorder::new();
    assert_eq!(recorder.halted("projector-order-summary"), None);
    recorder.handler_halted("projector-order-summary", true);
    recorder.handler_halted("saga-order-fulfillment", true);
    recorder.handler_halted("saga-order-fulfillment", false);
    assert_eq!(recorder.halted("projector-order-summary"), Some(true));
    assert_eq!(recorder.halted("saga-order-fulfillment"), Some(false));
    Unmeasured.handler_halted("projector-order-summary", true);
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
            reason: "angzarr-embedded-host-not-serving".to_string(),
        }
    );
    Unmeasured.relaunch_failed("player", "angzarr-embedded-host-not-serving");
}

#[cfg(feature = "opentelemetry")]
mod opentelemetry_api {
    use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

    use opentelemetry::metrics::{
        Counter, Gauge, Histogram, HistogramBuilder, InstrumentBuilder, InstrumentProvider, Meter,
        MeterProvider, SyncInstrument,
    };
    use opentelemetry::{InstrumentationScope, KeyValue};

    use super::super::*;

    /// One measurement an instrument took: its instrument's name, the
    /// value and the attributes, as text.
    type Taken = (String, u64, Vec<(String, String)>);

    /// An instrument provider that keeps what its instruments take: the
    /// exporter side an application would install, here in memory.
    #[derive(Clone, Default)]
    struct Taking {
        taken: Arc<Mutex<Vec<Taken>>>,
        scopes: Arc<Mutex<Vec<String>>>,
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

    impl Taking {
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

        fn u64_gauge(&self, builder: InstrumentBuilder<'_, Gauge<u64>>) -> Gauge<u64> {
            Gauge::new(self.instrument(&builder.name))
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

    /// Why: decision 14.164: a bus serve that fails rejoins and never
    /// drains the runtime, so its count is what an operator alerts on,
    /// under the documented name and attributes; one failure of one
    /// subscription's serve is one count, through the global provider too.
    #[test]
    fn opentelemetry_counts_a_failed_serve_under_the_documented_name() {
        let taking = Taking::default();
        let metrics = OpenTelemetry::new(&Meter::new(Arc::new(taking.clone())));
        metrics.serve_failed("projector-order-summary", "x-broker-down");
        assert_eq!(
            taking.taken(),
            [(
                "angzarr.serve_failed".to_string(),
                1,
                vec![
                    pair("subscription", "projector-order-summary"),
                    pair("reason", "x-broker-down"),
                ]
            )]
        );
        let global = Taking::default();
        let _held = global_provider();
        opentelemetry::global::set_meter_provider(global.clone());
        GlobalOpenTelemetry.serve_failed("projector-order-summary", "x-broker-down");
        let names: Vec<(String, u64)> = (global.taken().into_iter())
            .map(|(name, value, _)| (name, value))
            .collect();
        assert_eq!(names, [("angzarr.serve_failed".to_string(), 1)]);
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
                vec![pair("component", "player"), pair("reason", "x-not-serving")]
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

    /// Why: C-1195, decision 14.164 (`health.md` §7): an alert rule fires
    /// on a halt that lasts by the documented gauge, 1 while the handler
    /// is halted and 0 once it is not, per component, through the global
    /// provider too.
    #[test]
    fn opentelemetry_gauges_a_halted_handler_under_the_documented_name() {
        let taking = Taking::default();
        let metrics = OpenTelemetry::new(&Meter::new(Arc::new(taking.clone())));
        metrics.handler_halted("projector-order-summary", true);
        metrics.handler_halted("projector-order-summary", false);
        let at = |value| {
            (
                "angzarr.handler_halted".to_string(),
                value,
                vec![pair("component", "projector-order-summary")],
            )
        };
        assert_eq!(taking.taken(), [at(1), at(0)]);
        let global = Taking::default();
        let _held = global_provider();
        opentelemetry::global::set_meter_provider(global.clone());
        GlobalOpenTelemetry.handler_halted("projector-order-summary", true);
        let names: Vec<(String, u64)> = (global.taken().into_iter())
            .map(|(name, value, _)| (name, value))
            .collect();
        assert_eq!(names, [("angzarr.handler_halted".to_string(), 1)]);
    }
}
