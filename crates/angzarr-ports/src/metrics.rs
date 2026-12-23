//! The metrics port: what a runtime measures for its operators, named
//! once so the embedded kernel and the coordinators measure alike.
//!
//! | Measure | Instrument | Attributes | Why |
//! |---|---|---|---|
//! | [`Metrics::refused`] | counter [`REFUSALS`] | [`COMMAND_TYPE`], [`REFUSAL_TYPE`] | a refusal is an OK answer (rule A13, decision 14.124), so status metrics no longer show it |
//! | [`Metrics::causation_depth`] | histogram [`CAUSATION_DEPTH`] | [`AGGREGATE`] | no chain is capped (rule A21): a runaway shows in the depth of the inputs it sets off, alertable |
//! | [`Metrics::pm_skipped`] | counter [`PM_SKIPPED`] | [`PROCESS_MANAGER`], [`EVENT_TYPE`] | an event a process manager skips for want of an instance is never dead-lettered (the owner's ruling Q2, 2026-12-09), so only this count shows it |
//! | [`Metrics::publish_failed`] | counter [`PUBLISH_FAILED`] | [`AGGREGATE`], [`REASON`] | a publish of committed events given up is never dead-lettered and loses nothing from the store, but what it carried reaches a subscriber late (with its stream's next event), so only this count shows a broker refusing (the owner's ruling, 2026-12-13) |
//! | [`Metrics::serve_failed`] | counter [`SERVE_FAILED`] | [`SUBSCRIPTION`], [`REASON`] | a projector that keeps its own position answers an event handled and its position does not say so (decision 14.172): its stream is not held for it, so only this count, its log and the host's report show it |
//! | [`Metrics::relaunch_failed`] | counter [`RELAUNCH_FAILED`] | [`COMPONENT`], [`REASON`] | a child launched again that fails to come up is stopped and launched again after the restart backoff, and no status shows it (angzarr-project's `health.md` §8), so only this count and its log show a child that keeps failing to come back (the owner's ruling, 2026-12-16) |
//! | [`Metrics::handler_halted`] | gauge [`HANDLER_HALTED`] | [`COMPONENT`] | a halted handler is alerted once when it halts and touches no health status (decision 14.164), so only this gauge, 1 while it is halted and 0 otherwise, lets an alert rule fire on a halt that lasts |
//!
//! A type is named by its full protobuf name (`orders.v1.CancelOrder`).
//!
//! Implementations:
//!
//! - [`Recorder`]: every measure kept in memory, in order, for a test to
//!   read back.
//! - [`Unmeasured`]: nothing measured.
//! - With the `opentelemetry` feature, [`OpenTelemetry`] records through
//!   the `opentelemetry` crate's metrics API on a meter the application
//!   hands it ([`OpenTelemetry::new`]) or on the meter `angzarr` of a
//!   provider it hands ([`OpenTelemetry::of`]), and
//!   [`GlobalOpenTelemetry`] on the meter `angzarr` of the global meter
//!   provider installed when it measures. angzarr ships no exporter and no SDK: the
//!   application installs its meter provider (OTLP, Prometheus, ...), and
//!   with none installed every measure is a no-op.

use std::sync::{Mutex, PoisonError};

/// The counter of refusals: one per command refused.
pub const REFUSALS: &str = "angzarr.refusals";
/// The histogram of causation depths: one per input taken.
pub const CAUSATION_DEPTH: &str = "angzarr.causation_depth";
/// The refused command's type, a [`REFUSALS`] attribute.
pub const COMMAND_TYPE: &str = "command_type";
/// The refusal's type, a [`REFUSALS`] attribute.
pub const REFUSAL_TYPE: &str = "refusal_type";
/// The aggregate: that took the input, a [`CAUSATION_DEPTH`] attribute;
/// whose stream's events were not published, a [`PUBLISH_FAILED`]
/// attribute.
pub const AGGREGATE: &str = "aggregate";
/// The counter of events a process manager skipped: one per event of a
/// type that may not start an instance, for a correlation with none.
pub const PM_SKIPPED: &str = "angzarr.pm_skipped";
/// The process manager that skipped the event, a [`PM_SKIPPED`] attribute.
pub const PROCESS_MANAGER: &str = "process_manager";
/// The skipped event's type, a [`PM_SKIPPED`] attribute.
pub const EVENT_TYPE: &str = "event_type";
/// The counter of publishes given up: one per publish of a step's
/// committed events that still failed at its last attempt.
pub const PUBLISH_FAILED: &str = "angzarr.publish_failed";
/// The counter of sequencing anomalies: one each time an event handler's
/// position does not say what the handler answered.
pub const SERVE_FAILED: &str = "angzarr.serve_failed";
/// The event handler an anomaly is of, a [`SERVE_FAILED`] attribute.
pub const SUBSCRIPTION: &str = "subscription";
/// The gauge of halted event handlers: 1 while the handler is halted, 0
/// once it is not.
pub const HANDLER_HALTED: &str = "angzarr.handler_halted";
/// The counter of a host's child launches that failed: one per child
/// launched again (once its component's first came up) that did not come
/// up, or was refused, and was stopped.
pub const RELAUNCH_FAILED: &str = "angzarr.relaunch_failed";
/// The event handler halted, a [`HANDLER_HALTED`] attribute; the
/// component whose child failed to come up again, a [`RELAUNCH_FAILED`]
/// attribute.
pub const COMPONENT: &str = "component";
/// Why it failed: the failure's code (`coded_diagnostic`'s), a
/// [`PUBLISH_FAILED`], [`SERVE_FAILED`] and [`RELAUNCH_FAILED`] attribute.
pub const REASON: &str = "reason";

/// What a runtime measures. Each method records and returns: a measure is
/// never an error, and never holds up what it measures.
pub trait Metrics: Send + Sync {
    /// A command of `command_type` was refused with a refusal of
    /// `refusal_type`, by the business code of the aggregate that owns it.
    fn refused(&self, command_type: &str, refusal_type: &str);

    /// `aggregate` took an input (a command or a fact) whose provenance
    /// names causation depth `depth`: 0 for a client's or an external
    /// one, one more than its trigger's for a produced one.
    fn causation_depth(&self, aggregate: &str, depth: u32);

    /// `process_manager` skipped an event of `event_type`: its
    /// correlation has no instance, and the type may not start one
    /// (`ANGZARR_REASON_PM_NO_INSTANCE`).
    fn pm_skipped(&self, process_manager: &str, event_type: &str);

    /// A publish of committed events of a stream of `aggregate` was given
    /// up, failing with `reason` (the broker's code) at its last attempt.
    fn publish_failed(&self, aggregate: &str, reason: &str);

    /// The position of the event handler `subscription` does not say what the
    /// handler answered: an anomaly, with `reason` its code.
    fn serve_failed(&self, subscription: &str, reason: &str);

    /// Event handler `component` was halted (`true`) or its halt cleared
    /// (`false`): the gauge set to 1 or 0.
    fn handler_halted(&self, component: &str, halted: bool);

    /// A child of `component` launched again did not come up, failing
    /// with `reason` (its code), and was stopped; another is launched after
    /// the restart backoff.
    fn relaunch_failed(&self, component: &str, reason: &str);
}

/// One measure, as a [`Recorder`] keeps it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Measure {
    Refused {
        command_type: String,
        refusal_type: String,
    },
    CausationDepth {
        aggregate: String,
        depth: u32,
    },
    PmSkipped {
        process_manager: String,
        event_type: String,
    },
    PublishFailed {
        aggregate: String,
        reason: String,
    },
    ServeFailed {
        subscription: String,
        reason: String,
    },
    HandlerHalted {
        component: String,
        halted: bool,
    },
    RelaunchFailed {
        component: String,
        reason: String,
    },
}

/// Every measure, kept in memory in the order recorded: a test's
/// [`Metrics`].
#[derive(Debug, Default)]
pub struct Recorder {
    measures: Mutex<Vec<Measure>>,
}

impl Recorder {
    /// A recorder with nothing recorded.
    pub fn new() -> Recorder {
        Recorder::default()
    }

    /// Every measure so far, in order.
    pub fn measures(&self) -> Vec<Measure> {
        self.held().clone()
    }

    /// How many refusals of `command_type` with `refusal_type` were counted.
    pub fn refusals(&self, command_type: &str, refusal_type: &str) -> u64 {
        let held = self.held();
        let counted = held.iter().filter(|measure| {
            matches!(measure, Measure::Refused { command_type: c, refusal_type: r }
                if c == command_type && r == refusal_type)
        });
        counted.count() as u64
    }

    /// The causation depths recorded for `aggregate`, in order.
    pub fn depths(&self, aggregate: &str) -> Vec<u32> {
        let held = self.held();
        let depths = held.iter().filter_map(|measure| match measure {
            Measure::CausationDepth {
                aggregate: d,
                depth,
            } if d == aggregate => Some(*depth),
            _ => None,
        });
        depths.collect()
    }

    /// How many events of `event_type` `process_manager` skipped.
    pub fn skipped(&self, process_manager: &str, event_type: &str) -> u64 {
        let held = self.held();
        let counted = held.iter().filter(|measure| {
            matches!(measure, Measure::PmSkipped { process_manager: p, event_type: e }
                if p == process_manager && e == event_type)
        });
        counted.count() as u64
    }

    /// How many publishes of `aggregate`'s events were given up failing
    /// with `reason`.
    pub fn publish_failures(&self, aggregate: &str, reason: &str) -> u64 {
        let held = self.held();
        let counted = held.iter().filter(|measure| {
            matches!(measure, Measure::PublishFailed { aggregate: a, reason: r }
                if a == aggregate && r == reason)
        });
        counted.count() as u64
    }

    /// How many serves of `subscription` ended failing with `reason`.
    pub fn serve_failures(&self, subscription: &str, reason: &str) -> u64 {
        let held = self.held();
        let counted = held.iter().filter(|measure| {
            matches!(measure, Measure::ServeFailed { subscription: s, reason: r }
                if s == subscription && r == reason)
        });
        counted.count() as u64
    }

    /// How many children of `component` launched again failed with
    /// `reason`.
    pub fn relaunch_failures(&self, component: &str, reason: &str) -> u64 {
        let held = self.held();
        let counted = held.iter().filter(|measure| {
            matches!(measure, Measure::RelaunchFailed { component: c, reason: r }
                if c == component && r == reason)
        });
        counted.count() as u64
    }

    /// The halted gauge of `component` as last set: `None` before any.
    pub fn halted(&self, component: &str) -> Option<bool> {
        let held = self.held();
        let set = held.iter().rev().find_map(|measure| match measure {
            Measure::HandlerHalted {
                component: c,
                halted,
            } if c == component => Some(*halted),
            _ => None,
        });
        set
    }

    fn held(&self) -> std::sync::MutexGuard<'_, Vec<Measure>> {
        self.measures.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn keep(&self, measure: Measure) {
        self.held().push(measure);
    }
}

impl Metrics for Recorder {
    fn refused(&self, command_type: &str, refusal_type: &str) {
        self.keep(Measure::Refused {
            command_type: command_type.to_string(),
            refusal_type: refusal_type.to_string(),
        });
    }

    fn causation_depth(&self, aggregate: &str, depth: u32) {
        self.keep(Measure::CausationDepth {
            aggregate: aggregate.to_string(),
            depth,
        });
    }

    fn pm_skipped(&self, process_manager: &str, event_type: &str) {
        self.keep(Measure::PmSkipped {
            process_manager: process_manager.to_string(),
            event_type: event_type.to_string(),
        });
    }

    fn publish_failed(&self, aggregate: &str, reason: &str) {
        self.keep(Measure::PublishFailed {
            aggregate: aggregate.to_string(),
            reason: reason.to_string(),
        });
    }

    fn serve_failed(&self, subscription: &str, reason: &str) {
        self.keep(Measure::ServeFailed {
            subscription: subscription.to_string(),
            reason: reason.to_string(),
        });
    }

    fn handler_halted(&self, component: &str, halted: bool) {
        self.keep(Measure::HandlerHalted {
            component: component.to_string(),
            halted,
        });
    }

    fn relaunch_failed(&self, component: &str, reason: &str) {
        self.keep(Measure::RelaunchFailed {
            component: component.to_string(),
            reason: reason.to_string(),
        });
    }
}

/// Measures nothing: what a runtime measures through when the application
/// hands it no [`Metrics`] and has no metrics API linked.
#[derive(Clone, Copy, Debug, Default)]
pub struct Unmeasured;

impl Metrics for Unmeasured {
    fn refused(&self, _command_type: &str, _refusal_type: &str) {}

    fn causation_depth(&self, _aggregate: &str, _depth: u32) {}

    fn pm_skipped(&self, _process_manager: &str, _event_type: &str) {}

    fn publish_failed(&self, _aggregate: &str, _reason: &str) {}

    fn serve_failed(&self, _subscription: &str, _reason: &str) {}

    fn handler_halted(&self, _component: &str, _halted: bool) {}

    fn relaunch_failed(&self, _component: &str, _reason: &str) {}
}

#[cfg(feature = "opentelemetry")]
pub use otel::{GlobalOpenTelemetry, OpenTelemetry, METER};

#[cfg(feature = "opentelemetry")]
mod otel {
    use std::sync::{Arc, PoisonError, RwLock};

    use opentelemetry::metrics::{Counter, Gauge, Histogram, Meter, MeterProvider};
    use opentelemetry::KeyValue;

    use super::{
        Metrics, AGGREGATE, CAUSATION_DEPTH, COMMAND_TYPE, COMPONENT, EVENT_TYPE, HANDLER_HALTED,
        PM_SKIPPED, PROCESS_MANAGER, PUBLISH_FAILED, REASON, REFUSALS, REFUSAL_TYPE,
        RELAUNCH_FAILED, SERVE_FAILED, SUBSCRIPTION,
    };

    /// The name of the meter [`GlobalOpenTelemetry`] takes from the
    /// global provider.
    pub const METER: &str = "angzarr";

    /// [`Metrics`] through the `opentelemetry` metrics API: the
    /// instruments, made once on the meter it was given.
    #[derive(Clone, Debug)]
    pub struct OpenTelemetry {
        refusals: Counter<u64>,
        depth: Histogram<u64>,
        skipped: Counter<u64>,
        unpublished: Counter<u64>,
        unserved: Counter<u64>,
        halted: Gauge<u64>,
        unrelaunched: Counter<u64>,
    }

    impl OpenTelemetry {
        /// The instruments on `meter`.
        pub fn new(meter: &Meter) -> OpenTelemetry {
            OpenTelemetry {
                refusals: meter
                    .u64_counter(REFUSALS)
                    .with_description("commands refused, per command and refusal type")
                    .build(),
                depth: meter
                    .u64_histogram(CAUSATION_DEPTH)
                    .with_description("the causation depth of each input taken, per aggregate")
                    .build(),
                skipped: meter
                    .u64_counter(PM_SKIPPED)
                    .with_description(
                        "events a process manager skipped for want of an instance, per process manager and event type",
                    )
                    .build(),
                unpublished: meter
                    .u64_counter(PUBLISH_FAILED)
                    .with_description(
                        "publishes of committed events given up, per aggregate and failure code",
                    )
                    .build(),
                unserved: meter
                    .u64_counter(SERVE_FAILED)
                    .with_description(
                        "bus serves ended on a failure, per subscription and failure code",
                    )
                    .build(),
                halted: meter
                    .u64_gauge(HANDLER_HALTED)
                    .with_description("1 while an event handler is halted, 0 once it is not")
                    .build(),
                unrelaunched: meter
                    .u64_counter(RELAUNCH_FAILED)
                    .with_description(
                        "children launched again that failed to come up, per component and failure code",
                    )
                    .build(),
            }
        }

        /// The instruments on `provider`'s meter [`METER`]: a provider the
        /// application holds, not the global one.
        pub fn of(provider: &(impl MeterProvider + ?Sized)) -> OpenTelemetry {
            OpenTelemetry::new(&provider.meter(METER))
        }
    }

    impl Metrics for OpenTelemetry {
        fn refused(&self, command_type: &str, refusal_type: &str) {
            let attributes = [
                KeyValue::new(COMMAND_TYPE, command_type.to_string()),
                KeyValue::new(REFUSAL_TYPE, refusal_type.to_string()),
            ];
            self.refusals.add(1, &attributes);
        }

        fn causation_depth(&self, aggregate: &str, depth: u32) {
            let attributes = [KeyValue::new(AGGREGATE, aggregate.to_string())];
            self.depth.record(u64::from(depth), &attributes);
        }

        fn pm_skipped(&self, process_manager: &str, event_type: &str) {
            let attributes = [
                KeyValue::new(PROCESS_MANAGER, process_manager.to_string()),
                KeyValue::new(EVENT_TYPE, event_type.to_string()),
            ];
            self.skipped.add(1, &attributes);
        }

        fn publish_failed(&self, aggregate: &str, reason: &str) {
            let attributes = [
                KeyValue::new(AGGREGATE, aggregate.to_string()),
                KeyValue::new(REASON, reason.to_string()),
            ];
            self.unpublished.add(1, &attributes);
        }

        fn serve_failed(&self, subscription: &str, reason: &str) {
            let attributes = [
                KeyValue::new(SUBSCRIPTION, subscription.to_string()),
                KeyValue::new(REASON, reason.to_string()),
            ];
            self.unserved.add(1, &attributes);
        }

        fn handler_halted(&self, component: &str, halted: bool) {
            let attributes = [KeyValue::new(COMPONENT, component.to_string())];
            self.halted.record(u64::from(halted), &attributes);
        }

        fn relaunch_failed(&self, component: &str, reason: &str) {
            let attributes = [
                KeyValue::new(COMPONENT, component.to_string()),
                KeyValue::new(REASON, reason.to_string()),
            ];
            self.unrelaunched.add(1, &attributes);
        }
    }

    /// [`OpenTelemetry`] on the global meter provider's meter [`METER`], the
    /// provider installed when it measures: its instruments are made once
    /// per provider, and made again on the provider an application installs
    /// later (opentelemetry's global meter does not follow a later provider
    /// itself). With none installed every measure is a no-op.
    #[derive(Clone, Copy, Debug, Default)]
    pub struct GlobalOpenTelemetry;

    /// The global provider the instruments were last made on, and them.
    struct Bound {
        provider: Arc<dyn MeterProvider + Send + Sync>,
        instruments: OpenTelemetry,
    }

    static BOUND: RwLock<Option<Bound>> = RwLock::new(None);

    impl GlobalOpenTelemetry {
        /// `measure` on the instruments of the global provider installed
        /// now, made on it the first time it is seen.
        fn measure(measure: impl FnOnce(&OpenTelemetry)) {
            let provider = opentelemetry::global::meter_provider();
            {
                let bound = BOUND.read().unwrap_or_else(PoisonError::into_inner);
                if let Some(bound) = bound.as_ref() {
                    if std::ptr::addr_eq(Arc::as_ptr(&bound.provider), Arc::as_ptr(&provider)) {
                        return measure(&bound.instruments);
                    }
                }
            }
            let instruments = OpenTelemetry::of(&*provider);
            measure(&instruments);
            *BOUND.write().unwrap_or_else(PoisonError::into_inner) = Some(Bound {
                provider,
                instruments,
            });
        }
    }

    impl Metrics for GlobalOpenTelemetry {
        fn refused(&self, command_type: &str, refusal_type: &str) {
            GlobalOpenTelemetry::measure(|on| on.refused(command_type, refusal_type));
        }

        fn causation_depth(&self, aggregate: &str, depth: u32) {
            GlobalOpenTelemetry::measure(|on| on.causation_depth(aggregate, depth));
        }

        fn pm_skipped(&self, process_manager: &str, event_type: &str) {
            GlobalOpenTelemetry::measure(|on| on.pm_skipped(process_manager, event_type));
        }

        fn publish_failed(&self, aggregate: &str, reason: &str) {
            GlobalOpenTelemetry::measure(|on| on.publish_failed(aggregate, reason));
        }

        fn serve_failed(&self, subscription: &str, reason: &str) {
            GlobalOpenTelemetry::measure(|on| on.serve_failed(subscription, reason));
        }

        fn handler_halted(&self, component: &str, halted: bool) {
            GlobalOpenTelemetry::measure(|on| on.handler_halted(component, halted));
        }

        fn relaunch_failed(&self, component: &str, reason: &str) {
            GlobalOpenTelemetry::measure(|on| on.relaunch_failed(component, reason));
        }
    }
}

#[cfg(test)]
#[path = "metrics.test.rs"]
mod tests;
