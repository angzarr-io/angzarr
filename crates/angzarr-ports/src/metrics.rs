//! The metrics port: what a runtime measures for its operators, named
//! once so the embedded kernel and the coordinators measure alike.
//!
//! | Measure | Instrument | Attributes | Why |
//! |---|---|---|---|
//! | [`Metrics::refused`] | counter [`REFUSALS`] | [`COMMAND_TYPE`], [`REFUSAL_TYPE`] | a refusal is an OK answer (rule A13, decision 14.124), so status metrics no longer show it |
//! | [`Metrics::causation_depth`] | histogram [`CAUSATION_DEPTH`] | [`AGGREGATE`] | a chain of reactions is stopped at a limit (HANDLER-SEND-003): how near one comes to it shows here first, alertable |
//! | [`Metrics::publish_failed`] | counter [`PUBLISH_FAILED`] | [`AGGREGATE`], [`REASON`] | a publish of committed events given up is never dead-lettered and loses nothing from the store, but what it carried reaches a subscriber late (with its stream's next event), so only this count shows a broker refusing (the owner's ruling) |
//! | [`Metrics::relaunch_failed`] | counter [`RELAUNCH_FAILED`] | [`COMPONENT`], [`REASON`] | a child launched again that fails to come up is stopped and launched again after the restart backoff, and no status shows it (angzarr-project's `health.md` §8), so only this count and its log show a child that keeps failing to come back (the owner's ruling) |
//! | [`Metrics::message_took`] | histogram [`MESSAGE_DURATION`], seconds | [`AGGREGATE`], [`MESSAGE_TYPE`], [`OUTCOME`] | how long commands and facts take: a trace shows one request, this whether all of them grew slow (MANAGE-MEASURE-002) |
//! | [`Metrics::event_took`] | histogram [`EVENT_DURATION`], seconds | [`HANDLER`], [`OUTCOME`] | how long a handler takes with an event, each try (MANAGE-MEASURE-002) |
//! | [`Metrics::suspended`] | gauge [`SUSPENDED`], 1 or 0 | [`HANDLER`] | a suspended handler is handed nothing until somebody resumes it, and a missed alert must not hide it (MANAGE-MEASURE-001) |
//!
//! No root, id or correlation is in one: each would make a series of its own.
//!
//! A type is named by its full protobuf name (`orders.v1.CancelOrder`), and only one that
//! the application declares: any other is [`UNDECLARED`].
//!
//! Implementations:
//!
//! - [`Recorder`]: every measure kept in memory, in order, for a test to
//!   read back.
//! - [`Unmeasured`]: nothing measured.
//! - With the `opentelemetry` feature, [`OpenTelemetry`] records through
//!   the `opentelemetry` crate's [metrics API] on a meter the application
//!   hands it ([`OpenTelemetry::new`]) or on the meter `angzarr` of a
//!   provider it hands ([`OpenTelemetry::of`]), and
//!   [`GlobalOpenTelemetry`] on the meter `angzarr` of the global meter
//!   provider installed when it measures. angzarr ships no exporter and no SDK: the
//!   application installs its meter provider (OTLP, Prometheus, ...), and
//!   with none installed every measure is a no-op.
//!
//! [metrics API]: https://github.com/angzarr-io/angzarr/blob/main/docs/prior-art.md#opentelemetry

use std::sync::{Mutex, PoisonError};
use std::time::Duration;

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
/// The counter of publishes given up: one per publish of a step's
/// committed events that still failed at its last attempt.
pub const PUBLISH_FAILED: &str = "angzarr.publish_failed";
/// The counter of a host's child launches that failed: one per child
/// launched again (once its component's first came up) that did not come
/// up, or was refused, and was stopped.
pub const RELAUNCH_FAILED: &str = "angzarr.relaunch_failed";
/// The component whose child failed to come up again, a
/// [`RELAUNCH_FAILED`] attribute.
pub const COMPONENT: &str = "component";
/// Why it failed: the failure's code (`coded_diagnostic`'s), a
/// [`PUBLISH_FAILED`] and [`RELAUNCH_FAILED`] attribute.
pub const REASON: &str = "reason";

/// The histogram of how long commands and facts took: one for each handled.
pub const MESSAGE_DURATION: &str = "angzarr.message.duration";
/// The histogram of how long handlers took with an event: one for each try.
pub const EVENT_DURATION: &str = "angzarr.event.duration";
/// The gauge of the suspended handlers.
pub const SUSPENDED: &str = "angzarr.handler.suspended";
/// The command's or fact's type, a [`MESSAGE_DURATION`] attribute; [`UNDECLARED`] for one
/// that its aggregate does not declare.
pub const MESSAGE_TYPE: &str = "message_type";
/// In place of a type that a sender wrote and nobody declared: each such text would make
/// a series of its own, and say what a stranger wrote. The value that OpenTelemetry's
/// conventions have for whatever is not on a known list.
pub const UNDECLARED: &str = "_OTHER";
/// How it ended, a [`MESSAGE_DURATION`] attribute (as the log's: `accepted`,
/// `repeated`, `refused`, `sequence_error` or `failed`) and an [`EVENT_DURATION`]
/// attribute (`handled` or `failed`).
pub const OUTCOME: &str = "outcome";
/// The event handler's name, an [`EVENT_DURATION`] and [`SUSPENDED`] attribute.
pub const HANDLER: &str = "handler";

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

    /// A publish of committed events of a stream of `aggregate` was given
    /// up, failing with `reason` (the broker's code) at its last attempt.
    fn publish_failed(&self, aggregate: &str, reason: &str);

    /// A child of `component` launched again did not come up, failing
    /// with `reason` (its code), and was stopped; another is launched after
    /// the restart backoff.
    fn relaunch_failed(&self, component: &str, reason: &str);

    /// `aggregate` took `took` with a command or a fact of `message_type`, from being
    /// taken to being answered, which ended as `outcome`.
    fn message_took(&self, aggregate: &str, message_type: &str, outcome: &str, took: Duration);

    /// `handler` took `took` with one try of an event, which ended as `outcome`.
    fn event_took(&self, handler: &str, outcome: &str, took: Duration);

    /// Whether `handler` is suspended, as is known now.
    fn suspended(&self, handler: &str, suspended: bool);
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
    PublishFailed {
        aggregate: String,
        reason: String,
    },
    RelaunchFailed {
        component: String,
        reason: String,
    },
    MessageTook {
        aggregate: String,
        message_type: String,
        outcome: String,
        took: Duration,
    },
    EventTook {
        handler: String,
        outcome: String,
        took: Duration,
    },
    Suspended {
        handler: String,
        suspended: bool,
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

    fn publish_failed(&self, aggregate: &str, reason: &str) {
        self.keep(Measure::PublishFailed {
            aggregate: aggregate.to_string(),
            reason: reason.to_string(),
        });
    }

    fn relaunch_failed(&self, component: &str, reason: &str) {
        self.keep(Measure::RelaunchFailed {
            component: component.to_string(),
            reason: reason.to_string(),
        });
    }

    fn message_took(&self, aggregate: &str, message_type: &str, outcome: &str, took: Duration) {
        self.keep(Measure::MessageTook {
            aggregate: aggregate.to_string(),
            message_type: message_type.to_string(),
            outcome: outcome.to_string(),
            took,
        });
    }

    fn event_took(&self, handler: &str, outcome: &str, took: Duration) {
        self.keep(Measure::EventTook {
            handler: handler.to_string(),
            outcome: outcome.to_string(),
            took,
        });
    }

    fn suspended(&self, handler: &str, suspended: bool) {
        self.keep(Measure::Suspended {
            handler: handler.to_string(),
            suspended,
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

    fn publish_failed(&self, _aggregate: &str, _reason: &str) {}

    fn relaunch_failed(&self, _component: &str, _reason: &str) {}

    fn message_took(&self, _aggregate: &str, _type: &str, _outcome: &str, _took: Duration) {}

    fn event_took(&self, _handler: &str, _outcome: &str, _took: Duration) {}

    fn suspended(&self, _handler: &str, _suspended: bool) {}
}

#[cfg(feature = "opentelemetry")]
pub use otel::{GlobalOpenTelemetry, OpenTelemetry, METER};

#[cfg(feature = "opentelemetry")]
mod otel {
    use std::sync::{Arc, PoisonError, RwLock};

    use std::time::Duration;

    use opentelemetry::metrics::{Counter, Gauge, Histogram, Meter, MeterProvider};
    use opentelemetry::KeyValue;

    use super::{
        Metrics, AGGREGATE, CAUSATION_DEPTH, COMMAND_TYPE, COMPONENT, EVENT_DURATION, HANDLER,
        MESSAGE_DURATION, MESSAGE_TYPE, OUTCOME, PUBLISH_FAILED, REASON, REFUSALS, REFUSAL_TYPE,
        RELAUNCH_FAILED, SUSPENDED,
    };

    /// The name of the meter [`GlobalOpenTelemetry`] takes from the
    /// global provider.
    pub const METER: &str = "angzarr";

    /// The buckets of a duration, in seconds, for a view that sets none: OpenTelemetry's
    /// own for the durations of HTTP requests, and below them, for a store in the
    /// process answers within a millisecond. Its defaults are meant for milliseconds.
    const SECONDS: [f64; 16] = [
        0.0005, 0.001, 0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5,
        10.0,
    ];

    /// [`Metrics`] through the `opentelemetry` metrics API: the
    /// instruments, made once on the meter it was given.
    #[derive(Clone, Debug)]
    pub struct OpenTelemetry {
        refusals: Counter<u64>,
        depth: Histogram<u64>,
        unpublished: Counter<u64>,
        unrelaunched: Counter<u64>,
        messages: Histogram<f64>,
        events: Histogram<f64>,
        suspended: Gauge<u64>,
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
                unpublished: meter
                    .u64_counter(PUBLISH_FAILED)
                    .with_description(
                        "publishes of committed events given up, per aggregate and failure code",
                    )
                    .build(),
                unrelaunched: meter
                    .u64_counter(RELAUNCH_FAILED)
                    .with_description(
                        "children launched again that failed to come up, per component and failure code",
                    )
                    .build(),
                messages: meter
                    .f64_histogram(MESSAGE_DURATION)
                    .with_unit("s")
                    .with_boundaries(SECONDS.to_vec())
                    .with_description(
                        "how long commands and facts took, per aggregate, type and outcome",
                    )
                    .build(),
                events: meter
                    .f64_histogram(EVENT_DURATION)
                    .with_unit("s")
                    .with_boundaries(SECONDS.to_vec())
                    .with_description("how long one try of an event took, per handler and outcome")
                    .build(),
                suspended: meter
                    .u64_gauge(SUSPENDED)
                    .with_description("whether the handler is suspended, 1 or 0")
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

        fn publish_failed(&self, aggregate: &str, reason: &str) {
            let attributes = [
                KeyValue::new(AGGREGATE, aggregate.to_string()),
                KeyValue::new(REASON, reason.to_string()),
            ];
            self.unpublished.add(1, &attributes);
        }

        fn relaunch_failed(&self, component: &str, reason: &str) {
            let attributes = [
                KeyValue::new(COMPONENT, component.to_string()),
                KeyValue::new(REASON, reason.to_string()),
            ];
            self.unrelaunched.add(1, &attributes);
        }

        fn message_took(&self, aggregate: &str, message_type: &str, outcome: &str, took: Duration) {
            let attributes = [
                KeyValue::new(AGGREGATE, aggregate.to_string()),
                KeyValue::new(MESSAGE_TYPE, message_type.to_string()),
                KeyValue::new(OUTCOME, outcome.to_string()),
            ];
            self.messages.record(took.as_secs_f64(), &attributes);
        }

        fn event_took(&self, handler: &str, outcome: &str, took: Duration) {
            let attributes = [
                KeyValue::new(HANDLER, handler.to_string()),
                KeyValue::new(OUTCOME, outcome.to_string()),
            ];
            self.events.record(took.as_secs_f64(), &attributes);
        }

        fn suspended(&self, handler: &str, suspended: bool) {
            let attributes = [KeyValue::new(HANDLER, handler.to_string())];
            self.suspended.record(u64::from(suspended), &attributes);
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

        fn publish_failed(&self, aggregate: &str, reason: &str) {
            GlobalOpenTelemetry::measure(|on| on.publish_failed(aggregate, reason));
        }

        fn relaunch_failed(&self, component: &str, reason: &str) {
            GlobalOpenTelemetry::measure(|on| on.relaunch_failed(component, reason));
        }

        fn message_took(&self, aggregate: &str, message_type: &str, outcome: &str, took: Duration) {
            GlobalOpenTelemetry::measure(|on| {
                on.message_took(aggregate, message_type, outcome, took);
            });
        }

        fn event_took(&self, handler: &str, outcome: &str, took: Duration) {
            GlobalOpenTelemetry::measure(|on| on.event_took(handler, outcome, took));
        }

        fn suspended(&self, handler: &str, suspended: bool) {
            GlobalOpenTelemetry::measure(|on| on.suspended(handler, suspended));
        }
    }
}

#[cfg(test)]
#[path = "metrics.test.rs"]
mod tests;
