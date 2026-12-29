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
//! | [`Metrics::duplicates`] | counter [`EVENT_DUPLICATES`] | [`HANDLER`], [`OUTCOME`] | how many events came to a handler twice: many say that events are sent twice for nothing ([`SKIPPED`]), or that its copies get in each other's way ([`DISCARDED`]) (MANAGE-MEASURE-004) |
//! | [`Metrics::outbox`] | gauges [`OUTBOX_ENTRIES`] and [`OUTBOX_OLDEST_AGE`], seconds | [`HANDLER`] | how many events wait for a handler, and for how long: one that is behind for good is suspended, stands behind a dead letter, or needs something that is away (MANAGE-MEASURE-003). Several copies over one store each report all of it: take the highest, never the sum |
//! | [`Metrics::outbox`] | gauges [`DEAD_LETTERS_ENTRIES`] and [`DEAD_LETTERS_OLDEST_AGE`], seconds | [`HANDLER`] | what waits for a person, who may have missed the alert (MANAGE-MEASURE-001) |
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

use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use crate::send::{MaybeSend, MaybeSync};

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
/// The counter of the events that came to a handler twice: one for each time too many.
pub const EVENT_DUPLICATES: &str = "angzarr.event.duplicates";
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
/// `repeated`, `refused`, `sequence_error` or `failed`), an [`EVENT_DURATION`]
/// attribute (`handled` or `failed`) and an [`EVENT_DUPLICATES`] attribute ([`SKIPPED`] or
/// [`DISCARDED`]).
pub const OUTCOME: &str = "outcome";
/// Nothing was done for an event that a broker brought: it was handled, or waited, already.
pub const SKIPPED: &str = "skipped";
/// The handler's logic ran, and what it came to was thrown away: another copy was first.
pub const DISCARDED: &str = "discarded";
/// The gauge of the events that wait for each handler in the outbox.
pub const OUTBOX_ENTRIES: &str = "angzarr.outbox.entries";
/// The gauge of how long ago the oldest of them was recorded.
pub const OUTBOX_OLDEST_AGE: &str = "angzarr.outbox.oldest_age";
/// The gauge of each handler's dead letters.
pub const DEAD_LETTERS_ENTRIES: &str = "angzarr.dead_letters.entries";
/// The gauge of how long ago the event of the oldest of them failed first.
pub const DEAD_LETTERS_OLDEST_AGE: &str = "angzarr.dead_letters.oldest_age";
/// The event handler's name, the attribute of each measure of a handler.
pub const HANDLER: &str = "handler";

/// What a runtime measures. Each method records and returns: a measure is
/// never an error, and never holds up what it measures.
pub trait Metrics: MaybeSend + MaybeSync {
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

    /// `events` of `handler` came to it twice, and ended as `outcome`: [`SKIPPED`] or
    /// [`DISCARDED`]. One that is given again because it failed, what it needs was away or
    /// an operator asked did not come twice.
    fn duplicates(&self, handler: &str, outcome: &str, events: u64);

    /// `waits` says what each handler of a runtime has yet to do. A runtime hands it over
    /// as it starts and lets go of it as it stops: to be asked at each collection, and
    /// kept by a weak reference.
    fn outbox(&self, waits: &Arc<dyn OutboxWaits>);
}

/// What the handlers of one runtime over one store have yet to do, for a collection to
/// ask.
pub trait OutboxWaits: MaybeSend + MaybeSync {
    /// What was read of the store last, one for each handler, the ages as of now; and it
    /// is read again, for the next to ask. Never waits: a store that does not answer holds
    /// up no other measure. Nothing until the first read has come back, none once the
    /// runtime has stopped, and none once the last read is too old to be believed: a
    /// series that ends says that nobody knows, where a 0 says that nothing waits.
    fn now(&self) -> Vec<OutboxWait>;
}

/// What one handler has yet to do ([`OutboxWaits::now`]). An event is among the entries or
/// a dead letter, never both.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct OutboxWait {
    pub handler: String,
    /// How many events wait for it.
    pub entries: u64,
    /// How long ago the oldest of them was recorded: zero where none waits, or none says.
    pub oldest_age: Duration,
    /// How many dead letters it has.
    pub dead_letters: u64,
    /// How long ago the event of the oldest of them failed first: zero where it has none.
    pub oldest_dead_letter_age: Duration,
}

impl OutboxWait {
    /// What it has over `other`'s store too.
    #[cfg(all(feature = "opentelemetry", not(target_arch = "wasm32")))]
    fn add(&mut self, other: &OutboxWait) {
        self.entries += other.entries;
        self.oldest_age = self.oldest_age.max(other.oldest_age);
        self.dead_letters += other.dead_letters;
        self.oldest_dead_letter_age =
            (self.oldest_dead_letter_age).max(other.oldest_dead_letter_age);
    }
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
    Duplicates {
        handler: String,
        outcome: String,
        events: u64,
    },
}

/// Every measure, kept in memory in the order recorded: a test's
/// [`Metrics`].
#[derive(Debug, Default)]
pub struct Recorder {
    measures: Mutex<Vec<Measure>>,
    outboxes: Mutex<Vec<Weak<dyn OutboxWaits>>>,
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

    /// How many events came to `handler` twice and ended as `outcome`.
    pub fn came_twice(&self, handler: &str, outcome: &str) -> u64 {
        let held = self.held();
        let counted = held.iter().filter_map(|measure| match measure {
            Measure::Duplicates {
                handler: h,
                outcome: o,
                events,
            } if h == handler && o == outcome => Some(*events),
            _ => None,
        });
        counted.sum()
    }

    /// What every runtime that measures through it says now of what waits: a collection.
    pub fn waits(&self) -> Vec<OutboxWait> {
        let outboxes = self.outboxes.lock();
        let outboxes = outboxes.unwrap_or_else(PoisonError::into_inner).clone();
        let asked = outboxes.iter().filter_map(Weak::upgrade);
        asked.flat_map(|one| one.now()).collect()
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

    fn duplicates(&self, handler: &str, outcome: &str, events: u64) {
        self.keep(Measure::Duplicates {
            handler: handler.to_string(),
            outcome: outcome.to_string(),
            events,
        });
    }

    fn outbox(&self, waits: &Arc<dyn OutboxWaits>) {
        let mut outboxes = self.outboxes.lock().unwrap_or_else(PoisonError::into_inner);
        outboxes.push(Arc::downgrade(waits));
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

    fn duplicates(&self, _handler: &str, _outcome: &str, _events: u64) {}

    fn outbox(&self, _waits: &Arc<dyn OutboxWaits>) {}
}

#[cfg(feature = "opentelemetry")]
pub use otel::{GlobalOpenTelemetry, OpenTelemetry, METER};

#[cfg(feature = "opentelemetry")]
mod otel {
    #[cfg(not(target_arch = "wasm32"))]
    mod outbox;

    /// Nothing: the API calls back only what is `Send`, and here a runtime need not be.
    #[cfg(target_arch = "wasm32")]
    mod outbox {
        #[derive(Clone, Debug, Default)]
        pub(super) struct Sources;

        impl Sources {
            pub(super) fn add(&self, _waits: &std::sync::Arc<dyn super::OutboxWaits>) {}
        }

        pub(super) fn gauges(_meter: &super::Meter, _sources: Sources) {}
    }

    use std::sync::{Arc, OnceLock, PoisonError, RwLock};

    use std::time::Duration;

    use opentelemetry::metrics::{Counter, Gauge, Histogram, Meter, MeterProvider};
    use opentelemetry::KeyValue;

    use super::{
        Metrics, OutboxWaits, AGGREGATE, CAUSATION_DEPTH, COMMAND_TYPE, COMPONENT,
        EVENT_DUPLICATES, EVENT_DURATION, HANDLER, MESSAGE_DURATION, MESSAGE_TYPE, OUTCOME,
        PUBLISH_FAILED, REASON, REFUSALS, REFUSAL_TYPE, RELAUNCH_FAILED, SUSPENDED,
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
        duplicates: Counter<u64>,
        waits: outbox::Sources,
    }

    impl OpenTelemetry {
        /// The instruments on `meter`.
        pub fn new(meter: &Meter) -> OpenTelemetry {
            OpenTelemetry::asking(meter, outbox::Sources::default())
        }

        /// The instruments on `meter`, its gauges of what waits asking `waits`.
        fn asking(meter: &Meter, waits: outbox::Sources) -> OpenTelemetry {
            outbox::gauges(meter, waits.clone());
            OpenTelemetry {
                waits,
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
                duplicates: meter
                    .u64_counter(EVENT_DUPLICATES)
                    .with_unit("{event}")
                    .with_description("events that came twice, per handler and outcome")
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

        fn duplicates(&self, handler: &str, outcome: &str, events: u64) {
            let attributes = [
                KeyValue::new(HANDLER, handler.to_string()),
                KeyValue::new(OUTCOME, outcome.to_string()),
            ];
            self.duplicates.add(events, &attributes);
        }

        fn outbox(&self, waits: &Arc<dyn OutboxWaits>) {
            self.waits.add(waits);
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

    /// Whom the instruments ask what waits, whichever provider they are made on.
    static WAITS: OnceLock<outbox::Sources> = OnceLock::new();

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
            let waits = WAITS.get_or_init(outbox::Sources::default).clone();
            let instruments = OpenTelemetry::asking(&provider.meter(METER), waits);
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

        fn duplicates(&self, handler: &str, outcome: &str, events: u64) {
            GlobalOpenTelemetry::measure(|on| on.duplicates(handler, outcome, events));
        }

        fn outbox(&self, waits: &Arc<dyn OutboxWaits>) {
            GlobalOpenTelemetry::measure(|on| on.outbox(waits));
        }
    }
}

#[cfg(test)]
#[path = "metrics.test.rs"]
mod tests;
