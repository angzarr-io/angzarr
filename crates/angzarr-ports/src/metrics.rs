//! The metrics port: what a runtime measures for its operators, named
//! once so the embedded kernel and the coordinators measure alike.
//!
//! | Measure | Instrument | Attributes | Why |
//! |---|---|---|---|
//! | [`Metrics::refused`] | counter [`REFUSALS`] | [`COMMAND_TYPE`], [`REFUSAL_TYPE`] | a refusal is an OK answer (rule A13, decision 14.124), so status metrics no longer show it |
//! | [`Metrics::causation_depth`] | histogram [`CAUSATION_DEPTH`] | [`AGGREGATE`] | no chain is capped (rule A21): a runaway shows in the depth of the inputs it sets off, alertable |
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
/// The aggregate that took the input, a [`CAUSATION_DEPTH`] attribute.
pub const AGGREGATE: &str = "aggregate";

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
}

/// Measures nothing: what a runtime measures through when the application
/// hands it no [`Metrics`] and has no metrics API linked.
#[derive(Clone, Copy, Debug, Default)]
pub struct Unmeasured;

impl Metrics for Unmeasured {
    fn refused(&self, _command_type: &str, _refusal_type: &str) {}

    fn causation_depth(&self, _aggregate: &str, _depth: u32) {}
}

#[cfg(feature = "opentelemetry")]
pub use otel::{GlobalOpenTelemetry, OpenTelemetry, METER};

#[cfg(feature = "opentelemetry")]
mod otel {
    use std::sync::{Arc, PoisonError, RwLock};

    use opentelemetry::metrics::{Counter, Histogram, Meter, MeterProvider};
    use opentelemetry::KeyValue;

    use super::{Metrics, AGGREGATE, CAUSATION_DEPTH, COMMAND_TYPE, REFUSALS, REFUSAL_TYPE};

    /// The name of the meter [`GlobalOpenTelemetry`] takes from the
    /// global provider.
    pub const METER: &str = "angzarr";

    /// [`Metrics`] through the `opentelemetry` metrics API: the
    /// instruments, made once on the meter it was given.
    #[derive(Clone, Debug)]
    pub struct OpenTelemetry {
        refusals: Counter<u64>,
        depth: Histogram<u64>,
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
    }
}

#[cfg(test)]
#[path = "metrics.test.rs"]
mod tests;
