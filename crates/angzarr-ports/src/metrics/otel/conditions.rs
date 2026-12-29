//! The conditions that hold for the runtimes here, as one observable gauge: a collection
//! reads them, and nothing is recorded as one is set or cleared.

use std::sync::{Arc, Mutex, PoisonError};

use opentelemetry::metrics::Meter;
use opentelemetry::KeyValue;

use super::super::{CONDITION, RUNTIME_CONDITION};
use crate::runtime_readiness::{of_all, RuntimeConditions, WeakConditions};

/// The runtimes that a collection asks: each until it is gone.
#[derive(Clone, Debug, Default)]
pub(super) struct Sources(Arc<Mutex<Vec<WeakConditions>>>);

impl Sources {
    /// Ask `conditions` too.
    pub(super) fn add(&self, conditions: &RuntimeConditions) {
        let mut sources = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        sources.retain(WeakConditions::is_there);
        sources.push(conditions.weak());
    }

    /// Whether each condition holds, for any of them.
    fn now(&self) -> Vec<(String, bool)> {
        let sources = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        of_all(&sources)
    }
}

/// `meter`'s gauge of what `sources` say. The meter keeps it.
pub(super) fn gauge(meter: &Meter, sources: Sources) {
    let gauge = meter.u64_observable_gauge(RUNTIME_CONDITION);
    let gauge = gauge.with_description("whether the condition holds for the runtime, 1 or 0");
    let reports = move |instrument: &dyn opentelemetry::metrics::AsyncInstrument<u64>| {
        for (condition, holds) in sources.now() {
            instrument.observe(u64::from(holds), &[KeyValue::new(CONDITION, condition)]);
        }
    };
    gauge.with_callback(reports).build();
}
