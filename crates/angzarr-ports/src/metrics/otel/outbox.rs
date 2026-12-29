//! What waits for each handler and what it failed on, as four observable gauges: a
//! collection asks for it, and nobody who collects nothing has it looked up.

use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use opentelemetry::metrics::{AsyncInstrument, Meter};
use opentelemetry::KeyValue;

use super::super::{
    OutboxWait, OutboxWaits, DEAD_LETTERS_ENTRIES, DEAD_LETTERS_OLDEST_AGE, HANDLER,
    OUTBOX_ENTRIES, OUTBOX_OLDEST_AGE,
};

/// Whom a collection asks: each until its runtime lets go of it.
#[derive(Clone, Debug, Default)]
pub(super) struct Sources(Arc<Mutex<Vec<Weak<dyn OutboxWaits>>>>);

impl Sources {
    /// Ask `waits` too.
    pub(super) fn add(&self, waits: &Arc<dyn OutboxWaits>) {
        let mut sources = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        sources.retain(|one| one.strong_count() > 0);
        sources.push(Arc::downgrade(waits));
    }

    /// What all of them say now, one for each handler: OpenTelemetry has one value for
    /// one set of attributes, so what several stores hold is added up, the oldest of all
    /// being the oldest.
    fn now(&self) -> Vec<OutboxWait> {
        let sources = {
            let sources = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            sources.clone()
        };
        let mut all: Vec<OutboxWait> = Vec::new();
        for one in sources.iter().filter_map(Weak::upgrade) {
            for wait in one.now() {
                match all.iter_mut().find(|had| had.handler == wait.handler) {
                    Some(had) => had.add(&wait),
                    None => all.push(wait),
                }
            }
        }
        all
    }
}

/// What one collection reports: the four gauges are called one after the other, and are
/// to say the same moment.
#[derive(Default)]
struct Collection {
    waits: Vec<OutboxWait>,
    /// The gauges that have reported it.
    reported: Vec<&'static str>,
}

/// What a set of gauges reports from.
struct Collected {
    sources: Sources,
    last: Mutex<Option<Collection>>,
}

impl Collected {
    /// What `gauge` reports: what the others of this collection did, or asked for now
    /// where it is the first of a collection, which it is if it reported the last one.
    fn of(&self, gauge: &'static str) -> Vec<OutboxWait> {
        let mut last = self.last.lock().unwrap_or_else(PoisonError::into_inner);
        let present = last.take().filter(|one| !one.reported.contains(&gauge));
        let mut present = present.unwrap_or_else(|| Collection {
            waits: self.sources.now(),
            reported: Vec::new(),
        });
        present.reported.push(gauge);
        let waits = present.waits.clone();
        *last = Some(present);
        waits
    }
}

/// `meter`'s four gauges of what `sources` say. The meter keeps them.
pub(super) fn gauges(meter: &Meter, sources: Sources) {
    let last = Mutex::new(None);
    let collected = Arc::new(Collected { sources, last });
    let entries = |name, description, of: fn(&OutboxWait) -> u64| {
        let gauge = meter.u64_observable_gauge(name).with_unit("{entry}");
        let gauge = gauge.with_description(description);
        gauge.with_callback(reports(&collected, name, of)).build();
    };
    let age = |name, description, of: fn(&OutboxWait) -> Duration| {
        let gauge = meter.f64_observable_gauge(name).with_unit("s");
        let gauge = gauge.with_description(description);
        let seconds = move |wait: &OutboxWait| of(wait).as_secs_f64();
        gauge
            .with_callback(reports(&collected, name, seconds))
            .build();
    };
    entries(
        OUTBOX_ENTRIES,
        "how many events wait for the handler",
        |wait| wait.entries,
    );
    age(
        OUTBOX_OLDEST_AGE,
        "how long ago the oldest event that waits for the handler was recorded",
        |wait| wait.oldest_age,
    );
    entries(
        DEAD_LETTERS_ENTRIES,
        "how many dead letters the handler has",
        |wait| wait.dead_letters,
    );
    age(
        DEAD_LETTERS_OLDEST_AGE,
        "how long ago the event of the handler's oldest dead letter failed first",
        |wait| wait.oldest_dead_letter_age,
    );
}

/// The callback of `gauge`: `of` each handler's.
fn reports<T>(
    collected: &Arc<Collected>,
    gauge: &'static str,
    of: impl Fn(&OutboxWait) -> T,
) -> impl Fn(&dyn AsyncInstrument<T>) {
    let collected = Arc::clone(collected);
    move |instrument| {
        for wait in collected.of(gauge) {
            let handler = KeyValue::new(HANDLER, wait.handler.clone());
            instrument.observe(of(&wait), &[handler]);
        }
    }
}
