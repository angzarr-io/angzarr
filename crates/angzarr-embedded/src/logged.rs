//! [`Logged`]: the kernel's log seam ([`crate::log`]) captured for a test,
//! with no subscriber crate: each `tracing` event dispatched to it, its
//! target and its fields as text.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, Mutex, OnceLock};

use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

/// One event captured: its target, its level and its fields, each as
/// text (a field written `%value` as its `Display`, any other as its
/// `Debug`), the message under `message`.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct LoggedEvent {
    pub target: String,
    pub level: tracing::Level,
    pub fields: BTreeMap<String, String>,
}

impl LoggedEvent {
    /// The field `name`, as text, if the event has it.
    pub fn field(&self, name: &str) -> Option<&str> {
        self.fields.get(name).map(String::as_str)
    }
}

/// The events dispatched to it, in order. Cloning it is cheap; every clone
/// shares the one record. Install it for a call with
/// `tracing::dispatcher::with_default(&logged.dispatch(), ..)`, or for a
/// future with [`Logged::during`].
#[derive(Clone, Default)]
pub struct Logged {
    events: Arc<Mutex<Vec<LoggedEvent>>>,
}

impl Logged {
    pub fn new() -> Logged {
        Logged::default()
    }

    /// A dispatcher recording into it. The [`Bystander`] is registered
    /// first, so a callsite another thread reaches first is never cached
    /// as "never" while it lives.
    pub fn dispatch(&self) -> tracing::Dispatch {
        Bystander::registered();
        tracing::Dispatch::new(Capture {
            events: Arc::clone(&self.events),
        })
    }

    /// `future`, recording into it whenever it is polled, on whatever
    /// thread: a call's events, kept apart from those of calls polled
    /// beside it.
    pub fn during<F: std::future::Future>(
        &self,
        future: F,
    ) -> impl std::future::Future<Output = F::Output> {
        tracing::instrument::WithSubscriber::with_subscriber(future, self.dispatch())
    }

    /// The events of `target`, in order.
    pub fn of(&self, target: &str) -> Vec<LoggedEvent> {
        let events = self.events.lock().unwrap_or_else(|e| e.into_inner());
        events
            .iter()
            .filter(|event| event.target == target)
            .cloned()
            .collect()
    }
}

/// A dispatcher that wants nothing, registered once and kept for the
/// process, so `tracing` never counts a [`Logged`]'s dispatcher as the
/// only one. With one dispatcher registered, a callsite's interest is
/// asked of the thread that first reaches it alone: a thread with no
/// subscriber caches "never", and the event is then skipped under every
/// `Logged`. With two or more, every live dispatcher is asked and the
/// answers combine, so a live `Logged` keeps the callsite reachable.
struct Bystander;

impl Bystander {
    fn registered() {
        static KEPT: OnceLock<tracing::Dispatch> = OnceLock::new();
        KEPT.get_or_init(|| tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default()));
    }
}

/// The subscriber behind a [`Logged`]: it keeps events and ignores spans.
struct Capture {
    events: Arc<Mutex<Vec<LoggedEvent>>>,
}

impl Subscriber for Capture {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}

    fn record_follows_from(&self, _: &Id, _: &Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut fields = Fields::default();
        event.record(&mut fields);
        let captured = LoggedEvent {
            target: event.metadata().target().to_string(),
            level: *event.metadata().level(),
            fields: fields.0,
        };
        let mut events = self.events.lock().unwrap_or_else(|e| e.into_inner());
        events.push(captured);
    }

    fn enter(&self, _: &Id) {}

    fn exit(&self, _: &Id) {}
}

/// An event's fields, as text.
#[derive(Default)]
struct Fields(BTreeMap<String, String>);

impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_string(), value.to_string());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.0
            .insert(field.name().to_string(), format!("{value:?}"));
    }
}

#[cfg(test)]
#[path = "logged.test.rs"]
mod tests;
