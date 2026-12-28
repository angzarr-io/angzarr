//! The log: each `tracing` event of the program and its libraries, an alert among
//! them, as one line on stderr, for whatever collects a container's output. By hand,
//! as no subscriber is among the workspace's dependencies.
//!
//! ```text
//! ERROR angzarr_embedded::bus: subscription=policy-order-stock outcome=held
//! ```

use std::fmt::{self, Write as _};
use std::io::Write as _;

use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::subscriber::Interest;
use tracing::{Event, Level, Metadata, Subscriber};

/// Writes a line for each event at `least` or above of angzarr's own, and at warn or
/// above of everyone else's: a driver's `info` is told once for each connection.
pub struct Lines {
    least: Level,
}

impl Lines {
    pub fn from(least: Level) -> Lines {
        Lines { least }
    }

    fn takes(&self, metadata: &Metadata<'_>) -> bool {
        let own = metadata.target().starts_with("angzarr");
        let at = if own {
            self.least
        } else {
            self.least.min(Level::WARN)
        };
        metadata.is_event() && *metadata.level() <= at
    }
}

impl Subscriber for Lines {
    fn register_callsite(&self, metadata: &'static Metadata<'static>) -> Interest {
        match self.takes(metadata) {
            true => Interest::always(),
            false => Interest::never(),
        }
    }

    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        self.takes(metadata)
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}

    fn record_follows_from(&self, _: &Id, _: &Id) {}

    fn event(&self, event: &Event<'_>) {
        let line = line(event);
        if !is_an_answer(&line) {
            // Nobody can be told that stderr is closed.
            let _ = std::io::stderr().write_all(line.as_bytes());
        }
    }

    fn enter(&self, _: &Id) {}

    fn exit(&self, _: &Id) {}
}

/// Whether `line` is RabbitMQ's refusal of the queue by which its adapter finds out, at
/// each start, that the server can hold messages back: the client writes it as an error,
/// and it is the answer that is hoped for. A refusal of a handler's own queue names a
/// queue of a handler, and is not this.
fn is_an_answer(line: &str) -> bool {
    line.starts_with("ERROR lapin::channel: Channel closed")
        && line.contains("invalid arg \\'x-delayed-retry-type\\'")
        && line.contains("of queue type rabbit_classic_queue")
}

/// `event` as its line.
fn line(event: &Event<'_>) -> String {
    let metadata = event.metadata();
    let mut line = Line(format!("{} {}:", metadata.level(), metadata.target()));
    event.record(&mut line);
    line.0.push('\n');
    line.0
}

/// A line being written: a line break in a value stays within it, escaped.
struct Line(String);

impl Line {
    fn field(&mut self, field: &Field, value: &str) {
        let value = value.escape_debug().to_string().replace("\\\"", "\"");
        // A string takes whatever is written.
        let _ = match field.name() {
            "message" => write!(self.0, " {value}"),
            name => write!(self.0, " {name}={value}"),
        };
    }
}

impl Visit for Line {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.field(field, value);
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.field(field, &format!("{value:?}"));
    }
}

#[cfg(test)]
#[path = "lines.test.rs"]
mod tests;
