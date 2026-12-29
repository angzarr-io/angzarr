//! The log: each line of the program and its libraries, an alert among them, as one line
//! on stderr, for whatever collects a container's output.
//!
//! ```text
//! ERROR angzarr_embedded::bus: held subscription="policy-order-stock"
//! ```

use std::fmt::{self, Debug, Write as _};

use tracing::field::{Field, Visit};
use tracing::level_filters::LevelFilter;
use tracing::{Event, Level, Metadata, Subscriber};
use tracing_subscriber::field::MakeExt as _;
use tracing_subscriber::fmt::{
    MakeWriter,
    format::{self, Writer},
};
use tracing_subscriber::layer::{Context, Filter, Layer};
use tracing_subscriber::registry::LookupSpan;

/// Writes the log to `to` from `least` on.
pub fn layer<S, W>(least: Level, to: W) -> impl Layer<S>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    W: for<'w> MakeWriter<'w> + Send + Sync + 'static,
{
    tracing_subscriber::fmt::layer()
        .without_time()
        .with_ansi(false)
        .fmt_fields(format::debug_fn(field).delimited(" "))
        .with_writer(to)
        .with_filter(Taken { least })
}

/// `value` written as `field`'s, a line break in it as its code: it would tear the line.
fn field(to: &mut Writer<'_>, field: &Field, value: &dyn Debug) -> fmt::Result {
    if field.name() != "message" {
        write!(to, "{field}=")?;
    }
    for char in format!("{value:?}").chars() {
        match char.is_control() {
            true => write!(to, "{}", char.escape_default())?,
            false => to.write_char(char)?,
        }
    }
    Ok(())
}

/// Which lines are written: angzarr's own at `least` or above, and everyone else's at warn
/// or above, as a driver's `info` is told once for each connection. The steps are not
/// written, nor what they hold beside a line of theirs.
struct Taken {
    least: Level,
}

impl Taken {
    fn takes(&self, metadata: &Metadata<'_>) -> bool {
        let own = metadata.target().starts_with("angzarr");
        let at = match own {
            true => self.least,
            false => self.least.min(Level::WARN),
        };
        let is_told = metadata.target() != angzarr_bus_nats::CONNECTION;
        metadata.is_event() && *metadata.level() <= at && is_told
    }
}

impl<S: Subscriber> Filter<S> for Taken {
    fn enabled(&self, metadata: &Metadata<'_>, _: &Context<'_, S>) -> bool {
        self.takes(metadata)
    }

    fn event_enabled(&self, event: &Event<'_>, _: &Context<'_, S>) -> bool {
        !is_an_answer(event)
    }

    fn max_level_hint(&self) -> Option<LevelFilter> {
        Some(self.least.into())
    }
}

/// Whether `event` is RabbitMQ's refusal of the queue by which its adapter finds out, at
/// each start, that the server can hold messages back: the client writes it as an error,
/// and it is the answer that is hoped for. A refusal of a handler's own queue names a
/// queue of a handler, and is not this.
fn is_an_answer(event: &Event<'_>) -> bool {
    if event.metadata().target() != "lapin::channel" {
        return false;
    }
    let mut said = Said(String::new());
    event.record(&mut said);
    let answer = [
        "Channel closed",
        "invalid arg 'x-delayed-retry-type'",
        "of queue type rabbit_classic_queue",
    ];
    answer.iter().all(|part| said.0.contains(part))
}

/// All that an event says.
struct Said(String);

impl Visit for Said {
    fn record_debug(&mut self, _: &Field, value: &dyn Debug) {
        // A string takes whatever is written.
        let _ = write!(self.0, "{value:?} ");
    }
}

#[cfg(test)]
#[path = "log.test.rs"]
mod tests;
