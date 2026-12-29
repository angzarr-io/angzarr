//! The log of this process, and what a program sets up.

use std::collections::BTreeMap;
use std::fmt::{self, Write as _};
use std::sync::{Arc, Mutex, OnceLock};

use angzarr_embedded_host::TokioTime;
use angzarr_otel::{Host, Service, Telemetry};
use file_system::{Fs, Rooted};
use tokio::runtime::Handle;
use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::layer::{Context, Layer, SubscriberExt as _};

/// The service of these tests, unless its variables name another.
pub const ORDER: Service<'static> = Service {
    name: "agg-order",
    version: Some("1.2.3"),
};

/// The lines of the log, from every thread: the SDK sends on its own.
static LINES: OnceLock<Arc<Mutex<Vec<String>>>> = OnceLock::new();

struct Lines(Arc<Mutex<Vec<String>>>);

struct Line(String);

impl Visit for Line {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        write!(self.0, " {field}={value:?}").expect("a string takes it");
    }
}

impl<S: Subscriber> Layer<S> for Lines {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let mut line = Line(event.metadata().level().to_string());
        event.record(&mut line);
        self.0.lock().expect("no test panics here").push(line.0);
    }
}

/// The lines so far that hold `text`: tests may share a process, so each asks for what is
/// its own alone.
pub fn lines(text: &str) -> Vec<String> {
    let lines = LINES.get_or_init(|| {
        let lines = Arc::default();
        let subscriber = tracing_subscriber::registry().with(Lines(Arc::clone(&lines)));
        tracing::subscriber::set_global_default(subscriber).expect("the first");
        lines
    });
    let lines = lines.lock().expect("no test panics here");
    lines
        .iter()
        .filter(|line| line.contains(text))
        .cloned()
        .collect()
}

/// What a program has that is started with `told` in its environment, and `fs`.
pub fn telemetry_on(fs: &dyn Fs, told: &[(&str, &str)]) -> Telemetry {
    lines("");
    let told = told
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_string()));
    let told: BTreeMap<String, String> = told.collect();
    let host = Host {
        runtime: Handle::current(),
        time: Arc::new(TokioTime::new()),
    };
    Telemetry::told(&told, fs, host)
}

pub fn telemetry(told: &[(&str, &str)]) -> Telemetry {
    telemetry_on(&Rooted::temp().expect("a directory"), told)
}

/// `work` done with a listener that has `telemetry`'s layer.
pub fn heard<T>(telemetry: &Telemetry, work: impl FnOnce() -> T) -> T {
    let listener = tracing_subscriber::registry().with(telemetry.layer());
    tracing::subscriber::with_default(listener, work)
}
