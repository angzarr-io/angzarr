//! The log of an application on stderr, and its measures and traces to a collector, as the
//! variables say.

use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use angzarr_embedded::Time;
use angzarr_embedded::coded_diagnostic::Report;
use angzarr_embedded_host::HostError;
use angzarr_embedded_host::angzarr_embedded_host_config::angzarr_yaml::variables::{
    VariableError, VariableProblem,
};
use angzarr_embedded_host::file_system::Fs;
use tracing_subscriber::Layer as _;
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::layer::SubscriberExt as _;

use crate::Change;

#[cfg(feature = "opentelemetry")]
#[path = "sent.rs"]
mod sent;
#[cfg(not(feature = "opentelemetry"))]
#[path = "unsent.rs"]
mod sent;
use sent::{Sending, Telemetry};

/// The variable that says from which level on the log is written.
const LOG: &str = "ANGZARR_LOG";

/// What that takes.
const LEVELS: &str = "error,warn,info,debug,trace,off";

/// How long the last sending may hold up a stop.
const LAST: Duration = Duration::from_secs(2);

/// Whether the program's listener is one of [`Observed`]'s.
static OURS: AtomicBool = AtomicBool::new(false);

/// What an application is measured through, until it stops.
#[derive(Default)]
pub(crate) struct Observed(Mutex<Option<Sending>>);

impl Observed {
    /// The log and the sending begun, as `variables` say: `name` is who sends. With it, what
    /// has an application measure by it.
    pub(crate) fn begun(
        name: &str,
        variables: &BTreeMap<OsString, OsString>,
        fs: &dyn Fs,
        time: &Arc<dyn Time>,
    ) -> Result<(Observed, Change), HostError> {
        let least = least(variables)?;
        let telemetry = Telemetry::told(variables, fs, time);
        let steps = telemetry.layer();
        let traced = steps.is_some();
        let log = tracing_subscriber::fmt::layer()
            .without_time()
            .with_ansi(false)
            .with_writer(std::io::stderr)
            .with_filter(least);
        let listener = tracing_subscriber::registry().with(steps).with(log);
        if tracing::subscriber::set_global_default(listener).is_ok() {
            OURS.store(true, Ordering::Relaxed);
        } else if traced && OURS.load(Ordering::Relaxed) {
            tracing::warn!(
                "OpenTelemetry: another application of this program was observed before: the steps of this one are sent with that one's, under its name, until it stops"
            );
        } else if traced {
            tracing::warn!(
                "OpenTelemetry: no trace is sent, as the program has a `tracing` listener already, without the layer that sends them: use angzarr-otel, whose `Telemetry::layer` it is, in place of `observed`, or let `observed` put in the listener"
            );
        }
        let sending = telemetry.begin(name);
        let measured = sending.measured();
        Ok((Observed(Mutex::new(Some(sending))), measured))
    }

    /// What is left is sent, for no longer than `within`, or [`LAST`].
    pub(crate) async fn stop(&self, within: Duration) {
        let sending = {
            let mut sending = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            sending.take()
        };
        if let Some(sending) = sending {
            sending.stop(within.min(LAST)).await;
        }
    }
}

/// The least that is logged, as `variables` say.
fn least(variables: &BTreeMap<OsString, OsString>) -> Result<LevelFilter, HostError> {
    let said = variables
        .get(OsStr::new(LOG))
        .map(|it| it.to_string_lossy());
    let said = said.filter(|said| !said.is_empty());
    let said = said.as_deref().unwrap_or("info");
    said.parse().map_err(|_| HostError::ConfigInvalid {
        path: LOG.to_string(),
        cause: Report::of(&VariableError {
            variable: LOG.to_string(),
            problem: VariableProblem::Refused {
                expected: LEVELS.to_string(),
            },
        }),
    })
}
