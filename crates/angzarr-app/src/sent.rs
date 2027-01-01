//! What is sent by OpenTelemetry: angzarr-otel's, on a runtime of its own.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use angzarr_embedded::Time;
use angzarr_embedded_host::file_system::Fs;
use angzarr_otel::{Host, Service};
use tokio::runtime::{Builder, Handle, Runtime};
use tracing_subscriber::{Layer, Registry};

use crate::Change;

pub(super) struct Telemetry(angzarr_otel::Telemetry);

impl Telemetry {
    pub(super) fn told(
        variables: &BTreeMap<OsString, OsString>,
        fs: &dyn Fs,
        time: &Arc<dyn Time>,
    ) -> Telemetry {
        let text = |one: &OsString| one.to_string_lossy().into_owned();
        let told = variables
            .iter()
            .map(|(name, held)| (text(name), text(held)))
            .collect();
        let host = Host {
            runtime: runtime(&told),
            time: Arc::clone(time),
        };
        Telemetry(angzarr_otel::Telemetry::told(&told, fs, host))
    }

    pub(super) fn layer(&self) -> Option<impl Layer<Registry> + use<>> {
        self.0.layer()
    }

    pub(super) fn begin(self, name: &str) -> Sending {
        let version = None;
        Sending(self.0.begin(Service { name, version }))
    }
}

pub(super) struct Sending(angzarr_otel::Sending);

impl Sending {
    pub(super) fn measured(&self) -> Change {
        let (metrics, traces) = (self.0.metrics(), self.0.traces());
        Box::new(|app| app.metrics(metrics).traces(traces))
    }

    pub(super) async fn stop(self, within: Duration) {
        self.0.stop(within).await;
    }
}

/// The runtime that sends, where `told` has an address and does not turn it off: one of its own, for all applications
/// of the program and until its end. The author's waits at its end for a name that is still
/// looked up, however long the name's server is silent.
fn runtime(told: &BTreeMap<String, String>) -> Handle {
    static OWN: OnceLock<Option<Runtime>> = OnceLock::new();
    let is_address = |name: &str| {
        let of = name.strip_prefix("OTEL_EXPORTER_OTLP_");
        of.is_some_and(|of| of.ends_with("ENDPOINT"))
    };
    let off = told.get("OTEL_SDK_DISABLED");
    let is_off = off.is_some_and(|held| held.eq_ignore_ascii_case("true"));
    let mut told = told.iter();
    if is_off || !told.any(|(name, held)| is_address(name) && !held.is_empty()) {
        return Handle::current();
    }
    let own = OWN.get_or_init(|| {
        let mut own = Builder::new_multi_thread();
        let own = own.worker_threads(1).thread_name("angzarr-otel");
        own.enable_all().build().ok()
    });
    own.as_ref()
        .map_or_else(Handle::current, |own| own.handle().clone())
}

#[cfg(test)]
#[path = "sent.test.rs"]
mod tests;
