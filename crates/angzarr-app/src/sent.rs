//! What is sent by OpenTelemetry: angzarr-otel's, on tokio's runtime.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::Time;
use angzarr_embedded_host::file_system::Fs;
use angzarr_otel::{Host, Service};
use tokio::runtime::Handle;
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
            .map(|(name, held)| (text(name), text(held)));
        let host = Host {
            runtime: Handle::current(),
            time: Arc::clone(time),
        };
        Telemetry(angzarr_otel::Telemetry::told(&told.collect(), fs, host))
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
