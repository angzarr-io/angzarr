//! In place of what sends by OpenTelemetry, in a build without it: nothing is sent.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::Time;
use angzarr_embedded_host::file_system::Fs;
use tracing_subscriber::layer::Identity;

use crate::Change;

pub(super) struct Telemetry;

impl Telemetry {
    pub(super) fn told(
        _: &BTreeMap<OsString, OsString>,
        _: &dyn Fs,
        _: &Arc<dyn Time>,
    ) -> Telemetry {
        Telemetry
    }

    pub(super) fn layer(&self) -> Option<Identity> {
        None
    }

    pub(super) fn begin(self, _: &str) -> Sending {
        Sending
    }
}

pub(super) struct Sending;

impl Sending {
    pub(super) fn measured(&self) -> Change {
        Box::new(|app| app)
    }

    pub(super) async fn stop(self, _: Duration) {}
}
