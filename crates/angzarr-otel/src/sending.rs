//! The sending itself, from when the service has a name until the program stops.

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use angzarr_ports::Time;
use angzarr_ports::metrics::{self, Metrics, Unmeasured};
use angzarr_ports::trace::{self, Traces, Untraced};
use opentelemetry::KeyValue;
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider};
use opentelemetry_sdk::resource::TelemetryResourceDetector;
use opentelemetry_sdk::trace::{
    BatchConfig, BatchConfigBuilder, BatchSpanProcessor, IdGenerator as _, RandomIdGenerator,
    SdkTracerProvider, Span, SpanData, SpanProcessor,
};
use tokio::sync::mpsc;

use crate::settings::{NAME, Settings};
use crate::{Service, Telemetry};

impl Telemetry {
    /// Sends from here on, as `service` unless the variables name another, and says in the
    /// log that it does, and where to; and what cannot be used.
    // @spec MANAGE-MEASURE-007
    pub fn begin(self, service: Service<'_>) -> Sending {
        self.told_in_the_log();
        let resource = resource(service, &self.settings);
        let measures = self.measures.map(|(exporter, interval)| {
            let reader = PeriodicReader::builder(exporter).with_interval(interval);
            let provider = SdkMeterProvider::builder().with_resource(resource.clone());
            provider.with_reader(reader.build()).build()
        });
        let traces = self.traces.map(|steps| {
            let mut sends = BatchSpanProcessor::new(steps.exporter, batches(steps.delay));
            sends.set_resource(&resource);
            steps.later.begins(sends);
            steps.provider
        });
        Sending {
            metrics: match &measures {
                Some(provider) => Arc::new(metrics::OpenTelemetry::of(provider)),
                None => Arc::new(Unmeasured),
            },
            measures,
            traces,
            time: self.time,
        }
    }

    fn told_in_the_log(&self) {
        self.told_what_is_not_heeded();
        let measures = self.measures.as_ref().map(|(one, _)| one.place());
        let traces = self.traces.as_ref().map(|one| one.exporter.place());
        let sent = match (measures, traces) {
            (None, None) => return self.told_that_it_is_off(),
            (Some(both), Some(traces)) if both == traces => {
                format!("measures and traces are sent to {both}")
            }
            (Some(measures), Some(traces)) => {
                format!("measures are sent to {measures}, traces to {traces}")
            }
            (Some(measures), None) => format!("measures are sent to {measures}, no traces"),
            (None, Some(traces)) => format!("traces are sent to {traces}, no measures"),
        };
        tracing::info!("OpenTelemetry is on: {sent} (off: OTEL_SDK_DISABLED=true)");
    }

    fn told_what_is_not_heeded(&self) {
        for unusable in &self.settings.unusable {
            tracing::error!(
                why = unusable.told(),
                "OpenTelemetry: what this variable is for is not sent"
            );
        }
        if let Some(compressed) = &self.settings.compressed {
            tracing::warn!(why = compressed.told(), "OpenTelemetry: not compressed");
        }
    }

    fn told_that_it_is_off(&self) {
        let unusable = self.settings.unusable.is_empty();
        let why = self.settings.off.unwrap_or(match unusable {
            true => "OTEL_EXPORTER_OTLP_ENDPOINT is not set",
            false => "what is set cannot be used",
        });
        tracing::debug!("OpenTelemetry is built in and off: {why}");
    }
}

/// How the steps are sent together: as the standard has it unless something is set, but for
/// the `delay`. Each is given, or the SDK reads its variable itself, unchecked: a queue of
/// too many places ends the program.
fn batches(delay: Duration) -> BatchConfig {
    BatchConfigBuilder::default()
        .with_max_queue_size(2048)
        .with_max_export_batch_size(512)
        .with_scheduled_delay(delay)
        .build()
}

/// Who sends: `service`, new at each start, and over it what `settings` say.
fn resource(service: Service<'_>, settings: &Settings) -> Resource {
    let own = |name: &'static str, value: String| KeyValue::new(name, value);
    let started = RandomIdGenerator::default().new_trace_id().to_string();
    let version = service
        .version
        .map(|version| own("service.version", version.to_string()));
    let said = settings.attributes.iter();
    let said = said.map(|(name, value)| KeyValue::new(name.clone(), value.clone()));
    Resource::builder_empty()
        .with_detector(Box::new(TelemetryResourceDetector))
        .with_attributes([
            own(NAME, service.name.to_string()),
            own("service.instance.id", started),
        ])
        .with_attributes(version)
        .with_attributes(said)
        .build()
}

/// What sends the steps, once it is known who does: until then they are not kept.
#[derive(Clone, Debug, Default)]
pub(crate) struct Later(Arc<OnceLock<BatchSpanProcessor>>);

impl Later {
    fn begins(&self, sends: BatchSpanProcessor) {
        // Once: `begin` takes the only one there is.
        let _ = self.0.set(sends);
    }
}

impl SpanProcessor for Later {
    /// What sends them looks at a step only once it has ended.
    fn on_start(&self, _step: &mut Span, _within: &opentelemetry::Context) {}

    fn on_end(&self, step: SpanData) {
        if let Some(sends) = self.0.get() {
            sends.on_end(step);
        }
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.0.get().map_or(Ok(()), SpanProcessor::force_flush)
    }

    fn shutdown_with_timeout(&self, within: Duration) -> OTelSdkResult {
        let sends = self.0.get();
        sends.map_or(Ok(()), |sends| sends.shutdown_with_timeout(within))
    }
}

/// A program's measures and traces being sent.
pub struct Sending {
    metrics: Arc<dyn Metrics>,
    measures: Option<SdkMeterProvider>,
    traces: Option<SdkTracerProvider>,
    time: Arc<dyn Time>,
}

impl Sending {
    /// What the application measures through; nothing is measured where none are sent.
    pub fn metrics(&self) -> Arc<dyn Metrics> {
        Arc::clone(&self.metrics)
    }

    /// How the application reads the trace that a message brings, and hands it on: not at
    /// all where none are sent.
    pub fn traces(&self) -> Arc<dyn Traces> {
        match self.traces {
            Some(_) => Arc::new(trace::OpenTelemetry),
            None => Arc::new(Untraced),
        }
    }

    /// What is left is sent, for no longer than `within`; what is not received by then is
    /// lost. The application has stopped: what it still does is not sent.
    // @spec MANAGE-MEASURE-007
    pub async fn stop(self, within: Duration) {
        if self.measures.is_some() || self.traces.is_some() {
            tracing::info!("OpenTelemetry: the last is sent, for {within:?} at most");
        }
        let (ends, mut ended) = mpsc::unbounded_channel::<()>();
        // On threads of their own: each waits for one of the SDK's, which wait for the
        // runtime, and that may have no other thread than this one.
        if let Some(measures) = self.measures {
            let ends = ends.clone();
            std::thread::spawn(move || {
                // How it fared is told as it was sent.
                let _ = measures.shutdown_with_timeout(within);
                drop(ends);
            });
        }
        if let Some(traces) = self.traces {
            let ends = ends.clone();
            std::thread::spawn(move || {
                let _ = traces.shutdown_with_timeout(within);
                drop(ends);
            });
        }
        drop(ends);
        tokio::select! {
            biased;
            _ = ended.recv() => {}
            () = self.time.sleep(within) => {
                tracing::warn!(
                    "OpenTelemetry: the last measures and traces were not received in time, and are not waited for"
                );
            }
        }
    }
}
