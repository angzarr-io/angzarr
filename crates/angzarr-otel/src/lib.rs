//! Sends a program's measures and traces by OpenTelemetry, to where the standard's
//! variables say ([MANAGE-MEASURE-007]). A program that is a host itself starts this: it
//! hands over its environment, its runtime, its time and its filesystem, puts the layer
//! into its listener and hands what [`Sending`] gives to its application. Of angzarr's
//! libraries angzarr-app alone takes it, for an application that asks for it.
//!
//! **Without an address nothing is sent**: no thread, no connection, and no name is looked
//! up. The standard would try `localhost`, where in most pods nobody is.
//!
//! | Variable | What | Unless it is set |
//! |---|---|---|
//! | `OTEL_EXPORTER_OTLP_ENDPOINT` | where to, as `http://collector:4317`; `https://` over gRPC alone | nothing is sent |
//! | `OTEL_EXPORTER_OTLP_HEADERS` | sent along; often a password | none |
//! | `OTEL_EXPORTER_OTLP_PROTOCOL` | `grpc` or `http/protobuf` | `grpc` |
//! | `OTEL_EXPORTER_OTLP_TIMEOUT` | how long one sending may take, in milliseconds | 10000 |
//! | `OTEL_EXPORTER_OTLP_COMPRESSION` | nothing is compressed: asked for, one warning says so | `none` |
//! | `OTEL_EXPORTER_OTLP_CERTIFICATE` | the file by which the collector's certificate is checked | the system's |
//! | `OTEL_METRIC_EXPORT_INTERVAL` | how often measures are collected, in milliseconds | 60000 |
//! | `OTEL_TRACES_SAMPLER`, `OTEL_TRACES_SAMPLER_ARG` | which traces are recorded | all, or as the sender decided |
//! | `OTEL_BSP_SCHEDULE_DELAY` | how long a step waits at most for others to be sent with it, in milliseconds | 5000 |
//! | `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES` | who sends | as the program says ([`Service`]) |
//! | `OTEL_TRACES_EXPORTER`, `OTEL_METRICS_EXPORTER` | `none`: that one is not sent; any other value changes nothing | |
//! | `OTEL_SDK_DISABLED` | `true`: nothing is sent | |
//!
//! No other is heeded, but `OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE`, which the
//! exporter reads itself. A time is a day at most.
//!
//! Each `OTEL_EXPORTER_OTLP_` one may be given for one of the two alone, with `TRACES_` or
//! `METRICS_` after that, and then holds for it.
//!
//! - **What is sent:** the measures, and the steps: `tracing`'s spans of `info` and above,
//!   with what they hold. Never a line of the log, which can quote a message.
//! - **Nobody waits for who receives.** Two threads of the SDK's send, on the host's
//!   runtime. What does not fit is dropped. While it fails, one warning says so, and one
//!   line that it is over; neither is an alert.
//! - **A value that cannot be used** keeps no program from starting: what it is for is not
//!   sent, and an error in the log names the variable, not the value.
//! - **Warning: the exporter reads the headers of the process's own environment too**, and
//!   sends them, whatever the host hands over ([`Telemetry::told`]). A host that is not to
//!   send a password of `OTEL_EXPORTER_OTLP_HEADERS` keeps it out of its environment.
//! - **No password is told**: of an address its scheme, host and port, of a header nothing.
//!
//! [MANAGE-MEASURE-007]: https://github.com/angzarr-io/angzarr-project/blob/main/docs/design/measures.md

mod error;
mod exporters;
mod sending;
mod settings;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::Time;
use file_system::Fs;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_otlp::{MetricExporter, SpanExporter};
use opentelemetry_sdk::trace::{SdkTracerProvider, SpanLimits};
use tokio::runtime::Handle;
use tracing::{Level, Metadata, Subscriber};
use tracing_subscriber::filter::{LevelFilter, filter_fn};
use tracing_subscriber::layer::Layer;
use tracing_subscriber::registry::LookupSpan;

use exporters::Exporter;
use sending::Later;
pub use sending::Sending;
use settings::{NAME, Settings, Signal};

/// The name of what records the steps.
const TRACER: &str = "angzarr";

/// What the host gives to send with.
pub struct Host {
    /// What the connections run on.
    pub runtime: Handle,
    /// What a stop is measured on. How often is sent, and how long one sending may take,
    /// the SDK measures itself.
    pub time: Arc<dyn Time>,
}

/// Who sends, unless the variables say otherwise.
#[derive(Clone, Copy, Debug)]
pub struct Service<'a> {
    /// `service.name`.
    pub name: &'a str,
    /// `service.version`, if it is known.
    pub version: Option<&'a str>,
}

/// What the variables say, ready to send, but nothing sent yet: a program that learns only
/// later what it is ([`Telemetry::begin`]) has its listener from its start.
pub struct Telemetry {
    measures: Option<(Exporter<MetricExporter>, Duration)>,
    traces: Option<Steps>,
    settings: Settings,
    time: Arc<dyn Time>,
}

/// The steps recorded, and what sends them once their service has a name.
struct Steps {
    exporter: Exporter<SpanExporter>,
    /// How long a step waits for more to go with it.
    delay: Duration,
    provider: SdkTracerProvider,
    later: Later,
}

impl Telemetry {
    /// As `told`, the environment, says, a certificate read on `fs`. It logs nothing yet,
    /// as the listener is not there before the layer. A value that is no UTF-8 is handed over
    /// as [`String::from_utf8_lossy`] has it, and is one that cannot be used.
    // @spec MANAGE-MEASURE-007
    pub fn told(told: &BTreeMap<String, String>, fs: &dyn Fs, host: Host) -> Telemetry {
        let mut settings = Settings::told(told, fs);
        let on = &host.runtime;
        let measures = settings.measures.take().and_then(|(to, interval)| {
            let made = exporters::of_measures(&to, on);
            let made = settings.used(made.map(Some))?;
            Some((Exporter::new(made, Signal::Measures, &to, on), interval))
        });
        let traces = settings.traces.take().and_then(|(to, recorded)| {
            let made = exporters::of_traces(&to, on);
            let made = settings.used(made.map(Some))?;
            let later = Later::default();
            let provider = SdkTracerProvider::builder()
                .with_sampler(recorded.sampler)
                .with_span_limits(SpanLimits::default())
                .with_span_processor(later.clone());
            Some(Steps {
                exporter: Exporter::new(made, Signal::Traces, &to, on),
                delay: recorded.delay,
                provider: provider.build(),
                later,
            })
        });
        Telemetry {
            measures,
            traces,
            settings,
            time: host.time,
        }
    }

    /// Whether it can begin before the program knows what it is: the variables name the
    /// service, or nothing is sent.
    pub fn is_named(&self) -> bool {
        let sends = self.measures.is_some() || self.traces.is_some();
        !sends || self.settings.attributes.contains_key(NAME)
    }

    /// The layer that hears of the steps, for the program's one listener; none where no
    /// traces are sent. A step that ends before [`Telemetry::begin`] is not sent.
    pub fn layer<S>(&self) -> Option<impl Layer<S> + use<S>>
    where
        S: Subscriber + for<'a> LookupSpan<'a>,
    {
        let tracer = self.traces.as_ref()?.provider.tracer(TRACER);
        let is_step = |of: &Metadata<'_>| of.is_span() && *of.level() <= Level::INFO;
        let steps = filter_fn(is_step).with_max_level_hint(LevelFilter::INFO);
        // A step's place in the source is a path of whoever built the program.
        let layer = tracing_opentelemetry::layer().with_location(false);
        let layer = layer.with_tracer(tracer);
        Some(layer.with_filter(steps))
    }
}
