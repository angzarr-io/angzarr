//! What sends: the SDK's exporters, made as the variables say, and around each what tells
//! the log how it fares. The SDK runs them on threads of its own, which know no runtime:
//! their connections and waits are the host's.

use std::fmt::{self, Display};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use opentelemetry_otlp::{
    Compression, MetricExporter, Protocol, SpanExporter, WithExportConfig, WithHttpConfig,
    WithTonicConfig,
};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::error::{OTelSdkError, OTelSdkResult};
use opentelemetry_sdk::metrics::Temporality;
use opentelemetry_sdk::metrics::data::ResourceMetrics;
use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
use opentelemetry_sdk::trace::SpanData;
use tokio::runtime::Handle;
use tokio::sync::watch;
use tonic::transport::{Certificate, ClientTlsConfig};

use crate::error::{Takes, Unusable};
use crate::settings::{Signal, To, unusable};

/// The exporter of measures to `to`, its connection on `runtime`.
pub(crate) fn of_measures(to: &To, runtime: &Handle) -> Result<MetricExporter, Unusable> {
    let _on = runtime.enter();
    let exporter = MetricExporter::builder();
    let made = match to.over_http {
        true => over_http(exporter.with_http(), to).build(),
        false => over_grpc(exporter.with_tonic(), to).build(),
    };
    // Why quotes the address.
    made.map_err(|_| to.refused())
}

/// The exporter of traces, as of [`of_measures`].
pub(crate) fn of_traces(to: &To, runtime: &Handle) -> Result<SpanExporter, Unusable> {
    let _on = runtime.enter();
    let exporter = SpanExporter::builder();
    let made = match to.over_http {
        true => over_http(exporter.with_http(), to).build(),
        false => over_grpc(exporter.with_tonic(), to).build(),
    };
    made.map_err(|_| to.refused())
}

impl To {
    /// That nothing can be sent there.
    fn refused(&self) -> Unusable {
        match &self.certificate {
            Some((variable, _)) => unusable(variable, Takes::Certificate),
            None => unusable(&self.said_by, Takes::Address),
        }
    }
}

fn over_http<B: WithExportConfig + WithHttpConfig>(builder: B, to: &To) -> B {
    let headers = to.headers.iter().filter_map(|(name, value)| {
        let value = value.to_str().ok()?;
        Some((name.to_string(), value.to_string()))
    });
    let builder = builder
        .with_protocol(Protocol::HttpBinary)
        .with_endpoint(&to.address)
        .with_timeout(to.within)
        .with_headers(headers.collect());
    match to.zipped {
        true => builder.with_compression(Compression::Gzip),
        false => builder,
    }
}

fn over_grpc<B: WithExportConfig + WithTonicConfig>(builder: B, to: &To) -> B {
    let headers = to.headers.clone();
    // Not as metadata, beside which the exporter would send those of the environment again.
    let with_headers = move |mut request: tonic::Request<()>| {
        for (name, value) in &headers {
            request.metadata_mut().insert(name.clone(), value.clone());
        }
        Ok(request)
    };
    let builder = builder
        .with_endpoint(&to.address)
        .with_timeout(to.within)
        .with_interceptor(with_headers);
    let builder = match to.zipped {
        true => builder.with_compression(Compression::Gzip),
        false => builder,
    };
    let trusted = match &to.certificate {
        _ if !to.is_encrypted => return builder,
        Some((_, pem)) => ClientTlsConfig::new().ca_certificate(Certificate::from_pem(pem)),
        None => ClientTlsConfig::new().with_native_roots(),
    };
    builder.with_tls_config(trusted)
}

/// `inner`, on the host's runtime, until the program's stop has no time left.
#[derive(Debug)]
pub(crate) struct Exporter<E> {
    inner: E,
    runtime: Handle,
    is_over: watch::Receiver<bool>,
    fares: Fares,
}

impl<E> Exporter<E> {
    /// `inner`, which sends `signal` to `to`.
    pub(crate) fn new(
        inner: E,
        signal: Signal,
        to: &To,
        (runtime, is_over): (&Handle, &watch::Receiver<bool>),
    ) -> Exporter<E> {
        Exporter {
            inner,
            runtime: runtime.clone(),
            is_over: is_over.clone(),
            fares: Fares {
                signal,
                place: to.place.clone(),
                fails: AtomicBool::new(false),
            },
        }
    }

    /// Where it sends, as it may be told.
    pub(crate) fn place(&self) -> &str {
        &self.fares.place
    }

    async fn sent(&self, sending: impl Future<Output = OTelSdkResult> + Send) -> OTelSdkResult {
        let mut is_over = self.is_over.clone();
        let mut sending = pin!(sending);
        let sent = std::future::poll_fn(|cx| {
            let _on = self.runtime.enter();
            sending.as_mut().poll(cx)
        });
        tokio::select! {
            biased;
            // Its sender is gone only with the program.
            _ = is_over.wait_for(|over| *over) => Err(OTelSdkError::Timeout(Duration::ZERO)),
            sent = sent => {
                self.fares.told(&sent);
                sent
            }
        }
    }
}

impl opentelemetry_sdk::trace::SpanExporter for Exporter<SpanExporter> {
    async fn export(&self, batch: Vec<SpanData>) -> OTelSdkResult {
        self.sent(self.inner.export(batch)).await
    }

    fn shutdown_with_timeout(&self, within: Duration) -> OTelSdkResult {
        self.inner.shutdown_with_timeout(within)
    }

    fn set_resource(&mut self, resource: &Resource) {
        self.inner.set_resource(resource);
    }
}

impl PushMetricExporter for Exporter<MetricExporter> {
    async fn export(&self, measures: &ResourceMetrics) -> OTelSdkResult {
        self.sent(self.inner.export(measures)).await
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.inner.force_flush()
    }

    fn shutdown_with_timeout(&self, within: Duration) -> OTelSdkResult {
        self.inner.shutdown_with_timeout(within)
    }

    fn temporality(&self) -> Temporality {
        self.inner.temporality()
    }
}

/// How the sending of one signal fares, told as that changes: a collector that is away for
/// a day is one line, and no alert, for nothing of the program's work is lost with it.
#[derive(Debug)]
struct Fares {
    signal: Signal,
    place: String,
    fails: AtomicBool,
}

impl Fares {
    fn told(&self, sent: &OTelSdkResult) {
        let place = self.place.as_str();
        let signal = self.signal;
        match sent {
            Ok(()) if self.fails.swap(false, Ordering::Relaxed) => {
                tracing::info!(to = place, "OpenTelemetry: {signal} are received again");
            }
            // It says a code, or that there is no connection: neither the address nor what
            // the collector answers.
            Err(why) if !self.fails.swap(true, Ordering::Relaxed) => tracing::warn!(
                to = place,
                %why,
                "OpenTelemetry: {signal} are not received, and are sent again: what does not fit is lost"
            ),
            _ => {}
        }
    }
}

impl Display for Signal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Signal::Measures => "measures",
            Signal::Traces => "traces",
        })
    }
}
