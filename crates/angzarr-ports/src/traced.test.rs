//! [`Traced`]: what an application installs to have its traces, over OpenTelemetry's
//! exporter in memory: every step that has ended, as a tracing system is sent it. A
//! crate that opens steps or hands traces on includes this file in its tests.

#![allow(dead_code)]

use std::collections::BTreeMap;

use opentelemetry::trace::{SpanId, TraceId, TracerProvider};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SpanData};
use tracing::Dispatch;
use tracing_subscriber::layer::SubscriberExt;

/// See the module. Its [`dispatch`](Traced::dispatch) is the application's subscriber.
#[derive(Clone)]
pub struct Traced {
    exported: InMemorySpanExporter,
    /// Kept: its tracer ends with it.
    provider: SdkTracerProvider,
    subscriber: Dispatch,
}

/// One step, as it was exported.
#[derive(Clone, Debug, PartialEq)]
pub struct Step {
    pub name: String,
    pub trace: TraceId,
    pub id: SpanId,
    /// The step it stands under; none for the first of its trace.
    pub under: Option<SpanId>,
    /// The step that it goes on from is another process's, or was handed on as text.
    pub from_text: bool,
    /// The traces it is linked to.
    pub links: Vec<TraceId>,
    pub fields: BTreeMap<String, String>,
    pub took: std::time::Duration,
    /// What was logged in it, each with all its fields.
    pub said: Vec<String>,
}

impl Step {
    pub fn field(&self, name: &str) -> &str {
        self.fields.get(name).map_or("", String::as_str)
    }
}

impl Traced {
    pub fn new() -> Traced {
        let exported = InMemorySpanExporter::default();
        let exporter = exported.clone();
        let provider = SdkTracerProvider::builder().with_simple_exporter(exporter);
        let provider = provider.build();
        let layer = tracing_opentelemetry::layer().with_tracer(provider.tracer("test"));
        let layer = layer.with_location(false).with_threads(false);
        let subscriber = Dispatch::new(tracing_subscriber::registry().with(layer));
        Traced {
            exported,
            provider,
            subscriber,
        }
    }

    /// One for the whole process, as an application installs its own, from the first call
    /// on; it holds no step yet that an earlier caller had. What a thread of the
    /// store's own does with a step it is lent, as SQLite's does, comes out only so: a
    /// step whose last one under it ends where no subscriber is, is never sent.
    pub fn installed() -> Traced {
        static INSTALLED: std::sync::OnceLock<Traced> = std::sync::OnceLock::new();
        let installed = INSTALLED.get_or_init(|| {
            let traced = Traced::new();
            let first = tracing::dispatcher::set_global_default(traced.dispatch());
            first.expect("nobody else installs one for the process");
            traced
        });
        installed.exported.reset();
        installed.clone()
    }

    /// The application's subscriber.
    pub fn dispatch(&self) -> Dispatch {
        self.subscriber.clone()
    }

    /// Every step that has ended, in the order they did.
    pub fn steps(&self) -> Vec<Step> {
        let spans = self.exported.get_finished_spans().expect("the spans kept");
        spans.into_iter().map(step).collect()
    }

    /// The steps named `name`.
    pub fn named(&self, name: &str) -> Vec<Step> {
        let steps = self.steps().into_iter();
        steps.filter(|step| step.name == name).collect()
    }
}

fn step(span: SpanData) -> Step {
    let fields = span.attributes.into_iter();
    let said = (span.events.iter()).map(|event| format!("{} {:?}", event.name, event.attributes));
    let under = Some(span.parent_span_id).filter(|id| *id != SpanId::INVALID);
    Step {
        name: span.name.into_owned(),
        trace: span.span_context.trace_id(),
        id: span.span_context.span_id(),
        under,
        from_text: span.parent_span_is_remote,
        links: (span.links.iter())
            .map(|link| link.span_context.trace_id())
            .collect(),
        fields: fields
            .map(|one| (one.key.to_string(), one.value.to_string()))
            .collect(),
        took: span
            .end_time
            .duration_since(span.start_time)
            .unwrap_or_default(),
        said: said.collect(),
    }
}
