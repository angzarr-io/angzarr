//! The tracing port: how a step's place in a [trace] is read, handed on and
//! gone on from. A step itself is a `tracing` span, which whatever subscriber
//! the application installs hears of, and which costs next to nothing where none is.
//!
//! What a span does not know is its place in a trace that comes from outside its
//! thread: from the caller in another process, or from the commit whose event a
//! handler is given. That place is a [`TraceContext`], the text of [W3C Trace
//! Context]'s two headers. It goes beside a message and is never saved: it is in no
//! event and no row of a store.
//!
//! | | |
//! |---|---|
//! | [`Traces`] | the port: the present step as text, and a step that goes on from one |
//! | [`Untraced`] | the default: no text is made, and none gone on from |
//! | `OpenTelemetry` (feature `opentelemetry-trace`) | over `tracing-opentelemetry`: the application's subscriber has its layer, on the application's tracer; no SDK, no exporter |
//! | [`Causes`] | the traces that a stream's events came in, held for as long as they wait |
//! | [`brought`], [`within`], [`taken`] | a trace carried across the calls and the tasks of one process |
//!
//! [trace]: https://github.com/angzarr-io/angzarr/blob/main/docs/prior-art.md#opentelemetry
//! [W3C Trace Context]: https://github.com/angzarr-io/angzarr/blob/main/docs/prior-art.md#trace-context

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use tracing::Span;

/// The header, of a gRPC call or a broker's message, that names a trace and the
/// step in it that led here.
pub const TRACEPARENT: &str = "traceparent";
/// The header beside it, with what tracing systems add for themselves.
pub const TRACESTATE: &str = "tracestate";

// ------------------------------------------- the fields that a step is found by

/// The correlation id; an event's own, whichever trace its step stands in.
/// OpenTelemetry's name.
pub const CORRELATION_ID: &str = "messaging.message.conversation_id";
/// The id of the command or fact, in its own step and in those under it that handle
/// no event. OpenTelemetry's name.
pub const MESSAGE_ID: &str = "messaging.message.id";
/// The id of the command or fact that recorded the event.
pub const CAUSE_ID: &str = "angzarr.event.cause.id";
/// The aggregate.
pub const AGGREGATE: &str = "angzarr.aggregate";
/// The root, as text. Never anything personal: it is in every trace.
pub const ROOT: &str = "angzarr.root";
/// The event's sequence, or the first where a step loads or writes several.
pub const SEQUENCE: &str = "angzarr.event.sequence";
/// The last of several.
pub const LAST_SEQUENCE: &str = "angzarr.event.last_sequence";
/// How many events a step loaded or wrote.
pub const EVENTS: &str = "angzarr.event.count";
/// The full type name of the command, fact or event.
pub const MESSAGE_TYPE: &str = "angzarr.message.type";
/// The handler's name.
pub const HANDLER: &str = "angzarr.handler.name";
/// Its kind.
pub const HANDLER_KIND: &str = "angzarr.handler.kind";
/// Which run of the business logic, or which try of an event, from 1.
pub const ATTEMPT: &str = "angzarr.attempt";
/// What an operator, or a timer in his place, had done.
pub const ACT: &str = "angzarr.act";
/// How the step ended, where it is not an error that says so.
pub const OUTCOME: &str = "angzarr.outcome";
/// The code of the failure, or the type of the refusal. Never its text, which can
/// quote what a message says. OpenTelemetry's name.
pub const ERROR_TYPE: &str = "error.type";
/// Whether the step failed, as `tracing-opentelemetry` reads it: a tracing system marks
/// one that did.
pub const STATUS: &str = "otel.status_code";

/// The [`OUTCOME`] of a step that failed.
pub const FAILED: &str = "failed";

/// `step` failed, for `why`: a code, never a text. It has the fields [`OUTCOME`],
/// [`ERROR_TYPE`] and [`STATUS`].
pub fn failed(step: &Span, why: &str) {
    step.record(OUTCOME, FAILED);
    step.record(ERROR_TYPE, why);
    step.record(STATUS, "ERROR");
}

/// A place in a trace, as the two headers have it, unchanged. It is what somebody
/// else said: one that is not valid counts as none, and only a [`Traces`] judges it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TraceContext {
    /// [`TRACEPARENT`]'s value.
    pub traceparent: String,
    /// [`TRACESTATE`]'s value; empty where there is none.
    pub tracestate: String,
}

impl TraceContext {
    /// The place that the headers name, each read by `header`; none without a
    /// [`TRACEPARENT`].
    pub fn of_headers<'h>(header: impl Fn(&'static str) -> Option<&'h str>) -> Option<Self> {
        let traceparent = header(TRACEPARENT)?.to_string();
        let tracestate = header(TRACESTATE).unwrap_or_default().to_string();
        Some(TraceContext {
            traceparent,
            tracestate,
        })
    }

    /// The headers that say it, by name.
    pub fn headers(&self) -> impl Iterator<Item = (&'static str, &str)> {
        let both = [
            (TRACEPARENT, self.traceparent.as_str()),
            (TRACESTATE, self.tracestate.as_str()),
        ];
        both.into_iter().filter(|(_, value)| !value.is_empty())
    }
}

/// How a trace is read from a message and written to one: what the application
/// supplies beside its subscriber. Called on the task that does the work, so none of
/// it waits.
pub trait Traces: Send + Sync {
    /// The present step's place in its trace, to go beside what it sends; none
    /// where there is no step, or none that is traced.
    fn present(&self) -> Option<TraceContext>;

    /// `step`, new and not entered yet, goes on from `from`: it stands in that
    /// trace, under that step. One that is not valid leaves it as it was, the first
    /// of a trace of its own.
    fn go_on(&self, step: &Span, from: &TraceContext);

    /// `step` begins a trace of its own, and names `to` as what started it.
    fn link(&self, step: &Span, to: &TraceContext);

    /// Whether any of the others does anything. If not, no trace that a message
    /// brings is kept for what waits.
    fn is_on(&self) -> bool {
        true
    }
}

/// Nothing is read from a message and nothing written to one: a step is known to
/// this process's subscriber alone, if there is one.
#[derive(Clone, Copy, Debug, Default)]
pub struct Untraced;

impl Traces for Untraced {
    fn present(&self) -> Option<TraceContext> {
        None
    }

    fn go_on(&self, _step: &Span, _from: &TraceContext) {}

    fn link(&self, _step: &Span, _to: &TraceContext) {}

    fn is_on(&self) -> bool {
        false
    }
}

/// The commits whose traces are kept for one stream. The events of those after them
/// have none known.
const KEPT: usize = 64;

/// The traces that the events of one stream came in, by the head that each commit
/// left. An event stands in the first commit's that goes past it: its own, and for
/// one that nobody brought, that of the first which showed it to be missing. Past a
/// limit, its own is not kept: it then stands in an empty one, which is no valid place,
/// so that its step begins a trace of its own, and never in another commit's.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Causes {
    by_head: BTreeMap<u64, Arc<TraceContext>>,
}

impl Causes {
    /// The events up to `head` came in `trace`.
    pub fn told(&mut self, head: u64, trace: Arc<TraceContext>) {
        self.by_head.insert(head, trace);
        if self.by_head.len() <= KEPT {
            return;
        }
        // One entry, the last, stands for all that are not kept.
        let end = self.by_head.pop_last().map_or(head, |(end, _)| end);
        if self.by_head.len() > KEPT {
            self.by_head.pop_last();
        }
        self.by_head.insert(end, Arc::default());
    }

    /// `others` too, of what came after the events up to `head`, which were told of: one
    /// of those that came in no trace was not missed, so it stands in an empty one, and
    /// not in that of what came after it.
    pub fn add_after(&mut self, head: u64, others: &Causes) {
        let untraced = head > 0 && self.of(head - 1).is_none();
        if untraced && !others.is_empty() {
            self.told(head, Arc::default());
        }
        self.add(others);
    }

    /// `others` too.
    pub fn add(&mut self, others: &Causes) {
        for (head, trace) in &others.by_head {
            self.told(*head, Arc::clone(trace));
        }
    }

    /// The trace of the event at `sequence`, if it was told of: an empty one where its own
    /// is not kept.
    pub fn of(&self, sequence: u64) -> Option<&Arc<TraceContext>> {
        self.past(sequence).map(|(_, trace)| trace)
    }

    /// Where the events end that stand in one trace with the one at `sequence`.
    pub fn end_of(&self, sequence: u64) -> Option<u64> {
        self.past(sequence).map(|(head, _)| *head)
    }

    fn past(&self, sequence: u64) -> Option<(&u64, &Arc<TraceContext>)> {
        self.by_head.range(sequence.saturating_add(1)..).next()
    }

    /// Nobody asks for an event before `position` any more.
    pub fn passed(&mut self, position: u64) {
        if !self.by_head.is_empty() {
            self.by_head = self.by_head.split_off(&position.saturating_add(1));
        }
    }

    /// Whether no trace is kept.
    pub fn is_empty(&self) -> bool {
        self.by_head.is_empty()
    }
}

thread_local! {
    static BROUGHT: RefCell<Option<Arc<TraceContext>>> = const { RefCell::new(None) };
}

/// `call`, made by a message that brought `trace`: the first step in it takes that
/// ([`taken`]) and goes on from it.
pub fn brought<F: Future + Unpin>(trace: Option<Arc<TraceContext>>, call: F) -> Brought<F> {
    Brought { trace, call }
}

/// `work`, done now for what brought `trace`, as of [`brought`].
pub fn within<T>(trace: Option<Arc<TraceContext>>, work: impl FnOnce() -> T) -> T {
    let _outer = Outer(BROUGHT.replace(trace));
    work()
}

/// What this thread was at before, back in its place once this is dropped, by a panic
/// too.
struct Outer(Option<Arc<TraceContext>>);

impl Drop for Outer {
    fn drop(&mut self) {
        BROUGHT.set(self.0.take());
    }
}

/// The trace that the message brought which this call was made by, if one did and no
/// step has taken it.
pub fn taken() -> Option<Arc<TraceContext>> {
    BROUGHT.with(|brought| brought.borrow_mut().take())
}

/// See [`brought`].
pub struct Brought<F> {
    trace: Option<Arc<TraceContext>>,
    call: F,
}

impl<F: Future + Unpin> Future for Brought<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let this = &mut *self;
        // Another call may be polled on this thread before the next poll of this one.
        let (polled, left) = within(this.trace.take(), || {
            (Pin::new(&mut this.call).poll(cx), taken())
        });
        this.trace = left;
        polled
    }
}

#[cfg(feature = "opentelemetry-trace")]
pub use otel::OpenTelemetry;

#[cfg(feature = "opentelemetry-trace")]
mod otel {
    use std::str::FromStr;

    use opentelemetry::trace::{
        SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState,
    };
    use opentelemetry::Context;
    use tracing::Span;
    use tracing_opentelemetry::OpenTelemetrySpanExt;

    use super::{TraceContext, Traces};

    /// [`Traces`] for an application whose subscriber has `tracing-opentelemetry`'s
    /// layer: the trace is the one that layer makes of the steps.
    #[derive(Clone, Copy, Debug, Default)]
    pub struct OpenTelemetry;

    impl Traces for OpenTelemetry {
        fn present(&self) -> Option<TraceContext> {
            let context = Span::current().context();
            let place = context.span().span_context().clone();
            place.is_valid().then(|| TraceContext {
                traceparent: format!(
                    "00-{}-{}-{:02x}",
                    place.trace_id(),
                    place.span_id(),
                    place.trace_flags() & TraceFlags::SAMPLED
                ),
                tracestate: place.trace_state().header(),
            })
        }

        fn go_on(&self, step: &Span, from: &TraceContext) {
            if let Some(place) = place(from) {
                // Refused only of a step that has begun, which the port excludes.
                let _ = step.set_parent(Context::new().with_remote_span_context(place));
            }
        }

        fn link(&self, step: &Span, to: &TraceContext) {
            if let Some(place) = place(to) {
                step.add_link(place);
            }
        }
    }

    /// Where `text` says, if it is valid. A later version of the form may say more
    /// behind what is read here; version 00 may not, and ff is none.
    fn place(text: &TraceContext) -> Option<SpanContext> {
        let mut parts = text.traceparent.split('-');
        let version = hex(parts.next()?, 2)?;
        let trace = hex(parts.next()?, 32)?;
        let step = hex(parts.next()?, 16)?;
        let flags = u8::from_str_radix(hex(parts.next()?, 2)?, 16).ok()?;
        let more = parts.next().is_some();
        if version == "ff" || (version == "00" && more) {
            return None;
        }
        let place = SpanContext::new(
            TraceId::from_hex(trace).ok()?,
            SpanId::from_hex(step).ok()?,
            TraceFlags::new(flags) & TraceFlags::SAMPLED,
            true,
            // What does not parse is left out, and the trace gone on with.
            TraceState::from_str(&text.tracestate).unwrap_or_default(),
        );
        place.is_valid().then_some(place)
    }

    /// `text`, if it is `length` digits as the form writes them, in lower case.
    fn hex(text: &str, length: usize) -> Option<&str> {
        let digit = |byte: u8| matches!(byte, b'0'..=b'9' | b'a'..=b'f');
        (text.len() == length && text.bytes().all(digit)).then_some(text)
    }
}

// Not in the browser build: the tests' SDK is not there (Cargo.toml).
#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "trace.test.rs"]
mod tests;
