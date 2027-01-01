//! The steps of a request, as the platform's listener is told of them: each is a
//! [`tracing`] span under the target [`STEP`], which begins and ends with the work it
//! names. Nobody listening, none is made.
//!
//! | Step | Stands under | Says beside what one searches by |
//! |---|---|---|
//! | `command`, `fact`: one handled by this runtime | whoever sent it | [`OUTCOME`], as the log's |
//! | `send`: a handler's message, or any message to a coordinator elsewhere | the `event`, or whoever sent it | [`OUTCOME`] |
//! | `load`: the stream's history | the command | [`EVENTS`] read after a snapshot, and which |
//! | `decide`: one run of the business logic | the command | [`ATTEMPT`], and [`OUTCOME`]: accepted, refused or failed |
//! | `write`: to the store | the command | [`EVENTS`] and which; [`OUTCOME`]: written, overtaken or failed |
//! | `event`: one try of one event at one handler | the command that recorded it | [`HANDLER`], [`HANDLER_KIND`], [`ATTEMPT`], and [`OUTCOME`]: handled or failed |
//! | `load_missed`: what the handler missed | the `event` | [`EVENTS`], and which |
//! | `verdict`, `act`: a reactor's | the `event` | [`OUTCOME`]: deliver, skip or failed; done or failed |
//! | `operator`: an act of his | whoever asked | [`ACT`] |
//!
//! A read that another program asks of this one is no step here: at the handler that missed
//! an event, there, it is the `load_missed`. The publisher to a broker is no step either:
//! an event goes out with the trace of the command that recorded it, and the `event` of a
//! handler in another program stands under that command. A copy of a reactor that finds
//! another at work on an event ([`starts`](crate::starts)) opens none.
//!
//! What one searches by is in the fields of [`angzarr_ports::trace`]. A step that
//! failed or was refused has [`ERROR_TYPE`] too, a code or a type and **never a text**:
//! of a code that stands for several causes, the cause's (`error::told_as`). What a
//! message says is in none. The log's lines, which can hold another party's
//! text, stand outside every step for that ([`log`](crate::log)).
//!
//! The type of a command or fact is one that the application declares, else
//! [`UNDECLARED`]: what a sender makes up is in no step and no measure.
//!
//! A run of the business logic that another write overtook is known by the `write`
//! after it, and by the next `decide`, whose [`ATTEMPT`] is one more: it had ended
//! before anybody knew.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use angzarr_bus::event_hub::{Missed, StreamKey};
use angzarr_ports::metrics::{Outcome, AWAY, UNDECLARED};
pub(crate) use angzarr_ports::trace::FAILED;
use angzarr_ports::trace::{
    self, brought, TraceContext, Traces, ACT, AGGREGATE, ATTEMPT, CAUSE_ID, CORRELATION_ID,
    ERROR_TYPE, EVENTS, HANDLER, HANDLER_KIND, LAST_SEQUENCE, MESSAGE_ID, MESSAGE_TYPE, OUTCOME,
    ROOT, SEQUENCE, STATUS,
};
use angzarr_ports::{StoreError, StoredInstant as _};
use angzarr_proto::v1::{event_meta, ComponentKind, Cover, EventBook, EventMeta, EventPage, Uuid};
use angzarr_proto::CodedError;
use tracing::field::{display, Empty};
use tracing::{info_span, Instrument as _, Span};

use super::attempt::Ended;
use super::check::{Arm, Identified};
use super::coordinator::{Contextual, Deduplicated};
use super::error::{coded_told_as, told_as, Failure, KernelError};
use super::failures::EventAt;
use super::handle::Kernel;
use super::payload::type_name;
use super::route::Rejected;

/// The target of every step.
pub const STEP: &str = "angzarr::step";

/// A step of `$input`, a command or a fact whose type is told as `$kind`, under
/// `$parent`, with the fields `$more`.
macro_rules! of_input {
    ($name:literal, ($input:expr, $kind:expr, $parent:expr) $(, $more:ident = $value:expr)* $(,)?) => {
        info_span!(
            target: STEP,
            parent: $parent,
            $name,
            { CORRELATION_ID } = %$input.correlation_id(),
            { MESSAGE_ID } = %$input.command_id(),
            { AGGREGATE } = $input.aggregate(),
            { ROOT } = %$input.root(),
            { MESSAGE_TYPE } = $kind,
            { OUTCOME } = Empty,
            { ERROR_TYPE } = Empty,
            { STATUS } = Empty,
            $({ $more } = $value,)*
        )
    };
}

/// The type of `input` as a step and a measure have it: only one that the application
/// declares. Any other is a text that its sender made up ([`UNDECLARED`]), and so is one
/// for a coordinator elsewhere, which alone knows, as far as is known here.
fn kind<'a>(kernel: &Kernel, input: &'a Identified) -> &'a str {
    let kind = type_name(&input.payload().type_url);
    match kernel.registry().catalog().knows(input.aggregate(), kind) {
        true => kind,
        false => UNDECLARED,
    }
}

/// The step of `input`, handled here: it goes on from the trace that `input` came in,
/// if any, else stands under the present step.
fn arrived(traces: &dyn Traces, input: &Identified, kind: &str) -> Span {
    let step = match input.arm() {
        Arm::Command => of_input!("command", (input, kind, present_id())),
        Arm::Fact => of_input!("fact", (input, kind, present_id())),
    };
    gone_on(traces, step)
}

/// The step of `input`, a caller's, sent on to a coordinator elsewhere.
fn forwarding(traces: &dyn Traces, input: &Identified, kind: &str) -> Span {
    gone_on(traces, of_input!("send", (input, kind, present_id())))
}

/// The step of `input`, sent by a handler here: its type is one of the application's.
pub(crate) fn sending(traces: &dyn Traces, input: &Identified) -> Span {
    let (sender, kind) = (input.component(), type_name(&input.payload().type_url));
    let step = of_input!("send", (input, kind, present_id()), HANDLER = sender);
    gone_on(traces, step)
}

fn present_id() -> Option<tracing::Id> {
    Span::current().id()
}

pub(crate) fn loading(kernel: &Kernel, input: &Identified) -> Span {
    of_input!(
        "load",
        (input, kind(kernel, input), present_id()),
        SEQUENCE = Empty,
        LAST_SEQUENCE = Empty,
        EVENTS = Empty
    )
}

/// The step of `input`'s business logic, its run `run`, from 1. Where traces are handed
/// on it stands under the present step as text alone, and does not hold it open: logic
/// that blocks its thread past its limit ([`watched`](crate::watched)) ends long after
/// the command is answered, or never.
pub(crate) fn deciding(kernel: &Kernel, input: &Identified, run: u32) -> Span {
    let traces = &**kernel.settings().traced_by();
    let from = traces.present();
    let parent = from.is_none().then(present_id).flatten();
    let step = of_input!(
        "decide",
        (input, kind(kernel, input), parent),
        ATTEMPT = run
    );
    if let Some(from) = from.filter(|_| !step.is_disabled()) {
        traces.go_on(&step, &from);
    }
    step
}

/// The step of the write of `pages`, all of one cause, to `stream`.
pub(crate) fn writing(stream: &Cover, pages: &[EventPage]) -> Span {
    let step = info_span!(
        target: STEP,
        "write",
        { AGGREGATE } = stream.aggregate,
        { ROOT } = stream.root.as_ref().map(display),
        { CORRELATION_ID } = Empty,
        { MESSAGE_ID } = Empty,
        { SEQUENCE } = Empty,
        { LAST_SEQUENCE } = Empty,
        { EVENTS } = Empty,
        { OUTCOME } = Empty,
        { ERROR_TYPE } = Empty,
        { STATUS } = Empty,
    );
    these(&step, pages);
    let meta = pages.first().and_then(|page| page.meta.as_ref());
    if let Some(meta) = meta.filter(|_| !step.is_disabled()) {
        step.record(CORRELATION_ID, meta.correlation_id.as_ref().map(display));
        step.record(MESSAGE_ID, cause(meta).map(display));
    }
    step
}

/// What `step` ended with, `answer`, the store's.
pub(crate) fn written<T>(step: &Span, answer: Result<T, StoreError>) -> Result<T, StoreError> {
    match &answer {
        Ok(_) => ended(step, "written", None),
        Err(error) => {
            let overtaken = matches!(error.first(), StoreError::Conflict { .. });
            let outcome = if overtaken { "overtaken" } else { FAILED };
            ended(step, outcome, Some(error.cause_code()));
        }
    }
    answer
}

/// `step` loads or writes `pages`.
pub(crate) fn these(step: &Span, pages: &[EventPage]) {
    if step.is_disabled() {
        return;
    }
    step.record(EVENTS, pages.len());
    if let (Some(first), Some(last)) = (pages.first(), pages.last()) {
        step.record(SEQUENCE, first.plain_sequence());
        step.record(LAST_SEQUENCE, last.plain_sequence());
    }
}

/// `step`, of a loading, ends with what was `loaded`, given back.
pub(crate) fn loaded(
    step: Span,
    loaded: Result<Deduplicated<Contextual>, Failure<Rejected>>,
) -> Result<Deduplicated<Contextual>, Failure<Rejected>> {
    match &loaded {
        Ok(Deduplicated::Novel(contextual)) => these(&step, &contextual.pages),
        Err(Failure::Kernel(KernelError::Store(error))) => {
            ended(&step, FAILED, Some(error.cause_code()));
        }
        // That the command is known, or stale, is its own end.
        Ok(Deduplicated::Duplicate { .. }) | Err(_) => {}
    }
    loaded
}

/// `step`, of a run of the business logic, ends as it `became`.
pub(crate) fn decided(step: Span, (outcome, why): &(&'static str, Option<String>)) {
    ended(&step, outcome, why.as_deref());
}

/// One command or fact under way, handled here or sent to a coordinator elsewhere: its
/// step, and, handled here, its measure.
pub(crate) struct Arriving<'a> {
    kernel: &'a Kernel,
    input: &'a Identified,
    /// Its type, as it is told ([`kind`]).
    kind: &'a str,
    step: Span,
    /// By [`angzarr_ports::Time::steady`].
    began: Duration,
    here: bool,
}

impl<'a> Arriving<'a> {
    pub(crate) fn of(kernel: &'a Kernel, input: &'a Identified) -> Arriving<'a> {
        let traces = &**kernel.settings().traced_by();
        let here = !kernel.registry().catalog().is_remote(input.aggregate());
        let kind = kind(kernel, input);
        Arriving {
            kernel,
            input,
            step: match here {
                true => arrived(traces, input, kind),
                false => forwarding(traces, input, kind),
            },
            kind,
            began: kernel.time().steady(),
            here,
        }
    }

    pub(crate) fn step(&self) -> Span {
        self.step.clone()
    }

    /// It is answered: what became of it was `became`.
    pub(crate) fn answered(self, became: &(&'static str, Option<String>)) {
        let (outcome, why) = became;
        ended(&self.step, outcome, why.as_deref());
        if self.here {
            let took = self.kernel.time().steady().saturating_sub(self.began);
            let aggregate = self.input.aggregate();
            // What was refused has not failed: its measure has no cause.
            let why = why.as_deref().filter(|_| *outcome == FAILED);
            (self.kernel.measured_by()).message_took(aggregate, self.kind, (outcome, why), took);
        }
    }
}

/// A try of `input` crashed as `why` says, was caught, and is made again: measured beside
/// the message's own end, which a later try may make a good one.
// @spec MANAGE-ALERT-001
pub(crate) fn caught(kernel: &Kernel, input: &Identified, why: &str, began: Duration) {
    let aggregate = input.aggregate();
    if kernel.registry().catalog().is_remote(aggregate) {
        return;
    }
    let took = kernel.time().steady().saturating_sub(began);
    let kind = kind(kernel, input);
    (kernel.measured_by()).message_took(aggregate, kind, (TRIED, Some(why)), took);
}

/// `step` ends as `outcome` says, for `why`: a code or a type. One that failed is marked.
pub(crate) fn ended(step: &Span, outcome: &str, why: Option<&str>) {
    step.record(OUTCOME, outcome);
    if let Some(why) = why {
        step.record(ERROR_TYPE, why);
    }
    if outcome == FAILED {
        step.record(STATUS, "ERROR");
    }
}

/// Of a try of a command or a fact that crashed, was caught, and is made again.
const TRIED: &str = "tried";

/// Of an event that its handler is through with.
const HANDLED: &str = "handled";

/// `step`, made to go on from the trace that the present call came in, if any.
fn gone_on(traces: &dyn Traces, step: Span) -> Span {
    if let Some(from) = trace::taken() {
        if !step.is_disabled() {
            traces.go_on(&step, &from);
        }
    }
    step
}

/// The present step's place, to go beside what it sends.
pub(crate) fn present(traces: &dyn Traces) -> Option<Arc<TraceContext>> {
    traces.present().map(Arc::new)
}

/// What `call` answers, made with the present step's place beside it.
pub(crate) async fn sent<F: Future>(traces: &dyn Traces, call: F) -> F::Output {
    brought(present(traces), pin!(call)).await
}

/// The step of the operator's act `act`: under whoever asked.
pub(crate) fn acting(traces: &dyn Traces, act: &'static str) -> Span {
    let step = info_span!(target: STEP, "operator", { ACT } = act);
    gone_on(traces, step)
}

/// The step of `act` on what `handler` is owed of `stream`: the first of a trace of its
/// own, linked to `asked`, the step of whoever had it done, if anybody had.
pub(crate) fn apart(
    traces: &dyn Traces,
    act: &'static str,
    (handler, stream): (&str, &Cover),
    asked: Option<&TraceContext>,
) -> Span {
    let step = info_span!(
        target: STEP,
        parent: None,
        "operator",
        { ACT } = act,
        { HANDLER } = handler,
        { AGGREGATE } = stream.aggregate,
        { ROOT } = stream.root.as_ref().map(display),
    );
    if let Some(asked) = asked.filter(|_| !step.is_disabled()) {
        traces.link(&step, asked);
    }
    step
}

/// An event as a handler is at it: its stream, its page, and the trace it is handled
/// in.
#[derive(Clone, Copy)]
pub(crate) struct Given<'a> {
    pub(crate) stream: &'a Cover,
    pub(crate) page: &'a EventPage,
    pub(crate) trace: Option<&'a TraceContext>,
    /// Whether the handler went on past it before.
    pub(crate) behind: bool,
}

impl<'a> Given<'a> {
    /// It at `handler`, for what is counted of it.
    fn at(&self, handler: &'a str) -> EventAt<'a> {
        EventAt {
            handler,
            stream: self.stream,
            sequence: self.page.plain_sequence(),
            behind: self.behind,
        }
    }
}

/// One event at one handler: a step, and a measure, for each try of it, and how late it
/// was once it is handled.
pub(crate) struct AtHandler<'a> {
    kernel: &'a Kernel,
    handler: (&'a str, ComponentKind),
    event: Given<'a>,
    tries: Mutex<Tries>,
}

/// The tries of an event: how many were begun, those before what its handler needs was
/// away among them, and the one under way.
struct Tries {
    begun: u32,
    /// The step that the first goes on from, begun for the loading of the event, until
    /// it does: a step ends once nobody has it.
    missed: Span,
    present: Option<Try>,
    /// Whether the handler's logic was asked of the event: what angzarr alone records is
    /// for none.
    asked: bool,
}

struct Try {
    step: Span,
    /// By [`angzarr_ports::Time::steady`].
    began: Duration,
    /// How the messages to each target ended, as the measure says it: of several to one, the
    /// one that is furthest from handled.
    targets: BTreeMap<String, Met>,
}

/// How a message met its target.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Met {
    Taken,
    /// It is away, for this.
    Away(String),
    /// It failed there, for this.
    Failed(String),
}

impl Met {
    /// How it was met by a message whose tries `ended` so.
    pub(crate) fn of(ended: &Ended) -> Option<Met> {
        match ended {
            Ended::Away(tried) => Some(Met::Away(told_as(&tried.error))),
            Ended::Failed(tried) | Ended::Over(tried) => Some(Met::failed(&tried.error)),
            Ended::Moved(_) => None,
        }
    }

    pub(crate) fn failed(error: &KernelError) -> Met {
        Met::Failed(told_as(error))
    }

    fn measured(&self) -> Outcome<'_> {
        match self {
            Met::Taken => (HANDLED, None),
            Met::Away(why) => (AWAY, Some(why)),
            Met::Failed(why) => (FAILED, Some(why)),
        }
    }
}

impl<'a> AtHandler<'a> {
    /// `event` at `handler`, no try begun; `missed`, the step begun for its loading
    /// ([`missed`]), a disabled one where it was not missed.
    pub(crate) fn new(
        kernel: &'a Kernel,
        handler: (&'a str, ComponentKind),
        event: Given<'a>,
        missed: Span,
    ) -> AtHandler<'a> {
        let tries = Tries {
            begun: kernel.memory().begun(event.at(handler.0)),
            missed,
            present: None,
            asked: false,
        };
        AtHandler {
            kernel,
            handler,
            event,
            tries: Mutex::new(tries),
        }
    }

    /// The step of the try under way; the next one is begun where none is.
    pub(crate) fn step(&self) -> Span {
        let mut tries = self.tries.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(present) = &tries.present {
            return present.step.clone();
        }
        tries.begun = tries.begun.saturating_add(1);
        let missed = std::mem::replace(&mut tries.missed, Span::none());
        let step = self.begun(tries.begun, missed);
        tries.present = Some(Try {
            step: step.clone(),
            began: self.kernel.time().steady(),
            targets: BTreeMap::new(),
        });
        step
    }

    fn begun(&self, attempt: u32, missed: Span) -> Span {
        let Given {
            stream,
            page,
            trace,
            ..
        } = self.event;
        let at = (stream, page.plain_sequence());
        let step = match missed.is_disabled() {
            false => missed,
            true => {
                let traces = &**self.kernel.settings().traced_by();
                event(traces, self.handler, at, trace)
            }
        };
        if step.is_disabled() {
            return step;
        }
        step.record(ATTEMPT, attempt);
        if let Some(kind) = type_of(page) {
            step.record(MESSAGE_TYPE, kind);
        }
        if let Some(meta) = &page.meta {
            step.record(CORRELATION_ID, meta.correlation_id.as_ref().map(display));
            step.record(CAUSE_ID, cause(meta).map(display));
        }
        step
    }

    /// The handler's logic is given the event.
    pub(crate) fn asks(&self) {
        (self.tries.lock().unwrap_or_else(PoisonError::into_inner)).asked = true;
    }

    /// The event is handled, its position saved: the try under way ends so, and how long
    /// after its recording that was is measured. Never less than nothing: another
    /// computer's clock may be ahead of this one's, or this one was set back.
    // @spec MANAGE-MEASURE-005
    pub(crate) fn handled(&self) {
        self.ends((HANDLED, HANDLED), None);
        let asked = (self.tries.lock().unwrap_or_else(PoisonError::into_inner)).asked;
        let meta = self.event.page.meta.as_ref();
        let Some(recorded) = (meta.filter(|_| asked)).and_then(|meta| meta.recorded_at.as_ref())
        else {
            return;
        };
        let lag = self.kernel.time().now().duration_since(recorded.nearest());
        let lag = Duration::try_from(lag).unwrap_or_default();
        self.kernel.measured_by().event_lag(self.handler.0, lag);
    }

    /// The event is tried again: its tries are counted on from here.
    pub(crate) fn kept(&self) {
        let begun = (self.tries.lock().unwrap_or_else(PoisonError::into_inner)).begun;
        let event = self.event.at(self.handler.0);
        self.kernel.memory().keep_begun(event, begun);
    }

    /// A message of the try under way met `target` so; none, another copy has handled the
    /// event, and nothing of it is measured here.
    pub(crate) fn met(&self, target: &str, met: Option<Met>) {
        let mut tries = self.tries.lock().unwrap_or_else(PoisonError::into_inner);
        if let (Some(present), Some(met)) = (&mut tries.present, met) {
            let known = present.targets.remove(target).unwrap_or(Met::Taken);
            present.targets.insert(target.to_string(), known.max(met));
        }
    }

    /// The try under way, if one is, failed with `error`; where that says only that what the
    /// event needs is `away`, its measure does not have it as failed.
    // @spec MANAGE-MEASURE-006
    pub(crate) fn failed(&self, error: &KernelError, away: bool) {
        let measured = if away { AWAY } else { FAILED };
        self.ends((FAILED, measured), Some(&told_as(error)));
    }

    /// The try under way, if one is, ended for `why`, as its step says and as its measure
    /// does: of each target how that was met; and of none where there was none, or where all
    /// took what they were sent and the handler failed all the same.
    fn ends(&self, (outcome, measured): (&str, &str), why: Option<&str>) {
        let mut tries = self.tries.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(present) = tries.present.take() else {
            return;
        };
        ended(&present.step, outcome, why);
        let took = self.kernel.time().steady().saturating_sub(present.began);
        let (handler, measures) = (self.handler.0, self.kernel.measured_by());
        for (target, met) in &present.targets {
            measures.event_took(handler, Some(target), met.measured(), took);
        }
        let all_took = present.targets.values().all(|met| *met == Met::Taken);
        if present.targets.is_empty() || (all_took && measured != HANDLED) {
            measures.event_took(handler, None, (measured, why), took);
        }
    }
}

/// The step of the event `at`, a stream and a sequence, at `handler`, in `trace`, or the
/// first of one of its own.
fn event(
    traces: &dyn Traces,
    (handler, kind): (&str, ComponentKind),
    (stream, sequence): (&Cover, u64),
    trace: Option<&TraceContext>,
) -> Span {
    let step = info_span!(
        target: STEP,
        parent: None,
        "event",
        { HANDLER } = handler,
        { HANDLER_KIND } = kind.as_str_name(),
        { AGGREGATE } = stream.aggregate,
        { ROOT } = stream.root.as_ref().map(display),
        { SEQUENCE } = sequence,
        { MESSAGE_TYPE } = Empty,
        { CORRELATION_ID } = Empty,
        { CAUSE_ID } = Empty,
        { ATTEMPT } = Empty,
        { OUTCOME } = Empty,
        { ERROR_TYPE } = Empty,
        { STATUS } = Empty,
    );
    if let Some(trace) = trace.filter(|_| !step.is_disabled()) {
        traces.go_on(&step, trace);
    }
    step
}

/// The steps of the event `at`, which `handler` missed, and of its loading.
pub(crate) fn missed(
    traces: &dyn Traces,
    handler: (&str, ComponentKind),
    (stream, sequence): (&StreamKey, u64),
    trace: Option<&TraceContext>,
) -> Missed {
    let step = event(traces, handler, (stream.cover(), sequence), trace);
    let load = info_span!(
        target: STEP,
        parent: &step,
        "load_missed",
        { HANDLER } = handler.0,
        { AGGREGATE } = stream.cover().aggregate,
        { ROOT } = stream.cover().root.as_ref().map(display),
        { SEQUENCE } = Empty,
        { LAST_SEQUENCE } = Empty,
        { EVENTS } = Empty,
        { OUTCOME } = Empty,
        { ERROR_TYPE } = Empty,
        { STATUS } = Empty,
    );
    Missed { step, load }
}

/// A step of the reactor `handler` for the event of `trigger`, under the present one:
/// `$name`.
macro_rules! of_reactor {
    ($name:literal, $handler:expr, $trigger:expr) => {{
        let stream = $trigger.and_then(|book| book.cover.as_ref());
        let page = $trigger.and_then(|book| book.pages.first());
        let meta = page.and_then(|page| page.meta.as_ref());
        info_span!(
            target: STEP,
            $name,
            { HANDLER } = $handler,
            { AGGREGATE } = stream.map(|stream| &*stream.aggregate),
            { ROOT } = stream.and_then(|stream| stream.root.as_ref()).map(display),
            { SEQUENCE } = page.map(|page| page.plain_sequence()),
            { MESSAGE_TYPE } = page.and_then(type_of),
            { CORRELATION_ID } = meta.and_then(|meta| meta.correlation_id.as_ref()).map(display),
            { CAUSE_ID } = meta.and_then(cause).map(display),
            { OUTCOME } = Empty,
            { ERROR_TYPE } = Empty,
            { STATUS } = Empty,
        )
    }};
}

/// A reactor's name, and the event it is at: the one that a refused command came of too.
type OfReactor<'a> = (&'a str, Option<&'a EventBook>);

/// `verdict`, a reactor's, in a step of its own: none to act.
pub(crate) async fn judged<T>(
    (handler, trigger): OfReactor<'_>,
    verdict: impl Future<Output = Result<Option<T>, CodedError>>,
) -> Result<Option<T>, CodedError> {
    let step = of_reactor!("verdict", handler, trigger);
    let judged = verdict.instrument(step.clone()).await;
    match &judged {
        Ok(None) => ended(&step, "deliver", None),
        Ok(Some(_)) => ended(&step, "skip", None),
        Err(error) => ended(&step, FAILED, Some(coded_told_as(error))),
    }
    judged
}

/// `act`, a reactor's, in a step of its own.
pub(crate) async fn acted<T>(
    (handler, trigger): OfReactor<'_>,
    act: impl Future<Output = Result<T, CodedError>>,
) -> Result<T, CodedError> {
    let step = of_reactor!("act", handler, trigger);
    let acted = act.instrument(step.clone()).await;
    match &acted {
        Ok(_) => ended(&step, "done", None),
        Err(error) => ended(&step, FAILED, Some(coded_told_as(error))),
    }
    acted
}

/// The id of what recorded the event of `meta`.
fn cause(meta: &EventMeta) -> Option<&Uuid> {
    match meta.causation.as_ref()? {
        event_meta::Causation::Command(cause) => cause.command_id.as_ref(),
        event_meta::Causation::Fact(cause) => cause.fact_id.as_ref(),
        event_meta::Causation::Request(cause) => cause.request_id.as_ref(),
    }
}

fn type_of(page: &EventPage) -> Option<&str> {
    angzarr_router::page_event(page).map(|event| type_name(&event.type_url))
}

#[cfg(test)]
#[path = "trace_steps.test.rs"]
mod tests;
