//! The SIMPLE command mode: a command handled as [`Kernel::handle_any`]
//! handles it, answered only once each handler the caller names, of any kind,
//! has handled its events
//! ([`Kernel::handle_sync`]; angzarr's `HandleSync`,
//! docs/design/command-handling.md §10).
//!
//! The call commits, then asks the handlers it names, all at once, to have
//! handled the command's events, and waits. Each runs on tasks of its own
//! ([`EventHandlers`](super::EventHandlers)): one behind is handed the events
//! between first, in the stream's one turn.
//!
//! - What it answers is the command's outcome and, for each named handler, a
//!   [`HandlerResult`] of its own. A command that is recorded is answered as
//!   accepted, whatever the handlers made of it.
//! - A result is what the handler made of the events, whoever had it handed
//!   them: the call listens from before it commits ([`Listening`]), so what the
//!   commit's own notice brings about before the call asks is not lost. One that
//!   had handled the events before the call is told as that.
//! - **The wait follows what comes back to the same stream** (BUS-CALL-001): a
//!   named handler's message to it is waited for, and so is what the named
//!   handlers make of the events that it records. A message to another stream is
//!   told as it was decided, before it is answered. So what a handler has yet to
//!   make of an event that came back is not waited for once it has sent to
//!   another stream: it is handed that event only when the other has answered.
//! - A handler that fails, that is suspended or that is not running, has its
//!   failure as its result, `ANGZARR_REASON_SYNC_HANDLER_FAILED` with what
//!   failed as its cause. Its own tries and its dead letter are as for any event.
//!   The caller may send the command again under the same id: a DUPLICATE, which
//!   waits for the named handlers again.
//! - The call waits once, for them all, no longer than the kernel's deadline
//!   ([`Settings::sync_within`]), timed on the kernel's
//!   [`Time`](angzarr_ports::Time). One still at work by then has not answered
//!   ([`watched::late`]), and works on. Where that is one that keeps sending to
//!   the stream, the others are told by what they had handled by then (C-1536).
//!
//! The handlers not named run as after [`Kernel::handle_any`]. What a handler
//! answers is put together only while a caller waits for it ([`Hearers`]).

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use angzarr_bus::event_hub::{StreamKey, Turned};
use angzarr_coordinator_base::Written;
use angzarr_ports::{BoxFuture, SignedDuration, StoreError, StreamRef, Time, TimeLimit};
use angzarr_proto::v1::handler_result::Outcome;
use angzarr_proto::v1::{
    reason_args, AlreadyHandled, AngzarrReason, Cover, EventBook, EventPage, HandlerAnswer,
    HandlerResult, SentMessage, Uuid,
};
use angzarr_router::error::{Code, CodedError};
use angzarr_router::Deadline;

use super::answer::Handled;
use super::attempts::reason;
use super::check::Identified;
use super::error::{cover_text, KernelError};
use super::event_handler::{coded, Answered};
use super::event_handlers::Runs;
use super::registry::Registry;
use super::watched;
use crate::DiagnosticToWire;

#[cfg(doc)]
use super::handle::Kernel;
#[cfg(doc)]
use super::settings::Settings;

/// How long a SIMPLE call waits, by default, for the handlers it names:
/// thirty seconds from when it asks them, where one does not answer at once.
pub const DEFAULT_SYNC_DEADLINE: SignedDuration = SignedDuration::from_secs(30);

/// What [`Kernel::handle_sync`] answers: the command's outcome, as
/// [`Kernel::handle_any`] answers it (its events and its delivery, APPLIED
/// or DUPLICATE), and each named handler's [`HandlerResult`], one per name,
/// in the order first named.
pub struct HandledSync {
    pub handled: Handled,
    pub results: Vec<HandlerResult>,
}

/// The handlers that `handlers` names, each once, in the order first named,
/// for a command to `aggregate`: refused, before anything runs, when it names
/// none ([`KernelError::SyncNoProjectors`]) or names one `registry` does
/// not run for `aggregate`'s events, an unknown name included
/// ([`KernelError::SyncProjectorNotSubscribed`]).
pub(crate) fn named(
    handlers: &[String],
    aggregate: &str,
    registry: &Registry,
) -> Result<Vec<String>, KernelError> {
    if handlers.is_empty() {
        return Err(KernelError::SyncNoProjectors);
    }
    let follows = |sources: &[String]| sources.iter().any(|source| source == aggregate);
    let mut names: Vec<String> = Vec::new();
    for name in handlers {
        let projects = (registry.projectors().iter())
            .any(|entry| &entry.name == name && follows(&entry.sources));
        let reacts = (registry.policy_named(name)).is_some_and(|entry| follows(entry.sources()));
        if !projects && !reacts {
            return Err(KernelError::SyncProjectorNotSubscribed {
                aggregate: aggregate.to_string(),
                projector: name.clone(),
            });
        }
        if !names.contains(name) {
            names.push(name.clone());
        }
    }
    Ok(names)
}

/// What a SIMPLE call hears of its events, from before they are committed: what
/// each handler it names made of them, whoever had it handed them.
pub(crate) struct Listening {
    names: Vec<String>,
    stream: Cover,
    heard: Mutex<Heard>,
}

/// What was heard.
#[derive(Default)]
struct Heard {
    /// What the call's events are caused by: its own input, and each message that
    /// a named handler sent back to the stream.
    inputs: Vec<Uuid>,
    /// The events that those messages recorded, each with who sent for it.
    back: Vec<(String, u64)>,
    /// What each handler made of each event, by its sequence.
    told: BTreeMap<String, BTreeMap<u64, Told>>,
    /// The call, once it waits.
    waits: Option<Waker>,
}

/// What a handler made of one event.
#[derive(Default)]
pub(crate) struct Told {
    answer: HandlerAnswer,
    /// The events that it had recorded on the same stream.
    back: Vec<u64>,
    /// It sent something that is not waited for.
    away: bool,
}

impl Listening {
    /// To `names` handling the events of `input`, by its id, on `stream`.
    pub(crate) fn to(names: &[String], (stream, input): (&Cover, &Uuid)) -> Arc<Listening> {
        let heard = Heard {
            inputs: vec![input.clone()],
            ..Heard::default()
        };
        Arc::new(Listening {
            names: names.to_vec(),
            stream: stream.clone(),
            heard: Mutex::new(heard),
        })
    }

    fn lock(&self) -> MutexGuard<'_, Heard> {
        self.heard.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether it waits for what `handler` makes of `stream`'s event `page`.
    pub(crate) fn awaits(&self, handler: &str, stream: &Cover, page: &EventPage) -> bool {
        let Some(input) = input_of(page) else {
            return false;
        };
        let [own, handled] = [&self.stream, stream].map(|one| StreamRef::try_from(one).ok());
        own == handled
            && self.names.iter().any(|name| name == handler)
            && self.lock().inputs.contains(input)
    }

    /// `handler` has handled the event at `sequence`, and this is what it `told`.
    pub(crate) fn hear(&self, handler: &str, sequence: u64, told: Told) {
        let mut heard = self.lock();
        let back = told.back.iter().map(|at| (handler.to_string(), *at));
        heard.back.extend(back);
        let of_it = heard.told.entry(handler.to_string()).or_default();
        of_it.insert(sequence, told);
        let waits = heard.waits.take();
        drop(heard);
        if let Some(waits) = waits {
            waits.wake();
        }
    }

    /// The call recorded `pages`. A fact's id may be known only by them: where its
    /// aggregate is elsewhere, its coordinator there makes it.
    fn recorded(&self, pages: &[EventPage]) {
        let mut heard = self.lock();
        for input in pages.iter().filter_map(input_of) {
            if !heard.inputs.contains(input) {
                heard.inputs.push(input.clone());
            }
        }
    }

    /// `waker` woken by the next answer that is heard.
    fn wakes(&self, waker: &Waker) {
        self.lock().waits = Some(waker.clone());
    }

    /// The first event that `handler`, past those below `past`, has not answered.
    fn next(&self, handler: &str, past: u64) -> u64 {
        let heard = self.lock();
        let answered = heard
            .told
            .get(handler)
            .and_then(|told| told.last_key_value());
        answered.map_or(past, |(at, _)| past.max(at + 1))
    }

    // @spec BUS-CALL-001
    /// The last event that `handler`, past those below `past`, has yet to answer:
    /// the call's own, whose last is at `last`, and what came back, unless it is
    /// not waited for that long (see the module).
    fn owes(&self, handler: &str, past: u64, last: u64) -> Option<u64> {
        let next = self.next(handler, past);
        let heard = self.lock();
        let told = heard.told.get(handler);
        let away = told.is_some_and(|told| told.values().any(|one| one.away));
        let back = heard.back.iter().map(|(_, at)| *at).max();
        let until = back.filter(|_| !away).map_or(last, |back| back.max(last));
        (until >= next).then_some(until)
    }

    /// Whether `handler`, past those below `past`, has handled one of the events
    /// that came back.
    fn took_up(&self, handler: &str, past: u64) -> bool {
        let next = self.next(handler, past);
        self.lock().back.iter().any(|(_, at)| *at < next)
    }

    /// Whether `handler` had anything recorded on the stream.
    fn sent_back(&self, handler: &str) -> bool {
        self.lock().back.iter().any(|(by, _)| by == handler)
    }

    /// All that `handler` made of the events, if it was heard of the call's own,
    /// whose last is at `last`. It found
    /// its act already done if it did at one of them, and sent nothing for any
    /// that it acted on.
    fn answer(&self, handler: &str, last: u64) -> Option<HandlerAnswer> {
        let mut heard = self.lock();
        let told = heard.told.remove(handler)?;
        if !told.contains_key(&last) {
            return None;
        }
        let told: Vec<_> = (told.into_values()).map(|told| told.answer).collect();
        let acted = |one: &HandlerAnswer| !one.already_done && !one.sent.is_empty();
        Some(HandlerAnswer {
            already_done: told.iter().any(|one| one.already_done) && !told.iter().any(acted),
            sent: told.into_iter().flat_map(|one| one.sent).collect(),
        })
    }
}

/// The id of the input that `page` is caused by.
fn input_of(page: &EventPage) -> Option<&Uuid> {
    page.meta.as_ref()?.causation.as_ref()?.input_id()
}

/// Who waits for what a policy or a reactor makes of the event in hand, and what
/// that is so far.
pub(crate) struct Hearers {
    by: Vec<Arc<Listening>>,
    handler: String,
    sequence: u64,
    told: Told,
    /// What the message in hand recorded.
    recorded: Vec<EventPage>,
}

impl Hearers {
    /// `by`, of what `handler` makes of the event at `sequence`; none, if nobody
    /// waits for it.
    pub(crate) fn of(by: Vec<Arc<Listening>>, (handler, sequence): (&str, u64)) -> Option<Hearers> {
        (!by.is_empty()).then(|| Hearers {
            by,
            handler: handler.to_string(),
            sequence,
            told: Told::default(),
            recorded: Vec::new(),
        })
    }

    /// Whether the handler, a reactor, found its act done.
    pub(crate) fn already_done(&mut self, already_done: bool) {
        self.told.answer.already_done = already_done;
    }

    /// The message `id`, about to be sent back to the stream: they wait for what
    /// it records too, which a handler may be handed before the target's answer
    /// is here.
    pub(crate) fn follow(&mut self, id: &Uuid) {
        self.recorded.clear();
        for one in &self.by {
            one.lock().inputs.push(id.clone());
        }
    }

    /// The message in hand recorded `pages`.
    pub(crate) fn recorded(&mut self, pages: Vec<EventPage>) {
        self.recorded = pages;
    }

    /// The message in hand, `message`, was answered:
    /// `refused` so, or it recorded what it did.
    pub(crate) fn answered(&mut self, message: &Identified, refused: Option<Written>) {
        let recorded = std::mem::take(&mut self.recorded);
        let at = recorded.iter().map(EventPage::plain_sequence);
        self.told.back.extend(at);
        let (refused, refused_serialization) = match refused {
            Some(refusal) => (Some(refusal.payload), refusal.serialization),
            None => (None, None),
        };
        self.told.answer.sent.push(SentMessage {
            recorded,
            refused,
            refused_serialization,
            ..sent(message)
        });
    }

    /// `message` is to be sent, and nobody waits for its answer.
    pub(crate) fn decided(&mut self, message: &Identified) {
        self.told.away = true;
        self.told.answer.sent.push(sent(message));
    }

    /// They are told.
    pub(crate) fn tell(self) {
        for one in &self.by {
            let told = Told {
                answer: self.told.answer.clone(),
                back: self.told.back.clone(),
                away: self.told.away,
            };
            one.hear(&self.handler, self.sequence, told);
        }
    }
}

/// `message` as those who wait are told that it was sent.
fn sent(message: &Identified) -> SentMessage {
    let written = message.written();
    SentMessage {
        cover: Some(message.cover().clone()),
        payload: Some(written.payload),
        serialization: written.serialization,
        ..SentMessage::default()
    }
}

/// A handler's result: it is done, and says no more.
fn done() -> Outcome {
    Outcome::Answered(HandlerAnswer::default())
}

/// A SIMPLE call's wait for the handlers it names.
pub(crate) struct Waited<'w> {
    names: Vec<String>,
    deadline: Option<Duration>,
    wait: &'w dyn Time,
    listening: Arc<Listening>,
    results: BTreeMap<String, Outcome>,
}

/// `handler`'s failure of the events of `stream`, for `cause`, as its result.
fn failed(handler: &str, stream: &Cover, cause: CodedError) -> Outcome {
    let nested = (cause.args.into_iter())
        .map(|(name, value)| (format!("{}.{name}", reason_args::CAUSE), value));
    let args = [
        (reason_args::STREAM.to_string(), cover_text(stream)),
        (reason_args::HANDLER.to_string(), handler.to_string()),
        (reason_args::CAUSE.to_string(), cause.key),
    ];
    let args = args.into_iter().chain(nested);
    Outcome::Failed(CodedError::spec(AngzarrReason::SyncHandlerFailed, args).diagnostic())
}

/// `handler` was handed nothing of `stream` ([`Stopped`]), as its result.
fn handed_nothing(handler: &str, stream: &Cover) -> Outcome {
    let stopped = Stopped::of(handler, stream).to_wire();
    let cause = CodedError::from_diagnostic(Code::Unavailable, &stopped);
    failed(handler, stream, cause)
}

/// What a named handler is asked of: the events of `stream` below `head`.
struct Events<'b> {
    stream: &'b Cover,
    head: u64,
}

impl Events<'_> {
    /// The handler `name`, that runs as `runs`, asked to have handled them, and
    /// what it made of the last; none, the time passed.
    ///
    /// It has not handled them if the stream was deleted first, whatever it
    /// makes of the delete: `gone` says whether it was, asked where the handler
    /// is past more than them and nobody saw what it was handed, and where it
    /// failed.
    async fn asked_of(
        &self,
        name: &str,
        runs: Option<Arc<dyn Runs>>,
        deadline: Deadline,
        gone: impl Future<Output = Result<bool, StoreError>>,
    ) -> Option<Outcome> {
        let stream = match StreamKey::try_from(self.stream) {
            Ok(stream) => stream,
            Err(error) => return Some(self.unread(name, error)),
        };
        let called = match runs.and_then(|runs| runs.call(&stream, self.head, deadline)) {
            Some(called) => called.await,
            None => return Some(handed_nothing(name, self.stream)),
        };
        let called = match called {
            Ok(called) => called,
            Err(error) if error.code == Code::DeadlineExceeded => return None,
            Err(error) => return Some(failed(name, self.stream, error)),
        };
        let handled = Outcome::AlreadyHandled(AlreadyHandled {});
        Some(match (called.turned, called.answer) {
            (Turned::To { .. }, Some(Answered::Projected)) => done(),
            (Turned::To { .. }, Some(Answered::Deleted)) => self.deleted(),
            (Turned::To { next }, None) if next > self.head => match gone.await {
                Ok(true) => self.deleted(),
                Ok(false) => handled,
                Err(error) => self.unread(name, error),
            },
            (Turned::To { .. }, Some(Answered::Nothing | Answered::NotHandled) | None) => handled,
            (Turned::Away(error) | Turned::NeedAway(error) | Turned::Stopped(error), _) => {
                match gone.await {
                    Ok(true) => self.deleted(),
                    _ => failed(name, self.stream, error),
                }
            }
            (Turned::Paused | Turned::Unread, _) => handed_nothing(name, self.stream),
        })
    }

    /// The store could not say what the handler `name` has handled.
    fn unread(&self, name: &str, error: StoreError) -> Outcome {
        failed(name, self.stream, coded(&KernelError::Store(error)))
    }

    /// The stream was deleted before the handler was handed them.
    fn deleted(&self) -> Outcome {
        Outcome::Failed(reason(&super::coordinator::deleted(self.stream)))
    }
}

/// One handler asked for the events below `head`, again for each that came back
/// since.
struct Asking<'n, F> {
    name: &'n str,
    head: u64,
    /// None: it is not asked, or has not answered in time.
    asked: Option<Pin<Box<F>>>,
    /// What it is past, as it was answered.
    past: u64,
    /// What it came to: answered the call itself, or failed.
    came_to: Option<Outcome>,
}

impl<F: Future<Output = Option<Outcome>>> Asking<'_, F> {
    /// Whether it is over, for all that `listening` waits for by now, `last` the
    /// last of the call's own. `ask` asks it for the events below a head.
    fn is_over(
        &mut self,
        cx: &mut Context<'_>,
        (listening, last): (&Listening, u64),
        ask: impl Fn(&str, u64) -> F,
    ) -> bool {
        while let Some(until) = self.owes(listening, last) {
            // More that came back is asked for once it is past what it is asked for.
            if self.asked.is_none() && until >= self.head {
                self.head = until + 1;
                self.asked = Some(Box::pin(ask(self.name, self.head)));
            }
            let Some(asked) = self.asked.as_mut() else {
                return true;
            };
            let Poll::Ready(came_to) = asked.as_mut().poll(cx) else {
                return false;
            };
            self.asked = None;
            match came_to {
                Some(Outcome::AlreadyHandled(_)) => self.past = self.head,
                Some(came_to) => {
                    self.past = self.head;
                    self.came_to = Some(came_to);
                }
                None => {}
            }
        }
        true
    }

    /// [`Listening::owes`]; none of one that failed.
    fn owes(&self, listening: &Listening, last: u64) -> Option<u64> {
        match self.came_to {
            Some(Outcome::Failed(_)) => None,
            _ => listening.owes(self.name, self.past, last),
        }
    }

    // @spec BUS-CALL-002
    /// Its result, once the wait is over; `exchanging`, where another keeps
    /// sending to the stream: then one that has handled an event that came back is
    /// told by what it had handled, for no wait would have ended. One that has
    /// handled none of them is late.
    fn result(
        self,
        (listening, stream, last): (&Listening, &Cover, u64),
        exchanging: bool,
    ) -> Outcome {
        let owes = self.owes(listening, last).is_some();
        let owes_own = listening.next(self.name, self.past) <= last;
        let keeps_up = exchanging && listening.took_up(self.name, self.past);
        if owes && (owes_own || !keeps_up || listening.sent_back(self.name)) {
            return failed(self.name, stream, watched::late(self.name, stream));
        }
        let heard = listening.answer(self.name, last).map(Outcome::Answered);
        match self.came_to {
            Some(Outcome::Failed(failed)) => Outcome::Failed(failed),
            came_to => (heard.or(came_to)).unwrap_or(Outcome::AlreadyHandled(AlreadyHandled {})),
        }
    }
}

impl<'w> Waited<'w> {
    /// For the handlers that `listening` names.
    pub(crate) fn new(
        listening: Arc<Listening>,
        deadline: Option<SignedDuration>,
        wait: &'w dyn Time,
    ) -> Self {
        Waited {
            names: listening.names.clone(),
            deadline: deadline.map(|deadline| TimeLimit::from(deadline).into()),
            wait,
            listening,
            results: BTreeMap::new(),
        }
    }

    /// Every named handler asked to have handled `book`, what the call
    /// recorded, and what comes back to its stream, and waited for within the
    /// deadline. `running` says how each runs, and `gone` whether the stream was
    /// deleted.
    pub(crate) async fn on<G>(
        &mut self,
        book: &EventBook,
        running: impl Fn(&str) -> Option<Arc<dyn Runs>>,
        gone: impl Fn() -> G,
    ) where
        G: Future<Output = Result<bool, StoreError>>,
    {
        let (Some(stream), Some(last)) = (&book.cover, book.pages.last()) else {
            return;
        };
        let last = last.plain_sequence();
        self.listening.recorded(&book.pages);
        let within = self.deadline.map_or(Deadline::NONE, Deadline::within);
        let ask = |name: &str, head| {
            let (name, runs, gone) = (name.to_string(), running(name), gone());
            async move {
                Events { stream, head }
                    .asked_of(&name, runs, within, gone)
                    .await
            }
        };
        let asking = self.names.iter().map(|name| Asking {
            name,
            head: 0,
            asked: None,
            past: 0,
            came_to: None,
        });
        let mut asking: Vec<_> = asking.collect();
        self.within(&mut asking, last, ask).await;
        let listening = &*self.listening;
        let exchanges = |one: &Asking<'_, _>| {
            one.owes(listening, last).is_some() && listening.sent_back(one.name)
        };
        let exchanging = asking.iter().any(exchanges);
        for one in asking {
            let name = one.name.to_string();
            let result = one.result((listening, stream, last), exchanging);
            self.results.insert(name, result);
        }
    }

    /// Wait until each of `asking` is over ([`Asking::is_over`]), or the deadline
    /// passes. The timer is started where one does not answer at once.
    async fn within<F>(&self, asking: &mut [Asking<'_, F>], last: u64, ask: impl Fn(&str, u64) -> F)
    where
        F: Future<Output = Option<Outcome>>,
    {
        let mut timer: Option<BoxFuture<'_, ()>> = None;
        std::future::poll_fn(|cx| {
            // Before the look: what is heard after it wakes the call.
            self.listening.wakes(cx.waker());
            // Each of them, at every turn.
            let awaited = (&*self.listening, last);
            let at_work = asking.iter_mut().filter_map(|one| {
                let over = one.is_over(cx, awaited, &ask);
                (!over).then_some(())
            });
            if at_work.count() == 0 {
                return Poll::Ready(());
            }
            let Some(deadline) = self.deadline else {
                return Poll::Pending;
            };
            let timer = timer.get_or_insert_with(|| self.wait.sleep(deadline));
            timer.as_mut().poll(cx)
        })
        .await;
    }

    /// Each named handler's result, in the order named. Where the call
    /// recorded nothing, there was nothing to do.
    pub(crate) fn finish(mut self) -> Vec<HandlerResult> {
        let nothing = || Outcome::Answered(HandlerAnswer::default());
        (self.names.into_iter())
            .map(|handler| HandlerResult {
                outcome: Some(self.results.remove(&handler).unwrap_or_else(nothing)),
                handler,
            })
            .collect()
    }
}

/// Why a named handler was handed nothing of a stream: it is suspended, or
/// does not run.
#[derive(Debug)]
pub(crate) struct Stopped {
    handler: String,
    stream: String,
}

impl Stopped {
    pub(crate) fn of(handler: &str, stream: &Cover) -> Stopped {
        Stopped {
            handler: handler.to_string(),
            stream: cover_text(stream),
        }
    }
}

impl std::fmt::Display for Stopped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl coded_diagnostic::Diagnostic for Stopped {
    fn code(&self) -> &str {
        coded_diagnostic::code!("handler-stopped")
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        vec![
            ("handler", self.handler.as_str().into()),
            ("stream", self.stream.as_str().into()),
        ]
    }
}

#[cfg(test)]
#[path = "sync.test.rs"]
mod tests;
