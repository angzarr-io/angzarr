//! What the runtime remembers of its components in memory, never in the
//! store (decision 14.165).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::num::NonZeroU32;
use std::sync::{Arc, Mutex, PoisonError, Weak};

use angzarr_proto::v1::{Cover, EventPage, Uuid};
use futures_channel::mpsc::UnboundedSender;

use crate::event_handlers::Runs;
use crate::given_again::GivenAgain;
use crate::sync::Listening;
use crate::{CodedError, Letter};

/// What a runtime holds about its components in memory, never in its
/// store (decision 14.165), so a restart starts with an empty one: which event
/// handlers run on tasks of their own, which calls of business logic were given
/// up and still run, how often an event failed whose handler then lost what it
/// needs, which waiting events have raised an alert, and which synchronous calls listen for their answers.
///
/// One per store, shared by every kernel the application builds over that
/// store ([`Kernel::remember_in`](crate::Kernel::remember_in)).
#[derive(Default)]
pub struct RuntimeMemory {
    /// The event handlers that run on tasks of their own over the store
    /// ([`EventHandlers`](crate::EventHandlers)), by name. Weak: their steps
    /// run through this memory.
    on_tasks: Mutex<BTreeMap<String, Weak<dyn Runs>>>,
    /// The calls nobody waits for any more that still run (`crate::watched`).
    given_up: Mutex<Vec<GivenUp>>,
    /// The tries of an event, those that failed and were counted among them, while
    /// what its handler needs is away. One for each stream of a handler: it is at one
    /// event of it.
    tried: Mutex<Vec<Counted>>,
    /// The connections that are down of the handlers here, each by its handler and
    /// which of the handler's it is (`crate::feeds`).
    down: Mutex<BTreeSet<(String, usize)>>,
    /// The streams on which an event of a handler waits and has raised an alert, by
    /// handler.
    alerts: Arc<Alerts>,
    /// The synchronous calls under way.
    listening: Mutex<Vec<Weak<Listening>>>,
    /// The facts that operators throw out now, each waiting for its stream's turn.
    thrown_out: Mutex<Vec<Weak<ThrownOut>>>,
    /// Where the events of dead letters go that are given again (`crate::given_again`).
    given_again: Mutex<Option<UnboundedSender<GivenAgain>>>,
}

/// An ingester's dead letter that an operator throws out, in its stream's turn, and what came
/// of it.
pub(crate) struct ThrownOut {
    letter: Letter,
    done: Mutex<Option<Result<bool, CodedError>>>,
}

impl ThrownOut {
    pub(crate) fn letter(&self) -> &Letter {
        &self.letter
    }

    /// Its turn has come, and this came of it: whether it was there.
    pub(crate) fn ends(&self, gone: Result<bool, CodedError>) {
        *self.done.lock().unwrap_or_else(PoisonError::into_inner) = Some(gone);
    }

    /// What came of it, once its turn has come.
    pub(crate) fn done(&self) -> Option<Result<bool, CodedError>> {
        (self.done.lock().unwrap_or_else(PoisonError::into_inner)).clone()
    }
}

/// The alerts raised of events that wait. Shared by itself: whoever takes an alert back needs
/// nothing else of the memory, whose other parts stay on their thread on wasm32.
#[derive(Default)]
pub(crate) struct Alerts(Mutex<HashMap<String, Alerted>>);

/// Each stream, and the last alert of it.
type Alerted = HashMap<Cover, Alert>;

/// What an alert was raised for.
#[derive(Clone, Copy)]
struct Alert {
    /// The event that waits; none where the handler's position could not be read, so that
    /// nobody knows which it is.
    sequence: Option<u64>,
    /// The alert named it.
    named: bool,
}

impl Alerts {
    /// An alert was raised of `stream`'s event at `sequence`, which waits for `handler`.
    pub(crate) fn raised(&self, handler: &str, stream: &Cover, sequence: Option<u64>) {
        let mut alerted = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let of_it = alerted.entry(handler.to_string()).or_default();
        let named = sequence.is_some();
        of_it.insert(stream.clone(), Alert { sequence, named });
    }

    /// The event of `stream` that raised an alert and waits no more, now that `handler`
    /// stands at `next`, where an event `waits` or none does: answered once.
    pub(crate) fn released(
        &self,
        handler: &str,
        stream: &Cover,
        (next, waits): (u64, bool),
    ) -> Option<u64> {
        let mut alerted = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let of_it = alerted.get_mut(handler)?;
        let at = of_it.get_mut(stream)?;
        let sequence = match *at {
            Alert {
                sequence: Some(at), ..
            } if next > at => at,
            _ if waits => {
                at.sequence.get_or_insert(next);
                return None;
            }
            // The event that it named was never saved.
            Alert {
                sequence: Some(at),
                named: true,
            } => at,
            // Which one it was nobody knows: the last that the handler has handled.
            _ => next.saturating_sub(1),
        };
        of_it.remove(stream);
        Some(sequence)
    }

    /// What waited on `stream` for `handler` is told of otherwise: a dead letter.
    pub(crate) fn forget(&self, handler: &str, stream: &Cover) {
        let mut alerted = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(of_it) = alerted.get_mut(handler) {
            of_it.remove(stream);
        }
    }
}

/// The tries counted of `stream`'s event at `sequence` at `handler`, or of a
/// `message` that it led to.
struct Counted {
    handler: String,
    stream: Cover,
    sequence: u64,
    /// The message that they are of; none, they are the event's own.
    message: Option<Uuid>,
    /// How many failed and were counted, if any did.
    before: Option<NonZeroU32>,
    /// How many were begun, whatever they failed on.
    begun: u32,
}

impl Counted {
    /// Whether it is of the event `at`, a handler's, of a stream, at a sequence, or of
    /// `message`, which that led to.
    fn is_of(&self, at: (&str, &Cover, u64), message: Option<&Uuid>) -> bool {
        (&*self.handler, &self.stream, self.sequence) == at && self.message.as_ref() == message
    }
}

/// A call of `component`'s logic about `stream`, given up.
struct GivenUp {
    component: String,
    stream: Cover,
    /// Held by the call's task: gone, the call has ended.
    running: Weak<()>,
    /// The sequence of the event that waits for it with its dead letter kept.
    letter: Option<u64>,
}

impl std::fmt::Debug for RuntimeMemory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RuntimeMemory").finish_non_exhaustive()
    }
}

impl RuntimeMemory {
    /// Nothing held: what a runtime starts with.
    pub fn new() -> RuntimeMemory {
        RuntimeMemory::default()
    }

    /// `handler` runs on tasks of its own, as `runs`.
    pub(crate) fn runs_on_tasks(&self, handler: &str, runs: &Arc<dyn Runs>) {
        let mut on_tasks = self.on_tasks.lock().unwrap_or_else(PoisonError::into_inner);
        on_tasks.insert(handler.to_string(), Arc::downgrade(runs));
    }

    /// `handler`, if it runs on tasks of its own: what hands it an event, and
    /// nothing beside it.
    pub(crate) fn on_tasks(&self, handler: &str) -> Option<Arc<dyn Runs>> {
        let on_tasks = self.on_tasks.lock().unwrap_or_else(PoisonError::into_inner);
        on_tasks.get(handler)?.upgrade()
    }

    /// An operator throws `letter` out, for as long as he holds this.
    pub(crate) fn gives_up(&self, letter: Letter) -> Arc<ThrownOut> {
        let done = Mutex::default();
        let asked = Arc::new(ThrownOut { letter, done });
        let mut all = (self.thrown_out.lock()).unwrap_or_else(PoisonError::into_inner);
        all.retain(|one| one.strong_count() > 0);
        all.push(Arc::downgrade(&asked));
        asked
    }

    /// A dead letter of `handler` on `stream` that an operator throws out and that is there
    /// still, as far as is known.
    pub(crate) fn thrown_out(&self, handler: &str, stream: &Cover) -> Option<Arc<ThrownOut>> {
        let all = (self.thrown_out.lock()).unwrap_or_else(PoisonError::into_inner);
        all.iter().filter_map(Weak::upgrade).find(|one| {
            let its = (&*one.letter.handler, &one.letter.stream);
            its == (handler, stream) && one.done().is_none()
        })
    }

    /// The events of dead letters that are given again go to `to` from now on.
    pub(crate) fn gives(&self, to: UnboundedSender<GivenAgain>) {
        let mut gives = (self.given_again.lock()).unwrap_or_else(PoisonError::into_inner);
        *gives = Some(to);
    }

    /// `one` seen through to its end; not once a stop is under way, after which its store
    /// has it for the next start.
    pub(crate) fn give(&self, one: GivenAgain) {
        let gives = (self.given_again.lock()).unwrap_or_else(PoisonError::into_inner);
        if let Some(to) = &*gives {
            let _ = to.unbounded_send(one);
        }
    }

    /// `handler`'s connection `nth` is up, or down.
    pub(crate) fn connected(&self, (handler, nth): (&str, usize), up: bool) {
        let mut down = self.down.lock().unwrap_or_else(PoisonError::into_inner);
        let connection = (handler.to_string(), nth);
        match up {
            true => down.remove(&connection),
            false => down.insert(connection),
        };
    }

    /// Whether a connection that `handler`'s events come over is down.
    pub(crate) fn is_disconnected(&self, handler: &str) -> bool {
        let down = self.down.lock().unwrap_or_else(PoisonError::into_inner);
        down.iter().any(|(of, _)| of == handler)
    }

    /// `listening` hears of what is handled for as long as it is held.
    pub(crate) fn listens(&self, listening: &Arc<Listening>) {
        let mut all = (self.listening.lock()).unwrap_or_else(PoisonError::into_inner);
        all.retain(|one| one.strong_count() > 0);
        all.push(Arc::downgrade(listening));
    }

    /// The calls that wait for what `handler` makes of `stream`'s event `page`.
    pub(crate) fn hearers(
        &self,
        handler: &str,
        stream: &Cover,
        page: &EventPage,
    ) -> Vec<Arc<Listening>> {
        let all = (self.listening.lock()).unwrap_or_else(PoisonError::into_inner);
        (all.iter().filter_map(Weak::upgrade))
            .filter(|listening| listening.awaits(handler, stream, page))
            .collect()
    }

    /// The tries counted of `stream`'s event at `sequence` at `handler`, or of
    /// `message`, which the event led to, kept while what it needs was away.
    pub(crate) fn tried(
        &self,
        (handler, stream, sequence): (&str, &Cover, u64),
        message: Option<&Uuid>,
    ) -> Option<NonZeroU32> {
        let tried = self.tried.lock().unwrap_or_else(PoisonError::into_inner);
        let mut tried = tried.iter();
        let at = (handler, stream, sequence);
        let kept = tried.find(|kept| kept.is_of(at, message))?;
        kept.before
    }

    /// `before` kept for [`RuntimeMemory::tried`].
    pub(crate) fn keep_tried(
        &self,
        at: (&str, &Cover, u64),
        message: Option<Uuid>,
        before: NonZeroU32,
    ) {
        self.counted(at, message, |counted| counted.before = Some(before));
    }

    /// How many tries of the event `at` were begun, kept while what it needs was away.
    pub(crate) fn begun(&self, at: (&str, &Cover, u64)) -> u32 {
        let tried = self.tried.lock().unwrap_or_else(PoisonError::into_inner);
        let kept = tried.iter().find(|kept| kept.is_of(at, None));
        kept.map_or(0, |kept| kept.begun)
    }

    /// `begun` kept for [`RuntimeMemory::begun`].
    pub(crate) fn keep_begun(&self, at: (&str, &Cover, u64), begun: u32) {
        self.counted(at, None, |counted| counted.begun = begun);
    }

    /// `keeps` done to what is counted of the event `at`, or of `message`, which it led
    /// to; what is counted of any other event of the stream at its handler goes.
    fn counted(
        &self,
        at: (&str, &Cover, u64),
        message: Option<Uuid>,
        keeps: impl FnOnce(&mut Counted),
    ) {
        let (handler, stream, sequence) = at;
        let mut tried = self.tried.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(kept) = tried
            .iter_mut()
            .find(|kept| kept.is_of(at, message.as_ref()))
        {
            return keeps(kept);
        }
        tried.retain(|kept| {
            (&*kept.handler, &kept.stream) != (handler, stream) || kept.sequence == sequence
        });
        let mut counted = Counted {
            handler: handler.to_string(),
            stream: stream.clone(),
            sequence,
            message,
            before: None,
            begun: 0,
        };
        keeps(&mut counted);
        tried.push(counted);
    }

    /// `handler` is done with the event of `stream` that it was at: handled, or
    /// given up.
    pub(crate) fn forget_tried(&self, handler: &str, stream: &Cover) {
        let mut tried = self.tried.lock().unwrap_or_else(PoisonError::into_inner);
        tried.retain(|kept| (&*kept.handler, &kept.stream) != (handler, stream));
    }

    /// The alerts raised of events that wait.
    pub(crate) fn alerts(&self) -> &Arc<Alerts> {
        &self.alerts
    }

    /// `component`'s call about `stream` was given up, `running` for as long as
    /// it goes on.
    pub(crate) fn given_up(&self, component: &str, stream: &Cover, running: Weak<()>) {
        let mut given_up = (self.given_up.lock()).unwrap_or_else(PoisonError::into_inner);
        given_up.push(GivenUp {
            component: component.to_string(),
            stream: stream.clone(),
            running,
            letter: None,
        });
    }

    /// Whether a call of `component` about `stream` that was given up still
    /// runs.
    pub(crate) fn still_runs(&self, component: &str, stream: &Cover) -> bool {
        self.of_call(component, stream, |_| ()).is_some()
    }

    /// The dead letter of `stream`'s event at `sequence` was kept: until a call of
    /// `component` that still runs about it has ended, that says it all
    /// ([`RuntimeMemory::has_letter`]).
    pub(crate) fn letter_kept(&self, component: &str, stream: &Cover, sequence: u64) {
        self.of_call(component, stream, |call| call.letter = Some(sequence));
    }

    /// Whether `stream`'s event at `sequence` has its dead letter, and waits for a call
    /// of `component` that still runs.
    pub(crate) fn has_letter(&self, component: &str, stream: &Cover, sequence: u64) -> bool {
        let letter = self.of_call(component, stream, |call| call.letter);
        letter.flatten() == Some(sequence)
    }

    /// What `told` says of the call of `component` about `stream` that was given
    /// up and still runs, if there is one: no second is made meanwhile.
    fn of_call<T>(
        &self,
        component: &str,
        stream: &Cover,
        told: impl FnOnce(&mut GivenUp) -> T,
    ) -> Option<T> {
        let mut given_up = (self.given_up.lock()).unwrap_or_else(PoisonError::into_inner);
        given_up.retain(|call| call.running.strong_count() > 0);
        let mut calls = given_up.iter_mut();
        let call = calls.find(|call| call.component == component && call.stream == *stream)?;
        Some(told(call))
    }
}
