//! What the runtime remembers of its components in memory, never in the
//! store (decision 14.165).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError, Weak};

use angzarr_proto::v1::{Cover, EventPage};
use futures_channel::mpsc::UnboundedSender;

use crate::event_handlers::Runs;
use crate::given_again::GivenAgain;
use crate::sync::Listening;
use crate::{CodedError, Letter};

/// What a runtime holds about its components in memory, never in its
/// store (decision 14.165), so a restart starts with an empty one: which event
/// handlers run on tasks of their own, which calls of business logic were given
/// up and still run, how often an event crashed its handler, and which synchronous calls listen for their answers.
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
    /// The tries and the crashes of each event that is not handled yet: one for each stream
    /// of a handler, for it is at one event of it, and one for each event that it went on
    /// past.
    counted: Mutex<Vec<Counted>>,
    /// The connections that are down of the handlers here, each by its handler and
    /// which of the handler's it is (`crate::feeds`).
    down: Mutex<BTreeSet<(String, usize)>>,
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

/// The event of `stream` at `sequence` at `handler`, for what is counted of it: the one
/// that the handler is at there, or one that it went on past.
#[derive(Clone, Copy)]
pub(crate) struct EventAt<'a> {
    pub(crate) handler: &'a str,
    pub(crate) stream: &'a Cover,
    pub(crate) sequence: u64,
    pub(crate) behind: bool,
}

/// What is counted of an event.
struct Counted {
    handler: String,
    stream: Cover,
    sequence: u64,
    behind: bool,
    /// How often its handling crashed.
    crashes: u32,
    /// How many tries of it were begun.
    begun: u32,
}

impl Counted {
    /// Whether it is of `event`, or of another that the handler was at in that place.
    fn is_in_place_of(&self, event: &EventAt<'_>) -> bool {
        let place = (&*self.handler, &self.stream, self.behind);
        place == (event.handler, event.stream, event.behind)
            && (!self.behind || self.sequence == event.sequence)
    }
}

/// A call of `component`'s logic about `stream`, given up.
struct GivenUp {
    component: String,
    stream: Cover,
    /// Held by the call's task: gone, the call has ended.
    running: Weak<()>,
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

    /// The handling of `event` crashed once more: how often it has by now.
    pub(crate) fn crashed(&self, event: EventAt<'_>) -> u32 {
        self.counted(event, |counted| {
            counted.crashes = counted.crashes.saturating_add(1);
            counted.crashes
        })
    }

    /// How many tries of `event` were begun.
    pub(crate) fn begun(&self, event: EventAt<'_>) -> u32 {
        let counted = self.counted.lock().unwrap_or_else(PoisonError::into_inner);
        let mut counted = counted.iter().filter(|one| one.is_in_place_of(&event));
        let its = counted.find(|one| one.sequence == event.sequence);
        its.map_or(0, |counted| counted.begun)
    }

    /// `begun` kept for [`RuntimeMemory::begun`].
    pub(crate) fn keep_begun(&self, event: EventAt<'_>, begun: u32) {
        self.counted(event, |counted| counted.begun = begun);
    }

    /// What `does` answers of what is counted of `event`: from nothing, if the handler was
    /// at another before.
    fn counted<T>(&self, event: EventAt<'_>, does: impl FnOnce(&mut Counted) -> T) -> T {
        let mut counted = self.counted.lock().unwrap_or_else(PoisonError::into_inner);
        let place = counted.iter().position(|one| one.is_in_place_of(&event));
        let place = place.filter(|place| counted[*place].sequence == event.sequence);
        let place = place.unwrap_or_else(|| {
            counted.retain(|one| !one.is_in_place_of(&event));
            counted.push(Counted {
                handler: event.handler.to_string(),
                stream: event.stream.clone(),
                sequence: event.sequence,
                behind: event.behind,
                crashes: 0,
                begun: 0,
            });
            counted.len() - 1
        });
        does(&mut counted[place])
    }

    /// `event` is handled, or given up: what is counted of it goes.
    pub(crate) fn forget(&self, event: EventAt<'_>) {
        let mut counted = self.counted.lock().unwrap_or_else(PoisonError::into_inner);
        counted.retain(|one| !one.is_in_place_of(&event));
    }

    /// `component`'s call about `stream` was given up, `running` for as long as
    /// it goes on.
    pub(crate) fn given_up(&self, component: &str, stream: &Cover, running: Weak<()>) {
        let mut given_up = (self.given_up.lock()).unwrap_or_else(PoisonError::into_inner);
        given_up.push(GivenUp {
            component: component.to_string(),
            stream: stream.clone(),
            running,
        });
    }

    /// Whether a call of `component` about `stream` that was given up still
    /// runs: no second is made meanwhile.
    pub(crate) fn still_runs(&self, component: &str, stream: &Cover) -> bool {
        let mut given_up = (self.given_up.lock()).unwrap_or_else(PoisonError::into_inner);
        given_up.retain(|call| call.running.strong_count() > 0);
        let mut calls = given_up.iter();
        calls.any(|call| call.component == component && call.stream == *stream)
    }
}
