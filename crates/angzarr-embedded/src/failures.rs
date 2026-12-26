//! What the runtime remembers of its components in memory, never in the
//! store (decision 14.165).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError, Weak};

use angzarr_proto::v1::{Cover, EventPage};

use crate::event_handler::Answered;
use crate::event_handlers::Runs;
use crate::sync::Listening;

/// What a runtime holds about its components in memory, never in its
/// store (decision 14.165), so a restart starts with an empty one: which event
/// handlers run on tasks of their own, which calls of business logic were given
/// up and still run, and which synchronous calls listen for their answers.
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
    /// The synchronous calls under way.
    listening: Mutex<Vec<Weak<Listening>>>,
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

    /// `listening` hears of what is handled for as long as it is held.
    pub(crate) fn listens(&self, listening: &Arc<Listening>) {
        let mut all = (self.listening.lock()).unwrap_or_else(PoisonError::into_inner);
        all.retain(|one| one.strong_count() > 0);
        all.push(Arc::downgrade(listening));
    }

    /// `handler` has handled `stream`'s event `page`, and answered it this.
    pub(crate) fn handled(
        &self,
        handler: &str,
        stream: &Cover,
        page: &EventPage,
        answer: &Answered,
    ) {
        let all = (self.listening.lock()).unwrap_or_else(PoisonError::into_inner);
        for listening in all.iter().filter_map(Weak::upgrade) {
            listening.hear(handler, stream, page, answer);
        }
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
