//! Where each of a hub's subscriptions stands: whether its transport is
//! attached in a serve, and which of its streams are held. The bus's part
//! of a component's readiness (decision 14.159; angzarr-project's
//! `bus-interface.md` §2.3), a second status beside `grpc.health.v1`,
//! which it never changes. This crate serves no health service. And the
//! way in for a catch-up an operator triggers on a served subscription
//! ([`Standing::catch_up`], decision 14.166).
//!
//! A subscription is **current** while it is served and none of its
//! streams is held:
//!
//! - it is **served** from the moment its transport says it is attached
//!   in a serve (what is committed from then on is delivered) until that
//!   serve returns or is dropped. Served is not caught up: a serve, a
//!   rejoin or a restart catches up at most what changed since its
//!   restart cursor (decision 14.166 as amended; [`Hub::restarting`](crate::Hub::restarting)),
//!   asked as a triggered catch-up is. A stream is caught up when an event
//!   of it arrives (the lane fills it from its position first), or when
//!   an operator triggers it;
//! - a stream is **held** from the moment its handler's failure keeps its
//!   position at the failure (a handler's answer held, under any retry
//!   policy, or a sequence missing at the retry cap, dead-lettered with the
//!   position kept) until its position moves. The held streams are named,
//!   so a host tells a handler that is stuck from one that is busy.
//!
//! The rest of a readiness is the letters (DEGRADED, UNDELIVERED), which
//! the store counts (`angzarr_ports::DeadLetterStore::letter_counts`):
//! [`Standing::readiness`] takes them, and answers the component's
//! `ComponentReadiness`. No condition says a subscription is caught up,
//! or behind (decision 14.166).
//!
//! **A triggered catch-up** ([`Standing::catch_up`]) asks the serve
//! running a subscription to hand one stream up to a head the caller
//! read: placed in the stream's lane as a delivery of the head's last
//! event (a reference), so the lane fills it from its position and hands
//! each event once, in order, beside whatever arrives for the stream
//! meanwhile. It waits for a serve that runs the subscription: one asked
//! while none does, or whose serve ends first, is taken by the next. Once
//! a serve has ended on a store lost for good ([`Lost`](crate::Lost),
//! decision 14.164), no serve of the bus runs again (only a restart of
//! the runtime mends the store), so every catch-up asked then or after is
//! answered with the loss at once, never left waiting. Once the hub is
//! gone (dropped: an App's at its shutdown), no serve of it runs either,
//! and every catch-up asked then or after is answered at once, its
//! subscription's component stopped (`ANGZARR_REASON_COMPONENT_STOPPED`). An ask nobody
//! waits on ([`Standing::ask`]) is never answered held: the serve asks it
//! again itself once the hold's delay has passed, as a broker redelivers
//! a delivery it was told to hold.
//!
//! [`Standing`] is a handle: cloneable, any task. A host reads it the two
//! ways a health service answers: now ([`Standing::readiness`],
//! [`Standing::is`]), and woken at a change ([`Standing::changed`],
//! [`Standing::wait`]). It needs no runtime (std's `Mutex` and `Waker`,
//! through [`CommitSignal`]), so it serves wasm and native alike.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use angzarr_ports::{CommitSignal, CommitWait, Holds, LetterCount};
use angzarr_proto::v1::{reason_args, AngzarrReason, ComponentKind, ComponentReadiness, Cover};
use coded_diagnostic::Report as Cause;

use super::transport::Settle;

/// Where one subscription stands: served or not, and its held streams,
/// each once, in the order held.
#[derive(Default)]
struct Place {
    served: bool,
    held: Vec<Cover>,
}

/// What a triggered catch-up of one stream came to
/// ([`Standing::catch_up`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Filled {
    /// How the delivery placed at the head's last event settled: handled
    /// (the stream handed up to the head, or covered already), held (a
    /// failure holds the stream, its position kept), or dead-lettered.
    pub settle: Settle,
    /// How many of the stream's events the fill dead-lettered and moved
    /// past, or gave up on at the retry cap, while it ran.
    pub lettered: u32,
}

/// A catch-up asked and not yet answered.
pub(crate) struct Asked {
    pub(crate) subscription: String,
    pub(crate) stream: Cover,
    pub(crate) head: u64,
    /// Asked again by the serve after a held answer's delay, never
    /// answered held: an ask nobody waits on ([`Standing::ask`]).
    pub(crate) renewed: bool,
    answer: Arc<Answer>,
}

/// What an asked catch-up came to: filled, or the cause of the store lost
/// for good that ended the serve which would have run it.
type Answered = Result<Filled, Cause>;

/// Where an asked catch-up's answer is left, and the bell rung with it.
#[derive(Default)]
struct Answer {
    filled: Mutex<Option<Answered>>,
    rung: CommitSignal,
}

/// Every subscription's place, by name, the catch-ups asked, and the
/// signals rung at each change.
#[derive(Default)]
struct Shared {
    places: Mutex<BTreeMap<String, Place>>,
    /// Each subscription's source aggregates, from its subscribe on: kept
    /// across serves.
    sources: Mutex<BTreeMap<String, Vec<String>>>,
    asked: Mutex<VecDeque<Asked>>,
    /// The cause of the store lost for good a serve ended on: no serve of
    /// the bus runs again.
    lost: Mutex<Option<Cause>>,
    /// Whether its hub is gone: no serve of it runs again.
    ended: Mutex<bool>,
    changed: CommitSignal,
    /// Rung when a catch-up is asked, or a subscription attached.
    asking: CommitSignal,
}

/// Where each of a hub's subscriptions stands. See the module.
#[derive(Clone, Default)]
pub struct Standing {
    shared: Arc<Shared>,
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // Nothing panics under the lock with the state half-changed.
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Standing {
    /// No subscription served, none held.
    pub(crate) fn new() -> Standing {
        Standing::default()
    }

    fn lock(&self) -> MutexGuard<'_, BTreeMap<String, Place>> {
        locked(&self.shared.places)
    }

    /// Change `name`'s place by `change`, and ring the change.
    fn change(&self, name: &str, change: impl FnOnce(&mut Place)) {
        change(self.lock().entry(name.to_string()).or_default());
        self.shared.changed.notify();
    }

    /// Whether subscription `name` is current now: served, and no stream
    /// of its held. False for a name the hub does not serve. Current is
    /// neither caught up nor ready: its letters may still leave it degraded
    /// or undelivered ([`Standing::readiness`]).
    pub fn is(&self, name: &str) -> bool {
        (self.lock().get(name)).is_some_and(|place| place.served && place.held.is_empty())
    }

    /// The streams of subscription `name` held now, in the order held.
    pub fn held(&self, name: &str) -> Vec<Cover> {
        (self.lock().get(name)).map_or_else(Vec::new, |place| place.held.clone())
    }

    /// The aggregates subscription `name` reads, once it is subscribed;
    /// `None` for a name the hub does not hold.
    pub fn sources(&self, name: &str) -> Option<Vec<String>> {
        locked(&self.shared.sources).get(name).cloned()
    }

    /// The names of the subscriptions subscribed, in name order.
    pub fn names(&self) -> Vec<String> {
        locked(&self.shared.sources).keys().cloned().collect()
    }

    /// Subscription `name`'s readiness now, as component `kind`, its letters
    /// counted as `letters` (the store's,
    /// `angzarr_ports::LetterCounts::of`), `halted` as its runtime's
    /// failure setting has it (decision 14.163): degraded while a stream
    /// of its is held, the held streams named, the counts whatever the
    /// conditions, and halted besides when it is. No condition says it is
    /// caught up (decision 14.166).
    pub fn readiness(
        &self,
        name: &str,
        kind: ComponentKind,
        letters: LetterCount,
        halted: bool,
    ) -> ComponentReadiness {
        let streams = self.held(name);
        let holds = Holds { streams, halted };
        letters.readiness(name, kind, holds)
    }

    /// A wait armed now, resolved at the next change of any subscription's
    /// place: a host reads [`Standing::readiness`] again then. Arm it
    /// before reading, so a change between the read and the wait is not
    /// missed. A letter kept or removed is the store's change, not this
    /// one: a host watching the counts waits on the store's commits too.
    pub fn changed(&self) -> CommitWait {
        self.shared.changed.wait()
    }

    /// Resolves once subscription `name` is current ([`Standing::is`]): at
    /// once if it is. It does not resolve for a serve that stops first; a
    /// host waits on it beside its own stop.
    pub async fn wait(&self, name: &str) {
        loop {
            // Armed before the read: a change after it resolves the wait.
            let changed = self.changed();
            if self.is(name) {
                return;
            }
            changed.await;
        }
    }

    /// Subscription `name` handed `stream` up to `head` (the next sequence
    /// the caller read for it) by the serve that runs it, through the
    /// stream's lane, as an arriving event's catch-up hands it (see the
    /// module). Resolves with what the fill came to once it settled; it
    /// waits for a serve that runs `name`, and is taken by the next serve
    /// if one ends first. A head at or below the subscription's position
    /// hands nothing, settled handled.
    ///
    /// # Errors
    ///
    /// The cause of the store lost for good that ended a serve of the bus
    /// (decision 14.164), or, once the hub is gone, its subscription's
    /// component stopped (`ANGZARR_REASON_COMPONENT_STOPPED`): no serve
    /// runs it, now or later.
    pub async fn catch_up(&self, name: &str, stream: Cover, head: u64) -> Result<Filled, Cause> {
        let answer = self.queue(name, stream, head, false);
        loop {
            let rung = answer.rung.wait();
            if let Some(answered) = locked(&answer.filled).clone() {
                return answered;
            }
            rung.await;
        }
    }

    /// [`Standing::catch_up`], its answer not waited for: what a drain
    /// asks of every stream it waits on, watching the reports instead.
    /// Never answered held: a fill held is asked again by the serve once
    /// the hold's delay has passed, until it settles otherwise.
    pub fn ask(&self, name: &str, stream: Cover, head: u64) {
        self.queue(name, stream, head, true);
    }

    /// A catch-up of `stream` to `head` asked of subscription `name`,
    /// `renewed` as [`Asked::renewed`] says: its answer, filled once it
    /// settled.
    fn queue(&self, name: &str, stream: Cover, head: u64, renewed: bool) -> Arc<Answer> {
        let answer = Arc::new(Answer::default());
        let asked = Asked {
            subscription: name.to_string(),
            stream,
            head,
            renewed,
            answer: Arc::clone(&answer),
        };
        self.again(asked);
        answer
    }

    /// Subscription `name` reads `sources`.
    pub(crate) fn subscribed(&self, name: &str, sources: &[String]) {
        let mut known = locked(&self.shared.sources);
        known.insert(name.to_string(), sources.to_vec());
    }

    /// Subscription `name`'s transport is attached in a serve: served.
    pub(crate) fn attached(&self, name: &str) {
        self.change(name, |place| place.served = true);
        self.shared.asking.notify();
    }

    /// `stream` of subscription `name` is held: its position stays at a
    /// failure.
    pub(crate) fn hold(&self, name: &str, stream: &Cover) {
        if (self.lock().get(name)).is_some_and(|place| place.held.contains(stream)) {
            return;
        }
        self.change(name, |place| place.held.push(stream.clone()));
    }

    /// `stream` of subscription `name` is no longer held: its position
    /// moved.
    pub(crate) fn release(&self, name: &str, stream: &Cover) {
        if !(self.lock().get(name)).is_some_and(|place| place.held.contains(stream)) {
            return;
        }
        self.change(name, |place| place.held.retain(|held| held != stream));
    }

    /// `names` are no longer served: none holds a stream. What they were
    /// asked and have not answered stays asked, for the next serve.
    pub(crate) fn clear<'n>(&self, names: impl IntoIterator<Item = &'n str>) {
        {
            let mut places = self.lock();
            for name in names {
                places.remove(name);
            }
        }
        self.shared.changed.notify();
    }

    /// A wait armed now, resolved when a catch-up is next asked or a
    /// subscription attached.
    pub(crate) fn asking(&self) -> CommitWait {
        self.shared.asking.wait()
    }

    /// The catch-ups asked of the subscriptions `serves` says it runs now,
    /// taken out: the rest stay asked.
    pub(crate) fn take(&self, serves: impl Fn(&str) -> bool) -> Vec<Asked> {
        let mut asked = locked(&self.shared.asked);
        let mut taken = Vec::new();
        let mut left = VecDeque::new();
        for one in asked.drain(..) {
            match serves(&one.subscription) {
                true => taken.push(one),
                false => left.push_back(one),
            }
        }
        *asked = left;
        taken
    }

    /// `asked` answered `filled`.
    pub(crate) fn answer(&self, asked: Asked, filled: Filled) {
        settle(asked, Ok(filled));
    }

    /// `asked`, not yet taken, or taken and not answered (its serve ended
    /// first), asked again, for the next serve; answered with the loss at
    /// once when a serve has ended on a store lost for good.
    pub(crate) fn again(&self, asked: Asked) {
        let mut queued = locked(&self.shared.asked);
        if let Some(cause) = locked(&self.shared.lost).clone() {
            drop(queued);
            settle(asked, Err(cause));
            return;
        }
        if *locked(&self.shared.ended) {
            drop(queued);
            let cause = stopped(&asked.subscription);
            settle(asked, Err(cause));
            return;
        }
        queued.push_back(asked);
        drop(queued);
        self.shared.asking.notify();
    }

    /// A serve of the bus ended on a store lost for good, `cause` its
    /// cause: no serve runs again, so every catch-up asked, and every one
    /// asked from now on, is answered with it (see the module).
    pub(crate) fn lost(&self, cause: Cause) {
        let cause = locked(&self.shared.lost).get_or_insert(cause).clone();
        let asked: Vec<Asked> = locked(&self.shared.asked).drain(..).collect();
        for one in asked {
            settle(one, Err(cause.clone()));
        }
    }

    /// Its hub is gone (dropped): no serve of it runs again, so every
    /// catch-up asked, and every one asked from now on, is answered at
    /// once, its subscription's component stopped (see the module).
    pub(crate) fn ended(&self) {
        let asked: Vec<Asked> = {
            let mut queued = locked(&self.shared.asked);
            *locked(&self.shared.ended) = true;
            queued.drain(..).collect()
        };
        for one in asked {
            let cause = stopped(&one.subscription);
            settle(one, Err(cause));
        }
    }
}

/// Why a catch-up asked of `subscription` is answered unfilled once its
/// hub is gone: the spec's `ANGZARR_REASON_COMPONENT_STOPPED`, a call to a
/// component arriving once it has stopped, naming it.
#[derive(Debug)]
struct Stopped<'s> {
    component: &'s str,
}

impl std::fmt::Display for Stopped<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl coded_diagnostic::Diagnostic for Stopped<'_> {
    fn code(&self) -> &str {
        AngzarrReason::ComponentStopped.as_str_name()
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        vec![(reason_args::COMPONENT, self.component.into())]
    }
}

/// The cause a catch-up of `subscription` is answered with once its hub
/// is gone ([`Stopped`]).
fn stopped(subscription: &str) -> Cause {
    Cause::of(&Stopped {
        component: subscription,
    })
}

/// `asked`'s answer left, and its bell rung.
fn settle(asked: Asked, answered: Answered) {
    *locked(&asked.answer.filled) = Some(answered);
    asked.answer.rung.notify();
}

#[cfg(test)]
#[path = "standing.test.rs"]
mod tests;
