//! A store's event handlers, running: each on tasks of its own, woken by what a
//! save answers waits for it ([`EventHandlers`]). Beside them runs the publisher, where the
//! host publishes ([`crate::Settings::publish_to`]), which hears of each save as they do.
//!
//! Their events come from outside the process besides, where the host says from where
//! ([`crate::Settings::fed_by`]): those of another program's aggregates.
//!
//! No call runs a handler. A call's answer is its own commit; what the handlers
//! make of it comes after, and one that is slow or held delays neither the
//! caller nor another handler. A caller that needs it waits by name:
//!
//! - the handlers a synchronous call names
//!   ([`Kernel::handle_sync`](crate::Kernel::handle_sync)): its own events;
//! - [`EventHandlers::caught_up`]: everything committed so far;
//! - [`EventHandlers::quiet`]: everything, and all it leads to.
//!
//! **At a start** each handler is handed what was saved for it and it has not had: what a
//! crash, a stop or a suspension left ([`Hub`]). Over a store that other copies use
//! ([`Store::is_shared`]) what waits is looked for every ten seconds too, for a copy that is
//! gone for good starts no more. So is the event of a dead letter that was given again
//! ([`super::given_again`]). Nothing is compared, and nothing else is caught up or tried again:
//! a handler that is new hears of a stream when something is recorded on it, or when a person
//! asks ([`Kernel::catch_up`]), and what is a dead letter waits likewise.
//!
//! **At a stop** nothing more is taken of a broker, and what it brought that no step has
//! begun goes back, for another copy of the handler. What is pending otherwise is handed
//! out for as long as the host allows ([`EventHandlers::shutdown`]). What is left keeps
//! its position, and is handed at the next start or by another copy. Who waits for a handler then is
//! answered that it is stopped, as its steps are cut off.

use std::convert::Infallible;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use angzarr_bus::event_hub::{self, AnyFeed, Called, Events, Hub, Parts, Positions, StreamKey};
use angzarr_bus::{Stop, StopHandle};
use angzarr_ports::buffer::Buffer;
use angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_ports::trace::{self, Traces};
use angzarr_ports::{
    Backoff, BoxFuture, DeadLetterStore, Delete, EventRead, MaybeSend, MaybeSync, SignedDuration,
    Spawn, Store, Time, TimeLimit, Touched,
};
use angzarr_proto::unreachable::Logic;
use angzarr_proto::v1::AngzarrReason;
use angzarr_router::error::CodedError;
use angzarr_router::Deadline;
use coded_diagnostic::Report as Cause;
use futures_util::future::{join_all, Shared};
use futures_util::FutureExt as _;

use super::buffered::Buffered;
use super::event_handler::{Answered, EventHandler, Telling};
use super::feeds::Keeping;
use super::given_again::Giving;
use super::handle::Kernel;
use super::log;
use super::misconfigured::Misconfigured;
use super::outbox_measures::Measured;
use super::publish::{Publishing, PUBLISHER};
use super::settings::Settings;
use super::sources::Sources;
use super::taken_by_none;
use super::trace_steps;
use crate::Timestamp;

/// What a hub answers of a stream it was asked for; none, it was not asked.
pub(crate) type Asked = Option<Answering>;

/// What a hub is to answer.
pub(crate) type Answering = BoxFuture<'static, Result<Called<Answered>, CodedError>>;

/// One event handler that runs on tasks of its own, as the kernel reaches it.
pub(crate) trait Runs: MaybeSend + MaybeSync {
    /// [`Hub::told`]. At head 0 nobody knows what became of a save there: the handler looks
    /// once that has ended.
    fn told(&self, saved: Touched);

    /// [`Hub::call`]; answered `ANGZARR_REASON_COMPONENT_STOPPED` once it is
    /// [`cut`](Self::cut), whatever its logic does then, and with the failure
    /// where a full disk keeps the events from being saved.
    fn call(&self, stream: &StreamKey, head: u64, deadline: Deadline) -> Asked;

    /// [`Hub::backfill`]; as of [`call`](Self::call) on a full disk.
    fn backfill(&self, stream: &StreamKey, sequence: u64) -> Asked;

    /// [`Hub::put_back`]; as of [`call`](Self::call) on a full disk.
    fn put_back(&self, stream: &StreamKey, sequence: u64) -> Asked;

    /// [`Hub::quiet`].
    fn quiet(&self) -> BoxFuture<'static, u64>;

    /// [`Hub::oldest`]; none of one that no broker brings anything.
    fn oldest(&self) -> Option<Timestamp> {
        None
    }

    /// [`Hub::attach`]; at its end at once, where it is stopped.
    fn attach(&self, feed: AnyFeed) -> BoxFuture<'static, Result<(), Cause>>;

    /// [`Hub::leave`]. Again, it does nothing.
    fn leave(&self);

    /// [`Hub::cut`], fired. Again, it does nothing.
    fn cut(&self);

    /// [`Hub::stop`]. Whoever asks waits for the one end, and finishes it where
    /// another was dropped at it.
    fn stop(&self) -> BoxFuture<'static, usize>;
}

/// A handler, and the hub that runs it.
struct Started<S: Store + Delete + DeadLetterStore + 'static> {
    handler: Arc<EventHandler<S>>,
    hub: Hub<EventHandler<S>>,
    /// How many streams it works on at once.
    at_once: NonZeroUsize,
}

impl<S: Store + Delete + DeadLetterStore + 'static> Started<S> {
    /// `called` for `stream`'s events below `head`, of the hub, unless the disk
    /// keeps them from being saved ([`EventHandler::unsaved`]): the hub goes on
    /// with them by itself.
    fn answered(&self, (stream, head): (&StreamKey, u64), called: Answering) -> Answering {
        let (handler, stream) = (Arc::clone(&self.handler), stream.clone());
        let places = self.at_once.get();
        let unsaved = async move { Ok(handler.unsaved(&stream, head, places).await) };
        Box::pin(first(called, Box::pin(unsaved)))
    }
}

/// A handler's hub.
struct Running<S: Store + Delete + DeadLetterStore + 'static> {
    name: String,
    hub: Mutex<State<Started<S>>>,
    cutting: StopHandle,
    cut: Stop,
    traces: Arc<dyn Traces>,
    /// As of [`Hears::woken`].
    woken: bool,
}

/// Where `H` is.
pub(crate) enum State<H> {
    Runs(H),
    /// Its end, once it is stopped: on how many streams it left something.
    Ends(Shared<BoxFuture<'static, usize>>),
}

impl<S: Store + Delete + DeadLetterStore + 'static> Running<S> {
    /// `asked` of the hub; `stopped`, once there is none. No future is made
    /// under the lock that borrows the hub.
    fn hub<T>(&self, asked: impl FnOnce(&Started<S>) -> T, stopped: T) -> T {
        asked_of(&self.hub, asked, stopped)
    }

    /// What `asked` of the hub answers, asked for what a message brought the trace of,
    /// or else for whoever stands at the present step.
    fn traced<T>(&self, asked: impl FnOnce() -> T) -> T {
        let from = trace::taken().or_else(|| trace_steps::present(&*self.traces));
        trace::within(from, asked)
    }

    /// What whoever waits for it is told once it is cut.
    fn stopped(&self) -> CodedError {
        let whose = Logic::Component(&self.name).args();
        CodedError::spec(AngzarrReason::ComponentStopped, whose)
    }
}

/// `value`, at once.
pub(crate) fn now<T: MaybeSend + 'static>(value: T) -> BoxFuture<'static, T> {
    Box::pin(std::future::ready(value))
}

impl<S: Store + Delete + DeadLetterStore + 'static> Runs for Running<S> {
    fn told(&self, saved: Touched) {
        if self.woken {
            let tell = |on: &Started<S>| {
                if saved.head == 0 {
                    (on.handler.unsure()).insert(saved.stream.clone(), Arc::default());
                }
                on.hub.told(saved);
            };
            self.hub(tell, ());
        }
    }

    fn call(&self, stream: &StreamKey, head: u64, deadline: Deadline) -> Asked {
        let stopped = Err(self.stopped());
        let call = |on: &Started<S>| {
            let called = self.traced(|| on.hub.call(stream, head, deadline));
            Some(on.answered((stream, head), called))
        };
        let called = match self.hub(call, None) {
            Some(called) => called,
            None => return Some(now(stopped)),
        };
        let cut = self.cut.fired().map(|()| stopped);
        Some(Box::pin(first(called, Box::pin(cut))))
    }

    fn backfill(&self, stream: &StreamKey, sequence: u64) -> Asked {
        let call = |on: &Started<S>| {
            let called = self.traced(|| on.hub.backfill(stream, sequence));
            Some(on.answered((stream, sequence.saturating_add(1)), called))
        };
        self.hub(call, None)
    }

    fn put_back(&self, stream: &StreamKey, sequence: u64) -> Asked {
        let call = |on: &Started<S>| {
            let called = self.traced(|| on.hub.put_back(stream, sequence));
            Some(on.answered((stream, sequence.saturating_add(1)), called))
        };
        self.hub(call, None)
    }

    fn quiet(&self) -> BoxFuture<'static, u64> {
        self.hub(|on| Box::pin(on.hub.quiet()), now(0))
    }

    fn oldest(&self) -> Option<Timestamp> {
        self.hub(|on| on.hub.oldest(), None)
    }

    fn attach(&self, feed: AnyFeed) -> BoxFuture<'static, Result<(), Cause>> {
        let on = |on: &Started<S>| -> BoxFuture<'static, Result<(), Cause>> {
            Box::pin(on.hub.attach(feed))
        };
        self.hub(on, now(Ok(())))
    }

    fn leave(&self) {
        self.hub(|on| on.hub.leave(), ());
    }

    fn cut(&self) {
        // The hub's answers first: they say more.
        if let Some(steps) = self.hub(|on| Some(on.hub.cut()), None) {
            steps.fire();
        }
        self.cutting.fire();
    }

    fn stop(&self) -> BoxFuture<'static, usize> {
        stopped(&self.hub, |on| Box::pin(on.hub.stop()))
    }
}

/// `asked` of what runs in `state`; `stopped`, once there is none.
pub(crate) fn asked_of<H, T>(
    state: &Mutex<State<H>>,
    asked: impl FnOnce(&H) -> T,
    stopped: T,
) -> T {
    match &*state.lock().unwrap_or_else(PoisonError::into_inner) {
        State::Runs(on) => asked(on),
        State::Ends(_) => stopped,
    }
}

/// What runs in `state` stopped by `stop`, if it runs yet: its end, as of [`Runs::stop`].
pub(crate) fn stopped<H>(
    state: &Mutex<State<H>>,
    stop: impl FnOnce(H) -> BoxFuture<'static, usize>,
) -> BoxFuture<'static, usize> {
    let mut state = state.lock().unwrap_or_else(PoisonError::into_inner);
    let ends = match std::mem::replace(&mut *state, State::Ends(now(0).shared())) {
        State::Runs(on) => stop(on).shared(),
        State::Ends(ends) => ends,
    };
    *state = State::Ends(ends.clone());
    Box::pin(ends)
}

/// The pauses of a stream that is held ([`OnTasks::retry`]) unless the host says otherwise:
/// 1 s, each 1.6 times the one before, at most 10 minutes, up to a fifth of each taken off at
/// random. So a short failure is over soon, and a long one costs few calls.
// @spec BUS-STUCK-010
pub const PAUSES: Backoff = Backoff {
    initial: SignedDuration::from_secs(1),
    multiplier: 1.6,
    max: SignedDuration::from_secs(600),
    jitter: 0.2,
};

/// What a store's event handlers run on: the host's.
pub struct OnTasks<'a> {
    /// Where their tasks go.
    pub spawn: &'a dyn Spawn,
    /// The pauses between the tries of a stream that is held ([`PAUSES`]).
    pub retry: Backoff,
    /// The delays between the tries of what every stream waits for: a connection that brings
    /// events, and the broker that is given them.
    pub reconnect: Backoff,
    /// While these hold UNWRITABLE for the store, no step begins; the host sets STOPPING
    /// before it stops them ([`EventHandler::paused_by`]).
    pub conditions: &'a RuntimeConditions,
    /// Told of each attempt that failed, and what became of it ([`Telling`]).
    pub told: Telling,
}

/// What the hearers of one store are started with.
struct Starting<'a> {
    kernel: &'a Kernel,
    on: &'a OnTasks<'a>,
    time: Arc<dyn Time>,
    hears: &'a Hears,
}

impl Starting<'_> {
    /// `handler` begun on a hub of its own, which reads in `events` what no message brings. If a
    /// broker brings its events, it knows so whether or not that can be reached yet.
    fn handler<S, R>(
        &self,
        handler: EventHandler<S>,
        events: &Arc<Events<R>>,
    ) -> (String, Arc<dyn Runs>)
    where
        S: Store + Delete + DeadLetterStore + 'static,
        R: EventRead + 'static,
    {
        let name = handler.name().to_string();
        let handler =
            (handler.paused_by(self.on.conditions.clone())).telling(Arc::clone(&self.on.told));
        let handler = Arc::new(handler);
        let at_once = self.kernel.settings().streams_at_once(&name);
        let parts = Parts {
            positions: (self.hears.positions)(handler.positions()),
            handler: Arc::clone(&handler),
            events: Arc::clone(events),
            instances: at_once,
            retry: self.on.retry,
        };
        let sources = self.kernel.registry().sources_of(&name);
        let shared = (self.kernel.settings().fed().iter()).any(|by| by.shares(&sources));
        self.begun(name.clone(), |spawn| {
            let hub = event_hub::start(&name, parts, spawn, Arc::clone(&self.time));
            if shared {
                hub.is_a_brokers();
            }
            let (cutting, cut) = angzarr_bus::stop();
            Arc::new(Running {
                name,
                hub: Mutex::new(State::Runs(Started {
                    handler,
                    hub,
                    at_once,
                })),
                cutting,
                cut,
                traces: Arc::clone(self.kernel.settings().traced_by()),
                woken: self.hears.woken,
            })
        })
    }

    /// The hearer that `start` starts as `name`, known to the kernel by that name before its
    /// tasks run: from here on a save finds it, and what was saved before, its start reads.
    fn begun(
        &self,
        name: String,
        start: impl FnOnce(&dyn Spawn) -> Arc<dyn Runs>,
    ) -> (String, Arc<dyn Runs>) {
        let begins = Begins::default();
        let runs = start(&begins);
        self.kernel.memory().runs_on_tasks(&name, &runs);
        begins.on(self.on.spawn);
        (name, runs)
    }
}

/// What each handler hears of its streams by.
pub(crate) struct Hears {
    /// By each save that leaves something for it. If not, whoever runs it tells it.
    pub(crate) woken: bool,
    /// Its positions, which say what waits for it as it starts
    /// ([`Positions::open`]).
    pub(crate) positions: fn(Arc<dyn Positions>) -> Arc<dyn Positions>,
}

/// A store's event handlers, running on tasks of their own. See the module.
///
/// Dropped, they stop, the steps running finished
/// ([`EventHandlers::shutdown`]).
pub struct EventHandlers {
    /// Each, by its name. Kept once they are stopped: a call under way that comes to its wait only
    /// then is told so ([`Runs::call`]).
    pub(crate) running: Vec<(String, Arc<dyn Runs>)>,
    /// Ends the connections that bring them events from outside ([`super::feeds`]).
    disconnect: StopHandle,
    /// Once every one of those has ended.
    disconnected: Shared<BoxFuture<'static, ()>>,
    /// Once what was given again before the start is handed out.
    started: Shared<BoxFuture<'static, ()>>,
    /// What they have yet to do, for a collection of measures.
    measured: Option<Measured>,
    time: Arc<dyn Time>,
    /// The store, by the host's name for it.
    store: String,
    /// The log has what a stop left ([`log::left_at_stop`]).
    told: AtomicBool,
}

impl EventHandlers {
    /// Whether every event handler of `settings`' registry can run over a store of its
    /// application: asked before any store is opened.
    ///
    /// # Errors
    ///
    /// A policy with nothing to handle
    /// ([`Misconfigured::NoInputAggregate`]), or of an aggregate registered
    /// nowhere; and a handler of an aggregate elsewhere whose events are not both read
    /// ([`Remote::events`](crate::Remote::events)) and fed
    /// ([`Settings::fed_by`]) ([`Misconfigured::InputAggregateAbsent`]).
    pub fn admitted(settings: &Settings) -> Result<(), Misconfigured> {
        let registry = settings.registry();
        let mut policies = registry.all_policies();
        if let Some(owner) = policies.find(|owner| owner.sources().is_empty()) {
            return Err(Misconfigured::NoInputAggregate {
                component: owner.name().to_string(),
                kind: owner.kind.as_str_name().to_string(),
            });
        }
        let catalog = registry.catalog();
        let comes = |source: &String| {
            let fed = settings.fed().iter().any(|by| by.brings(source));
            fed && registry.events_elsewhere(source).is_some()
        };
        let absent = |source: &&String| !catalog.is_here(source) && !comes(source);
        let elsewhere = |source: &&String| catalog.is_remote(source) && !comes(source);
        let reacting = (registry.all_policies())
            .map(|owner| (owner.name(), owner.sources().iter().find(absent)));
        let projecting = (registry.projectors().iter())
            .map(|one| (&*one.name, one.sources.iter().find(elsewhere)));
        let mut refused = reacting.chain(projecting);
        match refused.find_map(|(name, source)| Some((name, source?))) {
            Some((component, aggregate)) => Err(Misconfigured::InputAggregateAbsent {
                component: component.to_string(),
                aggregate: aggregate.clone(),
            }),
            None => Ok(()),
        }
    }

    /// Every event handler of `kernel`'s registry started over `store`, handed what
    /// waits there for it, and from here on what a call of `kernel` saves there. `kernel`'s memory knows of
    /// them, so a call on it that names a handler reaches it here. The registry
    /// is one that is [`admitted`](Self::admitted): a handler of another
    /// application's events would hear of none. Once for each memory: of two sets of
    /// handlers on one, a save wakes the later alone.
    pub fn start<S>(kernel: &Kernel, store: &Arc<S>, on: &OnTasks<'_>) -> EventHandlers
    where
        S: Store + Delete + DeadLetterStore + Buffer + 'static,
    {
        let time = Arc::clone(kernel.settings().time());
        let hears = Hears {
            woken: true,
            positions: |kept| kept,
        };
        EventHandlers::told_by(kernel, store, (on, time), &hears)
    }

    /// [`EventHandlers::start`], a held stream's delays waited out on `time`
    /// in place of the kernel's, and each handler told as `hears` says.
    pub(crate) fn told_by<S>(
        kernel: &Kernel,
        store: &Arc<S>,
        (on, time): (&OnTasks<'_>, Arc<dyn Time>),
        hears: &Hears,
    ) -> EventHandlers
    where
        S: Store + Delete + DeadLetterStore + Buffer + 'static,
    {
        let events = Sources::new(Arc::clone(store), kernel);
        let events = Arc::new(Events::new(Arc::new(events)));
        let facts = Arc::new(Events::new(Arc::new(Buffered(Arc::clone(store)))));
        let starting = Starting {
            kernel,
            on,
            time,
            hears,
        };
        let handlers = EventHandler::all(kernel, store).into_iter();
        let handlers = handlers.map(|handler| match handler.is_ingester() {
            true => starting.handler(handler, &facts),
            false => starting.handler(handler, &events),
        });
        let mut running: Vec<_> = handlers.collect();
        let (disconnect, stop) = angzarr_bus::stop();
        let keeping = Keeping {
            kernel,
            retry: on.reconnect,
            time: &starting.time,
            told: &on.told,
            stop: &stop,
        };
        let connections = (running.iter()).flat_map(|(name, runs)| keeping.of(name, runs));
        let connections = connections.map(|kept| spawned(on.spawn, kept));
        let mut beside: Vec<_> = connections.collect();
        if !kernel.registry().catalog().ingesters().is_empty() {
            let tells = taken_by_none::tell(kernel.clone(), Arc::clone(store));
            let tells = first(Box::pin(tells), Box::pin(stop.fired()));
            beside.push(spawned(on.spawn, Box::pin(tells)));
        }
        let (gives, started) = futures_channel::oneshot::channel();
        if !running.is_empty() {
            let giving = Giving::new(kernel, store, (on, &starting.time));
            let giving = first(Box::pin(giving.runs(gives)), Box::pin(stop.fired()));
            beside.push(spawned(on.spawn, Box::pin(giving)));
        }
        let started: BoxFuture<'static, ()> = Box::pin(started.map(drop));
        let disconnected = join_all(beside).map(drop);
        let disconnected: BoxFuture<'static, ()> = Box::pin(disconnected);
        let disconnected = disconnected.shared();
        if let Some(publishing) = Publishing::of(kernel, store, on) {
            let time = Arc::clone(&starting.time);
            running.push(starting.begun(PUBLISHER.to_string(), |spawn| {
                Arc::new(publishing.runs(spawn, time, hears.woken))
            }));
        }
        let names = running.iter().map(|(name, _)| name.clone());
        let ingesters = kernel.registry().catalog().ingesters();
        let names = names.partition(|name| ingesters.contains(name));
        let holds = running
            .iter()
            .map(|(name, runs)| (name.clone(), Arc::downgrade(runs)));
        let holds = holds.collect();
        let settings = kernel.settings();
        let measures = (
            Arc::clone(settings.measured_by()),
            Arc::clone(settings.time()),
        );
        let time = starting.time;
        EventHandlers {
            measured: Measured::start(Arc::clone(store), names, (measures, holds), on.spawn),
            running,
            disconnect,
            disconnected,
            started: started.shared(),
            time,
            store: store.name().to_string(),
            told: AtomicBool::new(false),
        }
    }

    /// Wait until each was handed what waited at the start.
    pub(crate) async fn started(&self) {
        self.started.clone().await;
    }

    /// Wait until no handler owes anything, nor the publisher: every event is handled, and every
    /// event that led to. One that is held is waited for, for as long as it
    /// fails; one whose event was given up is not.
    pub async fn quiet(&self) {
        self.started().await;
        let mut before = Vec::new();
        loop {
            let mut turns = Vec::with_capacity(self.running.len());
            for (_, runs) in &self.running {
                turns.push(runs.quiet().await);
            }
            if turns == before {
                return;
            }
            before = turns;
        }
    }

    /// Stop. What a broker brought and no step has begun goes back to it first
    /// ([`Hub::leave`]). What is pending is handed out, and what that leads to, for no
    /// longer than `within`; then the steps still running are cut off, which a
    /// step handed again makes good, its messages under the same ids. Nothing
    /// more is begun where `within` is zero. A step whose logic blocks its thread
    /// is cut off once that comes back.
    ///
    /// What it leaves is in the log, in one line ([`crate::log`]) `[proposed]`.
    ///
    /// Dropped before its end, it is finished by the next; two at once end
    /// together.
    pub async fn shutdown(&self, within: impl Into<TimeLimit>) {
        let within = Duration::from(within.into());
        self.disconnect.fire();
        self.running.iter().for_each(|(_, runs)| runs.leave());
        if !within.is_zero() {
            first(Box::pin(self.quiet()), self.time.sleep(within)).await;
        }
        // Whatever ended the wait, what runs now had its time.
        self.running.iter().for_each(|(_, runs)| runs.cut());
        let (mut streams, mut handlers) = (0, Vec::new());
        for (name, runs) in &self.running {
            let left = runs.stop().await;
            streams += left;
            handlers.extend((left > 0).then_some(name.as_str()));
        }
        if streams > 0 && !self.told.swap(true, Ordering::Relaxed) {
            log::left_at_stop(&self.store, streams, &handlers.join(", "));
        }
        self.disconnected.clone().await;
        if let Some(measured) = &self.measured {
            measured.ended().await;
        }
    }
}

impl Drop for EventHandlers {
    fn drop(&mut self) {
        self.disconnect.fire();
    }
}

/// `task` run by `spawn`: once it has ended, finished or dropped.
fn spawned(spawn: &dyn Spawn, task: BoxFuture<'static, ()>) -> BoxFuture<'static, ()> {
    let (running, ended) = futures_channel::oneshot::channel::<Infallible>();
    spawn.spawn(Box::pin(async move {
        let _running = running;
        task.await;
    }));
    Box::pin(ended.map(drop))
}

/// The tasks of a handler that is not yet begun.
#[derive(Default)]
struct Begins(Mutex<Vec<BoxFuture<'static, ()>>>);

impl Spawn for Begins {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        let mut tasks = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        tasks.push(task);
    }
}

impl Begins {
    fn on(self, spawn: &dyn Spawn) {
        let tasks = self.0.into_inner().unwrap_or_else(PoisonError::into_inner);
        tasks.into_iter().for_each(|task| spawn.spawn(task));
    }
}

/// Wait for whichever of the two is first.
async fn first<T>(mut one: BoxFuture<'_, T>, mut other: BoxFuture<'_, T>) -> T {
    std::future::poll_fn(|cx| match one.as_mut().poll(cx) {
        std::task::Poll::Pending => other.as_mut().poll(cx),
        ended => ended,
    })
    .await
}

#[cfg(test)]
#[path = "event_handlers.test.rs"]
pub(crate) mod tests;

#[cfg(test)]
#[path = "outbox.test.rs"]
mod outbox_tests;

#[cfg(test)]
#[path = "left_by_another.test.rs"]
mod left_by_another_tests;
