//! A store's event handlers, running: each on tasks of its own, fed by the
//! store's commits ([`EventHandlers`]).
//!
//! No call runs a handler. A call's answer is its own commit; what the handlers
//! make of it comes after, and one that is slow or held delays neither the
//! caller nor another handler. A caller that needs it waits by name:
//!
//! - the projectors a synchronous call names
//!   ([`Kernel::handle_sync`](crate::Kernel::handle_sync)): its own events;
//! - [`EventHandlers::caught_up`]: everything committed so far;
//! - [`EventHandlers::quiet`]: everything, and all it leads to.
//!
//! **At a start** nothing is compared and nothing is caught up: the handlers go
//! on with the streams their waiting marks name ([`EventHandlers::take_up`]).
//!
//! **At a stop** what is pending is handed out for as long as the host allows,
//! and every stream still owed something is marked, so that the next start goes
//! on with it, and named ([`EventHandlers::shutdown`]).

use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use angzarr_bus::event_hub::{
    self, Called, Events, Hub, Parts, Saved, Stopping, StreamKey, Turned, Unhandled,
};
use angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_ports::{
    Backoff, BoxFuture, CommitNotify, ListStreams, MaybeSend, MaybeSync, Opaque, Outbox, Spawn,
    Store, StoreError, Time,
};
use angzarr_proto::v1::Cover;
use angzarr_router::error::CodedError;
use angzarr_router::Deadline;
use coded_diagnostic::{code, Arg, Diagnostic, Report};

use super::error::{cover_text, KernelError};
use super::event_handler::{Answered, EventHandler, Telling};
use super::handle::catch_up::CatchUpError;
use super::handle::{Kernel, OutboxOwner};
use super::misconfigured::Misconfigured;
use super::registry::Registry;

/// How many streams one handler works on at once.
const INSTANCES: NonZeroUsize = match NonZeroUsize::new(8) {
    Some(instances) => instances,
    None => NonZeroUsize::MIN,
};

/// One event handler that runs on tasks of its own, as the kernel reaches it.
pub(crate) trait Runs: MaybeSend + MaybeSync {
    /// [`Hub::call`].
    fn call(
        &self,
        stream: &StreamKey,
        head: u64,
        deadline: Deadline,
    ) -> BoxFuture<'static, Result<Called<Answered>, CodedError>>;

    /// [`Hub::tell`].
    fn tell(&self, stream: &StreamKey, head: u64) -> BoxFuture<'static, Turned>;

    /// [`Hub::take_up`].
    fn take_up(&self) -> BoxFuture<'static, Result<(), StoreError>>;

    /// [`Hub::quiet`].
    fn quiet(&self) -> BoxFuture<'static, u64>;

    /// What it left owed in the outbox before this run, sent
    /// ([`EventHandler::send_owed`]).
    fn send_owed(&self) -> BoxFuture<'_, ()>;

    /// Its halt gauged as the marks have it.
    fn gauge_halt(&self) -> BoxFuture<'_, Result<(), StoreError>>;

    /// Its tasks ended: a step that runs finishes, and no other begins. What
    /// it owes is then to be marked. Nothing, once it was stopped.
    fn stop(&self) -> BoxFuture<'static, Option<Marking>>;
}

/// The marks of what a stopped handler still owes, saved, and the streams
/// named ([`Stopping::mark`]).
pub(crate) type Marking = BoxFuture<'static, Vec<Unhandled>>;

/// A handler, and its hub until it is stopped.
struct Running<S: Store + Outbox + 'static> {
    handler: Arc<EventHandler<S>>,
    hub: Mutex<Option<Hub<EventHandler<S>>>>,
}

impl<S: Store + Outbox + 'static> Running<S> {
    /// `asked` of the hub; `stopped`, once there is none. No future is made
    /// under the lock that borrows the hub.
    fn hub<T>(&self, asked: impl FnOnce(&Hub<EventHandler<S>>) -> T, stopped: T) -> T {
        let hub = self.hub.lock().unwrap_or_else(PoisonError::into_inner);
        hub.as_ref().map_or(stopped, asked)
    }
}

/// `value`, at once.
fn now<T: MaybeSend + 'static>(value: T) -> BoxFuture<'static, T> {
    Box::pin(std::future::ready(value))
}

impl<S: Store + Outbox + 'static> Runs for Running<S> {
    fn call(
        &self,
        stream: &StreamKey,
        head: u64,
        deadline: Deadline,
    ) -> BoxFuture<'static, Result<Called<Answered>, CodedError>> {
        let (turned, answer) = (Turned::Stopped, None);
        let stopped = now(Ok(Called { turned, answer }));
        self.hub(|hub| hub.call(stream, head, deadline), stopped)
    }

    fn tell(&self, stream: &StreamKey, head: u64) -> BoxFuture<'static, Turned> {
        self.hub(|hub| Box::pin(hub.tell(stream, head)), now(Turned::Stopped))
    }

    fn take_up(&self) -> BoxFuture<'static, Result<(), StoreError>> {
        self.hub(Hub::take_up, now(Ok(())))
    }

    fn quiet(&self) -> BoxFuture<'static, u64> {
        self.hub(|hub| Box::pin(hub.quiet()), now(0))
    }

    fn send_owed(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {
            // What could not be sent stays owed, and is sent again on the
            // host's clock (`crate::failures`).
            let _owed = self.handler.send_owed().await;
        })
    }

    fn gauge_halt(&self) -> BoxFuture<'_, Result<(), StoreError>> {
        Box::pin(self.handler.gauge_halt())
    }

    fn stop(&self) -> BoxFuture<'static, Option<Marking>> {
        let mut hub = self.hub.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(hub) = hub.take() else {
            return now(None);
        };
        let stopping = hub.stop();
        Box::pin(async move {
            let marking: Marking = Box::pin(Stopping::mark(stopping.await));
            Some(marking)
        })
    }
}

/// What a store's event handlers run on: the host's.
pub struct OnTasks<'a> {
    /// Where their tasks go.
    pub spawn: &'a dyn Spawn,
    /// The delays between the attempts on a stream that is held.
    pub retry: Backoff,
    /// While these hold UNWRITABLE, no step begins; the host sets STOPPING
    /// before it stops them ([`EventHandler::paused_by`]).
    pub conditions: &'a RuntimeConditions,
    /// Told of each attempt that failed and what became of it, and of each
    /// position that did not move as its projector said ([`Telling`]).
    pub told: Telling,
}

/// A store's event handlers, running on tasks of their own. See the module.
///
/// Dropped, they stop, and nothing they owe is marked
/// ([`EventHandlers::shutdown`]).
pub struct EventHandlers {
    pub(crate) running: Vec<(String, Arc<dyn Runs>)>,
    time: Arc<dyn Time>,
    kernel: Kernel,
}

/// One stream an event handler still owed something when it was stopped.
#[derive(Clone, Debug, PartialEq)]
pub struct Pending {
    /// The event handler's registered name.
    pub component: String,
    /// The stream.
    pub stream: Cover,
    /// The handler's position there; none where it could not be read.
    pub from: Option<u64>,
    /// The stream's head, as far as the handler was told.
    pub head: u64,
    /// The failure that held it; none if it was only waiting.
    pub held: Option<CodedError>,
    /// Whether it is marked: the next start goes on with it. Where it is not,
    /// it waits for its stream's next event, or for a catch-up a person asks
    /// ([`Kernel::catch_up`]).
    pub saved: bool,
    /// Whether it was marked before the stop: readiness has been naming it.
    pub known: bool,
}

impl Pending {
    fn of(component: &str, unhandled: Unhandled) -> Pending {
        Pending {
            component: component.to_string(),
            stream: unhandled.stream.cover().clone(),
            from: unhandled.from,
            head: unhandled.head,
            held: unhandled.held.map(|hold| hold.error),
            saved: unhandled.saved != Saved::Not,
            known: unhandled.saved == Saved::Before,
        }
    }
}

/// How many streams the line about a stop names.
const NAMED: usize = 10;

/// An event handler stopped with work left on `count` streams, `saved` of them
/// marked for the next start: the line about it, with the first streams' names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct UnfinishedAtShutdown {
    pub(crate) component: String,
    pub(crate) streams: String,
    pub(crate) count: usize,
    pub(crate) saved: usize,
}

impl UnfinishedAtShutdown {
    pub(crate) fn of(component: &str, pending: &[&Pending]) -> UnfinishedAtShutdown {
        let first = pending.iter().take(NAMED);
        let first: Vec<String> = first.map(|one| cover_text(&one.stream)).collect();
        UnfinishedAtShutdown {
            component: component.to_string(),
            streams: first.join(", "),
            count: pending.len(),
            saved: pending.iter().filter(|one| one.saved).count(),
        }
    }
}

impl std::fmt::Display for UnfinishedAtShutdown {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for UnfinishedAtShutdown {
    fn code(&self) -> &str {
        code!("unfinished-at-shutdown")
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        let count = |n: usize| u64::try_from(n).unwrap_or(u64::MAX).into();
        vec![
            ("component", self.component.as_str().into()),
            ("streams", self.streams.as_str().into()),
            ("count", count(self.count)),
            ("saved", count(self.saved)),
        ]
    }
}

impl EventHandlers {
    /// Whether every event handler of `registry` can run over a store of its
    /// application: asked before any store is opened.
    ///
    /// # Errors
    ///
    /// A policy or a process manager with nothing to handle
    /// ([`Misconfigured::NoInputAggregate`]), or a handler of an aggregate of
    /// another application, whose events no store here holds
    /// ([`Misconfigured::RemoteSource`]).
    pub fn admitted(registry: &Registry) -> Result<(), Misconfigured> {
        let policies = registry.all_policies().map(OutboxOwner::Policy);
        let managers = registry.all_managers().map(OutboxOwner::Manager);
        let owners: Vec<OutboxOwner<'_>> = policies.chain(managers).collect();
        if let Some(owner) = owners.iter().find(|owner| owner.sources().is_empty()) {
            return Err(Misconfigured::NoInputAggregate {
                component: owner.name().to_string(),
                kind: owner.component().kind.as_str_name().to_string(),
            });
        }
        let reacting = owners.iter().map(|owner| (owner.name(), owner.sources()));
        let projecting = (registry.projectors().iter()).map(|one| (&*one.name, &one.sources[..]));
        let catalog = registry.catalog();
        for (name, sources) in reacting.chain(projecting) {
            if let Some(remote) = sources.iter().find(|source| catalog.is_remote(source)) {
                return Err(Misconfigured::RemoteSource {
                    aggregate: remote.clone(),
                    component: name.to_string(),
                });
            }
        }
        Ok(())
    }

    /// Every event handler of `kernel`'s registry started over `store`, and
    /// told of what commits there from here on. `kernel`'s memory knows of
    /// them, so a call on it that names a handler reaches it here. The registry
    /// is one that is [`admitted`](Self::admitted): a handler of another
    /// application's events would hear of none.
    pub fn start<S>(kernel: &Kernel, store: &Arc<S>, on: &OnTasks<'_>) -> EventHandlers
    where
        S: Store + Outbox + CommitNotify + 'static,
    {
        let time = Arc::clone(kernel.settings().time());
        EventHandlers::timed(kernel, store, (on, time))
    }

    /// [`EventHandlers::start`], a held stream's delays waited out on `time`
    /// in place of the kernel's.
    pub(crate) fn timed<S>(
        kernel: &Kernel,
        store: &Arc<S>,
        (on, time): (&OnTasks<'_>, Arc<dyn Time>),
    ) -> EventHandlers
    where
        S: Store + Outbox + CommitNotify + 'static,
    {
        let handlers = EventHandler::all(kernel, store);
        let codec = kernel.registry().shared_decoder();
        let codec = codec.unwrap_or_else(|| Arc::new(Opaque));
        let events = Arc::new(Events::new(Arc::clone(store), codec));
        let mut running = Vec::with_capacity(handlers.len());
        for handler in handlers {
            let name = handler.name().to_string();
            let handler = Arc::new(
                handler
                    .paused_by(on.conditions.clone())
                    .telling(Arc::clone(&on.told)),
            );
            let parts = Parts {
                handler: Arc::clone(&handler),
                positions: handler.positions(),
                events: Arc::clone(&events),
                commits: store.follow(),
                instances: INSTANCES,
                retry: on.retry,
            };
            let hub = event_hub::start(&name, parts, on.spawn, Arc::clone(&time));
            let hub = Mutex::new(Some(hub));
            let runs: Arc<dyn Runs> = Arc::new(Running { handler, hub });
            kernel.memory().runs_on_tasks(&name, &runs);
            running.push((name, runs));
        }
        EventHandlers {
            running,
            time,
            kernel: kernel.clone(),
        }
    }

    /// Every handler going on with the streams its waiting marks name: at the
    /// start, and after whatever let handlers go on that no commit tells of.
    /// It waits for none of them. A handler whose marks halt it goes on with
    /// none, and its halt is gauged (`angzarr.handler_halted`).
    ///
    /// # Errors
    ///
    /// The marks cannot be read; the handlers before the failure have gone on.
    pub async fn take_up(&self) -> Result<(), StoreError> {
        for (_, runs) in &self.running {
            runs.gauge_halt().await?;
            runs.take_up().await?;
        }
        Ok(())
    }

    /// Send what each handler left owed in the outbox before this run
    /// ([`EventHandler::send_owed`]): once, at the start.
    pub async fn send_owed(&self) {
        for (_, runs) in &self.running {
            runs.send_owed().await;
        }
    }

    /// Wait until `handlers` have handled everything committed to `store` so
    /// far. What they cause is not waited for.
    ///
    /// # Errors
    ///
    /// The first stream one of them did not come to the end of
    /// ([`CatchUpError::Stuck`]): it is held, parked or halted there; or what
    /// [`Kernel::behind_streams`] answers.
    pub async fn caught_up<S>(&self, store: &S, handlers: &[&str]) -> Result<(), CatchUpError>
    where
        S: Store + ListStreams + angzarr_ports::Processed,
    {
        let mut told = Vec::new();
        for name in handlers {
            let behind = self.kernel.behind_streams(store, name, None).await?;
            let Some(runs) = self.kernel.memory().on_tasks(name) else {
                return Err(CatchUpError::ComponentNotFound {
                    component: name.to_string(),
                });
            };
            for one in behind {
                let cover = one.cover.unwrap_or_default();
                let head = one.next_sequence.unwrap_or_default().sequence;
                let stream = StreamKey::try_from(&cover)
                    .map_err(|cause| CatchUpError::StoreUnavailable { cause })?;
                told.push((*name, cover, runs.tell(&stream, head)));
            }
        }
        for (name, cover, turned) in told {
            let cause = match turned.await {
                Turned::To { .. } => continue,
                Turned::Held(error) => Report::of(&KernelError::Router(error)),
                Turned::Paused | Turned::Unread | Turned::Stopped => {
                    Report::of(&crate::bus::Stopped::of(name, &cover))
                }
            };
            return Err(CatchUpError::Stuck {
                component: name.to_string(),
                stream: Box::new(cover),
                cause,
            });
        }
        Ok(())
    }

    /// Wait until no handler owes anything: every event is handled, and every
    /// event that led to. One that is held is waited for, for as long as it
    /// fails. A parked stream owes nothing until it is released.
    pub async fn quiet(&self) {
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

    /// Stop. What is pending is handed out, and what that leads to, for no
    /// longer than `within`; then each handler finishes the steps it is in, and
    /// what is still owed is marked, and named. Nothing more is begun where
    /// `within` is zero.
    pub async fn shutdown(self, within: Duration) -> Vec<Pending> {
        if !within.is_zero() {
            let time = Arc::clone(&self.time);
            first(Box::pin(self.quiet()), time.sleep(within)).await;
        }
        let mut stopped = Vec::with_capacity(self.running.len());
        for (name, runs) in &self.running {
            stopped.push((name, runs.stop().await));
        }
        // Last: a handler's own last events are then in the others' marks.
        let mut pending = Vec::new();
        for (name, marking) in stopped {
            let Some(marking) = marking else { continue };
            let unhandled = marking.await;
            pending.extend(unhandled.into_iter().map(|one| Pending::of(name, one)));
        }
        pending
    }
}

/// Wait for whichever of the two is first.
async fn first(mut one: BoxFuture<'_, ()>, mut other: BoxFuture<'_, ()>) {
    std::future::poll_fn(|cx| match one.as_mut().poll(cx) {
        std::task::Poll::Ready(()) => std::task::Poll::Ready(()),
        std::task::Poll::Pending => other.as_mut().poll(cx),
    })
    .await;
}

#[cfg(test)]
#[path = "event_handlers.test.rs"]
mod tests;
