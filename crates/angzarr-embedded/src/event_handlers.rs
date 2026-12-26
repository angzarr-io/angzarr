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
//! **At a start** nothing is compared, nothing is caught up and nothing is
//! tried again: a handler hears of a stream when something is recorded on it,
//! or when a person asks ([`Kernel::catch_up`]).
//!
//! **At a stop** what is pending is handed out for as long as the host allows
//! ([`EventHandlers::shutdown`]). What is left keeps its position, and is
//! handed when its stream is next heard of.

use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use angzarr_bus::event_hub::{self, Called, Events, Hub, Parts, StreamKey, Turned};
use angzarr_bus::StopHandle;
use angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_ports::{
    Backoff, BoxFuture, CommitNotify, Follower, MaybeSend, MaybeSync, Opaque, Purge, Spawn, Store,
    Time,
};
use angzarr_router::error::CodedError;
use angzarr_router::Deadline;

use super::event_handler::{Answered, EventHandler, Telling};
use super::handle::Kernel;
use super::misconfigured::Misconfigured;
use super::registry::Registry;

/// How many streams one handler works on at once.
pub(crate) const INSTANCES: NonZeroUsize = match NonZeroUsize::new(8) {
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

    /// [`Hub::backfill`].
    fn backfill(
        &self,
        stream: &StreamKey,
        sequence: u64,
    ) -> BoxFuture<'static, Result<Called<Answered>, CodedError>>;

    /// [`Hub::quiet`].
    fn quiet(&self) -> BoxFuture<'static, u64>;

    /// [`Hub::cut`]; none, it was stopped.
    fn cut(&self) -> Option<StopHandle>;

    /// [`Hub::stop`]; nothing, once it was stopped.
    fn stop(&self) -> BoxFuture<'static, ()>;
}

/// A handler's hub, until it is stopped.
struct Running<S: Store + Purge + 'static> {
    hub: Mutex<Option<Hub<EventHandler<S>>>>,
}

impl<S: Store + Purge + 'static> Running<S> {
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

/// What is asked of a hub that was stopped.
fn unanswered() -> BoxFuture<'static, Result<Called<Answered>, CodedError>> {
    now(Ok(Called {
        turned: Turned::HubStopped,
        answer: None,
    }))
}

impl<S: Store + Purge + 'static> Runs for Running<S> {
    fn call(
        &self,
        stream: &StreamKey,
        head: u64,
        deadline: Deadline,
    ) -> BoxFuture<'static, Result<Called<Answered>, CodedError>> {
        self.hub(|hub| hub.call(stream, head, deadline), unanswered())
    }

    fn backfill(
        &self,
        stream: &StreamKey,
        sequence: u64,
    ) -> BoxFuture<'static, Result<Called<Answered>, CodedError>> {
        self.hub(|hub| hub.backfill(stream, sequence), unanswered())
    }

    fn quiet(&self) -> BoxFuture<'static, u64> {
        self.hub(|hub| Box::pin(hub.quiet()), now(0))
    }

    fn cut(&self) -> Option<StopHandle> {
        self.hub(|hub| Some(hub.cut()), None)
    }

    fn stop(&self) -> BoxFuture<'static, ()> {
        let mut hub = self.hub.lock().unwrap_or_else(PoisonError::into_inner);
        match hub.take() {
            Some(hub) => Box::pin(hub.stop()),
            None => now(()),
        }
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
    /// Told of each attempt that failed, and what became of it ([`Telling`]).
    pub told: Telling,
}

/// A store's event handlers, running on tasks of their own. See the module.
///
/// Dropped, they stop, the steps running finished
/// ([`EventHandlers::shutdown`]).
pub struct EventHandlers {
    pub(crate) running: Vec<(String, Arc<dyn Runs>)>,
    time: Arc<dyn Time>,
}

impl EventHandlers {
    /// Whether every event handler of `registry` can run over a store of its
    /// application: asked before any store is opened.
    ///
    /// # Errors
    ///
    /// A policy with nothing to handle
    /// ([`Misconfigured::NoInputAggregate`]) or of an aggregate registered
    /// nowhere ([`Misconfigured::InputAggregateAbsent`]), or a handler of an aggregate of
    /// another application, whose events no store here holds
    /// ([`Misconfigured::RemoteSource`]).
    pub fn admitted(registry: &Registry) -> Result<(), Misconfigured> {
        let mut policies = registry.all_policies();
        if let Some(owner) = policies.find(|owner| owner.sources().is_empty()) {
            return Err(Misconfigured::NoInputAggregate {
                component: owner.name().to_string(),
                kind: owner.kind.as_str_name().to_string(),
            });
        }
        let reacting = registry
            .all_policies()
            .map(|owner| (owner.name(), owner.sources()));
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
        let absent = |source: &&String| !catalog.is_here(source);
        for owner in registry.all_policies() {
            if let Some(aggregate) = owner.sources().iter().find(absent) {
                return Err(Misconfigured::InputAggregateAbsent {
                    component: owner.name().to_string(),
                    aggregate: aggregate.clone(),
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
        S: Store + Purge + CommitNotify + 'static,
    {
        let time = Arc::clone(kernel.settings().time());
        EventHandlers::told_by(kernel, store, (on, time), &|| store.follow())
    }

    /// [`EventHandlers::start`], a held stream's delays waited out on `time`
    /// in place of the kernel's, and each handler told of what `commits` has to
    /// tell.
    pub(crate) fn told_by<S>(
        kernel: &Kernel,
        store: &Arc<S>,
        (on, time): (&OnTasks<'_>, Arc<dyn Time>),
        commits: &dyn Fn() -> Follower,
    ) -> EventHandlers
    where
        S: Store + Purge + 'static,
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
                positions: handler.positions(),
                handler,
                events: Arc::clone(&events),
                commits: commits(),
                instances: INSTANCES,
                retry: on.retry,
            };
            let hub = event_hub::start(&name, parts, on.spawn, Arc::clone(&time));
            let hub = Mutex::new(Some(hub));
            let runs: Arc<dyn Runs> = Arc::new(Running { hub });
            kernel.memory().runs_on_tasks(&name, &runs);
            running.push((name, runs));
        }
        EventHandlers { running, time }
    }

    /// Wait until no handler owes anything: every event is handled, and every
    /// event that led to. One that is held is waited for, for as long as it
    /// fails; one whose event was given up is not.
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
    /// longer than `within`; then the steps still running are cut off, which a
    /// step handed again makes good, its messages under the same ids. Nothing
    /// more is begun where `within` is zero.
    pub async fn shutdown(self, within: Duration) {
        if !within.is_zero() {
            first(Box::pin(self.quiet()), self.time.sleep(within)).await;
        }
        // Whatever ended the wait, what runs now had its time.
        let steps = self.running.iter().filter_map(|(_, runs)| runs.cut());
        steps.for_each(|steps| steps.fire());
        for (_, runs) in &self.running {
            runs.stop().await;
        }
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
pub(crate) mod tests;
