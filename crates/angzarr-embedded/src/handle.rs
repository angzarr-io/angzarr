//! The command handler: a command, committed on its own, and the steps of
//! what receives its events, which run apart from it: atomicity covers one
//! handling step, never a chain.
//!
//! [`Kernel::handle`] runs the book through the five steps (validate, identify,
//! load then deduplicate, check the expected sequence, decide or ingest) and
//! writes its events: ONE atomic write to the store, at the head the step
//! loaded, and answers it. It hands nothing to a receiver: every policy and
//! projector of the registry runs apart from the call
//! ([`EventHandlers`](super::EventHandlers)), its failure never the caller's.
//!
//! - **A duplicate** (step 3 finds the command's events on its stream) is
//!   answered [`Handled::Duplicate`] with them.
//! - **A failure is its caller's**, who holds the command or the fact. One that
//!   may pass is run again first ([`OnRetryable`]); then it is answered, and
//!   nothing is kept of it (decisions 14.85 and 14.120). A handler's bug or
//!   crash is told to an operator too ([`log::HANDLER`]).
//! - **What became of it is logged**, one line for each arrival ([`log`]).
//! - **A SIMPLE call** ([`Kernel::handle_sync`], [`super::sync`]) is this
//!   call, answering the results of the projectors it names, whose
//!   failure (or deadline) is its caller's.
//!
//! An event handler is handed every event of its sources from its own position
//! on, in stream order (angzarr-project's policies.md §1), and its position
//! moves past an event only once that event is handled
//! ([`EventHandler`](super::EventHandler)). For a policy or a reactor that is
//! ([`served`]):
//!
//! - **each message it answers is a step of its own** in its target, sent
//!   whatever came of the others, under an id derived from the event, so that
//!   one sent again is answered as it was;
//! - **a command refused with a typed refusal** reaches the ONE HandleRefusal
//!   callback (decision 14.89). It answers a compensation, one fact or none,
//!   checked, addressed to the event's stream and stamped as React's outputs
//!   but with an id derived from the refused command's (decision
//!   14.145), and recorded there and then, a step of its own. A target's failure
//!   is no answer, whatever its status, and is never translated;
//! - **a call or a message that fails** is tried a few times
//!   ([`super::attempts`]). What is still not done then is the event's failure,
//!   and the event is the dead letter: nothing says that any message was sent,
//!   and the position stays before it.
//!
//! Which policies run is the registry's one list ([`Registry::policy`]). A
//! chain has no step cap and no depth limit (rule A21): each output's
//! provenance carries its causation depth, one more than its trigger's, and
//! cycles are the generator's static check (a cycle warning over `sends` and
//! subscriptions).

use std::convert::Infallible;
use std::num::NonZeroU32;
use std::sync::Arc;

use angzarr_proto::v1::{
    AngzarrReason, CommandBook, Cover, EventBook, EventMeta, EventPage, EventRef, ReferenceBook,
    Sequence, Uuid,
};
use angzarr_proto::Any;
use angzarr_router::cpb;

use super::aggregate::Aggregate;
use super::answer::{answer, recorded, undeclared, unrefused, Answer, Handled, Recorded};
use super::attempts::{may_pass, Attempts, Ended};
use super::book::CommandBookExt;
use super::catalog::Catalog;
use super::check::{check, known_edition, Arm, Checked, Identified, Input, Sampled};
use super::coordinator::{decide, deduplicate, load, read_history, Deduplicated};
use super::coordinator::{forward, router_failure, Contextual, Decided, Forwarded};
use super::error::{fault_of_kernel, malformed_output, on_write, Failure, KernelError};
use super::failures::RuntimeMemory;
use super::log;
use super::payload::type_name;
use super::policy::{addressed, answered, compensation, refusal_request, Order};
use super::registry::{PolicyEntry, Registry};
use super::route::{self, Rejected};
use super::settings::Settings;
use super::snapshot_policy::SnapshotPolicy;
use super::state_cache::StateCache;
use super::store::StreamRef;
use super::store::{Store, StoreError, StorePort};
use super::stream::Stream;
use super::sync::Waited;
#[cfg(feature = "opentelemetry")]
use angzarr_ports::metrics::GlobalOpenTelemetry;
use angzarr_ports::metrics::Metrics;
#[cfg(not(feature = "opentelemetry"))]
use angzarr_ports::metrics::Unmeasured;
use angzarr_ports::{Backoff, Purge, Time};

/// The caps the kernel judges by unless told otherwise: the pipeline's
/// ([`angzarr_coordinator_base::rules`]).
pub use angzarr_coordinator_base::rules::{DEFAULT_RACE_RUNS, DEFAULT_WINDOW_CAP};

/// What the kernel does with a failure that may pass (decision 14.37: one that
/// is neither a business refusal nor a bug, the kernel's
/// [`Recovery::Retry`](super::Recovery::Retry): UNAVAILABLE, a crash among
/// them, UNIMPLEMENTED, DEADLINE_EXCEEDED, RESOURCE_EXHAUSTED and the like):
/// make the call again after a backoff, up to `max_retries` times. Then it is
/// given up: a command or a fact its caller waits for is answered as it last
/// failed (owner ruling, 2026-10-31; decision 14.120), and the event of a
/// handler whose own call it was, or whose message, is its dead letter, tried
/// again when something has its stream looked at. The `n`th retry (from 0)
/// waits its `backoff` curve's delay `n` ([`Backoff::delay`]: `initial` times
/// `multiplier` to the `n`, at most `max`, moved at random either side by up to
/// `jitter` of it), its draw the host's ([`Time::draw`]). On by default;
/// `max_retries = 0` turns it off: one call, and given up.
///
/// A publish of a step's committed events that fails
/// ([`Settings::publish_to`]) is tried again the same way: up to
/// `max_retries` more times, each after its backoff (by default two,
/// after about 0.1 and 0.2 s, each a fifth either side), the step's
/// answer waiting; then given up and reported, the commit standing
/// (`crate::publish`).
///
/// A command or fact that loses the race at its write (another write to
/// its stream landed between its load and its append) is run again on the
/// new head (docs/design/pipeline.md §4), up to `max_race_runs` runs, the
/// first included, with the same backoff and jitter between runs: the
/// handler always decides on current state, and a STRICT command with an
/// expected sequence is answered ABORTED
/// `ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH` on its re-run, before its
/// handler (AGGREGATE_HANDLES and COMMUTATIVE are judged again on the
/// widened window). At the cap it is given up,
/// [`KernelError::RetryCapExhausted`]: its caller's answer, or one failed send
/// of an event handler's message. The cap is at least one run: there is no mode
/// that hands a lost race back unrun.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct OnRetryable {
    /// Tries after the first; 0 turns retrying off.
    pub max_retries: u32,
    /// Runs of business code, the first included, while it loses the race
    /// at its write: the race re-run cap (decision 14.84).
    pub max_race_runs: NonZeroU32,
    /// The waits between retries and between a race's runs.
    pub backoff: Backoff,
}

impl Default for OnRetryable {
    /// Three tries in all (ruling 436), 100 ms apart, doubling, at most 5 s, each
    /// wait moved up to a fifth either side at random; [`DEFAULT_RACE_RUNS`]
    /// runs of a command that keeps losing its race.
    fn default() -> Self {
        OnRetryable {
            max_retries: 2,
            max_race_runs: DEFAULT_RACE_RUNS,
            backoff: Backoff {
                initial: std::time::Duration::from_millis(100),
                multiplier: 2.0,
                max: std::time::Duration::from_secs(5),
                jitter: 0.2,
            },
        }
    }
}

pub use angzarr_ports::jitter::hasher_draw;

#[cfg(target_arch = "wasm32")]
#[path = "handle_wasm.test.rs"]
mod wasm_contract;

/// The runtime's own, not an application's way in: that is the App
/// (angzarr-embedded-host), which runs one over each of its stores.
///
/// What handles an application's commands, and its receivers' steps, over
/// one store: the application's [`Settings`], shared, and what this runtime
/// remembers of that store. It owns what it uses, so it is cloned into a
/// task; every clone shares the settings and the memory.
#[doc(hidden)]
#[derive(Clone)]
pub struct Kernel {
    pub(crate) settings: Arc<Settings>,
    pub(crate) memory: Arc<RuntimeMemory>,
    /// This store's view of the settings' cache ([`Kernel::of_store`]).
    cache: Option<StateCache>,
}

/// What the kernel measures through until told: the global OpenTelemetry
/// meter provider's with the `opentelemetry` feature, else nothing. A
/// host's other parts (its supervisors) measure through it too until told.
#[cfg(feature = "opentelemetry")]
pub const DEFAULT_METRICS: &dyn Metrics = &GlobalOpenTelemetry;
#[cfg(not(feature = "opentelemetry"))]
pub const DEFAULT_METRICS: &dyn Metrics = &Unmeasured;

impl Kernel {
    /// Over `settings`, with a memory of its own ([`Kernel::remember_in`])
    /// and the settings' state cache as it is.
    pub fn new(settings: impl Into<Arc<Settings>>) -> Kernel {
        let settings = settings.into();
        Kernel {
            memory: Arc::new(RuntimeMemory::new()),
            cache: settings.cache().cloned(),
            settings,
        }
    }

    /// The kernel of the store named `store` over `settings`: its own
    /// memory, and its own view of the settings' state cache
    /// ([`StateCache::for_store`]), so two stores' streams of the same
    /// cover are never one entry.
    pub fn of_store(settings: &Arc<Settings>, store: &str) -> Kernel {
        let kernel = Kernel::new(Arc::clone(settings));
        let cache = settings.cache().map(|cache| cache.for_store(store));
        Kernel { cache, ..kernel }
    }

    /// What it runs on.
    pub fn settings(&self) -> &Arc<Settings> {
        &self.settings
    }

    /// What it measures through ([`Settings::metrics`], or its default).
    pub fn measured_by(&self) -> &dyn Metrics {
        &**self.settings.measured_by()
    }

    /// How many events long a stale command's window may be before it is
    /// the mismatch ([`Settings::window_cap`]).
    pub fn window_capped_at(&self) -> u64 {
        self.settings.window_capped_at()
    }

    /// Where and how this kernel publishes a step's committed events, if it
    /// publishes ([`Settings::publish_to`]): retried with its retry settings
    /// on its timer, a publish given up counted by its metrics.
    pub(crate) fn publishing(&self) -> Option<crate::publish::Publishing<'_>> {
        let to = self.settings.publishes()?;
        Some(crate::publish::Publishing {
            to,
            retry: self.retryable(),
            time: self.time(),
            metrics: self.measured_by(),
        })
    }

    /// The store port of a call on `store`: where the kernel publishes, and
    /// the state cache it keeps.
    pub(crate) fn port<'s, S>(&'s self, store: &'s S) -> StorePort<'s, S> {
        StorePort::new(store, self.publishing())
            .cached(self.cache.as_ref())
            .decoding(self.registry().decoder())
    }

    /// Which of the snapshots each aggregate's state offers this kernel stores.
    pub fn snapshots(&self) -> &SnapshotPolicy {
        self.settings.snapshots()
    }

    /// The time it waits and draws on ([`Settings::time_with`]).
    pub fn time(&self) -> &dyn Time {
        &**self.settings.time()
    }

    /// How this kernel retries a step's retryable failure.
    pub fn retryable(&self) -> OnRetryable {
        self.settings.retryable()
    }

    /// How long a SIMPLE call waits for the projectors it names
    /// ([`Settings::sync_within`]).
    pub fn sync_deadline(&self) -> Option<std::time::Duration> {
        self.settings.sync_deadline()
    }

    /// Holds what the runtime keeps of its handlers in `memory`
    /// (decision 14.165). One per store, shared
    /// by every kernel built over it; by default the kernel's own, gone
    /// with it.
    pub fn remember_in(mut self, memory: Arc<RuntimeMemory>) -> Kernel {
        self.memory = memory;
        self
    }

    /// What the runtime keeps in memory, this kernel's or the one it was
    /// given ([`Kernel::remember_in`]).
    pub fn memory(&self) -> &Arc<RuntimeMemory> {
        &self.memory
    }

    pub fn registry(&self) -> &Registry {
        self.settings.registry()
    }

    /// Handle one command for the `D` stream it names, then every policy
    /// step it sets off, and wait for the chain to settle (see the module
    /// docs). Answered accepted, or refused with one of the command's
    /// declared refusals (decision 14.124); every other outcome is the
    /// call's [`Failure`]. Each step is ONE atomic write to `store`: one
    /// stream's events, with the step's positions. The command's own
    /// failure writes nothing: a refused write is [`KernelError::Store`].
    /// A command whose expected sequence is not the head is ABORTED
    /// `ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH` under its conflict mode
    /// (conflict-modes.md); a race lost at the write (another write to the
    /// stream landed first) is run again on the new head, under the race
    /// re-run cap ([`OnRetryable::max_race_runs`]), and at the cap given
    /// up, [`KernelError::RetryCapExhausted`]. A cover of another aggregate
    /// than `D` is [`KernelError::WrongAggregate`]; a remote aggregate's command
    /// goes to its coordinator ([`Registry::remote`]). Business code stays
    /// synchronous and pure, each dispatch awaited; the future is `Send`
    /// whenever the store's are.
    pub async fn handle<D, S>(
        &self,
        store: &S,
        book: CommandBook,
        sampled: &Sampled,
    ) -> Result<Answer, Failure<Infallible>>
    where
        D: Aggregate,
        S: Store,
    {
        answer(self.handle_refusable::<D, S>(store, book, sampled).await)
    }

    /// [`Kernel::handle`], its refusal still the internal failure.
    async fn handle_refusable<D, S>(
        &self,
        store: &S,
        book: CommandBook,
        sampled: &Sampled,
    ) -> Result<Handled, Failure<Rejected>>
    where
        D: Aggregate,
        S: Store,
    {
        let checked = self.check::<D>(book.into())?;
        self.handle_checked(store, checked, sampled, None).await
    }

    /// Record one fact on the `D` stream it names, then every policy step
    /// it sets off, as [`Kernel::handle`] handles a command: always
    /// accepted unless the kernel, the
    /// store or the handler fails, which is the call's [`Failure`]. A fact
    /// is never dead-lettered (decision 14.120): its sender is answered,
    /// and retries; recorded again under the same fact id, it is a
    /// DUPLICATE.
    pub async fn record<D, S>(
        &self,
        store: &S,
        book: ReferenceBook,
        sampled: &Sampled,
    ) -> Result<Handled, Failure<Infallible>>
    where
        D: Aggregate,
        S: Store,
    {
        recorded(self.record_refusable::<D, S>(store, book, sampled).await)
    }

    /// [`Kernel::record`], its failure as the chain answered it.
    async fn record_refusable<D, S>(
        &self,
        store: &S,
        book: ReferenceBook,
        sampled: &Sampled,
    ) -> Result<Handled, Failure<Rejected>>
    where
        D: Aggregate,
        S: Store,
    {
        let checked = self.check::<D>(book.into())?;
        self.handle_checked(store, checked, sampled, None).await
    }

    /// The `D` stream `stream` as the kernel's step 3 loads it, and its
    /// head: the newest snapshot the registry takes, then the events after
    /// it, upcast through the aggregate's port as the command path upcasts
    /// them (decision 14.39: a sidecar's answer awaited), a failure
    /// [`KernelError::Upcast`], and each checked as replay checks it; a stream with no
    /// events is `D`'s fresh state at head 0. A cover of another aggregate is
    /// [`KernelError::WrongAggregate`], and one that names an edition
    /// [`KernelError::Malformed`]. What a caller decides from before it
    /// sends, as [`Kernel::handle_shaped`] does.
    pub async fn load<D, S>(
        &self,
        store: &S,
        stream: &Cover,
    ) -> Result<(Stream<D>, u64), KernelError>
    where
        D: Aggregate,
        S: Store,
    {
        if stream.aggregate != D::NAME {
            return Err(KernelError::WrongAggregate {
                stream: Box::new(stream.clone()),
                expected: D::NAME,
            });
        }
        known_edition(stream).map_err(KernelError::Malformed)?;
        self.load_stored(store, stream).await
    }

    /// [`Kernel::load`] of a `D` stream as `store` lists it, whatever its
    /// key's edition part.
    pub(super) async fn load_stored<D, S>(
        &self,
        store: &S,
        stream: &Cover,
    ) -> Result<(Stream<D>, u64), KernelError>
    where
        D: Aggregate,
        S: Store,
    {
        let mut port = self.port(store);
        let registry = self.registry();
        let usable =
            |snapshot: &angzarr_proto::v1::Snapshot| registry.snapshot_usable(stream, snapshot);
        let snapshotted = registry.catalog().snapshotted(D::NAME);
        let (history, head) = read_history(&mut port, stream, snapshotted, usable).await?;
        let history = history.upcast(registry, stream).await?;
        Ok((history.stream::<D>(stream.clone(), registry)?, head))
    }

    /// A command shaped from the `D` stream `stream`'s state, sent at the
    /// head it was shaped from: [`Kernel::load`]s the stream, hands
    /// `shape` its state, and sends the payload it makes, if any, as
    /// [`Kernel::handle`] does, its expected sequence the head loaded, so
    /// a write landing between the load and the send is answered ABORTED
    /// `ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH` (under STRICT), never
    /// decided on a state the shape did not see. The shape's value comes
    /// back beside the answer (`None`: it made no command, and nothing was
    /// sent). A send so answered is loaded and shaped again, so the caller decides on the stream as it now is,
    /// under the race re-run cap ([`OnRetryable::max_race_runs`], the
    /// backoff between the runs); at the cap the command is given up,
    /// [`KernelError::RetryCapExhausted`], handed back to its waiting caller
    /// and not dead-lettered. A load that fails retryably is tried again
    /// under the retry cap, as a step's own load is. One stream only:
    /// nothing is ordered across streams.
    pub async fn handle_shaped<D, S, P, T>(
        &self,
        store: &S,
        stream: &Cover,
        sampled: &Sampled,
        shape: impl FnMut(&D::State) -> (Option<P>, T),
    ) -> Result<(Option<Answer>, T), Failure<Infallible>>
    where
        D: Aggregate,
        S: Store,
        P: super::payload::Payload,
    {
        (self
            .shaped::<D, S, P, T>(store, stream, sampled, shape)
            .await)
            .map_err(unrefused)
    }

    /// [`Kernel::handle_shaped`], its refusal still the internal failure.
    async fn shaped<D, S, P, T>(
        &self,
        store: &S,
        stream: &Cover,
        sampled: &Sampled,
        shape: impl FnMut(&D::State) -> (Option<P>, T),
    ) -> Result<(Option<Answer>, T), Failure<Rejected>>
    where
        D: Aggregate,
        S: Store,
        P: super::payload::Payload,
    {
        let mut arrival = None;
        let shaped = self.sent_shaped::<D, S, P, T>(store, (stream, sampled), shape, &mut arrival);
        let shaped = shaped.await;
        if let Some(arrival) = &mut arrival {
            arrival.ended(shaped.as_ref().err());
        }
        shaped
    }

    /// The command that `shape` makes, sent until it is not overtaken: one
    /// `arrival`, once it is sent.
    async fn sent_shaped<'k, D, S, P, T>(
        &'k self,
        store: &S,
        (stream, sampled): (&Cover, &Sampled),
        mut shape: impl FnMut(&D::State) -> (Option<P>, T),
        arrival: &mut Option<log::Arrival<'k>>,
    ) -> Result<(Option<Answer>, T), Failure<Rejected>>
    where
        D: Aggregate,
        S: Store,
        P: super::payload::Payload,
    {
        let mut tries = Tries::default();
        loop {
            let (loaded, head) = match self.load::<D, S>(store, stream).await {
                Ok(loaded) => loaded,
                Err(error) => {
                    self.reload(Failure::Kernel(error), &mut tries).await?;
                    continue;
                }
            };
            let (payload, value) = shape(loaded.state());
            let Some(payload) = payload else {
                return Ok((None, value));
            };
            let book = CommandBook::command(stream.clone(), payload.to_any()).at(head);
            let sent = self.check::<D>(book.into())?.identify(sampled);
            let arrival = match arrival {
                Some(arrival) => {
                    arrival.again(sent.clone());
                    arrival
                }
                None => arrival.insert(log::Arrival::shaped(
                    sent.clone(),
                    self.registry().catalog(),
                )),
            };
            match self.arrived(store, &sent, sampled, None, arrival).await {
                Err(failure) if is_mismatch(&failure) => {
                    self.rerun(stream, &mut tries).await?;
                }
                Ok(handled) => return Ok((Some(Answer::Accepted(handled)), value)),
                Err(Failure::Rejected(rejected)) => {
                    return Ok((Some(Answer::Refused(rejected)), value))
                }
                Err(failure) => return Err(failure),
            }
        }
    }

    /// After a shape's load failed (`failure`): once its backoff is waited
    /// out, `Ok`, when it is retryable and retries are left; else the
    /// failure, handed back.
    async fn reload(
        &self,
        failure: Failure<Rejected>,
        tries: &mut Tries,
    ) -> Result<(), Failure<Rejected>> {
        if !retried(&failure) || tries.retries >= self.retryable().max_retries {
            return Err(failure);
        }
        self.time()
            .backoff(&self.retryable().backoff, tries.retries)
            .await;
        tries.retries += 1;
        Ok(())
    }

    /// After a shaped command was refused for the head it was shaped at
    /// (another write landed between its load and its send): once its
    /// backoff is waited out, `Ok`, under the race re-run cap; at the cap,
    /// [`KernelError::RetryCapExhausted`].
    async fn rerun(&self, stream: &Cover, tries: &mut Tries) -> Result<(), Failure<Rejected>> {
        let cap = self.retryable().max_race_runs.get();
        tries.races += 1;
        if tries.races >= cap {
            return Err(Failure::Kernel(KernelError::RetryCapExhausted {
                stream: Box::new(stream.clone()),
                attempts: tries.races,
                cap,
            }));
        }
        self.time()
            .backoff(&self.retryable().backoff, tries.races - 1)
            .await;
        Ok(())
    }

    /// Handle one book for whatever registered aggregate's stream it names, as
    /// [`Kernel::handle`] does: for an aggregate registered as a bare
    /// `CommandHandlerService` ([`Registry::command_handler`]), which has no
    /// typed [`Aggregate`].
    pub async fn handle_any<S: Store>(
        &self,
        store: &S,
        book: CommandBook,
        sampled: &Sampled,
    ) -> Result<Answer, Failure<Infallible>> {
        answer(self.any(store, book.into(), sampled).await)
    }

    /// Record one fact for whatever registered aggregate's stream it names,
    /// as [`Kernel::record`] does.
    pub async fn record_any<S: Store>(
        &self,
        store: &S,
        book: ReferenceBook,
        sampled: &Sampled,
    ) -> Result<Handled, Failure<Infallible>> {
        recorded(self.any(store, book.into(), sampled).await)
    }

    /// `input`, for whatever registered aggregate's stream it names, its
    /// refusal still the internal failure.
    async fn any<S: Store>(
        &self,
        store: &S,
        input: Input,
        sampled: &Sampled,
    ) -> Result<Handled, Failure<Rejected>> {
        let checked = self.admitted(input, Ok)?;
        self.handle_checked(store, checked, sampled, None).await
    }

    /// SIMPLE (angzarr's `HandleSync`, docs/design/command-handling.md
    /// §10): `book`, for whatever registered aggregate's stream it names, as
    /// [`Kernel::handle_any`] handles it, answered once each projector
    /// `projectors` names has projected the events, with each one's
    /// [`Projection`](crate::v1::Projection) ([`HandledSync`](super::HandledSync);
    /// see [`super::sync`]). A name listed twice is waited for once.
    /// Refused before anything runs: naming none
    /// ([`KernelError::SyncNoProjectors`]), or one not registered for the
    /// events of the book's aggregate, an unknown name included
    /// ([`KernelError::SyncProjectorNotSubscribed`]); a malformed book is
    /// refused as [`Kernel::handle_any`] refuses it. A named projector that
    /// fails, or outlasts the deadline ([`Settings::sync_within`]), fails the
    /// call [`KernelError::SyncProjectionFailed`] with its decision
    /// committed; resent with the same command id, the call is a DUPLICATE
    /// whose named projectors are handed the command's events from their
    /// positions: one past them is handed nothing, its projection covering
    /// them by its position alone.
    pub async fn handle_sync<S: Store>(
        &self,
        store: &S,
        book: CommandBook,
        projectors: &[String],
        sampled: &Sampled,
    ) -> Result<Answer<super::HandledSync>, Failure<Infallible>> {
        answer(self.synced(store, book.into(), projectors, sampled).await)
    }

    /// SIMPLE for a fact (angzarr's `RecordSync`): `book` recorded as
    /// [`Kernel::record_any`] records it, answered as
    /// [`Kernel::handle_sync`] answers a command.
    pub async fn record_sync<S: Store>(
        &self,
        store: &S,
        book: ReferenceBook,
        projectors: &[String],
        sampled: &Sampled,
    ) -> Result<super::HandledSync, Failure<Infallible>> {
        recorded(self.synced(store, book.into(), projectors, sampled).await)
    }

    /// A SIMPLE call of `input`, its refusal still the internal failure.
    async fn synced<S: Store>(
        &self,
        store: &S,
        input: Input,
        projectors: &[String],
        sampled: &Sampled,
    ) -> Result<super::HandledSync, Failure<Rejected>> {
        let (checked, names) = self.admitted(input, |checked| {
            let names = super::sync::named(projectors, checked.aggregate(), self.registry())?;
            Ok((checked, names))
        })?;
        let mut waited = Waited::new(names, self.sync_deadline(), self.time());
        let handled = self
            .handle_checked(store, checked, sampled, Some(&mut waited))
            .await;
        // A named projector's failure is the call's answer, over any the
        // chain met, a store failure included: the spec's exception to
        // "store wins" (sync_modes.feature, C-0677: such a call fails
        // SYNC_HANDLER_FAILED, and no mode waits for reactions). Its
        // caller resends, which waits on the named projectors again.
        let results = waited.finish().map_err(Failure::Kernel)?;
        Ok(super::HandledSync {
            handled: handled?,
            results,
        })
    }

    /// [`Kernel::handle`] from step 2 on; a SIMPLE call's named projectors run
    /// as `waited` says.
    async fn handle_checked<S: Store>(
        &self,
        store: &S,
        checked: Checked,
        sampled: &Sampled,
        waited: Option<&mut Waited<'_>>,
    ) -> Result<Handled, Failure<Rejected>> {
        let identified = checked.identify(sampled);
        let mut arrival = log::Arrival::of(&identified, self.registry().catalog());
        self.arrived(store, &identified, sampled, waited, &mut arrival)
            .await
    }

    /// [`Kernel::handle_checked`] of `identified`, whose `arrival` says what
    /// becomes of it.
    async fn arrived<S: Store>(
        &self,
        store: &S,
        identified: &Identified,
        sampled: &Sampled,
        waited: Option<&mut Waited<'_>>,
        arrival: &mut log::Arrival<'_>,
    ) -> Result<Handled, Failure<Rejected>> {
        let mut port = self.port(store);
        let port = &mut port;
        let mut run = Run::new(self, sampled);
        let mut tries = Tries::default();
        let origin = loop {
            let failure = match run.origin(port, identified.clone()).await {
                Err(failure) => failure,
                answer => break answer,
            };
            if let Err(given_up) = run.again(failure, &mut tries, identified).await {
                break Err(given_up);
            }
        };
        // The input's own failure is its caller's, who holds it: answered, and
        // nothing is kept of it.
        match &origin {
            Ok(origin) => {
                let mut taken = origin.taken();
                // Found by this call after a write whose answer was lost, its
                // events are its own.
                taken.before &= !run.unsure;
                arrival.taken(taken);
            }
            Err(failure) => arrival.not_taken(failure, false),
        }
        match origin? {
            Origin::Duplicate(events) => {
                // A SIMPLE call waits again for the projectors it names;
                // one past the command's events is handed nothing.
                let books = std::iter::once(&events).chain(&run.recorded.steps);
                self.wait_for_projectors(port, books, waited).await;
                Ok(Handled::Duplicate(events))
            }
            Origin::Forwarded(Forwarded::Duplicate(events)) => Ok(Handled::Duplicate(events)),
            Origin::Forwarded(Forwarded::Applied(events)) => {
                run.answered(events);
                (self.wait_for_projectors(port, run.recorded.steps.iter(), waited)).await;
                Ok(Handled::Applied(run.recorded))
            }
            Origin::Wrote(_) => {
                (self.wait_for_projectors(port, run.recorded.steps.iter(), waited)).await;
                Ok(Handled::Applied(run.recorded))
            }
        }
    }

    /// The projectors `waited` names, if any, waited for on each of `books`,
    /// what the call committed, a duplicate's own events first: their failure
    /// is in `waited`, the call's own. One that is not running has not
    /// projected them, and fails the call.
    async fn wait_for_projectors<'b, S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        books: impl Iterator<Item = &'b EventBook> + Clone,
        waited: Option<&mut Waited<'_>>,
    ) {
        let Some(waited) = waited else {
            return;
        };
        for entry in self.registry().projectors() {
            if !waited.waits_for(&entry.name) {
                continue;
            }
            let ours = |book: &&EventBook| {
                let cover = book.cover.as_ref();
                !book.pages.is_empty()
                    && cover.is_some_and(|c| entry.sources.contains(&c.aggregate))
            };
            let runs = self.memory.on_tasks(&entry.name);
            for book in books.clone().filter(ours) {
                match &runs {
                    Some(runs) => {
                        let gone = deletes::is_gone(port, book.cover.as_ref());
                        waited.asked(&entry.name, &**runs, book, gone).await;
                    }
                    None => {
                        waited.stopped(&entry.name, book);
                    }
                }
            }
        }
    }

    /// Step 1 for a `D` stream: the input checked, and naming a `D` stream.
    fn check<D: Aggregate>(&self, input: Input) -> Result<Checked, Failure<Rejected>> {
        self.admitted(input, |checked| match checked.aggregate() == D::NAME {
            true => Ok(checked),
            false => Err(KernelError::WrongAggregate {
                stream: Box::new(checked.cover().clone()),
                expected: D::NAME,
            }),
        })
    }

    /// Step 1: `input` checked, and what its call makes of it (`called`); one
    /// that is refused so is told of ([`log::not_admitted`]).
    fn admitted<T>(
        &self,
        input: Input,
        called: impl FnOnce(Checked) -> Result<T, KernelError>,
    ) -> Result<T, Failure<Rejected>> {
        let sent = input.clone();
        let checked = check(input, self.registry().catalog()).map_err(KernelError::Malformed);
        checked.and_then(called).map_err(|error| {
            log::not_admitted(&sent, &error, self.registry().catalog());
            Failure::Kernel(error)
        })
    }
}

/// Whether `failure` is the kernel's answer to a command whose expected
/// sequence was not the head (ABORTED `EXPECTED_SEQUENCE_MISMATCH`).
pub(crate) fn is_mismatch(failure: &Failure<Rejected>) -> bool {
    matches!(
        failure,
        Failure::Kernel(KernelError::Router(coded))
            if coded.key == angzarr_proto::v1::AngzarrReason::ExpectedSequenceMismatch.as_str_name()
    )
}

/// Whether `failure` says that its target's stream ended or was deleted:
/// nothing is recorded there any more. An accepted cost: a command that the
/// stream took before an event's own answer deleted it, sent again when that
/// event is handed again, is told as one that was not taken.
fn is_over(failure: &Failure<Rejected>) -> bool {
    use angzarr_proto::v1::AngzarrReason::{StreamEnded, StreamPurged};
    let over = [StreamEnded, StreamPurged].map(|reason| reason.as_str_name());
    matches!(
        failure,
        Failure::Kernel(KernelError::Router(coded)) if over.contains(&coded.key.as_str())
    )
}

/// Of `kept`, the failure met first (none yet), and `met`, met after it, the
/// one a call answers: a store failure wins over any other, whatever failed
/// before it (owner's rulings, 2026-12-12, "store wins everywhere"); else the
/// first stands.
pub(crate) fn keep_failure<F: Weighed>(kept: Option<F>, met: F) -> F {
    match kept {
        Some(kept) if kept.stored() || !met.stored() => kept,
        _ => met,
    }
}

/// A failure [`keep_failure`] weighs: whether it is the store's.
pub(crate) trait Weighed {
    /// Whether the store failed.
    fn stored(&self) -> bool;
}

/// A call or a step in progress: what the application sampled for the whole of
/// it (one instant; one minted command id, for the originating command only);
/// and what it recorded.
struct Run<'k> {
    /// The kernel it runs on: its settings, and what it remembers.
    kernel: &'k Kernel,
    sampled: &'k Sampled,
    recorded: Recorded,
    /// How a failure that may pass, and a race lost, is tried again.
    retry: OnRetryable,
    /// A message to the stream of the event in hand found it over ([`is_over`]).
    over: bool,
    /// The facts of the event in hand that nobody takes ([`Sent::Untaken`]),
    /// each with why: told of once the whole answer is through.
    untaken: Vec<(Input, AngzarrReason)>,
    /// A write of it failed, and may have landed.
    unsure: bool,
}

/// What the messages of an answer came to, each of them answered.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Reacted {
    /// They were sent.
    Sent,
    /// The same, but for its deletes: the event was found to be deleted
    /// meanwhile, and nothing of the step is to be saved.
    Deleted,
}

/// What the originating command's step came to.
enum Origin {
    /// Step 3 found its events already: these.
    Duplicate(EventBook),
    /// It was decided, and wrote its events: the first and the last sequence, if
    /// it has any.
    Wrote(Option<(u64, u64)>),
    /// Its aggregate is remote: its coordinator's answer.
    Forwarded(Forwarded),
}

impl Origin {
    /// What the log says of it.
    fn taken(&self) -> log::Taken {
        let (before, recorded) = match self {
            Origin::Wrote(recorded) => (false, *recorded),
            Origin::Duplicate(events) | Origin::Forwarded(Forwarded::Duplicate(events)) => {
                (true, sequences(events))
            }
            Origin::Forwarded(Forwarded::Applied(events)) => (false, sequences(events)),
        };
        log::Taken { before, recorded }
    }
}

/// The first and the last sequence of `events`, if there are any.
fn sequences(events: &EventBook) -> Option<(u64, u64)> {
    let (first, last) = (events.pages.first()?, events.pages.last()?);
    Some((first.plain_sequence(), last.plain_sequence()))
}

/// Whether a call whose caller waits runs its step again after `failure`: one
/// that may pass ([`may_pass`]), but an ABORTED, which is the caller's to read
/// again and resend. A race lost at the write is [`raced`]'s.
fn retried(failure: &Failure<Rejected>) -> bool {
    use angzarr_router::error::Code;
    matches!(failure, Failure::Kernel(error)
        if may_pass(error) && fault_of_kernel(error).status != Some(Code::Aborted))
}

/// The store's refusal, when `failure` is a write lost to another write to
/// the same stream (the store's conflict: it landed between the step's
/// load and its write): run again on the new head, for any caller (optimistic
/// concurrency, per stream only; docs/design/pipeline.md §4). A conflict
/// whose rollback then failed is still one: a cascade is its first.
fn raced(failure: &Failure<Rejected>) -> Option<&StoreError> {
    match failure {
        Failure::Kernel(KernelError::Store(refused))
            if matches!(refused.first(), StoreError::Conflict { .. }) =>
        {
            Some(refused)
        }
        _ => None,
    }
}

/// How often one command's step has been run again: retries of a
/// retryable failure, and runs that lost the race at the write.
#[derive(Default)]
struct Tries {
    retries: u32,
    races: u32,
}

/// What became of a handler's message, sent.
enum Sent {
    /// Its target took it, or had it already.
    Taken,
    /// Its target's stream is over ([`is_over`]), and nobody will take it.
    Over,
    /// Its aggregate takes no fact of its type, which any may take.
    Untaken,
    /// A command, refused with this typed refusal, packed.
    Refused(Any),
}

/// One event a policy or a reactor is at: who it is, the event as it is handed
/// it, and its tries.
#[derive(Clone, Copy)]
struct Turn<'a> {
    policy: &'a PolicyEntry,
    event: &'a EventBook,
    tries: &'a Attempts<'a>,
    /// What is sent for it now is the compensation of a refusal.
    compensates: bool,
}

impl<'k> Run<'k> {
    fn new(kernel: &'k Kernel, sampled: &'k Sampled) -> Run<'k> {
        Run {
            kernel,
            sampled,
            recorded: Recorded::default(),
            retry: kernel.retryable(),
            over: false,
            untaken: Vec::new(),
            unsure: false,
        }
    }

    /// [`decide`], measured: the input's causation depth for the aggregate
    /// taking it (rule A21: no chain is capped, a runaway shows here), and
    /// its refusal per command and refusal type (rule A13: a refusal is an
    /// OK answer, so no status metric shows it). Only a decision this
    /// kernel makes is measured; a forwarded input is its coordinator's.
    /// Answered with what it was decided on: a snapshot that the logic cannot
    /// decode is left out, and the input decided once more on the events alone
    /// ([`Contextual::without_its_snapshot`]).
    async fn decided<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        mut contextual: Contextual,
    ) -> Result<(Contextual, Decided), Failure<Rejected>> {
        let input = &contextual.command;
        let registry = self.kernel.registry();
        self.kernel
            .measured_by()
            .causation_depth(input.aggregate(), input.depth());
        let mut decided = decide(&contextual, self.sampled, registry).await;
        if let Some(why) = contextual.snapshot_undecoded(&decided) {
            contextual = contextual.without_its_snapshot(&why, port).await?;
            decided = decide(&contextual, self.sampled, registry).await;
        }
        if let Err(Failure::Rejected(rejected)) = &decided {
            let command_type = super::payload::type_name(&contextual.current.type_url);
            let refusal_type = super::payload::type_name(&rejected.refusal_object().type_url);
            self.kernel
                .measured_by()
                .refused(command_type, refusal_type);
        }
        Ok((contextual, decided?))
    }

    /// `command`'s step, its write `refused` for a race lost, after
    /// `tries`: run again (`Ok`) once its backoff is waited out, under
    /// the race re-run cap; at the cap given up,
    /// [`KernelError::RetryCapExhausted`] (`Err`). Either way the refusal is logged
    /// ([`log::contention`]), the aggregate named as the component that
    /// lost.
    async fn race_lost(
        &mut self,
        refused: &StoreError,
        tries: &mut Tries,
        command: &Identified,
    ) -> Result<(), Failure<Rejected>> {
        tries.races += 1;
        let cap = self.retry.max_race_runs.get();
        if tries.races >= cap {
            log::contention(command.aggregate(), refused, log::Lost::GivenUp);
            let given_up = KernelError::RetryCapExhausted {
                stream: Box::new(command.cover().clone()),
                attempts: tries.races,
                cap,
            };
            return Err(Failure::Kernel(given_up));
        }
        log::contention(command.aggregate(), refused, log::Lost::Rerun);
        self.kernel
            .time()
            .backoff(&self.retry.backoff, tries.races - 1)
            .await;
        Ok(())
    }

    /// `command`'s step, whose caller waits, failed with `failure` after
    /// `tries`: run again (`Ok`) once its backoff is waited out, `tries` one
    /// more. One that is not, or has had all its retries, is the answer
    /// (`Err`). A race lost at the write ([`raced`]) runs again up to the race
    /// re-run cap; at the cap it is given up,
    /// [`KernelError::RetryCapExhausted`] in its place.
    ///
    /// One that a component elsewhere sent is its sender's to try again, but for
    /// a lost race: its tries here and there would multiply.
    ///
    /// Nothing is dead-lettered: a caller who waits is answered, and holds the
    /// command (owner ruling, 2026-10-31; decision 14.85), a fact's sender too
    /// (decision 14.120).
    async fn again(
        &mut self,
        failure: Failure<Rejected>,
        tries: &mut Tries,
        command: &Identified,
    ) -> Result<(), Failure<Rejected>> {
        if let Some(refused) = raced(&failure) {
            return self.race_lost(refused, tries, command).await;
        }
        let spent = tries.retries >= self.retry.max_retries;
        if command.is_reaction() || !retried(&failure) || spent {
            return Err(failure);
        }
        self.kernel
            .time()
            .backoff(&self.retry.backoff, tries.retries)
            .await;
        tries.retries += 1;
        Ok(())
    }

    /// The originating command's step: load then deduplicate, then
    /// dispatch through the router and write its events, alone.
    async fn origin<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        identified: Identified,
    ) -> Result<Origin, Failure<Rejected>> {
        if let Some(remote) = self
            .kernel
            .registry()
            .remote_coordinator(identified.aggregate())
        {
            let forwarded = forward(remote, &identified).await?;
            return Ok(Origin::Forwarded(forwarded));
        }
        let cover = identified.cover().clone();
        let novel = match deduplicate(port, self.kernel.registry(), identified).await? {
            Deduplicated::Duplicate { events } => return Ok(Origin::Duplicate(*events)),
            Deduplicated::Novel(novel) => novel,
        };
        let contextual = load(
            port,
            *novel,
            self.kernel.registry(),
            self.kernel.window_capped_at(),
        )
        .await?;
        let head = contextual.head();
        let (contextual, decided) = self.decided(port, contextual).await?;
        let (pages, history) = (decided.pages, decided.history);
        if !pages.is_empty() {
            port.typing(&decided.typed);
            let state = (self.kernel.snapshots()).judged(
                &cover.aggregate,
                contextual.stored,
                decided.snapshot.as_ref(),
            );
            let written = port.write(&cover, head, (&pages, state)).await;
            written.map_err(|error| {
                self.unsure |= matches!(error.first(), StoreError::Unavailable { .. });
                Failure::Kernel(on_write(&cover.aggregate, &cover, error))
            })?;
        }
        self.recorded
            .keep(&cover, contextual.into_history(history, &pages));
        let last = head + pages.len() as u64;
        let recorded = (last > head).then(|| (head, last - 1));
        self.record(cover, head, pages);
        Ok(Origin::Wrote(recorded))
    }

    /// `due`, the messages of `turn`'s event, each sent as a step of its own
    /// ([`Run::output`]) whatever came of the others: the messages of one
    /// answer have no order among them (ruling 409). The deletes among them go last
    /// ([`Run::delete`]), and none goes while anything else failed, or once the
    /// event is known to be deleted itself, which is answered.
    ///
    /// # Errors
    ///
    /// What came of those that failed, together ([`Ended::and`]).
    async fn deliver<S: Store + Purge>(
        &mut self,
        port: &mut StorePort<'_, S>,
        turn: Turn<'_>,
        due: Vec<Checked>,
    ) -> Result<Reacted, Ended> {
        let mut failed: Option<Ended> = None;
        let (deletes, messages): (Vec<_>, Vec<_>) = due.into_iter().partition(deletes::is_delete);
        for message in messages {
            if let Err(met) = self.output(port, turn, message).await {
                failed = Some(Ended::with(failed, met));
            }
        }
        failed.map_or(Ok(()), Err)?;
        self.delete(port, turn, deletes).await
    }

    /// One message of `turn`'s event, and, when it is a command that was
    /// refused, the compensation that the refusal callback answers
    /// ([`Run::handle_refusal`]): one fact, which nothing refuses, or none. A
    /// message for a stream that is over ([`is_over`]) nothing mends: it is
    /// done.
    async fn output<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        turn: Turn<'_>,
        checked: Checked,
    ) -> Result<(), Ended> {
        let delivered = checked.identify(self.sampled);
        let refusal = match self.delivered(port, turn, &delivered).await? {
            Sent::Refused(refusal) => refusal,
            Sent::Over | Sent::Untaken | Sent::Taken => return Ok(()),
        };
        let Some(fact) = self.handle_refusal(turn, &refusal, &delivered).await? else {
            return Ok(());
        };
        let turn = Turn {
            compensates: true,
            ..turn
        };
        let fact = fact.identify(self.sampled);
        self.delivered(port, turn, &fact).await?;
        Ok(())
    }

    /// `message`, of `turn`'s event, as a step of its own, sent a few times
    /// under its one id while it fails.
    async fn delivered<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        turn: Turn<'_>,
        message: &Identified,
    ) -> Result<Sent, Ended> {
        let mut tries = turn.tries.sending();
        loop {
            match self.sent(port, turn, message).await {
                Ok(sent) => return Ok(sent),
                Err(error) => tries.again(error).await?,
            }
        }
    }

    /// `turn`'s answer to its event (one stored event), tried a few times: its
    /// outputs, addressed and checked ([`addressed`]) and each stamped, the
    /// event its trigger. An answer that is
    /// malformed (decision 14.141 among them, and an output the kernel would
    /// refuse as any input, [`Run::sound`]: one for an aggregate it cannot
    /// route, C-0736) is refused whole, a failure of the call as any other,
    /// nothing sent (policies.md §2). A fact that any aggregate may take, to one
    /// that runs nowhere, is left out ([`Run::tell_untaken`]).
    async fn orders<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        turn: Turn<'_>,
    ) -> Result<Vec<Checked>, Ended> {
        let Turn { policy, event, .. } = turn;
        let request = &cpb::ReactRequest {
            events: Some(event.clone()),
        };
        // The events' typed payloads, beside the call: what the call holds
        // in memory, or decodes once, for every handler it is handed to.
        let handed = &(event.cover.as_ref())
            .map(|cover| port.handed(cover, &event.pages))
            .unwrap_or_default();
        let run = &*self;
        let catalog = run.kernel.registry().catalog();
        let reacted = || async move {
            let answer = route::handing(handed.clone(), || policy.react(request)).await;
            let answer = answer.map_err(handlers_own)?;
            let orders = checked_orders(policy, catalog, event, answer.outputs);
            let orders = orders.map_err(KernelError::Router)?;
            let to_nobody = |order: &Order| policy.declared().is_to_nobody(catalog, order);
            let (left, orders): (Vec<_>, Vec<_>) = orders.into_iter().partition(to_nobody);
            Ok((run.sound(orders)?, left))
        };
        let (orders, left) = turn.tries.trying(reacted).await?;
        let nowhere = AngzarrReason::PolicyCommandUnknownAggregate;
        (self.untaken).extend(left.into_iter().map(|order| (order.input, nowhere)));
        Ok(orders)
    }

    /// A person told of each fact of `turn`'s event that nobody took, its whole
    /// answer being through: told sooner, one fact would be told of each time
    /// that its event is handed again.
    fn tell_untaken(self, turn: Turn<'_>) {
        let (event, _) = trigger_of(turn.event);
        for (fact, why) in &self.untaken {
            log::fact_not_taken((turn.policy.name(), &event), fact, *why);
        }
    }

    /// `delivered`, a message of `turn`'s handler, sent once, as a step of its
    /// own, and what became of it. A status is no answer (ruling 366), but for
    /// the one that says of a fact that any aggregate may take that this one,
    /// elsewhere, does not. One here is asked before ([`Run::is_unlisted`]).
    async fn sent<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        turn: Turn<'_>,
        delivered: &Identified,
    ) -> Result<Sent, KernelError> {
        let fact = delivered.arm() == Arm::Fact;
        let payload_type = type_name(&delivered.payload().type_url);
        let shared = fact && turn.policy.declared().shares(payload_type);
        let mut arrival = log::Arrival::of(delivered, self.kernel.registry().catalog());
        let unlisted = match shared {
            true => self.is_unlisted(port, delivered).await,
            false => Ok(false),
        };
        let stepped = match unlisted {
            Ok(true) => return Ok(self.passed_over(delivered, arrival)),
            Ok(false) => self.step(port, delivered).await,
            Err(error) => Err(Failure::Kernel(error)),
        };
        let failure = match stepped {
            Ok(taken) => {
                arrival.taken(taken);
                return Ok(Sent::Taken);
            }
            Err(failure) => failure,
        };
        if shared && self.is_unlisted_elsewhere(delivered, &failure) {
            return Ok(self.passed_over(delivered, arrival));
        }
        let over = is_over(&failure);
        arrival.not_taken(&failure, over && (turn.compensates || !fact));
        if over {
            self.over |= turn.event.cover.as_ref() == Some(delivered.cover());
            return Ok(Sent::Over);
        }
        match failure {
            Failure::Rejected(rejected) if !fact => {
                Ok(Sent::Refused(rejected.refusal_object().clone()))
            }
            Failure::Rejected(rejected) => Err(undeclared(&rejected)),
            Failure::Kernel(error) => Err(error),
        }
    }

    /// `fact`, which its aggregate does not take, kept to be told of
    /// ([`Run::tell_untaken`]), and not as the `arrival` that it is.
    fn passed_over(&mut self, fact: &Identified, mut arrival: log::Arrival<'_>) -> Sent {
        arrival.passed_over();
        let why = AngzarrReason::NoFactHandler;
        self.untaken.push((fact.to_input(), why));
        Sent::Untaken
    }

    /// Whether the aggregate of `fact` runs here and does not list its type, as
    /// its upcaster has it now: what its coordinator decides a client's fact by.
    /// One that its stream has already is known by its id, and is not judged
    /// (AGG-REPEAT-001).
    ///
    /// # Errors
    ///
    /// The store's; or the upcaster does not say: it is not described yet, it is
    /// away, or it is wrong.
    async fn is_unlisted<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        fact: &Identified,
    ) -> Result<bool, KernelError> {
        let registry = self.kernel.registry();
        let (catalog, aggregate) = (registry.catalog(), fact.aggregate());
        if catalog.is_remote(aggregate) {
            return Ok(false);
        }
        let recorded = port.find_command(fact.cover(), fact.command_id()).await;
        if !recorded.map_err(KernelError::Store)?.is_empty() {
            return Ok(false);
        }
        let current = crate::coordinator::upcast(registry, fact).await;
        let current = current.map_err(|error| KernelError::Upcast {
            stream: Box::new(fact.cover().clone()),
            error,
        })?;
        Ok(!catalog.takes_fact(aggregate, type_name(&current.type_url)))
    }

    /// Whether `failure` is the word of `fact`'s aggregate, elsewhere, that it
    /// takes none of its type.
    fn is_unlisted_elsewhere(&self, fact: &Identified, failure: &Failure<Rejected>) -> bool {
        let reason = AngzarrReason::NoFactHandler.as_str_name();
        (self.kernel.registry().catalog()).is_remote(fact.aggregate())
            && matches!(failure, Failure::Kernel(KernelError::Router(coded)) if coded.key == reason)
    }

    /// The refusal callback of `turn`'s policy (decision 46 #5, the one
    /// refusal path) for `delivered`, sent for its event and refused with
    /// `refusal`, tried a few times: its compensation, one fact or none, checked,
    /// addressed and stamped ([`compensation`]). Its failure is the event's, as
    /// React's is, and so is an answer its checks refuse: the letter holds the
    /// trigger, never the refusal (C-1521).
    async fn handle_refusal(
        &self,
        turn: Turn<'_>,
        refusal: &Any,
        delivered: &Identified,
    ) -> Result<Option<Checked>, Ended> {
        let Turn { policy, event, .. } = turn;
        let request = &refusal_request(refusal, event, delivered.to_command());
        let refused = || async move {
            let answer = policy.handle_refusal(request).await.map_err(handlers_own)?;
            let Some(fact) = answer.compensation else {
                return Ok(None);
            };
            let (trigger, meta) = &trigger_of(event);
            let catalog = self.kernel.registry().catalog();
            let refused = delivered.command_id();
            let order = compensation(policy.declared(), catalog, refused, (trigger, meta), fact);
            let order = order.map_err(KernelError::Router)?;
            order.map(|order| self.checked(order)).transpose()
        };
        turn.tries.trying(refused).await
    }

    /// `orders`, an answer's, checked as the kernel checks any input: the first
    /// it would refuse is its handler's bug, and nothing of the answer is sent.
    fn sound(&self, orders: Vec<Order>) -> Result<Vec<Checked>, KernelError> {
        (orders.into_iter().map(|order| self.checked(order))).collect()
    }

    /// `order`, one of [`Run::sound`]'s.
    fn checked(&self, order: Order) -> Result<Checked, KernelError> {
        let checked = order.check(self.kernel.registry().catalog());
        checked.map_err(|malformed| malformed_output(&order.input, malformed))
    }

    /// `command`, a handler's message, as a step of its own, as
    /// [`Run::attempt`] runs it, run again while it loses the race at its
    /// write, to its cap.
    async fn step<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        command: &Identified,
    ) -> Result<log::Taken, Failure<Rejected>> {
        let mut tries = Tries::default();
        loop {
            let failure = match self.attempt(port, command.clone()).await {
                Err(failure) => failure,
                taken => return taken,
            };
            match raced(&failure) {
                None => return Err(failure),
                Some(refused) => self.race_lost(refused, &mut tries, command).await?,
            }
        }
    }

    /// `command` as a step of its own in the stream it names: load,
    /// deduplicate, dispatch through the router, and write its events. A
    /// command found applied already (its events landed before a crash, or
    /// before a write whose answer failed) writes nothing and is
    /// answered as its first application was.
    async fn attempt<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        command: Identified,
    ) -> Result<log::Taken, Failure<Rejected>> {
        let origin = self.origin(port, command).await?;
        let taken = origin.taken();
        if let Origin::Forwarded(Forwarded::Applied(events)) = origin {
            self.answered(events);
        }
        Ok(taken)
    }

    /// A remote coordinator's `events` for a step it handled, as the
    /// chain's answer: in its books, beside the streams written here, and
    /// not among the steps written here (nothing of it was).
    fn answered(&mut self, events: EventBook) {
        if !events.pages.is_empty() {
            self.recorded.books.push(events);
        }
    }

    /// A step's write: its events, as the chain's answer.
    fn record(&mut self, cover: Cover, head: u64, pages: Vec<EventPage>) {
        if pages.is_empty() {
            return;
        }
        let next_sequence = Some(Sequence::at(head + pages.len() as u64));
        self.recorded.steps.push(EventBook {
            cover: Some(cover.clone()),
            snapshot: None,
            next_sequence,
            pages: pages.clone(),
        });
        match self
            .recorded
            .books
            .iter_mut()
            .find(|book| book.cover.as_ref() == Some(&cover))
        {
            Some(book) => {
                book.pages.extend(pages);
                book.next_sequence = next_sequence;
            }
            None => self.recorded.books.push(EventBook {
                cover: Some(cover),
                snapshot: None,
                next_sequence,
                pages,
            }),
        }
    }
}

/// `error`, an event handler's own answer, as the kernel takes it
/// ([`route::from_handler`]).
fn handlers_own(error: angzarr_router::error::CodedError) -> KernelError {
    KernelError::Router(route::from_handler(error))
}

// A stream's delete.
#[path = "deletes.rs"]
pub(crate) mod deletes;

// The steps of policies.
#[path = "served.rs"]
pub(crate) mod served;

// The triggered catch-up (decision 14.166).
#[path = "catch_up.rs"]
pub(crate) mod catch_up;

/// `policy`'s React `outputs` for `event`, a book of one event, their
/// trigger: checked ([`addressed`]) and stamped ([`answered`]).
fn checked_orders(
    policy: &PolicyEntry,
    catalog: &Catalog,
    event: &EventBook,
    outputs: Vec<cpb::Output>,
) -> Result<Vec<Order>, angzarr_router::error::CodedError> {
    let (trigger, meta) = trigger_of(event);
    let addressed = addressed(policy.declared(), catalog, &trigger, outputs)?;
    Ok(answered(policy.name(), &trigger, &meta, addressed))
}

/// The one event of `event`, as its handler's outputs name it, and its meta.
fn trigger_of(event: &EventBook) -> (EventRef, EventMeta) {
    let page = event.pages.first();
    let trigger = EventRef {
        stream: event.cover.clone(),
        sequence: page.and_then(|page| page.sequence),
    };
    let meta = page.and_then(|page| page.meta.clone());
    (trigger, meta.unwrap_or_default())
}

#[cfg(test)]
#[path = "handle.test.rs"]
mod tests;

#[cfg(test)]
#[path = "handle_retries.test.rs"]
pub(crate) mod retries_tests;

// A handler's failures, as the kernel answers and retries them: a remote handler's, a hand-written table's, a refusal fact's source.
#[cfg(test)]
#[path = "handler_failures.test.rs"]
mod handler_failures_tests;

// Projectors run after the commit: their failures, and the aggregates
// each is handed the books of.
#[cfg(test)]
#[path = "projectors.test.rs"]
mod projectors_tests;

// Inline projectors' positions: from 0, caught up from their marks after a
// commit, on resume and in a SIMPLE call that names them.
#[cfg(test)]
#[path = "projector_positions.test.rs"]
mod projector_positions_tests;

// A projector's own failure: its event's letter.
#[cfg(test)]
#[path = "projector_failures.test.rs"]
mod projector_failures_tests;

// Same-stream concurrency, optimistic: forced races on one stream.
#[cfg(test)]
#[path = "concurrency.test.rs"]
mod concurrency_tests;

// The staleness check at load, the race at the write, and the caps.
#[cfg(test)]
#[path = "races.test.rs"]
mod races_tests;

// What every caller wrote around the kernel: no log, load, the state a
// commit left, the typed refusal, and a command shaped at the head.
#[cfg(test)]
#[path = "seams.test.rs"]
mod seams_tests;
