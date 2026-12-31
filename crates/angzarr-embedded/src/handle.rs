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
//!   call, answering the results of the handlers it names, whose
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
//!   callback (decision 14.89). It answers a [compensation], one fact or none,
//!   checked, addressed to the event's stream and stamped as React's outputs
//!   but with an id derived from the refused command's (decision
//!   14.145), and recorded there and then, a step of its own: the stream is the
//!   [saga log], and is looked in before a command is sent for an event that may
//!   have been handled before ([`Run::is_compensated`]). A target's failure
//!   is no answer, whatever its status, and is never translated;
//! - **a call or a message that fails** is tried a few times
//!   ([`super::attempts`]). What is still not done then is the event's failure,
//!   and the event is the dead letter: nothing says that any message was sent,
//!   and the position stays before it.
//!
//! Which policies run is the registry's one list ([`Registry::policy`]). Each
//! output's provenance carries its causation depth, one more than its trigger's,
//! and an answer with one past the limit ([`Settings::max_hops`]) is refused whole:
//! so a chain without end stops, whatever its handlers are declared to send.
//!
//! [compensation]: https://github.com/angzarr-io/angzarr/blob/main/docs/prior-art.md#compensating-transaction
//! [saga log]: https://github.com/angzarr-io/angzarr/blob/main/docs/prior-art.md#saga-log

use crate::Timestamp;
use std::convert::Infallible;
use std::num::NonZeroU32;
use std::sync::Arc;

use angzarr_bus::event_hub::StreamKey;
use angzarr_coordinator_base::Written;
use angzarr_proto::unreachable::{Logic, BROKEN_OFF};
use angzarr_proto::v1::{
    AngzarrReason, CommandBook, Cover, EventBook, EventMeta, EventPage, EventRef, ReferenceBook,
    Sequence, Uuid,
};
use angzarr_router::cpb;

use super::aggregate::Aggregate;
use super::answer::{answer, recorded, undeclared, unrefused, Answer, Handled, Recorded};
use super::attempts::{may_pass, reason, Attempts, Ended};
use super::book::CommandBookExt;
use super::catalog::Catalog;
use super::check::{check, known_edition, Arm, Checked, Identified, Input};
use super::coordinator::{decide, deduplicate, load, read_history, Deduplicated};
use super::coordinator::{forward, router_failure, Contextual, Decided, Forwarded};
use super::error::{
    crashed, fault_of_kernel, malformed_output, on_write, told_as, Failure, KernelError,
};
use super::failures::RuntimeMemory;
use super::hearers::OutboxHearers;
use super::log;
use super::on_heap::on_heap;
use super::payload::type_name;
use super::policy::{addressed, answered, compensation, compensation_ids, refusal_request, Order};
use super::registry::{PolicyEntry, Registry};
use super::route::{self, Rejected};
use super::settings::Settings;
use super::snapshot_policy::SnapshotPolicy;
use super::sources::any_caused_by_or_deleted;
use super::state_cache::StateCache;
use super::store::{Store, StoreError, StorePort};
use super::stream::Stream;
use super::sync::{Hearers, Listening, Waited};
use super::trace_steps::{self, Arriving, Met};
#[cfg(feature = "opentelemetry")]
use angzarr_ports::metrics::GlobalOpenTelemetry;
use angzarr_ports::metrics::Metrics;
#[cfg(not(feature = "opentelemetry"))]
use angzarr_ports::metrics::Unmeasured;
use angzarr_ports::{Backoff, Delete, DynEventRead, SignedDuration, Time};
use tracing::{Instrument as _, Span};

/// The caps the kernel judges by unless told otherwise: the pipeline's
/// ([`angzarr_coordinator_base::rules`]).
pub use angzarr_coordinator_base::rules::{
    DEFAULT_MAX_HOPS, DEFAULT_RACE_RUNS, DEFAULT_WINDOW_CAP,
};

/// What the kernel does with a failure that may pass (decision 14.37: one that
/// is neither a business refusal nor a bug, the kernel's
/// [`Recovery::Retry`](super::Recovery::Retry): UNAVAILABLE, a crash among
/// them, UNIMPLEMENTED, DEADLINE_EXCEEDED, RESOURCE_EXHAUSTED and the like):
/// make the call again after a backoff, up to `max_retries` times. Then it is
/// given up: a command or a fact its caller waits for is answered as it last
/// failed (owner ruling; decision 14.120), and the event of a
/// handler whose own call it was, or whose message, is its dead letter, tried
/// again when something has its stream looked at. The `n`th retry (from 0)
/// waits its `backoff` curve's delay `n` ([`Backoff::delay`]: `initial` times
/// `multiplier` to the `n`, at most `max`, moved at random either side by up to
/// `jitter` of it), its draw the host's ([`Time::draw`]). On by default;
/// `max_retries = 0` turns it off: one call, and given up.
///
/// An event that a broker does not take ([`Settings::publish_to`]) is never given
/// up: `max_retries` is how many of its tries fail before the host is told with an
/// alert.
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
                initial: SignedDuration::from_millis(100),
                multiplier: 2.0,
                max: SignedDuration::from_secs(5),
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

    /// The store port of a call on `store`: the state cache the kernel keeps, and who
    /// has to hear of what it saves.
    pub(crate) fn port<'s, S>(&'s self, store: &'s S) -> StorePort<'s, S> {
        StorePort::new(store)
            .cached(self.cache.as_ref())
            .heard_by(OutboxHearers::of(&self.settings), &self.memory)
            .traced(&**self.settings.traced_by())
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

    /// How long a SIMPLE call waits for the handlers it names
    /// ([`Settings::sync_within`]).
    pub fn sync_deadline(&self) -> Option<SignedDuration> {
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
        now: Timestamp,
    ) -> Result<Answer, Failure<Infallible>>
    where
        D: Aggregate,
        S: Store,
    {
        answer(self.handle_refusable::<D, S>(store, book, now).await)
    }

    /// [`Kernel::handle`], its refusal still the internal failure.
    async fn handle_refusable<D, S>(
        &self,
        store: &S,
        book: CommandBook,
        now: Timestamp,
    ) -> Result<Handled, Failure<Rejected>>
    where
        D: Aggregate,
        S: Store,
    {
        let checked = self.check::<D>(book.into())?;
        self.handle_checked(store, checked, now).await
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
        now: Timestamp,
    ) -> Result<Handled, Failure<Infallible>>
    where
        D: Aggregate,
        S: Store,
    {
        recorded(self.record_refusable::<D, S>(store, book, now).await)
    }

    /// [`Kernel::record`], its failure as the chain answered it.
    async fn record_refusable<D, S>(
        &self,
        store: &S,
        book: ReferenceBook,
        now: Timestamp,
    ) -> Result<Handled, Failure<Rejected>>
    where
        D: Aggregate,
        S: Store,
    {
        let checked = self.check::<D>(book.into())?;
        self.handle_checked(store, checked, now).await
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

    /// The command `command_id`, shaped from the `D` stream `stream`'s state and
    /// sent at the head it was shaped from: [`Kernel::load`]s the stream, hands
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
        command_id: Uuid,
        now: Timestamp,
        shape: impl FnMut(&D::State) -> (Option<P>, T),
    ) -> Result<(Option<Answer>, T), Failure<Infallible>>
    where
        D: Aggregate,
        S: Store,
        P: super::payload::Payload,
    {
        (self
            .shaped::<D, S, P, T>(store, (stream, command_id, now), shape)
            .await)
            .map_err(unrefused)
    }

    /// [`Kernel::handle_shaped`], its refusal still the internal failure.
    async fn shaped<D, S, P, T>(
        &self,
        store: &S,
        sent: (&Cover, Uuid, Timestamp),
        shape: impl FnMut(&D::State) -> (Option<P>, T),
    ) -> Result<(Option<Answer>, T), Failure<Rejected>>
    where
        D: Aggregate,
        S: Store,
        P: super::payload::Payload,
    {
        let mut arrival = None;
        let shaped = self.sent_shaped::<D, S, P, T>(store, sent, shape, &mut arrival);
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
        (stream, command_id, now): (&Cover, Uuid, Timestamp),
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
            let book = CommandBook::command(stream.clone(), payload.into_any()).at(head);
            let book = book.with_id(command_id.clone());
            let sent = self.check::<D>(book.into())?.identify();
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
            match self.arrived(store, &sent, now, None, arrival).await {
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
        now: Timestamp,
    ) -> Result<Answer, Failure<Infallible>> {
        answer(self.any(store, book.into(), now).await)
    }

    /// Record one fact for whatever registered aggregate's stream it names,
    /// as [`Kernel::record`] does.
    pub async fn record_any<S: Store>(
        &self,
        store: &S,
        book: ReferenceBook,
        now: Timestamp,
    ) -> Result<Handled, Failure<Infallible>> {
        recorded(self.any(store, book.into(), now).await)
    }

    /// `input`, for whatever registered aggregate's stream it names, its
    /// refusal still the internal failure.
    async fn any<S: Store>(
        &self,
        store: &S,
        input: Input,
        now: Timestamp,
    ) -> Result<Handled, Failure<Rejected>> {
        let checked = self.admitted(input, Ok)?;
        self.handle_checked(store, checked, now).await
    }

    /// SIMPLE (angzarr's `HandleSync`, docs/design/command-handling.md
    /// §10): `book`, for whatever registered aggregate's stream it names, as
    /// [`Kernel::handle_any`] handles it, answered once each handler
    /// `handlers` names, a projector, a policy or a reactor, has handled the
    /// events, with each one's
    /// [`HandlerResult`](crate::v1::HandlerResult) ([`HandledSync`](super::HandledSync);
    /// see [`super::sync`]). A name listed twice is waited for once.
    /// Refused before anything runs: naming none
    /// ([`KernelError::SyncNoProjectors`]), or one not registered for the
    /// events of the book's aggregate, an unknown name included
    /// ([`KernelError::SyncProjectorNotSubscribed`]); a malformed book is
    /// refused as [`Kernel::handle_any`] refuses it. The command is
    /// answered as accepted once it is recorded: a named handler that fails, or
    /// outlasts the deadline ([`Settings::sync_within`]), has that as its result.
    /// Resent with the same command id, the call is a DUPLICATE
    /// whose named handlers are handed the command's events from their
    /// positions: one past them is handed nothing: its position says that
    /// it is done with them.
    pub async fn handle_sync<S: Store>(
        &self,
        store: &S,
        book: CommandBook,
        handlers: &[String],
        now: Timestamp,
    ) -> Result<Answer<super::HandledSync>, Failure<Infallible>> {
        answer(self.synced(store, book.into(), handlers, now).await)
    }

    /// SIMPLE for a fact (angzarr's `RecordSync`): `book` recorded as
    /// [`Kernel::record_any`] records it, answered as
    /// [`Kernel::handle_sync`] answers a command.
    pub async fn record_sync<S: Store>(
        &self,
        store: &S,
        book: ReferenceBook,
        handlers: &[String],
        now: Timestamp,
    ) -> Result<super::HandledSync, Failure<Infallible>> {
        recorded(self.synced(store, book.into(), handlers, now).await)
    }

    /// A SIMPLE call of `input`, its refusal still the internal failure.
    async fn synced<S: Store>(
        &self,
        store: &S,
        input: Input,
        handlers: &[String],
        now: Timestamp,
    ) -> Result<super::HandledSync, Failure<Rejected>> {
        let (checked, names) = self.admitted(input, |checked| {
            let names = super::sync::named(handlers, checked.aggregate(), self.registry())?;
            Ok((checked, names))
        })?;
        let identified = checked.identify();
        // From before the write: a handler may be done with its events before
        // the call asks.
        let listening = Listening::to(&names, (identified.cover(), identified.command_id()));
        self.memory.listens(&listening);
        let mut waited = Waited::new(listening, self.sync_deadline(), self.time());
        let handled = self
            .handle_identified(store, identified, now, Some(&mut waited))
            .await?;
        let results = waited.finish();
        Ok(super::HandledSync { handled, results })
    }

    /// [`Kernel::handle`] from step 2 on.
    async fn handle_checked<S: Store>(
        &self,
        store: &S,
        checked: Checked,
        now: Timestamp,
    ) -> Result<Handled, Failure<Rejected>> {
        let identified = checked.identify();
        self.handle_identified(store, identified, now, None).await
    }

    /// [`Kernel::handle`] of `identified`; a SIMPLE call's named handlers are
    /// waited for as `waited` says.
    async fn handle_identified<S: Store>(
        &self,
        store: &S,
        identified: Identified,
        now: Timestamp,
        waited: Option<&mut Waited<'_>>,
    ) -> Result<Handled, Failure<Rejected>> {
        let mut arrival = log::Arrival::of(&identified, self.registry().catalog());
        self.arrived(store, &identified, now, waited, &mut arrival)
            .await
    }

    /// [`Kernel::handle_identified`] of `identified`, whose `arrival` says what
    /// becomes of it.
    async fn arrived<S: Store>(
        &self,
        store: &S,
        identified: &Identified,
        now: Timestamp,
        waited: Option<&mut Waited<'_>>,
        arrival: &mut log::Arrival<'_>,
    ) -> Result<Handled, Failure<Rejected>> {
        let step = Arriving::of(self, identified);
        let mut run = Run::new(self, now);
        // Boxed: with the steps of a trace around each other a caller's future would
        // nest deeper than the compiler goes by default.
        let arrived = on_heap(|| self.taken_in(store, (identified, &mut run), waited, arrival));
        let (became, answered) = arrived.instrument(step.step()).await;
        step.answered(&became);
        match answered? {
            Origin::Duplicate(events) | Origin::Forwarded(Forwarded::Duplicate(events)) => {
                Ok(Handled::Duplicate(events))
            }
            Origin::Forwarded(Forwarded::Applied(_)) | Origin::Wrote(_) => {
                Ok(Handled::Applied(run.recorded))
            }
        }
    }

    /// `identified` handled by `run`, and the handlers that `waited` names waited for:
    /// what became of it, and its answer.
    async fn taken_in<S: Store>(
        &self,
        store: &S,
        (identified, run): (&Identified, &mut Run<'_>),
        waited: Option<&mut Waited<'_>>,
        arrival: &mut log::Arrival<'_>,
    ) -> (
        (&'static str, Option<String>),
        Result<Origin, Failure<Rejected>>,
    ) {
        let origin = run.first(&mut self.port(store), identified).await;
        let before = |origin: &Origin| origin.taken().before && !run.unsure;
        let (outcome, why) = log::became(identified.arm(), origin.as_ref(), before);
        // A program that ended is not there for the tries that follow, which would hide why.
        let why = match &origin {
            Err(failure) if outcome == trace_steps::FAILED && as_crash(failure).is_none() => {
                run.crash.take().or(why)
            }
            _ => why,
        };
        let became = (outcome, why);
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
        let handled = match &origin {
            // A SIMPLE call waits again for the handlers it names;
            // one past the command's events is handed nothing.
            Ok(Origin::Duplicate(events)) => Some(events),
            Ok(Origin::Forwarded(Forwarded::Duplicate(_))) | Err(_) => None,
            Ok(Origin::Forwarded(Forwarded::Applied(events))) => {
                let left_out = events.cover.is_none();
                run.recorded.left_out = left_out.then(|| identified.cover().clone());
                run.answered(events.clone());
                run.recorded.steps.last()
            }
            Ok(Origin::Wrote(_)) => run.recorded.steps.last(),
        };
        self.wait_for_handlers(store, handled, waited).await;
        (became, origin)
    }

    /// The handlers `waited` names, if any, waited for on `book`, what the
    /// call recorded or, sent again, had recorded.
    async fn wait_for_handlers<S: Store>(
        &self,
        store: &S,
        book: Option<&EventBook>,
        waited: Option<&mut Waited<'_>>,
    ) {
        let (Some(waited), Some(book)) = (waited, book) else {
            return;
        };
        let running = |name: &str| self.memory.on_tasks(name);
        let gone = || async {
            let mut port = self.port(store);
            deletes::is_gone(&mut port, book.cover.as_ref()).await
        };
        waited.on(book, running, gone).await;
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
            log::not_admitted(&sent, &error);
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
/// stream took before anybody deleted it, sent again when its event is handed again, is
/// told as one that was not taken, and leaves its dead letter. One that has ended
/// answers the repeat first.
fn is_over(failure: &Failure<Rejected>) -> bool {
    use angzarr_proto::v1::AngzarrReason::{StreamDeleted, StreamEnded};
    let over = [StreamEnded, StreamDeleted].map(|reason| reason.as_str_name());
    matches!(
        failure,
        Failure::Kernel(KernelError::Router(coded)) if over.contains(&coded.key.as_str())
    )
}

/// A call or a step in progress: its one instant and what it recorded.
struct Run<'k> {
    /// The kernel it runs on: its settings, and what it remembers.
    kernel: &'k Kernel,
    now: Timestamp,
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
    /// The crash of a try before the last that ended its program, as it is told
    /// ([`told_as`]).
    crash: Option<String>,
    /// The calls that wait for what the handler makes of the event in hand,
    /// until they are told.
    hearers: Option<Hearers>,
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

/// How `failure` is told ([`told_as`]) if business code crashed.
fn as_crash(failure: &Failure<Rejected>) -> Option<String> {
    match failure {
        Failure::Kernel(error) if crashed(error) => Some(told_as(error)),
        _ => None,
    }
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
    /// When the run under way began, by [`angzarr_ports::Time::steady`].
    began: std::time::Duration,
}

impl Tries {
    /// Which run the next is, from 1.
    fn run(&self) -> u32 {
        self.retries.saturating_add(self.races).saturating_add(1)
    }
}

/// What became of a handler's message, sent.
enum Sent {
    /// Its target took it, or had it already.
    Taken,
    /// Its target's stream is over ([`is_over`]), as this says, and nobody will take
    /// it.
    Over(KernelError),
    /// Its aggregate takes no fact of its type, which any may take.
    Untaken,
    /// A command, refused with this typed refusal, packed.
    Refused(Written),
    /// A command that another copy of the handler sent too, whose refusal is compensated
    /// since this one was tried first.
    Compensated,
}

/// What is known of whether an event was handled before, in part, when it is handed to a
/// policy or a reactor.
#[derive(Clone, Copy)]
pub(crate) struct Known {
    /// It may have been ([`Book::may_be_again`]).
    ///
    /// [`Book::may_be_again`]: angzarr_bus::event_hub::Book::may_be_again
    pub(crate) again: bool,
    /// It was read where its aggregate is ([`Book::was_read`]).
    ///
    /// [`Book::was_read`]: angzarr_bus::event_hub::Book::was_read
    pub(crate) read: bool,
    /// Where the handler's store has it stand, at the event; none, it went on past it.
    pub(crate) stands: Option<u64>,
}

/// One event a policy or a reactor is at: who it is, the event as it is handed
/// it, and its tries.
#[derive(Clone, Copy)]
struct Turn<'a> {
    policy: &'a PolicyEntry,
    event: &'a EventBook,
    tries: &'a Attempts<'a>,
    known: Known,
    /// What is sent for it now is the compensation of a refusal.
    compensates: bool,
}

/// Whether the stream of `turn`'s event has what one of `ids` produced, or was deleted since
/// the event: a delete takes that along, and whoever looks for it cannot tell whether it was
/// there. `elsewhere` gives the events where another process has the stream, else `port` does.
async fn is_any_caused<S: Store>(
    port: &mut StorePort<'_, S>,
    elsewhere: Option<&dyn DynEventRead>,
    turn: Turn<'_>,
    ids: &[Uuid],
) -> Result<bool, StoreError> {
    let (stream, at) = (turn.tries.stream, turn.event.pages.last());
    let at = at.map(EventPage::plain_sequence);
    if let Some(events) = elsewhere {
        // It answers its events, and is not asked for an id.
        let after = at.map_or(0, |at| at + 1);
        let stream = StreamKey::try_from(stream)?;
        return any_caused_by_or_deleted(events, (&stream, after), ids).await;
    }
    // By id, for to read on from the event would be to read the rest of a long stream for
    // each of its events. Then the event: a delete that comes between the two is seen.
    for id in ids {
        if !port.find_command(stream, id).await?.is_empty() {
            return Ok(true);
        }
    }
    match at {
        Some(at) => Ok(!port.has(stream, at).await?),
        None => Ok(false),
    }
}

impl Turn<'_> {
    /// Whether `failure`, of a message to its event's own stream, says that the event is
    /// gone: deleted since it was handed on. A delete is not deleted by another.
    fn is_gone(&self, failure: &Failure<Rejected>) -> bool {
        let deleted = AngzarrReason::StreamDeleted.as_str_name();
        let event = self.event.pages.last();
        event.is_some_and(|event| !angzarr_ports::tombstone::is(event))
            && matches!(failure, Failure::Kernel(KernelError::Router(coded)) if coded.key == deleted)
    }
}

impl<'k> Run<'k> {
    fn new(kernel: &'k Kernel, now: Timestamp) -> Run<'k> {
        Run {
            kernel,
            now,
            recorded: Recorded::default(),
            retry: kernel.retryable(),
            over: false,
            untaken: Vec::new(),
            unsure: false,
            crash: None,
            hearers: None,
        }
    }

    /// The originating `command`'s step ([`Run::origin`]), run again as [`Run::again`]
    /// says.
    async fn first<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        command: &Identified,
    ) -> Result<Origin, Failure<Rejected>> {
        let mut tries = Tries::default();
        loop {
            tries.began = self.kernel.time().steady();
            let failure = match self.origin(port, command.clone(), tries.run()).await {
                Err(failure) => failure,
                answer => return answer,
            };
            self.again(failure, &mut tries, command).await?;
        }
    }

    /// [`decide`], measured: the input's causation depth for the aggregate
    /// taking it (how near a chain comes to its limit shows here), and
    /// its refusal per command and refusal type (rule A13: a refusal is an
    /// OK answer, so no status metric shows it). Only a decision this
    /// kernel makes is measured; a forwarded input is its coordinator's.
    /// Answered with what it was decided on: a snapshot that the logic cannot
    /// decode, which is logged ([`log::snapshot_unread`]), or that a build of
    /// another version made ([`Contextual::snapshot_superseded`]), is left out,
    /// and the input decided once more on the events alone
    /// ([`Contextual::without_its_snapshot`]). A failure that is tried again
    /// loads the stream anew by itself.
    async fn decided<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        mut contextual: Contextual,
    ) -> Result<(Contextual, Decided), Failure<Rejected>> {
        let input = &contextual.command;
        let registry = self.kernel.registry();
        let component = registry.catalog().component_name(input.aggregate());
        let watch = component
            .as_ref()
            .and_then(|name| self.kernel.watch_aggregate(name));
        self.kernel
            .measured_by()
            .causation_depth(input.aggregate(), input.depth());
        let by = (watch, &**self.kernel.settings().traced_by());
        let mut decided = decide(&contextual, self.now, registry, by).await;
        let superseded = contextual.snapshot_superseded(registry)
            && !matches!(&decided, Err(failure) if retried(failure));
        let undecoded = contextual.snapshot_undecoded(&decided);
        if let Some(why) = undecoded.as_ref().filter(|_| !superseded) {
            log::snapshot_unread(contextual.command.cover(), why);
        }
        if superseded || undecoded.is_some() {
            contextual = contextual.without_its_snapshot(port).await?;
            decided = decide(&contextual, self.now, registry, by).await;
        }
        if let Err(Failure::Rejected(rejected)) = &decided {
            let command_type = super::payload::type_name(&contextual.current.payload.type_url);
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
    /// more. One that is not, that hangs here ([`Kernel::hangs`]), or has had all
    /// its retries, is the answer (`Err`). A race lost at the write ([`raced`])
    /// runs again up to the race re-run cap; at the cap it is given up,
    /// [`KernelError::RetryCapExhausted`] in its place.
    ///
    /// One that a component elsewhere sent is its sender's to try again, but for
    /// a lost race: its tries here and there would multiply.
    ///
    /// Nothing is dead-lettered: a caller who waits is answered, and holds the
    /// command (owner ruling; decision 14.85), a fact's sender too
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
        let spent = tries.retries >= self.retry.max_retries
            || matches!(&failure, Failure::Kernel(error) if self.kernel.hangs(error));
        if command.is_reaction() || !retried(&failure) || spent {
            return Err(failure);
        }
        match as_crash(&failure) {
            // Its program ended, which whoever restarts it counts.
            Some(crash) if crash == BROKEN_OFF => self.crash = Some(crash),
            // Its program lives on, and nobody else can tell.
            Some(crash) => trace_steps::caught(self.kernel, command, &crash, tries.began),
            None => {}
        }
        self.kernel
            .time()
            .backoff(&self.retry.backoff, tries.retries)
            .await;
        tries.retries += 1;
        Ok(())
    }

    /// The originating command's step: load then deduplicate, then
    /// dispatch through the router and write its events, alone. It is its `run`th run.
    ///
    /// Each step is made on the heap ([`on_heap`]), as the sending, the output and the
    /// handler's turn around it are: a handler's command goes through all of them in one
    /// poll.
    async fn origin<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        identified: Identified,
        run: u32,
    ) -> Result<Origin, Failure<Rejected>> {
        if let Some(remote) = (self.kernel.registry()).elsewhere(identified.aggregate()) {
            let traces = &**self.kernel.settings().traced_by();
            let limit = self.kernel.limit_elsewhere(remote);
            let forwarded = forward(&*remote.coordinator, &identified, limit, traces).await?;
            return Ok(Origin::Forwarded(forwarded));
        }
        let cover = identified.cover().clone();
        let step = trace_steps::loading(self.kernel, &identified);
        let loaded = on_heap(|| self.loaded(port, identified)).instrument(step.clone());
        let contextual = match trace_steps::loaded(step, loaded.await)? {
            Deduplicated::Duplicate { events } => return Ok(Origin::Duplicate(*events)),
            Deduplicated::Novel(contextual) => *contextual,
        };
        let head = contextual.head();
        let step = trace_steps::deciding(self.kernel, &contextual.command, run);
        let arm = contextual.command.arm();
        let decided = on_heap(|| self.decided(port, contextual)).instrument(step.clone());
        let decided = decided.await;
        trace_steps::decided(step, &log::became(arm, decided.as_ref(), |_| false));
        let (contextual, decided) = decided?;
        let (pages, history) = (decided.pages, decided.history);
        if !pages.is_empty() {
            let state = (self.kernel.snapshots()).judged(
                &cover.aggregate,
                contextual.stored,
                decided.snapshot.as_ref(),
            );
            let written = port.write(&cover, head, (&pages, state)).await;
            written.map_err(|error| {
                self.unsure |= matches!(error.first(), StoreError::Unavailable { .. });
                Failure::Kernel(on_write(Logic::Aggregate(&cover.aggregate), &cover, error))
            })?;
        }
        self.recorded
            .keep(&cover, contextual.into_history(history, &pages));
        let last = head + pages.len() as u64;
        let recorded = (last > head).then(|| (head, last - 1));
        self.record(cover, pages);
        Ok(Origin::Wrote(recorded))
    }

    /// `command`'s stream loaded, deduplicated and admitted: what it is decided on, or
    /// the events that it recorded before.
    async fn loaded<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        command: Identified,
    ) -> Result<Deduplicated<Contextual>, Failure<Rejected>> {
        let registry = self.kernel.registry();
        let novel = match on_heap(|| deduplicate(port, registry, command)).await? {
            Deduplicated::Duplicate { events } => return Ok(Deduplicated::Duplicate { events }),
            Deduplicated::Novel(novel) => novel,
        };
        let contextual = load(port, *novel, registry, self.kernel.window_capped_at());
        Ok(Deduplicated::Novel(Box::new(contextual.await?)))
    }

    /// `due`, the messages of `turn`'s event, each sent as a step of its own
    /// ([`Run::output`]) whatever came of the others: the messages of one
    /// answer have no order among them (ruling 409). The deletes among them go last
    /// ([`Run::delete`]), and none goes while anything else failed, but for a stream
    /// that is over, or once the event is known to be deleted itself, which is answered.
    ///
    /// # Errors
    ///
    /// What came of those that failed, together ([`Ended::and`]).
    async fn deliver<S: Store + Delete>(
        &mut self,
        port: &mut StorePort<'_, S>,
        turn: Turn<'_>,
        due: Vec<Checked>,
    ) -> Result<Reacted, Ended> {
        let (deletes, messages): (Vec<_>, Vec<_>) = due.into_iter().partition(deletes::is_delete);
        let (back, messages) = self.waited_for(turn, messages);
        let mut failed = None;
        for message in back {
            if let Err(met) = on_heap(|| self.output(port, turn, message)).await {
                failed = Some(Ended::with(failed, met));
            }
        }
        let handled = matches!(failed, None | Some(Ended::Over(_)));
        self.tell(handled, messages.iter().chain(&deletes));
        for message in messages {
            if let Err(met) = on_heap(|| self.output(port, turn, message)).await {
                failed = Some(Ended::with(failed, met));
            }
        }
        let over = Ended::but_over(failed)?;
        match (self.delete(port, turn, deletes).await, over) {
            (Ok(Reacted::Sent), Some(over)) => Err(over),
            (Err(met), over) => Err(Ended::with(over, met)),
            (reacted, _) => reacted,
        }
    }

    /// Of `messages`, `turn`'s, those that a caller waits for, which go first: the
    /// ones back to its event's own stream, where a caller waits for the event
    /// ([`Hearers`]); and the others.
    fn waited_for(&self, turn: Turn<'_>, messages: Vec<Checked>) -> (Vec<Checked>, Vec<Checked>) {
        if self.hearers.is_none() {
            return (Vec::new(), messages);
        }
        let stream = turn.event.cover.as_ref();
        (messages.into_iter()).partition(|message| stream == Some(message.cover()))
    }

    /// The callers that wait for the event in hand told what its handler made of
    /// it, once what it sent back to the stream is answered: `left`, its other
    /// messages, as they are decided. One whose message back failed has not
    /// handled it, and nobody is told.
    fn tell<'m>(&mut self, handled: bool, left: impl Iterator<Item = &'m Checked>) {
        let Some(mut hearers) = self.hearers.take().filter(|_| handled) else {
            return;
        };
        left.for_each(|message| hearers.decided(&message.clone().identify()));
        hearers.tell();
    }

    /// One message of `turn`'s event, and, when it is a command that was
    /// refused, the compensation that the refusal callback answers
    /// ([`Run::handle_refusal`]): one fact, which nothing refuses, or none. A
    /// message for a stream that is over ([`is_over`]) nothing mends
    /// ([`Ended::Over`]). A command that was compensated before is neither sent nor
    /// told of ([`Run::is_compensated`]).
    async fn output<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        turn: Turn<'_>,
        checked: Checked,
    ) -> Result<(), Ended> {
        let delivered = checked.identify();
        if self.is_compensated(port, turn, &delivered).await? {
            return Ok(());
        }
        let refusal = match on_heap(|| self.answered_by(port, turn, &delivered)).await? {
            Sent::Refused(refusal) => refusal,
            Sent::Over(error) => return Err(turn.tries.over(error)),
            Sent::Untaken | Sent::Taken | Sent::Compensated => return Ok(()),
        };
        let fact = on_heap(|| self.handle_refusal(port, turn, &refusal, &delivered));
        let Some(fact) = fact.await? else {
            return Ok(());
        };
        self.note(port, turn).await?;
        let turn = Turn {
            compensates: true,
            ..turn
        };
        let fact = fact.identify();
        match on_heap(|| self.answered_by(port, turn, &fact)).await? {
            Sent::Over(error) => Err(turn.tries.over(error)),
            Sent::Refused(_) | Sent::Untaken | Sent::Taken | Sent::Compensated => Ok(()),
        }
    }

    /// [`Run::delivered`], those who wait for the answer following it.
    async fn answered_by<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        turn: Turn<'_>,
        message: &Identified,
    ) -> Result<Sent, Ended> {
        if let Some(hearers) = &mut self.hearers {
            hearers.follow(message.command_id());
        }
        let sent = self.delivered(port, turn, message).await;
        let met = match &sent {
            Ok(Sent::Over(error)) => Some(Met::failed(error)),
            Ok(_) => Some(Met::Taken),
            Err(ended) => Met::of(ended),
        };
        turn.tries.at.met(message.aggregate(), met);
        let sent = sent?;
        if let Some(hearers) = &mut self.hearers {
            let refused = match &sent {
                Sent::Refused(refused) => Some(refused.clone()),
                Sent::Over(why) => Some(Written {
                    payload: crate::pack(&reason(why)),
                    serialization: None,
                }),
                Sent::Taken | Sent::Untaken | Sent::Compensated => None,
            };
            hearers.answered(message, refused);
        }
        Ok(sent)
    }

    /// Whether `message` is a command whose refusal has its compensation in the
    /// stream of `turn`'s event, the [saga log]: its target recorded nothing when it
    /// refused, and could take it now. Looked for only where one may be
    /// ([`Run::may_be_compensated`]); a fact and a delete are never refused.
    ///
    /// Where that stream was deleted since, the compensation would be gone with the event, and
    /// nothing could undo the command: so it counts as compensated, as if the delete had been
    /// met before the event `[proposed]`.
    ///
    /// [saga log]: https://github.com/angzarr-io/angzarr/blob/main/docs/prior-art.md#saga-log
    async fn is_compensated<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        turn: Turn<'_>,
        message: &Identified,
    ) -> Result<bool, Ended> {
        if message.arm() != Arm::Command || !self.may_be_compensated(port, turn).await? {
            return Ok(false);
        }
        let (stream, registry) = (turn.tries.stream, self.kernel.registry());
        let declared = turn.policy.declared();
        let ids = compensation_ids(declared, registry.catalog(), message.command_id(), stream);
        let mut tries = turn.tries.tries();
        loop {
            let elsewhere = registry.events_elsewhere(&stream.aggregate);
            match is_any_caused(port, elsewhere, turn, &ids).await {
                Ok(found) => return Ok(found),
                Err(error) => tries.again(KernelError::Store(error)).await?,
            }
        }
    }

    /// Whether a command of `turn`'s event may have been refused and compensated before.
    /// In a program that has its store to itself, that is wherever the event may have been
    /// handled before. Otherwise another copy may be at the event too, or a look is a call
    /// to the process that has the event's stream, which may be away: so only where this
    /// handler noted that it compensates ([`Run::note`]), or where the event was read, of
    /// which a store that was put back from a backup knows nothing.
    ///
    /// # Errors
    ///
    /// The store's; or another copy has handled the event ([`Ended::Moved`]). Its write
    /// took its note along, so that no note is there says nothing then.
    async fn may_be_compensated<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        turn: Turn<'_>,
    ) -> Result<bool, Ended> {
        let Attempts {
            handler, stream, ..
        } = *turn.tries;
        if !self.is_noted(port, stream) {
            return Ok(turn.known.again);
        }
        // One that the handler went on from was read where its stream is.
        let Some(stands) = turn.known.stands else {
            return Ok(true);
        };
        let mut tries = turn.tries.tries();
        loop {
            match port.standing(handler, stream, stands).await {
                Ok(standing) => return Ok(turn.known.read || standing.compensates),
                Err(error) => tries.again(turn.tries.moved(error)?).await?,
            }
        }
    }

    /// Whether a compensation in `stream` is noted first: another process has that stream,
    /// or other copies of this program are over its store and may be at the event too.
    fn is_noted<S: Store>(&self, port: &StorePort<'_, S>, stream: &Cover) -> bool {
        let registry = self.kernel.registry();
        port.is_shared() || registry.events_elsewhere(&stream.aggregate).is_some()
    }

    /// A command of `turn`'s event was refused, and its compensation is about to go to the
    /// event's stream: where another copy may be at the event ([`Run::is_noted`]), that is
    /// noted first, in this handler's own store, so that whoever is given the event looks
    /// for it in that stream ([write-ahead intent]). Of an event that the handler went on
    /// from none is noted: it is always read where its stream is.
    ///
    /// # Errors
    ///
    /// The store's, and the compensation is not sent; or another copy has handled the
    /// event, whose command may have been accepted ([`Ended::Moved`]).
    ///
    /// [write-ahead intent]: https://github.com/angzarr-io/angzarr/blob/main/docs/prior-art.md#write-ahead-intent
    // @spec HANDLER-REFUSED-002
    async fn note<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        turn: Turn<'_>,
    ) -> Result<(), Ended> {
        let Attempts {
            handler, stream, ..
        } = *turn.tries;
        let noted = self.is_noted(port, stream);
        let Some(stands) = turn.known.stands.filter(|_| noted) else {
            return Ok(());
        };
        let mut tries = turn.tries.tries();
        loop {
            match port.note_compensation((handler, stream), stands).await {
                Ok(()) => return Ok(()),
                Err(error) => tries.again(turn.tries.moved(error)?).await?,
            }
        }
    }

    /// `message`, of `turn`'s event, as a step of its own, sent a few times
    /// under its one id while it fails. Before each further try it is looked for as it was
    /// before the first ([`Run::is_compensated`]): between two tries another copy may
    /// have been refused, have compensated, and be done with the event.
    async fn delivered<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        turn: Turn<'_>,
        message: &Identified,
    ) -> Result<Sent, Ended> {
        let mut tries = turn.tries.sending(Some(message.command_id()));
        loop {
            let sent = self.sent(port, turn, message);
            match sent.instrument(turn.tries.at.step()).await {
                Ok(sent) => return Ok(sent),
                Err(error) => tries.again(error).await?,
            }
            if self.is_compensated(port, turn, message).await? {
                return Ok(Sent::Compensated);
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
    async fn orders(&mut self, turn: Turn<'_>) -> Result<Vec<Checked>, Ended> {
        let Turn { policy, event, .. } = turn;
        let on = turn.tries;
        let request = &Arc::new(cpb::EventCall {
            cover: event.cover.clone().unwrap_or_default(),
            event: event.pages.first().cloned().unwrap_or_default(),
            delivery: on.delivery.clone(),
        });
        let run = &*self;
        let catalog = run.kernel.registry().catalog();
        let reacted = || async move {
            let answer = policy.react(request, on).await.map_err(handlers_own)?;
            let already_done = answer.already_done;
            let orders = checked_orders(policy, catalog, event, answer.outputs);
            let orders = orders.map_err(KernelError::Router)?;
            let to_nobody = |order: &Order| policy.declared().is_to_nobody(catalog, order);
            let (left, orders): (Vec<_>, Vec<_>) = orders.into_iter().partition(to_nobody);
            Ok((run.sound(orders)?, left, already_done))
        };
        let (orders, left, already_done) = turn.tries.asking(reacted).await?;
        if let Some(hearers) = &mut self.hearers {
            hearers.already_done(already_done);
        }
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
            Ok(false) => self.sent_on(port, delivered).await,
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
        let own = over && turn.event.cover.as_ref() == Some(delivered.cover());
        // Of an event that is deleted no dead letter is kept, which is told of alike.
        let untold = own && turn.is_gone(&failure) && (turn.compensates || !fact);
        arrival.not_taken(&failure, untold);
        self.over |= own;
        match failure {
            Failure::Kernel(error) if over => Ok(Sent::Over(error)),
            Failure::Rejected(rejected) if !fact => Ok(Sent::Refused(rejected.written())),
            Failure::Rejected(rejected) => Err(undeclared(rejected.refusal_object())),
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
        Ok(!catalog.takes_fact(aggregate, type_name(&current.payload.type_url)))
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
    /// React's is, and so is an answer its checks refuse: the dead letter holds the
    /// trigger, never the refusal (C-1521).
    async fn handle_refusal<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        turn: Turn<'_>,
        refusal: &Written,
        delivered: &Identified,
    ) -> Result<Option<Checked>, Ended> {
        let mut tries = turn.tries.asks();
        loop {
            let told = self.told_of(port, turn, refusal, delivered);
            match told.instrument(turn.tries.at.step()).await {
                Ok(compensation) => return Ok(compensation),
                Err(error) => tries.again(error).await?,
            }
        }
    }

    /// One try of [`Run::handle_refusal`]. The callback is told of the event as it
    /// is now: of one whose stream was deleted meanwhile, that it was, and nothing
    /// that it held ([`deletes::unless_deleted`]).
    async fn told_of<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        turn: Turn<'_>,
        refusal: &Written,
        delivered: &Identified,
    ) -> Result<Option<Checked>, KernelError> {
        let Turn { policy, event, .. } = turn;
        let now = deletes::unless_deleted(port, event).await;
        let now = now.map_err(KernelError::Store)?;
        let request = &Arc::new(refusal_request(refusal, now, delivered.to_command()));
        let answer = policy.handle_refusal(request, turn.tries).await;
        let answer = answer.map_err(handlers_own)?;
        let Some(payload) = answer.compensation else {
            return Ok(None);
        };
        let fact = Written {
            payload,
            serialization: answer.serialization,
        };
        let (trigger, meta) = &trigger_of(event);
        let catalog = self.kernel.registry().catalog();
        let refused = delivered.command_id();
        let order = compensation(policy.declared(), catalog, refused, (trigger, meta), fact);
        let order = order.map_err(KernelError::Router)?;
        order.map(|order| self.checked(order)).transpose()
    }

    /// `orders`, an answer's, checked as the kernel checks any input: the first
    /// it would refuse is its handler's bug, and nothing of the answer is sent.
    fn sound(&self, orders: Vec<Order>) -> Result<Vec<Checked>, KernelError> {
        (orders.into_iter().map(|order| self.checked(order))).collect()
    }

    /// `order`, one of [`Run::sound`]'s, or a refusal's compensation.
    fn checked(&self, order: Order) -> Result<Checked, KernelError> {
        let checked = order.check(self.kernel.registry().catalog());
        let checked = checked.map_err(|malformed| malformed_output(&order.input, malformed))?;
        self.within_hops(&checked)?;
        Ok(checked)
    }

    /// Whether the chain that `message` goes on with is no longer than the platform
    /// allows ([`Settings::max_hops`]).
    // @spec HANDLER-SEND-003
    fn within_hops(&self, message: &Checked) -> Result<(), KernelError> {
        let Some(produced) = message.body().produced() else {
            return Ok(());
        };
        let output_type = type_name(&message.payload().type_url);
        let limit = self.kernel.settings().hop_limit();
        let within = angzarr_coordinator_base::rules::hops(produced, output_type, limit);
        within.map_err(|past| KernelError::Router(route::verdict(past)))
    }

    /// [`Run::step`] of `message`, a handler's, in the step of its sending, and in that,
    /// where its aggregate is here, the step of what it comes to there.
    async fn sent_on<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        message: &Identified,
    ) -> Result<log::Taken, Failure<Rejected>> {
        let kernel = self.kernel;
        let sending = trace_steps::sending(&**kernel.settings().traced_by(), message);
        let handled = async {
            let elsewhere = kernel.registry().catalog().is_remote(message.aggregate());
            let arriving = (!elsewhere).then(|| Arriving::of(kernel, message));
            let step = arriving.as_ref().map_or_else(Span::none, Arriving::step);
            let taken = on_heap(|| self.step(port, message)).instrument(step).await;
            let became = log::became(message.arm(), taken.as_ref(), |taken| taken.before);
            if let Some(arriving) = arriving {
                arriving.answered(&became);
            }
            (became, taken)
        };
        let ((outcome, why), taken) = handled.instrument(sending.clone()).await;
        trace_steps::ended(&sending, outcome, why.as_deref());
        taken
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
            let failure = match self.attempt(port, command.clone(), tries.run()).await {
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
        run: u32,
    ) -> Result<log::Taken, Failure<Rejected>> {
        let origin = on_heap(|| self.origin(port, command, run)).await?;
        let taken = origin.taken();
        self.hear_recorded(&origin);
        if let Origin::Forwarded(Forwarded::Applied(events)) = origin {
            self.answered(events);
        }
        Ok(taken)
    }

    /// Those who wait for the message in hand told what it recorded, `origin`.
    fn hear_recorded(&mut self, origin: &Origin) {
        let Some(hearers) = &mut self.hearers else {
            return;
        };
        let events = match origin {
            Origin::Wrote(None) => None,
            Origin::Wrote(Some(_)) => self.recorded.steps.last(),
            Origin::Duplicate(events)
            | Origin::Forwarded(Forwarded::Duplicate(events) | Forwarded::Applied(events)) => {
                Some(events)
            }
        };
        hearers.recorded(events.map(|book| book.pages.clone()).unwrap_or_default());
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
    fn record(&mut self, cover: Cover, pages: Vec<EventPage>) {
        if pages.is_empty() {
            return;
        }
        self.recorded.steps.push(EventBook {
            cover: Some(cover.clone()),
            pages: pages.clone(),
        });
        match self
            .recorded
            .books
            .iter_mut()
            .find(|book| book.cover.as_ref() == Some(&cover))
        {
            Some(book) => book.pages.extend(pages),
            None => self.recorded.books.push(EventBook {
                cover: Some(cover),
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

// A stream's end.
#[path = "ends.rs"]
pub(crate) mod ends;

// The steps of policies.
#[path = "served.rs"]
pub(crate) mod served;

// The steps of ingesters.
#[path = "sent_facts.rs"]
mod sent_facts;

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

// A projector's own failure: its event's dead letter.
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
