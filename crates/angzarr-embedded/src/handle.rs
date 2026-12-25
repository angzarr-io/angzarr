//! The command handler: a command, committed on its own, and the steps
//! of the receivers of what it wrote, which run apart from it: atomicity covers one
//! handling step, never a chain.
//!
//! [`Kernel::handle`] runs the book through the five steps (validate, identify,
//! load then deduplicate, check the expected sequence, decide or ingest) and
//! writes its events: ONE atomic write to the store, at the head the step
//! loaded, and answers it. It hands nothing to a receiver: every policy and
//! projector of the registry runs apart from the call
//! ([`EventHandlers`](super::EventHandlers)), its failure never the caller's.
//! Each policy is handed every event of its sources from its own position on,
//! in stream order (angzarr-project's policies.md §1), so a position never
//! moves past an event its policy has not settled. A policy parked on a stream,
//! or halted, by its failure setting ([`OnHandlerFailure`]) is handed nothing
//! there until the letter holding it is cleared. One step per trigger event,
//! each output a step of its own in its target, then the policy's position on
//! the source in the policy's own write (a write is one component's:
//! owner-scoped); whose events are handed on in turn, until the chain settles.
//! What follows describes such a step.
//!
//! - **A duplicate** (step 3 finds the command's events on its stream) is
//!   answered [`Handled::Duplicate`] with them; what its stream's
//!   receivers still owe is theirs, run at the stream's next event.
//! - **A failing step keeps every write before it**: nothing is rolled
//!   back. The failure goes back to the caller with the path to the step
//!   ([`Failure::Downstream`]). A policy's own error
//!   ([`StepError::PolicyFailed`], a defect, dead-lettered by its code and
//!   args) and a handler's bug in the step (a [`KernelError::Router`]
//!   dead-lettered by its code and args), and the kernel's refusal of its
//!   answer (a malformed or undeclared output), and an output its
//!   destination rejects as the policy's own, follow the failure setting
//!   ([`OnHandlerFailure`](super::OnHandlerFailure): PARK holds that stream, HALT the whole
//!   policy); a handler that cannot
//!   parse its input (its trigger) moves
//!   it past whatever that says, and so does a destination's failure of a
//!   command or fact the policy sent (decision 14.163). A
//!   store failure at a step's target that a retry may mend is run again
//!   under [`OnRetryable`], and a policy's command still failing at the cap
//!   is dead-lettered with its retries, its policy's position past the
//!   trigger (policies.md §4). With retrying off, for a policy's fact, for a
//!   store failure no retry mends, and for one in the policy's own reads
//!   and writes (its position, its source, its mark), the position holds,
//!   so the step runs again when its stream's next event arrives, or at a
//!   catch-up an operator triggers ([`Kernel::catch_up`]), deduplicated by
//!   its derived command id.
//! - **Dead letters are durable** (owner ruling Q5): a step with no caller
//!   left keeps each letter it raises in the store, in its component's
//!   write: a policy's in the same write as the position it moves past (or
//!   alone, when the position stays), and
//!   every call answers the letters it kept ([`Handled::dead_letters`],
//!   [`Failure::dead_letters`]). The originating command's own failure is
//!   its caller's: answered, its line logged, never kept. A client's fact
//!   is never dead-lettered (decision 14.120): its sender is answered and
//!   retries. A policy's fact that fails holds the policy's position,
//!   whatever its failure setting says, so it is sent again; but one its
//!   destination rejects as the policy's own (malformed, or of a type no
//!   handler takes) is the policy's bug, its trigger dead-lettered and the
//!   position following the setting, and one its destination cannot
//!   decode is dead-lettered so and moved past whatever it says; one its destination's own
//!   bug keeps from being recorded is retried to the cap, then parked as
//!   rejected_fact at the destination, and the position moves on
//!   (decision 14.147).
//! - **A command refused with a typed refusal** reaches its policy's ONE
//!   HandleRefusal callback (decision 14.89), which answers as React does
//!   (decision 14.140): its outputs, to any aggregate its sends lists,
//!   checked, addressed and stamped as React's but with ids derived from
//!   the refused command's (decision 14.145), each a step of its own. A
//!   policy that does not answer one answers a bug, and its trigger is
//!   dead-lettered. A reaction the framework refuses is
//!   dead-lettered and never translated: its letter is its record, the
//!   step is done and the chain goes on, as for a fact dead-lettered at its
//!   destination.
//! - **Projectors run on what each step wrote**, each the
//!   projector port ([`Registry::described_projector`]; a generated one,
//!   [`Registry::projector`]; one in another process): its failures, by
//!   their class (held and tried again, or dead-lettered at once), are reported, never a caller's. A failing
//!   projection never undoes a write. Each records its position per
//!   stream, as a policy does, and is handed every event at least once;
//!   its mark moves past what it was handed, or past an event it failed
//!   together with that event's dead letter, in one conditional write. A
//!   stream no event arrives on is caught up from its mark at a catch-up
//!   an operator triggers ([`Kernel::catch_up`]).
//! - **A SIMPLE call** ([`Kernel::handle_sync`], [`super::sync`]) is this
//!   call, answering the projections of the projectors it names, whose
//!   failure (or deadline) is its caller's, never dead-lettered.
//!
//! Which policies run is the registry's one list
//! ([`Registry::policy`]), in registration order, so a chain can come back
//! to a stream it already touched (A → B → A). A chain has no step cap and
//! no depth limit (rule A21): each output's provenance carries its causation
//! depth, one more than its trigger's, and cycles are the generator's static
//! check (a cycle warning over `sends` and subscriptions).

use std::collections::VecDeque;
use std::convert::Infallible;
use std::num::NonZeroU32;
use std::sync::Arc;

use angzarr_proto::v1::{
    CommandBook, Cover, EventBook, EventPage, EventRef, ReferenceBook, Sequence, TargetMoved,
};
use angzarr_router::cpb;

use angzarr_proto::v1::angzarr_dead_letter::Payload;
use angzarr_proto::v1::refused_command::Answer as SentBack;

use super::aggregate::Aggregate;
use super::answer::{answer, lettered, recorded, unrefused, Answer, Handled, Recorded};
use super::book::CommandBookExt;
use super::catalog::Catalog;
use super::check::{check, known_edition, Arm, Checked, Identified, Input, Sampled};
use super::coordinator::{decide, deduplicate, load, read_history, Deduplicated};
use super::coordinator::{forward, Contextual, Decided, Forwarded};
use super::dead_letter::{self, write_at_cap, CallLetters, Cause, Component, DeadLetterLog};
use super::error::{class, Class};
use super::error::{Downstream, Failure, KernelError, Recovery, Step, StepError};
use super::failures::{FailureSetting, RuntimeMemory};
use super::halts::alert_if_halted;
use super::log;
use super::policy::{
    addressed, answered, by_cause, cause_not_in_book, page_of, refusal_answered, refusal_request,
    Order,
};
use super::registry::{PolicyEntry, Registry};
use super::route::{self, Handed, Rejected};
use super::settings::Settings;
use super::snapshot_policy::SnapshotPolicy;
use super::state_cache::StateCache;
use super::store::StreamRef;
use super::store::{Advance, Parking, Store, StoreError, StorePort};
use super::stream::Stream;
use super::sync::Waited;
#[cfg(feature = "opentelemetry")]
use angzarr_ports::metrics::GlobalOpenTelemetry;
use angzarr_ports::metrics::Metrics;
#[cfg(not(feature = "opentelemetry"))]
use angzarr_ports::metrics::Unmeasured;
use angzarr_ports::{Backoff, Time};
use angzarr_router::cpb::ProjectorService;
use angzarr_router::Deadline;
use coded_diagnostic::{Diagnostic as _, Report};

/// The caps the kernel judges by unless told otherwise: the pipeline's
/// ([`angzarr_coordinator_base::rules`]).
pub use angzarr_coordinator_base::rules::{DEFAULT_RACE_RUNS, DEFAULT_WINDOW_CAP};

/// The letter a replay re-delivers (docs/design/dlq-admin.md): its
/// handler, handed the event its stream is parked at once more, the park
/// and a halt notwithstanding, that one step alone.
#[derive(Clone, PartialEq, Debug)]
pub(crate) struct Replaying {
    pub(crate) handler: String,
    pub(crate) stream: Cover,
    pub(crate) position: u64,
}

/// What the kernel does with a step's retryable failure (decision 14.37:
/// a failure that is neither a business refusal nor a bug, the kernel's
/// [`Recovery::Retry`](super::Recovery::Retry): UNAVAILABLE, ABORTED,
/// UNIMPLEMENTED, DEADLINE_EXCEEDED, RESOURCE_EXHAUSTED and the like): run
/// the step again after a backoff, up to `max_retries` times, then give it
/// up: a policy's command (no caller is left) is dead-lettered, visibly,
/// under its key; a fact is not (decision 14.120): its sender is answered,
/// or its policy holds it (but a policy's fact its destination's bug
/// fails is parked at the cap, decision 14.147); a command its caller waits
/// for is handed back as last answered, and not dead-lettered (owner
/// ruling, 2026-10-31). The `n`th retry (from 0) waits its `backoff`
/// curve's delay `n` ([`Backoff::delay`]: `initial` times `multiplier` to
/// the `n`, at most `max`, moved at random either side by up to `jitter`
/// of it), its draw the host's ([`Time::draw`]). On by default; `max_retries = 0`
/// turns it off: a retryable failure goes back to the caller at once and
/// is not dead-lettered.
///
/// A publish of a step's committed events that fails
/// ([`Settings::publish_to`]) is tried again the same way: up to
/// `max_retries` more times, each after its backoff (by default three,
/// after about 0.1, 0.2 and 0.4 s, each a fifth either side), the step's
/// answer waiting; then given up and reported, never dead-lettered, the
/// commit standing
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
/// [`KernelError::RetryCapExhausted`]: a policy's command is
/// dead-lettered; a fact and a command its caller waits for are not. The cap is at least one run: there is no mode that
/// hands a lost race back unrun.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct OnRetryable {
    /// Retries after the first attempt; 0 turns retrying off.
    pub max_retries: u32,
    /// Runs of business code, the first included, while it loses the race
    /// at its write: the race re-run cap (decision 14.84).
    pub max_race_runs: NonZeroU32,
    /// The waits between retries and between a race's runs.
    pub backoff: Backoff,
}

impl Default for OnRetryable {
    /// Three retries, from 100 ms, doubling, at most 5 s apart, each wait
    /// moved up to a fifth either side at random; [`DEFAULT_RACE_RUNS`]
    /// runs of a command that keeps losing its race.
    fn default() -> Self {
        OnRetryable {
            max_retries: 3,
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
    /// The one letter a replay re-delivers past ([`Replaying`]): none
    /// but in a replay's own run.
    pub(crate) replaying: Option<Replaying>,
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
            replaying: None,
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

    /// The store port of a call on `store`, its letters `letters`: where
    /// the kernel publishes, and the state cache it keeps.
    pub(crate) fn port<'s, S>(
        &'s self,
        store: &'s S,
        letters: &'s CallLetters<'s>,
    ) -> StorePort<'s, S> {
        StorePort::new(store, letters, self.publishing())
            .cached(self.cache.as_ref())
            .decoding(self.registry().decoder())
    }

    /// Keep the dead letter of `fact`, which `component` could not take for
    /// `error` after `retries` retries ([`write_at_cap`]), in `store`,
    /// stamped `now`: written to the kernel's log at once (alerted), then
    /// kept, keyed by the fact's stream and id. An ingester's letter
    /// (decision 14.173), which no step's write carries; one that parks
    /// the ingester's feed (`park`, its letter index ignored) is kept with
    /// the feed's park mark, in one write.
    pub(crate) async fn keep_fact_letter<S: Store>(
        &self,
        store: &S,
        (fact, component): (ReferenceBook, Component<'_>),
        (error, retries): (&KernelError, u32),
        (now, park): (prost_types::Timestamp, Option<angzarr_ports::FeedPark<'_>>),
    ) -> Result<(), StoreError> {
        let letters = CallLetters::new(self.settings.dead_letters(), Some(now));
        let payload = Payload::RejectedFact(fact);
        let owner = component.name;
        write_at_cap(&letters, payload, component, Cause::Kernel(error), retries);
        let mut port = self.port(store, &letters);
        match park {
            Some(park) => port.park_feed(owner, park).await,
            None => port.write_letters(None).await,
        }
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

    /// The failure setting event handler `component` follows: its own, or
    /// the application's.
    pub fn failure_setting(&self, component: &str) -> FailureSetting {
        self.settings.failure_setting(component)
    }

    /// Holds what the runtime keeps of its handlers' failures in `memory`
    /// (decision 14.165): which streams an inline one holds at a retryable
    /// failure it did not retry. One per store, shared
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
        let letters = CallLetters::new(self.settings.dead_letters(), None);
        let mut port = self.port(store, &letters);
        let registry = self.registry();
        let usable =
            |snapshot: &angzarr_proto::v1::Snapshot| registry.snapshot_usable(D::NAME, snapshot);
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
        mut shape: impl FnMut(&D::State) -> (Option<P>, T),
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
            match self.handle_refusable::<D, S>(store, book, sampled).await {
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
        let retryable = failure_class(&failure) == Some(Class::BugRetryable);
        if !retryable || tries.retries >= self.retryable().max_retries {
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
        let checked = check(input, self.registry().catalog())
            .map_err(|m| Failure::Kernel(KernelError::Malformed(m)))?;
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
        let checked = check(input, self.registry().catalog())
            .map_err(|m| Failure::Kernel(KernelError::Malformed(m)))?;
        let names = super::sync::named(projectors, checked.aggregate(), self.registry())
            .map_err(Failure::Kernel)?;
        let stream = checked.cover().clone();
        let mut waited = Waited::new(names, self.sync_deadline(), self.time());
        let handled = self
            .handle_checked(store, checked, sampled, Some(&mut waited))
            .await;
        // A named projector's failure is the call's answer, over any the
        // chain met, a store failure included: the spec's exception to
        // "store wins" (sync_modes.feature, C-0677: such a call fails
        // SYNC_HANDLER_FAILED, and no mode waits for reactions). Its
        // caller resends, which waits on the named projectors again.
        let projections = waited.finish(&stream).map_err(Failure::Kernel)?;
        Ok(super::HandledSync {
            handled: handled?,
            projections,
        })
    }

    /// [`Kernel::handle`] from step 2 on, answering the dead letters the
    /// call wrote ([`lettered`]); a SIMPLE call's named projectors run as
    /// `waited` says.
    async fn handle_checked<S: Store>(
        &self,
        store: &S,
        checked: Checked,
        sampled: &Sampled,
        waited: Option<&mut Waited<'_>>,
    ) -> Result<Handled, Failure<Rejected>> {
        let letters = CallLetters::new(self.settings.dead_letters(), Some(sampled.now));
        let mut port = self.port(store, &letters);
        let handled = self
            .chain(&mut port, &letters, checked, sampled, waited)
            .await;
        lettered(handled, letters.take())
    }

    /// The command's step, then the chain it sets off and the projectors.
    async fn chain<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        letters: &CallLetters<'_>,
        checked: Checked,
        sampled: &Sampled,
        waited: Option<&mut Waited<'_>>,
    ) -> Result<Handled, Failure<Rejected>> {
        let mut run = Run::new(self, sampled, letters);
        let identified = checked.identify(sampled);
        let mut tries = Tries::default();
        let origin = loop {
            let failure = match run.origin(port, identified.clone()).await {
                Err(failure) => failure,
                answer => break answer,
            };
            match run
                .again(&failure, Caller::Waiting, &mut tries, &identified)
                .await
            {
                Ok(true) => {}
                Ok(false) => break Err(failure),
                Err(given_up) => break Err(given_up),
            }
        };
        // The input's own failure is its caller's: answered, its line
        // logged, its letter never placed; a fact's sender retries
        // (decision 14.120), and the log seam is its only record.
        if let (Err(failure), Arm::Fact) = (&origin, identified.arm()) {
            log::fact_not_recorded(&identified, failure);
        }
        let origin = origin?;
        match origin {
            Origin::Duplicate(events) => {
                // A SIMPLE call waits again for the projectors it names;
                // one past the command's events is handed nothing.
                let books = std::iter::once(&events).chain(&run.recorded.steps);
                self.wait_for_projectors(books, waited).await;
                Ok(Handled::Duplicate(events, Vec::new()))
            }
            Origin::Forwarded(Forwarded::Duplicate(events)) => {
                Ok(Handled::Duplicate(events, Vec::new()))
            }
            Origin::Forwarded(Forwarded::Applied(events)) => {
                run.answered(events);
                (self.wait_for_projectors(run.recorded.steps.iter(), waited)).await;
                Ok(Handled::Applied(run.recorded))
            }
            Origin::Wrote => {
                (self.wait_for_projectors(run.recorded.steps.iter(), waited)).await;
                Ok(Handled::Applied(run.recorded))
            }
        }
    }

    /// **Enabled by the `purge` feature, visible in every build.** Without
    /// the feature, purge is not enabled: the call answers
    /// [`Failure::Kernel`] holding [`StoreError::PurgeNotEnabled`] at once,
    /// reaching neither the store nor a projector, and removes nothing; the
    /// code that removes history is not compiled in. Build with the `purge`
    /// feature to purge; what follows is a purge where it is enabled.
    ///
    /// Purge `stream` of the events after its last tombstone, guarded by
    /// the head the caller read (`expected`, as [`Purge::purge`] takes it):
    /// how many events were removed. The tombstone the purge appended is
    /// an event of the stream as any other, handed to the stream's
    /// readers. A purge that removed none appended no tombstone; a
    /// refused one (a stale `expected`) changed nothing and is the call's
    /// [`Failure::Kernel`].
    ///
    /// [`Purge::purge`]: angzarr_ports::Purge::purge
    pub async fn purge<S: Store + angzarr_ports::Purge>(
        &self,
        store: &S,
        stream: StreamRef<'_>,
        expected: u64,
        sampled: &Sampled,
    ) -> Result<u64, Failure<Infallible>> {
        self.purge_as_built(store, stream, expected, sampled).await
    }

    /// [`Kernel::purge`] where purge is enabled: the store's purge.
    #[cfg(feature = "purge")]
    async fn purge_as_built<S: Store + angzarr_ports::Purge>(
        &self,
        store: &S,
        stream: StreamRef<'_>,
        expected: u64,
        _sampled: &Sampled,
    ) -> Result<u64, Failure<Infallible>> {
        angzarr_ports::Purge::purge(store, stream, expected)
            .await
            .map_err(|e| Failure::Kernel(KernelError::Store(e)))
    }

    /// [`Kernel::purge`] where purge is not enabled: refused at once, the
    /// store and the projectors untouched.
    #[cfg(not(feature = "purge"))]
    async fn purge_as_built<S: Store + angzarr_ports::Purge>(
        &self,
        _store: &S,
        _stream: StreamRef<'_>,
        _expected: u64,
        _sampled: &Sampled,
    ) -> Result<u64, Failure<Infallible>> {
        Err(Failure::Kernel(KernelError::Store(
            StoreError::PurgeNotEnabled,
        )))
    }

    /// The projectors `waited` names, if any, waited for on each of `books`,
    /// what the call committed, a duplicate's own events first: their failure
    /// is in `waited`, the call's own. One that is not running has not
    /// projected them, and fails the call.
    async fn wait_for_projectors<'b>(
        &self,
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
                    Some(runs) => waited.asked(&entry.name, &**runs, book).await,
                    None => {
                        waited.stopped(&entry.name, book);
                    }
                }
            }
        }
    }

    /// One committed `book` through the projector `handler`, named `name`,
    /// its failure by its class ([`project_once`]; decisions 14.37 and
    /// 14.41): a retryable bug is run again under [`OnRetryable`], then
    /// dead-lettered with its retry count; any other (a bug, its own
    /// ABORTED or a panic among them, or a business status, which a
    /// projector never has a right to) is dead-lettered at once. With
    /// retrying off, a retryable failure is returned and not
    /// dead-lettered, as a step's is.
    async fn project_book(
        &self,
        name: &str,
        handler: &dyn ProjectorService,
        (book, handed): (&EventBook, &Handed),
        letters: &CallLetters<'_>,
    ) -> Result<(), Report> {
        let request = cpb::ProjectRequest {
            events: Some(book.clone()),
            resequenced: false,
        };
        let mut retries = 0;
        loop {
            let (error, retryable) = match project_once(name, handler, &request, handed).await {
                Ok(()) => return Ok(()),
                Err(failed) => failed,
            };
            let error = KernelError::Router(error);
            if !retryable {
                dead_letter::write(
                    letters,
                    Payload::RejectedEvents(book.clone()),
                    Component::projector(name),
                    Cause::Kernel(&error),
                );
                return Err(Report::of(&error));
            }
            if self.retryable().max_retries == 0 {
                return Err(Report::of(&error));
            }
            if retries >= self.retryable().max_retries {
                write_at_cap(
                    letters,
                    Payload::RejectedEvents(book.clone()),
                    Component::projector(name),
                    Cause::Kernel(&error),
                    retries,
                );
                return Err(Report::of(&error));
            }
            self.time()
                .backoff(&self.retryable().backoff, retries)
                .await;
            retries += 1;
        }
    }

    /// Step 1 for a `D` stream: the input checked, and naming a `D` stream.
    fn check<D: Aggregate>(&self, input: Input) -> Result<Checked, Failure<Rejected>> {
        let checked = check(input, self.registry().catalog())
            .map_err(|m| Failure::Kernel(KernelError::Malformed(m)))?;
        if checked.aggregate() != D::NAME {
            return Err(Failure::Kernel(KernelError::WrongAggregate {
                stream: Box::new(checked.cover().clone()),
                expected: D::NAME,
            }));
        }
        Ok(checked)
    }
}

/// Whether `failure` is the kernel's answer to a command whose expected
/// sequence was not the head (ABORTED `EXPECTED_SEQUENCE_MISMATCH`).
fn is_mismatch(failure: &Failure<Rejected>) -> bool {
    matches!(
        failure,
        Failure::Kernel(KernelError::Router(coded))
            if coded.key == angzarr_proto::v1::AngzarrReason::ExpectedSequenceMismatch.as_str_name()
    )
}

/// Where the target of a command that expected a sequence is, if `failure`
/// is its coordinator's refusal of that sequence, here or elsewhere: the
/// mismatch's own args (decision 14.196).
fn target_moved(failure: &Failure<Rejected>) -> Option<TargetMoved> {
    use angzarr_proto::v1::reason_args as args;
    let Failure::Kernel(KernelError::Router(coded)) = failure else {
        return None;
    };
    if !is_mismatch(failure) {
        return None;
    }
    let at = |name: &str| Some(Sequence::at(coded.args.get(name)?.parse().ok()?));
    Some(TargetMoved {
        expected: at(args::EXPECTED),
        actual: at(args::ACTUAL),
    })
}

/// A step's failure, as the chain carries it: a rejection as its report.
fn step_error(failure: Failure<Rejected>) -> StepError {
    match failure {
        Failure::Rejected(rejected) => StepError::Rejected(rejected.report().clone()),
        Failure::Kernel(error) => StepError::Kernel(error),
        Failure::Downstream(downstream) => downstream.error,
        Failure::Projection { .. } => unreachable!("a chain step runs no projector"),
    }
}

/// A chain's failure, as the caller's: the path to the failing step, and
/// why.
fn downstream<R>((path, error): (Vec<Step>, StepError)) -> Failure<R> {
    Failure::Downstream(Box::new(Downstream {
        path,
        error,
        dead_letters: Vec::new(),
    }))
}

/// The path to a failing step, and why it failed.
type Failed = (Vec<Step>, StepError);

/// Of `kept`, the failure a step or a call met first (none yet), and
/// `met`, met after it, the one it answers: a store failure wins over any
/// other, whatever failed before it (owner's rulings, 2026-12-12, "store
/// wins everywhere"); else the first stands. What a walk over a step's
/// outputs answers, and a step whose dead
/// letters the store could not keep.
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

impl Weighed for Failed {
    fn stored(&self) -> bool {
        matches!(self.1, StepError::Kernel(KernelError::Store(_)))
    }
}

impl<R> Weighed for Failure<R> {
    fn stored(&self) -> bool {
        match self {
            Failure::Kernel(KernelError::Store(_)) => true,
            Failure::Downstream(downstream) => {
                matches!(downstream.error, StepError::Kernel(KernelError::Store(_)))
            }
            _ => false,
        }
    }
}

/// Who is waiting for a step's answer: the caller of the call (the
/// originating command), or no one (a policy's step, whose caller is the
/// kernel).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Caller {
    Waiting,
    Kernel,
}

/// A chain in progress: the streams whose policies may owe steps, each with
/// the path of steps that led to it, in the order written; what the
/// application sampled for the whole chain (one instant; one minted
/// command id, for the originating command only); and what it recorded.
struct Run<'k> {
    /// The kernel it runs on: its settings, and what it remembers.
    kernel: &'k Kernel,
    sampled: &'k Sampled,
    /// The call's dead letters, the log's lines among them.
    letters: &'k CallLetters<'k>,
    recorded: Recorded,
    /// How a step's retryable failure is retried in this run: the kernel's
    /// way, or never ([`Run::driven_by`]).
    retry: OnRetryable,
    /// Who handed the step: a failure follows its setting only when
    /// served ([`Driver`](super::driver::Driver)).
    driver: super::driver::Driver,
}

/// What the originating command's step came to.
enum Origin {
    /// Step 3 found its events already: these.
    Duplicate(EventBook),
    /// It was decided, and wrote its events (perhaps none).
    Wrote,
    /// Its aggregate is remote: its coordinator's answer.
    Forwarded(Forwarded),
}

/// The class of a step's `failure` ([`class`]), if it is one the kernel
/// may run again: an unreachable handler, upcaster sidecar or store, and a
/// router error under a retryable status, are retryable bugs; a router
/// error's own class otherwise. `None` for a failure never run again: a
/// refusal (the business's final answer, decision 14.124), a store lost
/// for good (decision 14.164, health.md section 5: never retried in place,
/// so never dead-lettered at a cap either; the step runs again once the
/// runtime has restarted), any other. A race lost at the write is
/// [`raced`]'s.
fn failure_class(failure: &Failure<Rejected>) -> Option<Class> {
    match failure {
        Failure::Kernel(KernelError::HandlerUnavailable { .. })
        | Failure::Kernel(KernelError::Upcast {
            error: super::UpcastError::Unavailable { .. },
            ..
        }) => Some(Class::BugRetryable),
        Failure::Kernel(KernelError::Store(error))
            if matches!(
                error.first(),
                StoreError::Conflict { .. } | StoreError::Lost { .. }
            ) =>
        {
            None
        }
        Failure::Kernel(KernelError::Store(error))
            if error.recovery() == super::Recovery::Retry =>
        {
            Some(Class::BugRetryable)
        }
        Failure::Kernel(KernelError::Router(error)) => Some(class(error.code as i32)),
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
}

/// `handler`, the projector `name`, handed `request` once, its failure
/// classed (decisions 14.37 and 14.41): dispatched through
/// [`guarded_dispatch`](super::sync::guarded_dispatch), so a panic is its
/// [`ProjectorPanicked`](super::ProjectorPanicked) and its own ABORTED its
/// bug ([`route::from_handler`]), only a retryable bug
/// ([`Class::BugRetryable`]) may be run again. The
/// failure, and whether it may be run again.
pub(crate) async fn project_once(
    name: &str,
    handler: &dyn ProjectorService,
    request: &cpb::ProjectRequest,
    handed: &Handed,
) -> Result<(), (angzarr_router::error::CodedError, bool)> {
    let at = (handed.clone(), Deadline::NONE);
    let dispatched = super::sync::guarded_dispatch(name, handler, request, at);
    let error = match dispatched.await {
        Ok(_) => return Ok(()),
        Err(error) => error,
    };
    let retryable = class(error.code as i32) == Class::BugRetryable;
    Err((error, retryable))
}

/// What came of a message sent, when its target neither took it nor settled
/// it.
enum Unsent {
    /// It came back to its sender, a command refused or its target having
    /// moved past the sequence it expected: with what, and the command as it
    /// was delivered.
    Back(SentBack, Box<Identified>),
    /// It is not answered.
    Failed(StepError, Moves),
}

/// How far a policy step's failure moves the policy's position past its
/// trigger. Ordered: what one step's failures come to is the greatest of
/// them ([`Run::deliver`]).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
enum Moves {
    /// Not at all, and nothing is lettered: a failure of a target's, or one
    /// that may pass. The event is handed again.
    Held,
    /// As the failure setting says ([`OnHandlerFailure`]): the handler's
    /// own failure, dead-lettered. Its letter's replay sends every message
    /// again, one that another failure held among them.
    BySetting,
    /// Past, whatever the setting says: a handler's own input that cannot be
    /// parsed, which fails the same on every run (decision 14.163).
    Past,
}

impl<'k> Run<'k> {
    fn new(kernel: &'k Kernel, sampled: &'k Sampled, letters: &'k CallLetters<'k>) -> Run<'k> {
        Run {
            kernel,
            sampled,
            letters,
            recorded: Recorded::default(),
            retry: kernel.retryable(),
            driver: super::driver::Driver::Call,
        }
    }

    /// The run of a step `driver` handed (see [`super::driver`]).
    pub(super) fn driven_by(mut self, driver: super::driver::Driver) -> Run<'k> {
        self.driver = driver;
        self
    }

    /// [`decide`], measured: the input's causation depth for the aggregate
    /// taking it (rule A21: no chain is capped, a runaway shows here), and
    /// its refusal per command and refusal type (rule A13: a refusal is an
    /// OK answer, so no status metric shows it). Only a decision this
    /// kernel makes is measured; a forwarded input is its coordinator's.
    async fn decided(&self, contextual: &Contextual) -> Result<Decided, Failure<Rejected>> {
        let input = &contextual.command;
        self.kernel
            .measured_by()
            .causation_depth(input.aggregate(), input.depth());
        let decided = decide(
            contextual,
            self.sampled,
            self.kernel.registry(),
            self.letters,
        )
        .await;
        if let Err(Failure::Rejected(rejected)) = &decided {
            let command_type = super::payload::type_name(&contextual.current.type_url);
            let refusal_type = super::payload::type_name(&rejected.refusal_object().type_url);
            self.kernel
                .measured_by()
                .refused(command_type, refusal_type);
        }
        decided
    }

    /// Whether a step's `failure` is retried: retrying is on, and it is a
    /// retryable bug, or, for a step whose caller is the kernel, the
    /// coordinator's ABORTED (a handler's own is its bug,
    /// [`route::from_handler`]). A
    /// race lost at the write (the store's conflict) is never retried here:
    /// [`Run::again`] re-runs it to its race cap.
    fn retried(&self, failure: &Failure<Rejected>, caller: Caller) -> bool {
        self.retry.max_retries > 0 && Self::retryable(failure, caller)
    }

    /// Whether a step's `failure` is of a class that may be run again,
    /// whether or not retrying is on: never an expected sequence refused,
    /// which the same number would be again (decision 14.196).
    fn retryable(failure: &Failure<Rejected>, caller: Caller) -> bool {
        match failure_class(failure) {
            Some(Class::BugRetryable) => true,
            Some(Class::BusinessImmediate) => {
                caller == Caller::Kernel && target_moved(failure).is_none()
            }
            _ => false,
        }
    }

    /// `command`'s step, its write `refused` for a race lost, after
    /// `tries`: run again (`Ok(true)`) once its backoff is waited out, under
    /// the race re-run cap; at the cap given up,
    /// [`KernelError::RetryCapExhausted`] (`Err`). Either way the refusal is logged
    /// ([`log::contention`]), the aggregate named as the component that
    /// lost.
    async fn race_lost(
        &mut self,
        refused: &StoreError,
        tries: &mut Tries,
        command: &Identified,
    ) -> Result<bool, Failure<Rejected>> {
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
        Ok(true)
    }

    /// Whether `command`'s step, failed with `failure` after `tries`, runs
    /// again (`Ok(true)`): once its backoff is waited out, `tries` one
    /// more. A failure that is retried but has had all its retries is not
    /// (`Ok(false)`). A race lost at the write ([`raced`]) runs again up to
    /// the race re-run cap; at the cap it is given up,
    /// [`KernelError::RetryCapExhausted`] in its place (`Err`).
    ///
    /// At either cap nothing is dead-lettered: a caller who waits is
    /// answered, and holds the command (owner ruling, 2026-10-31; decision
    /// 14.85), a fact's sender too (decision 14.120), and a policy's message
    /// holds the event that led to it, unanswered ([`Moves::Held`]).
    async fn again(
        &mut self,
        failure: &Failure<Rejected>,
        caller: Caller,
        tries: &mut Tries,
        command: &Identified,
    ) -> Result<bool, Failure<Rejected>> {
        if let Some(refused) = raced(failure) {
            return self.race_lost(refused, tries, command).await;
        }
        if !self.retried(failure, caller) || tries.retries >= self.retry.max_retries {
            return Ok(false);
        }
        self.kernel
            .time()
            .backoff(&self.retry.backoff, tries.retries)
            .await;
        tries.retries += 1;
        Ok(true)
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
            let forwarded = forward(remote, &identified, self.letters).await?;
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
        let decided = self.decided(&contextual).await?;
        let (pages, history) = (decided.pages, decided.history);
        if !pages.is_empty() {
            port.typing(&decided.typed);
            let since = contextual.snapshot_sequence();
            let state = (self.kernel.snapshots()).judged(
                &cover.aggregate,
                since,
                decided.snapshot.as_ref(),
            );
            port.write(&cover, head, (&pages, state))
                .await
                .map_err(|e| Failure::Kernel(KernelError::Store(e)))?;
        }
        self.recorded
            .keep(&cover, contextual.into_history(history, &pages));
        self.record(cover, head, pages);
        Ok(Origin::Wrote)
    }

    /// `orders`, `policy`'s messages for `event`, each sent as a step of its
    /// own ([`Run::output`]) whatever came of the others: the messages of one
    /// answer have no order among them. What its refusal callback answers a
    /// command that came back is sent after them, and so on until nothing
    /// more is answered. A store failure
    /// whatever failed before it, else the first failure
    /// ([`keep_failure`]), and how far the failures move the position past
    /// the trigger ([`Moves`]): none moves it before every message is
    /// answered.
    async fn deliver<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        (policy, event): (&PolicyEntry, &EventBook),
        orders: Vec<Order>,
    ) -> Result<(), (Failed, Moves)> {
        let mut due = VecDeque::from(orders);
        let mut failed: Option<Failed> = None;
        let mut moves = Moves::Held;
        while let Some(order) = due.pop_front() {
            match self.output(port, (policy, event), &order).await {
                Ok(answered) => due.extend(answered),
                Err((failure, moved)) => {
                    moves = moves.max(moved);
                    failed = Some(keep_failure(failed, failure));
                }
            }
        }
        match failed {
            None => Ok(()),
            Some(failed) => Err((failed, moves)),
        }
    }

    /// One message of `policy`'s answer to `event` (`order`) as a step of its
    /// own: what the policy's refusal callback answers in its place, when it
    /// is a command that came back ([`Run::handle_refusal`]), and none
    /// otherwise. Its failure, under the target's step, or
    /// the callback's under none; and how far that moves the position past the
    /// trigger ([`Moves`]).
    async fn output<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        (policy, event): (&PolicyEntry, &EventBook),
        order: &Order,
    ) -> Result<Vec<Order>, (Failed, Moves)> {
        let at_target = |(error, moves)| {
            let step = Step {
                stream: order.cover().clone(),
                cause: order.trigger().clone(),
            };
            ((vec![step], error), moves)
        };
        let logged = (self.letters as &dyn DeadLetterLog, event, policy.kind);
        let checked = (order.check_logged(self.kernel.registry().catalog(), logged)).map_err(
            |malformed| {
                let error = StepError::Kernel(KernelError::Malformed(malformed));
                at_target((error, Moves::BySetting))
            },
        )?;
        let sent = self.sent(port, (policy.component(), event), checked).await;
        let (returned, delivered) = match sent {
            Ok(()) => return Ok(Vec::new()),
            Err(Unsent::Failed(error, moves)) => return Err(at_target((error, moves))),
            Err(Unsent::Back(returned, delivered)) => (returned, delivered),
        };
        self.handle_refusal(policy, event, (&returned, &delivered))
            .await
            .map_err(|(error, moves)| ((Vec::new(), error), moves))
    }

    /// `policy`'s answer to `event` (one stored event): its outputs, addressed and checked
    /// ([`addressed`]) and each stamped under the page its cause names
    /// ([`by_cause`]), its trigger. Its own failure ([`Run::own_failure`]), and
    /// a malformed answer
    /// (decision 14.141 among them, and an output the kernel would refuse
    /// as any input, [`Order::check_logged`]: one for an aggregate it cannot
    /// route, C-0736), is refused whole, nothing sent (policies.md §2),
    /// with how far it moves the position; a retryable failure is run again
    /// first, under the retry policy ([`Run::retrying`], C-0444).
    async fn orders<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        policy: &PolicyEntry,
        event: &EventBook,
    ) -> Result<Vec<Order>, (StepError, Moves)> {
        let request = &cpb::ReactRequest {
            events: Some(event.clone()),
        };
        // The events' typed payloads, beside the call: what the call holds
        // in memory, or decodes once, for every handler it is handed to.
        let handed = (event.cover.as_ref())
            .map(|cover| port.handed(cover, &event.pages))
            .unwrap_or_default();
        let react = || route::handing(handed.clone(), || policy.react(request));
        let (reacted, retries) = self.retrying(react).await;
        let handler = (policy.component(), event);
        let answer = reacted.map_err(|error| self.own_failure(handler, error, retries))?;
        let catalog = self.kernel.registry().catalog();
        let orders = checked_orders(policy, catalog, event, answer.outputs)
            .map_err(|error| self.own_bug(handler, KernelError::Router(error)))?;
        let malformed = (orders.iter()).find_map(|order| {
            let logged = (self.letters as &dyn DeadLetterLog, event, policy.kind);
            order.check_logged(catalog, logged).err()
        });
        match malformed {
            None => Ok(orders),
            Some(malformed) => {
                let error = StepError::Kernel(KernelError::Malformed(malformed));
                Err((error, Moves::BySetting))
            }
        }
    }

    /// The failure `error` of an event handler's own call (its React or its
    /// refusal callback), run again `retries` times: its bug, `event`, the
    /// trigger it was handed, dead-lettered as rejected_events from
    /// `component` (at its retries when
    /// it was retried), the position following the bug setting. What becomes
    /// of a trigger the handler could not
    /// parse ([`route::is_unparseable`]), and of a failure that
    /// may pass once its retries are spent, is the driver's to say
    /// (`super::driver`).
    fn own_failure(
        &self,
        (component, event): (Component<'_>, &EventBook),
        error: angzarr_router::error::CodedError,
        retries: u32,
    ) -> (StepError, Moves) {
        let retried = self.policy_retried(&error);
        let moves = match () {
            // The event is handed again: no letter.
            () if !self.driver.letters_transient() && self.transient(&error) => Moves::Held,
            () if route::is_unparseable(&error) && self.driver.passes_undecodable() => Moves::Past,
            () => Moves::BySetting,
        };
        let failure = route::report(&error);
        let error = KernelError::Router(error);
        let cause = Cause::Kernel(&error);
        let payload = Payload::RejectedEvents(event.clone());
        match (moves, retried) {
            (Moves::Held, _) => {}
            (_, true) => write_at_cap(self.letters, payload, component, cause, retries),
            (_, false) => dead_letter::write(self.letters, payload, component, cause),
        }
        let failure = match retried {
            true => StepError::Kernel(error),
            false => StepError::PolicyFailed(failure),
        };
        (failure, moves)
    }

    /// An event handler's answer refused for `error`: its bug, `event`
    /// dead-lettered as rejected_events from `component`.
    fn own_bug(
        &self,
        (component, event): (Component<'_>, &EventBook),
        error: KernelError,
    ) -> (StepError, Moves) {
        let payload = Payload::RejectedEvents(event.clone());
        dead_letter::write(self.letters, payload, component, Cause::Kernel(&error));
        (StepError::Kernel(error), Moves::BySetting)
    }

    /// An event handler's own call (`call`: a React or a refusal callback), run
    /// again after each backoff while it fails retryably, up to the retry
    /// policy's cap (command-handling.md §3: one retry rule for every framework
    /// loop): its last answer, and the retries made.
    pub(super) async fn retrying<T, Call>(
        &self,
        mut call: impl FnMut() -> Call,
    ) -> (Result<T, angzarr_router::error::CodedError>, u32)
    where
        Call: std::future::Future<Output = Result<T, angzarr_router::error::CodedError>>,
    {
        let mut retries = 0;
        loop {
            let answered = call().await.map_err(route::from_handler);
            match &answered {
                Err(error) if self.policy_retried(error) && retries < self.retry.max_retries => {
                    self.kernel
                        .time()
                        .backoff(&self.retry.backoff, retries)
                        .await;
                    retries += 1;
                }
                _ => return (answered, retries),
            }
        }
    }

    /// Whether an event handler's own `error` is of a class a retry may
    /// mend, whether or not retrying is on.
    fn transient(&self, error: &angzarr_router::error::CodedError) -> bool {
        let failure = Failure::Kernel(KernelError::Router(error.clone()));
        Self::retryable(&failure, Caller::Kernel)
    }

    /// Whether a policy's own call failing with `error` is run again: a
    /// policy's call is a step's, whose caller is the kernel ([`Run::retried`]).
    fn policy_retried(&self, error: &angzarr_router::error::CodedError) -> bool {
        self.retried(
            &Failure::Kernel(KernelError::Router(error.clone())),
            Caller::Kernel,
        )
    }

    /// Whether a sent command's `failure` settles it: the framework refused
    /// it, never a typed refusal and so never
    /// translated (decision 14.107), its letter written here unless its
    /// destination wrote one (`raised` the letters before the step). No
    /// failure of a fact does (decision 14.120).
    fn settled_by_letter(
        &self,
        delivered: &Identified,
        failure: &Failure<Rejected>,
        raised: usize,
    ) -> bool {
        let Failure::Kernel(error @ KernelError::Router(coded)) = failure else {
            return false;
        };
        let refused = delivered.arm() == Arm::Command
            && !route::is_handler_fault(coded)
            && class(coded.code as i32) == Class::BusinessFatal
            && !senders_own(error);
        if refused && self.letters.count() == raised {
            dead_letter::write_command(
                self.letters,
                self.kernel.registry().catalog(),
                delivered,
                error,
            );
        }
        refused
    }

    /// Write `position` as far as a step's failure `moves` it: past the
    /// trigger (what cannot be parsed), as the
    /// failure setting says for a failure of `code` ([`Run::held_at_bug`]), or
    /// not at all.
    async fn moved<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        position: &Advance<'_>,
        (moves, code): (Moves, &str),
    ) -> Result<(), StoreError> {
        match moves {
            Moves::Past => port.write_mark(position).await,
            Moves::BySetting => self.held_at_bug(port, position, code).await,
            Moves::Held => Ok(()),
        }
    }

    /// Hold `position` at the trigger once an event handler's own failure is
    /// dead-lettered: the letters raised placed at the trigger, the handler's parking the
    /// stream in the same write (its park mark, decision 14.168), which also
    /// moves the position up to the trigger (past framework pages before it)
    /// and says beside it that the handler waits there for `code`. Under
    /// PARK a failure that parks a stream past the park bound halts the
    /// handler, and is alerted ([`log::halted`]); under HALT every failure
    /// that holds is.
    async fn held_at_bug<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        position: &Advance<'_>,
        code: &str,
    ) -> Result<(), StoreError> {
        let trigger = position.next.saturating_sub(1);
        let park = Parking {
            handler: position.handler,
            stream: position.stream,
            held: position.held,
            next: trigger.max(position.held),
            code,
        };
        port.park_letters(Some((position.stream, trigger)), Some(park))
            .await?;
        self.alert_halted(port, position.handler).await;
        Ok(())
    }

    /// The halt alerted and gauged when the write that has just parked a
    /// stream of `handler`'s leaves it halted ([`alert_if_halted`]).
    async fn alert_halted<S: Store>(&self, port: &mut StorePort<'_, S>, handler: &str) {
        let sources = self.kernel.registry().sources_of(handler);
        let setting = self.kernel.failure_setting(handler);
        alert_if_halted(
            port,
            handler,
            (setting, &sources),
            self.kernel.measured_by(),
        )
        .await;
    }

    /// `checked`, an output `sender` sent for its trigger, as a step of its
    /// own: answered, when its target took it (or had it already) or it is
    /// settled by its dead letter ([`Run::settled_by_letter`]); else what
    /// came of it ([`Unsent`]).
    async fn sent<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        sender: (Component<'_>, &EventBook),
        checked: Checked,
    ) -> Result<(), Unsent> {
        let delivered = checked.identify(self.sampled);
        let raised = self.letters.count();
        let Err(failure) = self.step(port, delivered.clone()).await else {
            return Ok(());
        };
        if self.settled_by_letter(&delivered, &failure, raised) {
            return Ok(());
        }
        // An output its destination rejects as the sender's own, or cannot
        // decode, is the sender's failure, its trigger dead-lettered.
        let failure = match senders_failure(failure) {
            Ok(error) => return Err(self.senders_bug(sender, error)),
            Err(failure) => failure,
        };
        if let Some(moved) = target_moved(&failure) {
            return Err(Unsent::Back(SentBack::Moved(moved), Box::new(delivered)));
        }
        Err(match failure {
            // A fact cannot be refused: it is sent again (decision 14.120).
            Failure::Rejected(rejected) if delivered.arm() == Arm::Command => {
                let refusal = SentBack::Refusal(rejected.refusal_object().clone());
                Unsent::Back(refusal, Box::new(delivered))
            }
            failure => Unsent::Failed(step_error(failure), Moves::Held),
        })
    }

    /// An event handler's output its destination rejects, with `error`, as the
    /// sender's own or cannot decode ([`senders_failure`]):
    /// `event`, its trigger, dead-lettered as rejected_events with the
    /// destination's reason, from `sender`, and the sender's bug, whatever
    /// status its destination answered (command-handling.md §3; C-1068,
    /// C-1076, C-1145, C-1167).
    fn senders_bug(&self, sender: (Component<'_>, &EventBook), error: KernelError) -> Unsent {
        let (error, moves) = self.own_bug(sender, error);
        let failed = match error {
            StepError::Kernel(KernelError::Router(coded)) => {
                StepError::PolicyFailed(route::report(&coded))
            }
            error => error,
        };
        Unsent::Failed(failed, moves)
    }

    /// `policy`'s HandleRefusal of `delivered` (decision 46 #5, the one
    /// refusal path), sent for `event` and sent
    /// back with `returned`: its outputs, checked and addressed
    /// ([`addressed`]) and stamped as React's, their ids the
    /// refused command's (decision 14.145; [`refusal_answered`]). A retryable
    /// failure is run again first ([`Run::retrying`]). Its failure is the
    /// policy's own, as React's is ([`Run::own_failure`]), and so is an
    /// answer its checks refuse (its cause not in the handed book among
    /// them): the trigger's letter, never the refusal's, for a replay to run
    /// the whole step again (C-1521).
    async fn handle_refusal(
        &self,
        policy: &PolicyEntry,
        event: &EventBook,
        (returned, delivered): (&SentBack, &Identified),
    ) -> Result<Vec<Order>, (StepError, Moves)> {
        let request = refusal_request(returned, event, delivered.to_command());
        let call = || policy.handle_refusal(&request);
        let (answered, retries) = self.retrying(call).await;
        let handler = (policy.component(), event);
        let answer = answered.map_err(|error| {
            let (error, moves) = self.own_failure(handler, error, retries);
            // The event parsed: what did not is its own command's refusal.
            (error, moves.min(Moves::BySetting))
        })?;
        let orders = self
            .refusal_orders(policy, event, delivered, answer)
            .map_err(|error| self.own_bug(handler, KernelError::Router(error)))?;
        match self.malformed(&orders) {
            None => Ok(orders),
            Some(malformed) => Err(self.own_bug(handler, KernelError::Malformed(malformed))),
        }
    }

    /// The first of `orders` the kernel would refuse as any input
    /// ([`Order::check`]): a refusal callback's answer holding it is its
    /// bug, its trigger dead-lettered rejected_events before anything is sent.
    fn malformed(&self, orders: &[Order]) -> Option<crate::Malformed> {
        let catalog = self.kernel.registry().catalog();
        orders.iter().find_map(|order| order.check(catalog).err())
    }

    /// `answer`, `policy`'s HandleRefusal of `delivered` for `event`, as
    /// orders: each output checked and addressed
    /// ([`addressed`]), its trigger the page of `event` that
    /// caused the refused command, stamped with ids from the refused
    /// command ([`refusal_answered`]).
    fn refusal_orders(
        &self,
        policy: &PolicyEntry,
        event: &EventBook,
        delivered: &Identified,
        answer: cpb::HandleRefusalResponse,
    ) -> Result<Vec<Order>, angzarr_router::error::CodedError> {
        let trigger = delivered.causation().cloned().unwrap_or_default();
        let source = trigger.stream.clone().unwrap_or_default();
        let catalog = self.kernel.registry().catalog();
        // Each output names the triggering event by its page of the handed
        // book (decision 14.141).
        for output in &answer.outputs {
            if page_of(event, output.cause.as_ref()).is_none() {
                return Err(cause_not_in_book(
                    policy.name(),
                    event,
                    output.cause.as_ref(),
                ));
            }
        }
        let addressed = addressed(policy.declared(), catalog, &source, answer.outputs)?;
        let meta = (event.pages.iter())
            .find(|page| page.sequence == trigger.sequence)
            .and_then(|page| page.meta.clone())
            .unwrap_or_default();
        let refused = delivered.command_id();
        Ok(refusal_answered(
            policy.name(),
            refused,
            (&trigger, &meta),
            addressed,
        ))
    }

    /// `command` as a step of its own, as [`Run::attempt`] runs it, run
    /// again while its failure is retried ([`Run::again`]): a policy's
    /// step, whose caller is the kernel.
    async fn step<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        command: Identified,
    ) -> Result<(), Failure<Rejected>> {
        let mut tries = Tries::default();
        loop {
            let Err(failure) = self.attempt(port, command.clone()).await else {
                return Ok(());
            };
            let failure = match self
                .again(&failure, Caller::Kernel, &mut tries, &command)
                .await
            {
                Ok(true) => continue,
                Ok(false) => failure,
                Err(given_up) => given_up,
            };
            // A fact not recorded is logged at each give-up.
            if command.arm() == Arm::Fact {
                log::fact_not_recorded(&command, &failure);
            }
            return Err(failure);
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
    ) -> Result<(), Failure<Rejected>> {
        if let Origin::Forwarded(Forwarded::Applied(events)) = self.origin(port, command).await? {
            self.answered(events);
        }
        Ok(())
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

/// `failure` as the error its destination rejected an event handler's
/// output with as the sender's own ([`senders_own`]) or as a payload it
/// cannot decode ([`unparsed_output`]). Any other failure, given back.
fn senders_failure(failure: Failure<Rejected>) -> Result<KernelError, Failure<Rejected>> {
    match failure {
        Failure::Kernel(error) if senders_own(&error) || unparsed_output(&error) => Ok(error),
        failure => Err(failure),
    }
}

/// Whether `error`, a destination's answer to an event handler's output,
/// rejects it as the sender's own failure (decision 14.163; command-handling.md
/// §3): malformed (INVALID_ARGUMENT from its destination,
/// `ANGZARR_REASON_NOT_ITS_STREAM` among them, or [`Recovery::Invalid`] from
/// the kernel), or of a type its destination takes in no handler
/// (`ANGZARR_REASON_UNKNOWN_COMMAND_TYPE`, `ANGZARR_REASON_NO_FACT_HANDLER`).
/// The framework's own refusals under a caller-class status are not: their letter is the command's, and the step is done.
fn senders_own(error: &KernelError) -> bool {
    use angzarr_proto::v1::AngzarrReason;
    let keys = [
        AngzarrReason::NoFactHandler.as_str_name(),
        AngzarrReason::UnknownCommandType.as_str_name(),
        AngzarrReason::NotItsStream.as_str_name(),
    ];
    match error {
        KernelError::Router(coded) => {
            keys.contains(&coded.key.as_str())
                || coded.code == angzarr_router::error::Code::InvalidArgument
        }
        error => error.recovery() == Recovery::Invalid,
    }
}

/// Whether `error` is a destination that cannot decode the output's
/// payload (`ANGZARR_REASON_PAYLOAD_UNDECODABLE`): the sender's bad bytes,
/// which fail the same on every send, so never retried and never held
/// (decisions 14.160 and 14.163).
fn unparsed_output(error: &KernelError) -> bool {
    let undecodable = angzarr_proto::v1::AngzarrReason::PayloadUndecodable.as_str_name();
    matches!(error, KernelError::Router(coded) if coded.key == undecodable)
}

// The steps of policies.
#[path = "served.rs"]
pub(crate) mod served;

// The triggered catch-up (decision 14.166).
#[path = "catch_up.rs"]
pub(crate) mod catch_up;

// The dead-letter admin: letters listed, read, deleted and replayed.
#[path = "dlq_admin.rs"]
pub(crate) mod dlq_admin;

/// `policy`'s React `outputs` for `event`, grouped under the page each
/// names ([`by_cause`]), checked ([`addressed`]) and stamped
/// ([`answered`]) with that page as its trigger.
fn checked_orders(
    policy: &PolicyEntry,
    catalog: &Catalog,
    event: &EventBook,
    outputs: Vec<cpb::Output>,
) -> Result<Vec<Order>, angzarr_router::error::CodedError> {
    let source = event.cover.clone().unwrap_or_default();
    let mut orders = Vec::new();
    for (page, outputs) in by_cause(policy.name(), event, outputs)? {
        let addressed = addressed(policy.declared(), catalog, &source, outputs)?;
        let trigger = EventRef {
            stream: Some(source.clone()),
            sequence: page.sequence,
        };
        let meta = page.meta.clone().unwrap_or_default();
        orders.extend(answered(policy.name(), &trigger, &meta, addressed));
    }
    Ok(orders)
}

#[cfg(test)]
#[path = "handle.test.rs"]
mod tests;

#[cfg(test)]
#[path = "handle_retries.test.rs"]
pub(crate) mod retries_tests;

// A handler's failures, as the kernel answers, retries and dead-letters
// them: a remote handler's, a hand-written table's, a refusal fact's source.
#[cfg(test)]
#[path = "handler_failures.test.rs"]
mod handler_failures_tests;

// Projectors run after the commit: their failures, and the aggregates
// each is handed the books of.
#[cfg(test)]
#[path = "projectors.test.rs"]
mod projectors_tests;

// Inline projectors' positions: from 0, caught up from their marks after a
// commit, on resume and in a SIMPLE call that names them, marked past a
// dead letter.
#[cfg(test)]
#[path = "projector_positions.test.rs"]
mod projector_positions_tests;

// An inline projector's own failure under its failure setting:
// PARK and HALT, a run that does not decode, a transient held in memory.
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
