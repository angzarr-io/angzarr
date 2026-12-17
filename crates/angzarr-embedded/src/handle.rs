//! The command handler: a command, then every policy step it sets off, each
//! committed on its own: atomicity covers one handling step, never a
//! chain.
//!
//! [`Kernel::handle`] runs the book through the five steps (validate,
//! identify, load then deduplicate, check the expected sequence, decide or
//! ingest) and writes its events: ONE atomic write to the store, at the
//! head the step loaded. Then every policy of its aggregate runs on every
//! event of that stream from its own position on, in stream order
//! (angzarr-project's policies.md §1): those events, and any it still owes
//! before them (a step held by a store failure), so a position never
//! moves past an event its policy has not settled. A policy parked on a
//! stream, or halted, by its failure setting ([`OnHandlerFailure`]) is
//! handed nothing there until the letter holding it is cleared.
//! One call per trigger event, each output a step of its own in its
//! target, then the policy's position on the source in the policy's own
//! write (a write is one component's: owner-scoped); whose events
//! set off their own policies, stream by stream in the order written,
//! until the chain settles. The call waits for it, and answers a failure
//! of any step it ran, an owed one's included.
//!
//! - **A duplicate** (step 3 finds the command's events on its stream) is
//!   answered [`Handled::Duplicate`] with them, once its stream's policies
//!   have run whatever they still owe (a retry after a crash finishes the
//!   chain).
//! - **A failing step keeps every write before it**: nothing is rolled
//!   back. The failure goes back to the caller with the path to the step
//!   ([`Failure::Downstream`]). A policy's own error
//!   ([`StepError::PolicyFailed`], a defect, dead-lettered by its code and
//!   args) and a handler's bug in the step (a [`KernelError::Router`]
//!   dead-lettered by its code and args), and the kernel's refusal of its
//!   answer (a malformed or undeclared output), and an output its
//!   destination rejects as the policy's own, follow the failure setting
//!   ([`OnHandlerFailure`]: SKIP moves the position past the trigger, PARK
//!   holds that stream, HALT the whole policy); a handler that cannot
//!   parse its input (its trigger, or a process manager's history) moves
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
//!   decode is dead-lettered so and moved past whatever it says; one refused
//!   because its edition ended is skipped, and one its destination's own
//!   bug keeps from being recorded is retried to the cap, then parked as
//!   rejected_fact at the destination, and the position moves on
//!   (decision 14.147).
//! - **A command refused with a typed refusal** reaches its policy's ONE
//!   ReactToRefusal callback (decision 14.89), which answers as React does
//!   (decision 14.140): its outputs, to any aggregate its sends lists,
//!   checked, addressed and stamped as React's but with ids derived from
//!   the refused command's (decision 14.145), each a step of its own. A
//!   policy that does not answer one answers a bug, and the refused command
//!   is dead-lettered. A reaction the framework refuses
//!   (not forked in its edition, no process manager instance) is
//!   dead-lettered and never translated: its letter is its record, the
//!   step is done and the chain goes on, as for a fact dead-lettered at its
//!   destination.
//! - **Projectors run inline** on what each step wrote, each the
//!   projector port ([`Registry::described_projector`]; a generated one,
//!   [`Registry::projector`]; one in another process): its failures, by
//!   their class (retried, then dead-lettered, or dead-lettered at once),
//!   are the caller's [`Failure::Projection`]. A failing projection never
//!   undoes a write. Each records its position per stream, as a policy
//!   does, and is handed every event at least once: one with none starts a stream
//!   at 0; one short of a step's events is first handed the events
//!   between, read from the store (another process's commit, history from
//!   before it was registered); its mark moves past what it was handed,
//!   or past a book it failed together with that book's dead letter, in
//!   one conditional write. A stream no event arrives on is caught up
//!   from its mark at a catch-up an operator triggers
//!   ([`Kernel::catch_up`]). Delivery is at least once. A projector caught up from the
//!   store on the application's own schedule is a
//!   [`CatchUp`](super::CatchUp)'s.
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
    CommandBook, Cover, DeliveryOutcome, EventBook, EventPage, EventRef, ReferenceBook, Sequence,
};
use angzarr_router::cpb;

use angzarr_proto::v1::angzarr_dead_letter::Payload;

use super::aggregate::Aggregate;
use super::book::CommandBookExt;
use super::check::{check, Arm, Checked, Identified, Input, Sampled};
use super::coordinator::{
    decide, deduplicate, load, read_history, write_snapshot, Deduplicated, History,
};
use super::coordinator::{forward, Contextual, Decided, Forwarded};
use super::dead_letter::{self, write_at_cap, CallLetters, Cause, Component, DeadLetterLog};
use super::error::{class, Class};
use super::error::{Downstream, Failure, KernelError, Recovery, Step, StepError};
use super::failures::{FailureSetting, HandlerFailures, OnHandlerFailure, RuntimeMemory};
use super::log;
use super::policy::{
    answered, by_cause, cause_not_in_book, check_outputs, check_refusal_outputs, page_of,
    refusal_answered, Order,
};
use super::registry::{PolicyEntry, ProcessManagerEntry, ProjectorEntry, Registry};
use super::route::{self, Handed, Rejected};
use super::snapshot_policy::{SnapshotPolicy, EVERY_WRITE};
use super::state_cache::StateCache;
use super::store::StreamRef;
use super::store::{Advance, DeadLetter, Parking, Store, StoreError, StorePort};
use super::stream::{Envelope, Stream};
use super::sync::Waited;
use super::target::Target;
#[cfg(feature = "opentelemetry")]
use angzarr_ports::metrics::GlobalOpenTelemetry;
use angzarr_ports::metrics::Metrics;
#[cfg(not(feature = "opentelemetry"))]
use angzarr_ports::metrics::Unmeasured;
use angzarr_ports::time::Inert;
use angzarr_ports::{tombstone, Backoff, Editions, Time};
use angzarr_router::router::DynProjectorHandler;
use coded_diagnostic::Report;

/// The caps the kernel judges by unless told otherwise: the pipeline's
/// ([`angzarr_coordinator_base::rules`]).
pub use angzarr_coordinator_base::rules::{DEFAULT_RACE_RUNS, DEFAULT_WINDOW_CAP};

/// No handler set apart: every one follows the application's setting.
static NO_OWN_SETTINGS: HandlerFailures = HandlerFailures::new();

/// What the application builds once and handles every command through: the
/// registry, where dead letters go, and how its steps are retried.
pub struct Kernel<'k> {
    registry: &'k Registry,
    dead_letters: &'k dyn DeadLetterLog,
    /// The application's failure setting, which every event handler
    /// follows but one `failures` names.
    failure: FailureSetting,
    failures: &'k HandlerFailures,
    memory: Arc<RuntimeMemory>,
    retry: OnRetryable,
    /// The host's time ([`Kernel::time_with`]), else [`Inert`].
    time: &'k dyn Time,
    /// A SIMPLE call's deadline as set ([`Kernel::sync_within`]); unset,
    /// the default for its time ([`Kernel::sync_deadline`]).
    sync_deadline: Option<Option<std::time::Duration>>,
    /// Whether the host gave its time: only a time that waits can time a
    /// SIMPLE call.
    timed: bool,
    snapshots: &'k SnapshotPolicy,
    /// The streams' latest states, when the host keeps them
    /// ([`Kernel::state_cache`]).
    cache: Option<StateCache>,
    publish: Option<&'k dyn crate::Publishes>,
    window_cap: u64,
    metrics: &'k dyn Metrics,
    /// The one letter a replay re-delivers past ([`Replaying`]): none
    /// but in a replay's own run.
    replaying: Option<Replaying>,
    /// Whether the registry's event receivers are fed by a bus
    /// ([`Kernel::fed_by_bus`]): then a call runs none of them.
    fed: bool,
}

/// The letter a replay re-delivers (docs/design/dlq-admin.md): its
/// handler, handed the event its stream is parked at once more, the park
/// and a halt notwithstanding, that one step alone.
#[derive(Clone, PartialEq, Debug)]
struct Replaying {
    handler: String,
    stream: Cover,
    position: u64,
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
/// ([`Kernel::publish_to`]) is tried again the same way: up to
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

/// What a command's handling answers (decision 14.124): accepted, with
/// what its acceptance came to (`A`: a [`Handled`], or a SIMPLE call's
/// [`HandledSync`](super::HandledSync)), or refused with one of its typed
/// refusals. A status is no answer: it is the call's [`Failure`].
pub enum Answer<A = Handled> {
    Accepted(A),
    Refused(Rejected),
}

impl<A> std::fmt::Debug for Answer<A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Answer::Accepted(_) => f.write_str("Accepted(..)"),
            Answer::Refused(rejected) => f.debug_tuple("Refused").field(rejected).finish(),
        }
    }
}

impl<A> Answer<A> {
    /// The acceptance, if the command was accepted.
    pub fn accepted(self) -> Option<A> {
        match self {
            Answer::Accepted(accepted) => Some(accepted),
            Answer::Refused(_) => None,
        }
    }

    /// The refusal, if the command was refused.
    pub fn refused(&self) -> Option<&Rejected> {
        match self {
            Answer::Accepted(_) => None,
            Answer::Refused(rejected) => Some(rejected),
        }
    }
}

/// The kernel's internal outcome `outcome` of a command, as its caller is
/// answered: its refusal the answer's refused arm, every other failure the
/// call's.
fn answer<A>(outcome: Result<A, Failure<Rejected>>) -> Result<Answer<A>, Failure<Infallible>> {
    match outcome {
        Ok(accepted) => Ok(Answer::Accepted(accepted)),
        Err(Failure::Rejected(rejected)) => Ok(Answer::Refused(rejected)),
        Err(failure) => Err(unrefused(failure)),
    }
}

/// The kernel's internal outcome `outcome` of a fact, as its sender is
/// answered: accepted, or the call's failure. A fact cannot be refused
/// (decision 14.121): a refusal reaching one (a remote coordinator's
/// answer) is a bug, `ANGZARR_REASON_UNDECLARED_REFUSAL`.
fn recorded<A>(outcome: Result<A, Failure<Rejected>>) -> Result<A, Failure<Infallible>> {
    match outcome {
        Ok(accepted) => Ok(accepted),
        Err(Failure::Rejected(rejected)) => {
            Err(Failure::Kernel(KernelError::Router(route::spec_coded(
                angzarr_proto::v1::AngzarrReason::UndeclaredRefusal,
                [(
                    angzarr_proto::v1::reason_args::REFUSAL_TYPE.to_string(),
                    super::payload::type_name(&rejected.refusal_object().type_url).to_string(),
                )],
            ))))
        }
        Err(failure) => Err(unrefused(failure)),
    }
}

/// `failure`, any but a refusal, as the call's.
fn unrefused<R, Q>(failure: Failure<R>) -> Failure<Q> {
    match failure {
        Failure::Rejected(_) => unreachable!("a refusal is an answer, never the call's failure"),
        Failure::Kernel(error) => Failure::Kernel(error),
        Failure::Downstream(downstream) => Failure::Downstream(downstream),
        Failure::Projection {
            committed,
            failures,
            dead_letters,
        } => Failure::Projection {
            committed,
            failures,
            dead_letters,
        },
    }
}

/// What an accepted input came to (angzarr's `DeliveryOutcome`).
pub enum Handled {
    /// Business code ran, and the chain committed: everything it recorded
    /// (possibly nothing: a decision with no events).
    Applied(Recorded),
    /// Step 3 found the command's events already on its stream: these, in
    /// sequence order. No business code of it ran and none of its events
    /// was written; the policy steps its stream still owed ran, and these
    /// are the dead letters they wrote.
    Duplicate(EventBook, Vec<DeadLetter>),
}

impl Handled {
    /// As angzarr's `DeliveryOutcome`: APPLIED or DUPLICATE. A projector's
    /// failure is the call's [`Failure::Projection`], never an applied
    /// outcome's.
    pub fn delivery(&self) -> DeliveryOutcome {
        match self {
            Handled::Applied(_) => DeliveryOutcome::Applied,
            Handled::Duplicate(..) => DeliveryOutcome::Duplicate,
        }
    }

    /// The events to answer with: every stream the chain appended to, or
    /// the duplicate's.
    pub fn books(&self) -> Vec<EventBook> {
        match self {
            Handled::Applied(recorded) => recorded.books.clone(),
            Handled::Duplicate(book, _) => vec![book.clone()],
        }
    }

    /// The state of the `D` stream `stream` as the call left it
    /// ([`Recorded::state`]): from the commit itself, never read after it.
    /// `None` for a duplicate, which recorded nothing (a duplicate's stream
    /// is the caller's to [`Kernel::load`]).
    pub fn state<D: Aggregate>(
        &self,
        stream: &Cover,
        registry: &Registry,
    ) -> Result<Option<D::State>, KernelError> {
        match self {
            Handled::Applied(recorded) => recorded.state::<D>(stream, registry),
            Handled::Duplicate(..) => Ok(None),
        }
    }

    /// The dead letters the call wrote, whole and keyed as the store keeps
    /// them (owner ruling Q5): what its steps with no caller left gave up
    /// on.
    pub fn dead_letters(&self) -> &[DeadLetter] {
        match self {
            Handled::Applied(recorded) => recorded.dead_letters(),
            Handled::Duplicate(_, letters) => letters,
        }
    }
}

/// The kernel's log when it is given none: it keeps nothing, since the
/// store keeps each dead letter and the call answers it.
struct Unlogged;

impl DeadLetterLog for Unlogged {
    fn write(&self, _line: &str) {}

    fn letter(&self, _letter: &angzarr_proto::v1::AngzarrDeadLetter) {}
}

/// What the kernel measures through until told: the global OpenTelemetry
/// meter provider's with the `opentelemetry` feature, else nothing. A
/// host's other parts (its supervisors) measure through it too until told.
#[cfg(feature = "opentelemetry")]
pub const DEFAULT_METRICS: &dyn Metrics = &GlobalOpenTelemetry;
#[cfg(not(feature = "opentelemetry"))]
pub const DEFAULT_METRICS: &dyn Metrics = &Unmeasured;

impl<'k> Kernel<'k> {
    /// With no dead-letter log: each letter
    /// is kept by the store and answered by the call that wrote it
    /// ([`Handled::dead_letters`], [`Failure::dead_letters`]).
    pub fn new(registry: &'k Registry) -> Kernel<'k> {
        Kernel {
            registry,
            dead_letters: &Unlogged,
            failure: FailureSetting::default(),
            failures: &NO_OWN_SETTINGS,
            memory: Arc::new(RuntimeMemory::new()),
            retry: OnRetryable::default(),
            time: &Inert,
            sync_deadline: None,
            timed: false,
            snapshots: &EVERY_WRITE,
            cache: None,
            publish: None,
            window_cap: DEFAULT_WINDOW_CAP,
            metrics: DEFAULT_METRICS,
            replaying: None,
            fed: false,
        }
    }

    /// Every event receiver of the registry (its policies, process
    /// managers and projectors) fed by the bus alone (decision 14.171;
    /// [`Bus::registered`](super::Bus::registered)), served by a task or
    /// driven by the caller ([`angzarr_bus::Hub::drive`]): a call commits
    /// its own step and runs none of them, and their positions are the
    /// bus's, under the same names. A SIMPLE call's named projectors are
    /// still handed the call's events within it ([`Kernel::handle_sync`]),
    /// their positions moved past them, so the bus's delivery of those
    /// events is below the mark and dropped. Until told, the registry's
    /// receivers run in the call.
    pub fn fed_by_bus(mut self) -> Kernel<'k> {
        self.fed = true;
        self
    }

    /// Whether the registry's event receivers are fed by the bus
    /// ([`Kernel::fed_by_bus`]).
    pub fn is_fed_by_bus(&self) -> bool {
        self.fed
    }

    /// Measures through `metrics` (angzarr-ports' metrics port): each
    /// input's causation depth for the aggregate that takes it, each
    /// refusal per command and refusal type, and each publish given up per
    /// aggregate and failure code. By default, with the
    /// `opentelemetry` feature, the global OpenTelemetry meter provider's
    /// (`angzarr_ports::metrics::GlobalOpenTelemetry`): an application
    /// installs its provider (and so its exporter), or every measure is a
    /// no-op; without the feature, nothing
    /// (`angzarr_ports::metrics::Unmeasured`). A host holding its own
    /// provider hands `angzarr_ports::metrics::OpenTelemetry::of(&provider)`.
    pub fn metrics(mut self, metrics: &'k dyn Metrics) -> Kernel<'k> {
        self.metrics = metrics;
        self
    }

    /// What it measures through ([`Kernel::metrics`], or its default): what
    /// a bus served beside it measures through too.
    pub fn measured_by(&self) -> &'k dyn Metrics {
        self.metrics
    }

    /// Judges a stale command's window against `cap` events: a window
    /// longer is the mismatch in every conflict mode (pipeline.md §5).
    /// [`DEFAULT_WINDOW_CAP`] unless told otherwise.
    pub fn window_cap(mut self, cap: u64) -> Kernel<'k> {
        self.window_cap = cap;
        self
    }

    /// How many events long a stale command's window may be before it is
    /// the mismatch ([`Kernel::window_cap`]).
    pub fn window_capped_at(&self) -> u64 {
        self.window_cap
    }

    /// Writes each dead letter's line to `log` as well
    /// ([`DeadLetterLog`]): an operator's alert, beside the store, which
    /// keeps the letter, and the call, which answers it.
    pub fn log_with(mut self, log: &'k dyn DeadLetterLog) -> Kernel<'k> {
        self.dead_letters = log;
        self
    }

    /// Publishes each step's committed events to `publish`, right after
    /// the step's write lands ([`crate::Publishes`]): the live feed a bus
    /// delivers. A publish that fails is tried again as the kernel retries
    /// ([`Kernel::on_retryable`]), then given up and reported
    /// ([`crate::log::PUBLISH`], [`Kernel::metrics`]); the commit stands.
    /// None by default.
    pub fn publish_to(mut self, publish: &'k dyn crate::Publishes) -> Kernel<'k> {
        self.publish = Some(publish);
        self
    }

    /// Where and how this kernel publishes a step's committed events, if it
    /// publishes ([`Kernel::publish_to`]): retried with its retry settings
    /// on its timer, a publish given up counted by its metrics.
    pub(crate) fn publishing(&self) -> Option<crate::publish::Publishing<'k>> {
        let to = self.publish?;
        Some(crate::publish::Publishing {
            to,
            retry: self.retry,
            time: self.time,
            metrics: self.metrics,
        })
    }

    /// Retries a step's retryable failure as `retry` says, then
    /// dead-letters it ([`OnRetryable::default`] unless told otherwise;
    /// `max_retries = 0` turns it off). A failed publish of a step's
    /// committed events is retried the same way, then reported
    /// ([`Kernel::publish_to`]).
    pub fn on_retryable(mut self, retry: OnRetryable) -> Kernel<'k> {
        self.retry = retry;
        self
    }

    /// Stores the snapshots each aggregate's state offers as `policy` says
    /// (docs/design/snapshots.md §1): how many events a stream gains
    /// between them, per aggregate ([`SnapshotPolicy::every_write`] unless
    /// told otherwise).
    pub fn snapshot_policy(mut self, policy: &'k SnapshotPolicy) -> Kernel<'k> {
        self.snapshots = policy;
        self
    }

    /// Holds the latest state of each aggregate and process manager stream
    /// it steps in `cache`, in snapshot form, so the next step on the
    /// stream reads only the events after it ([`StateCache`]; decision
    /// 14.166): filled on demand, within the byte budget the host gave it.
    /// None unless given.
    pub fn state_cache(mut self, cache: StateCache) -> Kernel<'k> {
        self.cache = Some(cache);
        self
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
            .decoding(self.registry.decoder())
    }

    /// Which of the snapshots each aggregate's state offers this kernel stores.
    pub fn snapshots(&self) -> &SnapshotPolicy {
        self.snapshots
    }

    /// Waits out each backoff, times a SIMPLE call's deadline and draws
    /// each jitter on `time`, the host's ([`Time`]). Until given, the
    /// kernel runs on [`Inert`]: it waits for nothing (a retry runs at
    /// once, no SIMPLE call is timed out) and never starts a thread, reads
    /// the wall clock or keys a random source, so a kernel with no host
    /// time is the same on every target and every run.
    pub fn time_with(mut self, time: &'k dyn Time) -> Kernel<'k> {
        self.time = time;
        self.timed = true;
        self
    }

    /// The time it waits and draws on ([`Kernel::time_with`]).
    pub fn time(&self) -> &'k dyn Time {
        self.time
    }

    /// How this kernel retries a step's retryable failure.
    pub fn retryable(&self) -> OnRetryable {
        self.retry
    }

    /// Bounds a SIMPLE call's wait for the projectors it names
    /// ([`Kernel::handle_sync`]) by `deadline`, timed on the kernel's
    /// time; `None` waits for as long as they take. Unset, it is
    /// [`DEFAULT_SYNC_DEADLINE`](super::DEFAULT_SYNC_DEADLINE) once the
    /// host gives its time ([`Kernel::time_with`]), and `None` without one,
    /// whose sleeps end at once and would time out every projector that
    /// does not answer at once.
    pub fn sync_within(mut self, deadline: Option<std::time::Duration>) -> Kernel<'k> {
        self.sync_deadline = Some(deadline);
        self
    }

    /// How long a SIMPLE call waits for the projectors it names
    /// ([`Kernel::sync_within`]).
    pub fn sync_deadline(&self) -> Option<std::time::Duration> {
        self.sync_deadline
            .unwrap_or_else(|| self.timed.then_some(super::sync::DEFAULT_SYNC_DEADLINE))
    }

    /// Does `mode` once an event handler's own failure is dead-lettered,
    /// for every handler [`Kernel::handler_failures`] does not set apart
    /// ([`OnHandlerFailure::Park`] unless told otherwise; decision 14.163).
    pub fn on_handler_failure(mut self, mode: OnHandlerFailure) -> Kernel<'k> {
        self.failure.mode = mode;
        self
    }

    /// Parks at most `bound` streams of one handler, for every handler
    /// [`Kernel::handler_failures`] does not set apart: a failure that
    /// would park one more halts the handler instead
    /// ([`DEFAULT_PARK_BOUND`](crate::DEFAULT_PARK_BOUND) unless told
    /// otherwise).
    pub fn park_bound(mut self, bound: NonZeroU32) -> Kernel<'k> {
        self.failure.park_bound = bound;
        self
    }

    /// Each handler `failures` names follows its own setting there, in
    /// place of the application's (decision 14.163: every event handler
    /// has its own). None by default.
    pub fn handler_failures(mut self, failures: &'k HandlerFailures) -> Kernel<'k> {
        self.failures = failures;
        self
    }

    /// The failure setting event handler `component` follows: its own, or
    /// the application's.
    pub fn failure_setting(&self, component: &str) -> FailureSetting {
        self.failures.of(component).unwrap_or(self.failure)
    }

    /// Holds what the runtime keeps of its handlers' failures in `memory`
    /// (decision 14.165): which are halted, which streams an inline one
    /// holds at a retryable failure it did not retry. One per store, shared
    /// by every kernel built over it; by default the kernel's own, gone
    /// with it.
    pub fn remember_in(mut self, memory: Arc<RuntimeMemory>) -> Kernel<'k> {
        self.memory = memory;
        self
    }

    /// What the runtime keeps in memory, this kernel's or the one it was
    /// given ([`Kernel::remember_in`]).
    pub(crate) fn memory(&self) -> &RuntimeMemory {
        &self.memory
    }

    /// Whether event handler `handler`, its position at `position` on
    /// `stream`, is handed nothing there (decision 14.163): its stream
    /// parked, or the handler halted, under its failure setting. What a
    /// bus serving it asks before each step.
    pub(crate) async fn stopped<S: Store>(
        &self,
        store: &S,
        handler: &str,
        stream: &Cover,
        position: u64,
    ) -> Result<bool, StoreError> {
        let letters = CallLetters::new(self.dead_letters, None);
        let mut port = self.port(store, &letters);
        let at = (handler, stream, position);
        stopped_by(self.halts_of(handler), self.registry, &mut port, at).await
    }

    /// What halts event handler `handler`: its setting and the runtime's
    /// memory.
    fn halts_of(&self, handler: &str) -> Halts<'_> {
        Halts {
            setting: self.failure_setting(handler),
            memory: &self.memory,
            metrics: self.metrics,
            replaying: self.replaying.as_ref(),
        }
    }

    /// Whether projector `name`'s failure `failure`, dead-lettered, moves
    /// its position past the run (decision 14.163): under SKIP, and for a
    /// run that does not decode under every setting (bad parsing never
    /// retries). Otherwise the position stays at the run, and its letter
    /// there parks the stream ([`Self::held_at_letter`]).
    fn projector_passes(&self, name: &str, failure: &Report) -> bool {
        self.failure_setting(name).mode == OnHandlerFailure::Skip
            || super::route::is_unparseable_report(failure)
    }

    /// Projector `name`'s stream `stream` held at its letter (decisions
    /// 14.163 and 14.168): the halt alerted when the letter halts it, then
    /// the letter kept, where its run starts, parking the stream in the
    /// same write; the position is not moved. A letter not kept leaves the
    /// run owed, handed again.
    async fn held_at_letter<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        name: &str,
        stream: &Cover,
    ) -> Result<(), StoreError> {
        alert_halt(self.halts_of(name), self.registry, port, (name, stream)).await;
        let park = Parking {
            handler: name,
            stream,
        };
        port.park_letters(None, Some(park)).await
    }

    /// Whether event handler `component`, `held` of its streams parked (its
    /// park marks), is halted (decisions 14.163, 14.165 and 14.168): from
    /// when they reach its failure setting's halt until none is parked.
    /// What a host reports as HALTED.
    pub fn halted(&self, component: &str, held: usize) -> bool {
        let setting = self.failure_setting(component);
        (self.memory).halted(component, (setting, held), self.metrics)
    }

    /// The streams event handler `component`, run inline, holds in memory
    /// at a retryable failure it did not retry (decision 14.165): no
    /// letter records them. What a host names among its held streams.
    pub fn held_in_memory(&self, component: &str) -> Vec<Cover> {
        self.memory.held_streams(component)
    }

    pub fn registry(&self) -> &'k Registry {
        self.registry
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
    /// accepted unless the stream's edition has ended, or the kernel, the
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
    /// [`KernelError::WrongAggregate`]. What a caller decides from before it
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
        let letters = CallLetters::new(self.dead_letters, None);
        let mut port = self.port(store, &letters);
        let registry = self.registry;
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

    /// `EndEdition` (edition-meta-events.md §4; decision 14.129): one
    /// `EditionEnded`, stamped at `sampled`'s instant under its id as the
    /// correlation, on every stream forked in edition `name` not yet ended,
    /// through the store's [`Editions::end_edition`]; how many it ended
    /// now. Idempotent per stream, all or retry (the owner's ruling Q5): a
    /// store failure a retry could change is retried within the call after
    /// the kernel's backoff, up to its retry cap, then answered as the
    /// store unavailable (UNAVAILABLE `ANGZARR_REASON_STORE_UNAVAILABLE`,
    /// a race lost its cause; C-1064), the caller calling again; one no
    /// retry changes (no name, an edition never forked) is answered at
    /// once. Main is never touched, nothing is removed, and no policy is
    /// called for the ending.
    pub async fn end_edition<E: Editions>(
        &self,
        store: &E,
        name: &str,
        sampled: &Sampled,
    ) -> Result<u64, KernelError> {
        let meta = angzarr_proto::v1::EventMeta {
            causation: None,
            correlation_id: Some(sampled.command_id.clone()),
            recorded_at: Some(sampled.now),
            rules_version: String::new(),
        };
        let mut retries = 0;
        loop {
            let error = match store.end_edition(name, &meta).await {
                Ok(ended) => return Ok(ended),
                Err(error) => error,
            };
            if error.recovery() != angzarr_ports::Recovery::Retry {
                return Err(KernelError::Store(error));
            }
            if retries >= self.retry.max_retries {
                return Err(KernelError::Store(unended(error)));
            }
            self.time.backoff(&self.retry.backoff, retries).await;
            retries += 1;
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
        if !retryable || tries.retries >= self.retry.max_retries {
            return Err(failure);
        }
        self.time.backoff(&self.retry.backoff, tries.retries).await;
        tries.retries += 1;
        Ok(())
    }

    /// After a shaped command was refused for the head it was shaped at
    /// (another write landed between its load and its send): once its
    /// backoff is waited out, `Ok`, under the race re-run cap; at the cap,
    /// [`KernelError::RetryCapExhausted`].
    async fn rerun(&self, stream: &Cover, tries: &mut Tries) -> Result<(), Failure<Rejected>> {
        let cap = self.retry.max_race_runs.get();
        tries.races += 1;
        if tries.races >= cap {
            return Err(Failure::Kernel(KernelError::RetryCapExhausted {
                stream: Box::new(stream.clone()),
                attempts: tries.races,
                cap,
            }));
        }
        self.time
            .backoff(&self.retry.backoff, tries.races - 1)
            .await;
        Ok(())
    }

    /// Handle one book for whatever registered aggregate's stream it names, as
    /// [`Kernel::handle`] does: for an aggregate registered as a bare
    /// `CommandHandler` ([`Registry::command_handler`]), which has no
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
        let checked = check(input, self.registry.catalog())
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
    /// fails, or outlasts the deadline ([`Kernel::sync_within`]), fails the
    /// call [`KernelError::SyncProjectionFailed`] with its decision
    /// committed; resent with the same command id, the call is a DUPLICATE
    /// whose named projectors are handed the command's events again.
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
        let checked = check(input, self.registry.catalog())
            .map_err(|m| Failure::Kernel(KernelError::Malformed(m)))?;
        let names = super::sync::named(projectors, checked.aggregate(), self.registry)
            .map_err(Failure::Kernel)?;
        let stream = checked.cover().clone();
        let mut waited = Waited::new(names, self.sync_deadline(), self.time);
        let handled = self
            .handle_checked(store, checked, sampled, Some(&mut waited))
            .await;
        // A named projector's failure is the call's answer, over any the
        // chain met, a store failure included: the spec's exception to
        // "store wins" (sync_modes.feature, C-0677: such a call fails
        // SYNC_PROJECTION_FAILED, and no mode waits for reactions). Its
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
        self.outbox_kept(store).map_err(Failure::Kernel)?;
        let letters = CallLetters::new(self.dead_letters, Some(sampled.now));
        let mut port = self.port(store, &letters);
        let handled = self
            .chain(&mut port, &letters, checked, sampled, waited)
            .await;
        lettered(handled, letters.take())
    }

    /// Refuses a call over `store` while the registry holds a process
    /// manager and the store keeps no outbox
    /// ([`KernelError::ProcessManagerWithoutOutbox`]): its outputs are
    /// written there with its events and position (decision 14.118).
    fn outbox_kept<S: Store>(&self, store: &S) -> Result<(), KernelError> {
        match (self.registry.all_managers().next(), store.outbox()) {
            (Some(manager), None) => Err(KernelError::ProcessManagerWithoutOutbox {
                process_manager: manager.name.clone(),
            }),
            _ => Ok(()),
        }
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
        let cover = identified.cover().clone();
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
                // A retry settles what its stream still owes, from each
                // policy's position, as the original would have.
                let mut settled = Ok(());
                if !events.pages.is_empty() {
                    run.queue.push_back((cover, Vec::new()));
                    settled = run.settle(port).await.map_err(downstream);
                }
                // A SIMPLE call's named projectors are handed the
                // command's own events again, and waited for again.
                let committed = Committed {
                    steps: &run.recorded.steps,
                    again: Some(&events),
                };
                let folded = self
                    .run_projectors(committed, port, letters, waited)
                    .await
                    .map_err(|failures| Failure::Projection {
                        committed: run.recorded.books,
                        failures,
                        dead_letters: Vec::new(),
                    });
                settled?;
                folded?;
                Ok(Handled::Duplicate(events, Vec::new()))
            }
            Origin::Forwarded(Forwarded::Duplicate(events)) => {
                Ok(Handled::Duplicate(events, Vec::new()))
            }
            Origin::Forwarded(Forwarded::Applied(events)) => {
                run.answered(events);
                self.finish(Handled::Applied(run.recorded), port, letters, waited)
                    .await
            }
            Origin::Wrote => {
                run.queue.push_back((cover, Vec::new()));
                let settled = run.settle(port).await.map_err(downstream);
                let recorded = run.recorded;
                // What committed is announced whether or not a later step
                // failed; the chain's failure is the call's answer.
                let folded = self
                    .finish(Handled::Applied(recorded), port, letters, waited)
                    .await;
                settled?;
                folded
            }
        }
    }

    /// Send each output a process manager's write left in the outbox
    /// unsent (a crash between the write and the send, or a send that
    /// failed), its entry cleared (decision 14.118): what a start does
    /// besides lifting the halts its letters no longer call for
    /// ([`Kernel::lift_at_restart`]; decision 14.166). It reads those entries and each one's
    /// trigger, never a stream's history, lists no stream and compares no
    /// head: what a crash left owed elsewhere (a step, a projection, a
    /// lost publish) is run when an event of its stream next arrives
    /// ([`Kernel::handle`]'s chain catches the written stream up first),
    /// or at a catch-up an operator triggers ([`Kernel::catch_up`]). What
    /// the sends write is settled as a chain settles it: the targets'
    /// policies and process managers, then the projectors over what was
    /// written. Of the failures, a store failure is answered whatever
    /// failed before it, else the first (owner's rulings, 2026-12-12).
    /// Over a store that keeps no outbox, a registry holding a process
    /// manager is refused ([`KernelError::ProcessManagerWithoutOutbox`]).
    /// Returns what the sends recorded, and the dead letters they wrote.
    pub async fn resume<S: Store>(
        &self,
        store: &S,
        sampled: &Sampled,
    ) -> Result<Recorded, Failure<Infallible>> {
        self.outbox_kept(store).map_err(Failure::Kernel)?;
        let letters = CallLetters::new(self.dead_letters, Some(sampled.now));
        let mut port = self.port(store, &letters);
        let resumed = self.resume_on(&mut port, &letters, sampled).await;
        match lettered(resumed.map(Handled::Applied), letters.take())? {
            Handled::Applied(recorded) => Ok(recorded),
            Handled::Duplicate(..) => unreachable!("a resume answers what it recorded"),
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
    /// the head the caller read (`expected`, as [`Purge::purge`] takes it),
    /// and ANNOUNCE it: the tombstone the purge appended is handed, as a
    /// committed book, to every registered projector of the stream's aggregate
    /// before this returns, as a commit's events are, so an inline read
    /// model forgets what was purged with no catch-up. Answers how many
    /// events were removed. A purge that removed none appended no
    /// tombstone and announces nothing; a refused one (a stale `expected`)
    /// changed nothing and is the call's [`Failure::Kernel`].
    ///
    /// A projector that fails on the tombstone is the call's
    /// [`Failure::Projection`], dead-lettered as a commit's is: the purge
    /// COMMITTED, and a retry of the call is a stale purge, never a repeat.
    ///
    /// [`Purge::purge`] called on a store directly is not announced to any
    /// projector: an application that folds inline purges here.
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

    /// [`Kernel::purge`] where purge is enabled: the store's purge, then
    /// its tombstone announced.
    #[cfg(feature = "purge")]
    async fn purge_as_built<S: Store + angzarr_ports::Purge>(
        &self,
        store: &S,
        stream: StreamRef<'_>,
        expected: u64,
        sampled: &Sampled,
    ) -> Result<u64, Failure<Infallible>> {
        let removed = angzarr_ports::Purge::purge(store, stream, expected)
            .await
            .map_err(|e| Failure::Kernel(KernelError::Store(e)))?;
        if removed == 0 {
            return Ok(0);
        }
        let letters = CallLetters::new(self.dead_letters, Some(sampled.now));
        let mut port = self.port(store, &letters);
        let book = EventBook {
            cover: Some(stream.to_cover()),
            snapshot: None,
            next_sequence: Some(Sequence::at(expected + 1)),
            pages: vec![tombstone::page(expected)],
        };
        let recorded = Recorded {
            books: vec![book.clone()],
            steps: vec![book],
            ..Recorded::default()
        };
        let announced = self
            .finish(Handled::Applied(recorded), &mut port, &letters, None)
            .await;
        lettered(announced, letters.take())?;
        Ok(removed)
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

    /// [`Kernel::resume`] on `port`.
    async fn resume_on<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        letters: &CallLetters<'_>,
        sampled: &Sampled,
    ) -> Result<Recorded, Failure<Infallible>> {
        let mut run = Run::new(self, sampled, letters);
        let mut failed = run.relay_owed(port).await.err();
        if let Err(met) = run.settle(port).await {
            failed = Some(keep_failure(failed, met));
        }
        failed.map_or(Ok(()), Err).map_err(downstream)?;
        let recorded = run.recorded;
        let projected = self.finish(Handled::Applied(recorded), port, letters, None);
        match projected.await? {
            Handled::Applied(recorded) => Ok(recorded),
            Handled::Duplicate(..) => unreachable!("a resume answers what it recorded"),
        }
    }

    /// Whether projector `entry`'s position on `cover`'s stream is at
    /// `end` or past it: its failure there dead-lettered and passed. A
    /// store that cannot say has it stop.
    async fn projector_past<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        entry: &ProjectorEntry,
        (cover, end): (&Cover, u64),
    ) -> bool {
        let at = self.projector_at(port, entry, cover).await;
        at.is_ok_and(|at| at >= end)
    }

    /// Run every registered projector over what was written.
    async fn finish<R, S: Store>(
        &self,
        handled: Handled,
        port: &mut StorePort<'_, S>,
        letters: &CallLetters<'_>,
        waited: Option<&mut Waited<'_>>,
    ) -> Result<Handled, Failure<R>> {
        let (steps, books) = match &handled {
            Handled::Applied(recorded) => (recorded.steps.clone(), recorded.books.clone()),
            Handled::Duplicate(..) => return Ok(handled),
        };
        let committed = Committed {
            steps: &steps,
            again: None,
        };
        self.run_projectors(committed, port, letters, waited)
            .await
            .map_err(|failures| Failure::Projection {
                committed: books,
                failures,
                dead_letters: Vec::new(),
            })?;
        Ok(handled)
    }

    /// Every registered projector over the `committed` events of its
    /// sources, in registration order, each handed each committed book
    /// whole from its position on ([`Self::project_inline`]). A projector
    /// stops at its first failure that holds a stream, the others go on.
    /// The failures, by projector, once the
    /// dead letters they raised are kept in a write of their own (a
    /// projector's step has no caller left). A failure to keep them leaves
    /// them the call's answer alone: the failed call is retried, a
    /// duplicate, which runs the projectors again. A SIMPLE call's named
    /// projectors are handed through `waited` instead ([`Self::project_named`]):
    /// their failure is in it, the call's own, and never here.
    async fn run_projectors<S: Store>(
        &self,
        committed: Committed<'_>,
        port: &mut StorePort<'_, S>,
        letters: &CallLetters<'_>,
        waited: Option<&mut Waited<'_>>,
    ) -> Result<(), Vec<(String, Report)>> {
        let failures = self.project_all(committed, port, letters, waited).await;
        if failures.is_empty() {
            return Ok(());
        }
        let _unkept = port.write_letters(None).await;
        Err(failures)
    }

    /// Every projector over `committed`: the failures, by projector, of
    /// those `waited` does not name. A named one is handed what the call
    /// committed through `waited` ([`Self::project_named`]).
    async fn project_all<S: Store>(
        &self,
        committed: Committed<'_>,
        port: &mut StorePort<'_, S>,
        letters: &CallLetters<'_>,
        mut waited: Option<&mut Waited<'_>>,
    ) -> Vec<(String, Report)> {
        let mut failures = Vec::new();
        for entry in self.registry.projectors() {
            let ours = |book: &&EventBook| {
                !book.pages.is_empty()
                    && book
                        .cover
                        .as_ref()
                        .is_some_and(|c| entry.sources.contains(&c.aggregate))
            };
            if let Some(waited) = waited.as_deref_mut().filter(|w| w.waits_for(&entry.name)) {
                let books = committed.again.into_iter().chain(committed.steps);
                let books: Vec<&EventBook> = books.filter(ours).collect();
                self.project_named(port, entry, &books, letters, waited)
                    .await;
                continue;
            }
            if self.fed {
                // The bus hands it the events, past its mark.
                continue;
            }
            if let Err(error) = self
                .project_inline(port, entry, committed.steps, letters)
                .await
            {
                failures.push((entry.name.clone(), error));
            }
        }
        failures
    }

    /// `books`, those of `entry`'s sources, through the inline projector
    /// `entry` ([`Self::project_committed`]): its first failure, which
    /// stops it unless it passed the book (SKIP, or a book that does not
    /// decode; decision 14.163), when the books after it flow at once.
    async fn project_inline<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        entry: &ProjectorEntry,
        books: &[EventBook],
        letters: &CallLetters<'_>,
    ) -> Result<(), Report> {
        let ours = |book: &&EventBook| {
            !book.pages.is_empty()
                && (book.cover.as_ref()).is_some_and(|c| entry.sources.contains(&c.aggregate))
        };
        let mut failed = None;
        for book in books.iter().filter(ours) {
            let via = &mut Via::Inline;
            let Err(error) = self
                .project_committed(port, entry, book, letters, via)
                .await
            else {
                continue;
            };
            let (Some(cover), Some(last)) = (book.cover.as_ref(), book.pages.last()) else {
                continue;
            };
            let end = last.plain_sequence() + 1;
            if !self.projector_past(port, entry, (cover, end)).await {
                return Err(failed.unwrap_or(error));
            }
            failed.get_or_insert(error);
        }
        failed.map_or(Ok(()), Err)
    }

    /// `books`, what a SIMPLE call committed (a duplicate's own events
    /// first), through the named projector `entry`, as an inline projector
    /// is handed them ([`Self::project_committed`]) but through `waited`
    /// ([`Via::Named`]): from its position, which moves past what it
    /// answered. Its first failure is the call's, and stops it.
    async fn project_named<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        entry: &ProjectorEntry,
        books: &[&EventBook],
        letters: &CallLetters<'_>,
        waited: &mut Waited<'_>,
    ) {
        for book in books {
            let mut via = Via::Named {
                waited: &mut *waited,
                kept: true,
            };
            let committed = self.project_committed(port, entry, book, letters, &mut via);
            if let Err(error) = committed.await {
                waited.fail(&entry.name, book, error);
                return;
            }
        }
    }

    /// One committed `book` through `entry`, from its position on the
    /// book's stream, as every reader of a stream is handed it (from 0
    /// with no position, at least once):
    /// a position at the book's end or past it has been handed the book
    /// (another instance did it); one short of the book's first event is
    /// first handed the events between, read from the store
    /// ([`Self::caught_up`]); then the book, its position moved past it
    /// ([`Self::hand`]). A store that cannot read the position or the
    /// events between has the book left unhanded, so nothing is handed out
    /// of stream order: it stays owed, handed from the mark by the stream's
    /// next commit or a resume ([`Via::owed`]). A projector whose stream
    /// is parked, or which is halted, is handed nothing
    /// ([`Self::projector_stopped`]): the book stays owed, and a SIMPLE
    /// call naming it fails ([`Via::stopped`]). A SIMPLE call's named
    /// projector, `via` [`Via::Named`], is handed a book at or below its
    /// position again ([`Via::again`]): the call waits on its answer.
    async fn project_committed<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        entry: &ProjectorEntry,
        book: &EventBook,
        letters: &CallLetters<'_>,
        via: &mut Via<'_, '_>,
    ) -> Result<(), Report> {
        let (Some(cover), Some(first), Some(last)) =
            (book.cover.as_ref(), book.pages.first(), book.pages.last())
        else {
            return Ok(());
        };
        let (first, end) = (first.plain_sequence(), last.plain_sequence() + 1);
        // An inline projector past the book has been handed it: nothing
        // to stop. A named one is handed it again, so is asked first.
        let inline = matches!(via, Via::Inline);
        let asks = |held: u64| held < end || !inline;
        let held = match self.projector_at(port, entry, cover).await {
            Err(Unknown::Unanswered(error)) => return self.unanswered((entry, book), &error, via),
            Err(Unknown::Store(owed)) => return via.owed((entry, book), owed),
            Ok(held) if asks(held) && self.projector_stopped(port, entry, (cover, held)).await => {
                return via.stopped(entry, book);
            }
            Ok(held) if held >= end => {
                // Typed as the call holds them, or decoded once.
                let handed = port.handed(cover, &book.pages);
                return via.again(entry, (book, handed)).await;
            }
            Ok(held) if held < first => match port.read_from(cover, held).await {
                Ok(slice) => {
                    let missed = (slice.pages.into_iter())
                        .filter(|page| page.plain_sequence() < first)
                        .collect();
                    let caught = self.caught_up(port, entry, (cover, held), missed, letters, via);
                    match caught.await {
                        Ok(next) => next,
                        Err(failure) => {
                            let failed = (book, failure);
                            return self.past_catch_up(port, entry, failed, letters, via).await;
                        }
                    }
                }
                Err(owed) => return via.owed((entry, book), owed),
            },
            Ok(held) => held,
        };
        self.hand(port, entry, (cover, held, end), book, letters, via)
            .await
    }

    /// Where projector `entry` is on `cover`'s stream: its position in the
    /// store, or, for one that keeps its own (decision 14.172), what it
    /// answers when asked, the store holding none for it.
    async fn projector_at<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        entry: &ProjectorEntry,
        cover: &Cover,
    ) -> Result<u64, Unknown> {
        match entry.handler.keeper() {
            Some(keeper) => {
                let store = port.identity().await.map_err(Unknown::Store)?;
                (super::kept::next_of(&entry.name, (keeper, store), cover).await)
                    .map_err(Unknown::Unanswered)
            }
            None => (port.position(&entry.name, cover).await).map_err(Unknown::Store),
        }
    }

    /// `book`, which `entry`, keeping its own position, did not say where
    /// it is to be handed from (`error`): handed nothing, so nothing is
    /// handed out of its order, and owed. Run inline, its stream is held in
    /// the runtime's memory, as a failure not retried is (decision 14.165),
    /// and the call is not its failure; a named one's fails the call.
    fn unanswered(
        &self,
        (entry, book): (&ProjectorEntry, &EventBook),
        error: &KernelError,
        via: &mut Via<'_, '_>,
    ) -> Result<(), Report> {
        match via {
            Via::Inline => {
                if let Some(cover) = &book.cover {
                    self.memory.hold(&entry.name, cover);
                }
                Ok(())
            }
            Via::Named { waited, .. } => Err(waited.unanswered(&entry.name, book, error)),
        }
    }

    /// `book`, behind which `entry`'s catch-up failed with `failure`:
    /// handed all the same when the catch-up's events were passed (SKIP,
    /// or events that do not decode; decision 14.163), the stream going
    /// on, else left owed behind them. The catch-up's failure, the first.
    async fn past_catch_up<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        entry: &ProjectorEntry,
        (book, failure): (&EventBook, Report),
        letters: &CallLetters<'_>,
        via: &mut Via<'_, '_>,
    ) -> Result<(), Report> {
        let (Some(cover), Some(first), Some(last)) =
            (book.cover.as_ref(), book.pages.first(), book.pages.last())
        else {
            return Err(failure);
        };
        let (first, end) = (first.plain_sequence(), last.plain_sequence() + 1);
        if self.projector_past(port, entry, (cover, first)).await {
            let _lettered = (self.hand(port, entry, (cover, first, end), book, letters, via)).await;
        }
        Err(failure)
    }

    /// Whether projector `entry`, at `held` on `cover`'s stream, is
    /// handed nothing there (decision 14.163): the stream parked by its
    /// letter, or the projector halted ([`stopped_by`]); the stream's
    /// events stay owed, handed once its letters are cleared. A store that
    /// cannot say hands it.
    async fn projector_stopped<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        entry: &ProjectorEntry,
        (cover, held): (&Cover, u64),
    ) -> bool {
        let at = (entry.name.as_str(), cover, held);
        let stopped = stopped_by(self.halts_of(&entry.name), self.registry, port, at);
        stopped.await.unwrap_or(false)
    }

    /// `pages`, read from `cover`'s stream at `entry`'s position `held`,
    /// handed to it as a catch-up hands a stream's events
    /// ([`project_request`](super::projector::project_request): each
    /// upcast, a meta-event left out but counted), its position moved past
    /// them ([`Self::hand`]). The position after them. A page that does not
    /// upcast is the projector's failure, its position left where it was.
    /// A named projector's answer to them is not the call's projection
    /// ([`Via::behind`]).
    async fn caught_up<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        entry: &ProjectorEntry,
        (cover, held): (&Cover, u64),
        pages: Vec<EventPage>,
        letters: &CallLetters<'_>,
        via: &mut Via<'_, '_>,
    ) -> Result<u64, Report> {
        let Some(last) = pages.last() else {
            return Ok(held);
        };
        let next = last.plain_sequence() + 1;
        let request =
            super::projector::project_request(self.registry.catalog(), cover, pages, next)
                .await
                .map_err(|error| Report::of(&error))?;
        let book = request.events.unwrap_or_default();
        let behind = &mut via.behind();
        self.hand(port, entry, (cover, held, next), &book, letters, behind)
            .await?;
        Ok(next)
    }

    /// `book` handed to `entry` `via` an inline run ([`Self::project_book`])
    /// or a SIMPLE call's wait ([`Waited::project`]); none when it holds
    /// no event. Then its position on `cover`'s stream moved from `held`
    /// to `next` ([`StorePort::write_mark`]) when handed, or once its failure is
    /// dead-lettered, the letter in the mark's write: a position moves only
    /// past what was handed or dead-lettered. A failure not dead-lettered
    /// (retrying off, or a named projector's, which is its caller's) leaves
    /// the position, the book owed. A dead-lettered failure moves it only
    /// as the projector's failure setting says ([`Self::projector_passes`]);
    /// held, its letter parks the stream ([`Self::held_at_letter`]). A mark the store refuses leaves the
    /// book owed below it, handed again by the stream's next commit or a
    /// resume: at least once, and no failure of the projector's.
    async fn hand<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        entry: &ProjectorEntry,
        (cover, held, next): (&Cover, u64, u64),
        book: &EventBook,
        letters: &CallLetters<'_>,
        via: &mut Via<'_, '_>,
    ) -> Result<(), Report> {
        let raised = letters.count();
        let inline = matches!(via, Via::Inline);
        // The events' typed payloads: held by the call, or decoded once.
        let typed = port.handed(cover, &book.pages);
        let handed = match (book.pages.is_empty(), via) {
            (true, _) => Ok(()),
            (false, Via::Inline) => {
                let book = (book, &typed, false);
                let projected =
                    (self.project_book(&entry.name, &*entry.handler, book, letters)).await;
                projected.map(drop)
            }
            (false, Via::Named { waited, kept }) => {
                let book = (book, typed);
                waited
                    .project(&entry.name, &*entry.handler, book, *kept)
                    .await
            }
        };
        let lettered = letters.count() > raised;
        // An inline run's hold with no letter (a retryable failure not
        // retried) is the runtime's memory (decision 14.165).
        match (&handed, inline && !lettered) {
            (Ok(()), _) => self.memory.release(&entry.name, cover),
            (Err(_), true) => self.memory.hold(&entry.name, cover),
            (Err(_), false) => {}
        }
        let passed = match &handed {
            Ok(()) => true,
            Err(failure) => lettered && self.projector_passes(&entry.name, failure),
        };
        if lettered && !passed {
            let _owed = self.held_at_letter(port, &entry.name, cover).await;
        }
        if passed && entry.handler.keeper().is_some() {
            // It committed its own position with its view (decision
            // 14.172): only the call's letters are written.
            let _owed = port
                .write_letters(Some((cover, next.saturating_sub(1))))
                .await;
        } else if passed {
            let advance = Advance {
                handler: &entry.name,
                stream: cover,
                held,
                next,
            };
            let _owed = port.write_mark(&advance).await;
        }
        handed
    }

    /// One committed `book` through the projector `handler`, named `name`,
    /// its failure by its class ([`project_once`]; decisions 14.37 and
    /// 14.41): a retryable bug is run again under [`OnRetryable`], then
    /// dead-lettered with its retry count; any other (a bug, its own
    /// ABORTED or a panic among them, or a business status, which a
    /// projector never has a right to) is dead-lettered at once. With
    /// retrying off, a retryable failure is returned and not
    /// dead-lettered, as a step's is.
    ///
    /// `resequenced` marks a replay's book below the projector's position
    /// (decision 14.168, event-receivers.md §4.1): handed with
    /// ProjectRequest.resequenced set, its answer's preview returned.
    async fn project_book(
        &self,
        name: &str,
        handler: &dyn DynProjectorHandler,
        (book, handed, resequenced): (&EventBook, &Handed, bool),
        letters: &CallLetters<'_>,
    ) -> Result<Option<angzarr_proto::Any>, Report> {
        let request = cpb::ProjectRequest {
            events: Some(book.clone()),
            resequenced,
        };
        let mut retries = 0;
        loop {
            let (error, retryable) = match project_once(name, handler, &request, handed).await {
                Ok(preview) => return Ok(preview),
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
            if self.retry.max_retries == 0 {
                return Err(Report::of(&error));
            }
            if retries >= self.retry.max_retries {
                write_at_cap(
                    letters,
                    Payload::RejectedEvents(book.clone()),
                    Component::projector(name),
                    Cause::Kernel(&error),
                    retries,
                );
                return Err(Report::of(&error));
            }
            self.time.backoff(&self.retry.backoff, retries).await;
            retries += 1;
        }
    }

    /// Step 1 for a `D` stream: the input checked, and naming a `D` stream.
    fn check<D: Aggregate>(&self, input: Input) -> Result<Checked, Failure<Rejected>> {
        let checked = check(input, self.registry.catalog())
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

/// Why a projector's position is not known: the store could not say, or
/// the projector, keeping its own (decision 14.172), did not answer.
enum Unknown {
    Store(StoreError),
    Unanswered(KernelError),
}

/// What a call's projectors are handed: each step's committed book, and,
/// for a SIMPLE call's named projectors only, a duplicate's own events
/// first (`again`), which they project again.
#[derive(Clone, Copy)]
struct Committed<'c> {
    steps: &'c [EventBook],
    again: Option<&'c EventBook>,
}

/// How a projector is handed a book, through the one hand and mark
/// ([`Kernel::hand`]): run inline, its failure retried and dead-lettered;
/// or as a SIMPLE call's named projector, through the call's wait, its
/// failure the call's.
enum Via<'v, 'w> {
    Inline,
    /// Through `waited` ([`Waited::project`]), its answer the call's
    /// projection when `kept` (a book the call committed, not a
    /// catch-up's).
    Named {
        waited: &'v mut Waited<'w>,
        kept: bool,
    },
}

impl<'w> Via<'_, 'w> {
    /// This way of handing, for the events between a projector's position
    /// and a book: a named projector's answer to them is not kept.
    fn behind(&mut self) -> Via<'_, 'w> {
        match self {
            Via::Inline => Via::Inline,
            Via::Named { waited, .. } => Via::Named {
                waited,
                kept: false,
            },
        }
    }

    /// `book`, which a store could not say `entry`'s position for, or
    /// read the events below, left owed so nothing is handed out of
    /// stream order: an inline projector's is no failure (the stream's
    /// next commit or a resume hands it); a named one's fails the call,
    /// which waits on a projector that was handed nothing, the store's
    /// failure answered whatever failed before it ([`Waited::unread`]).
    fn owed(
        &mut self,
        (entry, book): (&ProjectorEntry, &EventBook),
        error: StoreError,
    ) -> Result<(), Report> {
        match self {
            Via::Inline => Ok(()),
            Via::Named { waited, .. } => Err(waited.unread(&entry.name, book, error)),
        }
    }

    /// `book`, which `entry` is handed nothing of, its stream parked or
    /// itself halted (decision 14.163): an inline projector's stays owed,
    /// no failure; a named one's fails the call, which cannot answer that
    /// projection and gives no partial answer ([`Waited::stopped`]).
    fn stopped(&mut self, entry: &ProjectorEntry, book: &EventBook) -> Result<(), Report> {
        match self {
            Via::Inline => Ok(()),
            Via::Named { waited, .. } => Err(waited.stopped(&entry.name, book)),
        }
    }

    /// A book at or below the projector's position: an inline projector
    /// was handed it (by another instance) and is not handed it again; a
    /// named one is, unmarked, as the call waits on its answer (a resend's
    /// DUPLICATE among them), its payloads in memory as `handed` holds
    /// them.
    async fn again(
        &mut self,
        entry: &ProjectorEntry,
        (book, handed): (&EventBook, Handed),
    ) -> Result<(), Report> {
        match self {
            Via::Inline => Ok(()),
            Via::Named { waited, kept } => {
                let book = (book, handed);
                waited
                    .project(&entry.name, &*entry.handler, book, *kept)
                    .await
            }
        }
    }
}

/// Whether `failure` is the kernel's answer to a command whose expected
/// sequence was not the head (ABORTED `EXPECTED_SEQUENCE_MISMATCH`).
fn is_mismatch(failure: &Failure<Rejected>) -> bool {
    matches!(
        failure,
        Failure::Kernel(KernelError::Router(coded))
            if coded.code == angzarr_proto::v1::AngzarrReason::ExpectedSequenceMismatch.as_str_name()
    )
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

/// `handled`, answering `letters`, the dead letters the call wrote: in
/// what it recorded or its duplicate, or its failure further down the chain
/// or at a projector. A command that failed itself ([`Failure::Rejected`],
/// [`Failure::Kernel`]) answers none: its own are its caller's, never kept,
/// but for a dead-lettered fact's, which the store keeps.
fn lettered<R>(
    handled: Result<Handled, Failure<R>>,
    letters: Vec<DeadLetter>,
) -> Result<Handled, Failure<R>> {
    match handled {
        Ok(Handled::Applied(mut recorded)) => {
            recorded.dead_letters = letters;
            Ok(Handled::Applied(recorded))
        }
        Ok(Handled::Duplicate(events, _)) => Ok(Handled::Duplicate(events, letters)),
        Err(Failure::Downstream(mut downstream)) => {
            downstream.dead_letters = letters;
            Err(Failure::Downstream(downstream))
        }
        Err(Failure::Projection {
            committed,
            failures,
            ..
        }) => Err(Failure::Projection {
            committed,
            failures,
            dead_letters: letters,
        }),
        failed @ Err(Failure::Rejected(_) | Failure::Kernel(_)) => failed,
    }
}

/// The path to a failing step, and why it failed.
type Failed = (Vec<Step>, StepError);

/// Of `kept`, the failure a step or a call met first (none yet), and
/// `met`, met after it, the one it answers: a store failure wins over any
/// other, whatever failed before it (owner's rulings, 2026-12-12, "store
/// wins everywhere"); else the first stands. What every walk over a step's
/// outputs or over owed outbox entries answers, and a step whose dead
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
    registry: &'k Registry,
    sampled: &'k Sampled,
    /// The call's dead letters, the log's lines among them.
    letters: &'k CallLetters<'k>,
    /// The application's failure setting, and each handler's own.
    failure: FailureSetting,
    failures: &'k HandlerFailures,
    /// What the runtime holds of its handlers' failures in memory.
    memory: Arc<RuntimeMemory>,
    /// The streams to settle, and the path to each: each settled from
    /// each of its policies' positions on.
    queue: VecDeque<(Cover, Vec<Step>)>,
    recorded: Recorded,
    /// How a step's retryable failure is retried, and the timer.
    retry: OnRetryable,
    time: &'k dyn Time,
    /// Which of the snapshots the steps' states offer are written.
    snapshots: &'k SnapshotPolicy,
    /// The longest window a stale command is judged on.
    window_cap: u64,
    /// What each decision measures.
    metrics: &'k dyn Metrics,
    /// The letter the run re-delivers past, in a replay's run.
    replaying: Option<Replaying>,
    /// Who handed the step: a failure follows its setting only when
    /// served ([`Driver`](super::driver::Driver)).
    driver: super::driver::Driver,
    /// The registry's receivers are the bus's ([`Kernel::fed_by_bus`]):
    /// the run settles nothing of them.
    fed: bool,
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
        Failure::Kernel(KernelError::Store(
            StoreError::Conflict { .. } | StoreError::Lost { .. },
        )) => None,
        Failure::Kernel(KernelError::Store(error))
            if error.recovery() == super::Recovery::Retry =>
        {
            Some(Class::BugRetryable)
        }
        Failure::Kernel(KernelError::Router(error)) => Some(class(error.grpc as i32)),
        _ => None,
    }
}

/// The store's refusal, when `failure` is a write lost to another write to
/// the same stream (the store's conflict: it landed between the step's
/// load and its write): run again on the new head, for any caller (optimistic
/// concurrency, per stream only; docs/design/pipeline.md §4).
fn raced(failure: &Failure<Rejected>) -> Option<&StoreError> {
    match failure {
        Failure::Kernel(KernelError::Store(refused @ StoreError::Conflict { .. })) => Some(refused),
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
/// classed (decisions 14.37 and 14.41), inline ([`Kernel::project_book`])
/// and on a bus ([`Kernel::project_served`]) alike: dispatched through
/// [`guarded_dispatch`](super::sync::guarded_dispatch), so a panic is its
/// [`ProjectorPanicked`](super::ProjectorPanicked) and its own ABORTED its
/// bug ([`route::from_handler`]), only a retryable bug
/// ([`Class::BugRetryable`]) may be run again. Its answer's preview, or
/// the failure and whether it may be run again.
pub(crate) async fn project_once(
    name: &str,
    handler: &dyn DynProjectorHandler,
    request: &cpb::ProjectRequest,
    handed: &Handed,
) -> Result<Option<angzarr_proto::Any>, (angzarr_router::error::CodedError, bool)> {
    let dispatched = super::sync::guarded_dispatch(name, handler, request, handed.clone());
    let error = match dispatched.await {
        Ok(answer) => return Ok(answer.preview),
        Err(error) => error,
    };
    let retryable = class(error.grpc as i32) == Class::BugRetryable;
    Err((error, retryable))
}

/// Whether `page` is owed by a policy at one of `positions` on a stream
/// whose own fork is at `fork` (0 on main): at or past the position, and
/// never below the fork, which is the parent's timeline (decision 14.107).
fn owed_by(page: &EventPage, positions: &[u64], fork: u64) -> bool {
    (positions.iter()).any(|held| page.plain_sequence() >= (*held).max(fork))
}

/// `error`, the store's last retryable failure ending an edition, as
/// EndEdition answers it at the retry cap: some stream could not be ended
/// within the call, so the store unavailable, whatever the failure was
/// (edition-meta-events.md §4 and §5: UNAVAILABLE
/// `ANGZARR_REASON_STORE_UNAVAILABLE`, call again), a race lost (the
/// store's conflict, a moved position) its `cause`.
fn unended(error: StoreError) -> StoreError {
    match error {
        StoreError::Unavailable { .. } | StoreError::Lost { .. } | StoreError::Damaged { .. } => {
            error
        }
        lost => StoreError::transient(angzarr_ports::Cause::new(lost.code(), lost.args())),
    }
}

/// Whether `failure` is a step given up at a cap, dead-lettered already:
/// its policy's position does what a bug's does.
fn given_up(failure: &Failure<Rejected>) -> bool {
    matches!(
        failure,
        Failure::Kernel(KernelError::RetryCapExhausted { .. })
    )
}

/// Whose outbox entries a relay sends ([`Run::relay_owed_of`]): a policy
/// a bus serves, or a process manager, the registry's or a bus's.
#[derive(Clone, Copy)]
pub(crate) enum OutboxOwner<'e> {
    Policy(&'e PolicyEntry),
    Manager(&'e ProcessManagerEntry),
}

impl<'e> OutboxOwner<'e> {
    /// Its name, its entries' origin.
    fn name(self) -> &'e str {
        match self {
            OutboxOwner::Policy(policy) => policy.name(),
            OutboxOwner::Manager(manager) => &manager.name,
        }
    }

    /// Its kind, as its dead letters name it.
    fn component(self) -> Component<'e> {
        match self {
            OutboxOwner::Policy(policy) => Component::policy(policy.name()),
            OutboxOwner::Manager(manager) => manager.component(),
        }
    }
}

/// What came of an event handler's output whose step failed, neither
/// landed, settled by its dead letter, nor refused with a typed refusal
/// ([`Run::unlanded`]).
pub(super) enum Unlanded {
    /// The sender's own failure: an output its destination rejects as the
    /// sender's ([`senders_own`]: malformed, of no type a handler takes,
    /// not on its stream), its trigger dead-lettered from the sender. It
    /// follows the sender's failure setting ([`OnHandlerFailure`]).
    SendersBug(StepError),
    /// The sender's fact its destination cannot decode, its trigger
    /// dead-lettered from the sender: done, and moved past whatever the
    /// setting says, since bad parsing fails the same on every run
    /// (decision 14.163).
    Unparsed(StepError),
    /// Done: the destination's failure (its bug, dead-lettered, or a
    /// failure given up at its cap), which moves the sender past whatever
    /// its setting says (decision 14.163).
    Done(StepError),
    /// To send again: a fact not recorded (decision 14.120), or a failure
    /// the kernel would run again.
    Held(StepError),
}

impl Unlanded {
    /// A relayed output's: whether its outbox entry is done (the sender's
    /// bad fact and the destination's bug alike), and its failure.
    pub(super) fn entry(self) -> (bool, Option<StepError>) {
        match self {
            Unlanded::SendersBug(error) | Unlanded::Unparsed(error) | Unlanded::Done(error) => {
                (true, Some(error))
            }
            Unlanded::Held(error) => (false, Some(error)),
        }
    }
}

/// How far a policy step's failed output moves the policy's position past
/// its trigger. Ordered: a reaction's outputs together move it as far as
/// the least of their failures does ([`Run::deliver`]).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
enum Moves {
    /// Not at all: a failure the kernel would run again.
    Held,
    /// As the failure setting says ([`OnHandlerFailure`]): the handler's
    /// own failure, dead-lettered.
    BySetting,
    /// Past, whatever the setting says: what cannot be parsed (a fact its
    /// destination cannot decode, or a handler's own input), which fails
    /// the same on every run, and a destination's failure, which is not
    /// the sender's (decision 14.163).
    Past,
}

/// What a step came to.
enum Stepped {
    /// Its events are on this stream: it wrote them, or found them there
    /// already (a duplicate: they landed before, and the stream may still
    /// owe their readers). Either way the stream is settled.
    Wrote(Cover),
    /// It has no event: a decision with none, a remote target's step, or a
    /// fact its destination dead-lettered.
    Nothing,
}

impl<'k> Run<'k> {
    fn new(kernel: &Kernel<'k>, sampled: &'k Sampled, letters: &'k CallLetters<'k>) -> Run<'k> {
        Run {
            registry: kernel.registry,
            sampled,
            letters,
            failure: kernel.failure,
            failures: kernel.failures,
            memory: Arc::clone(&kernel.memory),
            queue: VecDeque::new(),
            recorded: Recorded::default(),
            retry: kernel.retry,
            time: kernel.time,
            snapshots: kernel.snapshots,
            window_cap: kernel.window_cap,
            metrics: kernel.metrics,
            replaying: kernel.replaying.clone(),
            driver: super::driver::Driver::Served,
            fed: kernel.fed,
        }
    }

    /// The run of a step `driver` handed: driven, nothing in it is
    /// retried, and a failure moves no position (see [`super::driver`]).
    pub(super) fn driven_by(mut self, driver: super::driver::Driver) -> Run<'k> {
        self.driver = driver;
        if !driver.retries() {
            self.retry.max_retries = 0;
        }
        self
    }

    /// The failure setting event handler `handler` follows: its own, or
    /// the application's.
    fn failure_of(&self, handler: &str) -> FailureSetting {
        self.failures.of(handler).unwrap_or(self.failure)
    }

    /// Keep in memory what `handler`'s step on `source` came to (decision
    /// 14.165): `ran`, whatever it held there is released; failed with no
    /// letter raised since `raised` (a retryable failure not retried, a
    /// store failure), its position stays with no letter to say so, and the
    /// stream is held in memory until a later step lands.
    fn remember(&self, handler: &str, source: &Cover, ran: bool, raised: usize) {
        match ran {
            true => self.memory.release(handler, source),
            false if self.letters.count() == raised => self.memory.hold(handler, source),
            false => {}
        }
    }

    /// What halts `handler`: its setting, and the runtime's memory of it.
    fn halts(&self, handler: &str) -> Halts<'_> {
        Halts {
            setting: self.failure_of(handler),
            memory: &self.memory,
            metrics: self.metrics,
            replaying: self.replaying.as_ref(),
        }
    }

    /// [`decide`], measured: the input's causation depth for the aggregate
    /// taking it (rule A21: no chain is capped, a runaway shows here), and
    /// its refusal per command and refusal type (rule A13: a refusal is an
    /// OK answer, so no status metric shows it). Only a decision this
    /// kernel makes is measured; a forwarded input is its coordinator's.
    async fn decided(&self, contextual: &Contextual) -> Result<Decided, Failure<Rejected>> {
        let input = &contextual.command;
        self.metrics
            .causation_depth(input.aggregate(), input.depth());
        let decided = decide(contextual, self.sampled, self.registry, self.letters).await;
        if let Err(Failure::Rejected(rejected)) = &decided {
            let command_type = super::payload::type_name(&contextual.current.type_url);
            let refusal_type = super::payload::type_name(&rejected.refusal_object().type_url);
            self.metrics.refused(command_type, refusal_type);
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
    /// whether or not retrying is on.
    fn retryable(failure: &Failure<Rejected>, caller: Caller) -> bool {
        match failure_class(failure) {
            Some(Class::BugRetryable) => true,
            Some(Class::BusinessImmediate) => caller == Caller::Kernel,
            _ => false,
        }
    }

    /// `command`'s step, its write `refused` for a race lost, after
    /// `tries`: run again (`Ok(true)`) once its backoff is waited out, under
    /// the race re-run cap; at the cap given up,
    /// [`KernelError::RetryCapExhausted`] (`Err`), dead-lettered when no
    /// caller is left. Either way the refusal is logged
    /// ([`log::contention`]), the aggregate named as the component that
    /// lost.
    async fn race_lost(
        &mut self,
        refused: &StoreError,
        caller: Caller,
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
            if Self::callerless(caller, command) {
                dead_letter::write_command(
                    self.letters,
                    self.registry.catalog(),
                    command,
                    &given_up,
                );
            }
            return Err(Failure::Kernel(given_up));
        }
        log::contention(command.aggregate(), refused, log::Lost::Rerun);
        self.time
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
    /// At either cap, a policy's command, which has no caller left, is
    /// dead-lettered with its retries. A command its caller is waiting for
    /// is not: the caller is answered, and holds it (owner ruling,
    /// 2026-10-31; decision 14.85). A fact is not (decision 14.120): its
    /// sender is answered, and retries; but a policy's fact its
    /// destination's own bug fails ([`Run::parked`]) is retried as a
    /// retryable failure is and parked at the cap (decision 14.147).
    async fn again(
        &mut self,
        failure: &Failure<Rejected>,
        caller: Caller,
        tries: &mut Tries,
        command: &Identified,
    ) -> Result<bool, Failure<Rejected>> {
        if let Some(refused) = raced(failure) {
            return self.race_lost(refused, caller, tries, command).await;
        }
        let parked = Self::parked(failure, caller, command);
        if !parked && !self.retried(failure, caller) {
            return Ok(false);
        }
        if tries.retries >= self.retry.max_retries {
            // Only a kernel error is retried ([`failure_class`]).
            let error = match failure {
                Failure::Kernel(error) => Some(error),
                _ => None,
            };
            if let (true, Some(error)) = (parked, error) {
                self.park(command, error, tries.retries);
                return Ok(false);
            }
            let payload = dead_letter::rejected(command);
            if let (true, Some(error), Some(payload)) =
                (Self::callerless(caller, command), error, payload)
            {
                write_at_cap(
                    self.letters,
                    payload,
                    Component::aggregate(self.registry.catalog(), command.aggregate()),
                    Cause::Kernel(error),
                    tries.retries,
                );
            }
            return Ok(false);
        }
        self.time.backoff(&self.retry.backoff, tries.retries).await;
        tries.retries += 1;
        Ok(true)
    }

    /// Whether `failure` of `command` is a policy's well-formed fact its
    /// destination cannot record because of its own bug (decision 14.147):
    /// a fatal bug status ([`Class::BugFatal`]) under any key but the
    /// fact's own badness ([`bad_output`]). Retried under the retry policy,
    /// then parked ([`Run::park`]) and its sender moves on.
    fn parked(failure: &Failure<Rejected>, caller: Caller, command: &Identified) -> bool {
        caller == Caller::Kernel
            && command.arm() == Arm::Fact
            && failure_class(failure) == Some(Class::BugFatal)
            && !is_senders_failure(failure)
    }

    /// Park `fact`, given up on at the retry cap for its destination's own
    /// `error`: dead-lettered as rejected_fact, as it was sent, at the
    /// destination aggregate, whose bug it is, with its `retries`
    /// (decision 14.147; dead-letters.md §2).
    fn park(&self, fact: &Identified, error: &KernelError, retries: u32) {
        let Input::Fact(book) = fact.to_input() else {
            return;
        };
        write_at_cap(
            self.letters,
            Payload::RejectedFact(book),
            Component::aggregate(self.registry.catalog(), fact.aggregate()),
            Cause::Kernel(error),
            retries,
        );
    }

    /// Whether `command`, given up on at a cap, has no caller left to hold
    /// it: a policy's command (whose caller is the kernel). A command its
    /// caller waits for is the caller's, and a fact is never dead-lettered
    /// (decision 14.120).
    fn callerless(caller: Caller, command: &Identified) -> bool {
        caller == Caller::Kernel && command.arm() == Arm::Command
    }

    /// The originating command's step: load then deduplicate, then
    /// dispatch through the router and write its events, alone.
    async fn origin<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        identified: Identified,
    ) -> Result<Origin, Failure<Rejected>> {
        if let Some(Target::Remote(remote)) = self.registry.target(identified.aggregate()) {
            let forwarded = forward(remote, &identified, self.letters).await?;
            return Ok(Origin::Forwarded(forwarded));
        }
        let cover = identified.cover().clone();
        let novel = match deduplicate(port, self.registry, identified).await? {
            Deduplicated::Duplicate { events } => return Ok(Origin::Duplicate(*events)),
            Deduplicated::Novel(novel) => novel,
        };
        let contextual = load(port, *novel, self.registry, self.window_cap).await?;
        let head = contextual.head();
        let decided = self.decided(&contextual).await?;
        let (pages, history) = (decided.pages, decided.history);
        if !pages.is_empty() {
            port.typing(&decided.typed);
            port.write(&cover, head, &pages, &[])
                .await
                .map_err(|e| Failure::Kernel(KernelError::Store(e)))?;
            let since = contextual.snapshot_sequence();
            write_snapshot(port, &cover, decided.snapshot, since, self.snapshots).await;
        }
        self.recorded
            .keep(&cover, contextual.into_history(history, &pages));
        self.record(cover, head, pages);
        Ok(Origin::Wrote)
    }

    /// Settle every queued stream, in order: each runs its policies, then
    /// its process managers, on every event they have yet to handle; a
    /// stream a step writes to is queued in its turn.
    async fn settle<S: Store>(&mut self, port: &mut StorePort<'_, S>) -> Result<(), Failed> {
        if self.fed {
            // Every receiver is the bus's: what the steps wrote reaches
            // them through it.
            self.queue.clear();
            return Ok(());
        }
        while let Some((source, path)) = self.queue.pop_front() {
            self.settle_stream(port, &source, &path, None).await?;
            self.settle_managers(port, &source, &path, None).await?;
        }
        Ok(())
    }

    /// Run `source`'s policies on its events, each event in order, each
    /// policy in registration order, each policy on every event from its
    /// own position on: in stream order (policies.md §1), so a position
    /// never moves past an event its policy has not settled, whichever
    /// step's write set the stream off. A policy whose position is past an
    /// event has handled it. Every stream is settled, an edition's as main's: the
    /// policies of its source aggregate react in the edition (decision
    /// 14.107), from its fork on, never to the parent's events below it. A framework meta-event (an edition's fork) is never a
    /// trigger: no policy is called for it (decision 14.106), nor for a
    /// tombstone, whose position moves past it alone
    /// ([`Run::pass_tombstone`]). Only an event
    /// a policy is handed is upcast ([`Run::parts`]), one stored event at a
    /// time: the parent's below an edition's fork, read with it, never is.
    /// A failure dead-lettered and passed lets the run go on at once; one
    /// that holds the position ends it ([`Run::went_on`]). `only`, when
    /// set, names the one policy run (a catch-up of it,
    /// [`Kernel::catch_up`]); the others are left as they are.
    pub(super) async fn settle_stream<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        source: &Cover,
        path: &[Step],
        only: Option<&str>,
    ) -> Result<(), Failed> {
        let registry = self.registry;
        let policies: Vec<_> = (registry.policies(&source.aggregate))
            .filter(|policy| only.is_none_or(|name| policy.name() == name))
            .collect();
        if policies.is_empty() {
            return Ok(());
        }
        let store = |e| (path.to_vec(), StepError::Kernel(KernelError::Store(e)));
        let mut positions = Vec::with_capacity(policies.len());
        for policy in &policies {
            positions.push(port.position(policy.name(), source).await.map_err(store)?);
        }
        // A policy parked on this stream, or halted, is handed nothing:
        // its stream waits behind the letter holding it (decision 14.163).
        let mut stopped = Vec::with_capacity(policies.len());
        for (k, policy) in policies.iter().enumerate() {
            let stops = self.stopped(port, policy.name(), source, positions[k]);
            stopped.push(stops.await.map_err(store)?);
        }
        let owed = positions.iter().copied().min().unwrap_or_default();
        let slice = port.read_from(source, owed).await.map_err(store)?;
        let mut failed = None;
        // An edition's run starts at its fork: below it is its parent's
        // timeline, settled there. Its own fork is the highest read (a
        // stream forked from an edition reads its ancestors' below it).
        // The positions stay as read: each mark is conditional on them.
        let fork = (slice.pages.iter().filter(|p| angzarr_ports::is_fork(p)))
            .map(EventPage::plain_sequence)
            .max()
            .unwrap_or_default();
        for page in &slice.pages {
            if tombstone::is(page) {
                for k in (0..policies.len()).filter(|k| !stopped[*k]) {
                    let at = (source, page, fork);
                    let name = policies[k].name();
                    positions[k] = Self::pass_tombstone(port, name, at, positions[k]).await?;
                }
                continue;
            }
            if angzarr_router::page_event(page).is_none() || !owed_by(page, &positions, fork) {
                continue;
            }
            let parts = self.parts(source, page, path).await?;
            for (k, policy) in policies.iter().enumerate() {
                if stopped[k] || !owed_by(page, &positions[k..=k], fork) {
                    continue;
                }
                let trigger = (positions[k], parts.as_slice());
                let raised = self.letters.count();
                let ran = self.run_policy(port, policy, source, trigger, path).await;
                self.remember(policy.name(), source, ran.is_ok(), raised);
                let at = (policy.name(), source, page, self.letters.count() > raised);
                // Settled: its mark moved the position past the trigger.
                positions[k] = self.went_on(port, at, ran, &mut failed).await?;
            }
        }
        failed.map_or(Ok(()), Err)
    }

    /// `handler`'s position past the tombstone `page` of `source`, if it
    /// is owed it: a tombstone is no event a policy is called for, so its
    /// position moves past it alone (as the bus moves a served policy's),
    /// whether or not an event follows it. Returns the position after.
    async fn pass_tombstone<S: Store>(
        port: &mut StorePort<'_, S>,
        handler: &str,
        (source, page, fork): (&Cover, &EventPage, u64),
        held: u64,
    ) -> Result<u64, Failed> {
        if !owed_by(page, &[held], fork) {
            return Ok(held);
        }
        let next = page.plain_sequence() + 1;
        let advance = Advance {
            handler,
            stream: source,
            held,
            next,
        };
        let store = |e| (Vec::new(), StepError::Kernel(KernelError::Store(e)));
        port.pass(&advance).await.map_err(store)?;
        Ok(next)
    }

    /// Where `handler`'s run over `source` goes after its step on `page`
    /// came to `ran`: the position after the page when it landed, or when
    /// it failed, was dead-lettered (`lettered`) and its position moved
    /// past the page anyway (SKIP, or an input that does not parse: the
    /// stream flows at once, decision 14.163), the failure kept in `failed`
    /// for the call's answer (a store's over another, [`keep_failure`]). A
    /// failure no letter records (a store's, a retryable one held) or one
    /// that holds the position stops the run: the kept failure, or this
    /// one.
    pub(super) async fn went_on<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        (handler, source, page, lettered): (&str, &Cover, &EventPage, bool),
        ran: Result<(), Failed>,
        failed: &mut Option<Failed>,
    ) -> Result<u64, Failed> {
        let next = page.plain_sequence() + 1;
        let Err(failure) = ran else {
            return Ok(next);
        };
        let kept = keep_failure(failed.take(), failure);
        if !lettered {
            return Err(kept);
        }
        match port.position(handler, source).await {
            Ok(at) if at >= next => {
                *failed = Some(kept);
                Ok(at)
            }
            _ => Err(kept),
        }
    }

    /// Whether event handler `handler`, at `position` on `stream`, is handed
    /// nothing there (decision 14.163): its stream parked, its park mark
    /// naming a letter ([`StorePort::parked`]; decision 14.168), whatever
    /// its setting now; or, under PARK and HALT, the handler halted, from
    /// when the streams it has parked reach its failure setting's halt
    /// until none is ([`RuntimeMemory`]; decision 14.165).
    pub(super) async fn stopped<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        handler: &str,
        stream: &Cover,
        position: u64,
    ) -> Result<bool, StoreError> {
        let at = (handler, stream, position);
        stopped_by(self.halts(handler), self.registry, port, at).await
    }

    /// `page` of `source` as its aggregate's upcaster has it now: the
    /// event, or its split's parts (decision 14.123); as stored when the
    /// aggregate has no upcaster.
    async fn parts(
        &self,
        source: &Cover,
        page: &EventPage,
        path: &[Step],
    ) -> Result<Vec<EventPage>, Failed> {
        (self.registry.catalog())
            .upcast_pages(&source.aggregate, vec![page.clone()])
            .await
            .map_err(|error| {
                let error = KernelError::Upcast {
                    stream: Box::new(source.clone()),
                    error,
                };
                (path.to_vec(), StepError::Kernel(error))
            })
    }

    /// One policy on one stored event of `source` (`parts`, upcast: the
    /// event, or its split's parts), through its angzarr-router
    /// `PolicyComponent`, called once for the one stored event (decision
    /// 46, Q3; a split's parts in one book, decision 14.123): each command
    /// or fact it answers a step of its own, its position written after
    /// the last (or alone, when no step writes it), then the dead letters
    /// the step raised kept: a store failure keeping them is the step's
    /// answer over its own failure ([`keep_failure`]), a lost letter never
    /// hidden behind the failure it records. `held` is the policy's
    /// position as its run holds it, which its mark is conditional on
    /// ([`Advance`]).
    async fn run_policy<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        policy: &PolicyEntry,
        source: &Cover,
        (held, parts): (u64, &[EventPage]),
        path: &[Step],
    ) -> Result<(), Failed> {
        let ran = self.react(port, policy, source, (held, parts), path).await;
        let at = parts.first().map_or(0, EventPage::plain_sequence);
        let kept = port.write_letters(Some((source, at))).await;
        match kept {
            Ok(()) => ran,
            Err(e) => {
                let unkept = (path.to_vec(), StepError::Kernel(KernelError::Store(e)));
                Err(keep_failure(ran.err(), unkept))
            }
        }
    }

    /// [`Run::run_policy`]'s step itself. The kernel's refusal of the
    /// policy's answer ([`check_outputs`]: a malformed or undeclared
    /// output), the policy's own error ([`StepError::PolicyFailed`]) and a
    /// handler's bug in one of its steps are the policy's bugs,
    /// dead-lettered by their code and args, and the position follows the
    /// failure setting ([`Run::past_bug`]; a fact its destination cannot
    /// decode, and a destination's failure, move it past whatever that
    /// says); a fact its destination dead-lettered is its step done; a command refused with a typed refusal goes to the
    /// policy's ReactToRefusal ([`Run::refusal_step`]); one the framework
    /// refuses is dead-lettered, never translated, and a destination's own
    /// ABORTED is its bug ([`route::from_handler`]). Every output is dispatched,
    /// whatever came of those before it (policies.md §5): the step answers
    /// a store failure whatever failed before it, else the first failure
    /// ([`keep_failure`]), and its position moves past the trigger as far
    /// as every output's failure moves it ([`Run::output`]).
    async fn react<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        policy: &PolicyEntry,
        source: &Cover,
        (held, parts): (u64, &[EventPage]),
        path: &[Step],
    ) -> Result<(), Failed> {
        let position = [Advance {
            handler: policy.name(),
            stream: source,
            held,
            next: parts.first().map_or(0, EventPage::plain_sequence) + 1,
        }];
        let event = EventBook {
            cover: Some(source.clone()),
            pages: parts.to_vec(),
            ..EventBook::default()
        };
        self.react_at(port, policy, &event, &position, path).await
    }

    /// [`Run::react`]'s step on `event`, `position` written as it says:
    /// the policy's mark past the trigger, or none for a replay of a
    /// trigger its position is already past (docs/design/dlq-admin.md §4).
    pub(super) async fn react_at<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        policy: &PolicyEntry,
        event: &EventBook,
        position: &[Advance<'_>],
        path: &[Step],
    ) -> Result<(), Failed> {
        let orders = self
            .orders(port, policy, event, position)
            .await
            .map_err(|error| (path.to_vec(), error))?;
        self.deliver(port, (policy, event), orders, position, path)
            .await
            .map_err(|(failed, _)| failed)
    }

    /// `orders`, `policy`'s outputs for `event` (React's, or its refusal
    /// callback's), each a step of its own ([`Run::output`]), dispatched
    /// whatever came of those before it (policies.md §5); `position`
    /// written with the last, or alone when there is none. A store failure
    /// whatever failed before it, else the first failure
    /// ([`keep_failure`]), and how far the failures move the position past
    /// the trigger ([`Moves`]): as far as the least of them does.
    pub(super) async fn deliver<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        (policy, event): (&PolicyEntry, &EventBook),
        orders: Vec<Order>,
        position: &[Advance<'_>],
        path: &[Step],
    ) -> Result<(), (Failed, Moves)> {
        if orders.is_empty() {
            let written = port.write_positions(position).await;
            let store = |e| {
                (
                    (path.to_vec(), StepError::Kernel(KernelError::Store(e))),
                    Moves::Held,
                )
            };
            return written.map_err(store);
        }
        let last = orders.len() - 1;
        // The failure answered (`keep_failure`), at which output the
        // first failed, and how far every failure so far moves the
        // position past the trigger.
        let mut failed: Option<Failed> = None;
        let mut first = None;
        let mut moves = Moves::Past;
        for (index, order) in orders.iter().enumerate() {
            let mut path = path.to_vec();
            path.push(Step {
                stream: order.cover().clone(),
                cause: order.trigger().clone(),
            });
            // The position follows the last output's write, unless an
            // output before it failed: then it is decided once every
            // output is dispatched.
            let positions: &[Advance<'_>] = match index == last && first.is_none() {
                true => position,
                false => &[],
            };
            let output = (policy, event, order);
            let stepped = Box::pin(self.output(port, output, positions, &path)).await;
            if let Err((error, moved)) = stepped {
                moves = moves.min(moved);
                first.get_or_insert(index);
                failed = Some(keep_failure(failed, (path, error)));
            }
        }
        let (Some(first), Some((path, error))) = (first, failed) else {
            return Ok(());
        };
        if first < last {
            self.moved(port, position, moves)
                .await
                .map_err(|e| ((path.clone(), e), Moves::Held))?;
        }
        Err(((path, error), moves))
    }

    /// One output of a reaction (`order`, of `policy`'s answer to `event`)
    /// as a step of its own, at `path`, `positions` written after it, each
    /// output dispatched on its own (policies.md §5). Its failure, and how
    /// far that failure moves the position past the trigger ([`Moves`]):
    /// a fact its destination cannot decode, and the destination's own
    /// failure (its bug dead-lettered, or a failure given up at its cap,
    /// [`Run::unlanded`]), past it whatever the failure setting says; an
    /// output its destination rejects as the policy's own, and a malformed
    /// output (a refusal callback's: React's are checked whole,
    /// [`Run::orders`]), as the setting says ([`Run::past_bug`]); a
    /// failure the kernel would run again (a fact not recorded among them:
    /// decision 14.120) holds it.
    async fn output<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        (policy, event, order): (&PolicyEntry, &EventBook, &Order),
        positions: &[Advance<'_>],
        path: &[Step],
    ) -> Result<(), (StepError, Moves)> {
        let checked = match order.check_logged(self.registry.catalog(), self.letters, event) {
            Ok(checked) => checked,
            Err(m) => {
                let error = StepError::Kernel(KernelError::Malformed(m));
                self.past_bug(port, positions)
                    .await
                    .map_err(|e| (e, Moves::Held))?;
                return Err((error, Moves::BySetting));
            }
        };
        let sender = (Component::policy(policy.name()), event);
        let (error, moves) = match self.sent(port, sender, checked, positions, path).await {
            Ok(None) => return Ok(()),
            // A typed refusal goes to the policy's ReactToRefusal.
            Err((rejected, delivered)) => {
                let refused = (&rejected, &delivered);
                return self
                    .refusal_step(port, (policy, event), refused, positions, path)
                    .await;
            }
            Ok(Some(Unlanded::Held(error))) => return Err((error, Moves::Held)),
            Ok(Some(Unlanded::SendersBug(error))) => (error, Moves::BySetting),
            Ok(Some(Unlanded::Unparsed(error) | Unlanded::Done(error))) => (error, Moves::Past),
        };
        self.moved(port, positions, moves)
            .await
            .map_err(|e| (e, Moves::Held))?;
        Err((error, moves))
    }

    /// `policy`'s answer to `event` (one stored event: its one page, or a
    /// split's parts): its outputs, addressed and checked
    /// ([`check_outputs`]) and each stamped under the page its cause names
    /// ([`by_cause`]), its trigger. Its own failure, and a malformed answer
    /// (decision 14.141 among them, and an output the kernel would refuse
    /// as any input, [`Order::check_logged`]: one for an aggregate it cannot
    /// route, C-0736), is refused whole, nothing sent (policies.md §2),
    /// dead-lettered, `position` following
    /// the bug setting ([`Run::past_bug`]); a retryable failure is run again
    /// under the retry policy ([`Run::retried`], C-0444) and at its retries
    /// dead-lettered with them, `position` doing what a bug's does; a
    /// refused answer (an undeclared output among them) is a bug too,
    /// dead-lettered, `position` following the bug setting.
    async fn orders<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        policy: &PolicyEntry,
        event: &EventBook,
        position: &[Advance<'_>],
    ) -> Result<Vec<Order>, StepError> {
        let request = &cpb::ReactRequest {
            events: Some(event.clone()),
        };
        let component = Component::policy(policy.name());
        let react = move || policy.dispatch.react(request);
        let reacted = self.reacted(port, react, (event, component), position);
        let orders = match checked_orders(policy, event, reacted.await?.outputs) {
            Ok(orders) => orders,
            Err(error) => {
                let error = KernelError::Router(error);
                let payload = Payload::RejectedEvents(event.clone());
                dead_letter::write(self.letters, payload, component, Cause::Kernel(&error));
                self.past_bug(port, position).await?;
                return Err(StepError::Kernel(error));
            }
        };
        let catalog = self.registry.catalog();
        let malformed = (orders.iter())
            .find_map(|order| order.check_logged(catalog, self.letters, event).err());
        match malformed {
            None => Ok(orders),
            Some(malformed) => {
                self.past_bug(port, position).await?;
                Err(StepError::Kernel(KernelError::Malformed(malformed)))
            }
        }
    }

    /// An event handler's React (`react`, a policy's or a process
    /// manager's), run again while it fails retryably, under the retry
    /// policy ([`Run::retrying`], C-0444): its answer, or its failure
    /// as the handler's bug, `book`, the events it was handed,
    /// dead-lettered as rejected_events from `component` (at its retries
    /// when it was retried), `position` following the bug setting
    /// ([`Run::past_bug`]); but past the trigger whatever that says when
    /// the handler could not parse its input ([`route::is_unparseable`]:
    /// its trigger, or a process manager's history), which fails the same
    /// on every run.
    async fn reacted<S: Store, T, Call>(
        &self,
        port: &mut StorePort<'_, S>,
        react: impl FnMut() -> Call,
        (book, component): (&EventBook, Component<'_>),
        position: &[Advance<'_>],
    ) -> Result<T, StepError>
    where
        Call: std::future::Future<Output = Result<T, angzarr_router::error::CodedError>>,
    {
        // The events' typed payloads, beside the call: what the call holds
        // in memory, or decodes once, for every handler it is handed to.
        let handed = (book.cover.as_ref())
            .map(|cover| port.handed(cover, &book.pages))
            .unwrap_or_default();
        let mut react = react;
        let typed = || route::handing(handed.clone(), &mut react);
        let (reacted, retries) = self.retrying(typed).await;
        let error = match reacted {
            Ok(answer) => return Ok(answer),
            Err(error) => error,
        };
        let retried = self.policy_retried(&error);
        let moves = match route::is_unparseable(&error) {
            true => Moves::Past,
            false => Moves::BySetting,
        };
        let failure = route::report(&error);
        let error = KernelError::Router(error);
        let (payload, cause) = (Payload::RejectedEvents(book.clone()), Cause::Kernel(&error));
        match retried {
            true => write_at_cap(self.letters, payload, component, cause, retries),
            false => dead_letter::write(self.letters, payload, component, cause),
        }
        self.moved(port, position, moves).await?;
        Err(match retried {
            true => StepError::Kernel(error),
            false => StepError::PolicyFailed(failure),
        })
    }

    /// An event handler's own call (`call`: a React or a refusal callback,
    /// a policy's or a process manager's), run again after each backoff
    /// while it fails retryably, up to the retry policy's cap
    /// (command-handling.md §3: one retry rule for every framework loop):
    /// its last answer, and the retries made.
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
                    self.time.backoff(&self.retry.backoff, retries).await;
                    retries += 1;
                }
                _ => return (answered, retries),
            }
        }
    }

    /// Whether a policy's own call failing with `error` is run again: a
    /// policy's call is a step's, whose caller is the kernel ([`Run::retried`]).
    fn policy_retried(&self, error: &angzarr_router::error::CodedError) -> bool {
        self.retried(
            &Failure::Kernel(KernelError::Router(error.clone())),
            Caller::Kernel,
        )
    }

    /// Whether a reaction step's `failure` settles the step, so the chain
    /// goes on: a fact refused because its edition ended, skipped (the
    /// owner's ruling Q4); a fact parked at its destination for its bug
    /// ([`Run::parked`]; decision 14.147); or a command the framework refused (not forked in its
    /// edition, no process manager instance), never a typed refusal and so
    /// never translated (decision 14.107), its letter written here unless
    /// its destination wrote one (`raised` the letters before the step).
    /// Any other failure of a fact holds its source (decision 14.120).
    fn settled_by_letter(
        &self,
        delivered: &Identified,
        failure: &Failure<Rejected>,
        raised: usize,
    ) -> bool {
        if delivered.arm() == Arm::Fact {
            return edition_ended(failure) || Self::parked(failure, Caller::Kernel, delivered);
        }
        let Failure::Kernel(error @ KernelError::Router(coded)) = failure else {
            return false;
        };
        let refused = !route::is_handler_fault(coded)
            && class(coded.grpc as i32) == Class::BusinessFatal
            && !senders_own(error);
        if refused && self.letters.count() == raised {
            dead_letter::write_command(self.letters, self.registry.catalog(), delivered, error);
        }
        refused
    }

    fn enqueue(&mut self, stepped: Stepped, path: Vec<Step>) {
        if let Stepped::Wrote(cover) = stepped {
            self.queue.push_back((cover, path));
        }
    }

    /// Write `positions` as far as a failed output `moves` them: past the
    /// trigger (what cannot be parsed, a destination's failure), as the
    /// failure setting says ([`Run::past_bug`]), or not at all.
    async fn moved<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        positions: &[Advance<'_>],
        moves: Moves,
    ) -> Result<(), StepError> {
        match moves {
            // Driven, a failure passes nothing: its work stays owed (see
            // `super::driver`).
            Moves::Past if !self.driver.moves_past() => Ok(()),
            Moves::Past => port
                .write_positions(positions)
                .await
                .map_err(|e| StepError::Kernel(KernelError::Store(e))),
            Moves::BySetting => self.past_bug(port, positions).await,
            Moves::Held => Ok(()),
        }
    }

    /// Write `positions` as the failure setting says once an event
    /// handler's own failure is dead-lettered: past the trigger under
    /// [`OnHandlerFailure::Skip`]; held at it under
    /// [`OnHandlerFailure::Park`] and [`OnHandlerFailure::Halt`], the
    /// letters raised placed at the trigger, the handler's parking the
    /// stream in the same write (its park mark, decision 14.168), and the
    /// position moved up to it (past framework pages before it). Under
    /// PARK a failure that parks a stream past the park bound halts the
    /// handler, and is alerted ([`log::halted`]); under HALT every failure
    /// that holds is.
    async fn past_bug<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        positions: &[Advance<'_>],
    ) -> Result<(), StepError> {
        if !self.driver.follows_setting() {
            // Driven, a handler has no failure setting: its position stays
            // at the trigger, the work owed (see `super::driver`).
            return Ok(());
        }
        let store = |e| StepError::Kernel(KernelError::Store(e));
        let skips = |a: &&Advance<'_>| self.failure_of(a.handler).mode == OnHandlerFailure::Skip;
        let (past, held): (Vec<&Advance<'_>>, Vec<&Advance<'_>>) =
            positions.iter().partition(skips);
        if !past.is_empty() {
            let past: Vec<Advance<'_>> = past.into_iter().copied().collect();
            port.write_positions(&past).await.map_err(store)?;
        }
        for advance in held {
            let trigger = advance.next.saturating_sub(1);
            self.alert_halt(port, advance.handler, advance.stream).await;
            let park = Parking {
                handler: advance.handler,
                stream: advance.stream,
            };
            port.park_letters(Some((advance.stream, trigger)), Some(park))
                .await
                .map_err(store)?;
            if trigger > advance.held {
                let up = Advance {
                    next: trigger,
                    ..*advance
                };
                port.write_positions(&[up]).await.map_err(store)?;
            }
        }
        Ok(())
    }

    /// Alert that `handler` halts at the failure about to hold `stream`
    /// (decision 14.163): under HALT, always; under PARK, when its parked
    /// streams other than `stream` already fill its park bound. The halt
    /// is kept in the runtime's memory from then on (decision 14.165). Read
    /// before the failure's letter is kept; a store that cannot say is no
    /// alert.
    async fn alert_halt<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        handler: &str,
        stream: &Cover,
    ) {
        alert_halt(self.halts(handler), self.registry, port, (handler, stream)).await;
    }

    /// The stream `handler`'s failure found after its outbox write parks,
    /// as its failure setting says (decision 14.168, event-receivers.md
    /// §5): the trigger's, placed at `at`, under PARK and HALT, its halt
    /// alerted as at any failure that holds; none under SKIP. Its
    /// position is already past the trigger, and stays there.
    pub(super) async fn parked_after<'c, S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        handler: &str,
        at: Option<(&'c Cover, u64)>,
    ) -> Option<&'c Cover> {
        let (stream, _) = at?;
        if self.failure_of(handler).mode == OnHandlerFailure::Skip {
            return None;
        }
        self.alert_halt(port, handler, stream).await;
        Some(stream)
    }

    /// `checked`, an output `sender` sent for its trigger, as a step of its
    /// own, `positions` written with it, what it wrote queued at `path`:
    /// none when it is done (landed, or settled by its dead letter,
    /// [`Run::settled_by_letter`], `positions` then written alone), what
    /// came of it ([`Unlanded`]), or its typed refusal with the output as
    /// delivered, for the sender's refusal path. One rule for an output
    /// sent inline ([`Run::output`]) or relayed from an outbox
    /// ([`Run::send_owed`]).
    pub(super) async fn sent<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        sender: (Component<'_>, &EventBook),
        checked: Checked,
        positions: &[Advance<'_>],
        path: &[Step],
    ) -> Result<Option<Unlanded>, (Rejected, Identified)> {
        let delivered = checked.identify(self.sampled);
        let raised = self.letters.count();
        let failure = match self.step(port, delivered.clone(), positions).await {
            Ok(stepped) => {
                self.enqueue(stepped, path.to_vec());
                return Ok(None);
            }
            Err(failure) => failure,
        };
        if self.settled_by_letter(&delivered, &failure, raised) {
            // Its dead letter is its record: the step is done.
            if positions.is_empty() {
                return Ok(None);
            }
            let written = port.write_positions(positions).await.err();
            return Ok(written.map(|e| Unlanded::Held(StepError::Kernel(KernelError::Store(e)))));
        }
        (self.unlanded(sender, &delivered, failure, raised))
            .map(Some)
            .map_err(|rejected| (rejected, delivered))
    }

    /// `failure` of `delivered`, an output `sender` sent for `trigger`,
    /// its step neither landed nor settled by its dead letter
    /// ([`Run::settled_by_letter`]; `raised` the letters before the step):
    /// what came of it ([`Unlanded`]), or its typed refusal ([`Run::sent`]).
    fn unlanded(
        &self,
        (sender, trigger): (Component<'_>, &EventBook),
        delivered: &Identified,
        failure: Failure<Rejected>,
        raised: usize,
    ) -> Result<Unlanded, Rejected> {
        // An output its destination rejects as the sender's own, or cannot
        // decode, is the sender's failure, its trigger dead-lettered.
        let failure = match self.senders_bug(sender, trigger, failure) {
            Ok(owned) => return Ok(owned),
            Err(failure) => failure,
        };
        Ok(match failure {
            // A fact not parked is sent again (decision 14.120).
            failure if delivered.arm() == Arm::Fact => Unlanded::Held(step_error(failure)),
            Failure::Rejected(rejected) => return Err(rejected),
            Failure::Kernel(KernelError::Router(error)) if route::is_handler_fault(&error) => {
                let error = KernelError::Router(error);
                if self.letters.count() == raised {
                    dead_letter::write_command(
                        self.letters,
                        self.registry.catalog(),
                        delivered,
                        &error,
                    );
                }
                Unlanded::Done(StepError::Kernel(error))
            }
            failure => match self.retried(&failure, Caller::Kernel) || given_up(&failure) {
                true => Unlanded::Done(step_error(failure)),
                false => Unlanded::Held(step_error(failure)),
            },
        })
    }

    /// An event handler's output's `failure`, when its destination rejects
    /// it as the sender's own or cannot decode it ([`senders_failure`]):
    /// `event`, its trigger, dead-lettered as rejected_events with the
    /// destination's reason, from `sender`, and the sender's bug, whatever
    /// status its destination answered (command-handling.md §3; C-1068,
    /// C-1076, C-1145, C-1167): [`Unlanded::Unparsed`] for bytes its
    /// destination cannot decode, else [`Unlanded::SendersBug`]. Any other
    /// failure, given back.
    fn senders_bug(
        &self,
        sender: Component<'_>,
        event: &EventBook,
        failure: Failure<Rejected>,
    ) -> Result<Unlanded, Failure<Rejected>> {
        let error = senders_failure(failure)?;
        dead_letter::write(
            self.letters,
            Payload::RejectedEvents(event.clone()),
            sender,
            Cause::Kernel(&error),
        );
        let unparsed = unparsed_output(&error);
        let failed = match &error {
            KernelError::Router(coded) => StepError::PolicyFailed(route::report(coded)),
            _ => StepError::Kernel(error),
        };
        Ok(match unparsed {
            true => Unlanded::Unparsed(failed),
            false => Unlanded::SendersBug(failed),
        })
    }

    /// `delivered`'s refusal (decision 46 #5, the one refusal path): the
    /// policy's ReactToRefusal, handed the trigger, the refused command as
    /// it was delivered and its target's typed refusal (`rejected`),
    /// answers as React does (decision 14.140), its outputs checked,
    /// addressed and stamped ([`Run::react_to_refusal`]) and delivered as
    /// React's are ([`Run::deliver`]), `positions` written with the last.
    /// ReactToRefusal's failure, a policy with no callback's
    /// `ANGZARR_REASON_NO_REFUSAL_HANDLER` and an answer failing its checks
    /// included, is the policy's bug: the request it was handed
    /// dead-lettered (rejected_refusal), and `positions` written as the
    /// failure setting says ([`Run::past_bug`]). A failure comes with
    /// whether it moves the position past the trigger, as [`Run::output`]'s.
    async fn refusal_step<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        (policy, event): (&PolicyEntry, &EventBook),
        (rejected, delivered): (&Rejected, &Identified),
        positions: &[Advance<'_>],
        path: &[Step],
    ) -> Result<(), (StepError, Moves)> {
        let refused = (rejected.refusal_object(), delivered);
        let orders = match self.react_to_refusal(policy, event, refused).await {
            Ok(orders) => orders,
            Err(failed) => {
                self.past_bug(port, positions)
                    .await
                    .map_err(|e| (e, Moves::Held))?;
                return Err((failed, Moves::BySetting));
            }
        };
        let delivered = self.deliver(port, (policy, event), orders, positions, path);
        Box::pin(delivered)
            .await
            .map_err(|((_, error), moves)| (error, moves))
    }

    /// `policy`'s ReactToRefusal of `delivered`, refused with `refusal`
    /// (the target's typed refusal, packed) for `event`: its outputs, checked and addressed
    /// ([`check_refusal_outputs`]) and stamped as React's, their ids the
    /// refused command's (decision 14.145; [`refusal_answered`]); or the
    /// policy's bug (its own ABORTED included, [`route::from_handler`]; an
    /// answer its checks refuse, its cause not in the handed book among
    /// them), the request it was handed dead-lettered whole
    /// (rejected_refusal; decision 14.151), so a redrive re-runs the
    /// callback, never the command. A retryable failure is run again first
    /// ([`Run::retrying`]), as React's is, and dead-lettered at the cap
    /// with its retries. Inline ([`Run::refusal_step`]) and relayed from
    /// the outbox alike.
    pub(super) async fn react_to_refusal(
        &self,
        policy: &PolicyEntry,
        event: &EventBook,
        (refusal, delivered): (&crate::Any, &Identified),
    ) -> Result<Vec<Order>, StepError> {
        let request = angzarr_router::pb::RefusedCommand {
            trigger: Some(event.clone()),
            command: delivered.to_command(),
            refusal: Some(refusal.clone()),
            // A policy's: no process manager instance.
            instance: None,
        };
        let call = || policy.dispatch.react_to_refusal(&request);
        let (answered, retries) = self.retrying(call).await;
        let error = match answered {
            Ok(answer) => match self.refusal_orders(policy, event, delivered, answer) {
                Ok(orders) => match self.malformed(&orders) {
                    None => return Ok(orders),
                    Some(malformed) => KernelError::Malformed(malformed),
                },
                Err(error) => KernelError::Router(error),
            },
            Err(error) => KernelError::Router(error),
        };
        let component = Component::policy(policy.name());
        Err(self.refusal_bug(component, request, error, retries))
    }

    /// The first of `orders` the kernel would refuse as any input
    /// ([`Order::check`]): a refusal callback's answer holding it is its
    /// bug, dead-lettered rejected_refusal before anything is sent.
    fn malformed(&self, orders: &[Order]) -> Option<crate::Malformed> {
        let catalog = self.registry.catalog();
        orders.iter().find_map(|order| order.check(catalog).err())
    }

    /// An event handler's refusal callback's bug, `error`: `refused`, the
    /// request it was handed, dead-lettered rejected_refusal from
    /// `component` (decision 14.151). A retryable one was run again
    /// `retries` times ([`Run::retrying`]) and is dead-lettered at its cap,
    /// with its retries, as React's is.
    pub(super) fn refusal_bug(
        &self,
        component: Component<'_>,
        refused: angzarr_router::pb::RefusedCommand,
        error: KernelError,
        retries: u32,
    ) -> StepError {
        let payload = dead_letter::refusal(refused);
        let retried = match &error {
            KernelError::Router(coded) => self.policy_retried(coded),
            _ => false,
        };
        match retried {
            true => write_at_cap(
                self.letters,
                payload,
                component,
                Cause::Kernel(&error),
                retries,
            ),
            false => dead_letter::write(self.letters, payload, component, Cause::Kernel(&error)),
        }
        match error {
            KernelError::Router(coded) if !retried => {
                StepError::PolicyFailed(route::report(&coded))
            }
            error => StepError::Kernel(error),
        }
    }

    /// `answer`, `policy`'s ReactToRefusal of `delivered` for `event`, as
    /// orders: each output checked and addressed
    /// ([`check_refusal_outputs`]), its trigger the page of `event` that
    /// caused the refused command, stamped with ids from the refused
    /// command ([`refusal_answered`]).
    fn refusal_orders(
        &self,
        policy: &PolicyEntry,
        event: &EventBook,
        delivered: &Identified,
        answer: cpb::ReactResponse,
    ) -> Result<Vec<Order>, angzarr_router::error::CodedError> {
        let trigger = delivered.causation().cloned().unwrap_or_default();
        let source = trigger.stream.clone().unwrap_or_default();
        let catalog = self.registry.catalog();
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
        let addressed = check_refusal_outputs(policy.declared(), catalog, &source, answer.outputs)?;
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
        positions: &[Advance<'_>],
    ) -> Result<Stepped, Failure<Rejected>> {
        let mut tries = Tries::default();
        loop {
            let failure = match self.attempt(port, command.clone(), positions).await {
                Err(failure) => failure,
                stepped => return stepped,
            };
            let failure = match self
                .again(&failure, Caller::Kernel, &mut tries, &command)
                .await
            {
                Ok(true) => continue,
                Ok(false) => failure,
                Err(given_up) => given_up,
            };
            // A fact not recorded is logged at each give-up; a parked one
            // also has its letter (decision 14.147).
            if command.arm() == Arm::Fact {
                log::fact_not_recorded(&command, &failure);
            }
            return Err(failure);
        }
    }

    /// `command` as a step of its own in the stream it names: load,
    /// deduplicate, dispatch through the router, and write its events with
    /// `positions` (or `positions` alone, when it writes no event). A
    /// command found applied already (its events landed before a crash, or
    /// before a write whose answer failed) writes `positions` alone and is
    /// answered as its first application was, [`Stepped::Wrote`] when it
    /// has events, so its stream is settled from each reader's position as
    /// that application's would have been: a retry finishes the chain.
    async fn attempt<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        command: Identified,
        positions: &[Advance<'_>],
    ) -> Result<Stepped, Failure<Rejected>> {
        let kernel = Failure::Kernel;
        let store = |e| kernel(KernelError::Store(e));
        if let Some(Target::Remote(remote)) = self.registry.target(command.aggregate()) {
            let forwarded = forward(remote, &command, self.letters).await?;
            if !positions.is_empty() {
                port.write_positions(positions).await.map_err(store)?;
            }
            if let Forwarded::Applied(events) = forwarded {
                self.answered(events);
            }
            return Ok(Stepped::Nothing);
        }
        let cover = command.cover().clone();
        let novel = match deduplicate(port, self.registry, command).await? {
            Deduplicated::Duplicate { events } => {
                if !positions.is_empty() {
                    port.write_positions(positions).await.map_err(store)?;
                }
                return Ok(match events.pages.is_empty() {
                    true => Stepped::Nothing,
                    false => Stepped::Wrote(cover),
                });
            }
            Deduplicated::Novel(novel) => novel,
        };
        let contextual = load(port, *novel, self.registry, self.window_cap).await?;
        let head = contextual.head();
        let decided = self.decided(&contextual).await?;
        let (pages, snapshot, history) = (decided.pages, decided.snapshot, decided.history);
        if pages.is_empty() {
            if !positions.is_empty() {
                port.write_positions(positions).await.map_err(store)?;
            }
            return Ok(Stepped::Nothing);
        }
        port.typing(&decided.typed);
        port.write(&cover, head, &pages, positions)
            .await
            .map_err(store)?;
        let since = contextual.snapshot_sequence();
        write_snapshot(port, &cover, snapshot, since, self.snapshots).await;
        self.recorded
            .keep(&cover, contextual.into_history(history, &pages));
        self.record(cover.clone(), head, pages);
        Ok(Stepped::Wrote(cover))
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

/// Whether `failure` rejects an output as the sender's ([`senders_failure`]).
fn is_senders_failure(failure: &Failure<Rejected>) -> bool {
    matches!(failure, Failure::Kernel(error) if senders_own(error) || unparsed_output(error))
}

/// What halts an event handler: its failure setting, and the runtime's
/// memory of its halt (decision 14.165).
#[derive(Clone, Copy)]
struct Halts<'h> {
    setting: FailureSetting,
    memory: &'h RuntimeMemory,
    /// Where a halt's change is gauged.
    metrics: &'h dyn Metrics,
    /// The letter a replay re-delivers past: its handler at its position
    /// on its stream is handed its event.
    replaying: Option<&'h Replaying>,
}

impl Halts<'_> {
    /// Whether `at` is the replayed letter's place: handed, whatever else
    /// stops its handler.
    fn replays(&self, (handler, stream, position): (&str, &Cover, u64)) -> bool {
        self.replaying
            .is_some_and(|r| r.handler == handler && &r.stream == stream && r.position == position)
    }
}

/// Whether `handler`, at `position` on `stream`, is handed nothing there
/// as `halts` says ([`Run::stopped`]): never at the letter a replay
/// re-delivers; its stream parked (its park mark names a letter, whatever
/// the setting now: decision 14.168); or, under PARK and HALT, the handler
/// halted, the streams it has parked having reached its halt and not yet
/// all released.
async fn stopped_by<S: Store>(
    halts: Halts<'_>,
    registry: &Registry,
    port: &mut StorePort<'_, S>,
    (handler, stream, position): (&str, &Cover, u64),
) -> Result<bool, StoreError> {
    if halts.replays((handler, stream, position)) {
        return Ok(false);
    }
    if port.parked(handler, stream).await? {
        return Ok(true);
    }
    if halts.setting.mode == OnHandlerFailure::Skip {
        return Ok(false);
    }
    let held = port
        .held_streams(handler, &registry.sources_of(handler))
        .await?;
    Ok((halts.memory).halted(handler, (halts.setting, held.len()), halts.metrics))
}

/// Alert that `handler` halts at the failure about to hold `stream`, as
/// `halts` says (decision 14.163): under HALT, always; under PARK, when its
/// held streams other than `stream` already fill its park bound. The halt
/// is kept in the runtime's memory from then on (decision 14.165). Read
/// before the failure's letter is kept; a store that cannot say is no
/// alert.
async fn alert_halt<S: Store>(
    halts: Halts<'_>,
    registry: &Registry,
    port: &mut StorePort<'_, S>,
    (handler, stream): (&str, &Cover),
) {
    let sources = registry.sources_of(handler);
    let Ok(held) = port.held_streams(handler, &sources).await else {
        return;
    };
    let others = held.iter().filter(|held| *held != stream).count();
    if (halts.memory).halted(handler, (halts.setting, others + 1), halts.metrics) {
        log::halted(handler, halts.setting.park_bound.get(), others + 1);
    }
}

/// Whether `error`, a destination's answer to an event handler's output,
/// rejects it as the sender's own failure (decision 14.163;
/// command-handling.md §3): malformed (INVALID_ARGUMENT from its
/// destination, `ANGZARR_REASON_NOT_ITS_STREAM` among them, or
/// [`Recovery::Invalid`] from the kernel), or of a type its destination
/// takes in no handler (`ANGZARR_REASON_UNKNOWN_COMMAND_TYPE`,
/// `ANGZARR_REASON_NO_FACT_HANDLER`). The framework's own refusals under a
/// caller-class status (an edition not forked, no process manager
/// instance) are not: their letter is the command's, and the step is done.
fn senders_own(error: &KernelError) -> bool {
    use angzarr_proto::v1::AngzarrReason;
    let keys = [
        AngzarrReason::NoFactHandler.as_str_name(),
        AngzarrReason::UnknownCommandType.as_str_name(),
        AngzarrReason::NotItsStream.as_str_name(),
    ];
    match error {
        KernelError::Router(coded) => {
            keys.contains(&coded.code.as_str())
                || coded.grpc == angzarr_router::error::GrpcCode::InvalidArgument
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
    matches!(error, KernelError::Router(coded) if coded.code == undecodable)
}

/// Whether `failure` is a refusal that skips a fact
/// ([`angzarr_coordinator_base::rules::skips_fact`]): of an input to a stream whose
/// edition has ended (FAILED_PRECONDITION `ANGZARR_REASON_EDITION_ENDED`),
/// the store's refusal of the write being that condition, under its key.
fn edition_ended(failure: &Failure<Rejected>) -> bool {
    let reason = match failure {
        Failure::Kernel(KernelError::Store(StoreError::EditionEnded { .. })) => {
            angzarr_proto::v1::AngzarrReason::EditionEnded.as_str_name()
        }
        Failure::Kernel(KernelError::Router(coded)) => coded.code.as_str(),
        _ => return false,
    };
    angzarr_coordinator_base::rules::skips_fact(reason)
}

/// Everything a chain recorded, every stream, after commit: angzarr's
/// `CommandResponse.events`, one `EventBook` per stream here, since a chain
/// touches several. It holds the pages as written, and each stream's
/// history as its last step loaded it; their typed events and states are
/// decoded only when asked for ([`Recorded::events`], [`Recorded::state`]).
#[derive(Default)]
pub struct Recorded {
    /// Each stream a step decided on, as that stream's last step left it:
    /// the history it loaded, then what it wrote.
    histories: Vec<(Cover, History)>,
    /// One book per stream touched, in the order first touched: the pages
    /// appended, `next_sequence` the new length.
    books: Vec<EventBook>,
    /// Each step's events, one book per step that wrote any, in the order
    /// written.
    steps: Vec<EventBook>,
    /// The dead letters the chain's steps and its projectors wrote.
    dead_letters: Vec<DeadLetter>,
}

impl Recorded {
    /// Each committed step's events, one book per step (a step that wrote
    /// no event is not listed), in the order written: the command's first,
    /// then each policy step's and refusal fact's.
    pub fn steps(&self) -> &[EventBook] {
        &self.steps
    }

    /// What the chain appended, as `EventBook`s: every page with its
    /// `EventMeta`.
    pub fn books(&self) -> &[EventBook] {
        &self.books
    }

    /// The events the chain recorded in `stream`, decoded as `D`'s
    /// ([`Stream::decode_book`]), when asked: none for a stream the chain
    /// did not touch; [`KernelError::Replay`] for one that is not a `D`
    /// stream.
    pub fn events<D: Aggregate>(
        &self,
        stream: &Cover,
        registry: &Registry,
    ) -> Result<Vec<Envelope<D::Event>>, KernelError> {
        match self.books.iter().find(|b| b.cover.as_ref() == Some(stream)) {
            Some(book) => Stream::<D>::decode_book(book, registry),
            None => Ok(Vec::new()),
        }
    }

    /// The dead letters the chain's steps and its projectors wrote, whole
    /// and keyed as the store keeps them (owner ruling Q5).
    pub fn dead_letters(&self) -> &[DeadLetter] {
        &self.dead_letters
    }

    /// The state of the `D` stream `stream` as the chain left it: the
    /// history its last step in the chain was decided on, then what that
    /// step wrote, folded as replay folds it ([`Stream::resume`],
    /// [`Stream::replay`]), the history as its aggregate's upcast port
    /// answered it for that step (a sidecar's answer included). From the commit itself: never read after it, so
    /// a write landing after the commit is not in it. `None` for a stream
    /// no step of the chain decided on (one of an aggregate in another
    /// process included); [`KernelError::Replay`] for a stream that is not
    /// a `D` stream. The originating command's stream has a state even
    /// when its decision recorded no event.
    pub fn state<D: Aggregate>(
        &self,
        stream: &Cover,
        registry: &Registry,
    ) -> Result<Option<D::State>, KernelError> {
        let Some((cover, history)) = self.histories.iter().find(|(cover, _)| cover == stream)
        else {
            return Ok(None);
        };
        let (_, _, state) = history.stream::<D>(cover.clone(), registry)?.into_parts();
        Ok(Some(state))
    }

    /// `history`, the stream `cover` as a step left it, in place of any
    /// earlier step's.
    fn keep(&mut self, cover: &Cover, history: History) {
        match self.histories.iter_mut().find(|(kept, _)| kept == cover) {
            Some((_, kept)) => *kept = history,
            None => self.histories.push((cover.clone(), history)),
        }
    }
}

// A bus's handlers through the kernel: a served projector's item, and a
// served policy's step through the outbox.
#[path = "served.rs"]
pub(crate) mod served;

// The behind diagnostic and the triggered catch-up (decision 14.166).
#[path = "catch_up.rs"]
pub(crate) mod catch_up;

// A restart's catch-up of each handler whose letters no longer halt it
// (decision 14.165, the owner's ruling of 2026-12-16).
#[path = "restart_lift.rs"]
pub(crate) mod restart_lift;

// The dead-letter admin: letters listed, read, deleted and replayed.
#[path = "dlq_admin.rs"]
pub(crate) mod dlq_admin;

// A process manager's step: events only, its instance's stream, its
// outputs through the outbox.
#[path = "process_manager.rs"]
mod process_manager;

#[cfg(test)]
#[path = "end_edition.test.rs"]
mod end_edition_tests;

/// `policy`'s React `outputs` for `event`, grouped under the page each
/// names ([`by_cause`]), checked ([`check_outputs`]) and stamped
/// ([`answered`]) with that page as its trigger.
fn checked_orders(
    policy: &PolicyEntry,
    event: &EventBook,
    outputs: Vec<cpb::Output>,
) -> Result<Vec<Order>, angzarr_router::error::CodedError> {
    let source = event.cover.clone().unwrap_or_default();
    let mut orders = Vec::new();
    for (page, outputs) in by_cause(policy.name(), event, outputs)? {
        let addressed = check_outputs(policy.declared(), &source, outputs)?;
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

// A process manager registered as an aggregate: its start rule, its
// correlation, and the policies that name its instance.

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

// An inline projector's own failure under its failure setting: SKIP,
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
