//! What an application is built of, in one value: [`Settings`], filled once
//! by the host's builder and shared by every kernel made over it.

use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

#[cfg(feature = "opentelemetry")]
use angzarr_ports::metrics::GlobalOpenTelemetry as DefaultMetrics;
use angzarr_ports::metrics::Metrics;
#[cfg(not(feature = "opentelemetry"))]
use angzarr_ports::metrics::Unmeasured as DefaultMetrics;
use angzarr_ports::time::Inert;
use angzarr_ports::Time;

use super::dead_letter::DeadLetterLog;
use super::failures::{FailureSetting, HandlerFailures, OnHandlerFailure};
use super::handle::{OnRetryable, DEFAULT_WINDOW_CAP};
use super::publish::Publishes;
use super::registry::Registry;
use super::snapshot_policy::SnapshotPolicy;
use super::state_cache::StateCache;

/// What an application's kernels run on: the registry, where dead letters
/// go, how a step is retried and a handler's failure settled, and what the
/// host gives (its time, its broker, its metrics, its cache). Filled once,
/// then shared, by `Arc`, by every [`Kernel`](crate::Kernel) made over it.
pub struct Settings {
    registry: Arc<Registry>,
    dead_letters: Arc<dyn DeadLetterLog>,
    /// The application's failure setting, which every event handler
    /// follows but one `failures` names.
    failure: FailureSetting,
    failures: HandlerFailures,
    retry: OnRetryable,
    /// The host's time ([`Settings::time_with`]), else [`Inert`].
    time: Arc<dyn Time>,
    /// Whether the host gave its time: only a time that waits can time a
    /// SIMPLE call.
    timed: bool,
    /// A SIMPLE call's deadline as set ([`Settings::sync_within`]); unset,
    /// the default for its time ([`Settings::sync_deadline`]).
    sync_deadline: Option<Option<Duration>>,
    snapshots: SnapshotPolicy,
    /// The streams' latest states, when the host keeps them
    /// ([`Settings::state_cache`]).
    cache: Option<StateCache>,
    publish: Option<Arc<dyn Publishes>>,
    window_cap: u64,
    metrics: Arc<dyn Metrics>,
}

/// The log when none is given: it keeps nothing, since the store keeps
/// each dead letter and the call answers it.
struct Unlogged;

impl DeadLetterLog for Unlogged {
    fn write(&self, _line: &str) {}

    fn letter(&self, _letter: &angzarr_proto::v1::AngzarrDeadLetter) {}
}

impl Settings {
    /// Over `registry`, every other setting its default. With no
    /// dead-letter log: each letter is kept by the store and answered by
    /// the call that wrote it ([`Handled::dead_letters`](crate::Handled),
    /// [`Failure::dead_letters`](crate::Failure::dead_letters)).
    pub fn new(registry: impl Into<Arc<Registry>>) -> Settings {
        Settings {
            registry: registry.into(),
            dead_letters: Arc::new(Unlogged),
            failure: FailureSetting::default(),
            failures: HandlerFailures::new(),
            retry: OnRetryable::default(),
            time: Arc::new(Inert),
            timed: false,
            sync_deadline: None,
            snapshots: SnapshotPolicy::every_write(),
            cache: None,
            publish: None,
            window_cap: DEFAULT_WINDOW_CAP,
            metrics: Arc::new(DefaultMetrics),
        }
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
    pub fn metrics(mut self, metrics: Arc<dyn Metrics>) -> Settings {
        self.metrics = metrics;
        self
    }

    /// Judges a stale command's window against `cap` events: a window
    /// longer is the mismatch in every conflict mode (pipeline.md §5).
    /// [`DEFAULT_WINDOW_CAP`] unless told otherwise.
    pub fn window_cap(mut self, cap: u64) -> Settings {
        self.window_cap = cap;
        self
    }

    /// Writes each dead letter's line to `log` as well
    /// ([`DeadLetterLog`]): an operator's alert, beside the store, which
    /// keeps the letter, and the call, which answers it.
    pub fn log_with(mut self, log: Arc<dyn DeadLetterLog>) -> Settings {
        self.dead_letters = log;
        self
    }

    /// Publishes each step's committed events to `publish`, right after
    /// the step's write lands ([`crate::Publishes`]): what other processes
    /// hear of a commit by. A publish that fails is tried again as the kernel retries
    /// ([`Settings::on_retryable`]), then given up and reported
    /// ([`crate::log::PUBLISH`], [`Settings::metrics`]); the commit stands.
    /// None by default.
    pub fn publish_to(mut self, publish: Arc<dyn Publishes>) -> Settings {
        self.publish = Some(publish);
        self
    }

    /// Retries a step's retryable failure as `retry` says, then
    /// dead-letters it ([`OnRetryable::default`] unless told otherwise;
    /// `max_retries = 0` turns it off). A failed publish of a step's
    /// committed events is retried the same way, then reported
    /// ([`Settings::publish_to`]).
    pub fn on_retryable(mut self, retry: OnRetryable) -> Settings {
        self.retry = retry;
        self
    }

    /// Stores the snapshots each aggregate's state offers as `policy` says
    /// (docs/design/snapshots.md §1): how many events a stream gains
    /// between them, per aggregate ([`SnapshotPolicy::every_write`] unless
    /// told otherwise).
    pub fn snapshot_policy(mut self, policy: SnapshotPolicy) -> Settings {
        self.snapshots = policy;
        self
    }

    /// Holds the latest state of each aggregate and process manager stream
    /// it steps in `cache`, in snapshot form, so the next step on the
    /// stream reads only the events after it ([`StateCache`]; decision
    /// 14.166): filled on demand, within the byte budget the host gave it.
    /// None unless given.
    pub fn state_cache(mut self, cache: StateCache) -> Settings {
        self.cache = Some(cache);
        self
    }

    /// Waits out each backoff, times a SIMPLE call's deadline and draws
    /// each jitter on `time`, the host's ([`Time`]). Until given, the
    /// kernel runs on [`Inert`]: it waits for nothing (a retry runs at
    /// once, no SIMPLE call is timed out) and never starts a thread, reads
    /// the wall clock or keys a random source, so a kernel with no host
    /// time is the same on every target and every run.
    pub fn time_with(mut self, time: Arc<dyn Time>) -> Settings {
        self.time = time;
        self.timed = true;
        self
    }

    /// Bounds a SIMPLE call's wait for the projectors it names
    /// ([`Kernel::handle_sync`](crate::Kernel::handle_sync)) by `deadline`, timed on the kernel's
    /// time; `None` waits for as long as they take. Unset, it is
    /// [`DEFAULT_SYNC_DEADLINE`](crate::DEFAULT_SYNC_DEADLINE) once the
    /// host gives its time ([`Settings::time_with`]), and `None` without one,
    /// whose sleeps end at once and would time out every projector that
    /// does not answer at once.
    pub fn sync_within(mut self, deadline: Option<Duration>) -> Settings {
        self.sync_deadline = Some(deadline);
        self
    }

    /// Does `mode` once an event handler's own failure is dead-lettered,
    /// for every handler [`Settings::handler_failures`] does not set apart
    /// ([`OnHandlerFailure::Park`] unless told otherwise; decision 14.163).
    pub fn on_handler_failure(mut self, mode: OnHandlerFailure) -> Settings {
        self.failure.mode = mode;
        self
    }

    /// Parks at most `bound` streams of one handler, for every handler
    /// [`Settings::handler_failures`] does not set apart: a failure that
    /// would park one more halts the handler instead
    /// ([`DEFAULT_PARK_BOUND`](crate::DEFAULT_PARK_BOUND) unless told
    /// otherwise).
    pub fn park_bound(mut self, bound: NonZeroU32) -> Settings {
        self.failure.park_bound = bound;
        self
    }

    /// Each handler `failures` names follows its own setting there, in
    /// place of the application's (decision 14.163: every event handler
    /// has its own). None by default.
    pub fn handler_failures(mut self, failures: HandlerFailures) -> Settings {
        self.failures = failures;
        self
    }

    /// Every component the application runs.
    pub fn registry(&self) -> &Registry {
        &self.registry
    }

    /// The host's time, else [`Inert`] ([`Settings::time_with`]).
    pub fn time(&self) -> &Arc<dyn Time> {
        &self.time
    }

    /// What is measured through ([`Settings::metrics`], or its default).
    pub fn measured_by(&self) -> &Arc<dyn Metrics> {
        &self.metrics
    }

    /// The streams' latest states, if the host keeps them
    /// ([`Settings::state_cache`]).
    pub fn cache(&self) -> Option<&StateCache> {
        self.cache.as_ref()
    }

    /// How a step's retryable failure is retried
    /// ([`Settings::on_retryable`]).
    pub fn retryable(&self) -> OnRetryable {
        self.retry
    }

    /// Which of the snapshots each aggregate's state offers are stored.
    pub fn snapshots(&self) -> &SnapshotPolicy {
        &self.snapshots
    }

    /// How many events long a stale command's window may be before it is
    /// the mismatch ([`Settings::window_cap`]).
    pub fn window_capped_at(&self) -> u64 {
        self.window_cap
    }

    /// How long a SIMPLE call waits for the projectors it names
    /// ([`Settings::sync_within`]).
    pub fn sync_deadline(&self) -> Option<Duration> {
        self.sync_deadline
            .unwrap_or_else(|| self.timed.then_some(super::sync::DEFAULT_SYNC_DEADLINE))
    }

    /// The failure setting event handler `component` follows: its own, or
    /// the application's.
    pub fn failure_setting(&self, component: &str) -> FailureSetting {
        self.failures.of(component).unwrap_or(self.failure)
    }

    pub(crate) fn dead_letters(&self) -> &dyn DeadLetterLog {
        &*self.dead_letters
    }

    /// Where a step's committed events are published
    /// ([`Settings::publish_to`]).
    pub(crate) fn publishes(&self) -> Option<&dyn Publishes> {
        self.publish.as_deref()
    }
}
