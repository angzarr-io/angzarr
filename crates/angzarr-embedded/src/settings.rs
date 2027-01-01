//! What an application is built of, in one value: [`Settings`], filled once
//! by the host's builder and shared by every kernel made over it.

use std::collections::BTreeMap;
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::Arc;
use std::time::Duration;

use angzarr_bus::event_hub::Feeds;
use angzarr_coordinator_base::rules::DEFAULT_MAX_HOPS;
#[cfg(feature = "opentelemetry")]
use angzarr_ports::metrics::GlobalOpenTelemetry as DefaultMetrics;
use angzarr_ports::metrics::Metrics;
#[cfg(not(feature = "opentelemetry"))]
use angzarr_ports::metrics::Unmeasured as DefaultMetrics;
use angzarr_ports::time::Inert;
use angzarr_ports::trace::{Traces, Untraced};
use angzarr_ports::{BoxFuture, SignedDuration, Spawn, Time, TimeLimit, Timestamp};

use super::feeds::FedBy;
use super::handle::{OnRetryable, DEFAULT_WINDOW_CAP};
use super::publish::Publishes;
use super::registry::Registry;
use super::snapshot_policy::SnapshotPolicy;
use super::state_cache::StateCache;

/// How many streams an event handler stops at before it is suspended, unless the
/// application says otherwise ([`Settings::suspend_after`]).
pub const DEFAULT_SUSPEND_AFTER: NonZeroU32 = match NonZeroU32::new(128) {
    Some(streams) => streams,
    None => NonZeroU32::MIN,
};

/// How many crashes over one event make it a dead letter, unless the application says
/// otherwise ([`Settings::dead_letter_after_crashes`]).
pub const DEFAULT_CRASHES: u32 = 16;

/// How many streams an event handler works on at once, unless the application says
/// otherwise ([`Settings::component_streams_at_once`]).
pub const DEFAULT_STREAMS_AT_ONCE: NonZeroUsize = match NonZeroUsize::new(8) {
    Some(streams) => streams,
    None => NonZeroUsize::MIN,
};

/// What an application's kernels run on: the registry, how a step is
/// retried, and what the
/// host gives (its time, its broker, its metrics, its cache). Filled once,
/// then shared, by `Arc`, by every [`Kernel`](crate::Kernel) made over it.
pub struct Settings {
    registry: Arc<Registry>,
    retry: OnRetryable,
    /// How long a chain of reactions may be ([`Settings::max_hops`]).
    max_hops: NonZeroU32,
    /// The host's time ([`Settings::time_with`]), else [`Inert`].
    time: Arc<dyn Time>,
    /// Whether the host gave its time: only a time that waits can time a
    /// SIMPLE call.
    timed: bool,
    /// A SIMPLE call's deadline as set ([`Settings::sync_within`]); unset,
    /// the default for its time ([`Settings::sync_deadline`]).
    sync_deadline: Option<Option<SignedDuration>>,
    /// How long a call of business logic may take ([`Settings::logic_within`]).
    logic_within: Option<Duration>,
    /// The same, of the components that have a limit of their own, by name
    /// ([`Settings::component_within`]).
    components_within: BTreeMap<String, Option<Duration>>,
    /// What ends the calls of a reactor whose own handler gives them up.
    given_up_after: BTreeMap<String, Duration>,
    /// The policies and reactors that have a start time, by name
    /// ([`Settings::component_handles_from`]).
    start_times: BTreeMap<String, Timestamp>,
    /// The handlers that work on another number of streams at once than
    /// [`DEFAULT_STREAMS_AT_ONCE`] ([`Settings::component_streams_at_once`]).
    streams_at_once: BTreeMap<String, NonZeroUsize>,
    /// The host's executor ([`Settings::spawn_on`]).
    spawn: Option<Arc<dyn Spawn>>,
    snapshots: SnapshotPolicy,
    /// The streams' latest states, when the host keeps them
    /// ([`Settings::state_cache`]).
    cache: Option<StateCache>,
    publish: Option<Arc<dyn Publishes>>,
    fed: Vec<FedBy>,
    window_cap: u64,
    suspend_after: NonZeroU32,
    /// None, for ever.
    crashes: Option<NonZeroU32>,
    /// How long an ingester knows what came in ([`Settings::ingested_ids_within`]); none,
    /// for ever.
    ingested_ids: Option<SignedDuration>,
    metrics: Arc<dyn Metrics>,
    traces: Arc<dyn Traces>,
}

/// How long an ingester knows the id of a fact, unless its host says otherwise: 30 days.
const INGESTED_IDS: SignedDuration = SignedDuration::from_hours(30 * 24);

impl Settings {
    /// Over `registry`, every other setting its default.
    pub fn new(registry: impl Into<Arc<Registry>>) -> Settings {
        Settings {
            registry: registry.into(),
            retry: OnRetryable::default(),
            max_hops: DEFAULT_MAX_HOPS,
            time: Arc::new(Inert),
            timed: false,
            sync_deadline: None,
            logic_within: None,
            components_within: BTreeMap::new(),
            given_up_after: BTreeMap::new(),
            start_times: BTreeMap::new(),
            streams_at_once: BTreeMap::new(),
            spawn: None,
            snapshots: SnapshotPolicy::default(),
            cache: None,
            publish: None,
            fed: Vec::new(),
            window_cap: DEFAULT_WINDOW_CAP,
            suspend_after: DEFAULT_SUSPEND_AFTER,
            crashes: NonZeroU32::new(DEFAULT_CRASHES),
            ingested_ids: Some(INGESTED_IDS),
            metrics: Arc::new(DefaultMetrics),
            traces: Arc::new(Untraced),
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

    /// Reads the trace that a message brings, and hands it on beside what follows from
    /// it, through `traces` (angzarr-ports' tracing port). By default nothing
    /// ([`Untraced`]): a step is known to the subscriber of this process alone, if it
    /// has one. A host whose subscriber has `tracing-opentelemetry`'s layer hands
    /// `angzarr_ports::trace::OpenTelemetry` (feature `opentelemetry-trace`).
    pub fn traces(mut self, traces: Arc<dyn Traces>) -> Settings {
        self.traces = traces;
        self
    }

    /// Judges a stale command's window against `cap` events: a window
    /// longer is the mismatch in every conflict mode (pipeline.md §5).
    /// [`DEFAULT_WINDOW_CAP`] unless told otherwise.
    pub fn window_cap(mut self, cap: u64) -> Settings {
        self.window_cap = cap;
        self
    }

    /// Suspends an event handler whole once `streams` streams stand stopped by
    /// its own failures, for good or by a crash (`suspension`'s module docs):
    /// one number for every handler of the application, and for each on its own
    /// streams alone. [`DEFAULT_SUSPEND_AFTER`] unless told otherwise.
    pub fn suspend_after(mut self, streams: NonZeroU32) -> Settings {
        self.suspend_after = streams;
        self
    }

    /// Gives an event up once its handling has crashed so often ([`DEFAULT_CRASHES`] unless
    /// told otherwise): its handler, or the target of its message, panicked, or its process
    /// ended with nothing else open there. It is then a dead letter, as if it had failed for
    /// good. Until then, and for ever with 0, it is tried again after ever longer pauses, as
    /// after any failure that can pass. A restart counts anew, and so does each copy of the
    /// application.
    pub fn dead_letter_after_crashes(mut self, crashes: u32) -> Settings {
        self.crashes = NonZeroU32::new(crashes);
        self
    }

    /// Publishes what is committed through `publish` ([`crate::Publishes`]), a
    /// broker's driver: what other processes hear of a commit by. The publisher runs
    /// beside the store's event handlers ([`crate::EventHandlers`]): no call waits for
    /// it, each stream is sent in order, and while the broker is away it goes on trying
    /// for as long as it takes, telling the host as of a handler that is held. Each event
    /// waits in the store, under [`crate::PUBLISHER`], until the broker has it; a start
    /// sends what waits, and so does another copy that runs. Nowhere by default.
    ///
    /// **Warning:** only what is saved from then on is sent. What a store had before this
    /// was first given, a handler elsewhere reads from the store as it catches up.
    pub fn publish_to(mut self, publish: Arc<dyn Publishes>) -> Settings {
        self.publish = Some(publish);
        self
    }

    /// The events of `aggregates` come to the event handlers here through `feeds`: a
    /// broker's driver, or another process's own stream of them
    /// ([`Feeds`]). What they carry are the events of one store: this one's, whose
    /// other users commit there too, or, for aggregates that are elsewhere
    /// ([`Registry::remote`]), the one that [`Remote::events`](crate::Remote::events)
    /// reads.
    ///
    /// Each handler has a connection of its own, opened under its name: copies of the
    /// application share a broker's events between them, and whichever saves its
    /// position first has handled the event. One that is down is made again after a
    /// delay, as often as it takes, and the host is told
    /// ([`Report::Disconnected`](angzarr_bus::Report::Disconnected)). May be called again
    /// for the aggregates of another place; those of one broker belong in one call, for
    /// it knows a handler by its name.
    ///
    /// **Warning:** an application of several stores gives each store's handlers the
    /// same names, so a broker would split the events between the stores.
    pub fn fed_by(mut self, aggregates: &[&str], feeds: Arc<dyn Feeds>) -> Settings {
        self.fed.push(FedBy::new(aggregates, feeds));
        self
    }

    /// Retries what may pass as `retry` says ([`OnRetryable::default`] unless
    /// told otherwise; `max_retries = 0` turns it off): a client's command or fact, whose
    /// caller waits, then answers it. An event at its handler has pauses of its own.
    pub fn on_retryable(mut self, retry: OnRetryable) -> Settings {
        self.retry = retry;
        self
    }

    /// Stops a chain of reactions after `hops` (HANDLER-SEND-003): a command, a fact
    /// or a delete that a policy or a reactor sends is one hop further than the event
    /// it answers, and a client's command and an outside fact are at 0. An answer with a message
    /// further than `hops` is not sent, and its event is a dead letter at once, under
    /// `ANGZARR_REASON_HOP_COUNT_EXCEEDED`. One number for the whole application,
    /// [`DEFAULT_MAX_HOPS`] unless told otherwise.
    ///
    /// A chain that is meant to be longer needs a higher one. With one so high that
    /// no chain reaches it, handlers whose messages lead back to each other go on for
    /// ever, and fill the store.
    ///
    /// **Warning:** the limit bounds how long a chain is, not how many messages it
    /// sends. Handlers that send two for each event may double them at each hop.
    pub fn max_hops(mut self, hops: NonZeroU32) -> Settings {
        self.max_hops = hops;
        self
    }

    /// Stores the snapshots each aggregate's state offers as `policy` says
    /// (docs/design/snapshots.md §1): how many events a stream gains
    /// between them, per aggregate (100 unless told otherwise).
    pub fn snapshot_policy(mut self, policy: SnapshotPolicy) -> Settings {
        self.snapshots = policy;
        self
    }

    /// Holds the latest state of each aggregate stream it steps in `cache`, in
    /// snapshot form, so the next step on the stream reads only the events
    /// after it ([`StateCache`]; decision 14.166): filled on demand, within the
    /// byte budget the host gave it. None unless given.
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
    ///
    /// Its clock is read in whole microseconds, and so is the instant that a caller of
    /// the kernel gives with a message: Python's times hold nothing finer, and a time
    /// that an event was recorded at has to come back from there as it was. An instant
    /// in a message of the application's own is the application's, and is not touched.
    pub fn time_with(mut self, time: Arc<dyn Time>) -> Settings {
        self.time = Arc::new(Whole(time));
        self.timed = true;
        self
    }

    /// Bounds a SIMPLE call's wait for the handlers it names
    /// ([`Kernel::handle_sync`](crate::Kernel::handle_sync)) by `deadline`, timed on the kernel's
    /// time, a duration of jiff's or of Rust's own ([`TimeLimit`]). Unset, it is
    /// [`DEFAULT_SYNC_DEADLINE`](crate::DEFAULT_SYNC_DEADLINE) once the
    /// host gives its time ([`Settings::time_with`]), and there is none without
    /// one, whose sleeps end at once and would time out every handler that
    /// does not answer at once.
    pub fn sync_within(mut self, deadline: impl Into<TimeLimit>) -> Settings {
        self.sync_deadline = Some(Some(deadline.into().into()));
        self
    }

    /// Has a SIMPLE call wait for the handlers it names for as long as they
    /// take, in place of [`Settings::sync_within`].
    pub fn sync_without_limit(mut self) -> Settings {
        self.sync_deadline = Some(None);
        self
    }

    /// Has every ingester know what was handed in to it for `kept`, by the host's time: a
    /// record that comes again within that is confirmed and not sent, whichever stream it
    /// names then. 30 days until given. After that a repeat is sent again, and only the
    /// stream that has the fact still knows it. An id is a row in the store, and may be
    /// personal data: it stays for as long, also once the stream is deleted.
    pub fn ingested_ids_within(mut self, kept: impl Into<TimeLimit>) -> Settings {
        self.ingested_ids = Some(kept.into().into());
        self
    }

    /// Has every ingester know what was handed in to it for ever, in place of
    /// [`Settings::ingested_ids_within`].
    pub fn ingested_ids_for_ever(mut self) -> Settings {
        self.ingested_ids = None;
        self
    }

    /// Gives a call of business logic up once it has run for `limit`: an
    /// aggregate's, a policy's, a reactor's (its verdict and its effect
    /// together) or a projector's. Until given, it is waited for as long as it
    /// takes. Its caller is answered `ANGZARR_REASON_HANDLER_UNAVAILABLE`, to
    /// send the same again; an event handler's event is its dead letter at once.
    /// Whether the call did anything outside angzarr is not known then: it is
    /// made again, as after a crash. A call that still runs has the component not
    /// asked about the same stream until it has ended.
    ///
    /// It takes the host's time ([`Settings::time_with`]) and its executor
    /// ([`Settings::spawn_on`]): without either there is no limit on a component
    /// here. With both, each such call is a task of its own. Logic that blocks
    /// its thread keeps that thread until it ends, so the executor needs more
    /// than one; on a single thread only a call that waits is given up.
    ///
    /// An aggregate that another process has is waited for by a limit of its own
    /// ([`Remote::limit`](crate::Remote::limit)).
    pub fn logic_within(mut self, limit: impl Into<TimeLimit>) -> Settings {
        self.logic_within = Some(limit.into().into());
        self
    }

    /// Waits for a call of business logic for as long as it takes, in place of
    /// [`Settings::logic_within`]. What one component is given of its own
    /// ([`Settings::component_within`]) stays.
    pub fn logic_without_limit(mut self) -> Settings {
        self.logic_within = None;
        self
    }

    /// [`Settings::logic_within`] of one `component` alone, by the name it is
    /// registered as.
    pub fn component_within(
        mut self,
        component: impl Into<String>,
        limit: impl Into<TimeLimit>,
    ) -> Settings {
        let limit = limit.into().into();
        self.components_within.insert(component.into(), Some(limit));
        self
    }

    /// [`Settings::logic_without_limit`] of one `component` alone, in place of
    /// [`Settings::component_within`].
    pub fn component_without_limit(mut self, component: impl Into<String>) -> Settings {
        self.components_within.insert(component.into(), None);
        self
    }

    /// Says that the handler registered as the reactor `component` gives each of its
    /// calls up after `limit` itself, as one that calls another process does: nothing
    /// here ends a call by it. Its copies wait by it for one that ended at work
    /// (reactors.md section 6).
    pub fn reactor_gives_up_after(
        mut self,
        component: impl Into<String>,
        limit: impl Into<TimeLimit>,
    ) -> Settings {
        let limit = limit.into().into();
        self.given_up_after.insert(component.into(), limit);
        self
    }

    /// Has the policy or reactor `component`, by the name it is registered as, begin a
    /// stream that is new to it at the first event recorded at `start` or after
    /// (event-receivers.md §1.1): one that must not act on old events. Until given, it
    /// is handed the whole history, as a projector is, which takes no start time.
    ///
    /// It is a fixed instant, the same at every start of the application. The time of
    /// each start in its place passes over whatever was recorded while the application
    /// was down, of each stream new to the component.
    ///
    /// A name that is no policy's or reactor's here, a projector's or a misspelt one,
    /// has no effect, and [`Kernel::new`](crate::Kernel::new) does not say so. A host
    /// that starts an App (`angzarr-embedded-host`) is refused it at the start.
    ///
    /// **Warning:** give it before the component first runs. Given later, a stream whose
    /// very first event for that component is on the DLQ, and older than `start`, counts
    /// as new: that event is passed over, and is never handled. Its dead letter
    /// disappears once a later event of the stream is handled. Nothing prevents it.
    pub fn component_handles_from(
        mut self,
        component: impl Into<String>,
        start: Timestamp,
    ) -> Settings {
        self.start_times.insert(component.into(), start);
        self
    }

    /// Has the policy, projector or reactor `component`, by the name it is registered as,
    /// work on `streams` streams at once, one event of each: [`DEFAULT_STREAMS_AT_ONCE`]
    /// until given. More help one that waits long for something outside. Fed by a broker,
    /// it never works on more than the events that it may hold unfinished.
    ///
    /// Any other name has no effect, and [`Kernel::new`](crate::Kernel::new) does not say
    /// so. A host that starts an App (`angzarr-embedded-host`) is refused it at the start.
    pub fn component_streams_at_once(
        mut self,
        component: impl Into<String>,
        streams: NonZeroUsize,
    ) -> Settings {
        self.streams_at_once.insert(component.into(), streams);
        self
    }

    /// Runs on `spawn`, the host's executor, each call of business logic that
    /// has a limit ([`Settings::logic_within`]). Until given, every call runs
    /// where it is made, and none has a limit.
    pub fn spawn_on(mut self, spawn: Arc<dyn Spawn>) -> Settings {
        self.spawn = Some(spawn);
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

    /// What traces are read and handed on through ([`Settings::traces`]).
    pub fn traced_by(&self) -> &Arc<dyn Traces> {
        &self.traces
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

    /// How many streams stopped by an event handler suspend it
    /// ([`Settings::suspend_after`]).
    pub fn suspended_after(&self) -> NonZeroU32 {
        self.suspend_after
    }

    /// How many crashes over one event make it a dead letter
    /// ([`Settings::dead_letter_after_crashes`]); none, no number does.
    pub fn crashes(&self) -> Option<NonZeroU32> {
        self.crashes
    }

    /// How long an ingester knows what came in; none, for ever
    /// ([`Settings::ingested_ids_within`]).
    pub(crate) fn ingested_ids_kept(&self) -> Option<SignedDuration> {
        self.ingested_ids
    }

    /// How many hops a message may be from what began its chain
    /// ([`Settings::max_hops`]).
    pub(crate) fn hop_limit(&self) -> NonZeroU32 {
        self.max_hops
    }

    /// How long a SIMPLE call waits for the handlers it names
    /// ([`Settings::sync_within`]).
    pub fn sync_deadline(&self) -> Option<SignedDuration> {
        self.sync_deadline
            .unwrap_or_else(|| self.timed.then_some(super::sync::DEFAULT_SYNC_DEADLINE))
    }

    /// How long a call of `component` may take, if there is a limit and a time
    /// to measure it ([`Settings::component_within`],
    /// [`Settings::logic_within`]).
    pub(crate) fn limit_of(&self, component: &str) -> Option<Duration> {
        let own = self.components_within.get(component);
        let limit = own.copied().unwrap_or(self.logic_within);
        limit.filter(|_| self.timed)
    }

    /// How long a call of the reactor `component` may take, whoever ends it: its
    /// limit here, or its handler's own ([`Settings::reactor_gives_up_after`]).
    pub(crate) fn reactor_limit(&self, component: &str) -> Option<Duration> {
        let own = || self.given_up_after.get(component).copied();
        self.limit_of(component).or_else(own)
    }

    /// The start time of `component`, if it has one
    /// ([`Settings::component_handles_from`]).
    pub(crate) fn start_time(&self, component: &str) -> Option<Timestamp> {
        self.start_times.get(component).copied()
    }

    /// How many streams the event handler `component` works on at once
    /// ([`Settings::component_streams_at_once`]).
    pub fn streams_at_once(&self, component: &str) -> NonZeroUsize {
        let own = self.streams_at_once.get(component);
        own.copied().unwrap_or(DEFAULT_STREAMS_AT_ONCE)
    }

    /// Whether the host gave its time ([`Settings::time_with`]).
    pub(crate) fn is_timed(&self) -> bool {
        self.timed
    }

    /// The host's executor ([`Settings::spawn_on`]).
    pub(crate) fn spawner(&self) -> Option<&dyn Spawn> {
        self.spawn.as_deref()
    }

    /// What brings events from outside ([`Settings::fed_by`]).
    pub(crate) fn fed(&self) -> &[FedBy] {
        &self.fed
    }

    /// Where what is committed is published ([`Settings::publish_to`]).
    pub(crate) fn publishes(&self) -> Option<&Arc<dyn Publishes>> {
        self.publish.as_ref()
    }
}

/// The host's time, its clock read in whole microseconds ([`Settings::time_with`]).
struct Whole(Arc<dyn Time>);

impl Time for Whole {
    fn sleep(&self, after: Duration) -> BoxFuture<'_, ()> {
        self.0.sleep(after)
    }

    fn now(&self) -> Timestamp {
        whole(self.0.now())
    }

    fn steady(&self) -> Duration {
        self.0.steady()
    }

    fn draw(&self) -> f64 {
        self.0.draw()
    }
}

/// `at` without what is finer than a microsecond: what every time is made of that angzarr
/// gives an event or a handler.
pub(crate) fn whole(at: Timestamp) -> Timestamp {
    Timestamp::from_microsecond(at.as_microsecond()).unwrap_or(at)
}

#[cfg(test)]
#[path = "settings.test.rs"]
mod tests;
