//! [`AppBuilder`]: an application being built from its parts, and its start.

use std::collections::{BTreeMap, BTreeSet};
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_coordinator::Exposure;
use angzarr_embedded::angzarr_bus::event_hub::Feeds;
use angzarr_embedded::angzarr_ports::metrics::Metrics;
use angzarr_embedded::angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_embedded::angzarr_ports::trace::Traces;
use angzarr_embedded::{
    Backoff, DeadLetterStore, EventHandlers, Misconfigured, OnRetryable, Publishes, Settings,
    SnapshotPolicy, Spawn, StateCache, TimeLimit, Timestamp, WriteWatches,
};
use angzarr_proto::v1::{ComponentKind, RuntimeCondition};
use coded_diagnostic::Report;

use crate::app::App;
use crate::by_age::PutBackAfter;
use crate::door::Door;
use crate::error::HostError;
use crate::host::Host;
use crate::open::Opening;
use crate::spawn::OffWorker;
use crate::stores::Stores;

/// How long a call of business logic may take, until the host says otherwise.
pub(crate) const LOGIC_WITHIN: Duration = Duration::from_secs(30);

/// An [`App`] being built from its parts: its registry, its [`Stores`],
/// the host's time ([`App::builder`]) and the kernel's settings, each the
/// kernel's default until set, as [`Kernel`](angzarr_embedded::Kernel)'s are.
/// [`AppBuilder::start`] starts it.
pub struct AppBuilder<R: Stores> {
    pub(crate) host: Host,
    /// What its kernels run on, its registry among it.
    pub(crate) settings: Settings,
    pub(crate) stores: R,
    /// Whether business code may block its thread
    /// ([`AppBuilder::business_may_block`]).
    pub(crate) may_block: bool,
    /// The backoff a held stream is tried again on, and a medium that refused
    /// a write is tested on ([`AppBuilder::retry_on`]).
    pub(crate) retry: Backoff,
    /// The host's report callback ([`AppBuilder::on_serve_report`]).
    pub(crate) serve_report: crate::report::OnReport,
    pub(crate) exposure: Exposure,
    /// The host's spawner ([`AppBuilder::spawn_on`]): none until given, and
    /// an application given none is refused at start.
    pub(crate) spawn: Option<Arc<dyn Spawn>>,
    /// The runtime's own conditions (decision 14.164): STARTING until the
    /// start is done ([`AppBuilder::runtime_conditions`]).
    pub(crate) conditions: RuntimeConditions,
    /// The wedge bound's multiple of the store's lock wait
    /// ([`AppBuilder::wedged_write_factor`]).
    pub(crate) wedged_write_factor: u32,
    /// How long a call of business logic may take ([`AppBuilder::logic_within`]).
    pub(crate) logic_within: Option<Duration>,
    /// The components that have a limit of their own
    /// ([`AppBuilder::component_within`]).
    pub(crate) components_within: BTreeMap<String, Option<Duration>>,
    /// The settings last given a count of zero, by name.
    pub(crate) zeroes: BTreeSet<&'static str>,
    /// The policies and reactors that have a start time
    /// ([`AppBuilder::component_handles_from`]).
    pub(crate) start_times: BTreeMap<String, Timestamp>,
    /// How many streams each handler that was given a number works on at once
    /// ([`AppBuilder::component_streams_at_once`]).
    pub(crate) streams_at_once: BTreeMap<String, u16>,
    /// The age that dead letters are put back at
    /// ([`AppBuilder::put_back_after`]).
    pub(crate) put_back_after: Option<PutBackAfter<R::Store>>,
    /// How many calls each aggregate has room for
    /// ([`AppBuilder::calls_at_once`]).
    pub(crate) room: NonZeroUsize,
    /// The components that the config says are in the program
    /// ([`Configured::stores`](crate::Configured::stores)).
    pub(crate) in_program: Vec<String>,
}

impl<R: Stores> AppBuilder<R> {
    /// The remote components' host: none until given ([`Host::none`]). With one
    /// that a process is attached to ([`Host::attach`]) come the runtime's
    /// conditions, which that process is among: ask for them
    /// ([`AppBuilder::runtime_conditions`]) after this.
    pub fn host(mut self, host: Host) -> AppBuilder<R> {
        if let Some(conditions) = &host.conditions {
            self.conditions = conditions.clone();
        }
        self.host = host;
        self
    }

    /// The backoff an event handler tries a held stream again on, for as long
    /// as its failure lasts (decision 14.195), and a store whose medium
    /// refused a write is tested on until it takes them again (decision
    /// 14.200; `health.md` §4), back to the first once work lands: each wait
    /// the curve's delay for the attempt ([`Backoff::delay`]), its jitter
    /// drawn from the host's time and waited out on it.
    /// Until given, gRPC's connection backoff (`crate::report::RETRY`).
    pub fn retry_on(mut self, backoff: Backoff) -> AppBuilder<R> {
        self.retry = backoff;
        self
    }

    /// The wedge bound, as a multiple of a store's lock wait (decision
    /// 14.164; angzarr-project's `health.md` §4), each store's own: a write
    /// of this application holding a store's write lock for `factor` of its
    /// lock waits sets WRITER_WEDGED, naming the store, taking liveness
    /// down, and its writes answering
    /// contention for as long, none of them holding the lock, set
    /// STORE_LOCKED, which takes no status down ([`crate::wedged`]). 3 until
    /// given; a host's config refuses one below 2 when it is loaded
    /// (`store.wedged_write_factor`), and one given here is taken as at
    /// least 2.
    pub fn wedged_write_factor(mut self, factor: u32) -> AppBuilder<R> {
        self.wedged_write_factor = factor.max(angzarr_embedded::LEAST_WEDGED_WRITE_FACTOR);
        self
    }

    /// The host's report callback: told each event a handler failed and what
    /// became of it, and what a stop left
    /// ([`crate::report::Report`]). Called on the handler's task, as each
    /// happens: it must not block. Until given, told nothing. Whether given
    /// or not, each event failed, and each handler suspended, is logged (`angzarr_embedded::log::BUS`).
    pub fn on_serve_report(
        mut self,
        report: impl Fn(&crate::report::Report<'_>) + Send + Sync + 'static,
    ) -> AppBuilder<R> {
        self.serve_report = crate::report::logged(Arc::new(report));
        self
    }

    /// What the kernel measures through ([`Settings::metrics`]): the global
    /// OpenTelemetry meter provider's until given.
    pub fn metrics(mut self, metrics: Arc<dyn Metrics>) -> AppBuilder<R> {
        self.settings = self.settings.metrics(metrics);
        self
    }

    /// How the trace that a message brings is read, and handed on beside what follows
    /// from it: to the application's own components, its children and a coordinator
    /// elsewhere ([`Settings::traces`]). Nothing is, until given. The steps themselves
    /// are `tracing`'s spans, under the target
    /// [`STEP`](angzarr_embedded::trace_steps::STEP), and need no more than a
    /// subscriber.
    ///
    /// An application installs the subscriber and the exporter, once, before it starts
    /// anything, and for the whole process: one that is set for some threads alone loses
    /// the steps that end on SQLite's. It gives this the feature `opentelemetry-trace`'s implementation:
    ///
    /// ```ignore
    /// let tracer = provider.tracer("shop"); // opentelemetry_sdk's, on the exporter
    /// // Without its location, a step holds no source path of whoever built the program.
    /// let steps = tracing_opentelemetry::layer().with_location(false);
    /// tracing_subscriber::registry()
    ///     .with(steps.with_tracer(tracer))
    ///     .init();
    /// let app = App::builder(store, registry, TokioTime::new())
    ///     .traces(Arc::new(angzarr_ports::trace::OpenTelemetry));
    /// ```
    pub fn traces(mut self, traces: Arc<dyn Traces>) -> AppBuilder<R> {
        self.settings = self.settings.traces(traces);
        self
    }

    /// The broker's driver that what is committed is published through, for the
    /// handlers of other processes ([`Settings::publish_to`], where a warning is). No
    /// call waits for it, and it is tried for as long as it is away, told as a handler
    /// that is held ([`AppBuilder::on_serve_report`]), under the name [`PUBLISHER`]. What
    /// is left at a stop is sent at the next start, or by another copy that runs.
    /// Nowhere until given.
    ///
    /// [`PUBLISHER`]: angzarr_embedded::PUBLISHER
    pub fn publish_to(mut self, publish: Arc<dyn Publishes + Send + Sync>) -> AppBuilder<R> {
        self.settings = self.settings.publish_to(publish);
        self
    }

    /// What brings the event handlers here the events of `aggregates` from outside the
    /// process ([`Settings::fed_by`], where a warning is): those of another program's,
    /// registered as elsewhere and read there ([`Remote::events`]), or those that
    /// another copy of the application commits to the same store. None until given.
    ///
    /// [`Remote::events`]: angzarr_embedded::Remote::events
    pub fn fed_by(mut self, aggregates: &[&str], feeds: Arc<dyn Feeds>) -> AppBuilder<R> {
        self.settings = self.settings.fed_by(aggregates, feeds);
        self
    }

    /// How long a SIMPLE call waits for the handlers it names
    /// ([`Settings::sync_within`]), a duration of jiff's or of Rust's own
    /// ([`TimeLimit`]): the kernel's default until given. Zero is refused at
    /// start ([`Misconfigured::ZeroLimit`]).
    pub fn sync_within(mut self, deadline: impl Into<TimeLimit>) -> AppBuilder<R> {
        self.settings = self.settings.sync_within(deadline);
        self
    }

    /// Has a SIMPLE call wait for the handlers it names for as long as they
    /// take ([`Settings::sync_without_limit`]).
    pub fn sync_without_limit(mut self) -> AppBuilder<R> {
        self.settings = self.settings.sync_without_limit();
        self
    }

    /// How long a call of business logic may take before it is given up
    /// ([`Settings::logic_within`]): 30 seconds until given. It is timed on
    /// the host's time and runs on the host's spawner, so a call that blocks
    /// can be given up where the spawner has another thread. It is not the limit
    /// of a component that the application's [`Host`] launched, whose calls end
    /// after its `call_timeout_ms`
    /// ([`Supervision`](crate::config::Supervision)). Zero is refused at start
    /// ([`Misconfigured::ZeroLimit`]).
    pub fn logic_within(mut self, limit: impl Into<TimeLimit>) -> AppBuilder<R> {
        self.logic_within = Some(limit.into().into());
        self
    }

    /// Lets a call of business logic take as long as it takes
    /// ([`Settings::logic_without_limit`]): not the 30 seconds that it has
    /// until this or [`AppBuilder::logic_within`] is given.
    pub fn logic_without_limit(mut self) -> AppBuilder<R> {
        self.logic_within = None;
        self
    }

    /// [`AppBuilder::logic_within`] of one `component` alone, by the name it is
    /// registered as. A name that nothing here has is refused at start
    /// ([`Misconfigured::UnknownComponent`]), and so is an ingester's: its reads
    /// have no limit. Zero is refused as [`AppBuilder::logic_within`]'s is.
    pub fn component_within(
        mut self,
        component: impl Into<String>,
        limit: impl Into<TimeLimit>,
    ) -> AppBuilder<R> {
        let limit = limit.into().into();
        self.components_within.insert(component.into(), Some(limit));
        self
    }

    /// [`AppBuilder::logic_without_limit`] of one `component` alone, in place of
    /// [`AppBuilder::component_within`], and refused at start for the same names.
    pub fn component_without_limit(mut self, component: impl Into<String>) -> AppBuilder<R> {
        self.components_within.insert(component.into(), None);
        self
    }

    /// Has one policy or reactor, `component` by the name it is registered as, begin a
    /// stream that is new to it at the first event recorded at `start` or after
    /// ([`Settings::component_handles_from`]): a fixed instant, the same at every start
    /// of the application, never the time of the start. Until given, it is handed the
    /// whole history. A stream that it has begun goes on from its position. Any other
    /// name is refused at start ([`Misconfigured::NoStartTime`]), a projector's
    /// too, which needs the whole history.
    ///
    /// **Warning:** give it before the component first runs. Given later, a stream whose
    /// very first event for that component is on the DLQ, and older than `start`, counts
    /// as new: that event is passed over, and is never handled. Its dead letter
    /// disappears once a later event of the stream is handled. Nothing prevents it.
    pub fn component_handles_from(
        mut self,
        component: impl Into<String>,
        start: Timestamp,
    ) -> AppBuilder<R> {
        self.start_times.insert(component.into(), start);
        self
    }

    /// Has one policy, projector or reactor, `component` by the name it is registered as,
    /// work on `streams` streams at once, one event of each
    /// ([`Settings::component_streams_at_once`]): 8 until given. Any other component's
    /// name, or one that nothing here has, is refused at start
    /// ([`Misconfigured::HandlesNoEvents`]), and so is zero ([`Misconfigured::ZeroLimit`]).
    pub fn component_streams_at_once(
        mut self,
        component: impl Into<String>,
        streams: u16,
    ) -> AppBuilder<R> {
        self.streams_at_once.insert(component.into(), streams);
        self
    }

    /// How many calls from outside each aggregate has under way at most: one more
    /// is turned away at once, `ANGZARR_REASON_COMPONENT_BUSY`, which may be sent
    /// again. What the application's own policies send is not counted. 256 until
    /// given.
    /// Zero is refused at start ([`Misconfigured::ZeroLimit`]).
    pub fn calls_at_once(mut self, room: usize) -> AppBuilder<R> {
        if let Some(room) = self.counted("calls_at_once", NonZeroUsize::new(room)) {
            self.room = room;
        }
        self
    }

    /// The longest window a stale command is judged against
    /// ([`Settings::window_cap`]): the kernel's default until given.
    pub fn window_cap(mut self, cap: u64) -> AppBuilder<R> {
        self.settings = self.settings.window_cap(cap);
        self
    }

    /// How many streams an event handler may stop at before it is suspended
    /// ([`Settings::suspend_after`]), until an operator resumes it
    /// ([`App::resume`]): the kernel's default until given.
    /// Zero is refused at start ([`Misconfigured::ZeroLimit`]).
    pub fn suspend_after(mut self, streams: u32) -> AppBuilder<R> {
        if let Some(streams) = self.counted("suspend_after", NonZeroU32::new(streams)) {
            self.settings = self.settings.suspend_after(streams);
        }
        self
    }

    /// How long each ingester knows what was handed in to it
    /// ([`Settings::ingested_ids_within`]): 30 days until given.
    pub fn ingested_ids_within(mut self, kept: impl Into<TimeLimit>) -> AppBuilder<R> {
        self.settings = self.settings.ingested_ids_within(kept);
        self
    }

    /// Has every ingester know what was handed in to it for ever
    /// ([`Settings::ingested_ids_for_ever`]).
    pub fn ingested_ids_for_ever(mut self) -> AppBuilder<R> {
        self.settings = self.settings.ingested_ids_for_ever();
        self
    }

    /// Puts each dead letter back by itself once its latest failure is `age` old
    /// (BUS-STUCK-005), as an operator does ([`App::put_back`]), again and again
    /// until its event is handled, which has the stream go on with what waits behind
    /// it; that of a permanent failure never. Off until
    /// given; an age of zero is refused at start
    /// ([`HostError::Register`]).
    ///
    /// It takes one task for each open store, on the host's spawner, which sleeps
    /// on the host's time until the first is due. A dead letter that came due while
    /// the application was down is put back as its store opens, and those due
    /// together one after the other: after a long outage they are many. One kept
    /// by a build that did not say yet whether its failure can pass counts as
    /// permanent. Setting the computer's clock loses none: it may have one put back
    /// early, or, set back, at most one age late.
    ///
    /// One after the other means that one whose handler, or the target of its
    /// handler's command, hangs holds up every other dead letter of that store, other
    /// handlers' too: for as long as the handler's limit is
    /// ([`AppBuilder::logic_within`], [`AppBuilder::component_within`]), again at each
    /// age, and as many times over as there are such dead letters. Without a limit
    /// it holds them up for good.
    pub fn put_back_after(mut self, age: impl Into<TimeLimit>) -> AppBuilder<R>
    where
        R::Store: DeadLetterStore,
    {
        self.put_back_after = Some(PutBackAfter::new(age.into().into()));
        self
    }

    /// Whether the application's business code (an aggregate's decide, a
    /// policy) may block its thread: true until told otherwise. While it
    /// may, each poll of a call on a multi-threaded runtime hands the
    /// worker's other tasks on first (`tokio::task::block_in_place`), so a
    /// block stalls no other stream's command; an application whose
    /// business code never blocks says `false`, and its calls are polled
    /// as any future is, with no thread handed work.
    pub fn business_may_block(mut self, may_block: bool) -> AppBuilder<R> {
        self.may_block = may_block;
        self
    }

    /// How a step's retryable failure is retried ([`Settings::on_retryable`]).
    pub fn on_retryable(mut self, retry: OnRetryable) -> AppBuilder<R> {
        self.settings = self.settings.on_retryable(retry);
        self
    }

    /// How many hops a message may be from the client's or outside message that began
    /// its chain ([`Settings::max_hops`]), one number for the whole application: what
    /// a policy or a reactor would send further is not sent, and the event that it
    /// answered is a dead letter. 100 until given.
    ///
    /// **Warning:** the limit bounds how long a chain is, not how many messages it
    /// sends. Handlers that send two for each event may double them at each hop.
    /// Zero is refused at start ([`Misconfigured::ZeroLimit`]).
    pub fn max_hops(mut self, hops: u32) -> AppBuilder<R> {
        if let Some(hops) = self.counted("max_hops", NonZeroU32::new(hops)) {
            self.settings = self.settings.max_hops(hops);
        }
        self
    }

    /// Keeps the latest state of each aggregate stream its kernels step in
    /// memory, in snapshot form, within `budget` bytes across every store,
    /// least recently used first out (decision 14.166; [`StateCache`]): filled
    /// on demand, never warmed at a start. None until given.
    pub fn state_cache(mut self, budget: usize) -> AppBuilder<R> {
        self.settings = self.settings.state_cache(StateCache::new(budget));
        self
    }

    /// Which of the snapshots each aggregate's state offers are stored, per
    /// aggregate ([`Settings::snapshot_policy`]): every 100 events until given.
    pub fn snapshot_policy(mut self, snapshots: SnapshotPolicy) -> AppBuilder<R> {
        self.settings = self.settings.snapshot_policy(snapshots);
        self
    }

    /// Who may reach each aggregate from outside, by the aggregate, for
    /// every edge in front of the application to ask ([`App::exposure`]):
    /// nobody, until given.
    pub fn exposed(mut self, exposure: Exposure) -> AppBuilder<R> {
        self.exposure = exposure;
        self
    }

    /// That the config says its program has the components `names`.
    pub(crate) fn in_program(mut self, names: Vec<String>) -> AppBuilder<R> {
        self.in_program = names;
        self
    }

    /// The application, started. Refused ([`HostError::Register`], its
    /// cause [`Misconfigured::NoSpawner`]) when it was given no spawner ([`AppBuilder::spawn_on`]), before
    /// anything of it runs: its host's children stopped and its stores
    /// closed again first ([`App::shutdown`]). Then each store
    /// [`Stores::at_start`] names is opened: one that refuses its open
    /// (migrations pending, a backup it cannot create, damage, a file it
    /// may not open: any [`StoreError`](angzarr_embedded::StoreError)) fails the start with
    /// [`HostError::Store`], carrying the refusal, never
    /// retried, the host's children stopped and its stores closed again
    /// first (decision 14.164, C-1194).
    ///
    /// Its event handlers run on tasks of their own beside each store from
    /// its opening, fed by its commits, each stream in order; no call waits
    /// for one but those that name it ([`App::handle_sync`]).
    ///
    /// Each handler is handed at once what was saved for it and it has not had:
    /// what a stop, a crash or a suspension since lifted left. A reactor's verdict
    /// is asked first, as always. What was saved for no such handler (recorded
    /// before the handler was added, imported, or written by another program) is
    /// handed with its stream's next event, or at a catch-up an operator
    /// triggers ([`App::catch_up`]).
    ///
    /// A time limit of zero, a limit for a component that is not there
    /// ([`AppBuilder::component_within`]), a start time for what is no policy or
    /// reactor ([`AppBuilder::component_handles_from`]), a number of streams at once for
    /// what handles no events ([`AppBuilder::component_streams_at_once`]), an age of zero
    /// ([`AppBuilder::put_back_after`]), and a handler that cannot be fed (one with no aggregate to handle, or of
    /// another application's, or a policy or reactor of one that is nowhere)
    /// fails the start with why, a handler's a [`Misconfigured`]
    /// ([`HostError::Register`]): no application runs with half its
    /// components, the host's children stopped and its stores closed again
    /// first ([`App::shutdown`]). So does an entry of its config that names nothing which it
    /// has ([`HostError::NotRegistered`]).
    ///
    /// Its runtime conditions ([`AppBuilder::runtime_conditions`]) hold
    /// STARTING until all of that is done, and are cleared of it only
    /// then: an application refused at start never reports ready.
    pub async fn start(self) -> Result<App<R>, HostError> {
        (self.settings.measured_by()).conditions(&self.conditions);
        (self.settings.registry().catalog()).report_upcasters(&self.conditions);
        let wrong = self.not_registered().or_else(|| {
            let cause = Report::of(&self.wrong_setting()?);
            Some(HostError::Register { cause })
        });
        let Some(spawn) = self.spawn else {
            self.conditions.set(RuntimeCondition::Stopping, "", None);
            self.host.shutdown().await;
            let _closed = self.stores.close_opened().await;
            return Err(HostError::Register {
                cause: Report::of(&Misconfigured::NoSpawner),
            });
        };
        let settings = match self.logic_within {
            Some(limit) => self.settings.logic_within(limit),
            None => self.settings.logic_without_limit(),
        };
        let mut settings = settings.spawn_on(Arc::new(OffWorker {
            spawn: Arc::clone(&spawn),
            may_block: self.may_block,
        }));
        for launched in self.host.names() {
            settings = settings.component_without_limit(launched);
            if let Some(reactor) = self.host.reactor(launched) {
                settings = settings.reactor_gives_up_after(launched, reactor.call_timeout());
            }
        }
        for (component, limit) in self.components_within {
            settings = match limit {
                Some(limit) => settings.component_within(component, limit),
                None => settings.component_without_limit(component),
            };
        }
        for (component, start) in self.start_times {
            settings = settings.component_handles_from(component, start);
        }
        for (component, streams) in self.streams_at_once {
            if let Some(streams) = NonZeroUsize::new(streams.into()) {
                settings = settings.component_streams_at_once(component, streams);
            }
        }
        let app = App {
            host: self.host,
            may_block: self.may_block,
            opening: Opening {
                settings: Arc::new(settings),
                watches: WriteWatches::new(self.conditions.clone()),
                conditions: self.conditions,
                wedged_write_factor: self.wedged_write_factor,
                backoff: self.retry,
                spawn,
                report: self.serve_report,
                may_block: self.may_block,
            },
            stores: self.stores,
            put_back_after: self.put_back_after,
            exposure: self.exposure,
            opened: Mutex::new(Vec::new()),
            door: Door::new(self.room),
            stopping: Default::default(),
            closed: Default::default(),
        };
        if let Err(refused) = app.admitted(wrong) {
            app.shutdown(Duration::ZERO).await;
            return Err(refused);
        }
        if let Err(refused) = app.opened_at_start().await {
            app.shutdown(Duration::ZERO).await;
            return Err(refused);
        }
        app.opening.conditions.clear(RuntimeCondition::Starting, "");
        Ok(app)
    }

    /// The first component that the config says is in the program, and is not.
    fn not_registered(&self) -> Option<HostError> {
        let registry = self.settings.registry();
        let mut names = self.in_program.iter();
        let aggregate = names.find(|name| registry.kind_of(name).is_none())?.clone();
        Some(HostError::NotRegistered { aggregate })
    }

    /// The first setting that was not meant: of a component that is not there or does no
    /// such thing, or a limit of zero.
    fn wrong_setting(&self) -> Option<Misconfigured> {
        let unknown = self.unknown_component();
        let unknown = unknown.map(|component| Misconfigured::UnknownComponent { component });
        let no_handler = || self.no_start_time().or_else(|| self.no_handler());
        (unknown.or_else(no_handler)).or_else(|| self.zero_limit())
    }

    /// The first component given a start time, and no policy or reactor.
    fn no_start_time(&self) -> Option<Misconfigured> {
        use ComponentKind::{Policy, Reactor};
        let registry = self.settings.registry();
        let begins = |name: &str| matches!(registry.kind_of(name), Some(Policy | Reactor));
        let component = self.start_times.keys().find(|name| !begins(name))?.clone();
        Some(Misconfigured::NoStartTime { component })
    }

    /// The first component given a number of streams at once, and no event handler.
    fn no_handler(&self) -> Option<Misconfigured> {
        let registry = self.settings.registry();
        let handles = |name: &str| registry.event_handlers().any(|one| one == name);
        let mut given = self.streams_at_once.keys();
        let component = given.find(|name| !handles(name))?.clone();
        Some(Misconfigured::HandlesNoEvents { component })
    }

    /// The count that `setting` was `given`, none for zero, which the start refuses
    /// unless another is given.
    fn counted<N>(&mut self, setting: &'static str, given: Option<N>) -> Option<N> {
        match given {
            Some(_) => self.zeroes.remove(setting),
            None => self.zeroes.insert(setting),
        };
        given
    }

    /// The first limit of zero.
    fn zero_limit(&self) -> Option<Misconfigured> {
        let whole = [
            ("logic_within", self.logic_within),
            (
                "sync_within",
                (self.settings.sync_deadline()).map(|limit| TimeLimit::from(limit).into()),
            ),
        ];
        let whole = whole.map(|(limit, set)| (limit.to_string(), set));
        let zeroes = self.zeroes.iter();
        let zeroes = zeroes.map(|name| (name.to_string(), Some(Duration::ZERO)));
        let each = self.components_within.iter();
        let each = each.map(|(name, set)| (format!("component_within({name})"), *set));
        let none = self
            .streams_at_once
            .iter()
            .filter(|(_, streams)| **streams == 0);
        let none = none.map(|(name, _)| {
            let setting = format!("component_streams_at_once({name})");
            (setting, Some(Duration::ZERO))
        });
        let mut limits = whole.into_iter().chain(zeroes).chain(each).chain(none);
        let (limit, _) = limits.find(|(_, set)| *set == Some(Duration::ZERO))?;
        Some(Misconfigured::ZeroLimit { limit })
    }

    /// The first component given a limit that the application does not run, or
    /// whose calls have none.
    fn unknown_component(&self) -> Option<String> {
        let registry = self.settings.registry();
        let limits = |name: &&String| {
            let kind = registry.kind_of(name);
            kind.is_some_and(|kind| kind != ComponentKind::Ingester)
        };
        let mut limited = self.components_within.keys();
        limited.find(|name| !limits(name)).cloned()
    }
}

impl<R: Stores> AppBuilder<R> {
    /// The host's spawner, which runs every task the application hands off
    /// (its event handlers'): required, as angzarr starts no runtime, thread or
    /// task of its own, and [`AppBuilder::start`] refuses an application
    /// given none ([`Misconfigured::NoSpawner`]). Its tasks use tokio's
    /// timer and sockets, so it runs them within a tokio runtime, as
    /// [`crate::TokioSpawn`] does.
    pub fn spawn_on(mut self, spawn: Arc<dyn Spawn>) -> AppBuilder<R> {
        self.spawn = Some(spawn);
        self
    }

    /// The runtime's conditions, those of the host in place of new ones
    /// ([`RuntimeConditions::starting`]): for a server that is bound, and says that the
    /// application starts, before its store is there to build one of. After
    /// [`AppBuilder::host`], which brings those of a process attached to.
    pub fn conditions(mut self, conditions: RuntimeConditions) -> AppBuilder<R> {
        self.conditions = conditions;
        self
    }

    /// The runtime's own conditions (decision 14.164), shared: what the
    /// host hands its server's health before it binds
    /// (angzarr-coordinator-grpc's `Server::runtime`), so the runtime's
    /// names are registered, readiness NOT_SERVING (STARTING) and liveness
    /// SERVING, while [`AppBuilder::start`] opens its stores. The started
    /// [`App`] sets and clears the same conditions
    /// ([`App::runtime_conditions`]).
    pub fn runtime_conditions(&self) -> RuntimeConditions {
        self.conditions.clone()
    }
}

impl<R: Stores> App<R> {
    /// Whether it can run as it was built, `wrong` why what it was given
    /// cannot be; else why not.
    fn admitted(&self, wrong: Option<HostError>) -> Result<(), HostError> {
        if let Some(refused) = wrong {
            return Err(refused);
        }
        let register = |cause| HostError::Register { cause };
        if let Some(after) = &self.put_back_after {
            (after.admitted()).map_err(|refused| register(Report::of(&refused)))?;
        }
        EventHandlers::admitted(&self.opening.settings)
            .map_err(|refused| register(Report::of(&refused)))
    }
}
