//! The application: an [`App`] built from its parts ([`App::builder`]: a
//! registry, where its streams are kept ([`Stores`]), and the kernel's
//! settings and ports), from its config with the host's own store
//! ([`App::from_config`]), or [`run`](crate::run()) from its config, what the CLI's
//! generated `main.rs` calls.
//!
//! ```ignore
//! #[tokio::main]
//! async fn main() -> Result<(), angzarr_embedded_host::HostError> {
//!     // The host's choice of socket directory: the runtime directory, else /tmp.
//!     let xdg = std::env::var_os("XDG_RUNTIME_DIR").map(std::path::PathBuf::from);
//!     let sockets = angzarr_embedded_host::runtime_socket_dir(xdg).unwrap_or_else(|| "/tmp".into());
//!     // The host's filesystem: every file angzarr touches is on it.
//!     let cwd = std::env::current_dir().expect("a working directory");
//!     let fs = std::sync::Arc::new(file_system::Os::new(os::host(), &cwd).expect("absolute"));
//!     // The host's executor: every task angzarr starts is handed to it.
//!     let spawn = std::sync::Arc::new(angzarr_embedded_host::TokioSpawn::current());
//!     // The host's time: here the system's clock, and tokio's timer.
//!     let time = angzarr_embedded_host::TokioTime::new();
//!     let app =
//!         angzarr_embedded_host::run("angzarr.yaml", sockets, fs, spawn, time, register).await?;
//!     // app.handle(book).await from any task, concurrently;
//!     // app.events(&cover).await, app.load::<D>(&cover).await, ...
//!     // Ten seconds for what its handlers have pending.
//!     app.shutdown(Duration::from_secs(10)).await; // the App, then the store run opened
//!     Ok(())
//! }
//!
//! // A host that owns its executor, store, bus and output: the config's
//! // checks and settings, everything else its own. One time for the children
//! // and the application: a clone goes on counting from the same moment.
//! let time = TokioTime::new();
//! // Its socket directory, its filesystem and its time.
//! let host = Host::launcher(config.clone(), sockets, fs, time.clone())
//!     .spawn_on(spawn.clone())                  // its executor
//!     .output(Arc::new(MyLog))                  // its children's output
//!     .start()
//!     .await?;
//! let store = Arc::new(SqliteStore::over(connections)); // the host's, and its to close
//! let app = App::from_config(&config, &languages, host, register)
//!     .await?                                   // listed, exposable
//!     .stores(Arc::clone(&store), time)
//!     .spawn_on(spawn)                          // required: its executor
//!     .publish_to(bus)
//!     .metrics(meter)
//!     .start()
//!     .await?;                                  // the store open; a handler refused fails it
//! app.handle(book).await;
//! let stopped = app.shutdown(within).await;     // handlers, children: never the host's store
//! store.close().await?;                         // the host closes what it opened
//! ```
//!
//! The [`App`] is `Send + Sync` and its methods are async, on the caller's
//! runtime: commands run concurrently, and nothing orders streams against
//! each other (ordering is per stream only). Two commands to one stream
//! race optimistically: both decide, the store takes one write, and the
//! loser is decided again on the new head, unless it set an expected
//! sequence, which makes the loss its business failure. [`run`](crate::run())'s store is
//! the SQLite store its config names, whose writes take turns on its one
//! writer and whose reads do not wait on them.
//!
//! An event a handler failed on is kept as a dead letter in the store (an
//! angzarr-ports `DeadLetterStore`), told to the host's report callback and
//! logged; it is put back by an operator ([`App::put_back`]), or by its age where
//! the host sets one ([`AppBuilder::put_back_after`]). A command or fact that fails is its caller's: it is answered, and
//! nothing is kept.
//! The host writes to no terminal: what it would say goes back to its
//! caller, and its children's output goes
//! where the application routes it ([`crate::ChildOutput`]).
//!
//! The App has no runtime and no thread of its own, and is given the host's
//! spawner, which it cannot start without ([`AppBuilder::spawn_on`]): its
//! event handlers run on tasks handed to it, and its host's children are supervised on tasks handed to the spawner that
//! host was started with ([`crate::Launcher::spawn_on`]); its calls are
//! awaited on the caller's runtime, which is tokio's, with its timer.
//! A call from outside goes through its door (`crate::door`), which has room for
//! so many of each aggregate ([`AppBuilder::calls_at_once`]).
//! An App is the coordinator of its aggregates
//! ([`CommandHandlerCoordinatorService`](angzarr_embedded::CommandHandlerCoordinatorService)):
//! what a generated client in the same program is made with, and what an edge
//! serves to another. As that it stands behind no exposure and no gate: who has
//! it may call every aggregate, as who has the App may. The edge that serves it
//! to another program (angzarr-embedded-serve) puts both before it; a host that
//! hands it to a server of its own puts nothing.
//! [`App::shutdown`] closes the door, serves what is under way, stops the
//! handlers, stops the children, then closes the
//! stores its [`Stores`] opened itself, each awaited, and never a store the
//! host handed it: the host closes that after the shutdown. Dropping the
//! App tells the handlers and the children to stop and drops its handles of
//! the stores.

use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::task::Poll;
use std::time::Duration;

use angzarr_coordinator::angzarr_coordinator_base::{Refusal, UpcastPages};
use angzarr_coordinator::Exposure;
use angzarr_embedded::angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_embedded::angzarr_ports::{Arg, Cause};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::v1::{
    CommandBook, ComponentReadiness, Cover, DeleteStreamRequest, EventPage, ReferenceBook, Uuid,
};
use angzarr_embedded::{
    catch_up_unopened, delete_unopened, end_unopened, known_edition, list_dead_letters,
    put_back_unopened, resume_unopened, CatchUp, CatchUpBehind, CatchUpError, DeadLetterStore,
    EventStore, Failure, Handled, Kernel, KernelError, Observed, PutBack, Registry, Scope,
    Settings, StateCache, StoreError, StreamRef, Suspension, Time, TimeLimit, Which,
};
use angzarr_embedded::{Answer, HandledSync, Timestamp};
use angzarr_proto::v1::{reason_args, AngzarrReason, RuntimeCondition, RuntimeReadiness};
use angzarr_proto_transport_distributed::v1::{
    CatchUpOutcome, DeleteStreamResponse, EndStreamRequest, EndStreamResponse,
    ListDeadLettersRequest, ListDeadLettersResponse, ResumeSuspensionRequest, StreamCatchUp,
};
use angzarr_store_sqlite::SqliteStore;
use coded_diagnostic::Report;

pub use crate::builder::AppBuilder;
use crate::by_age::PutBackAfter;
use crate::door::{AtDoor, Call, CutOff, Door};
use crate::error::{HostError, NotCaughtUp};
use crate::host::{ChildExit, Host};
use crate::open::{Open, Opening, Slot};
use crate::spawn::{off_worker, OffWorker};
use crate::stores::Stores;

/// An application's stores by key, each from the first call that names it.
type Opened<R> = Mutex<Vec<(<R as Stores>::Key, Arc<Slot<<R as Stores>::Store>>)>>;

/// A running application: its registry, its stores, its kernel's settings
/// and its remote components. `Send + Sync`: shared (an `Arc`) by every
/// task that sends it commands, and by the host's listener. `App` alone
/// is [`run`](crate::run())'s: one SQLite store, the host's.
pub struct App<R: Stores = Arc<SqliteStore>> {
    // Dropped first: the children stopped.
    pub(crate) host: Host,
    /// Whether business code may block its thread
    /// ([`AppBuilder::business_may_block`]).
    pub(crate) may_block: bool,
    /// What each of its stores is opened with.
    pub(crate) opening: Opening,
    pub(crate) stores: R,
    /// The age that its dead letters are put back at
    /// ([`AppBuilder::put_back_after`]).
    pub(crate) put_back_after: Option<PutBackAfter<R::Store>>,
    /// Who may reach each aggregate from outside.
    pub(crate) exposure: Exposure,
    /// Its stores by key, each opened once ([`App::open_in`]).
    pub(crate) opened: Opened<R>,
    /// What a call from outside passes, and a stop closes.
    pub(crate) door: Arc<Door>,
    /// Held by the stop under way.
    pub(crate) stopping: tokio::sync::Mutex<()>,
    /// Whether a stop has closed the set, held by whoever closes it.
    pub(crate) closed: tokio::sync::Mutex<bool>,
}

impl<R: Stores> App<R> {
    /// An application from its parts: `registry`, `stores` and `time`, the
    /// kernel's settings its defaults but for the limit on a call of business
    /// logic, 30 seconds ([`AppBuilder::logic_within`]), no remote components, until the builder
    /// is told otherwise; and no spawner, which it must be given
    /// ([`AppBuilder::spawn_on`]).
    ///
    /// `time` is the host's ([`Time`]), and there is no default: what every
    /// step is recorded at, what a backoff and a held event wait on, and what
    /// each limit and the wedge watch are measured on. Its draw is the
    /// randomness of every backoff. The system's clock, on tokio's timer, is
    /// [`TokioTime::new`](crate::TokioTime::new). A time that something else
    /// uses too is given as a clone, or as the `Arc` that shares it.
    ///
    /// ```no_run
    /// # async fn started(registry: angzarr_embedded::Registry) -> Result<(), angzarr_embedded_host::HostError> {
    /// use angzarr_embedded_host::{App, TokioSpawn, TokioTime};
    /// # let store = angzarr_store_sqlite::connect::in_memory(&Default::default()).await.unwrap();
    /// # let store = std::sync::Arc::new(angzarr_store_sqlite::SqliteStore::over(store));
    ///
    /// let app = App::builder(store, registry, TokioTime::new())
    ///     .spawn_on(std::sync::Arc::new(TokioSpawn::current()))
    ///     .start()
    ///     .await?;
    /// # drop(app);
    /// # Ok(())
    /// # }
    /// ```
    pub fn builder(stores: R, registry: Registry, time: impl Time + 'static) -> AppBuilder<R> {
        AppBuilder {
            host: Host::none(),
            settings: Settings::new(registry).time_with(Arc::new(time)),
            stores,
            may_block: true,
            retry: crate::report::RETRY,
            serve_report: crate::report::logged(crate::report::unheard()),
            exposure: Exposure::default(),
            spawn: None,
            conditions: RuntimeConditions::starting(),
            wedged_write_factor: angzarr_embedded::DEFAULT_WEDGED_WRITE_FACTOR,
            logic_within: Some(crate::builder::LOGIC_WITHIN),
            components_within: BTreeMap::new(),
            zeroes: BTreeSet::new(),
            start_times: BTreeMap::new(),
            put_back_after: None,
            room: crate::door::ROOM,
        }
    }

    /// The state cache its kernels keep the streams' latest states in, when
    /// the host gave it one ([`AppBuilder::state_cache`]): how much it
    /// holds, against its budget.
    pub fn state_cache(&self) -> Option<&StateCache> {
        self.opening.settings.cache()
    }
}

impl<R: Stores> App<R> {
    /// The host's time ([`App::builder`]) at a call: what its events are
    /// recorded at.
    pub(crate) fn now(&self) -> Timestamp {
        self.time().now()
    }

    /// The host's time.
    pub(crate) fn time(&self) -> &dyn Time {
        self.opening.settings.time()
    }

    /// Every store [`Stores::at_start`] names, opened, in their
    /// order: the first refusal, whatever its class (decision 14.164;
    /// `health.md` §5: refused at open, the start fails). A refusal here is
    /// never retried, so it never sets UNWRITABLE: a file the store may not
    /// open is the operator's to fix, as migrations pending are.
    pub(crate) async fn opened_at_start(&self) -> Result<(), HostError> {
        for key in self.stores.at_start() {
            let opened = self.open_in(&key).await;
            opened.map_err(|refused| HostError::Store {
                store: self.stores.named(&key),
                cause: Report::of(&refused),
            })?;
        }
        Ok(())
    }

    /// The one place a store of the application is found: that of `key`,
    /// its kernel made and the store not opened yet.
    fn slot(&self, key: &R::Key) -> Arc<Slot<R::Store>> {
        let mut opened = (self.opened.lock()).unwrap_or_else(PoisonError::into_inner);
        if let Some((_, slot)) = opened.iter().find(|(k, _)| k == key) {
            return Arc::clone(slot);
        }
        let slot = Arc::new(Slot {
            kernel: Kernel::of_store(&self.opening.settings, &self.stores.named(key)),
            opening: Default::default(),
            open: OnceLock::new(),
        });
        opened.push((key.clone(), Arc::clone(&slot)));
        slot
    }

    /// The store of `key`, open: by the first call that needs it, at start
    /// or lazily, as [`Stores::store`] opens it, and held until
    /// [`App::shutdown`]. An open refused is the call's failure, and the
    /// next call opens again. None is opened once the application has stopped:
    /// nobody waits for one that is being opened then, and it is let go; the call
    /// that was opening it has the set close it ([`App::closed_late`]).
    pub(crate) async fn open_in(&self, key: &R::Key) -> Result<Arc<Open<R::Store>>, StoreError> {
        let slot = self.slot(key);
        if let Some(open) = slot.open.get() {
            return Ok(Arc::clone(open));
        }
        let asked = AtomicBool::new(false);
        let opened = tokio::select! {
            biased;
            () = self.door.cut() => Err(gone(&self.stores.named(key))),
            opened = self.opened_in(key, &slot, &asked) => opened,
        };
        if opened.is_err() && self.door.is_cut() && asked.into_inner() {
            self.closed_late().await;
        }
        opened
    }

    /// The set closed once more, if the stop has closed it: the store that a call
    /// asked it for may have opened since. Before that the stop has yet to, and
    /// other stores are in use.
    async fn closed_late(&self) {
        let closed = self.closed.lock().await;
        if *closed {
            // The stop has told its host what it closed, and nobody asks again.
            let _ = self.stores.close_opened().await;
        }
    }

    /// The store of `key` opened in `slot`, unless another call did. Whether the
    /// set was `asked` for it.
    async fn opened_in(
        &self,
        key: &R::Key,
        slot: &Slot<R::Store>,
        asked: &AtomicBool,
    ) -> Result<Arc<Open<R::Store>>, StoreError> {
        let _opening = slot.opening.lock().await;
        if let Some(open) = slot.open.get() {
            return Ok(Arc::clone(open));
        }
        asked.store(true, Ordering::Relaxed);
        let store = self.stores.store(key).await?;
        let (name, kernel) = (self.stores.named(key), slot.kernel.clone());
        // Under the lock that a stop looks for the open ones under: it finds this
        // one, or this one finds that it is late.
        let _opened = (self.opened.lock()).unwrap_or_else(PoisonError::into_inner);
        if self.door.is_cut() {
            return Err(gone(&name));
        }
        let after = self.put_back_after.as_ref();
        let open = || Arc::new(self.opening.open(&name, (kernel, store), after));
        let open = (slot.open).get_or_init(open);
        Ok(Arc::clone(open))
    }

    /// The runtime's own conditions (decision 14.164; `health.md` §3),
    /// shared, as [`AppBuilder::runtime_conditions`] handed them: STOPPING
    /// from [`App::shutdown`]; UNWRITABLE, STORE_UNREADABLE, STORE_LOST,
    /// STORE_DAMAGED and STORE_LOCKED as its calls' store outcomes say
    /// ([`Observed`](angzarr_embedded::Observed)); WRITER_WEDGED by each store's wedge watch.
    /// A condition of a store holds for that store, by its name ([`Stores::named`]).
    /// No event handler's failure is a condition.
    pub fn runtime_conditions(&self) -> RuntimeConditions {
        self.opening.conditions.clone()
    }

    /// The runtime's own readiness now: [`App::runtime_conditions`]'
    /// conditions and their failures.
    pub fn runtime_readiness(&self) -> RuntimeReadiness {
        self.opening.conditions.readiness()
    }

    /// Wait until no event handler of any open store owes anything: every
    /// event is handled, and every event that led to. One that waits on
    /// something away is waited for, so how long is the caller's to bound.
    pub async fn quiet(&self) {
        for open in self.opened_by_now() {
            open.handlers.quiet().await;
        }
    }

    /// CatchUp, in process (decision 14.167): event handler `component`
    /// handed `scope`'s streams in the store of `key` from its positions, each
    /// told of as it ends ([`Kernel::catch_up`], [`CatchUp::next`]). This call
    /// hands nothing: a stream is caught up while `next` is awaited. Only when
    /// asked. What it answers borrows nothing of the App, and ends with
    /// [`App::shutdown`].
    ///
    /// `scope` is one stream ([`Scope::Stream`]) or every stream that it is
    /// behind on ([`Scope::Behind`]). `None`, which a request without one brings, is refused
    /// ([`CatchUpError::RequestInvalid`]).
    pub async fn catch_up_in(
        &self,
        key: &R::Key,
        component: &str,
        scope: impl Into<Option<Scope>>,
    ) -> Result<CatchUp<Arc<Observed<R::Store>>>, CatchUpError> {
        let scope = scope.into();
        let open = self.open_in(key).await;
        let open = open.map_err(|cause| catch_up_unopened(component, scope.as_ref(), cause))?;
        let store = Arc::clone(&open.store);
        open.kernel.catch_up(store, component, scope).await
    }

    /// The page of the dead letters in the store of `key` that `request` asks
    /// for ([`list_dead_letters`]).
    pub async fn dead_letters_in(
        &self,
        key: &R::Key,
        request: &ListDeadLettersRequest,
    ) -> Result<ListDeadLettersResponse, CodedError>
    where
        R::Store: DeadLetterStore,
    {
        let open = self.open_in(key).await.map_err(|cause| cause.coded())?;
        list_dead_letters(&*open.store, request).await
    }

    /// The dead letters in the store of `key` that `which` names, put back, each
    /// told of as it ends, its stream then going on by itself
    /// ([`Kernel::put_back`], [`PutBack::next`]). What it
    /// answers borrows nothing of the App, and ends with [`App::shutdown`].
    pub async fn put_back_in(
        &self,
        key: &R::Key,
        which: impl Into<Option<Which>>,
    ) -> Result<PutBack<Arc<Observed<R::Store>>>, CodedError>
    where
        R::Store: DeadLetterStore,
    {
        let which = which.into();
        let open = self.open_in(key).await;
        let open = open.map_err(|cause| put_back_unopened(which.as_ref(), cause))?;
        let store = Arc::clone(&open.store);
        open.kernel.put_back(store, which).await
    }

    /// The one stream that `request` names deleted, in the store of `key`
    /// ([`Kernel::delete_stream`]), its request an operator's or a handler's of
    /// another process.
    pub async fn delete_stream_in(
        &self,
        key: &R::Key,
        request: &DeleteStreamRequest,
    ) -> Result<DeleteStreamResponse, CodedError> {
        let asked = request.clone();
        let call = |open: Arc<Open<R::Store>>, store| async move {
            open.kernel.delete_stream(&store, &asked).await
        };
        let unopened = |cause| delete_unopened(request, cause);
        let refusals = (std::convert::identity as fn(CodedError) -> _, unopened);
        self.passed(key, request.stream.as_ref(), call, refusals)
            .await
    }

    /// The one stream that `request` names ended, in the store of `key`
    /// ([`Kernel::end_stream`]): it keeps its events and takes no other.
    pub async fn end_stream_in(
        &self,
        key: &R::Key,
        request: &EndStreamRequest,
    ) -> Result<EndStreamResponse, CodedError> {
        let asked = request.clone();
        let call = |open: Arc<Open<R::Store>>, store| async move {
            open.kernel.end_stream(&store, &asked).await
        };
        let unopened = |cause| end_unopened(request, cause);
        let refusals = (std::convert::identity as fn(CodedError) -> _, unopened);
        self.passed(key, request.stream.as_ref(), call, refusals)
            .await
    }

    /// `suspension` lifted, in process, from the event handler it names, in the
    /// store of `key` ([`Kernel::resume`]): what an operator does once the
    /// handler that angzarr suspended is repaired. It hands the handler nothing;
    /// each stream goes on with its next event, at the program's next start, or
    /// at [`App::catch_up`].
    ///
    /// # Errors
    ///
    /// [`StoreError::SuspensionNotFound`] where it is not in place, and the
    /// store's own failure.
    pub async fn resume_in(&self, key: &R::Key, suspension: &Suspension) -> Result<(), StoreError> {
        let open = self.open_in(key).await?;
        open.kernel.resume(&*open.store, suspension).await?;
        open.resumed();
        Ok(())
    }

    /// [`App::resume_in`] as an operator's request names the suspension
    /// ([`Kernel::resume_suspension`]).
    ///
    /// # Errors
    ///
    /// The kernel's, and the store's that could not be opened.
    pub async fn resume_suspension_in(
        &self,
        key: &R::Key,
        request: &ResumeSuspensionRequest,
    ) -> Result<(), CodedError> {
        let open = self.open_in(key).await;
        let open = open.map_err(|cause| resume_unopened(request, cause))?;
        (open.kernel.resume_suspension(&*open.store, request)).await?;
        open.resumed();
        Ok(())
    }

    /// How the component `component` stands in the store of `key`
    /// ([`Kernel::component_readiness`]): its suspensions, and since when. It only
    /// reads.
    ///
    /// # Errors
    ///
    /// The kernel's, and the store's that could not be opened.
    pub async fn component_readiness_in(
        &self,
        key: &R::Key,
        component: &str,
    ) -> Result<ComponentReadiness, CodedError> {
        let open = self.open_in(key).await.map_err(|cause| cause.coded())?;
        (open.kernel)
            .component_readiness(&*open.store, component)
            .await
    }

    /// Where the application's streams are kept.
    pub fn stores(&self) -> &R {
        &self.stores
    }

    pub fn registry(&self) -> &Registry {
        self.opening.settings.registry()
    }

    /// Who may reach each aggregate from outside ([`AppBuilder::exposed`]):
    /// what an edge in front of the application asks before it calls
    /// ([`Exposure::admits`]), answering its caller as for an aggregate
    /// that is not there when it is refused. The App's own calls are the
    /// host's, and ask nothing.
    pub fn exposure(&self) -> &Exposure {
        &self.exposure
    }

    /// The host of the remote components.
    pub fn host(&self) -> &Host {
        &self.host
    }

    /// `call`, made from outside of the stream `cover` in the store of `key`,
    /// through the door ([`crate::door`]). What it was not made for, or was cut
    /// off by, is a failure as `refused` has it, or the store's as `stored` has.
    async fn passed<T, E, F>(
        &self,
        key: &R::Key,
        cover: Option<&Cover>,
        call: impl FnOnce(Arc<Open<R::Store>>, AtDoor<R::Store>) -> F,
        (refused, stored): (fn(CodedError) -> E, impl FnOnce(StoreError) -> E),
    ) -> Result<T, E>
    where
        T: Send + 'static,
        E: Send + 'static,
        F: Future<Output = Result<T, E>> + Send + 'static,
    {
        let aggregate = cover.map_or("", |cover| cover.aggregate.as_str());
        let component = self.registry().catalog().component_name(aggregate);
        let component = component.unwrap_or_else(|| aggregate.to_string());
        let place = self.door.enter(component).map_err(refused)?;
        let open = match self.open_in(key).await {
            Ok(open) => open,
            Err(_) if self.door.is_cut() => {
                return Err(refused(place.stopped()));
            }
            Err(error) => return Err(stored(error)),
        };
        let store = AtDoor {
            store: Arc::clone(&open.store),
            place: Arc::clone(&place),
        };
        let spawn = Arc::new(OffWorker {
            spawn: Arc::clone(&self.opening.spawn),
            may_block: self.may_block,
        });
        let call = Call::new(Arc::clone(&place), call(open, store), spawn);
        let answered = off_worker(self.may_block, call).await;
        answered.unwrap_or_else(|| {
            Err(match place.cut_off() {
                CutOff::Stopped(stopped) => refused(self.maybe_there(cover, stopped)),
                CutOff::Unsure(error) => stored(error),
            })
        })
    }

    /// `stopped`, what a call that was cut off is told; but where the aggregate of
    /// `cover` is elsewhere, that its coordinator has not answered: it may have
    /// recorded the input.
    fn maybe_there(&self, cover: Option<&Cover>, stopped: CodedError) -> CodedError {
        let catalog = self.registry().catalog();
        let Some(stream) = cover.filter(|cover| catalog.is_remote(&cover.aggregate)) else {
            return stopped;
        };
        let unanswered = KernelError::HandlerUnavailable {
            stream: Box::new(stream.clone()),
            cause: stopped.key.clone(),
            ext_err_txt: None,
        };
        unanswered.as_coded().unwrap_or(stopped)
    }

    /// Handles one command book in the store of `key`, for any aggregate,
    /// and every policy step it sets off ([`Kernel::handle_any`]), then the
    /// registry's projectors over what it recorded: answered accepted or
    /// refused. Calls run concurrently; two on one stream race
    /// optimistically, as the kernel's do.
    pub async fn handle_in(
        &self,
        key: &R::Key,
        book: CommandBook,
    ) -> Result<Answer, Failure<Infallible>> {
        let (cover, now) = (book.cover.clone(), self.now());
        let call = |open: Arc<Open<R::Store>>, store| async move {
            open.kernel.handle_any(&store, book, now).await
        };
        self.passed(key, cover.as_ref(), call, FAILURES).await
    }

    /// Records one fact in the store of `key`, for any aggregate, and every
    /// policy step it sets off ([`Kernel::record_any`]), as
    /// [`App::handle_in`] handles a command.
    pub async fn record_in(
        &self,
        key: &R::Key,
        book: ReferenceBook,
    ) -> Result<Handled, Failure<Infallible>> {
        let (cover, now) = (book.cover.clone(), self.now());
        let call = |open: Arc<Open<R::Store>>, store| async move {
            open.kernel.record_any(&store, book, now).await
        };
        self.passed(key, cover.as_ref(), call, FAILURES).await
    }

    /// [`App::handle_in`], answered once each handler `handlers` names,
    /// of any kind, has handled the events ([`Kernel::handle_sync`]): SIMPLE, angzarr's
    /// `HandleSync`. A refused command waits for nothing.
    pub async fn handle_sync_in(
        &self,
        key: &R::Key,
        book: CommandBook,
        handlers: &[String],
    ) -> Result<Answer<HandledSync>, Failure<Infallible>> {
        let (cover, now) = (book.cover.clone(), self.now());
        let named = handlers.to_vec();
        let call = |open: Arc<Open<R::Store>>, store| async move {
            let handled = (open.kernel).handle_sync(&store, book, &named, now);
            handled.await
        };
        self.passed(key, cover.as_ref(), call, FAILURES).await
    }

    /// [`App::record_in`], answered once each handler `handlers` names,
    /// of any kind, has handled the events ([`Kernel::record_sync`]).
    pub async fn record_sync_in(
        &self,
        key: &R::Key,
        book: ReferenceBook,
        handlers: &[String],
    ) -> Result<HandledSync, Failure<Infallible>> {
        let (cover, now) = (book.cover.clone(), self.now());
        let named = handlers.to_vec();
        let call = |open: Arc<Open<R::Store>>, store| async move {
            let recorded = (open.kernel).record_sync(&store, book, &named, now);
            recorded.await
        };
        self.passed(key, cover.as_ref(), call, FAILURES).await
    }

    /// **Enabled by the `purge` feature, visible in every build.** Without
    /// the feature, purge is not enabled: the call answers
    /// [`Failure::Kernel`] holding [`StoreError::PurgeNotEnabled`] at once,
    /// opening no store, and removes nothing. Build with the `purge` feature
    /// to purge; what follows is a purge where it is enabled.
    ///
    /// Purges the stream `cover` names in the store of `key` of the events
    /// after its last tombstone, guarded by the head `expected` the caller
    /// read ([`Kernel::purge`]); its readers are handed the tombstone, as
    /// any event, which names `request`, the caller's id of the purge, as its
    /// cause. A cover that names an edition is [`KernelError::Malformed`] in
    /// every build. The purge an embedder makes, never [`Purge::purge`](angzarr_embedded::Purge::purge) on
    /// [`App::stores`]' store, which knows of none of the App's conditions.
    /// Answers how many events were removed.
    pub async fn purge_in(
        &self,
        key: &R::Key,
        cover: &Cover,
        expected: u64,
        request: &Uuid,
    ) -> Result<u64, Failure<Infallible>> {
        known_edition(cover).map_err(|e| Failure::Kernel(KernelError::Malformed(e)))?;
        self.purge_in_as_built(key, cover, expected, request).await
    }

    /// [`App::purge_in`] where purge is enabled: the kernel's purge in the
    /// store of `key`, its tombstone handed to the stream's readers as any
    /// event.
    #[cfg(feature = "purge")]
    async fn purge_in_as_built(
        &self,
        key: &R::Key,
        cover: &Cover,
        expected: u64,
        request: &Uuid,
    ) -> Result<u64, Failure<Infallible>> {
        let (purged, request, now) = (cover.clone(), request.clone(), self.now());
        StreamRef::try_from(cover).map_err(unopened)?;
        let call = |open: Arc<Open<R::Store>>, store| async move {
            let stream = StreamRef::try_from(&purged).map_err(unopened)?;
            (open.kernel)
                .purge(&store, stream, expected, &request, now)
                .await
        };
        self.passed(key, Some(cover), call, FAILURES).await
    }

    /// [`App::purge_in`] where purge is not enabled: refused at once, no
    /// store opened.
    #[cfg(not(feature = "purge"))]
    async fn purge_in_as_built(
        &self,
        _key: &R::Key,
        _cover: &Cover,
        _expected: u64,
        _request: &Uuid,
    ) -> Result<u64, Failure<Infallible>> {
        Err(Failure::Kernel(KernelError::Store(
            StoreError::PurgeNotEnabled,
        )))
    }

    /// Every event of the stream `cover` names in the store of `key`, in
    /// sequence order, upcast through its aggregate's rules as the kernel's every
    /// other reader's are (decision 14.39): the store holds the shapes it was
    /// written in, and no reader is handed one. A rule that fails is
    /// [`KernelError::Upcast`], the stream named; a cover that names an
    /// edition is [`KernelError::Malformed`], and nothing is read.
    pub async fn events_in(
        &self,
        key: &R::Key,
        cover: &Cover,
    ) -> Result<Vec<EventPage>, KernelError> {
        self.events_in_from(key, cover, 0).await
    }

    /// As [`App::events_in`], from sequence `from` on (inclusive): the
    /// store's read starts at `from`, and only the pages it answers are
    /// upcast, so a reader resuming from its watermark pays for what it is
    /// handed, never for the stream's history before it.
    pub async fn events_in_from(
        &self,
        key: &R::Key,
        cover: &Cover,
        from: u64,
    ) -> Result<Vec<EventPage>, KernelError> {
        known_edition(cover).map_err(KernelError::Malformed)?;
        let stream = StreamRef::try_from(cover)?;
        let open = self.open_in(key).await?;
        let pages = open.store.inner().read(stream, from, None).await?.pages;
        self.opening
            .settings
            .registry()
            .catalog()
            .upcast_pages(&cover.aggregate, pages)
            .await
            .map_err(|error| KernelError::Upcast {
                stream: Box::new(cover.clone()),
                error,
            })
    }

    /// Stops the application in order, within `within`. No call is taken from
    /// here on (`ANGZARR_REASON_COMPONENT_STOPPED`), and what is under way goes
    /// on: the calls, then the event handlers, handed what is pending and what it
    /// leads to. Once `within` is over (zero: at once) the rest is cut off, a write
    /// that the store has not answered among it, and leaves what a crash leaves. A
    /// caller whose call is cut off is told so and may send the same again. One
    /// whose command is recorded is told that, and what is known of the handlers
    /// it waited for. What the handlers still owe they are handed at the next
    /// start. A store that is being opened is let go.
    ///
    /// While the host's broker is away ([`AppBuilder::publish_to`]) a stop takes all of
    /// `within`, for what waits to be sent; the next start sends it.
    ///
    /// One thing is waited for past `within`, since nothing can end it: a handler
    /// whose logic blocks its thread, up to its limit ([`AppBuilder::logic_within`]);
    /// one with no limit holds the stop for as long as it blocks.
    ///
    /// Then the remote components' children ([`Host::shutdown`], each awaited),
    /// then the stores its [`Stores`] opened itself, closed and awaited
    /// ([`Stores::close_opened`]), so a caller that goes on (to close its own
    /// store, stop its broker) finds all done. A store the host handed it
    /// (an `Arc` of one store) is never closed here: the host closes it
    /// after this returns. How each child
    /// ended, and whether the stores closed.
    ///
    /// Whoever else holds the application, a caller that is served above all, holds
    /// nothing up. Asked for twice, the second waits for the first, and finishes
    /// one that was dropped before its end.
    pub async fn shutdown(&self, within: impl Into<TimeLimit>) -> Shutdown {
        let within = Duration::from(within.into());
        let _first = self.stopping.lock().await;
        self.opening
            .conditions
            .set(RuntimeCondition::Stopping, "", None);
        let time = self.opening.settings.time();
        let began = time.steady();
        let wait = (!within.is_zero()).then(|| time.sleep(within));
        let left = match self.door.close(wait).await {
            true => within.saturating_sub(time.steady().saturating_sub(began)),
            false => Duration::ZERO,
        };
        let opened = self.opened_by_now();
        // At once: what is left of `within` is the whole App's.
        let stopping = opened
            .iter()
            .map(|open| -> BoxFuture<'_, _> { Box::pin(open.stopped(left)) });
        all(stopping.collect()).await;
        let children = self.host.shutdown().await;
        let mut closed = self.closed.lock().await;
        let stores = self.stores.close_opened().await;
        *closed = true;
        Shutdown { children, stores }
    }

    /// Every store that is open.
    fn opened_by_now(&self) -> Vec<Arc<Open<R::Store>>> {
        let slots = (self.opened.lock()).unwrap_or_else(PoisonError::into_inner);
        let open = slots.iter().filter_map(|(_, slot)| slot.open.get());
        open.map(Arc::clone).collect()
    }
}

/// Every one of `running`, at once: what each came to, in their order.
async fn all<T: Send>(running: Vec<BoxFuture<'_, T>>) -> Vec<T> {
    let mut running: Vec<_> = running.into_iter().map(|one| (one, None)).collect();
    std::future::poll_fn(move |cx| {
        for (one, ended) in running.iter_mut().filter(|(_, ended)| ended.is_none()) {
            if let Poll::Ready(output) = one.as_mut().poll(cx) {
                *ended = Some(output);
            }
        }
        match running.iter().all(|(_, ended)| ended.is_some()) {
            true => Poll::Ready(
                running
                    .iter_mut()
                    .filter_map(|(_, end)| end.take())
                    .collect(),
            ),
            false => Poll::Pending,
        }
    })
    .await
}

/// How a call that did not reach the kernel fails: turned away or cut off, and
/// its store not opened.
type Failing = (
    fn(CodedError) -> Failure<Infallible>,
    fn(StoreError) -> Failure<Infallible>,
);
const FAILURES: Failing = (turned_away, unopened);

/// A call that the door turned away, or cut off, as it is answered.
fn turned_away(refused: CodedError) -> Failure<Infallible> {
    Failure::Kernel(KernelError::Router(refused))
}

/// The store named `name` is not opened, as the application has stopped.
fn gone(name: &str) -> StoreError {
    let named = Arg::Str(name.to_string());
    let stopped = AngzarrReason::ComponentStopped.as_str_name();
    StoreError::transient(Cause::new(stopped, [(reason_args::COMPONENT, named)]))
}

/// A store that could not be opened, as a call answers it.
pub(crate) fn unopened(failure: StoreError) -> Failure<Infallible> {
    Failure::Kernel(KernelError::Store(failure))
}

/// How an application stopped ([`App::shutdown`]): how each child ended, by `component`
/// name in the config's order, and whether its stores closed.
#[derive(Debug)]
pub struct Shutdown {
    pub children: Vec<(String, ChildExit)>,
    pub stores: Result<(), StoreError>,
}

/// The application's upcasters, each aggregate's one upcaster as its
/// registry holds it (in process, or a sidecar), for a reader of its store
/// outside the kernel (angzarr-reads): it is handed the shapes the kernel's
/// own readers are ([`Catalog::upcast_pages`](angzarr_embedded::Catalog::upcast_pages)),
/// never a stored older one. An upcaster that cannot be reached is
/// `ANGZARR_REASON_UPCASTER_UNAVAILABLE`, to retry; any other failure the
/// upcaster's bug, INTERNAL under its own code.
impl<R: Stores> UpcastPages for App<R> {
    fn upcast_pages<'a>(
        &'a self,
        aggregate: &'a str,
        pages: Vec<EventPage>,
    ) -> BoxFuture<'a, Result<Vec<EventPage>, CodedError>> {
        let catalog = self.opening.settings.registry().catalog();
        Box::pin(async move {
            catalog
                .upcast_pages(aggregate, pages)
                .await
                .map_err(|error| error.coded(aggregate))
        })
    }
}

/// An application of one store: every call is the store's, by key `()`.
impl<R: Stores<Key = ()>> App<R> {
    /// [`App::handle_in`] the one store.
    pub async fn handle(&self, book: CommandBook) -> Result<Answer, Failure<Infallible>> {
        self.handle_in(&(), book).await
    }

    /// [`App::record_in`] the one store.
    pub async fn record(&self, book: ReferenceBook) -> Result<Handled, Failure<Infallible>> {
        self.record_in(&(), book).await
    }

    /// [`App::handle_sync_in`] the one store.
    pub async fn handle_sync(
        &self,
        book: CommandBook,
        handlers: &[String],
    ) -> Result<Answer<HandledSync>, Failure<Infallible>> {
        self.handle_sync_in(&(), book, handlers).await
    }

    /// [`App::record_sync_in`] the one store.
    pub async fn record_sync(
        &self,
        book: ReferenceBook,
        handlers: &[String],
    ) -> Result<HandledSync, Failure<Infallible>> {
        self.record_sync_in(&(), book, handlers).await
    }

    /// [`App::purge_in`] the one store: without the `purge` feature,
    /// refused ([`StoreError::PurgeNotEnabled`]), nothing removed.
    pub async fn purge(
        &self,
        cover: &Cover,
        expected: u64,
        request: &Uuid,
    ) -> Result<u64, Failure<Infallible>> {
        self.purge_in(&(), cover, expected, request).await
    }

    /// [`App::events_in`] the one store.
    pub async fn events(&self, cover: &Cover) -> Result<Vec<EventPage>, KernelError> {
        self.events_in(&(), cover).await
    }

    /// [`App::events_in_from`] the one store.
    pub async fn events_from(
        &self,
        cover: &Cover,
        from: u64,
    ) -> Result<Vec<EventPage>, KernelError> {
        self.events_in_from(&(), cover, from).await
    }

    /// [`App::catch_up_in`] the one store.
    pub async fn catch_up(
        &self,
        component: &str,
        scope: impl Into<Option<Scope>>,
    ) -> Result<CatchUp<Arc<Observed<R::Store>>>, CatchUpError> {
        self.catch_up_in(&(), component, scope).await
    }

    /// Every event handler caught up on every stream that it is behind on: the
    /// projectors, the policies and the reactors, one after the other. Only when
    /// asked. What was caught up on: the handler's name, and how its stream ended.
    ///
    /// A reactor does again what it is not known to have done: one that must not
    /// is left out by [`App::catch_up_all_but`].
    ///
    /// # Errors
    ///
    /// [`NotCaughtUp`], once every handler had its turn, where a stream or a handler did
    /// not come through: it names each, and holds what did. What was handed stays
    /// handled.
    pub async fn catch_up_all(&self) -> Result<Vec<(String, StreamCatchUp)>, NotCaughtUp> {
        self.catch_up_all_but(&[]).await
    }

    /// [`App::catch_up_all`] without the handlers named in `left_out`.
    ///
    /// # Errors
    ///
    /// Before anything is handed, for a name that is no event handler's: the
    /// one that it was meant for would be caught up.
    pub async fn catch_up_all_but(
        &self,
        left_out: &[&str],
    ) -> Result<Vec<(String, StreamCatchUp)>, NotCaughtUp> {
        let handlers: Vec<&str> = self.registry().event_handlers().collect();
        let mut left = NotCaughtUp {
            caught_up: Vec::new(),
            behind: Vec::new(),
            failed: Vec::new(),
        };
        for unknown in left_out.iter().filter(|name| !handlers.contains(name)) {
            let component = unknown.to_string();
            let error = CatchUpError::ComponentNotFound { component };
            left.failed.push((unknown.to_string(), error));
        }
        if !left.failed.is_empty() {
            return Err(left);
        }
        for handler in handlers.iter().filter(|name| !left_out.contains(name)) {
            if let Err(error) = self.caught_up(handler, &mut left).await {
                left.failed.push((handler.to_string(), error));
            }
        }
        match left.behind.is_empty() && left.failed.is_empty() {
            true => Ok(left.caught_up),
            false => Err(left),
        }
    }

    /// `handler` caught up on every stream that it is behind on, each told to `left` as
    /// it ended.
    async fn caught_up(&self, handler: &str, left: &mut NotCaughtUp) -> Result<(), CatchUpError> {
        let behind = Scope::Behind(CatchUpBehind::default());
        let mut streams = self.catch_up(handler, behind).await?;
        while let Some(stream) = streams.next().await {
            let stream = stream?;
            let ended = match stream.outcome() {
                CatchUpOutcome::CaughtUp | CatchUpOutcome::Level => &mut left.caught_up,
                _ => &mut left.behind,
            };
            ended.push((handler.to_string(), stream));
        }
        Ok(())
    }

    /// [`App::dead_letters_in`] the one store.
    pub async fn dead_letters(
        &self,
        request: &ListDeadLettersRequest,
    ) -> Result<ListDeadLettersResponse, CodedError>
    where
        R::Store: DeadLetterStore,
    {
        self.dead_letters_in(&(), request).await
    }

    /// [`App::put_back_in`] the one store.
    pub async fn put_back(
        &self,
        which: impl Into<Option<Which>>,
    ) -> Result<PutBack<Arc<Observed<R::Store>>>, CodedError>
    where
        R::Store: DeadLetterStore,
    {
        self.put_back_in(&(), which).await
    }

    /// [`App::delete_stream_in`] the one store.
    pub async fn delete_stream(
        &self,
        request: &DeleteStreamRequest,
    ) -> Result<DeleteStreamResponse, CodedError> {
        self.delete_stream_in(&(), request).await
    }

    /// [`App::end_stream_in`] the one store.
    pub async fn end_stream(
        &self,
        request: &EndStreamRequest,
    ) -> Result<EndStreamResponse, CodedError> {
        self.end_stream_in(&(), request).await
    }

    /// [`App::resume_in`] the one store.
    pub async fn resume(&self, suspension: &Suspension) -> Result<(), StoreError> {
        self.resume_in(&(), suspension).await
    }

    /// [`App::resume_suspension_in`] the one store.
    pub async fn resume_suspension(
        &self,
        request: &ResumeSuspensionRequest,
    ) -> Result<(), CodedError> {
        self.resume_suspension_in(&(), request).await
    }

    /// [`App::component_readiness_in`] the one store.
    pub async fn component_readiness(
        &self,
        component: &str,
    ) -> Result<ComponentReadiness, CodedError> {
        self.component_readiness_in(&(), component).await
    }
}

impl<S> App<Arc<S>>
where
    S: angzarr_embedded::Store
        + angzarr_embedded::Purge
        + DeadLetterStore
        + angzarr_embedded::CommitNotify
        + angzarr_embedded::Processed
        + angzarr_embedded::ListStreams
        + Send
        + Sync
        + 'static,
{
    /// The application's one store, the host's.
    pub fn store(&self) -> &S {
        &self.stores
    }
}

#[cfg(test)]
#[path = "app.test.rs"]
pub(crate) mod tests;

#[cfg(test)]
#[path = "handlers.test.rs"]
mod handlers_tests;

#[cfg(test)]
#[path = "door.test.rs"]
mod door_tests;

#[cfg(test)]
#[path = "stops.test.rs"]
mod stops_tests;

#[cfg(test)]
#[path = "limits.test.rs"]
mod limits_tests;

#[cfg(test)]
#[path = "runtime_health.test.rs"]
pub(crate) mod runtime_health_tests;
