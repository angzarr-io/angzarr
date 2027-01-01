//! Starts an angzarr application that is written in Rust.
//!
//! **OpenTelemetry is built in, and on by default** (feature `opentelemetry`, and
//! [`Starting::observed`], which the generated `main` calls). Once
//! `OTEL_EXPORTER_OTLP_ENDPOINT` is set, for this program or for the whole shell, measures
//! and traces are sent there; until then nothing is, and no thread or connection is made.
//! Sent are times, outcomes, names, ids and roots; never what a message says, nor the log.
//! `tracing` spans of your own are sent with what they hold. To switch it off:
//! `OTEL_SDK_DISABLED=true` at run time, `default-features = false` in the build.
//!
//! ```no_run
//! # use angzarr_build_buyin_app::domain::{WalletClient, WalletRoot};
//! # use angzarr_embedded::{Answer, markup::AggregateRoot as _};
//! # use angzarr_build_buyin_app::{Components, default_buy_in::DefaultBuyIn};
//! # use angzarr_build_buyin_app::{default_buy_in_wallet_policy::*, default_table::*};
//! # use angzarr_build_buyin_app::{default_table_buy_in_policy::*, default_wallet::*};
//! # use angzarr_build_buyin_app::{default_wallet_buy_in_policy::*, default_wallet_table_policy::*};
//! # #[tokio::main]
//! # async fn main() -> Result<(), angzarr_app::AppError> {
//! # let components = Components {
//! #     buy_in: DefaultBuyIn::default(),
//! #     buy_in_wallet_policy: DefaultBuyInWalletPolicy,
//! #     table: DefaultTable::default(),
//! #     table_buy_in_policy: DefaultTableBuyInPolicy,
//! #     wallet: DefaultWallet::default(),
//! #     wallet_buy_in_policy: DefaultWalletBuyInPolicy,
//! #     wallet_table_policy: DefaultWalletTablePolicy,
//! # };
//! let app = angzarr_app::on_file("angzarr.yaml")
//!     .env(std::env::vars_os())
//!     .observed("casino") // its log on stderr, its measures to OpenTelemetry
//!     .with(components) // the generated `Components { .. }`
//!     .start()
//!     .await?;
//! let done = work(&app).await; // what the application does
//! app.stop().await?;
//! done
//! # }
//!
//! // The generated `<Aggregate>Client` sends an aggregate's commands.
//! async fn work(app: &angzarr_app::App) -> Result<(), angzarr_app::AppError> {
//!     let alice = WalletRoot::natural("alice")?;
//!     let deposit = WalletClient::new(app).deposit(alice).cents(500);
//!     match deposit.send([1; 16]).await? {
//!         Answer::Accepted(_) => println!("in the wallet"),
//!         Answer::Refused(why) => println!("refused: {why:?}"),
//!     }
//!     Ok(())
//! }
//! ```
//!
//! **Its settings** are those of `angzarr.yaml`: a variable of the environment goes before
//! the file, and the file before the default. No file is needed, and a setting that
//! differs from one place to another is best a variable: the database's is
//! `ANGZARR_STORE_PATH`. Each is in angzarr's docs/embedded/configuration.md. This crate
//! does not read the environment: `main` hands it over, in the second line above, and
//! may leave that out. The database is `angzarr.db` in the file's folder until something
//! else is said.
//!
//! **Components in other languages** are listed in `angzarr.yaml`, each by its name and with
//! the line that launches it; then the ones in Rust are listed there too, by their names.
//!
//! angzarr's other crates open nothing, start nothing and read no clock: their host
//! hands it all in. This crate is such a host, with the choices that most applications
//! make, and it is the only one of angzarr's that makes any. Each is replaced by one
//! call:
//!
//! | What | Unless said otherwise | Said by |
//! |---|---|---|
//! | the store | SQLite, its file made if there is none, a copy put beside it before a migration | [`Starting::store`] |
//! | tasks | the tokio runtime that it is started on | [`Starting::spawn_on`] |
//! | the time | tokio's timer, and the system's clock | [`Starting::time`] |
//! | how long a client's call may take | 30 seconds, as any client's ([`Client`]) | [`Starting::calls_within`]; for one call, `SendOptions::within` |
//! | how long a stop waits for work in hand | 10 seconds | [`Starting::stop_within`] |
//! | the log, measures and traces | the log on stderr, the others to where OpenTelemetry's standard variables say, and nowhere without them; but none of it without [`Starting::observed`] | leaving that out, for a listener of your own; for measures also [`Starting::settings`] |
//! | components with tables or a clock of their own, as alarms are | none | [`Starting::with_package`] |
//! | a port for clients, and one for whoever runs it | none | the settings `listen` and `management_listen` |
//! | the folder of the children's sockets | the environment's `XDG_RUNTIME_DIR`, or `/tmp` | `supervision.socket_dir` |
//! | everything else | what `angzarr.yaml` and its variables say | [`Starting::settings`], which goes before both |
//!
//! [`run`] starts one for a host that has its own files: from its
//! `angzarr.yaml` alone, without a variable.
//!
//! **It answers on a port where a setting names one**, and this crate opens it:
//! `ANGZARR_LISTEN=127.0.0.1:50051` for a client in another program, who sends commands,
//! reads streams and follows them, and `ANGZARR_MANAGEMENT_LISTEN` for an operator's calls.
//! They are those that a coordinator serves (angzarr-embedded-serve).
//! **Warning:** nothing on them is encrypted, and nobody is asked who they are.
//!
//! It starts no runtime, and hears a signal only for a `main` that asks it to
//! ([`App::terminated`]). At the start each
//! handler is handed what still waited for it when the last program ended; what was
//! recorded before a handler was there it is handed when that is asked for
//! (`App::catch_up_all`).
//!
//! **One program for each database.** Nothing prevents a second one from being started on
//! the same one. No event is lost or written twice then, but the second takes up what
//! the first is at work on, so a reactor may act twice; and after that each program's
//! handlers hear only of what that program records.

use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::net::SocketAddr;
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::markup::Client;
use angzarr_embedded::{
    BoxFuture, KernelError, Misconfigured, Register, Registry, Spawn, StoreError, Time, TimeLimit,
    coded_diagnostic::Report, log,
};
use angzarr_embedded_host::config::{self, InProgram, WithVariables};
use angzarr_embedded_host::file_system::{Fs, Os};
use angzarr_embedded_host::{AppBuilder, Configured, Host, contained, in_program};
/// What the arguments and the answers of [`run`] are made of.
pub use angzarr_embedded_host::{
    AppError, HostConfig, HostError, Shutdown, TokioSpawn, TokioTime, file_system, os,
    runtime_socket_dir,
};
/// What a package keeps tables of its own through ([`Starting::with_package`]).
pub use angzarr_store_sqlite::SqliteTables;
use angzarr_store_sqlite::connect::{self, Backer, Settings};
use angzarr_store_sqlite::{SqliteConnections, SqliteStore};

/// The settings' page: its example of a client is compiled.
#[cfg(doctest)]
#[doc = include_str!("../../../docs/embedded/configuration.md")]
struct Settled;

mod alarms;
mod beside;
mod observed;
use observed::Observed;
mod stop;
pub use beside::Work;
use beside::Working;
mod ports;
use ports::{Ports, Sockets};
mod run;
pub use run::{run, run_with};

/// How long a stop waits for work in hand.
const STOP_WITHIN: Duration = Duration::from_secs(10);

/// Where the children's sockets go when nothing else is said: short, as a socket's path
/// must be.
const SOCKETS: &str = "/tmp";

/// An application whose settings are in the file at `path`, `angzarr.yaml`. There need be
/// none: what it does not say is a variable's ([`Starting::env`]), or the default. A
/// relative path counts from the working directory; one in the file, or in a variable,
/// from the folder that `path` names, and so does the database, `angzarr.db` there.
pub fn on_file(path: impl AsRef<Path>) -> Starting {
    Starting::on(Some(path.as_ref().to_path_buf()))
}

/// An application without a file of settings, whose events are kept in memory, and are
/// gone when it stops: for a test, or a trial. A variable may still say otherwise.
pub fn in_memory() -> Starting {
    Starting::on(None)
}

/// The settings that [`Starting::settings`] changes.
type Change = Box<dyn FnOnce(AppBuilder<Arc<SqliteStore>>) -> AppBuilder<Arc<SqliteStore>> + Send>;

/// The components that [`Starting::with`] was given, registered.
type Components = Box<dyn FnOnce(&mut Registry) -> Result<(), Misconfigured> + Send>;

/// What [`Starting::with_package`] was given, still to be registered.
type Package = Box<
    dyn for<'a> FnOnce(&'a mut Registry, SqliteTables) -> BoxFuture<'a, Result<Work, Report>>
        + Send,
>;

/// An application that is about to start: its components, and what replaces the usual
/// choices.
#[must_use = "nothing is started until `start` is called"]
pub struct Starting {
    /// Where its settings are; none, and its store is in memory.
    file: Option<PathBuf>,
    variables: BTreeMap<OsString, OsString>,
    components: Components,
    packages: Vec<Package>,
    store: Settings,
    spawn: Option<Arc<dyn Spawn>>,
    time: Option<Arc<dyn Time>>,
    /// A client's own until said.
    calls_within: Option<TimeLimit>,
    stop_within: TimeLimit,
    /// What it is called where its measures go, if it is observed.
    observed: Option<String>,
    settings: Change,
}

impl Starting {
    fn on(file: Option<PathBuf>) -> Starting {
        Starting {
            file,
            variables: BTreeMap::new(),
            components: Box::new(|_| Ok(())),
            packages: Vec::new(),
            store: Settings::default(),
            spawn: None,
            time: None,
            calls_within: None,
            stop_within: STOP_WITHIN.into(),
            observed: None,
            settings: Box::new(|app| app),
        }
    }

    /// With `components`: the generated `Components { .. }`, one adapter
    /// (`adapters::Wallet(value)`), or a function that registers them
    /// (`|registry: &mut Registry| ..`). Called again, it adds more. One that cannot be
    /// taken is what [`Starting::start`] fails with. They are registered before a launched
    /// component is: an `UpcasterService` for a launched aggregate is given by
    /// [`Starting::with_package`], or by [`Configured::registry`] in a host of your own.
    pub fn with(mut self, components: impl Register + Send + 'static) -> Starting {
        let before = self.components;
        self.components = Box::new(move |registry| {
            before(registry)?;
            registry.with(components).map(|_| ())
        });
        self
    }

    /// With `package`, components of another crate's that need more than to be registered:
    /// tables of their own, which are in the application's database, and something to do
    /// for as long as it runs ([`Work`]). `angzarr_scheduler::package` is one: with it,
    /// the alarms that a policy sets go off. Called again, it adds more.
    ///
    /// Its components need not be listed in `angzarr.yaml` (`agg-scheduler: {}` may be), and
    /// no caller from outside reaches them: an `expose` there is refused. One that cannot be taken is what [`Starting::start`] fails with, once
    /// the store is open.
    pub fn with_package(
        mut self,
        package: impl for<'a> FnOnce(
            &'a mut Registry,
            SqliteTables,
        ) -> BoxFuture<'a, Result<Work, Report>>
        + Send
        + 'static,
    ) -> Starting {
        self.packages.push(Box::new(package));
        self
    }

    /// Its settings from `variables`, before those of the file: `std::env::vars_os()`, the
    /// program's own environment. (`std::env::vars()` serves too, but panics where any
    /// variable, of whatever program, is not in UTF-8.) A setting's variable is
    /// `ANGZARR_` and its key in upper case, `store.path` as `ANGZARR_STORE_PATH`; an empty
    /// one is not set. [`Starting::start`] fails with one that its setting does not take,
    /// and warns of one that names none. A child inherits none that was taken.
    pub fn env<N: Into<OsString>, V: Into<OsString>>(
        mut self,
        variables: impl IntoIterator<Item = (N, V)>,
    ) -> Starting {
        let variables = variables.into_iter();
        let variables = variables.map(|(name, value)| (name.into(), value.into()));
        self.variables.extend(variables);
        self
    }

    /// How the store's file is opened. Settings that say nothing of what a copy before a
    /// migration is made with (`backer`) have it made with the application's own time.
    ///
    /// **Warning:** with SQLite's `synchronous` weaker than it is by default, a power cut
    /// can lose what was already answered as recorded.
    pub fn store(mut self, settings: Settings) -> Starting {
        self.store = settings;
        self
    }

    /// Its tasks run on `spawn`.
    pub fn spawn_on(mut self, spawn: Arc<dyn Spawn>) -> Starting {
        self.spawn = Some(spawn);
        self
    }

    /// Its one time is `time`: what is recorded, every wait and every limit.
    pub fn time(mut self, time: impl Time + 'static) -> Starting {
        self.time = Some(Arc::new(time));
        self
    }

    /// How long a call of a client of this application (`WalletClient::new(&app)`) may
    /// take. For one call it is said with the call (`SendOptions::within`).
    pub fn calls_within(mut self, limit: impl Into<TimeLimit>) -> Starting {
        self.calls_within = Some(limit.into());
        self
    }

    /// How long [`App::stop`] waits for work in hand.
    ///
    /// **Warning:** what is cut short is handled again at the next start: a reactor may
    /// act twice.
    pub fn stop_within(mut self, limit: impl Into<TimeLimit>) -> Starting {
        self.stop_within = limit.into();
        self
    }

    /// Its log is written to stderr, and its measures and traces are sent to where
    /// OpenTelemetry's standard variables say, as those of `name`. The generated `main` asks
    /// for it; without this call there is neither.
    ///
    /// All of it goes by the variables that [`Starting::env`] was given:
    ///
    /// - `ANGZARR_LOG`: from which level on the log is written, `error`, `warn`, `info` (the
    ///   default), `debug`, `trace` or `off`. Any other ends the start.
    /// - `OTEL_EXPORTER_OTLP_ENDPOINT`: the collector's address. Without one nothing is sent,
    ///   and no thread or connection is made. `OTEL_SERVICE_NAME` goes before `name`, and
    ///   `OTEL_SDK_DISABLED=true` sends nothing. The others are in angzarr-otel's documentation.
    ///
    /// For that it puts in the one listener of `tracing` that a program can have. **Where
    /// yours is there already it stays**, for the log too; the measures are sent, but no
    /// trace. To have those, leave this call out, and use angzarr-otel as your program's
    /// own: its layer in your listener, and the rest by [`Starting::settings`].
    pub fn observed(mut self, name: impl Into<String>) -> Starting {
        self.observed = Some(name.into());
        self
    }

    /// Everything else that an application can be told, as `App::builder` names it:
    /// `.settings(|app| app.max_hops(20))`. What is said here goes before the file and the
    /// environment. Called again, it changes more.
    pub fn settings(
        mut self,
        change: impl FnOnce(AppBuilder<Arc<SqliteStore>>) -> AppBuilder<Arc<SqliteStore>>
        + Send
        + 'static,
    ) -> Starting {
        let before = self.settings;
        self.settings = Box::new(move |app| change(before(app)));
        self
    }

    /// The application, started, on the tokio runtime that this runs on. What is wrong
    /// with a component or a setting is told before a message is taken or a store is opened,
    /// and an entry of a component that is nowhere before a child is started. Refused is a
    /// component that sets alarms in an application without a package, as nothing would let
    /// them go off; but with a
    /// package, which might bring that, once the store is open. Where a variable gave what is wrong, it is
    /// told by the variable's name, and never with what that held.
    pub async fn start(mut self) -> Result<App, HostError> {
        let time = self.time.take();
        let time = time.unwrap_or_else(|| Arc::new(TokioTime::new()));
        let fs = files();
        let Some(name) = self.observed.take() else {
            return self.begun(time, fs).await;
        };
        let (observed, measured) = Observed::begun(&name, &self.variables, &*fs, &time)?;
        let said = self.settings;
        self.settings = Box::new(move |app| said(measured(app)));
        let within = self.stop_within;
        match self.begun(time, fs).await {
            Ok(app) => Ok(App {
                observed: Arc::new(observed),
                ..app
            }),
            Err(refused) => {
                observed.stop(within.into()).await;
                Err(refused)
            }
        }
    }

    async fn begun(self, time: Arc<dyn Time>, fs: Arc<dyn Fs>) -> Result<App, HostError> {
        let spawn = (self.spawn).unwrap_or_else(|| Arc::new(TokioSpawn::current()));
        let file = config::File::at(&*fs, self.file.as_deref())?;
        let registry = registered(self.components)?;
        let here = match file.lists_components() {
            true => InProgram::default(),
            false => in_program(registry.catalog()),
        };
        let read = |here: &InProgram| file.read(&*fs, &self.variables, here);
        let WithVariables {
            config,
            origins,
            strange,
        } = read(&here)?;
        warned(&strange);
        contained(&config, &registry, !self.packages.is_empty())
            .map_err(|error| origins.told(error))?;
        let ports = Sockets::opened(&config).map_err(|error| origins.told(error))?;
        let sockets = sockets(&self.variables);
        let host = Host::launcher(config.clone(), sockets, Arc::clone(&fs), Arc::clone(&time));
        let host = host.read_from(origins.clone()).spawn_on(Arc::clone(&spawn));
        let host = host.start().await?;
        let configured = Configured::of(&config, host, given(registry));
        let configured = configured.await.map_err(|error| origins.told(error))?;
        let here = InProgram {
            aggregates: Some(configured.aggregates()),
            ..here
        };
        // Which aggregates there are is known by now, and so whose snapshots a variable sets.
        let mut configured = match read(&here) {
            Ok(again) => {
                let new = again.strange.into_iter();
                warned(&new.filter(|one| !strange.contains(one)).collect::<Vec<_>>());
                configured.snapshots(&again.config.store.snapshots)
            }
            Err(refused) => {
                configured.shutdown().await;
                return Err(refused);
            }
        };
        if let (true, Err(refused)) = (self.packages.is_empty(), alarms::go_off(&mut configured)) {
            configured.shutdown().await;
            return Err(refused);
        }
        let store = match opened(&config, self.store, fs, &time).await {
            Ok(opened) => opened,
            Err(refused) => {
                configured.shutdown().await;
                return Err(origins.told(refused));
            }
        };
        let besides = match packaged(self.packages, &mut configured, &store).await {
            Ok(besides) => besides,
            Err(refused) => {
                configured.shutdown().await;
                store.close().await;
                return Err(refused);
            }
        };
        let store = Arc::new(SqliteStore::over(store));
        let app = configured.stores(Arc::clone(&store), Arc::clone(&time));
        let app = (self.settings)(app.spawn_on(Arc::clone(&spawn)));
        let limits = (self.calls_within, self.stop_within);
        let started = App::started(app, store, &time, limits).await;
        let started = started.map_err(|error| origins.told(error))?;
        let app = started.beside(besides, &*spawn, &time);
        app.serve(ports, &spawn).await
    }
}

/// What `packages` do beside the application, once each is registered with `configured`,
/// its tables in the database of `store`.
async fn packaged(
    packages: Vec<Package>,
    configured: &mut Configured,
    store: &SqliteConnections,
) -> Result<Vec<Work>, HostError> {
    let mut besides = Vec::new();
    for package in packages {
        let beside = package(configured.registry(), store.tables()).await;
        besides.push(beside.map_err(|cause| HostError::Register { cause })?);
    }
    Ok(besides)
}

/// Whoever set the variables told that they do nothing, if there are any.
fn warned(strange: &[String]) {
    if !strange.is_empty() {
        log::variables_strange(strange);
    }
}

/// `components`, all that the program holds itself, registered: those that are children come
/// after them.
fn registered(components: impl Register) -> Result<Registry, HostError> {
    let mut registry = Registry::with_more_to_come();
    match registry.with(components).map(drop) {
        Ok(()) => Ok(registry),
        Err(refused) => Err(HostError::Register {
            cause: Report::of(&refused),
        }),
    }
}

/// What `registry` has, as the first components that another is given.
fn given(registry: Registry) -> impl Register {
    |to: &mut Registry| {
        *to = registry;
        Ok(())
    }
}

/// The operating system's files, a relative path the working directory's.
fn files() -> Arc<dyn Fs> {
    Arc::new(match std::env::current_dir() {
        Ok(cwd) => Os::new(os::host(), &cwd).expect("a working directory is absolute"),
        Err(why) => Os::without_cwd(os::host(), why),
    })
}

/// The folder of the children's sockets, unless the config names one: the runtime
/// directory of `variables`, where it is short enough.
fn sockets(variables: &BTreeMap<OsString, OsString>) -> PathBuf {
    let runtime = variables.get(OsStr::new("XDG_RUNTIME_DIR"));
    runtime_socket_dir(runtime.map(PathBuf::from)).unwrap_or_else(|| SOCKETS.into())
}

/// The store that `config` names, opened as `settings` say.
async fn opened(
    config: &HostConfig,
    mut settings: Settings,
    fs: Arc<dyn Fs>,
    time: &Arc<dyn Time>,
) -> Result<SqliteConnections, HostError> {
    let (store, opened) = match config.store.in_memory {
        true => ("memory".to_string(), connect::in_memory(&settings).await),
        false => {
            let file = &config.store.path;
            settings.backer.get_or_insert_with(|| Backer {
                time: Arc::clone(time),
                fs: Arc::clone(&fs),
            });
            let opened = match connect::placed(&*fs, file) {
                Ok(real) => connect::to_write(&real, &settings).await,
                Err(error) => Err(error),
            };
            (file.display().to_string(), opened)
        }
    };
    opened.map_err(|error| HostError::Store {
        store,
        cause: Report::of(&KernelError::Store(error)),
    })
}

/// An application that runs. It is cheap to clone, and each clone is the same one: what
/// it takes, tells and offers is `angzarr_embedded_host::App`'s, which it dereferences to.
#[derive(Clone)]
pub struct App {
    app: Arc<angzarr_embedded_host::App<Arc<SqliteStore>>>,
    calls_within: Option<TimeLimit>,
    stop_within: TimeLimit,
    /// What its packages do. It ends with the last clone, if no stop came before.
    working: Arc<Working>,
    /// Likewise, the ports that it answers on.
    ports: Arc<Ports>,
    observed: Arc<Observed>,
    time: Arc<dyn Time>,
}

impl App {
    /// `app` started, `store` its own, on `time`, and how long a client's call and a stop may
    /// take.
    async fn started(
        app: AppBuilder<Arc<SqliteStore>>,
        store: Arc<SqliteStore>,
        time: &Arc<dyn Time>,
        (calls_within, stop_within): (Option<TimeLimit>, TimeLimit),
    ) -> Result<App, HostError> {
        match app.start().await {
            Ok(app) => Ok(App {
                app: Arc::new(app),
                calls_within,
                stop_within,
                working: Arc::default(),
                ports: Arc::default(),
                observed: Arc::default(),
                time: Arc::clone(time),
            }),
            Err(refused) => {
                // Nothing was written: why it does not start is what matters.
                let _ = store.close().await;
                Err(refused)
            }
        }
    }

    /// It, with `besides` at work, on tasks of `spawn`'s and on `time`.
    fn beside(self, besides: Vec<Work>, spawn: &dyn Spawn, time: &Arc<dyn Time>) -> App {
        let works = besides
            .into_iter()
            .map(|beside| beside(Client::from(&self), Arc::clone(time)));
        let working = Arc::new(Working::start(spawn, works.collect()));
        App { working, ..self }
    }

    /// It, answering on `ports`, on tasks of `spawn`'s.
    async fn serve(self, ports: Sockets, spawn: &Arc<dyn Spawn>) -> Result<App, HostError> {
        match ports.serve(&self.app, spawn, &self.time).await {
            Ok(ports) => Ok(App {
                ports: Arc::new(ports),
                ..self
            }),
            Err(refused) => {
                // Why it does not start is what matters.
                let _ = self.stop().await;
                Err(refused)
            }
        }
    }

    /// Where a client in another program reaches it, if the setting `listen` names a port:
    /// for one that named port 0, the port that it got.
    pub fn listens_on(&self) -> Option<SocketAddr> {
        self.ports.listen.address
    }

    /// Where an operator reaches it, by the setting `management_listen`, likewise.
    pub fn management_listens_on(&self) -> Option<SocketAddr> {
        self.ports.management.address
    }

    /// Stops it in order: the clients' port is closed, what its packages do ends, no call is
    /// taken any more, what is under way is finished, for as long as
    /// [`Starting::stop_within`] says (10 seconds for one that [`run`] started), of which
    /// the port has half at most; then the operator's port and the store are closed, and
    /// what was measured last is sent, in the time that is left, of which it has two seconds at
    /// most.
    ///
    /// **Warning:** a program that ends without it, by a `?` in `main` before the stop,
    /// loses nothing that it recorded, but leaves its handlers where they were: what they
    /// had not handled waits for the next start, and a reactor that was cut short acts again.
    pub async fn stop(&self) -> Result<(), StoreError> {
        self.shutdown(self.stop_within).await.stores
    }

    /// [`App::stop`], with as long as `within` for what is under way. Answers how each
    /// child process ended too, for whoever has any.
    pub async fn shutdown(&self, within: impl Into<TimeLimit>) -> Shutdown {
        let within = within.into();
        let began = self.time.steady();
        let left = self.ports.close_to_clients(within, &*self.time);
        let left = left.await;
        self.working.end().await;
        let mut stopped = self.app.shutdown(left).await;
        self.ports.close_to_operators().await;
        let closed = self.app.store().close().await;
        stopped.stores = stopped.stores.and(closed);
        let took = self.time.steady().saturating_sub(began);
        let left = Duration::from(within).saturating_sub(took);
        self.observed.stop(left).await;
        stopped
    }
}

impl Deref for App {
    type Target = angzarr_embedded_host::App<Arc<SqliteStore>>;

    fn deref(&self) -> &Self::Target {
        &self.app
    }
}

/// The application, as a generated client calls it: `WalletClient::new(&app)`.
impl From<&App> for Client {
    fn from(app: &App) -> Client {
        let client = Client::new(Arc::clone(&app.app));
        match app.calls_within {
            Some(limit) => client.within(limit),
            None => client,
        }
    }
}
