//! Starts an angzarr application that is written in Rust.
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
//! let app = angzarr_app::on_file("shop.db")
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
//! angzarr's other crates open nothing, start nothing and read no clock: their host
//! hands it all in. This crate is such a host, with the choices that most applications
//! make, and it is the only one of angzarr's that makes any. Each is replaced by one
//! call:
//!
//! | What | Unless said otherwise | Said by |
//! |---|---|---|
//! | the store | SQLite in the file given, made if there is none, a copy put beside it before a migration | [`Starting::store`] |
//! | tasks | the tokio runtime that it is started on | [`Starting::spawn_on`] |
//! | the time | tokio's timer, and the system's clock | [`Starting::time`] |
//! | how long a client's call may take | 30 seconds, as any client's ([`Client`]) | [`Starting::calls_within`]; for one call, `SendOptions::within` |
//! | how long a stop waits for work in hand | 10 seconds | [`Starting::stop_within`] |
//! | everything else | what `App::builder` says | [`Starting::settings`] |
//!
//! An application with an angzarr.yaml, which may have components in other languages, is
//! started by [`run`]: its host gives it the files, the tasks and the time.
//!
//! It starts no runtime, handles no signal and answers on no port. At the start each
//! handler is handed what still waited for it when the last program ended; what was
//! recorded before a handler was there it is handed when that is asked for
//! (`App::catch_up_all`).
//!
//! **One program for each file.** Nothing prevents a second one from being started on
//! the same file. No event is lost or written twice then, but the second takes up what
//! the first is at work on, so a reactor may act twice; and after that each program's
//! handlers hear only of what that program records.

use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::markup::Client;
use angzarr_embedded::{
    KernelError, Misconfigured, Register, Registry, Spawn, StoreError, Time, TimeLimit,
    coded_diagnostic::Report,
};
use angzarr_embedded_host::AppBuilder;
use angzarr_embedded_host::file_system::{Fs, Os};
/// What the arguments and the answers of [`run`] are made of.
pub use angzarr_embedded_host::{
    AppError, HostConfig, HostError, Languages, Shutdown, TokioSpawn, TokioTime, file_system, os,
    runtime_socket_dir,
};
use angzarr_store_sqlite::connect::{self, Backer, Settings};
use angzarr_store_sqlite::{SqliteConnections, SqliteStore};

mod run;
pub use run::{run, run_with, run_with_languages};

/// How long a stop waits for work in hand.
const STOP_WITHIN: Duration = Duration::from_secs(10);

/// An application whose events are kept in the file at `path`, which is made if there
/// is none; its folder is not. A relative path counts from the working directory.
pub fn on_file(path: impl AsRef<Path>) -> Starting {
    Starting::on(Some(path.as_ref().to_path_buf()))
}

/// An application whose events are kept in memory, and are gone when it stops: for a
/// test, or a trial.
pub fn in_memory() -> Starting {
    Starting::on(None)
}

/// The settings that [`Starting::settings`] changes.
type Change = Box<dyn FnOnce(AppBuilder<Arc<SqliteStore>>) -> AppBuilder<Arc<SqliteStore>> + Send>;

/// An application that is about to start: its components, and what replaces the usual
/// choices.
#[must_use = "nothing is started until `start` is called"]
pub struct Starting {
    file: Option<PathBuf>,
    registry: Registry,
    /// Why the first component that was not taken was not.
    refused: Option<Misconfigured>,
    store: Settings,
    spawn: Option<Arc<dyn Spawn>>,
    time: Option<Arc<dyn Time>>,
    /// A client's own until said.
    calls_within: Option<TimeLimit>,
    stop_within: TimeLimit,
    settings: Change,
}

impl Starting {
    fn on(file: Option<PathBuf>) -> Starting {
        Starting {
            file,
            registry: Registry::new(),
            refused: None,
            store: Settings::default(),
            spawn: None,
            time: None,
            calls_within: None,
            stop_within: STOP_WITHIN.into(),
            settings: Box::new(|app| app),
        }
    }

    /// With `components`: the generated `Components { .. }`, one adapter
    /// (`adapters::Wallet(value)`), or a function that registers them
    /// (`|registry: &mut Registry| ..`). Called again, it adds more. One that cannot be
    /// taken is what [`Starting::start`] fails with.
    pub fn with(mut self, components: impl Register) -> Starting {
        if self.refused.is_none() {
            self.refused = self.registry.with(components).err();
        }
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

    /// Everything else that an application can be told, as `App::builder` names it:
    /// `.settings(|app| app.max_hops(20))`. Called again, it changes more.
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
    /// with a component or a setting is told before anything of it runs, and a store that
    /// cannot be opened as it is.
    pub async fn start(self) -> Result<App, HostError> {
        if let Some(refused) = self.refused {
            let cause = Report::of(&refused);
            return Err(HostError::Register { cause });
        }
        let time = self.time.unwrap_or_else(|| Arc::new(TokioTime::new()));
        let spawn = (self.spawn).unwrap_or_else(|| Arc::new(TokioSpawn::current()));
        let opened = opened(self.file.as_deref(), self.store, &time).await;
        let opened = opened.map_err(|error| unopened(self.file.as_deref(), error));
        let store = Arc::new(SqliteStore::over(opened?));
        let app = angzarr_embedded_host::App::builder(Arc::clone(&store), self.registry, time);
        let app = (self.settings)(app.spawn_on(spawn));
        App::started(app, store, (self.calls_within, self.stop_within)).await
    }
}

/// The store in `file`, or in memory, could not be opened, for `error`.
fn unopened(file: Option<&Path>, error: StoreError) -> HostError {
    HostError::Store {
        store: file.map_or("memory".to_string(), |file| file.display().to_string()),
        cause: Report::of(&KernelError::Store(error)),
    }
}

/// The store in `file`, or in memory, opened as `settings` say.
async fn opened(
    file: Option<&Path>,
    mut settings: Settings,
    time: &Arc<dyn Time>,
) -> Result<SqliteConnections, StoreError> {
    let Some(file) = file else {
        return connect::in_memory(&settings).await;
    };
    let fs = Arc::new(match std::env::current_dir() {
        Ok(cwd) => Os::new(os::host(), &cwd).expect("a working directory is absolute"),
        Err(why) => Os::without_cwd(os::host(), why),
    });
    let real = connect::placed(&*fs, file)?;
    settings.backer.get_or_insert_with(|| Backer {
        time: Arc::clone(time),
        fs: Arc::clone(&fs) as Arc<dyn Fs>,
    });
    connect::to_write(&real, &settings).await
}

/// An application that runs. It is cheap to clone, and each clone is the same one: what
/// it takes, tells and offers is `angzarr_embedded_host::App`'s, which it dereferences to.
#[derive(Clone)]
pub struct App {
    app: Arc<angzarr_embedded_host::App<Arc<SqliteStore>>>,
    calls_within: Option<TimeLimit>,
    stop_within: TimeLimit,
}

impl App {
    /// `app` started, `store` its own, and how long a client's call and a stop may take.
    async fn started(
        app: AppBuilder<Arc<SqliteStore>>,
        store: Arc<SqliteStore>,
        (calls_within, stop_within): (Option<TimeLimit>, TimeLimit),
    ) -> Result<App, HostError> {
        match app.start().await {
            Ok(app) => Ok(App {
                app: Arc::new(app),
                calls_within,
                stop_within,
            }),
            Err(refused) => {
                // Nothing was written: why it does not start is what matters.
                let _ = store.close().await;
                Err(refused)
            }
        }
    }

    /// Stops it in order: no call is taken any more, what is under way is finished, for as
    /// long as [`Starting::stop_within`] says (10 seconds for one that [`run`] started),
    /// and the store is closed.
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
        let mut stopped = self.app.shutdown(within).await;
        let closed = self.app.store().close().await;
        stopped.stores = stopped.stores.and(closed);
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
