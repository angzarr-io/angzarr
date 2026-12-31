//! An application from its config, for a host that has its own files, spawner or
//! languages: it reads no variable, and whoever has none of those starts by
//! [`crate::on_file`].

use std::path::{Path, PathBuf};
use std::sync::Arc;

use angzarr_embedded::{Register, Spawn, Time};
use angzarr_embedded_host::file_system::Fs;
use angzarr_embedded_host::{Configured, Host, HostConfig, HostError, Languages, config};
use angzarr_store_sqlite::SqliteStore;
use angzarr_store_sqlite::connect::{Backer, Backup, Settings};

use crate::ports::Sockets;
use crate::{App, STOP_WITHIN, opened};

/// Runs the application the config at `config` describes: reads it
/// (`angzarr.yaml`, strictly: [`config::parse`]), starts its remote
/// components ([`Host::start`], their sockets in the directory the config
/// names, else in `socket_dir`, the one the application's host chooses: this
/// call reads no environment and knows no default for it), each file it
/// touches on `fs`, the host's filesystem, which it has no default for either:
/// the config, the store's backup before a migration, its children's socket
/// files; and SQLite opens the store, and a child serves, where `fs` places
/// them ([`Fs::real_path`]). It registers them by kind, then `components`, the
/// in-process ones, (a registration it refuses is
/// [`HostError::Register`]), holding what it registers to the in-process
/// `component` entries, by name and kind (one listed and not registered,
/// [`HostError::NotRegistered`]; one registered and not listed,
/// [`HostError::NotListed`]), opens its store (SQLite, `store`; a relative
/// `store.path`, as the default `angzarr.db` is, is in the config's folder,
/// whatever the working directory is) on the
/// caller's runtime, opens the ports that the config names (`listen`,
/// `management_listen`), and starts the [`App`] on it before it returns, resuming the
/// policy work the store still owes. Every task
/// it starts (the config's read, its children's supervisors and their output's
/// copies) is handed to `spawn`, the host's spawner ([`crate::TokioSpawn`] on a
/// `#[tokio::main]`'s runtime): the host's executor, never one of its own.
/// Everything waits on `time`, the host's, and is recorded at its instant
/// ([`crate::TokioTime`] for the system's clock): its children's supervision,
/// the name of the store's backup, the [`App`]. The
/// SQLite store's connections are sqlx's, each with its own worker thread. The
/// [`App`] is how the application sends commands and reads its streams;
/// dropping it tells the children to stop. Its kernel's settings are the
/// config's: `policy`, `retry` and `store.snapshots`. On any refusal the
/// children started are stopped again. Its components' languages are the
/// built-in ones ([`Languages::builtin`]); [`run_with_languages`] loads more,
/// and [`run_with`] runs a config already in hand.
pub async fn run(
    config: impl AsRef<Path>,
    socket_dir: impl Into<PathBuf>,
    fs: Arc<dyn Fs>,
    spawn: Arc<dyn Spawn>,
    time: impl Time + 'static,
    components: impl Register,
) -> Result<App, HostError> {
    run_with_languages(
        config,
        socket_dir,
        Languages::builtin(),
        fs,
        spawn,
        time,
        components,
    )
    .await
}

/// [`run`], its components' `language` one of `languages`: the built-in
/// ones and those the application loads before it starts
/// (`Languages::builtin().with(Language::child("go"))`). A component in a
/// language not among them is refused before anything starts
/// ([`HostError::UnknownLanguage`], its key path and the languages
/// loaded).
pub async fn run_with_languages(
    config: impl AsRef<Path>,
    socket_dir: impl Into<PathBuf>,
    languages: Languages,
    fs: Arc<dyn Fs>,
    spawn: Arc<dyn Spawn>,
    time: impl Time + 'static,
    components: impl Register,
) -> Result<App, HostError> {
    let path = config.as_ref().to_path_buf();
    let config = config::read_on(&*spawn, Arc::clone(&fs), path).await?;
    run_with(config, socket_dir, languages, fs, spawn, time, components).await
}

/// [`run_with_languages`] on `config`, a config already in hand rather
/// than a file: built in code, or read by the caller
/// ([`config::read`]), its relative paths `fs`'s working directory's
/// unless it was read from a file. Its children's sockets go in the directory
/// `config` names (`supervision.socket_dir`), else in `socket_dir`
/// ([`Host::launcher`]). Its host and the App are given `spawn`, the
/// host's spawner, and `time`, the host's time, its host's other settings
/// its defaults, and its store is opened after the config's checks pass
/// ([`Configured::of`]): a host that brings its own store or children's
/// output calls those itself.
pub async fn run_with(
    config: HostConfig,
    socket_dir: impl Into<PathBuf>,
    languages: Languages,
    fs: Arc<dyn Fs>,
    spawn: Arc<dyn Spawn>,
    time: impl Time + 'static,
    components: impl Register,
) -> Result<App, HostError> {
    let time: Arc<dyn Time> = Arc::new(time);
    let ports = Sockets::opened(&config)?;
    let host = Host::launcher(
        config.clone(),
        socket_dir,
        Arc::clone(&fs),
        Arc::clone(&time),
    )
    .languages(languages.clone())
    .spawn_on(Arc::clone(&spawn))
    .start()
    .await?;
    let configured = Configured::of(&config, &languages, host, components).await?;
    let settings = store_settings(&config.store.path, Arc::clone(&fs), Arc::clone(&time));
    let store = match opened(&config, settings, fs, &time).await {
        // Named in its readiness by the file it is (decision 14.164): the
        // store's own name.
        Ok(opened) => Arc::new(SqliteStore::over(opened)),
        Err(refused) => {
            configured.shutdown().await;
            return Err(refused);
        }
    };
    let app = configured.stores(Arc::clone(&store), Arc::clone(&time));
    let app = app.spawn_on(Arc::clone(&spawn));
    let app = App::started(app, store, &time, (None, STOP_WITHIN.into())).await?;
    app.serve(ports, &spawn).await
}

/// The settings `run` opens its store at `path` with: the store's
/// defaults, its backup before a migration named by `time`, the host's, and
/// made on `fs`, the host's filesystem, beside
/// the store there. Its directory is named, not `Backup::Beside`, which is
/// beside the file SQLite opens: where `fs` places it, a path of the disk's
/// and not one of `fs`'s.
fn store_settings(path: &Path, fs: Arc<dyn Fs>, time: Arc<dyn Time>) -> Settings {
    Settings {
        backups: Backup::Into(path.parent().unwrap_or(path).to_path_buf()),
        backer: Some(Backer { time, fs }),
        ..Settings::default()
    }
}

#[cfg(test)]
#[path = "run.test.rs"]
mod tests;
