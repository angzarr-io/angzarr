//! `angzarr-app`: starts an application from its `angzarr.yaml`, whose components are
//! programs of their own, in Python say, and runs it until it is told to stop. Nobody
//! writes or builds Rust for it.
//!
//! ```text
//! angzarr-app [FILE]    FILE is angzarr.yaml in this folder, unless it is said
//! ```
//!
//! It is the `main` that `angzarr scaffold app` writes for a Rust application, with no
//! component compiled in: a host as that one is, by the crate angzarr-app, which has what
//! the start, the settings and the stop are.
//!
//! - **Each component is launched**, by the `launch` of its entry. Inside is the scheduler
//!   alone, which lets the alarms go off that a policy sets: it is there if the file lists
//!   it, `agg-scheduler: {}`, and a component that sets alarms does not start without it.
//! - **A setting** is the file's or, before it, its variable's: docs/embedded/configuration.md
//!   has them all. The database is `angzarr.db`, in the file's folder, and
//!   `ANGZARR_STORE_IN_MEMORY=true` keeps the events in memory, for a test. The
//!   application takes calls where `ANGZARR_LISTEN` says.
//!   **Warning:** nothing there is encrypted, and nobody is asked who they are.
//! - **Its log** goes to stderr, from the level on that `ANGZARR_LOG` names (`info`), and so
//!   does what a component writes.
//! - **OpenTelemetry is built in, and on by default:** give the address of a collector in
//!   `OTEL_EXPORTER_OTLP_ENDPOINT`, and measures and traces are sent there, as the folder's
//!   name unless `OTEL_SERVICE_NAME` says another (angzarr-otel has the variables). Without
//!   the address nothing is sent.
//! - **Ctrl-C or SIGTERM** stops it in order, for ten seconds at most; a second one ends it
//!   at once. It ends with status 0 after a stop in order, and with 1 and a sentence that
//!   says what to mend if it could not start.

mod error;

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use angzarr_app::file_system::{Fs, Os};
use angzarr_app::{App, HostConfig, SqliteTables, Work, os};
use angzarr_embedded::{BoxFuture, Registry, v1::component_descriptor::Kind};
use angzarr_embedded_host::ComponentConfig;
use angzarr_embedded_host::config::{File, InProgram};
use coded_diagnostic::Report;
use tokio::runtime::Runtime;

use error::{Why, Wrong};

/// The file of an application's settings, unless another is named.
const FILE: &str = "angzarr.yaml";

/// The entry of the scheduler, which is inside.
const SCHEDULER: &str = "agg-scheduler";

/// How the types of the messages begin that the scheduler takes.
const ALARMS: &str = "io.angzarr.scheduler.";

const HELP: &str = "\
Starts an angzarr application whose components are programs of their own.

Usage: angzarr-app [FILE]

  FILE       its settings, with each component and what launches it: angzarr.yaml in this
             folder, unless another is named
  --help     this
  --version  the version

ANGZARR_LISTEN=127.0.0.1:50051 opens a port for its clients. Ctrl-C stops it.
";

fn main() -> ExitCode {
    let asked: Vec<_> = std::env::args_os().skip(1).collect();
    let ended = asked_for(&asked).and_then(|asked| match asked {
        Asked::Told(text) => {
            print!("{text}");
            Ok(())
        }
        Asked::Started(file) => {
            let runtime = Runtime::new()?;
            let ended = runtime.block_on(run(&file));
            // Not waited for: a name that a library still looks up would hold up the end.
            runtime.shutdown_background();
            ended
        }
    });
    match ended {
        Ok(()) => ExitCode::SUCCESS,
        Err(why) => {
            eprintln!("angzarr-app: {why}");
            ExitCode::FAILURE
        }
    }
}

/// What the program is to do.
enum Asked {
    Started(PathBuf),
    Told(String),
}

/// What `arguments` ask for.
fn asked_for(arguments: &[OsString]) -> Result<Asked, Why> {
    let texts: Vec<_> = arguments.iter().map(|one| one.to_string_lossy()).collect();
    let texts: Vec<&str> = texts.iter().map(|one| &**one).collect();
    match texts[..] {
        [] => Ok(Asked::Started(FILE.into())),
        ["--help" | "-h"] => Ok(Asked::Told(HELP.to_string())),
        ["--version" | "-V"] => {
            let version = env!("CARGO_PKG_VERSION");
            Ok(Asked::Told(format!("angzarr-app {version}\n")))
        }
        [file] if !file.starts_with('-') => Ok(Asked::Started((&arguments[0]).into())),
        ref other => {
            let argument = other.join(" ");
            Err(Wrong::Usage { argument }.into())
        }
    }
}

/// The application of `file`, from its start to its stop.
async fn run(file: &Path) -> Result<(), Why> {
    let fs = Os::new(os::host(), &std::env::current_dir()?)?;
    let app = angzarr_app::on_file(file)
        .env(std::env::vars_os())
        .observed(folder(&fs, file));
    let app = match config(&fs, file)?.component(SCHEDULER) {
        Some(_) => app.with_package(angzarr_scheduler::package),
        None => app.with_package(no_alarms),
    };
    let app = app.start().await?;
    let ended = ran(&app).await;
    app.stop().await.map_err(|why| Why::App(why.into()))?;
    ended
}

/// Until the program is told to stop.
async fn ran(app: &App) -> Result<(), Why> {
    app.terminated()?.await;
    Ok(())
}

/// The name of the folder of `file`: what tells this application's measures from another's.
fn folder(fs: &dyn Fs, file: &Path) -> String {
    let real = fs.real_path(file).unwrap_or_default();
    let folder = real.parent().and_then(Path::file_name);
    folder.map_or("angzarr-app".to_string(), |name| {
        name.to_string_lossy().into_owned()
    })
}

/// Whether nothing starts the component of `entry`.
fn launches_nothing(entry: &ComponentConfig) -> bool {
    entry.launch.as_ref().is_none_or(Vec::is_empty)
}

/// What `file` says, with the variables before it. Refused here is what a program with no
/// component of its own cannot start, and one that has some could.
fn config(fs: &dyn Fs, file: &Path) -> Result<HostConfig, Why> {
    let path = file.display().to_string();
    if !fs.exists(file).unwrap_or(true) {
        return Err(Wrong::NoFile { path }.into());
    }
    let variables = std::env::vars_os().collect();
    let read = File::at(fs, Some(file))?.read(fs, &variables, &InProgram::default())?;
    let components = &read.config.components;
    let mut unlaunched = components
        .iter()
        .filter(|(name, entry)| launches_nothing(entry) && *name != SCHEDULER);
    match unlaunched.next() {
        _ if components.is_empty() => Err(Wrong::NoComponents { path }.into()),
        Some((component, _)) => {
            let component = component.clone();
            Err(Wrong::NoLaunch { component }.into())
        }
        None => Ok(read.config),
    }
}

/// In place of the scheduler: refuses a component that sets alarms, before the application
/// takes a message.
fn no_alarms(registry: &mut Registry, _: SqliteTables) -> BoxFuture<'_, Result<Work, Report>> {
    let refused = sets_alarms(registry).map(|component| {
        let component = component.to_string();
        Report::of(&Wrong::NoScheduler { component })
    });
    let none: Work = Box::new(|_, _| Box::pin(std::future::ready(())));
    Box::pin(std::future::ready(refused.map_or(Ok(none), Err)))
}

/// The first component of `registry` that sets alarms.
fn sets_alarms(registry: &Registry) -> Option<&str> {
    let sends = |sends: &[String]| sends.iter().any(|sent| sent.starts_with(ALARMS));
    let mut all = registry.descriptors().iter();
    let sets = all.find(|component| match &component.kind {
        Some(Kind::Policy(policy)) => sends(&policy.sends),
        Some(Kind::Reactor(reactor)) => sends(&reactor.sends),
        _ => false,
    });
    sets.map(|component| component.name.as_str())
}

#[cfg(test)]
#[path = "main.test.rs"]
mod tests;
