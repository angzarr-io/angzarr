//! The coordinator as a program: its settings, its log, its two ports, an ingester's
//! socket, its database and its broker, joined around one [`App`](angzarr_embedded_host::App). What it coordinates
//! is a business process that it attaches to, in the program `angzarr-coordinator`
//! (src/main.rs), or components that a program has [`Inside`] itself, which is then a
//! `main` of one line ([`Program`]).

mod addresses;
mod bus;
mod deletes;
mod drain;
mod drained;
mod error;
mod hangs;
mod inside;
mod intake;
mod log;
mod not_yet;
mod run;
mod secret;
mod settings;
mod store;

use std::collections::BTreeMap;
use std::process::ExitCode;
use std::sync::Arc;

use angzarr_embedded::Time;
use angzarr_embedded_host::TokioTime;
use angzarr_otel::{Host, Telemetry};
use coded_diagnostic::{Diagnostic, Report};
use tokio::runtime::{Handle, Runtime};
use tracing_subscriber::layer::SubscriberExt as _;

pub use error::ToldWith;
use error::{AppError, Wrong};
pub use inside::{Beside, Inside, Tables};
use settings::Settings;

/// A program that is a coordinator.
#[derive(Clone, Debug)]
pub struct Program {
    /// Its file's name, before what it says when it cannot run.
    name: &'static str,
    /// The components in it; none for one beside a business process.
    inside: Option<Arc<dyn Inside>>,
}

impl Program {
    /// `angzarr-coordinator`, beside whatever process its environment names.
    pub fn beside_a_process() -> Program {
        Program {
            name: "angzarr-coordinator",
            inside: None,
        }
    }

    /// The program `name`, with the components `inside`.
    pub fn with(name: &'static str, inside: Arc<dyn Inside>) -> Program {
        Program {
            name,
            inside: Some(inside),
        }
    }

    /// All of the program: its arguments and its environment read, its log and what it
    /// measures set up, and what it was asked for done, on a runtime of its own.
    pub fn main(&self) -> ExitCode {
        let ended = match Runtime::new() {
            Ok(runtime) => {
                let ended = runtime.block_on(self.asked());
                // Not waited for: a name that a library still looks up would hold up the end.
                runtime.shutdown_background();
                ended
            }
            Err(why) => Err(one(&AppError::system(&why))),
        };
        let Err(why) = ended else {
            return ExitCode::SUCCESS;
        };
        let also = self.inside.as_ref().map_or("", |inside| inside.messages());
        for why in &why {
            eprintln!("{}: {}", self.name, ToldWith(why, also));
        }
        ExitCode::FAILURE
    }

    /// The coordinator, as `told` says in place of the environment, on `time`, until the
    /// process is told to stop. It installs nothing for the whole process.
    ///
    /// # Errors
    ///
    /// All that kept it from running, or from running on.
    pub async fn run(
        &self,
        told: &BTreeMap<String, String>,
        telemetry: Option<Telemetry>,
        time: Arc<dyn Time>,
    ) -> Result<(), Vec<Report>> {
        let settings = Settings::told(told, self.inside.clone()).map_err(wrong)?;
        let ran = run::run(settings, telemetry, time).await;
        ran.map_err(|why| vec![why])
    }

    /// What the program was asked for, its log and what it measures set up before.
    async fn asked(&self) -> Result<(), Vec<Report>> {
        let told: BTreeMap<String, String> = std::env::vars_os()
            .filter_map(|(name, value)| {
                let name = name.into_string().ok()?;
                // What is wrong with one of the standard's, angzarr-otel tells.
                let value = match name.starts_with("OTEL_") {
                    true => value.to_string_lossy().into_owned(),
                    false => value.into_string().ok()?,
                };
                Some((name, value))
            })
            .collect();
        let least = settings::log_level(&told);
        let asked: Vec<String> = (std::env::args_os().skip(1))
            .map(|argument| argument.to_string_lossy().into_owned())
            .collect();
        // Of the coordinator alone: the others are over at once.
        let telemetry = match asked[..] {
            [] => Some(telemetry(&told)?),
            _ => None,
        };
        let listener = tracing_subscriber::registry()
            .with(telemetry.as_ref().and_then(Telemetry::layer))
            .with(log::layer(least, std::io::stderr));
        // The first in the process, so it is taken.
        let _ = tracing::subscriber::set_global_default(listener);
        self.done(&asked, &told, telemetry).await
    }

    /// What was `asked` for; else all that kept it from being done.
    async fn done(
        &self,
        asked: &[String],
        told: &BTreeMap<String, String>,
        telemetry: Option<Telemetry>,
    ) -> Result<(), Vec<Report>> {
        let asked: Vec<&str> = asked.iter().map(String::as_str).collect();
        let usage = |argument: &str| one(&AppError::usage(argument));
        let time = Arc::new(TokioTime::new());
        match asked[..] {
            [] => self.run(told, telemetry, time).await,
            ["migrate"] => {
                let store = settings::told_store(told).map_err(wrong)?;
                let terminated = angzarr_component_serve::terminated().map_err(|why| one(&why))?;
                let applied = tokio::select! {
                    applied = store::migrate(&store, time.clone()) => applied.map_err(|why| vec![why])?,
                    () = terminated => return Err(one(&AppError::migration_stopped())),
                };
                tracing::info!(applied, "the database is up to date");
                Ok(())
            }
            ["drain", ref process @ ..] if process.len() < 2 => {
                let process = process.first().copied().unwrap_or("1");
                let running = process.parse().ok().filter(|process| *process > 0);
                let running = running.ok_or_else(|| usage(process))?;
                let management = settings::told_management(told).map_err(wrong)?;
                let drained = drain::drain(running, management, &*time).await;
                drained.map_err(|why| vec![why])
            }
            ref other => Err(usage(&other.join(" "))),
        }
    }
}

/// Where measures and traces go, as `told`.
fn telemetry(told: &BTreeMap<String, String>) -> Result<Telemetry, Vec<Report>> {
    let system = |why| one(&AppError::system(&why));
    let cwd = std::env::current_dir().map_err(system)?;
    let fs = file_system::Os::new(os::host(), &cwd).map_err(system)?;
    let host = Host {
        runtime: Handle::current(),
        time: Arc::new(TokioTime::new()),
    };
    Ok(Telemetry::told(told, &fs, host))
}

fn wrong(settings: Vec<Wrong>) -> Vec<Report> {
    settings.iter().map(|one| Report::of(one)).collect()
}

fn one(why: &impl Diagnostic) -> Vec<Report> {
    vec![Report::of(why)]
}
