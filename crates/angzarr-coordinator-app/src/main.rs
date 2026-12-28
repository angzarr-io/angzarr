//! `angzarr-coordinator`: the coordinator beside one business process. It asks the
//! process what it is, an aggregate, a policy or a projector, and coordinates that: it
//! stores an aggregate's events in Postgres and publishes them, or brings a handler the
//! events it handles and sends what it answers. One program for every kind, told where
//! things are by its environment ([`settings`]).
//!
//! ```text
//! angzarr-coordinator            runs, until SIGTERM
//! angzarr-coordinator migrate    updates the database, and ends
//! angzarr-coordinator drain      has the coordinator, process 1 or the one named,
//!                                finish its work, and ends once it has
//! ```
//!
//! **Health** is `grpc.health.v1`, on both ports: `angzarr-liveness` once the ports are
//! open, `angzarr-readiness` while the business process is attached and the program does
//! not stop. A broker that is away changes neither: commands are accepted without it.
//!
//! **What is waited for**: the process, the database and the broker, in whatever order
//! they come. What waiting does not mend ends the program with a sentence that says why:
//! a setting, a database without this program's migrations, or a process that is back
//! with other inputs or outputs, which a new start takes.
//!
//! **What does not arrive, at present:** a coordinator that ends without a stop, by
//! SIGKILL, for want of memory or with its machine, leaves behind what it recorded and
//! had not yet handed to the broker, all of it since the broker went away. So does a stop
//! whose time is over. Those events are safe in the database, but no handler is brought
//! them until something later happens to the same stream, or an operator catches the
//! publisher up over the management port.
//!
//! **Warning:** neither port asks who calls. A network policy says who reaches them; the
//! management port deletes streams.

mod addresses;
mod bus;
mod drain;
mod drained;
mod elsewhere;
mod error;
mod lines;
mod not_yet;
mod run;
mod secret;
mod settings;
mod store;

use std::collections::BTreeMap;
use std::process::ExitCode;

use angzarr_embedded_host::TokioTime;
use coded_diagnostic::{Diagnostic, Report};

use error::{AppError, Told, Wrong};
use settings::Settings;

#[tokio::main]
async fn main() -> ExitCode {
    let told: BTreeMap<String, String> = std::env::vars_os()
        .filter_map(|(name, value)| Some((name.into_string().ok()?, value.into_string().ok()?)))
        .collect();
    let least = settings::log_level(&told);
    // The first in the process, so it is taken.
    let _ = tracing::subscriber::set_global_default(lines::Lines::from(least));
    let asked: Vec<String> = (std::env::args_os().skip(1))
        .map(|argument| argument.to_string_lossy().into_owned())
        .collect();
    match done(&asked, &told).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(why) => {
            for why in &why {
                eprintln!("angzarr-coordinator: {}", Told(why));
            }
            ExitCode::FAILURE
        }
    }
}

fn wrong(settings: Vec<Wrong>) -> Vec<Report> {
    settings.iter().map(|one| Report::of(one)).collect()
}

fn one(why: &impl Diagnostic) -> Vec<Report> {
    vec![Report::of(why)]
}

/// What was `asked` for; else all that kept it from being done.
async fn done(asked: &[String], told: &BTreeMap<String, String>) -> Result<(), Vec<Report>> {
    let asked: Vec<&str> = asked.iter().map(String::as_str).collect();
    let usage = |argument: &str| one(&AppError::usage(argument));
    let time = TokioTime::new();
    match asked[..] {
        [] => {
            let settings = Settings::told(told).map_err(wrong)?;
            run::run(settings).await.map_err(|why| vec![why])
        }
        ["migrate"] => {
            let store = settings::told_store(told).map_err(wrong)?;
            let terminated = angzarr_component_serve::terminated().map_err(|why| one(&why))?;
            let applied = tokio::select! {
                applied = store::migrate(&store, &time) => applied.map_err(|why| vec![why])?,
                () = terminated => return Err(one(&AppError::MigrationStopped)),
            };
            tracing::info!(applied, "the database is up to date");
            Ok(())
        }
        ["drain", ref process @ ..] if process.len() < 2 => {
            let process = process.first().copied().unwrap_or("1");
            let running = process.parse().ok().filter(|process| *process > 0);
            let running = running.ok_or_else(|| usage(process))?;
            let management = settings::told_management(told).map_err(wrong)?;
            let drained = drain::drain(running, management, &time).await;
            drained.map_err(|why| vec![why])
        }
        ref other => Err(usage(&other.join(" "))),
    }
}
