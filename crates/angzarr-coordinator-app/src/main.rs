//! `angzarr-coordinator`: the coordinator beside one business process. It asks the
//! process what it is, an aggregate, a policy, a projector or a reactor, and
//! coordinates that: it stores an aggregate's events in Postgres and publishes them, or
//! brings a handler the events it handles and sends what it answers. One program for every kind, told where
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
//! On the management port alone, `angzarr-component-liveness` and `angzarr-upcaster-liveness`
//! are down while the business process, or its upcaster, hangs: for the liveness probe of
//! that one's own container.
//!
//! **Alerts** are the log's ERROR lines, each with its target. That the broker stays away
//! is `angzarr_bus_nats::connection` for NATS and `angzarr_coordinator::connection` for
//! RabbitMQ, at each failed try after the first five seconds, whether an event waits or
//! not. An alarm for an outage takes those two alone: a stream that waits for the broker,
//! and a handler that is brought no events, have lines of their own beside them.
//!
//! **What is waited for**: the process, the database and the broker, in whatever order
//! they come. What waiting does not mend ends the program with a sentence that says why:
//! a setting, a database without this program's migrations, or a process that is back
//! with other inputs or outputs, which a new start takes.
//!
//! **What a coordinator leaves** that ends without a stop, by SIGKILL, for want of memory
//! or with its machine, or by a stop whose time is over: what it recorded and had not
//! handed to the broker is kept beside the events, and is sent at the next start.
//!
//! **Warning:** neither port asks who calls. A network policy says who reaches them.
//! Built with the feature `delete`, the program deletes streams for good: an operator's
//! request on the management port, a handler's on the port of the calls, so whoever may
//! send an aggregate commands can delete its streams too. Built without it, it refuses
//! every delete, and sends none that a handler here answers with; the log says so.

mod addresses;
mod bus;
mod deletes;
mod drain;
mod drained;
mod error;
mod hangs;
mod log;
mod not_yet;
mod run;
mod secret;
mod settings;
mod store;

use std::collections::BTreeMap;
use std::process::ExitCode;
use std::sync::Arc;

use angzarr_embedded_host::TokioTime;
use angzarr_otel::{Host, Telemetry};
use coded_diagnostic::{Diagnostic, Report};
use tokio::runtime::{Handle, Runtime};
use tracing_subscriber::layer::SubscriberExt as _;

use error::{AppError, Told, Wrong};
use settings::Settings;

fn main() -> ExitCode {
    let ended = match Runtime::new() {
        Ok(runtime) => {
            let ended = runtime.block_on(asked());
            // Not waited for: a name that a library still looks up would hold up the end.
            runtime.shutdown_background();
            ended
        }
        Err(why) => Err(one(&AppError::system(&why))),
    };
    let Err(why) = ended else {
        return ExitCode::SUCCESS;
    };
    for why in &why {
        eprintln!("angzarr-coordinator: {}", Told(why));
    }
    ExitCode::FAILURE
}

/// What the program was asked for, its log and what it measures set up before.
async fn asked() -> Result<(), Vec<Report>> {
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
    done(&asked, &told, telemetry).await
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

/// What was `asked` for; else all that kept it from being done.
async fn done(
    asked: &[String],
    told: &BTreeMap<String, String>,
    telemetry: Option<Telemetry>,
) -> Result<(), Vec<Report>> {
    let asked: Vec<&str> = asked.iter().map(String::as_str).collect();
    let usage = |argument: &str| one(&AppError::usage(argument));
    let time = Arc::new(TokioTime::new());
    match asked[..] {
        [] => {
            let settings = Settings::told(told).map_err(wrong)?;
            run::run(settings, telemetry).await.map_err(|why| vec![why])
        }
        ["migrate"] => {
            let store = settings::told_store(told).map_err(wrong)?;
            let terminated = angzarr_component_serve::terminated().map_err(|why| one(&why))?;
            let applied = tokio::select! {
                applied = store::migrate(&store, time.clone()) => applied.map_err(|why| vec![why])?,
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
            let drained = drain::drain(running, management, &*time).await;
            drained.map_err(|why| vec![why])
        }
        ref other => Err(usage(&other.join(" "))),
    }
}
