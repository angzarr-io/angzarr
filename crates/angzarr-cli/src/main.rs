//! `angzarr`: the command line for angzarr projects.
//!
//! - `angzarr scaffold app | components | python` starts a project from its protos,
//!   and adds the components that they gained;
//! - `angzarr lint app` checks a host config against the protos;
//! - `angzarr probe <component>` takes one component that a child process
//!   serves through the child protocol, a step at a time: what the author of a
//!   client library runs against a child of theirs.
//!
//! The work is the libraries': angzarr-build's scaffolds and lint, and
//! angzarr-embedded-host's probe. Here is the program around them, which is
//! their host. This file gives [`run::run`] the real things (the arguments,
//! the disk, protoc, the environment, the async runtime, the terminal), and
//! nothing else reads or starts any of them.
//!
//! Its third-party dependencies: clap, which parses the line and writes the
//! help; serde, for the answers' JSON; and tokio, the runtime that the probe
//! runs on.

use std::io::IsTerminal;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use angzarr_embedded_host::{Probed, ToStderr, TokioSpawn, TokioTime, runtime_socket_dir};
use cli_support::ExitStatuses;
use file_system::{Fs, Os};

mod args;
mod error;
mod lint;
mod output;
mod probe;
mod run;
mod scaffold;

use error::CliError;
use probe::Launching;
use run::World;

fn main() -> ExitCode {
    let line: Vec<_> = std::env::args_os().collect();
    let fs: Arc<dyn Fs> = match std::env::current_dir().and_then(|cwd| Os::new(os::host(), &cwd)) {
        Ok(fs) => Arc::new(fs),
        Err(why) => Arc::new(Os::without_cwd(os::host(), why)),
    };
    let world = World {
        fs: &*fs,
        scratch: std::env::temp_dir(),
        protoc: std::env::var_os("PROTOC").map_or_else(|| "protoc".into(), PathBuf::from),
        probe: &|launching| probed(&fs, launching),
    };
    let exit = run::run(
        &line,
        &world,
        std::io::stdout().is_terminal(),
        &mut std::io::stdout().lock(),
        &mut std::io::stderr(),
    );
    ExitStatuses::new(false).process(exit)
}

/// The component of `launching` probed: its child launched, its socket in the
/// runtime directory (`$XDG_RUNTIME_DIR`) or `/tmp`, and what it writes on
/// this program's stderr, since stdout is the answer's. Told to end, this
/// program ends the child first, and then says how far it came.
fn probed(fs: &Arc<dyn Fs>, launching: Launching<'_>) -> Result<Probed, CliError> {
    let unstarted = |e: std::io::Error| CliError::Runtime {
        ext_err_txt: e.to_string(),
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(unstarted)?;
    let told = {
        let _in_runtime = runtime.enter();
        told_to_end().map_err(unstarted)?
    };
    let sockets = std::env::var_os("XDG_RUNTIME_DIR").map(PathBuf::from);
    let sockets = runtime_socket_dir(sockets).unwrap_or_else(|| "/tmp".into());
    let spawn = Arc::new(TokioSpawn::new(runtime.handle().clone()));
    Ok(runtime.block_on(angzarr_embedded_host::probe(
        launching.component,
        &launching.languages,
        launching.supervision,
        &sockets,
        Arc::new(ToStderr),
        (Arc::clone(fs), spawn, Arc::new(TokioTime::new())),
        (launching.input, told),
    )))
}

/// Ends when this program is sent SIGTERM or SIGINT, which from now on do not
/// end it themselves.
#[cfg(unix)]
fn told_to_end() -> std::io::Result<impl Future<Output = ()>> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    Ok(async move {
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
    })
}

/// Ends at Ctrl-C.
#[cfg(not(unix))]
fn told_to_end() -> std::io::Result<impl Future<Output = ()>> {
    Ok(async {
        let _ = tokio::signal::ctrl_c().await;
    })
}
