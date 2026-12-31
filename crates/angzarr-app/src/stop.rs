//! What tells an application's program to stop.

use std::future::Future;

use angzarr_embedded::Spawn as _;
use angzarr_embedded_host::{Signals, TokioSpawn};

/// How a program ends that was told to stop twice: the status of one that Ctrl-C ends.
const AT_ONCE: i32 = 130;

/// Ends once the program is told to stop: by SIGTERM, as `kill`, systemd and a container
/// send it, or by Ctrl-C. The generated `main` stops the application then.
///
/// **Told a second time**, the whole program ends at once, with status 130, and waits for
/// nobody. What was recorded is kept; a client whose answer was under way does not get it.
///
/// # Errors
///
/// The system's, where they cannot be heard.
///
/// # Panics
///
/// Outside a tokio runtime.
pub fn terminated() -> std::io::Result<impl Future<Output = ()>> {
    let mut signals = Signals::heard()?;
    Ok(async move {
        signals.told().await;
        TokioSpawn::current().spawn(Box::pin(async move {
            signals.told().await;
            std::process::exit(AT_ONCE)
        }));
    })
}
