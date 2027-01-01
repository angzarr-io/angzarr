//! What tells an application's program to stop.

use std::future::Future;

use angzarr_embedded::Spawn as _;
use angzarr_embedded_host::{Signals, TokioSpawn};

use crate::App;

/// How a program ends that was told to stop twice: the status of one that Ctrl-C ends.
const AT_ONCE: i32 = 130;

impl App {
    /// Ends once the program is told to stop: by SIGTERM, as `kill`, systemd and a container
    /// send it, or by Ctrl-C. The generated `main` stops the application then.
    ///
    /// **Told a second time**, the whole program ends at once, with status 130, and waits
    /// for nobody: a child process is killed, with all that it started. What was recorded is
    /// kept; a client whose answer was under way does not get it.
    ///
    /// # Errors
    ///
    /// The system's, where they cannot be heard.
    ///
    /// # Panics
    ///
    /// Outside a tokio runtime.
    pub fn terminated(&self) -> std::io::Result<impl Future<Output = ()> + use<>> {
        let mut signals = Signals::heard()?;
        let children = self.host().children();
        Ok(async move {
            signals.told().await;
            tracing::info!("stopping: Ctrl-C again ends it now");
            TokioSpawn::current().spawn(Box::pin(async move {
                signals.told().await;
                children.kill();
                std::process::exit(AT_ONCE)
            }));
        })
    }
}
