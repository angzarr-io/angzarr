//! What tells an application's program to stop.

use std::future::Future;

use angzarr_embedded_host::Signals;
use tokio::runtime::Builder;
use tokio::sync::oneshot;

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
    /// A thread of its own hears both, until the program ends: also once the application has
    /// stopped, and while every other thread is held up.
    ///
    /// # Errors
    ///
    /// The system's, where they cannot be heard.
    pub fn terminated(&self) -> std::io::Result<impl Future<Output = ()> + use<>> {
        let hears = Builder::new_current_thread().enable_io().build()?;
        let mut signals = {
            let _on = hears.enter();
            Signals::heard()?
        };
        let children = self.host().children();
        let (tells, told) = oneshot::channel();
        let heard = async move {
            signals.told().await;
            tracing::info!("stopping: Ctrl-C again ends it now");
            // Nobody may wait for it any more.
            let _ = tells.send(());
            signals.told().await;
            children.kill();
            std::process::exit(AT_ONCE)
        };
        let thread = std::thread::Builder::new().name("angzarr-signals".to_string());
        thread.spawn(move || hears.block_on(heard))?;
        Ok(async move {
            // The thread ends with the program alone.
            let _ = told.await;
        })
    }
}
