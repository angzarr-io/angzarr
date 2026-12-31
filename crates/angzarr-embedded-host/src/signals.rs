//! [`Signals`]: the word of the system, or of whoever started a program, that it is to stop.

#[cfg(unix)]
use tokio::signal::unix::{signal, Signal, SignalKind};
#[cfg(windows)]
use tokio::signal::windows::{ctrl_c, CtrlC};

/// What tells a program to stop: SIGTERM, as `kill`, systemd and Kubernetes send it, and
/// Ctrl-C; on Windows Ctrl-C alone. For a program that hears them: no library asks for them.
pub struct Signals {
    #[cfg(unix)]
    terminate: Signal,
    #[cfg(unix)]
    interrupt: Signal,
    #[cfg(windows)]
    interrupt: CtrlC,
}

impl Signals {
    /// From now on the program hears them, and none ends it by itself any more, not even
    /// once this is dropped.
    ///
    /// # Errors
    ///
    /// The system's, where they cannot be heard.
    ///
    /// # Panics
    ///
    /// Outside a tokio runtime.
    pub fn heard() -> std::io::Result<Signals> {
        Ok(Signals {
            #[cfg(unix)]
            terminate: signal(SignalKind::terminate())?,
            #[cfg(unix)]
            interrupt: signal(SignalKind::interrupt())?,
            #[cfg(windows)]
            interrupt: ctrl_c()?,
        })
    }

    /// Ends once the program is told to stop, since the last time that this ended.
    pub async fn told(&mut self) {
        #[cfg(unix)]
        tokio::select! {
            _ = self.terminate.recv() => {}
            _ = self.interrupt.recv() => {}
        }
        #[cfg(windows)]
        let _ = self.interrupt.recv().await;
    }
}
