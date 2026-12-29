//! What becomes of a client's connection, told to the host's measures and log.

use std::sync::{Arc, Mutex, PoisonError};

use angzarr_ports::metrics::Metrics;
use async_nats::Event;
use coded_diagnostic::Diagnostic as _;

use crate::error::NatsError;

/// `messaging.system.name`, as OpenTelemetry names NATS.
const SYSTEM: &str = "nats";

/// Watches the connection of one NATS client, which its host made: whether it stands
/// (`angzarr.bus.connected`), how often one that stood was lost
/// (`angzarr.bus.disconnects`), and, while the server stays away, an alert at each failed
/// try past the few quick ones, under [`crate::CONNECTION`]. It asks the server nothing.
///
/// The client tells its events in the order they came to one callback, which the host sets:
///
/// ```
/// # use std::sync::Arc;
/// # fn options(metrics: Arc<dyn angzarr_ports::metrics::Metrics>) -> async_nats::ConnectOptions {
/// use angzarr_bus_nats::ConnectionWatch;
///
/// let watch = Arc::new(ConnectionWatch::new(metrics));
/// async_nats::ConnectOptions::new().event_callback(move |event| {
///     watch.told(&event);
///     async {}
/// })
/// # }
/// ```
pub struct ConnectionWatch {
    metrics: Arc<dyn Metrics>,
    /// The failed tries since it stood last, and whether it stands.
    seen: Mutex<Seen>,
}

#[derive(Default)]
struct Seen {
    stands: bool,
    failed: u32,
}

/// The failed tries that come before a person is told: a server started again is back
/// within them.
const QUICK: u32 = 2;

impl ConnectionWatch {
    /// One that tells `metrics`, of a client that has yet to connect: it stands not, which
    /// is no loss.
    pub fn new(metrics: Arc<dyn Metrics>) -> ConnectionWatch {
        metrics.bus_connected(SYSTEM, false);
        ConnectionWatch {
            metrics,
            seen: Mutex::default(),
        }
    }

    /// What the client told its host's callback, in the order it came.
    // @spec MANAGE-MEASURE-004
    // @spec BUS-AWAY-001
    pub fn told(&self, event: &Event) {
        let mut seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        match event {
            Event::Connected => {
                *seen = Seen {
                    stands: true,
                    failed: 0,
                };
                self.metrics.bus_connected(SYSTEM, true);
            }
            Event::Disconnected if seen.stands => {
                seen.stands = false;
                let why = NatsError::Disconnected {
                    ext_err_txt: event.to_string(),
                };
                self.metrics.bus_connected(SYSTEM, false);
                self.metrics.bus_disconnected(SYSTEM, why.code());
            }
            // The host closed it: no loss.
            Event::Closed => {
                seen.stands = false;
                self.metrics.bus_connected(SYSTEM, false);
            }
            Event::ClientError(why) if !seen.stands => {
                seen.failed = seen.failed.saturating_add(1);
                if seen.failed > QUICK {
                    alert(seen.failed, why.to_string());
                }
            }
            _ => {}
        }
    }
}

/// The server is away still, after `failed` tries.
fn alert(failed: u32, ext_err_txt: String) {
    let why = NatsError::Disconnected { ext_err_txt };
    tracing::error!(
        target: crate::CONNECTION,
        failed_in_a_row = failed,
        reason = %why.code(),
        error = %why,
        "the connection to the server is away, and tried again",
    );
}

#[cfg(test)]
#[path = "watch.test.rs"]
mod tests;
