//! What becomes of a client's connection, told to the host's measures and log.

use std::sync::{Arc, Mutex, PoisonError};

use angzarr_ports::metrics::Metrics;
use async_nats::Event;
use coded_diagnostic::Diagnostic as _;

use crate::error::NatsError;

/// `messaging.system.name`, as OpenTelemetry names NATS.
const SYSTEM: &str = "nats";

/// Watches the connection of one NATS client, which its host made: whether it stands
/// (`angzarr.bus.connected`), and how often one that stood was lost
/// (`angzarr.bus.disconnects`). It asks the server nothing.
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
    seen: Mutex<Seen>,
}

#[derive(Default)]
struct Seen {
    /// Whether the connection stands.
    stands: bool,
}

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
    pub fn told(&self, event: &Event) {
        let mut seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        match event {
            Event::Connected => {
                seen.stands = true;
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
            _ => {}
        }
    }
}

#[cfg(test)]
#[path = "watch.test.rs"]
mod tests;
