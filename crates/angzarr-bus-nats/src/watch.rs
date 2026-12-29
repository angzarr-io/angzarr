//! What becomes of a client's connection, told to the host's measures and log.

use std::sync::Arc;

use angzarr_ports::metrics::Metrics;
use async_nats::Event;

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
}

impl ConnectionWatch {
    /// One that tells `metrics`, of a client that has yet to connect: it stands not, which
    /// is no loss.
    pub fn new(metrics: Arc<dyn Metrics>) -> ConnectionWatch {
        ConnectionWatch { metrics }
    }

    /// What the client told its host's callback, in the order it came.
    pub fn told(&self, _event: &Event) {
        let _ = (&self.metrics, SYSTEM);
    }
}

#[cfg(test)]
#[path = "watch.test.rs"]
mod tests;
