//! What becomes of a client's connection, told to the host's measures and log.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use angzarr_ports::metrics::Metrics;
use angzarr_ports::Time;
use async_nats::{ClientError, Event};
use coded_diagnostic::Diagnostic as _;

use crate::error::NatsError;

/// `messaging.system.name`, as OpenTelemetry names NATS.
const SYSTEM: &str = "nats";

/// Watches the connection of one NATS client, which its host made: whether it stands
/// (`angzarr.bus.connected`), how often one that stood was lost
/// (`angzarr.bus.disconnects`), and, while the server stays away, an alert at each failed
/// try past the few quick ones, under [`crate::CONNECTION`]. It asks the server nothing.
///
/// A try is quick for five seconds from the loss, or from the first that failed: a server
/// that is started again is back by then, and the client tries ten times in the first of
/// them. A client that its host lets give up (`ConnectOptions::max_reconnects`) is one
/// alert as it does, however soon: its connection is tried no more.
///
/// **One outage, two who tell of it.** While an event waits for the broker, the runtime that is
/// to send it alerts too, at each failed try. So whoever has a person called takes one of the
/// two: this one, whose log has a target of its own, speaks also while nothing waits.
///
/// A host that may start while the server is away sets
/// `ConnectOptions::retry_on_initial_connect`, or hears nothing of it here: without that
/// the client's `connect` fails, and is all that says so.
///
/// The client tells its events in the order they came to one callback, which the host sets:
///
/// ```
/// # use std::sync::Arc;
/// # use angzarr_ports::{metrics::Metrics, Time};
/// # fn options(metrics: Arc<dyn Metrics>, time: Arc<dyn Time>) -> async_nats::ConnectOptions {
/// use angzarr_bus_nats::ConnectionWatch;
///
/// let watch = Arc::new(ConnectionWatch::new(metrics, time));
/// async_nats::ConnectOptions::new().event_callback(move |event| {
///     watch.told(&event);
///     async {}
/// })
/// # }
/// ```
pub struct ConnectionWatch {
    metrics: Arc<dyn Metrics>,
    time: Arc<dyn Time>,
    seen: Mutex<Seen>,
}

#[derive(Default)]
struct Seen {
    stands: bool,
    /// Since when it does not, by [`Time::steady`]: none before a try has failed.
    away: Option<Duration>,
    /// The tries that failed since.
    failed: u32,
}

/// How long the tries are quick before a person is told: what three take on the curve that
/// every other connection of angzarr's is tried again on (1 s, then 1.6 times as long each).
const QUICK: Duration = Duration::from_secs(5);

impl ConnectionWatch {
    /// One that tells `metrics`, of a client that has yet to connect: it stands not, which
    /// is no loss.
    pub fn new(metrics: Arc<dyn Metrics>, time: Arc<dyn Time>) -> ConnectionWatch {
        metrics.bus_connected(SYSTEM, false);
        ConnectionWatch {
            metrics,
            time,
            seen: Mutex::default(),
        }
    }

    /// What the client told its host's callback, in the order it came.
    // @spec MANAGE-MEASURE-005
    // @spec BUS-AWAY-001
    pub fn told(&self, event: &Event) {
        let mut seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        match event {
            Event::Connected => {
                *seen = Seen {
                    stands: true,
                    ..Seen::default()
                };
                self.metrics.bus_connected(SYSTEM, true);
            }
            Event::Disconnected if seen.stands => {
                seen.stands = false;
                seen.away = Some(self.time.steady());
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
            Event::ClientError(ClientError::MaxReconnects) => given_up(seen.failed),
            Event::ClientError(why) if !seen.stands => {
                let now = self.time.steady();
                let away = *seen.away.get_or_insert(now);
                seen.failed = seen.failed.saturating_add(1);
                if now.saturating_sub(away) >= QUICK {
                    stays_away(seen.failed, why.to_string());
                }
            }
            _ => {}
        }
    }
}

/// The server is away still, after `failed` tries.
fn stays_away(failed: u32, ext_err_txt: String) {
    let why = NatsError::Disconnected { ext_err_txt };
    tracing::error!(
        target: crate::CONNECTION,
        failed_in_a_row = failed,
        reason = %why.code(),
        error = %why,
        "the connection to the server is away, and tried again",
    );
}

/// The client gave up after `failed` tries.
fn given_up(failed: u32) {
    let why = NatsError::Disconnected {
        ext_err_txt: ClientError::MaxReconnects.to_string(),
    };
    tracing::error!(
        target: crate::CONNECTION,
        failed_in_a_row = failed,
        reason = %why.code(),
        error = %why,
        "the connection to the server is away, and is tried no more",
    );
}

#[cfg(test)]
#[path = "watch.test.rs"]
mod tests;
