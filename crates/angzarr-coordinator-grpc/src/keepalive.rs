//! How a coordinator notices that the machine of a component that it drives over
//! a network has vanished: by HTTP/2 pings while a call is open.

use std::time::Duration;

use tonic::transport::Endpoint;

/// The pings of a coordinator's connection to a component of another machine
/// (docs/design/liveness.md §3), which the platform sets once for both ends:
/// where a call is open and nothing came for `time`, the connection is asked
/// with a ping, and one not answered within `timeout` breaks it off, and each
/// call on it with it. That is a crash of the logic, as the end of its process
/// is.
///
/// It says nothing of a machine that is silent already when it is connected to: the
/// host sets `Endpoint::connect_timeout` too, shorter than a call's limit. Without it
/// that call ends at its limit, as one that the component was given and did not answer.
///
/// A local child process is watched by its health instead, and a listener of a
/// coordinator's own has [`Listener::keepalive`](crate::Listener::keepalive).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Keepalive {
    time: Duration,
    timeout: Duration,
}

impl Default for Keepalive {
    /// After 45 seconds of silence, 15 seconds to answer.
    fn default() -> Keepalive {
        Keepalive::after(Duration::from_secs(45), Duration::from_secs(15))
    }
}

impl Keepalive {
    /// A ping after `time` of silence, answered within `timeout`; less than a
    /// second of either is a second.
    pub fn after(time: Duration, timeout: Duration) -> Keepalive {
        let least = Duration::from_secs(1);
        Keepalive {
            time: time.max(least),
            timeout: timeout.max(least),
        }
    }

    /// `endpoint`, a component's, asked so.
    pub fn on(self, endpoint: Endpoint) -> Endpoint {
        endpoint
            .http2_keep_alive_interval(self.time)
            .keep_alive_timeout(self.timeout)
            .keep_alive_while_idle(false)
    }

    /// How often the component's server must let itself be asked
    /// (gRPC's `min_recv_ping_interval_without_data`): two thirds of `time`, so
    /// that it never ends the connection for too many pings. A tonic server
    /// lets itself be asked as often as it is.
    pub fn permitted(self) -> Duration {
        self.time * 2 / 3
    }
}

#[cfg(test)]
#[path = "keepalive.test.rs"]
mod tests;
