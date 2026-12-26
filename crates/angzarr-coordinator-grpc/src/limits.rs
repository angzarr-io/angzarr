//! A listener's limits: how long a TLS handshake may take, how a silent
//! peer is found, how long a connection may live, how long a request may
//! take, and how many streams one connection may have open. Each but the
//! request timeout is one of tonic's own knobs, set on the listener's
//! tonic server ([`Limits::apply`]) or its TLS config ([`Limits::tls`]);
//! the request timeout is kept with the caller's own deadline
//! (`crate::deadline`), which answers a cut call with its key.

use std::num::NonZeroU32;
use std::time::Duration;

use angzarr_ports::{SignedDuration, TimeLimit};

/// What one listener allows; [`Listener`](crate::Listener)'s builder
/// methods set it, and every field starts at its documented default.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Limits {
    #[cfg(feature = "tls")]
    pub(crate) tls_handshake_timeout: Duration,
    pub(crate) keepalive_interval: Option<Duration>,
    pub(crate) keepalive_timeout: Duration,
    pub(crate) max_connection_age: Duration,
    pub(crate) max_connection_age_grace: Duration,
    pub(crate) request_timeout: Option<Duration>,
    pub(crate) max_concurrent_streams: NonZeroU32,
}

impl Default for Limits {
    fn default() -> Limits {
        let held = |limit: SignedDuration| Duration::from(TimeLimit::from(limit));
        Limits {
            #[cfg(feature = "tls")]
            tls_handshake_timeout: held(crate::Listener::DEFAULT_TLS_HANDSHAKE_TIMEOUT),
            keepalive_interval: Some(held(crate::Listener::DEFAULT_KEEPALIVE_INTERVAL)),
            keepalive_timeout: held(crate::Listener::DEFAULT_KEEPALIVE_TIMEOUT),
            max_connection_age: held(crate::Listener::DEFAULT_MAX_CONNECTION_AGE),
            max_connection_age_grace: held(crate::Listener::DEFAULT_MAX_CONNECTION_AGE_GRACE),
            request_timeout: None,
            max_concurrent_streams: NonZeroU32::new(
                crate::Listener::DEFAULT_MAX_CONCURRENT_STREAMS,
            )
            .expect("the default is not zero"),
        }
    }
}

impl Limits {
    /// The first time limit of zero, by the method that sets it.
    pub(crate) fn zero(&self) -> Option<&'static str> {
        let keepalive = self.keepalive_interval;
        let keepalive = keepalive.map(|interval| interval.min(self.keepalive_timeout));
        let limits = [
            ("request_timeout", self.request_timeout),
            ("keepalive", keepalive),
            #[cfg(feature = "tls")]
            ("tls_handshake_timeout", Some(self.tls_handshake_timeout)),
        ];
        let mut limits = limits.into_iter();
        let zero = limits.find(|(_, limit)| *limit == Some(Duration::ZERO));
        zero.map(|(limit, _)| limit)
    }

    /// `builder` with tonic's limits set: the stream maximum, the
    /// keepalive, and the connection age always with its grace (tonic
    /// panics on an age without one). (The handshake timeout is the TLS
    /// config's, [`Limits::tls`]; the request timeout is never tonic's,
    /// whose cut is a bare CANCELLED, but the server's `Deadline`.)
    pub(crate) fn apply(&self, builder: tonic::transport::Server) -> tonic::transport::Server {
        builder
            .max_concurrent_streams(self.max_concurrent_streams.get())
            .http2_keepalive_interval(self.keepalive_interval)
            .http2_keepalive_timeout(Some(self.keepalive_timeout))
            .max_connection_age(self.max_connection_age)
            .max_connection_age_grace(self.max_connection_age_grace)
    }

    /// `config` with the handshake timeout set.
    #[cfg(feature = "tls")]
    pub(crate) fn tls(
        &self,
        config: &tonic::transport::ServerTlsConfig,
    ) -> tonic::transport::ServerTlsConfig {
        config.clone().timeout(self.tls_handshake_timeout)
    }
}

#[cfg(test)]
#[path = "limits.test.rs"]
mod tests;
