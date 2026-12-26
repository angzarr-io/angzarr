//! The defaults, as documented: a listener nobody tuned behaves as close
//! to an unlimited one as a limit can, and every setter sets its own limit
//! alone.

use angzarr_proto::time::{SignedDuration, TimeLimit};
use std::num::NonZeroU32;
use std::time::Duration;

use super::Limits;
use crate::Listener;

#[test]
fn the_defaults_are_the_documented_values() {
    #[cfg(feature = "tls")]
    assert_eq!(
        Listener::DEFAULT_TLS_HANDSHAKE_TIMEOUT,
        SignedDuration::from_secs(10)
    );
    assert_eq!(
        Listener::DEFAULT_KEEPALIVE_INTERVAL,
        SignedDuration::from_secs(60)
    );
    assert_eq!(
        Listener::DEFAULT_KEEPALIVE_TIMEOUT,
        SignedDuration::from_secs(20)
    );
    assert_eq!(
        Listener::DEFAULT_MAX_CONNECTION_AGE,
        SignedDuration::from_secs(3600)
    );
    assert_eq!(
        Listener::DEFAULT_MAX_CONNECTION_AGE_GRACE,
        SignedDuration::from_secs(30)
    );
    assert_eq!(Listener::DEFAULT_MAX_CONCURRENT_STREAMS, 200);
}

/// Every kind of listener starts at the defaults, and no request timeout
/// (the client's own deadline is the only one).
#[test]
fn a_listener_starts_at_the_defaults() {
    let expected = Limits {
        #[cfg(feature = "tls")]
        tls_handshake_timeout: Duration::from_secs(10),
        keepalive_interval: Some(Duration::from_secs(60)),
        keepalive_timeout: Duration::from_secs(20),
        max_connection_age: Duration::from_secs(3600),
        max_connection_age_grace: Duration::from_secs(30),
        request_timeout: None,
        max_concurrent_streams: NonZeroU32::new(200).unwrap(),
    };
    assert_eq!(Limits::default(), expected);
    assert_eq!(
        Listener::tcp("127.0.0.1:0".parse().unwrap()).limits,
        expected
    );
    assert_eq!(Listener::uds("/run/a.sock").limits, expected);
}

/// Why (ruling 544): a negative limit counts as zero, so where zero is refused at
/// bind a negative one is refused with it, never a listener that cuts nothing.
#[test]
fn a_negative_limit_is_zero_and_refused_where_zero_is() {
    let base = || Listener::tcp("127.0.0.1:0".parse().unwrap());
    let negative = SignedDuration::from_secs(-1);
    let timeout = base().request_timeout(negative).limits;
    assert_eq!(timeout.request_timeout, Some(Duration::ZERO));
    assert_eq!(timeout.zero(), Some("request_timeout"));
    let silent = base().keepalive(Some(negative), negative).limits;
    assert_eq!(silent.zero(), Some("keepalive"));
    let grace = base().max_connection_age_grace(negative).limits;
    assert_eq!(grace.max_connection_age_grace, Duration::ZERO);
}

/// Each setter changes its own limit and leaves the others as they were.
#[test]
fn each_setter_sets_its_limit_alone() {
    let base = || Listener::tcp("127.0.0.1:0".parse().unwrap());
    let defaults = Limits::default();

    #[cfg(feature = "tls")]
    {
        let set = base()
            .tls_handshake_timeout(Duration::from_millis(7))
            .limits;
        assert_eq!(
            set,
            Limits {
                tls_handshake_timeout: Duration::from_millis(7),
                ..defaults.clone()
            }
        );
    }

    let set = base()
        .keepalive(Some(Duration::from_millis(5)), Duration::from_millis(6))
        .limits;
    assert_eq!(
        set,
        Limits {
            keepalive_interval: Some(Duration::from_millis(5)),
            keepalive_timeout: Duration::from_millis(6),
            ..defaults.clone()
        }
    );
    let set = base()
        .keepalive(None::<TimeLimit>, Duration::from_millis(6))
        .limits;
    assert_eq!(set.keepalive_interval, None);

    let set = base().max_connection_age(Duration::from_millis(8)).limits;
    assert_eq!(
        set,
        Limits {
            max_connection_age: Duration::from_millis(8),
            ..defaults.clone()
        }
    );
    let set = base()
        .max_connection_age_grace(Duration::from_millis(3))
        .limits;
    assert_eq!(
        set,
        Limits {
            max_connection_age_grace: Duration::from_millis(3),
            ..defaults.clone()
        }
    );

    let set = base().request_timeout(Duration::from_millis(9)).limits;
    assert_eq!(
        set,
        Limits {
            request_timeout: Some(Duration::from_millis(9)),
            ..defaults.clone()
        }
    );

    let set = base()
        .max_concurrent_streams(NonZeroU32::new(4).unwrap())
        .limits;
    assert_eq!(
        set,
        Limits {
            max_concurrent_streams: NonZeroU32::new(4).unwrap(),
            ..defaults
        }
    );
}
