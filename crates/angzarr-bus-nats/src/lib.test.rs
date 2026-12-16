use std::time::Duration;

use super::Settings;

/// Why: the stream is a live feed, not the log (the hub fills a stream
/// from the store, angzarr-project's A23), so by default it is bounded: an hour
/// of messages, at most 256 MiB, never a server's disk filled by a feed no
/// subscriber needs past the catch-up (slice 7e's scope note).
#[test]
fn the_stream_is_bounded_by_default_to_an_hour_and_256_mib() {
    let settings = Settings::default();
    assert_eq!(settings.max_age, Duration::from_secs(60 * 60));
    assert_eq!(settings.max_bytes, 256 * 1024 * 1024);
}
