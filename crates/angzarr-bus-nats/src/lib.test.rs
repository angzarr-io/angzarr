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

/// Why: 9.3's settings are the owner's. A window of 1,000 unanswered messages
/// is a plain limit, for a held root's are answered; a message comes again
/// after half a minute. An idle consumer is kept for as long as a message is:
/// after that a new one, which begins with all the stream holds, brings
/// exactly what the old one would have, so its going loses nothing.
#[test]
fn a_consumer_has_a_window_of_a_thousand_and_lives_as_long_as_a_message() {
    let settings = Settings::default();
    assert_eq!(settings.window, 1000);
    assert_eq!(settings.ack_wait, Duration::from_secs(30));
    assert_eq!(settings.idle, settings.max_age);
}
