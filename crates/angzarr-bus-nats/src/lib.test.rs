use angzarr_proto::time::SignedDuration;

use crate::error::CallError;

use super::{NatsError, Settings, EN_US};

/// Why: the stream is a live feed, not the log (a handler reads what
/// it missed from the store, angzarr-project's A23), so by default it is bounded: an hour
/// of messages, at most 256 MiB, never a server's disk filled by a feed no
/// handler needs.
#[test]
fn the_stream_is_bounded_by_default_to_an_hour_and_256_mib() {
    let settings = Settings::default();
    assert_eq!(settings.max_age, SignedDuration::from_secs(60 * 60));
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
    assert_eq!(settings.ack_wait, SignedDuration::from_secs(30));
    assert_eq!(settings.idle, settings.max_age);
}

/// Why: an error reaches an operator as a message of the catalog, and one
/// without a message, or with an arg that its message does not know, reaches him
/// as a code alone.
#[test]
fn every_error_has_its_message() {
    let text = || "text".to_string();
    let errors = [
        NatsError::Stream {
            stream: text(),
            ext_err_txt: text(),
        },
        NatsError::Consumer {
            subscription: text(),
            ext_err_txt: text(),
        },
        NatsError::Pull {
            subscription: text(),
            ext_err_txt: text(),
        },
        NatsError::Settle {
            subscription: text(),
            ext_err_txt: text(),
        },
        NatsError::Close {
            subscription: text(),
            ext_err_txt: text(),
        },
        NatsError::Publish {
            subject: text(),
            sequence: 1,
            ext_err_txt: text(),
        },
        NatsError::Listen {
            subject: text(),
            ext_err_txt: text(),
        },
        NatsError::TooLarge {
            subject: text(),
            size: 2,
            limit: 1,
        },
        NatsError::Misaddressed { subject: text() },
        NatsError::Stranger { subject: text() },
    ];
    let told = [
        CallError::AnswerTooLarge {
            subject: text(),
            size: 2,
            limit: 1,
        },
        CallError::SubjectTooLong { size: 2, limit: 1 },
        CallError::BadSubject {
            subject: text(),
            ext_err_txt: text(),
        },
    ];
    let samples: Vec<Box<dyn coded_diagnostic::Diagnostic>> = (errors.into_iter())
        .map(|error| Box::new(error) as Box<dyn coded_diagnostic::Diagnostic>)
        .chain((told.into_iter()).map(|error| Box::new(error) as Box<_>))
        .collect();
    let (name, catalog) = EN_US;
    assert_eq!(
        coded_diagnostic::catalog::check(name, catalog, &samples),
        []
    );
}
