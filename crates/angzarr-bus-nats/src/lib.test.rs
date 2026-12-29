use angzarr_proto::time::SignedDuration;

use crate::error::CallError;

use super::{NatsError, Settings, EN_US};

/// Why: 9.3's settings are the owner's. A handler that was away for days is
/// brought what it missed, and a size limit would refuse publishes long before that;
/// the window holds the events that wait behind failed ones, of all streams; a message
/// comes again after half a minute. An idle consumer is kept for as long as a message
/// is: after that a new one, which begins with all the stream holds, brings
/// exactly what the old one would have, so its going loses nothing. And the server
/// drops no message by itself.
#[test]
fn the_defaults_keep_a_week_and_let_a_hundred_thousand_wait() {
    let settings = Settings::default();
    assert_eq!(settings.max_age, SignedDuration::from_hours(7 * 24));
    assert_eq!((settings.max_bytes, settings.max_messages), (-1, -1));
    assert_eq!(settings.window, 100_000);
    assert_eq!(settings.prefetch.0.get(), 256);
    assert_eq!(settings.ack_wait, SignedDuration::from_secs(30));
    assert_eq!(settings.idle, settings.max_age);
    assert_eq!(settings.max_deliver, -1);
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
        NatsError::Unreached {
            subject: text(),
            sequence: 1,
            ext_err_txt: text(),
        },
        NatsError::Full {
            subject: text(),
            sequence: 1,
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
        NatsError::Disconnected {
            ext_err_txt: text(),
        },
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
