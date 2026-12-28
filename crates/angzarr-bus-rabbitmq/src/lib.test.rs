use angzarr_proto::time::SignedDuration;

use super::{RabbitError, Settings, EN_US, HOLDS};

/// Why: the defaults are the owner's (a prefetch of 256, ruling 633), and the server's
/// own limit of a message.
#[test]
fn the_defaults_are_the_prefetch_of_every_broker_and_the_servers_message_limit() {
    let settings = Settings::default();
    assert_eq!(settings.exchange, "angzarr");
    assert_eq!(settings.prefetch.0.get(), 256);
    assert_eq!(settings.max_message, 16_777_216);
    assert_eq!(settings.answer_within, SignedDuration::from_secs(30));
    // The hub's longest: a minute, and a fifth of it at random.
    assert_eq!(settings.again_after, SignedDuration::from_secs(72));
}

/// Why: the server counts it in milliseconds, and it is to be longer than any event
/// waits for its turn.
#[test]
fn a_copy_may_hold_a_message_for_thirty_days() {
    assert_eq!(HOLDS.as_millis(), 2_592_000_000);
}

/// Why: an error reaches an operator as a message of the catalog, and one
/// without a message, or with an arg that its message does not know, reaches him
/// as a code alone.
#[test]
fn every_error_has_its_message() {
    let text = || "text".to_string();
    let errors = [
        RabbitError::Topology {
            name: text(),
            ext_err_txt: text(),
        },
        RabbitError::NoDelay,
        RabbitError::BadName { name: text() },
        RabbitError::Consume {
            queue: text(),
            ext_err_txt: text(),
        },
        RabbitError::Lost {
            queue: text(),
            ext_err_txt: text(),
        },
        RabbitError::Publish {
            aggregate: text(),
            sequence: 1,
            ext_err_txt: text(),
        },
        RabbitError::Refused {
            aggregate: text(),
            sequence: 1,
        },
        RabbitError::Unanswered {
            aggregate: text(),
            sequence: 1,
        },
        RabbitError::TooLarge {
            aggregate: text(),
            sequence: 1,
            size: 2,
            limit: 1,
        },
    ];
    let samples: Vec<Box<dyn coded_diagnostic::Diagnostic>> = (errors.into_iter())
        .map(|error| Box::new(error) as Box<dyn coded_diagnostic::Diagnostic>)
        .collect();
    let (name, catalog) = EN_US;
    assert_eq!(
        coded_diagnostic::catalog::check(name, catalog, &samples),
        []
    );
}
