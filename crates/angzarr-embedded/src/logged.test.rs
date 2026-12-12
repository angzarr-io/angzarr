use super::*;

/// The target of the events this file's callsite records, reached by no
/// other test, so its interest is first computed here.
const RACED: &str = "angzarr_embedded::logged_test::raced";

/// One callsite, the event under [`RACED`].
fn emit() {
    tracing::info!(target: RACED, "an event");
}

/// The race this forces: `tracing` caches each callsite's interest the
/// first time any thread reaches it. With exactly one dispatcher
/// registered in the process, it asks only the reaching thread's own
/// default; a thread with no subscriber answers "never", and the callsite
/// is then skipped everywhere, so a [`Logged`] installed on another thread
/// captured nothing (the conflict log tests failed about one run in three
/// when a test without a `Logged` reached the kernel's callsite first).
/// Here the first reach is made on a thread with no subscriber, after the
/// `Logged` is registered and before it is installed: deterministic, never
/// left to scheduling.
#[test]
fn an_event_whose_callsite_another_thread_reached_first_is_captured() {
    let logged = Logged::new();
    let dispatch = logged.dispatch();
    std::thread::spawn(emit)
        .join()
        .expect("the bare thread ran");
    tracing::dispatcher::with_default(&dispatch, emit);
    assert_eq!(logged.of(RACED).len(), 1, "the event under the Logged");
}

/// Its events carry their fields as text: a `%` field as its `Display`,
/// any other as its `Debug`, the message under `message`.
#[test]
fn an_events_fields_are_captured_as_text() {
    let logged = Logged::new();
    tracing::dispatcher::with_default(&logged.dispatch(), || {
        tracing::info!(target: "angzarr_embedded::logged_test::fields", shown = %"a b", debugged = ?"c", "said");
    });
    let events = logged.of("angzarr_embedded::logged_test::fields");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].field("shown"), Some("a b"));
    assert_eq!(events[0].field("debugged"), Some("\"c\""));
    assert_eq!(events[0].field("message"), Some("said"));
}

/// Its events carry their level: a test holding the kernel to a level (a
/// contention refusal at warn, say) reads it here, and an event at the
/// wrong level fails it.
#[test]
fn an_events_level_is_captured() {
    let logged = Logged::new();
    tracing::dispatcher::with_default(&logged.dispatch(), || {
        tracing::warn!(target: "angzarr_embedded::logged_test::level", "warned");
        tracing::error!(target: "angzarr_embedded::logged_test::level", "erred");
    });
    let levels: Vec<tracing::Level> = (logged.of("angzarr_embedded::logged_test::level"))
        .iter()
        .map(|event| event.level)
        .collect();
    assert_eq!(levels, [tracing::Level::WARN, tracing::Level::ERROR]);
}
