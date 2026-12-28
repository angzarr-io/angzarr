use super::*;

/// What is logged by `log` from `least` on.
fn logged(least: Level, log: impl FnOnce()) -> Vec<String> {
    use std::sync::{Arc, Mutex};
    struct Kept(Lines, Arc<Mutex<Vec<String>>>);
    impl Subscriber for Kept {
        fn enabled(&self, metadata: &Metadata<'_>) -> bool {
            self.0.enabled(metadata)
        }
        fn new_span(&self, span: &Attributes<'_>) -> Id {
            self.0.new_span(span)
        }
        fn record(&self, _: &Id, _: &Record<'_>) {}
        fn record_follows_from(&self, _: &Id, _: &Id) {}
        fn event(&self, event: &Event<'_>) {
            self.1.lock().unwrap().push(line(event));
        }
        fn enter(&self, _: &Id) {}
        fn exit(&self, _: &Id) {}
    }
    let kept = Arc::default();
    let subscriber = Kept(Lines::from(least), Arc::clone(&kept));
    tracing::subscriber::with_default(subscriber, log);
    Arc::try_unwrap(kept).unwrap().into_inner().unwrap()
}

/// Why: an alert is the only word an operator has of a stopped stream, and a log
/// collector takes each line for one: a value with a line break would tear it.
#[test]
fn an_event_is_one_line_with_all_that_it_says() {
    let said = logged(Level::INFO, || {
        let why = "refused\nby \"it\"";
        tracing::error!(target: "angzarr_x", stream = %"order/1", why, tries = 3, "held");
    });
    let line = "ERROR angzarr_x: held stream=order/1 why=refused\\nby \"it\" tries=3\n";
    assert_eq!(said, [line]);
}

/// Why: at `info` a driver writes a line for each connection, and would bury
/// angzarr's own; and what is less than asked for is not wanted at all.
#[test]
fn a_librarys_own_chatter_is_left_out() {
    let own = || {
        tracing::info!(target: "angzarr_x", "one");
        tracing::debug!(target: "angzarr_x", "two");
    };
    assert_eq!(logged(Level::INFO, own), ["INFO angzarr_x: one\n"]);
    let driver = || {
        tracing::info!(target: "sqlx", "three");
        tracing::warn!(target: "sqlx", "four");
    };
    assert_eq!(logged(Level::DEBUG, driver), ["WARN sqlx: four\n"]);
    assert_eq!(logged(Level::ERROR, driver), [""; 0]);
}

/// Why: a start at which nothing is wrong must show no error, or nobody looks at one; and
/// the refusal of a handler's own queue is one that an operator has to mend.
#[test]
fn the_answer_that_rabbitmq_can_hold_back_is_no_error() {
    let refusal = |arg: &str, queue: &str, kind: &str| {
        let text = format!("invalid arg '{arg}' for queue '{queue}' of queue type {kind}");
        let text = text.replace('\'', "\\'");
        is_an_answer(&format!(
            "ERROR lapin::channel: Channel closed method={text}"
        ))
    };
    let (delay, classic) = ("x-delayed-retry-type", "rabbit_classic_queue");
    assert!(refusal(delay, "amq.gen-1", classic));
    assert!(!refusal(delay, "angzarr.policy", "rabbit_quorum_queue"));
    assert!(!refusal("x-overflow", "angzarr.policy", classic));
}
