use std::sync::{Arc, Mutex};

use tracing_subscriber::layer::SubscriberExt as _;

use super::*;

/// What is written, kept.
#[derive(Clone, Default)]
struct Kept(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Kept {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().write(bytes)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The lines that are written of `log` from `least` on.
fn logged(least: Level, log: impl FnOnce()) -> Vec<String> {
    let kept = Kept::default();
    let to = kept.clone();
    let layer = layer(least, move || to.clone());
    let subscriber = tracing_subscriber::registry().with(layer);
    tracing::subscriber::with_default(subscriber, log);
    let written = String::from_utf8(kept.0.lock().unwrap().clone()).unwrap();
    written
        .lines()
        .map(|line| line.trim_start().to_string())
        .collect()
}

/// Why: an alert is the only word an operator has of a stopped stream, and a log
/// collector takes each line for one: a value with a line break would tear it.
#[test]
fn an_event_is_one_line_with_all_that_it_says() {
    let said = logged(Level::INFO, || {
        let _step = tracing::info_span!("step", root = "order/2").entered();
        let why = "refused\nby it";
        tracing::error!(target: "angzarr_x", stream = %"order/1\n2", why, tries = 3, "held\r\x1b[0m");
    });
    let line = r#"ERROR angzarr_x: held\r\u{1b}[0m stream=order/1\n2 why="refused\nby it" tries=3"#;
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
    assert_eq!(logged(Level::INFO, own), ["INFO angzarr_x: one"]);
    let driver = || {
        tracing::info!(target: "sqlx", "three");
        tracing::warn!(target: "sqlx", "four");
    };
    assert_eq!(logged(Level::DEBUG, driver), ["WARN sqlx: four"]);
    assert_eq!(logged(Level::ERROR, driver), [""; 0]);
}

/// Why: a start at which nothing is wrong must show no error, or nobody looks at one; and
/// the refusal of a handler's own queue is one that an operator has to mend.
#[test]
fn the_answer_that_rabbitmq_can_hold_back_is_no_error() {
    let refusal = |arg: &str, queue: &str, kind: &str| {
        let method = format!("invalid arg '{arg}' for queue '{queue}' of queue type {kind}");
        let log = || tracing::error!(target: "lapin::channel", ?method, "Channel closed");
        logged(Level::INFO, log).len()
    };
    let (delay, classic) = ("x-delayed-retry-type", "rabbit_classic_queue");
    assert_eq!(refusal(delay, "amq.gen-1", classic), 0);
    assert_eq!(refusal(delay, "angzarr.policy", "rabbit_quorum_queue"), 1);
    assert_eq!(refusal("x-overflow", "angzarr.policy", classic), 1);
}

/// Why: an outage of the broker with an event that waits for it is one alert, the one that
/// says so of the event. The watch that measures the connection has another, and two of one
/// thing teach whoever is called at night to overlook both.
#[test]
fn a_connection_that_is_away_is_told_by_the_measure() {
    let log = || {
        tracing::error!(target: angzarr_bus_nats::CONNECTION, "away");
        tracing::error!(target: "angzarr_bus_nats::commands", "refused");
    };
    let said = logged(Level::INFO, log);
    assert_eq!(said, ["ERROR angzarr_bus_nats::commands: refused"]);
}
