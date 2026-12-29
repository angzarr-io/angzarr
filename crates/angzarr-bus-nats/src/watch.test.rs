use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_embedded::testing::Logged;
use angzarr_ports::metrics::{Measure, Recorder};
use angzarr_ports::{BoxFuture, Time, Timestamp};
use async_nats::{ClientError, Event};

use super::ConnectionWatch;

/// The host's clock, which stands until a test moves it.
#[derive(Default)]
struct ByHand(Mutex<Duration>);

impl Time for ByHand {
    fn sleep(&self, _: Duration) -> BoxFuture<'_, ()> {
        panic!("the watch has no timer")
    }

    /// The computer's clock may be set meanwhile: nothing is measured by it.
    fn now(&self) -> Timestamp {
        panic!("not the clock for how long something took")
    }

    fn steady(&self) -> Duration {
        *self.0.lock().unwrap()
    }

    fn draw(&self) -> f64 {
        panic!("nothing is by chance")
    }
}

/// What is measured and logged of `events`, each told at its time.
fn told_at(events: &[(Duration, Event)]) -> (Vec<Measure>, Logged) {
    let (metrics, logged) = (Arc::new(Recorder::new()), Logged::new());
    let clock = Arc::<ByHand>::default();
    let watch = ConnectionWatch::new(metrics.clone(), clock.clone());
    tracing::dispatcher::with_default(&logged.dispatch(), || {
        for (at, event) in events {
            *clock.0.lock().unwrap() = *at;
            watch.told(event);
        }
    });
    (metrics.measures(), logged)
}

fn told(events: &[Event]) -> (Vec<Measure>, Logged) {
    let at_once = events.iter().map(|event| (Duration::ZERO, event.clone()));
    told_at(&at_once.collect::<Vec<_>>())
}

/// The failed try that each alert tells of.
fn alerts(logged: &Logged) -> Vec<String> {
    let lines = logged.of(crate::CONNECTION).into_iter();
    let of = lines.map(|line| {
        assert_eq!(line.level, tracing::Level::ERROR, "{line:?}");
        (line.field("failed_in_a_row").unwrap_or_default()).to_string()
    });
    of.collect()
}

const SECOND: Duration = Duration::from_secs(1);
const MILLI: Duration = Duration::from_millis(1);

fn failed_try() -> Event {
    Event::ClientError(ClientError::Other("connection refused".to_string()))
}

fn connected(connected: bool) -> Measure {
    Measure::BusConnected {
        system: "nats".to_string(),
        connected,
    }
}

fn lost() -> Measure {
    Measure::BusDisconnected {
        system: "nats".to_string(),
        why: "angzarr-bus-nats-disconnected".to_string(),
    }
}

/// Why: an operator who sees nothing sent must see that the broker is away, from the
/// start on. A connection lost is counted once, however many tries it takes to make it
/// again, or a broker that is away would look like one that comes and goes.
// @spec MANAGE-MEASURE-005
#[test]
fn a_connection_that_stood_is_lost_once_however_many_tries_fail() {
    let tries = [
        failed_try(),
        Event::Connected,
        Event::Disconnected,
        failed_try(),
        failed_try(),
        failed_try(),
        Event::Connected,
    ];
    let (measures, _) = told(&tries);
    let expected = [
        connected(false),
        connected(true),
        connected(false),
        lost(),
        connected(true),
    ];
    assert_eq!(measures, expected);
}

/// Why: a host that closes its client has lost nothing.
// @spec MANAGE-MEASURE-005
#[test]
fn a_connection_the_host_closed_is_no_loss() {
    let (measures, _) = told(&[Event::Connected, Event::Closed]);
    assert_eq!(
        measures,
        [connected(false), connected(true), connected(false)]
    );
}

/// Why (C-2500): the client tries for ever and tells nobody, so with nothing recorded a
/// person would never hear that the broker is away. But one that is started again is away
/// too, and the client tries it ten times in a second: a person who was called at each
/// restart would soon heed no call. So a try is quick by the time that has passed since the
/// loss, on the host's clock, however many there were; from then on he is told at each, and
/// not after the return.
// @spec BUS-AWAY-001
#[test]
fn a_server_that_stays_away_is_an_alert_at_each_failed_try_once_the_quick_ones_are_over() {
    let lost = 100 * SECOND;
    let mut events = vec![(SECOND, Event::Connected), (lost, Event::Disconnected)];
    events.extend((1..=8).map(|n| (lost + n * 10 * MILLI, failed_try())));
    events.push((lost + 5 * SECOND - MILLI, failed_try()));
    events.push((lost + 5 * SECOND, failed_try()));
    events.push((lost + 9 * SECOND, failed_try()));
    events.push((lost + 10 * SECOND, Event::Connected));
    // The client's words of something else, while the connection stands.
    events.push((lost + 60 * SECOND, failed_try()));
    // Lost anew: it has its quick tries again.
    events.push((lost + 70 * SECOND, Event::Disconnected));
    events.push((lost + 71 * SECOND, failed_try()));
    events.push((lost + 75 * SECOND, failed_try()));
    let (_, logged) = told_at(&events);
    assert_eq!(alerts(&logged), ["10", "11", "2"]);
    let line = &logged.of(crate::CONNECTION)[0];
    assert_eq!(line.field("reason"), Some("angzarr-bus-nats-disconnected"));
    let why = line.field("error").unwrap_or_default();
    assert!(why.contains("connection refused"), "{why}");
}

/// Why (C-2107): a program that is started while its broker is away has lost no connection,
/// and its tries go on as quietly: they are quick from the first that failed.
// @spec BUS-AWAY-001
#[test]
fn a_server_that_was_never_there_is_an_alert_too() {
    let at = |seconds: u32| (seconds * SECOND, failed_try());
    let (_, logged) = told_at(&[at(60), at(64), at(65)]);
    assert_eq!(alerts(&logged), ["3"]);
}

/// Why (C-2500): a host may let its client give up. After that nothing brings the
/// connection back, so a person is told however soon it was, and is not told to wait for a
/// try that never comes.
// @spec BUS-AWAY-001
#[test]
fn a_client_that_gives_up_is_an_alert_at_once_that_says_so() {
    let gives_up = Event::ClientError(ClientError::MaxReconnects);
    let events = [
        Event::Connected,
        Event::Disconnected,
        failed_try(),
        gives_up,
    ];
    let (_, logged) = told(&events);
    assert_eq!(alerts(&logged), ["1"]);
    let line = &logged.of(crate::CONNECTION)[0];
    let says = line.field("message").unwrap_or_default();
    assert!(says.contains("tried no more"), "{says}");
}
