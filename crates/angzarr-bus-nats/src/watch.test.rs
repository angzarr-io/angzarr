use std::sync::Arc;

use angzarr_embedded::testing::Logged;
use angzarr_ports::metrics::{Measure, Recorder};
use async_nats::{ClientError, Event};

use super::ConnectionWatch;

fn told(events: &[Event]) -> (Vec<Measure>, Logged) {
    let (metrics, logged) = (Arc::new(Recorder::new()), Logged::new());
    let watch = ConnectionWatch::new(metrics.clone());
    tracing::dispatcher::with_default(&logged.dispatch(), || {
        events.iter().for_each(|event| watch.told(event));
    });
    (metrics.measures(), logged)
}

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
// @spec MANAGE-MEASURE-004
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
// @spec MANAGE-MEASURE-004
#[test]
fn a_connection_the_host_closed_is_no_loss() {
    let (measures, _) = told(&[Event::Connected, Event::Closed]);
    assert_eq!(
        measures,
        [connected(false), connected(true), connected(false)]
    );
}

/// Why (C-2500): the client tries for ever and tells nobody, so with nothing recorded a
/// person would never hear that the broker is away. The first few tries are quick and may
/// pass by themselves; from then on he is told at each, and not after the return.
// @spec BUS-AWAY-001
#[test]
fn a_server_that_stays_away_is_an_alert_at_each_failed_try_past_the_quick_ones() {
    let mut events = vec![Event::Connected, Event::Disconnected];
    events.extend((0..5).map(|_| failed_try()));
    events.push(Event::Connected);
    // The client's words of something else, while the connection stands.
    events.push(failed_try());
    let (_, logged) = told(&events);
    let alerts = logged.of(crate::CONNECTION);
    let tries: Vec<_> = (alerts.iter())
        .map(|line| (line.level, line.field("failed_in_a_row")))
        .collect();
    let error = tracing::Level::ERROR;
    let expected = [(error, Some("3")), (error, Some("4")), (error, Some("5"))];
    assert_eq!(tries, expected);
    let line = &alerts[0];
    assert_eq!(line.field("reason"), Some("angzarr-bus-nats-disconnected"));
    let why = line.field("error").unwrap_or_default();
    assert!(why.contains("connection refused"), "{why}");
}
