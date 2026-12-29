//! What a connection's watch says of a real server that goes away and comes back.

use std::sync::Arc;
use std::time::Duration;

use angzarr_bus_nats::ConnectionWatch;
use angzarr_ports::metrics::{Measure, Recorder};
use tokio::sync::watch;

use super::door::Door;
use super::server::NatsServer;
use super::world::soon;

/// Why: the watch lives on what the client tells its host, and how often it tells it is
/// the client's own: a new version that told a failed try, or a loss, another way would
/// leave the operator with a broker that seems to stand.
// @spec MANAGE-MEASURE-004
#[tokio::test]
async fn a_real_server_that_goes_and_returns_is_one_loss_and_an_alert_while_it_is_away() {
    let server = NatsServer::start();
    let door = Door::to(&server).await;
    let recorder = Arc::new(Recorder::new());
    let watched = ConnectionWatch::new(recorder.clone());
    let logged = angzarr_embedded::testing::Logged::new();
    let (tell, mut told) = watch::channel(Vec::<Told>::new());
    let (dispatch, log) = (logged.dispatch(), logged.clone());
    let options = async_nats::ConnectOptions::new()
        .reconnect_delay_callback(|_| Duration::from_millis(5))
        .event_callback(move |event| {
            tracing::dispatcher::with_default(&dispatch, || watched.told(&event));
            let alerts = log.of(angzarr_bus_nats::CONNECTION).len();
            tell.send_modify(|all| all.push((event.to_string(), alerts)));
            async {}
        });
    let _client = options.connect(door.url()).await.expect("connected");
    soon(told.wait_for(|all| last_is(all, "connected")))
        .await
        .expect("told");
    door.leads_nowhere();
    drop(server);
    // Two alerts: one at each try, and not only at the first past the quick ones.
    let twice = soon(told.wait_for(|all| all.last().is_some_and(|(_, alerts)| *alerts >= 2)));
    drop(twice.await.expect("told"));
    let server = NatsServer::start();
    door.leads_to(&server);
    let back = soon(told.wait_for(|all| last_is(all, "connected")));
    drop(back.await.expect("told"));

    let (mut stood, mut losses) = (Vec::new(), 0);
    for measure in recorder.measures() {
        match measure {
            Measure::BusConnected { connected, .. } => stood.push(connected),
            Measure::BusDisconnected { .. } => losses += 1,
            other => panic!("not of a connection: {other:?}"),
        }
    }
    assert_eq!((stood, losses), (vec![false, true, false, true], 1));
}

/// What the client told, and the alerts by then.
type Told = (String, usize);

fn last_is(all: &[Told], event: &str) -> bool {
    all.last().is_some_and(|(told, _)| told == event)
}
