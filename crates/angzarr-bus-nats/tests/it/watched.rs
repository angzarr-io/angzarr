//! What a connection's watch says of a real server that goes away and comes back.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_bus_nats::ConnectionWatch;
use angzarr_embedded::testing::Logged;
use angzarr_ports::metrics::{Measure, Recorder};
use angzarr_ports::{BoxFuture, Time, Timestamp};
use async_nats::ConnectOptions;
use tokio::sync::watch;

use super::door::Door;
use super::server::NatsServer;
use super::world::soon;

/// The host's clock, which stands until a test moves it: the client's tries are at the
/// client's own times, and none of them is late by it.
#[derive(Default)]
struct ByHand(Mutex<Duration>);

impl Time for ByHand {
    fn sleep(&self, _: Duration) -> BoxFuture<'_, ()> {
        panic!("the watch has no timer")
    }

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

/// A client that is watched, and what it told.
struct Watched {
    recorder: Arc<Recorder>,
    logged: Logged,
    clock: Arc<ByHand>,
    told: watch::Receiver<Vec<Told>>,
    _client: async_nats::Client,
}

impl Watched {
    /// One of the server behind `door`, with the client's own delays between its tries.
    async fn through(door: &Door, options: ConnectOptions) -> Watched {
        let (recorder, logged) = (Arc::new(Recorder::new()), Logged::new());
        let clock = Arc::<ByHand>::default();
        let watched = ConnectionWatch::new(recorder.clone(), clock.clone());
        let (tell, told) = watch::channel(Vec::<Told>::new());
        let (dispatch, log) = (logged.dispatch(), logged.clone());
        let options = options.event_callback(move |event| {
            tracing::dispatcher::with_default(&dispatch, || watched.told(&event));
            let alerts = log.of(angzarr_bus_nats::CONNECTION).len();
            tell.send_modify(|all| all.push((event.to_string(), alerts)));
            async {}
        });
        let _client = options.connect(door.url()).await.expect("connected");
        let mut watched = Watched {
            recorder,
            logged,
            clock,
            told,
            _client,
        };
        watched.once(|all| last_is(all, "connected")).await;
        watched
    }

    /// Once what it told is `so`.
    async fn once(&mut self, so: impl Fn(&[Told]) -> bool) {
        let told = soon(self.told.wait_for(|all| so(all))).await;
        drop(told.expect("told"));
    }
}

/// Why: the watch lives on what the client tells its host, and how often it tells it is
/// the client's own: a new version that told a failed try, or a loss, another way would
/// leave the operator with a broker that seems to stand. And the client's own delays are
/// short at first: a restart, which has many tries fail, must call nobody.
// @spec MANAGE-MEASURE-005
// @spec BUS-AWAY-001
#[tokio::test]
async fn a_real_server_that_goes_and_returns_is_one_loss_and_an_alert_once_it_stays_away() {
    let server = NatsServer::start();
    let door = Door::to(&server).await;
    let mut watched = Watched::through(&door, ConnectOptions::new()).await;
    let recorder = Arc::clone(&watched.recorder);
    door.leads_nowhere();
    drop(server);
    // Connected, lost, and the tries that failed.
    watched.once(|all| all.len() >= 10).await;
    assert_eq!(watched.logged.of(angzarr_bus_nats::CONNECTION), []);
    *watched.clock.0.lock().unwrap() = Duration::from_secs(5);
    // Two alerts: one at each try, and not only at the first past the quick ones.
    watched.once(|all| alerts(all) >= 2).await;
    let server = NatsServer::start();
    door.leads_to(&server);
    watched.once(|all| last_is(all, "connected")).await;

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

/// Why: a client that its host lets give up after a few tries does so within the time that
/// a restart takes, when nobody was told yet, and says nothing after it.
// @spec BUS-AWAY-001
#[tokio::test]
async fn a_real_client_that_gives_up_is_one_alert_though_its_tries_were_quick() {
    let server = NatsServer::start();
    let door = Door::to(&server).await;
    let options = ConnectOptions::new().max_reconnects(1);
    let mut watched = Watched::through(&door, options).await;
    door.leads_nowhere();
    drop(server);
    watched.once(|all| alerts(all) > 0).await;
    let logged = watched.logged.of(angzarr_bus_nats::CONNECTION);
    assert_eq!(logged.len(), 1, "{logged:?}");
    let says = logged[0].field("message").unwrap_or_default();
    assert!(says.contains("tried no more"), "{says}");
    // Its task is over: it can tell nothing more.
    let ended = soon(watched.told.wait_for(|_| false)).await;
    assert!(ended.is_err());
    assert_eq!(watched.logged.of(angzarr_bus_nats::CONNECTION).len(), 1);
}

/// What the client told, and the alerts by then.
type Told = (String, usize);

fn last_is(all: &[Told], event: &str) -> bool {
    all.last().is_some_and(|(told, _)| told == event)
}

fn alerts(all: &[Told]) -> usize {
    all.last().map_or(0, |(_, alerts)| *alerts)
}
