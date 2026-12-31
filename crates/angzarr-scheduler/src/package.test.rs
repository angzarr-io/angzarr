//! What a host has of the scheduler at one call. That an alarm goes off with it is seen in
//! a whole application (angzarr-build-alarms-app).

use angzarr_embedded::testing::{Logged, ManualTime, MemoryStore};
use angzarr_embedded_host::{App, TokioSpawn};
use angzarr_store_sqlite::connect;

use super::*;

/// Why: with nobody to be answered, a list that cannot be read would leave every alarm
/// unsaid and no one the wiser. The log says so each time it is tried, and why.
#[tokio::test]
async fn what_the_clock_cannot_do_is_in_the_log() {
    let store = connect::in_memory(&connect::Settings::default()).await;
    let store = store.expect("it opens");
    let mut registry = Registry::new();
    let beside = package(&mut registry, store.tables()).await;
    let beside = beside.unwrap_or_else(|why| panic!("registered: {why:?}"));
    store.close().await;

    let (time, logged) = (Arc::new(ManualTime::default()), Logged::new());
    let app = App::builder(Arc::new(MemoryStore::new()), registry, Arc::clone(&time));
    let app = app.spawn_on(Arc::new(TokioSpawn::current())).start().await;
    let calls = Client::new(app.expect("it starts"));
    let clock = beside(calls, time as Arc<dyn Time>);
    let tried = async {
        while logged.of(CLOCK).is_empty() {
            tokio::task::yield_now().await;
        }
    };
    tokio::select! {
        () = logged.during(clock) => panic!("the clock goes on"),
        () = tried => {}
    }
    let said = logged.of(CLOCK);
    let error = said[0].field("error").expect("its error");
    assert!(error.starts_with("angzarr-scheduler-list"), "{error}");
}
