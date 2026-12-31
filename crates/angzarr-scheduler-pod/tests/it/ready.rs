//! What a copy promises by being ready: whoever is sent to it is answered.

use std::sync::{Arc, Mutex, mpsc};

use angzarr_embedded::Time as _;
use angzarr_embedded_host::TokioTime;
use tokio::sync::oneshot;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Dispatch, Event, Metadata, Subscriber};

use crate::pod::{Place, database};
use crate::shop::Shop;

/// Holds the program, on its own thread, where it says that it has started.
struct Held(Mutex<Option<(oneshot::Sender<()>, mpsc::Receiver<()>)>>);

/// Whether an event says that.
#[derive(Default)]
struct HasStarted(bool);

impl Visit for HasStarted {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0 |= field.name() == "message" && format!("{value:?}") == "started";
    }
}

impl Subscriber for Held {
    fn enabled(&self, of: &Metadata<'_>) -> bool {
        of.target() == "angzarr_coordinator_app::run"
    }

    fn event(&self, event: &Event<'_>) {
        let mut said = HasStarted::default();
        event.record(&mut said);
        let held = self.0.lock().expect("no holder panics").take_if(|_| said.0);
        if let Some((there, goes_on)) = held {
            there.send(()).expect("awaited");
            // Its other end is dropped to let it go on.
            let _ = goes_on.recv();
        }
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}

    fn record_follows_from(&self, _: &Id, _: &Id) {}

    fn enter(&self, _: &Id) {}

    fn exit(&self, _: &Id) {}
}

/// Why: a client is sent to a pod from the moment that it is ready, and an alarm that is
/// refused then is one that nobody sets. The program is held where all of it has started
/// and nothing of it is served yet, for as long as a hundred questions take: it may not say
/// that it is ready there, unless it takes the alarm.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_that_says_it_is_ready_takes_an_alarm() {
    let place = Place::on(&database().await);
    let shop = Shop::with_alarms_at(place.at).await;
    let (there, started) = oneshot::channel();
    let (goes_on, held) = mpsc::channel();
    let holder = Dispatch::new(Held(Mutex::new(Some((there, held)))));
    let time = Arc::new(TokioTime::new());
    let _pod = place.told_to(holder, &shop, time.clone());
    started.await.expect("it starts");
    for _ in 0..100 {
        if place.says_ready().await {
            place.sets("one", time.now()).await;
        }
    }
    drop(goes_on);
    place.is_ready().await;
    place.sets("one", time.now()).await;
    shop.is_told(1).await;
}
