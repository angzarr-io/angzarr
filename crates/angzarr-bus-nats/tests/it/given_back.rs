//! A message that one copy of a handler gives back, as an older release does with an event
//! that only the newer one reads.

use std::future::Future;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use angzarr_bus::event_hub::{Answer, Brought, Feed as _};
use angzarr_bus::{Scope, Time};
use angzarr_bus_nats::{DurableFeed, Settings, Ticket};
use angzarr_ports::{BoxFuture, Timestamp};
use angzarr_proto::time::SignedDuration;

use crate::world::{time, World, CONSUMER, LEDGER};

/// How long a message given back waits: as long as a copy's request stands, so that each
/// copy has asked again when it comes. A host's delays are longer, a minute by default.
const DELAY: SignedDuration = SignedDuration::from_secs(1);

/// The time as it is, and chance as the test has it: the first draw is `first`, and every
/// later one all but the highest.
struct Drawn {
    time: Arc<dyn Time>,
    first: f64,
    drawn: AtomicBool,
}

impl Time for Drawn {
    fn sleep(&self, after: Duration) -> BoxFuture<'_, ()> {
        self.time.sleep(after)
    }

    fn now(&self) -> Timestamp {
        self.time.now()
    }

    fn steady(&self) -> Duration {
        self.time.steady()
    }

    fn draw(&self) -> f64 {
        match self.drawn.swap(true, Ordering::SeqCst) {
            false => self.first,
            true => 0.999,
        }
    }
}

async fn feed(world: &World, first: f64) -> DurableFeed {
    let time = Arc::new(Drawn {
        time: time(),
        first,
        drawn: AtomicBool::default(),
    });
    let scope = Scope::aggregate(LEDGER);
    let feed = world.transport.feed(CONSUMER, &scope, time).await;
    feed.map_err(|error| error.to_string()).expect("a feed")
}

async fn brought(feed: &DurableFeed) -> Ticket {
    let brought = feed.next().await.map_err(|error| error.to_string());
    let Brought::Notice(notice) = brought.expect("its connection stands") else {
        panic!("a message of an event");
    };
    notice.ticket.expect("a broker's")
}

/// Every message is given back by `older`, to come again after [`DELAY`], until `newer` is
/// brought one: how many were given back.
async fn given_back(older: &DurableFeed, newer: impl Future<Output = Ticket>) -> u32 {
    let mut newer = pin!(newer);
    let mut times = 0;
    loop {
        let ticket = tokio::select! {
            _ = &mut newer => return times,
            ticket = brought(older) => ticket,
        };
        let again = Answer::Again(DELAY);
        let answered = older.answer(ticket, again).await;
        answered.expect("its connection stands");
        times += 1;
    }
}

/// Why (BUS-FEED-003): in a rolling release the older copy gives back what only the newer
/// one reads. The server gives a message to whichever copy has waited longest since it last
/// asked. Two that ask in step always ask in one order, so the message comes to the older
/// one each time and is handled by nobody until the release is over. Here the older asks
/// first, the newer a fifth of a second later, and the message comes a fifth after that:
/// requests that end in one moment the server may let go of in either order.
#[tokio::test(flavor = "multi_thread")]
async fn what_one_copy_gives_back_does_not_come_to_it_every_time() {
    const TRIES: u32 = 3;
    let world = World::new(Settings::default()).await;
    let (older, newer) = (feed(&world, 0.999).await, feed(&world, 0.0).await);
    let all = async {
        let newer = async {
            tokio::time::sleep(Duration::from_millis(200)).await;
            brought(&newer).await
        };
        let published = async {
            tokio::time::sleep(Duration::from_millis(400)).await;
            world.write(1, 1).await;
        };
        tokio::join!(given_back(&older, newer), published).0
    };
    let limit = DELAY.unsigned_abs() * TRIES + Duration::from_secs(3);
    let given_back = tokio::time::timeout(limit, all).await;
    let given_back = given_back.expect("the newer copy is brought it");
    assert!((1..=TRIES).contains(&given_back), "{given_back}");
}
