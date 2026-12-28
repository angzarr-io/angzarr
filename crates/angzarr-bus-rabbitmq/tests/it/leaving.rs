//! A copy of a handler that lets its queue go while events come, as each does at a
//! release.

use std::collections::HashSet;
use std::time::Duration;

use angzarr_bus::event_hub::{Answer, Brought, Feed as _, StreamKey};
use angzarr_bus::{Publish as _, Scope};
use angzarr_bus_rabbitmq::{RabbitFeed, RabbitTransport};
use angzarr_ports::SignedDuration;
use futures_util::future::join_all;
use tokio::sync::{oneshot, watch};

use crate::server::Server;
use crate::world::{ledger, page, HANDLER, LEDGER};

/// The events handled, by whichever copy: each its stream and its sequence.
type Handled = watch::Sender<HashSet<(StreamKey, u64)>>;

async fn feed(copy: &RabbitTransport) -> RabbitFeed {
    let feed = copy.feed(HANDLER, &Scope::aggregate(LEDGER)).await;
    feed.expect("a feed")
}

/// A copy, which handles what `feed` brings until it is told to leave.
async fn copy(feed: RabbitFeed, handled: Handled, mut leaves: oneshot::Receiver<()>) {
    loop {
        let brought = tokio::select! {
            biased;
            _ = &mut leaves => return,
            brought = feed.next() => brought.expect("its connection stands"),
        };
        let Brought::Notice(notice) = brought else {
            panic!("a message of an event");
        };
        let event = (notice.stream, notice.head - 1);
        handled.send_modify(|handled| {
            handled.insert(event);
        });
        let ticket = notice.ticket.expect("a broker's");
        let answered = feed.answer(ticket, Answer::Done).await;
        answered.expect("its connection stands");
    }
}

/// `count` events on the stream of `root`, from `first` on, one after the other.
async fn published(by: &RabbitTransport, root: u8, first: u64, count: u64) {
    for sequence in first..first + count {
        let sent = by.publish(&ledger(root), &[page(sequence)]).await;
        sent.expect("published");
    }
}

/// Why: a release replaces every copy while customers order. An event that the server had
/// just sent to the one that leaves was given back as if it had failed, and waited for the
/// queue's whole delay, over a minute by default, with another copy idle beside it.
#[tokio::test(flavor = "multi_thread")]
async fn an_event_on_its_way_to_a_copy_that_leaves_is_another_copys_at_once() {
    const DEPARTURES: u64 = 15;
    const STREAMS: u8 = 8;
    const EACH: u64 = 10;
    let server = Server {
        again_after: SignedDuration::from_secs(60),
        ..Server::fresh()
    };
    let stays = server.transport(server.settings()).await;
    let handled = watch::channel(HashSet::new()).0;
    let (_never, until_the_end) = oneshot::channel();
    tokio::spawn(copy(feed(&stays).await, handled.clone(), until_the_end));
    for departure in 0..DEPARTURES {
        let left = server.transport(server.settings()).await;
        let (leave, leaves) = oneshot::channel();
        let leaving = tokio::spawn(copy(feed(&left).await, handled.clone(), leaves));
        let publishing = (0..STREAMS).map(|root| published(&stays, root, departure * EACH, EACH));
        // At another moment each time, in the midst of them.
        let told = async {
            tokio::time::sleep(Duration::from_millis(20 + 7 * departure)).await;
            leave.send(()).expect("it is there");
        };
        tokio::join!(join_all(publishing), told);
        leaving.await.expect("it left");
        let all = (departure + 1) * EACH * u64::from(STREAMS);
        let mut seen = handled.subscribe();
        let every = seen.wait_for(|handled| handled.len() as u64 == all);
        let every = tokio::time::timeout(Duration::from_secs(10), every).await;
        assert!(every.is_ok(), "one waits, after departure {departure}");
    }
}
