//! The publisher, a handler of the hub, over a real nats-server.

use std::sync::Arc;
use std::time::Duration;

use angzarr_bus::coded_diagnostic::Diagnostic;
use angzarr_bus::event_hub::{positions_of, Publisher};
use angzarr_bus::{Page, Publish};
use angzarr_bus_nats::{NatsError, NatsTransport, Settings};
use angzarr_ports::{CommitNotify as _, Position, Waiting};
use angzarr_proto::v1::Cover;
use tokio::sync::watch;

use crate::world::{failure, ledger, soon, Process, World, HELD};

const PUBLISHER: &str = "publisher";

/// The first byte of the root of each publish that failed, in order.
type Failures = Vec<u8>;

/// Publishing, each failure noted: what a test waits on.
struct Counted {
    to: NatsTransport,
    failures: Arc<watch::Sender<Failures>>,
}

impl Publish for Counted {
    type Error = NatsError;

    async fn publish<'a>(&'a self, stream: &'a Cover, pages: &'a [Page]) -> Result<(), NatsError> {
        let sent = self.to.publish(stream, pages).await;
        if sent.is_err() {
            let root = stream.root.as_ref().expect("a root").value[0];
            self.failures.send_modify(|failures| failures.push(root));
        }
        sent
    }
}

/// The publisher started on the store's own commits; and its failures.
async fn publishing(world: &World) -> (Process<Publisher<Counted>>, watch::Receiver<Failures>) {
    let failures = Arc::new(watch::channel(Failures::new()).0);
    let failed = failures.subscribe();
    let to = Counted {
        to: world.transport.clone(),
        failures,
    };
    let positions = positions_of(Arc::clone(&world.store), PUBLISHER);
    let coded = |error: &dyn Diagnostic| failure(error.code());
    let publisher = Publisher::new(to, positions, coded);
    let commits = world.store.inner().follow();
    let retry = Duration::from_millis(10);
    let process = world.run(PUBLISHER, publisher, commits, retry).await;
    (process, failed)
}

/// What the server holds, in its order: each message's subject's last token
/// and its id's sequence.
async fn held(world: &World, count: u64) -> Vec<String> {
    let operator = world.operator();
    let stream = operator.get_stream(&world.transport.settings().stream);
    let stream = stream.await.expect("the stream");
    let mut held = Vec::new();
    for sequence in 1..=count {
        let message = stream.get_raw_message(sequence).await.expect("held");
        let id = message.headers.get("Nats-Msg-Id").expect("an id");
        let (_, id) = id.as_str().rsplit_once("~").expect("a root");
        // A root's sixteen bytes are one byte repeated: its first says which.
        held.push(format!("{}{}", &id[..2], &id[32..]));
    }
    held
}

/// Why: 9.4, whole. What is committed in one place reaches a handler in
/// another, each event once and each root's in order, with nothing between
/// them but a server.
#[tokio::test]
async fn what_is_committed_reaches_a_handler_through_the_broker() {
    let world = World::new(Settings::default()).await;
    let (_publisher, _) = publishing(&world).await;
    let (_process, _attached) = world.attached(HELD).await;
    for _ in 0..5 {
        world.commit(1, 2).await;
        world.commit(2, 1).await;
    }
    let seen = world
        .until(|seen| seen.done(1).last() == Some(&10) && seen.done(2).last() == Some(&5))
        .await;
    assert_eq!(seen.books_of(1), (0..10).collect::<Vec<_>>());
    assert_eq!(seen.books_of(2), (0..5).collect::<Vec<_>>());
}

/// Why: rulings 36 and 66. The server is down for longer than any count of
/// attempts would allow. Commits go on, and each stream waits in its place:
/// marked, so a stop or a crash would lose nothing. When the server returns
/// each is published from where it stopped, in order, by itself, and once.
#[tokio::test]
async fn a_bare_publisher_resumes_in_order_after_an_outage() {
    let mut world = World::new(Settings::default()).await;
    let (_process, mut failed) = publishing(&world).await;
    world.commit(1, 1).await;
    let (_handler, _attached) = world.attached(HELD).await;
    world.until(|seen| seen.done(1) == [1]).await;

    world.server_dies().await;
    world.commit(1, 1).await;
    world.commit(1, 2).await;
    world.commit(2, 1).await;
    soon(failed.wait_for(|failures| failures.len() >= 6))
        .await
        .expect("it goes on");
    let away = Position {
        next: 1,
        waiting: Some(Waiting::Failed("angzarr-bus-nats-publish".to_string())),
    };
    assert_eq!(world.position_of(PUBLISHER, 1).await, away);

    world.server_returns().await;
    world
        .until(|seen| seen.done(1).last() == Some(&4) && seen.done(2) == [1])
        .await;
    let held = held(&world, 5).await;
    let of =
        |root: &str| -> Vec<&String> { held.iter().filter(|id| id.starts_with(root)).collect() };
    assert_eq!(of("01"), ["01:0", "01:1", "01:2", "01:3"]);
    assert_eq!(of("02"), ["02:0"]);
}

/// Why: ruling 66. The process dies in the outage, with the streams it could
/// not send remembered only by their marks. The next one publishes them, though
/// neither stream gets another event.
#[tokio::test]
async fn a_publisher_killed_in_an_outage_publishes_at_its_next_start() {
    let mut world = World::new(Settings::default()).await;
    let (process, mut failed) = publishing(&world).await;
    world.server_dies().await;
    world.commit(1, 2).await;
    soon(failed.wait_for(|failures| failures.len() >= 2))
        .await
        .expect("it goes on");
    process.dies().await;
    world.server_returns().await;

    let (_process, _) = publishing(&world).await;
    let (_handler, _attached) = world.attached(HELD).await;
    let seen = world.until(|seen| seen.done(1).last() == Some(&2)).await;
    assert_eq!(seen.books_of(1), [0, 1]);
}

/// Why: a stream is marked once an attempt at it has failed, so a crash in an
/// outage loses every stream not tried yet. There are more here than instances,
/// and an attempt that waited for the server's answer would keep the others
/// from theirs for as long: here for an hour. While the client knows that the
/// server is away each fails at once, so all are marked, and the next process
/// publishes all.
#[tokio::test]
async fn a_publisher_killed_in_an_outage_loses_none_of_many_streams() {
    let hour = Duration::from_secs(3600);
    let mut world = World::answered_within(hour, Settings::default()).await;
    let (process, mut failed) = publishing(&world).await;
    world.server_dies().await;
    for root in 1..=60 {
        world.commit(root, 1).await;
    }
    // One that is tried a second time was marked after the first.
    let twice = |failures: &Failures, root| failures.iter().filter(|at| **at == root).count() >= 2;
    soon(failed.wait_for(|failures| (1..=60).all(|root| twice(failures, root))))
        .await
        .expect("it goes on");
    process.dies().await;
    world.server_returns().await;

    let (_process, _) = publishing(&world).await;
    let (_handler, _attached) = world.attached(HELD).await;
    world
        .until(|seen| (1..=60).all(|root| seen.done(root) == [1]))
        .await;
}

/// Why: a crash, or a store that takes no write, falls between the server's
/// answer and the position, and the event is published again. Its id keeps it to
/// one message there.
#[tokio::test]
async fn an_event_published_twice_is_one_message() {
    let world = World::new(Settings::default()).await;
    for _ in 0..2 {
        world.publish(1, 0..1).await;
    }
    world.publish(2, 0..1).await;
    assert_eq!(held(&world, 2).await, ["01:0", "02:0"]);
}

/// Why: a full stream refuses the new event, which the publisher then holds. To
/// drop an old one in its place would lose what a handler has not read, and
/// tell nobody.
#[tokio::test]
async fn a_full_stream_refuses_an_event_and_keeps_those_it_has() {
    let settings = Settings {
        max_messages: 2,
        ..Settings::default()
    };
    let world = World::new(settings).await;
    world.publish(1, 0..2).await;
    let refused = world.try_publish(&ledger(1), 2..3).await;
    assert!(
        matches!(&refused, Err(NatsError::Publish { sequence: 2, .. })),
        "{refused:?}"
    );
    assert_eq!(held(&world, 2).await, ["01:0", "01:1"]);
}
