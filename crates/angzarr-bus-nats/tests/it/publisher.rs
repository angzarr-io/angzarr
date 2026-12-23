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

use crate::world::{failure, soon, Process, World, HELD};

const PUBLISHER: &str = "publisher";

/// Publishing, each failure counted: what a test waits on.
struct Counted {
    to: NatsTransport,
    failures: Arc<watch::Sender<u32>>,
}

impl Publish for Counted {
    type Error = NatsError;

    async fn publish<'a>(&'a self, stream: &'a Cover, pages: &'a [Page]) -> Result<(), NatsError> {
        let sent = self.to.publish(stream, pages).await;
        if sent.is_err() {
            self.failures.send_modify(|failures| *failures += 1);
        }
        sent
    }
}

/// The publisher started on the store's own commits; and its failures.
async fn publishing(world: &World) -> (Process<Publisher<Counted>>, watch::Receiver<u32>) {
    let failures = Arc::new(watch::channel(0).0);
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
/// each is published from where it stopped, in order, by itself. An attempt
/// whose answer was lost may have reached the server: the same id keeps it to
/// one message there.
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
    soon(failed.wait_for(|failures| *failures >= 6))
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
    soon(failed.wait_for(|failures| *failures >= 2))
        .await
        .expect("it goes on");
    process.dies().await;
    world.server_returns().await;

    let (_process, _) = publishing(&world).await;
    let (_handler, _attached) = world.attached(HELD).await;
    let seen = world.until(|seen| seen.done(1).last() == Some(&2)).await;
    assert_eq!(seen.books_of(1), [0, 1]);
}
