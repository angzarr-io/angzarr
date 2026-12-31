//! The publisher over a real nats-server.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use angzarr_bus::coded_diagnostic::Diagnostic;
use angzarr_bus::event_hub::{Publisher, Publishing, StreamKey};
use angzarr_bus::{Publish, PublishFailure as _, PublishFault};
use angzarr_bus_nats::{NatsError, NatsTransport, Settings};
use angzarr_ports::{EventStore, Hearer, Touched, Write};
use angzarr_proto::v1::{Cover, EventMeta, EventPage};
use angzarr_proto::CodedError;
use async_nats::jetstream;
use futures_util::StreamExt as _;
use tokio::sync::watch;

use crate::server::NatsServer;
use crate::world::{every, failure, ledger, page, soon, time, Disk, Tasks, World, HELD, LEDGER};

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

    async fn publish<'a>(
        &'a self,
        stream: &'a Cover,
        pages: &'a [EventPage],
    ) -> Result<(), NatsError> {
        let sent = self.to.publish(stream, pages).await;
        if sent.is_err() {
            let root = stream.root.as_ref().expect("a root").value[0];
            self.failures.send_modify(|failures| failures.push(root));
        }
        sent
    }
}

/// One run of a program that has the store and publishes.
struct Sends {
    store: Arc<Disk>,
    publisher: Publisher,
    tasks: Tasks,
    failed: watch::Receiver<Failures>,
}

impl Sends {
    fn start(world: &World) -> Sends {
        let failures = Arc::new(watch::channel(Failures::new()).0);
        let (failed, tasks) = (failures.subscribe(), Tasks::default());
        let publishing = Publishing {
            to: Counted {
                to: world.transport.clone(),
                failures,
            },
            store: Arc::clone(&world.store),
            instances: NonZeroUsize::new(4).expect("four"),
            retry: every(Duration::from_millis(10)),
            coded: |error: &dyn Diagnostic| failure(error.code()),
            held: Arc::new(|_: &StreamKey, _: Option<u64>, _: &CodedError, _: u32| {}),
            over: Arc::new(|_: &StreamKey, _: u64| {}),
        };
        let publisher = Publisher::start(PUBLISHER, publishing, &tasks, time());
        Sends {
            store: Arc::clone(&world.store),
            publisher,
            tasks,
            failed,
        }
    }

    /// `pages`, the next on the stream of `root`, saved here.
    async fn append(&self, root: u8, pages: &[EventPage]) {
        let stream = StreamKey::try_from(&ledger(root)).expect("a stream");
        let hearers = [Hearer {
            name: PUBLISHER,
            aggregate: LEDGER,
        }];
        let mut write = Write::append(LEDGER, stream.at(), pages[0].plain_sequence(), pages);
        write.events.as_mut().expect("events").hearers = &hearers;
        let written = self.store.inner().write(write).await;
        let written = written.expect("committed");
        let saved = Touched::wrote(ledger(root), pages);
        self.publisher.told(written.waiting[0].told(&saved));
    }

    /// `count` more events on the stream of `root`, saved here.
    async fn commit(&self, root: u8, count: u64) {
        let stream = StreamKey::try_from(&ledger(root)).expect("a stream");
        let head = EventStore::head(self.store.inner(), stream.at()).await;
        let head = head.expect("read").next_sequence;
        let pages: Vec<EventPage> = (head..head + count).map(page).collect();
        self.append(root, &pages).await;
    }

    /// Once `holds` does of the publishes that failed.
    async fn fails(&mut self, holds: impl FnMut(&Failures) -> bool) {
        let failed = soon(self.failed.wait_for(holds)).await;
        failed.expect("it goes on");
    }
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
    let sends = Sends::start(&world);
    let (_process, _attached) = world.attached(HELD).await;
    for _ in 0..5 {
        sends.commit(1, 2).await;
        sends.commit(2, 1).await;
    }
    let seen = world
        .until(|seen| seen.done(1).last() == Some(&10) && seen.done(2).last() == Some(&5))
        .await;
    assert_eq!(seen.books_of(1), (0..10).collect::<Vec<_>>());
    assert_eq!(seen.books_of(2), (0..5).collect::<Vec<_>>());
}

/// Why (C-1506): ruling 36. The server is down for longer than any count of attempts
/// would allow. Commits go on, and each event waits in the store. When the server returns
/// all go out by themselves, each once, and a handler has them in order.
#[tokio::test]
async fn all_that_waited_goes_out_after_an_outage() {
    let mut world = World::new(Settings::default()).await;
    let mut sends = Sends::start(&world);
    sends.commit(1, 1).await;
    let (_handler, _attached) = world.attached(HELD).await;
    world.until(|seen| seen.done(1) == [1]).await;

    world.server_dies().await;
    sends.commit(1, 1).await;
    sends.commit(1, 2).await;
    sends.commit(2, 1).await;
    sends.fails(|failures| failures.len() >= 6).await;

    world.server_returns().await;
    let seen = world
        .until(|seen| seen.done(1).last() == Some(&4) && seen.done(2) == [1])
        .await;
    assert_eq!(seen.books_of(1), [0, 1, 2, 3]);
    soon(sends.publisher.quiet()).await;
    let mut held = held(&world, 5).await;
    // A sweep that was under way as the server returned has begun in the middle.
    held.sort();
    assert_eq!(held, ["01:0", "01:1", "01:2", "01:3", "02:0"]);
}

/// Why (C-1541, C-2474): the process dies in the outage, and what it could not send is
/// remembered by nobody but the store. The next one publishes it as it starts, though the
/// stream has no further event.
#[tokio::test]
async fn what_a_publisher_killed_in_an_outage_owed_goes_out_at_the_next_start() {
    let mut world = World::new(Settings::default()).await;
    let mut sends = Sends::start(&world);
    world.server_dies().await;
    sends.commit(1, 2).await;
    sends.fails(|failures| failures.len() >= 2).await;
    sends.tasks.die().await;
    world.server_returns().await;

    let _sends = Sends::start(&world);
    let (_handler, _attached) = world.attached(HELD).await;
    let seen = world.until(|seen| seen.done(1).last() == Some(&2)).await;
    assert_eq!(seen.books_of(1), [0, 1]);
}

/// Why: there are more streams here than instances, and an attempt that waited
/// for the server's answer would keep the others from theirs for as long: here
/// for an hour. While the client knows that the server is away each fails at
/// once, so every stream has its turn, and once the server is back every one is
/// published with no further commit.
#[tokio::test]
async fn an_outage_keeps_no_instance_and_every_stream_goes_on_after_it() {
    let hour = Duration::from_secs(3600);
    let mut world = World::answered_within(hour, Settings::default()).await;
    let mut sends = Sends::start(&world);
    world.server_dies().await;
    let away = world.try_publish(&ledger(1), 0..1).await;
    assert!(away.is_err_and(|why| why.fault() == PublishFault::Away));
    for root in 1..=60 {
        sends.commit(root, 1).await;
    }
    let every = |failures: &Failures| (1..=60).all(|root| failures.contains(&root));
    sends.fails(every).await;
    world.server_returns().await;

    let (_handler, _attached) = world.attached(HELD).await;
    world
        .until(|seen| (1..=60).all(|root| seen.done(root) == [1]))
        .await;
}

/// Why: a crash, or a store that takes no write, falls between the server's
/// answer and the entry's removal, and the event is published again. Its id keeps it to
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

/// Why: what a broker carries must not limit what is recorded. An event that is
/// larger than the server takes is told of without its content, and its handler
/// reads it from its source, in its place; refused, it would be sent again
/// for ever.
#[tokio::test]
async fn an_event_larger_than_the_server_takes_is_announced_and_read_from_its_source() {
    let server = NatsServer::set_to("max_payload: 16384\n");
    let world = World::on(server, Duration::from_secs(5), Settings::default()).await;
    let large = EventPage {
        meta: Some(EventMeta {
            program_version: "v".repeat(32 * 1024),
            ..EventMeta::default()
        }),
        ..page(1)
    };
    let sends = Sends::start(&world);
    let (_handler, _attached) = world.attached(HELD).await;
    sends.append(1, &[page(0)]).await;
    sends.append(1, &[large]).await;
    sends.append(1, &[page(2)]).await;
    let seen = world.until(|seen| seen.done(1) == [1, 2, 3]).await;
    assert_eq!(seen.books_of(1), [0, 1, 2]);
    assert_eq!(held(&world, 3).await, ["01:0", "01:1", "01:2"]);
}

/// Why: a full stream refuses the new event, which the publisher then sends again. To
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
        matches!(&refused, Err(NatsError::Full { sequence: 2, .. })),
        "{refused:?}"
    );
    assert!(
        refused.is_err_and(|why| why.fault() == PublishFault::Full),
        "it is there"
    );
    assert_eq!(held(&world, 2).await, ["01:0", "01:1"]);
}

/// Why: a server that is given more than it stores drops what comes for the stream while its
/// queue is over its limit, and says so (10167). That passes by itself, and says nothing of
/// the event: counted as a refusal of this one, the stream's later events would go out past it.
/// Here somebody answers in the place of the stream, as nats-server does.
#[tokio::test]
async fn a_server_with_too_much_to_do_has_no_room_for_an_event() {
    const DROPPED: &str = r#"{"error":{"code":429,"err_code":10167,"description":"too many requests"},"stream":"ANGZARR","seq":0}"#;
    let world = World::new(Settings::default()).await;
    let Settings { stream, prefix, .. } = Settings::default();
    let deleted = jetstream::new(world.client.clone())
        .delete_stream(stream)
        .await;
    deleted.expect("deleted");
    let sent = world.client.subscribe(format!("{prefix}.>")).await;
    let mut sent = sent.expect("listening");
    world.client.flush().await.expect("it listens");
    let answers = async {
        let message = sent.next().await.expect("sent");
        let to = message.reply.expect("an answer is asked for");
        let answered = world.client.publish(to, DROPPED.into()).await;
        answered.expect("answered");
    };
    let stream = ledger(1);
    let (sent, ()) = tokio::join!(world.try_publish(&stream, 0..1), answers);
    let refused = sent.expect_err("dropped");
    assert!(
        matches!(refused, NatsError::Full { sequence: 0, .. }),
        "{refused}"
    );
    assert_eq!(refused.fault(), PublishFault::Full);
}
