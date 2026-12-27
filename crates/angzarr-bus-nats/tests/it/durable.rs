//! The feed under the hub, over a real nats-server: what a durable consumer
//! brings, when a message is answered, and what a process, a server or a
//! consumer that goes away loses, which is nothing.

use angzarr_proto::time::{SignedDuration, TimeLimit};
use std::time::{Duration, Instant};

use angzarr_bus::event_hub::{Answer, Feed as _};
use angzarr_bus::Scope;
use angzarr_bus_nats::{NatsError, Settings};
use angzarr_ports::{Cause, StoreError, Why};
use async_nats::jetstream::consumer::{pull, AckPolicy};
use async_nats::jetstream::AckKind;
use futures_util::StreamExt as _;

use crate::world::{ended, ledger, soon, stream_of, World, CONSUMER, HELD, LEDGER};

const SECOND: Duration = Duration::from_secs(1);

/// The default settings, but a message left unanswered comes again soon.
fn impatient() -> Settings {
    Settings {
        ack_wait: TimeLimit::from(SECOND).into(),
        ..Settings::default()
    }
}

/// Every acknowledgement as it reaches the server: the message's sequence on
/// the JetStream stream, and what it says.
struct Acks(async_nats::Subscriber);

impl Acks {
    async fn of(world: &World) -> Acks {
        let acks = world.client.subscribe("$JS.ACK.>").await;
        let acks = acks.expect("subscribed");
        world.client.flush().await.expect("the server has it");
        Acks(acks)
    }

    async fn next(&mut self) -> (u64, String) {
        let ack = soon(self.0.next()).await.expect("connected");
        let sequence = ack.subject.split('.').nth(5).expect("a sequence");
        let says = String::from_utf8(ack.payload.to_vec()).expect("text");
        (sequence.parse().expect("a number"), says)
    }
}

/// Why: "done" tells the server to forget the message, so it may be said only
/// once the store says the same: the position is past the event, or the letter
/// of an event before it is kept. Root 1 is still being handled and root 2's
/// event was given up: 2 is answered, under its letter, and 1 is not, until its
/// position is saved. (Each answer is held to the store as it is given, in
/// every test here: `Watched`.) What reaches the server is JetStream's own ack.
#[tokio::test]
async fn a_message_is_answered_done_only_after_its_position_or_a_letter_is_saved() {
    let world = World::new(Settings::default()).await;
    let mut acks = Acks::of(&world).await;
    let (_process, _attached) = world.attached(HELD).await;
    let gate = world.waits_on(1);
    world.write(1, 1).await;
    world.until(|seen| !seen.books.is_empty()).await;
    world.fails_on(2);
    world.write(2, 1).await;
    assert_eq!(acks.next().await, (2, "+ACK".to_string()));
    assert!(world.letter(2).await.is_some());
    assert_eq!((world.position(1).await, world.position(2).await), (0, 0));

    drop(gate);
    assert_eq!(acks.next().await, (1, "+ACK".to_string()));
    assert_eq!(world.position(1).await, 1);
}

/// Why: 9.3's crash. The answer is no part of the handler's write, so a
/// process can die between them, whether the write was a position or a letter,
/// or before any write. The server sends all three again. The first is known by
/// its position and not handed again; the second has the event given up handed
/// again; the third is handled at last. None is lost, and each is then answered.
/// Sent again they carry no event: handled by the copy in the message, the
/// second would take its letter away with no look at the store, and with it all
/// that said the events after it are owed.
#[tokio::test]
async fn a_process_that_dies_before_its_answer_loses_nothing_and_repeats_nothing() {
    let world = World::new(impatient()).await;
    let (process, _attached) = world.attached(HELD).await;
    world.withholds(true);
    let _gate = world.waits_on(3);
    world.fails_on(2);
    for root in 1..=3 {
        world.write(root, 1).await;
    }
    world
        .until(|seen| seen.withheld >= 2 && !seen.books_of(3).is_empty())
        .await;
    process.dies().await;
    world.withholds(false);

    let (_process, _attached) = world.attached(HELD).await;
    let seen = world
        .until(|seen| (1..=3).all(|root| seen.done(root) == [1]))
        .await;
    assert_eq!(seen.books_of(1), [0], "handled once");
    let (first, again) = seen.carried.split_at(3);
    assert_eq!(first, [true; 3]);
    assert!(again.len() >= 3 && again.iter().all(|carried| !carried));
    for root in 1..=3 {
        assert_eq!(world.position(root).await, 1);
    }
}

/// Why (ruling 528, C-2252): what a handler did for an event that a crash cut off
/// is looked for in the store only where the event may be one handed before, so
/// a message sent again must say so, and one that comes for the first time must
/// not: that would be a read for each event.
#[tokio::test]
async fn an_event_whose_message_is_sent_again_says_that_it_may_be_again() {
    let world = World::new(impatient()).await;
    let (process, _attached) = world.attached(HELD).await;
    let _gate = world.waits_on(1);
    world.write(1, 1).await;
    let first = world.until(|seen| !seen.again.is_empty()).await;
    assert_eq!(first.again, [false], "it came");
    process.dies().await;

    let (_process, _attached) = world.attached(HELD).await;
    let seen = world.until(|seen| seen.done(1) == [1]).await;
    assert_eq!(seen.again, [false, true], "it was read");
}

/// Why: B2. The server stops sending once a window's worth of messages is
/// unanswered, for every stream. A root whose event fails for an hour, with
/// more events than the window has, must not stop another's: its messages are
/// answered, under the letter.
#[tokio::test]
async fn a_root_with_an_event_given_up_does_not_fill_the_window() {
    let settings = Settings {
        window: 4,
        ..Settings::default()
    };
    let world = World::new(settings).await;
    let (_process, _attached) = world.attached(HELD).await;
    (0..20).for_each(|_| world.fails_on(1));
    world.write(1, 20).await;
    world.write(2, 1).await;
    let seen = world.until(|seen| !seen.done(2).is_empty()).await;
    assert_eq!(seen.books_of(2), [0]);
    assert_eq!(world.position(1).await, 0, "it failed throughout");
}

/// Why: B3. A handler that takes longer than the ack wait has its messages sent
/// again, each time as a new delivery. They must neither be handed again nor
/// pile up in the hub, for as long as the handler takes: one is kept for each
/// message, and one more while it replaces the last. The answer goes to the
/// last delivery, and the server is content with it.
#[tokio::test]
async fn a_slow_handlers_messages_are_redelivered_without_growing_the_hub() {
    let settings = Settings {
        ack_wait: SignedDuration::from_millis(200),
        ..Settings::default()
    };
    let world = World::new(settings).await;
    let (_process, _attached) = world.attached(HELD).await;
    let gate = world.waits_on(1);
    world.write(1, 1).await;
    world.until(|seen| !seen.books.is_empty()).await;
    world.write(1, 2).await;
    world.until(|seen| seen.came_of(1) >= 3 * 5).await;
    drop(gate);
    let seen = world.until(|seen| seen.done(1) == [1, 2, 3]).await;
    assert!(seen.most <= 3 + 1, "it held {} deliveries", seen.most);
    assert_eq!(seen.books_of(1), [0, 1, 2], "each handed once");
}

/// Why: a server is restarted, for an upgrade or by a crash. The client connects
/// again, and the feed goes on where the durable consumer was: what was in the
/// handler is handled once, what is published afterwards arrives, and the
/// attachment never ended.
#[tokio::test]
async fn a_server_that_goes_away_and_comes_back_is_gone_on_with() {
    let mut world = World::new(impatient()).await;
    let (_process, mut attached) = world.attached(HELD).await;
    let gate = world.waits_on(1);
    world.write(1, 1).await;
    world.until(|seen| !seen.books.is_empty()).await;
    world.server_dies().await;
    drop(gate);
    world.until(|seen| seen.done(1) == [1]).await;

    world.server_returns().await;
    world.write(2, 2).await;
    let seen = world.until(|seen| seen.done(2) == [1, 2]).await;
    assert_eq!(seen.books_of(1), [0], "handled once");
    assert!(attached.try_recv().is_err(), "it goes on");
}

/// Why: B4, and a host that changes its settings between two runs. A consumer
/// that is there already keeps what it was made with, so it is brought to the
/// settings when it is opened: above all a limit of deliveries, at which the
/// server drops a message for good and says nothing. It keeps its place: what
/// was answered does not come again, and what was not does.
#[tokio::test]
async fn a_consumer_that_is_there_is_brought_to_the_settings() {
    let settings = Settings {
        window: 7,
        ack_wait: SignedDuration::from_secs(61),
        idle: SignedDuration::from_secs(900),
        ..Settings::default()
    };
    let world = World::new(settings.clone()).await;
    let limited = pull::Config {
        durable_name: Some(CONSUMER.to_string()),
        ack_policy: AckPolicy::Explicit,
        max_deliver: 2,
        max_ack_pending: 100,
        ..pull::Config::default()
    };
    let operator = world.operator();
    let made = operator.create_consumer_on_stream(limited, &settings.stream);
    let made = made.await.expect("made");
    world.write(1, 2).await;
    // A batch of two, so that nobody asks for messages once it is taken.
    let taken = made.batch().max_messages(2).messages().await;
    let taken: Vec<_> = soon(taken.expect("asked").collect()).await;
    let taken: Vec<_> = (taken.into_iter())
        .collect::<Result<_, _>>()
        .expect("two messages");
    taken[0].double_ack().await.expect("answered");
    let again = taken[1].double_ack_with(AckKind::Nak(None)).await;
    again.expect("to be sent again");

    let (_process, _attached) = world.attached(HELD).await;
    let config = world.consumer().await.config;
    assert_eq!(config.max_deliver, -1, "never dropped");
    assert_eq!(config.max_ack_pending, 7);
    assert_eq!(config.ack_wait, Duration::from_secs(61));
    assert_eq!(config.inactive_threshold, Duration::from_secs(900));
    world.write(1, 1).await;
    let seen = world.until(|seen| seen.done(1) == [2, 3]).await;
    assert_eq!(seen.came_of(1), 2, "and the first, answered before, never");
    assert_eq!(seen.books_of(1), [0, 1, 2], "it is read from the store");
}

/// Why: ruling 44. What a message carries is a convenience: one whose body does
/// not decode still names its stream and sequence, and the store has the event.
/// Root 1's is good there, and is handled. Root 2's is not: that is a failure
/// like any other, which leaves its letter and stops the root, and nothing else.
/// Root 3's message does not even say its sequence, and its stream is read.
#[tokio::test]
async fn an_undecodable_event_stops_its_root_like_any_failure() {
    let world = World::new(Settings::default()).await;
    let (_process, _attached) = world.attached(HELD).await;
    world.commit(1, 1).await;
    world.commit_unknown(2).await;
    world.commit(3, 1).await;
    let garbled = |root: u8, id: bool| {
        let world = &world;
        async move {
            let subject = format!("angzarr.~{LEDGER}._.~{}", format!("{root:02x}").repeat(16));
            let mut message = async_nats::jetstream::message::PublishMessage::build()
                .payload(vec![0xff, 0xff].into());
            if id {
                message = message.message_id(format!("{subject}:0"));
            }
            let sent = world.operator().send_publish(subject, message).await;
            sent.expect("sent").await.expect("stored");
        }
    };
    garbled(1, true).await;
    garbled(2, true).await;
    garbled(3, false).await;
    world.write(4, 1).await;
    let seen = world
        .until(|seen| {
            let done = |root| !seen.done(root).is_empty();
            done(1) && done(2) && done(3) && done(4)
        })
        .await;
    assert_eq!(seen.carried, [false, false, false, true]);
    for root in [1, 3, 4] {
        assert_eq!(world.position(root).await, 1, "root {root}");
    }
    let letter = world.letter(2).await.expect("a letter");
    let Why::Reason(why) = letter.latest.why else {
        panic!("a reason");
    };
    assert_eq!(
        (world.position(2).await, why.code.as_str()),
        (0, "undecodable")
    );
}

/// Why: another writer's message on the feed's own subjects names no stream of
/// ours, nor does one that names an edition (ruling 417), so there is nothing to hold and nobody to tell but the operator. Left
/// unanswered it would come again for ever, and hold a place in the window.
#[tokio::test]
async fn a_message_that_names_no_stream_is_terminated_and_logged() {
    let world = World::new(Settings::default()).await;
    let mut acks = Acks::of(&world).await;
    // A root of one byte is no stream's.
    let malformed = format!("angzarr.~{LEDGER}._.~07");
    let edition = format!("angzarr.~{LEDGER}.~what-if.~{}", "01".repeat(16));
    let subjects = [malformed, edition];
    for subject in &subjects {
        let sent = world.operator().publish(subject.clone(), "?".into()).await;
        sent.expect("sent").await.expect("stored");
    }
    world.write(1, 1).await;
    let feed = world.feed().await;
    let logged = angzarr_embedded::testing::Logged::new();
    let told = logged.during(soon(feed.next())).await.expect("told");
    assert_eq!(told.stream.cover(), &ledger(1), "the message after it");
    for sequence in [1, 2] {
        assert_eq!(acks.next().await, (sequence, "+TERM".to_string()));
    }
    let terminated = logged.of(angzarr_bus_nats::TERMINATED);
    assert_eq!(terminated.len(), 2, "{terminated:?}");
    let stream = &world.transport.settings().stream;
    for (event, subject) in terminated.iter().zip(&subjects) {
        assert_eq!(event.level.to_string(), "WARN");
        assert_eq!(event.field("subject"), Some(subject.as_str()));
        assert_eq!(event.field("stream"), Some(stream.as_str()));
    }
}

/// Why: ruling 43. What was published while a handler was away is kept for it
/// by the server, and comes when it returns, a stream begun meanwhile
/// included; with no look through the store.
#[tokio::test]
async fn a_durable_consumer_is_given_what_it_missed() {
    let world = World::new(Settings::default()).await;
    let (process, _attached) = world.attached(HELD).await;
    world.write(1, 1).await;
    world.until(|seen| seen.done(1) == [1]).await;
    process.dies().await;
    world.write(1, 1).await;
    world.write(2, 2).await;

    let (_process, _attached) = world.attached(HELD).await;
    let seen = world
        .until(|seen| seen.done(1) == [1, 2] && seen.done(2) == [1, 2])
        .await;
    assert_eq!(seen.books_of(1), [0, 1]);
    assert_eq!(seen.books_of(2), [0, 1]);
}

/// Why: what the retention means for a handler that is attached and slow, which
/// the crate says and nothing reports. Its window is full, so the server has yet
/// to bring it root 2's event when that goes: here by a purge, as by age. It is
/// never told of it, and nobody is; the stream's next event brings both. This
/// holds the text to what happens.
#[tokio::test]
async fn what_ages_out_unread_waits_for_its_streams_next_event() {
    let settings = Settings {
        window: 1,
        ..Settings::default()
    };
    let world = World::new(settings).await;
    let (_process, mut attached) = world.attached(HELD).await;
    let gate = world.waits_on(1);
    world.write(1, 1).await;
    world.until(|seen| !seen.books.is_empty()).await;
    world.write(2, 1).await;
    let name = &world.transport.settings().stream;
    let stream = world.operator().get_stream(name).await;
    stream.expect("there").purge().await.expect("purged");
    drop(gate);
    world.write(3, 1).await;
    let seen = world.until(|seen| seen.done(3) == [1]).await;
    assert_eq!(seen.came_of(2), 0);
    assert_eq!(world.position(2).await, 0);
    assert!(attached.try_recv().is_err(), "it goes on");

    world.write(2, 1).await;
    let seen = world.until(|seen| seen.done(2) == [2]).await;
    assert_eq!(seen.books_of(2), [0, 1]);
}

/// Why: a handler of two aggregates is brought both, and neither it nor the wire
/// is given a third's: that one is published first, and would come first.
#[tokio::test]
async fn a_feed_brings_every_aggregate_of_its_scope_and_no_other() {
    let world = World::new(Settings::default()).await;
    let streams = ["other", LEDGER, "till"].map(|aggregate| stream_of(aggregate, 1));
    for stream in &streams {
        let sent = world.try_publish(stream, 0..1).await;
        sent.expect("published");
    }
    let scope = Scope::of(LEDGER, &["till"]);
    let feed = world.transport.feed("two", &scope).await;
    let feed = feed.map_err(|error| error.to_string()).expect("opened");
    for stream in &streams[1..] {
        let told = soon(feed.next()).await.expect("told");
        assert_eq!(told.stream.cover(), stream);
    }
}

/// Why: a host that is told a consumer is removed forgets it. When the server
/// did not answer the consumer may be there still, and the host must hear so.
#[tokio::test]
async fn a_removal_the_server_did_not_answer_is_an_error() {
    let mut world = World::new(Settings::default()).await;
    drop(world.feed().await);
    world.server_dies().await;
    let removed = world.transport.remove_consumer(CONSUMER).await;
    assert!(
        matches!(&removed, Err(NatsError::Close { subscription, .. }) if subscription == CONSUMER),
        "{removed:?}"
    );
}

/// Why: ruling 43. The host removes a session's consumer when it ends. Removed
/// by mistake, or while it is still attached, the attachment says so and the
/// host opens it again: a new consumer brings all the stream still holds, and
/// the positions drop what was handled. Removing one that is gone is no error,
/// for the server may have removed it first.
#[tokio::test]
async fn a_durable_consumer_is_removed_with_its_session() {
    let world = World::new(Settings::default()).await;
    let (process, attached) = world.attached(HELD).await;
    world.write(1, 1).await;
    world.until(|seen| seen.done(1) == [1]).await;
    for _ in 0..2 {
        let removed = world.transport.remove_consumer(CONSUMER).await;
        removed.expect("removed, or gone");
    }
    let ended = ended(attached).await;
    assert!(matches!(ended, Err(NatsError::Pull { .. })), "{ended:?}");

    world.write(1, 1).await;
    let _attached = process.attach(world.feed().await);
    let seen = world.until(|seen| seen.done(1) == [1, 2]).await;
    assert_eq!(seen.came_of(1), 3, "the first came again");
    assert_eq!(seen.books_of(1), [0, 1], "and was not handed again");
}

/// Why: ruling 43. A session that never returns must not leave its consumer on
/// the server for ever, so it goes once nobody has asked it for messages for
/// the host's time; and one that is attached is in use, however quiet its
/// streams are, and stays. The second consumer here is left after the first
/// was attached, so its removal says that the time has passed for both.
#[tokio::test]
async fn an_idle_consumer_goes_and_an_attached_one_stays() {
    let settings = Settings {
        idle: SignedDuration::from_millis(300),
        ..Settings::default()
    };
    let world = World::new(settings.clone()).await;
    let (_process, _attached) = world.attached(HELD).await;
    let subject = format!("$JS.EVENT.ADVISORY.CONSUMER.DELETED.{}.*", settings.stream);
    let mut removals = world.client.subscribe(subject).await.expect("subscribed");
    let scope = Scope::aggregate(LEDGER);
    let left = world.transport.feed("left", &scope).await;
    left.map(|_| ()).expect("opened");

    let removed = soon(removals.next()).await.expect("connected");
    assert!(removed.subject.ends_with(".left"), "{}", removed.subject);
    world.write(1, 1).await;
    world.until(|seen| seen.done(1) == [1]).await;
}

/// Why: 8d.4. With the handler's own store full neither position nor letter can
/// be saved, so the message stays the server's: it is told to bring it again,
/// after the hold's own delay and no sooner. Once there is room it is handled,
/// and the message answered done when it comes.
#[tokio::test]
async fn a_message_nothing_could_be_saved_for_comes_again_after_its_delay() {
    let world = World::new(Settings::default()).await;
    let mut acks = Acks::of(&world).await;
    let full = StoreError::unwritable(Cause::new("disk-full", []));
    world.store.refuse_writes(Some(full));
    let (_process, _attached) = world.attached(SECOND).await;
    let began = Instant::now();
    world.write(1, 1).await;
    let (sequence, again) = acks.next().await;
    assert_eq!(sequence, 1);
    assert!(again.starts_with("-NAK"), "{again}");
    assert!(again.contains("1000000000"), "in nanoseconds: {again}");
    world.store.refuse_writes(None);
    let seen = world.until(|seen| seen.done(1) == [1]).await;
    assert!(began.elapsed() >= SECOND);
    assert_eq!(
        seen.answers[0],
        (1, 1, Answer::Again(TimeLimit::from(SECOND).into()))
    );
    assert_eq!(world.position(1).await, 1);
}

/// Why: a stop writes nothing for the root that only waited, and the process
/// ends with its message unanswered. The server brings it to the next start,
/// which handles it.
#[tokio::test]
async fn a_root_that_waited_at_a_stop_is_brought_to_the_next_start() {
    let world = World::new(impatient()).await;
    let (process, attached) = world.attached(HELD).await;
    // Every instance is busy, so that root 9 waits for its turn.
    let gates: Vec<_> = (1..=4).map(|root| world.waits_on(root)).collect();
    for root in 1..=4 {
        world.write(root, 1).await;
    }
    world.until(|seen| seen.books.len() == 4).await;
    world.write(9, 1).await;
    world.until(|seen| seen.came_of(9) > 0).await;
    let stopping = process.hub.stop();
    drop(gates);
    soon(stopping).await;
    ended(attached).await.expect("the feed is let go");
    assert_eq!(world.position(9).await, 0);

    let (_process, _attached) = world.attached(HELD).await;
    let seen = world.until(|seen| seen.done(9) == [1]).await;
    assert_eq!(seen.books_of(9), [0]);
    assert_eq!(world.position(9).await, 1);
}

/// Why: a name the server cannot take is refused where the consumer is opened,
/// not found out by a handler that is never given anything.
#[tokio::test]
async fn a_name_the_server_cannot_take_is_refused() {
    let world = World::new(Settings::default()).await;
    let scope = Scope::aggregate(LEDGER);
    for name in ["", "two.parts", "a b", "any*", "rest>"] {
        let opened = world.transport.feed(name, &scope).await;
        let refused = opened.err().expect("refused");
        assert!(
            matches!(&refused, NatsError::Consumer { subscription, .. } if subscription == name),
            "{refused:?}"
        );
    }
}
