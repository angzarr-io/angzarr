//! What a handler's queue is on the server: who takes from it, what it takes in, where a
//! message goes that is brought too often, and what is too large for it.

use std::time::{Duration, Instant};

use angzarr_bus::event_hub::{Answer, Brought, Feed as _, Feeds as _, Notice};
use angzarr_bus::{Publish as _, PublishFailure as _, PublishFault, Scope};
use angzarr_bus_rabbitmq::lapin::options::{BasicGetOptions, QueueDeclareOptions};
use angzarr_bus_rabbitmq::lapin::types::{AMQPValue, FieldTable};
use angzarr_bus_rabbitmq::{RabbitError, RabbitFeed, RabbitTransport, Settings, Ticket};
use angzarr_proto::time::SignedDuration;
use angzarr_proto::v1::{Cover, EventPage};
use futures_util::StreamExt as _;

use crate::server::{port, rabbitmqctl, time, Server, HANGS};
use crate::world::{ledger, page, sized, HANDLER, LEDGER};

/// A copy's feed.
pub struct Opened(RabbitFeed);

impl Opened {
    pub async fn taken(&self) -> (Cover, EventPage, Ticket) {
        let brought = tokio::time::timeout(HANGS, self.0.next()).await;
        match brought.expect("it never came").expect("the feed is sound") {
            Brought::Notice(Notice {
                stream,
                mut pages,
                ticket,
                ..
            }) => {
                let page = pages.pop().expect("an event");
                (stream.cover().clone(), page, ticket.expect("a ticket"))
            }
            Brought::Unreadable(unreadable) => panic!("it is whole: {:?}", unreadable.event),
        }
    }

    /// The next message, as the hub is told of it.
    async fn told(&self) -> (Cover, Vec<EventPage>, u64) {
        let brought = tokio::time::timeout(HANGS, self.0.next()).await;
        match brought.expect("it never came").expect("the feed is sound") {
            Brought::Notice(told) => (told.stream.cover().clone(), told.pages, told.head),
            Brought::Unreadable(unreadable) => panic!("it is whole: {:?}", unreadable.event),
        }
    }

    pub async fn answer(&self, ticket: Ticket, answer: Answer) {
        let answered = self.0.answer(ticket, answer).await;
        answered.expect("the feed is sound");
    }
}

/// A server, one program on it, and the handler's queue.
pub async fn made() -> (Server, RabbitTransport) {
    let server = Server::fresh();
    let transport = server.transport(server.settings()).await;
    let scope = Scope::aggregate(LEDGER);
    let queue = transport.ensure_queue(HANDLER, &scope).await;
    queue.expect("the handler's queue");
    (server, transport)
}

pub async fn opened(server: &Server, scope: &Scope) -> Opened {
    let transport = server.transport(server.settings()).await;
    Opened(transport.feed(HANDLER, scope).await.expect("opened"))
}

/// How many messages `queue` has; and of them, how many are ready, and with a copy.
async fn counts(queue: &str) -> Vec<String> {
    let columns = "name messages messages_ready messages_unacknowledged".split(' ');
    let columns: Vec<&str> = ["list_queues", "--no-table-headers"]
        .into_iter()
        .chain(columns)
        .collect();
    let queues = rabbitmqctl(&columns).await;
    let mut lines = queues.lines().map(str::split_whitespace);
    let of = lines.find_map(|mut line| (line.next()? == queue).then_some(line));
    of.into_iter().flatten().map(str::to_string).collect()
}

/// Whether `queue` comes to have no message any more, given out or not.
pub async fn emptied(queue: &str) -> bool {
    let looks = async { while counts(queue).await != ["0", "0", "0"] {} };
    tokio::time::timeout(HANGS, looks).await.is_ok()
}

/// Why: an application is given the transport as what feeds its handlers (`fed_by`), and
/// asks again by the same call when a feed has ended. While its host has no connection the
/// call fails; over the new one the handler is brought what its queue kept.
#[tokio::test]
async fn an_application_opens_a_handlers_feed_again_once_its_host_is_connected() {
    let (server, transport) = made().await;
    let scope = Scope::aggregate(LEDGER);
    let lost = server.connections_by(port()).await;
    let closed = lost.consumes.close(200, "lost".into()).await;
    closed.expect("closed");
    let closed = lost.publishes.close(200, "lost".into()).await;
    closed.expect("closed");
    transport.reconnected(lost);
    let away = transport.open(HANDLER, &scope, time()).await;
    assert!(away.is_err(), "there is no connection");
    let away = transport.publish(&ledger(1), &[page(0)]).await;
    assert!(
        away.is_err_and(|why| why.fault() == PublishFault::Away),
        "nor to publish over"
    );

    transport.reconnected(server.connections_by(port()).await);
    let feed = transport.open(HANDLER, &scope, time()).await;
    let feed = feed.map_err(|why| why.to_string()).expect("opened");
    let sent = transport.publish(&ledger(1), &[page(0)]).await;
    sent.expect("published");
    let brought = tokio::time::timeout(HANGS, feed.next()).await;
    let Ok(Ok(Brought::Notice(told))) = brought else {
        panic!("the event is brought");
    };
    assert_eq!(
        (told.stream.cover(), told.pages),
        (&ledger(1), vec![page(0)])
    );
}

/// Why: during a release an old copy opens its feed again after a new one, which reads one
/// aggregate more. The queue goes on taking that aggregate's events, or they would be brought
/// to nobody.
#[tokio::test]
async fn an_older_copy_that_opens_its_feed_takes_nothing_from_a_newer_one() {
    let (server, transport) = made().await;
    let newer = opened(&server, &Scope::of(LEDGER, &["till"])).await;
    let older = opened(&server, &Scope::aggregate(LEDGER)).await;
    drop(older);
    let till = Cover {
        aggregate: "till".to_string(),
        ..ledger(1)
    };
    let sent = transport.publish(&till, &[page(0)]).await;
    sent.expect("published");
    let (stream, event, _) = newer.taken().await;
    assert_eq!((stream, event), (till, page(0)));
}

/// Why (rulings 393, 457): the server has a limit of its own of how often a message may be
/// brought to copies that end without an answer, 20 by default. Past it the message is on the
/// handler's dead letter queue, whole and naming its event, and not dropped.
#[tokio::test]
async fn a_message_whose_every_copy_ends_is_on_the_dead_letter_queue_past_the_servers_limit() {
    let (server, transport) = made().await;
    let sent = transport.publish(&ledger(1), &[page(0)]).await;
    sent.expect("published");
    let connection = server.connection_by(port()).await;
    let operator = connection.create_channel().await.expect("a channel");
    let dead = format!("{}.{HANDLER}.dead-letters", server.exchange);
    let scope = Scope::aggregate(LEDGER);
    // The first time it is brought is none too many.
    for _ in 0..=20 {
        let feed = opened(&server, &scope).await;
        let unanswered = feed.taken().await;
        assert_eq!(unanswered.1, page(0));
        drop((feed, unanswered));
    }
    let dead_letter = async {
        loop {
            let got = operator.basic_get(dead.as_str().into(), BasicGetOptions { no_ack: true });
            if let Some(letter) = got.await.expect("the queue is there") {
                return letter;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    let letter = tokio::time::timeout(HANGS, dead_letter).await;
    let letter = letter.expect("it is there").delivery;
    let headers = letter.properties.headers().as_ref().expect("headers");
    assert!(headers.contains_key("angzarr-sequence"), "{headers:?}");
    assert!(!letter.data.is_empty());
}

/// Why: a message leaves the handler's queue only once the dead letter queue has it
/// (`at-least-once`). One that is away for that moment, here removed by an operator, costs no
/// message: it stays where it was.
#[tokio::test]
async fn a_message_brought_too_often_stays_where_no_dead_letter_queue_takes_it() {
    let (server, transport) = made().await;
    let sent = transport.publish(&ledger(1), &[page(0)]).await;
    sent.expect("published");
    let queue = format!("{}.{HANDLER}", server.exchange);
    let scope = Scope::aggregate(LEDGER);
    for ends in 0..=20 {
        let feed = opened(&server, &scope).await;
        let unanswered = feed.taken().await;
        if ends == 20 {
            rabbitmqctl(&["delete_queue", &format!("{queue}.dead-letters")]).await;
        }
        drop((feed, unanswered));
    }
    // There is one, and it is neither ready nor with a copy.
    let kept = async { while counts(&queue).await != ["1", "0", "0"] {} };
    let kept = tokio::time::timeout(HANGS, kept).await;
    kept.expect("it is kept until it is a dead letter");
}

/// Why: an operator limits a queue's length by a policy, and it is past it. A publish is
/// refused and says so. What waits is given back all the same, and is not brought again
/// before what is new: a stream with nothing wrong is reached behind more than a copy may
/// hold, though nothing more goes into the queue.
#[tokio::test]
async fn a_full_queue_refuses_a_publish_and_still_takes_back_what_waits() {
    const WAITING: u64 = 600;
    let server = Server {
        again_after: Settings::default().again_after,
        ..Server::fresh()
    };
    let transport = server.transport(server.settings()).await;
    let feed = opened(&server, &Scope::aggregate(LEDGER)).await;
    let waiting: Vec<EventPage> = (0..WAITING).map(page).collect();
    let sent = transport.publish(&ledger(1), &waiting).await;
    sent.expect("published");
    let sent = transport.publish(&ledger(2), &[page(0)]).await;
    sent.expect("published");
    let pattern = format!("^{}\\.", server.exchange);
    let limit = r#"{"max-length": 1}"#;
    rabbitmqctl(&["set_policy", &server.exchange, &pattern, limit]).await;
    let refused = async {
        // The policy takes a moment, and lets one or two past.
        for sequence in 0.. {
            let sent = transport.publish(&ledger(3), &[page(sequence)]).await;
            if let Err(why) = sent {
                return why;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        unreachable!("a sequence is always there")
    };
    let refused = tokio::time::timeout(HANGS, refused).await;
    let refused = refused.expect("it is full");
    assert!(matches!(refused, RabbitError::Full { .. }), "{refused}");
    assert_eq!(refused.fault(), PublishFault::Full);

    let again = Answer::Again(server.again_after);
    for sequence in 0..WAITING {
        let (stream, event, ticket) = feed.taken().await;
        assert_eq!((stream, event), (ledger(1), page(sequence)));
        feed.answer(ticket, again).await;
    }
    assert_eq!(feed.taken().await.0, ledger(2));
}

/// Why (review, 5): the server takes no name of more than 255 bytes, nor one with a zero in
/// it, and the client panics at the first. The name of an aggregate comes from outside this
/// crate: an event of such a one fails alone.
#[tokio::test]
async fn a_name_that_the_server_does_not_take_fails_and_names_itself() {
    let (server, transport) = made().await;
    for name in ["a".repeat(256), "a\0".to_string()] {
        let stream = Cover {
            aggregate: name.clone(),
            ..ledger(1)
        };
        let bad = Err(RabbitError::BadName { name: name.clone() });
        assert_eq!(transport.publish(&stream, &[page(0)]).await, bad);
        let scope = Scope::aggregate(&name);
        assert_eq!(transport.ensure_queue("other", &scope).await, bad);
        let bad = |error| matches!(error, Err(RabbitError::BadName { .. }));
        let scope = Scope::aggregate(LEDGER);
        assert!(bad(transport.ensure_queue(&name, &scope).await));
        let settings = Settings {
            exchange: name,
            ..server.settings()
        };
        let other = server.transport(settings).await;
        assert!(bad(other.publish(&ledger(1), &[page(0)]).await));
    }
    let sent = transport.publish(&ledger(1), &[page(0)]).await;
    sent.expect("the next is published");
}

/// Why: the server lengthens the delay with each copy that ended with the message, up to a
/// maximum, which an operator's policy may put higher. The queue's own holds, or a stream
/// that a crash or two has met would wait for many times the hub's pause.
#[tokio::test]
async fn a_message_that_copies_ended_with_waits_no_longer_than_any_other() {
    const ENDED: u32 = 8;
    let (server, transport) = made().await;
    let pattern = format!("^{}\\.", server.exchange);
    let higher = r#"{"delayed-retry-max": 60000}"#;
    rabbitmqctl(&["set_policy", &server.exchange, &pattern, higher]).await;
    let sent = transport.publish(&ledger(1), &[page(0)]).await;
    sent.expect("published");
    let scope = Scope::aggregate(LEDGER);
    for _ in 0..ENDED {
        let feed = opened(&server, &scope).await;
        let unanswered = feed.taken().await;
        drop((feed, unanswered));
    }
    let feed = opened(&server, &scope).await;
    let (_, _, ticket) = feed.taken().await;
    let asked = Instant::now();
    let again = Answer::Again(server.again_after);
    feed.answer(ticket, again).await;
    let (_, _, ticket) = feed.taken().await;
    let waited = asked.elapsed();
    let most = server.again_after.unsigned_abs() * ENDED / 2;
    assert!(waited < most, "{waited:?}");
    feed.answer(ticket, Answer::Done).await;
}

/// Why: a host that changes the delay finds its queue made with the old one. It is told so,
/// and does not run with a delay that it does not know.
#[tokio::test]
async fn a_queue_that_is_there_with_another_delay_is_refused() {
    let (server, _) = made().await;
    let settings = Settings {
        again_after: SignedDuration::from_secs(9),
        ..server.settings()
    };
    let other = server.transport(settings).await;
    let opened = other.feed(HANDLER, &Scope::aggregate(LEDGER)).await;
    let refused = opened.err().expect("refused");
    assert!(matches!(refused, RabbitError::Topology { .. }), "{refused}");
}

/// Why (the limit of a message is the server's, 16 MiB by default): an event just under it
/// goes there and back whole, and again when it is asked for again; one over it is told of
/// without its content, for refused it would hold up its stream for ever.
#[tokio::test]
async fn an_event_near_the_servers_limit_is_brought_whole_and_a_larger_one_is_announced() {
    const LIMIT: usize = 16 * 1024 * 1024;
    let (server, transport) = made().await;
    let feed = opened(&server, &Scope::aggregate(LEDGER)).await;
    // The page's own bytes beside the event's.
    let large = sized(0, LIMIT - 100);
    let sent = transport
        .publish(&ledger(1), std::slice::from_ref(&large))
        .await;
    sent.expect("published");
    for answer in [Answer::Again(SignedDuration::ZERO), Answer::Done] {
        let (_, event, ticket) = feed.taken().await;
        assert!(event == large, "not as it was");
        feed.answer(ticket, answer).await;
    }
    let sent = transport.publish(&ledger(1), &[sized(1, LIMIT)]).await;
    sent.expect("announced");
    let (stream, pages, head) = feed.told().await;
    assert_eq!((stream, pages, head), (ledger(1), vec![], 2));
}

/// Why: a server whose limit is lower than the host said closes the channel at a message
/// that is over it. That fails this one, and the next is published all the same.
#[tokio::test]
async fn a_message_that_the_server_finds_too_large_fails_alone() {
    let (server, _) = made().await;
    let settings = Settings {
        max_message: usize::MAX,
        ..server.settings()
    };
    let transport = server.transport(settings).await;
    let sent = transport
        .publish(&ledger(1), &[sized(0, 17 * 1024 * 1024)])
        .await;
    let refused = sent.expect_err("too large");
    assert!(matches!(refused, RabbitError::Publish { .. }), "{refused}");
    assert_eq!(refused.fault(), PublishFault::Refused);
    let sent = transport.publish(&ledger(1), &[page(1)]).await;
    sent.expect("the next is published");
}

/// Why: where the exchange is gone, no event of any stream can be sent. Counted as a refusal of
/// this one, each save would have all that waits sent again. It is as if the server were away,
/// until somebody makes the exchange again.
#[tokio::test]
async fn a_server_without_the_exchange_is_away() {
    let (server, transport) = made().await;
    let connection = server.connection_by(port()).await;
    let channel = connection.create_channel().await.expect("a channel");
    let removed = channel.exchange_delete(server.exchange.as_str().into(), Default::default());
    removed.await.expect("removed");
    let sent = transport.publish(&ledger(1), &[page(0)]).await;
    let failed = sent.expect_err("there is no exchange");
    assert!(matches!(failed, RabbitError::Unreached { .. }), "{failed}");
    assert_eq!(failed.fault(), PublishFault::Away);
    transport.ensure_exchange().await.expect("made again");
    let sent = transport.publish(&ledger(1), &[page(0)]).await;
    sent.expect("published");
}

/// Why (ruling 607): by default the server takes a message back from a consumer that has not
/// answered it in 30 minutes, and gives it to another copy. What waits here for its turn may
/// take longer. The feed asks for longer: another consumer meets the server's limit, which
/// is made short here, and the feed that was brought its message before it does not.
#[tokio::test]
async fn a_message_is_its_copys_past_the_servers_own_limit() {
    let short = "application:set_env(rabbit, consumer_timeout, 1000).";
    rabbitmqctl(&["eval", short]).await;
    let (server, transport) = made().await;
    let feed = opened(&server, &Scope::aggregate(LEDGER)).await;
    let sent = transport.publish(&ledger(1), &[page(0)]).await;
    sent.expect("published");
    let (_, event, held) = feed.taken().await;
    assert_eq!(event, page(0));

    let connection = server.connection_by(port()).await;
    let channel = connection.create_channel().await.expect("a channel");
    let name = format!("{}.other", server.exchange);
    let mut properties = FieldTable::default();
    properties.insert(
        "x-queue-type".into(),
        AMQPValue::LongString("quorum".into()),
    );
    let durable = QueueDeclareOptions::durable();
    let declared = channel.queue_declare(name.as_str().into(), durable, properties);
    declared.await.expect("a queue");
    let (options, none) = (Default::default(), FieldTable::default());
    let other = channel.basic_consume(name.as_str().into(), "".into(), options, none);
    let mut other = other.await.expect("a consumer");
    let (options, body) = (Default::default(), b"held");
    let sent = channel.basic_publish(
        "".into(),
        name.as_str().into(),
        options,
        body,
        Default::default(),
    );
    sent.await.expect("sent").await.expect("published");
    let _unanswered = other.next().await.expect("brought").expect("sound");
    let ended = tokio::time::timeout(HANGS, other.next()).await;
    assert!(!matches!(ended, Ok(Some(Ok(_)))), "{ended:?}");
    assert!(ended.is_ok(), "the server's limit did not hold");

    let sent = transport.publish(&ledger(1), &[page(1)]).await;
    sent.expect("published");
    let (_, event, ticket) = feed.taken().await;
    assert_eq!(event, page(1), "it was taken back");
    for ticket in [held, ticket] {
        feed.answer(ticket, Answer::Done).await;
    }
    assert!(emptied(&format!("{}.{HANDLER}", server.exchange)).await);
}
