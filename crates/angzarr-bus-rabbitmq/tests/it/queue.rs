//! What a handler's queue is on the server: who takes from it, what it takes in, where a
//! message goes that is brought too often, and what is too large for it.

use std::sync::Arc;
use std::time::{Duration, Instant};

use angzarr_bus::event_hub::{Answer, Brought, Feed as _, Notice};
use angzarr_bus::{Publish as _, Scope};
use angzarr_bus_rabbitmq::lapin::options::{BasicGetOptions, QueueDeclareOptions};
use angzarr_bus_rabbitmq::lapin::types::{AMQPValue, FieldTable};
use angzarr_bus_rabbitmq::{RabbitError, RabbitFeed, RabbitTransport, Settings, Ticket};
use angzarr_proto::time::SignedDuration;
use angzarr_proto::v1::{Cover, EventPage};
use futures_util::StreamExt as _;
use tokio::task::JoinSet;

use crate::server::{port, rabbitmqctl, Server, HANGS};
use crate::world::{ledger, page, sized, HANDLER, LEDGER};

/// A copy's feed, kept for as long as it is there, as an attachment keeps it.
pub struct Opened {
    feed: Arc<RabbitFeed>,
    _kept: JoinSet<()>,
}

impl Opened {
    pub async fn taken(&self) -> (Cover, EventPage, Ticket) {
        let brought = tokio::time::timeout(HANGS, self.feed.next()).await;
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

    pub async fn answer(&self, ticket: Ticket, answer: Answer) {
        let answered = self.feed.answer(ticket, answer).await;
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
    let feed = transport.feed(HANDLER, scope).await.expect("opened");
    let feed = Arc::new(feed);
    let mut kept = JoinSet::new();
    let keeps = Arc::clone(&feed);
    kept.spawn(async move { drop(keeps.keep().await) });
    Opened { feed, _kept: kept }
}

/// Whether `queue` comes to have no message any more, given out or not.
pub async fn emptied(queue: &str) -> bool {
    let looks = async {
        loop {
            let messages = rabbitmqctl(&["list_queues", "--no-table-headers", "name", "messages"]);
            let messages = messages.await;
            let mut lines = messages.lines().map(str::split_whitespace);
            let of = lines.find_map(|mut line| (line.next()? == queue).then(|| line.next())?);
            if of == Some("0") {
                return;
            }
        }
    };
    tokio::time::timeout(HANGS, looks).await.is_ok()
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

/// Why: an operator limits a queue's length by a policy, and it is full. A publish is then
/// refused and says so. A message that is asked for again cannot be put at the queue's end
/// either: it is held until its time and given back as it is, not lost and not brought at once.
#[tokio::test]
async fn a_full_queue_refuses_a_publish_and_loses_no_message_that_is_asked_for_again() {
    let (server, transport) = made().await;
    let feed = opened(&server, &Scope::aggregate(LEDGER)).await;
    let sent = transport.publish(&ledger(1), &[page(0)]).await;
    sent.expect("published");
    let (_, event, ticket) = feed.taken().await;
    assert_eq!(event, page(0));
    let pattern = format!("^{}\\.", server.exchange);
    let limit = r#"{"max-length": 0}"#;
    rabbitmqctl(&["set_policy", &server.exchange, &pattern, limit]).await;
    let refused = async {
        // The policy takes a moment, and lets one or two past.
        for sequence in 1.. {
            let sent = transport.publish(&ledger(2), &[page(sequence)]).await;
            if let Err(why) = sent {
                return why;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        unreachable!("a sequence is always there")
    };
    let refused = tokio::time::timeout(HANGS, refused).await;
    let refused = refused.expect("it is full");
    assert!(matches!(refused, RabbitError::Refused { .. }), "{refused}");

    let asked = Instant::now();
    let again = Answer::Again(SignedDuration::from_secs(1));
    feed.answer(ticket, again).await;
    loop {
        let (stream, event, ticket) = feed.taken().await;
        if stream == ledger(1) {
            assert_eq!(event, page(0));
            assert!(asked.elapsed() >= Duration::from_secs(1));
            break;
        }
        feed.answer(ticket, Answer::Done).await;
    }
}

/// Why (the limit of a message is the server's, 16 MiB by default): an event just under it
/// goes there and back whole, and again when it is asked for again; one over it is refused
/// before it is sent.
#[tokio::test]
async fn an_event_near_the_servers_limit_is_brought_whole_and_a_larger_one_is_not_sent() {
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
    let refused = sent.expect_err("too large");
    assert!(matches!(refused, RabbitError::TooLarge { sequence: 1, .. }));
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
    let sent = transport.publish(&ledger(1), &[page(1)]).await;
    sent.expect("the next is published");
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
