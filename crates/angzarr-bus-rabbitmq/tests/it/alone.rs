//! The server killed and started again, or short of memory. The recipe runs these after all
//! others and one at a time: every test is on the same server.

use std::time::Duration;

use angzarr_bus::event_hub::Answer;
use angzarr_bus::{Publish as _, Scope};
use angzarr_bus_rabbitmq::{RabbitError, Settings};
use angzarr_proto::time::SignedDuration;

use crate::queue::{emptied, made, opened};
use crate::server::{container, engine, rabbitmqctl, HANGS};
use crate::world::{ledger, page, World, HANDLER, LEDGER};

/// Why (BUS-AWAY-001): the server is killed while two copies work, some messages wait for
/// their time and events are being published. What it confirmed it still has, delayed
/// messages among them; the copies and the publisher go on over new connections; and every
/// event is saved once and in order.
#[tokio::test(flavor = "multi_thread")]
async fn a_server_killed_in_the_middle_of_the_work_loses_nothing_that_it_confirmed() {
    const STREAMS: u8 = 10;
    const FAILS: u8 = 1;
    let mut world = World::new().await;
    world.works = Duration::from_millis(5);
    world.fails(FAILS);
    let _copies = [world.copy().await, world.copy().await];
    for root in 1..=STREAMS {
        world.write(root, 40).await;
    }
    let failed =
        |seen: &crate::world::Seen| seen.by(0) + seen.by(1) > 50 && !seen.failed.is_empty();
    world.until("it is under way", failed).await;

    let server = container();
    engine(&["kill", "--signal", "KILL", &server]).await;
    let restarted = async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        engine(&["start", &server]).await;
    };
    let written = async {
        for root in 1..=STREAMS {
            world.write_through(root, 10).await;
        }
    };
    tokio::join!(restarted, written);
    world.mended(FAILS);

    let all = |seen: &crate::world::Seen| (1..=STREAMS).all(|root| seen.handled(root) >= 50);
    let seen = world.until("every event", all).await;
    for root in 1..=STREAMS {
        assert_eq!(seen.events(root), (0..50).collect::<Vec<_>>(), "{root}");
    }
}

/// Why: a server that is short of memory or disk reads no more from a connection that
/// publishes. A publish then fails in time instead of hanging, and the answers, over a
/// connection of their own, still arrive: what is handled is removed, which is what gives the
/// server room again.
#[tokio::test]
async fn a_server_short_of_memory_takes_answers_and_no_events_until_it_has_room() {
    let (server, publisher) = made().await;
    let feed = opened(&server, &Scope::aggregate(LEDGER)).await;
    let pages = [page(0), page(1)];
    let sent = publisher.publish(&ledger(1), &pages).await;
    sent.expect("published");
    let held = [feed.taken().await.2, feed.taken().await.2];
    let settings = Settings {
        answer_within: SignedDuration::from_secs(2),
        ..server.settings()
    };
    let hasty = server.transport(settings).await;

    rabbitmqctl(&["set_vm_memory_high_watermark", "0"]).await;
    let sent = hasty.publish(&ledger(1), &[page(2)]).await;
    for ticket in held {
        feed.answer(ticket, Answer::Done).await;
    }
    let removed = emptied(&format!("{}.{HANDLER}", server.exchange)).await;
    rabbitmqctl(&["set_vm_memory_high_watermark", "0.6"]).await;

    let refused = sent.expect_err("it takes no events");
    assert!(
        matches!(refused, RabbitError::Unanswered { .. }),
        "{refused}"
    );
    assert!(removed, "the answers did not arrive");
    let again = async { while hasty.publish(&ledger(1), &[page(2)]).await.is_err() {} };
    let again = tokio::time::timeout(HANGS, again).await;
    again.expect("it takes events again");
    assert_eq!(feed.taken().await.1, page(2));
}
