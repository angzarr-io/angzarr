//! The program itself, on the computer's clock: killed between two steps, and as an
//! operator starts and stops it. An alarm here is for an instant long past, so it goes off
//! as soon as it is set.

use std::process::Command;

use angzarr_embedded::Timestamp;

use crate::door::Lets;
use crate::pod::{POD, Place, database};
use crate::program::{Lines, Program, until};
use crate::server;
use crate::shop::Shop;

const LONG_AGO: Timestamp = Timestamp::constant(900, 0);

/// Why (760): a crash after the payment has recorded the alarm and before the scheduler
/// hears so. The next start cannot know, and tells it again; the payment, which counts what
/// it is told, must count one.
#[tokio::test(flavor = "multi_thread")]
async fn a_crash_between_telling_and_noting_tells_once() {
    let place = Place::on(&database().await);
    let shop = Shop::with_alarms_at(place.at).await;
    shop.door.lets(Lets::NoAnswer);
    let lines = Lines::default();
    let pod = place.program(&shop, &lines).await;
    place.sets("one", LONG_AGO).await;
    shop.is_told(1).await;
    drop(pod);

    let before = shop.door.came();
    shop.door.lets(Lets::All);
    let pod = place.program(&shop, &lines).await;
    until("it is told again", async || {
        (shop.door.came() > before).then_some(())
    })
    .await;
    // Its own events come in order, so by the second alarm all of the first is over.
    place.sets("two", LONG_AGO).await;
    shop.is_told(2).await;
    assert!(pod.terminated().await.success());
}

/// Why (760): a crash after the scheduler has recorded that the alarm went off and before
/// anyone is told. No clock finds it due any more, so the next start alone can tell of it.
#[tokio::test(flavor = "multi_thread")]
async fn a_crash_between_firing_and_telling_tells_at_the_next_start() {
    let place = Place::on(&database().await);
    let shop = Shop::with_alarms_at(place.at).await;
    shop.door.lets(Lets::Nothing);
    let lines = Lines::default();
    let pod = place.program(&shop, &lines).await;
    place.sets("one", LONG_AGO).await;
    until("it goes off", async || {
        (place.records("payment").await == ["AlarmArmed", "AlarmFired"]).then_some(())
    })
    .await;
    drop(pod);
    shop.is_told(0).await;

    shop.door.lets(Lets::All);
    let mut pod = place.program(&shop, &lines).await;
    shop.is_told(1).await;
    assert!(pod.runs());
}

/// Why: an operator who forgets the update of the database is told what to do, by the
/// name of the program that he started.
#[tokio::test(flavor = "multi_thread")]
async fn a_database_without_its_tables_ends_the_program_with_what_to_do() {
    let mut command = Command::new(POD);
    let place = Place::on(&server::database().await);
    let lines = Lines::default();
    let mut pod = Program::started(command.envs(place.told()), &lines);
    assert!(!pod.ended().await.success());
    until("it says why", async || {
        let said = lines.all();
        let said = said
            .iter()
            .find(|line| line.starts_with("angzarr-scheduler-pod: "));
        said.map(|said| assert!(said.contains("`angzarr-scheduler-pod migrate`"), "{said}"))
    })
    .await;
}
