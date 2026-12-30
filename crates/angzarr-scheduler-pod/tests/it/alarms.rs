//! Alarms on a clock that nothing but the test moves.

use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::Time as _;
use angzarr_embedded::angzarr_ports::manual_time::ManualTime;

use crate::door::Lets;
use crate::pod::{Place, database, lists};
use crate::program::until;
use crate::shop::Shop;

/// What is left of a wait that a test looks for: no pause of anything else is as long.
const LAST: Duration = Duration::from_millis(7531);

/// Time passes, ten seconds at a time, until `seen` sees that it was enough.
async fn passes(time: &ManualTime, what: &str, mut seen: impl AsyncFnMut() -> bool) {
    until(what, async || {
        if seen().await {
            return Some(());
        }
        time.pass(Duration::from_secs(10));
        None
    })
    .await;
}

/// Why (760): the whole way round between pods. A policy elsewhere sets the alarm, and
/// the order elsewhere is told, but not before its instant; the scheduler's own word of
/// it is kept with what is its own.
#[tokio::test(flavor = "multi_thread")]
async fn an_order_nobody_pays_is_cancelled_at_its_instant() {
    let database = database().await;
    let place = Place::on(&database);
    let shop = Shop::with_alarms_at(place.at).await;
    let time = Arc::new(ManualTime::default());
    let _pod = place.on_time(&shop, time.clone()).await;
    let quarter = Duration::from_secs(15 * 60);
    shop.is_to_pay_by(time.now() + quarter).await;
    // On the list, and so at rest: what is under way as time is moved is out of time, and
    // tried again after a pause.
    lists(&database, 1).await;
    assert_eq!(place.records("order").await, ["AlarmArmed"]);

    time.pass(quarter - LAST);
    // Has the clock look at once: it may have been at a look as time was moved, and would
    // wait from there, for a time that nobody moves.
    place.sets("later", time.now() + 4 * quarter).await;
    until("the clock has looked", async || {
        time.asked().contains(&LAST).then_some(())
    })
    .await;
    assert_eq!(place.records("order").await, ["AlarmArmed"], "too early");
    assert_eq!(shop.events("order").await, ["OrderPlaced"]);

    time.pass(LAST);
    passes(&time, "the order is cancelled", async || {
        shop.events("order").await == ["OrderPlaced", "OrderCancelled"]
    })
    .await;
    assert_eq!(place.records("order").await, ["AlarmArmed", "AlarmFired"]);
}

/// Why (760): the pod of an aggregate is away for minutes at every release of a node. An
/// alarm that goes off meanwhile waits for it, is told of once it is back, and once.
#[tokio::test(flavor = "multi_thread")]
async fn an_alarm_waits_for_an_aggregate_that_is_away() {
    let place = Place::on(&database().await);
    let shop = Shop::with_alarms_at(place.at).await;
    let time = Arc::new(ManualTime::default());
    let _pod = place.on_time(&shop, time.clone()).await;
    shop.door.lets(Lets::Nothing);
    place.sets("one", time.now()).await;
    let minutes = time.now() + Duration::from_secs(10 * 60);
    passes(&time, "minutes are over", async || time.now() > minutes).await;
    assert_eq!(place.records("payment").await, ["AlarmArmed", "AlarmFired"]);
    shop.is_told(0).await;

    shop.door.lets(Lets::All);
    passes(&time, "the payment is told", async || {
        !shop.events("payment").await.is_empty()
    })
    .await;
    // Its own events come in order, so by the second alarm all of the first is over.
    place.sets("two", time.now()).await;
    shop.is_told(2).await;
}

/// Why (760): two copies run for a moment as a node is drained. Both find an alarm due, and
/// the payment is told once; and an alarm that is on the list by the time that its copy is
/// killed goes off through the other, although no broker told that one.
#[tokio::test(flavor = "multi_thread")]
async fn two_copies_tell_of_an_alarm_once_and_either_stands_in_for_the_other() {
    let database = database().await;
    let [old, new] = [Place::on(&database), Place::on(&database)];
    let shop = Shop::with_alarms_at(old.at).await;
    let time = Arc::new(ManualTime::default());
    let old_pod = old.on_time(&shop, time.clone()).await;
    let _stays = new.on_time(&shop, time.clone()).await;
    let minute = Duration::from_secs(60);
    old.sets("one", time.now() + 2 * minute).await;
    passes(&time, "the first is told of", async || {
        !shop.events("payment").await.is_empty()
    })
    .await;
    lists(&database, 0).await;
    let both = ["AlarmArmed", "AlarmFired"];
    assert_eq!(new.records("payment").await, both);

    let instant = time.now() + minute;
    old.sets("two", instant).await;
    lists(&database, 1).await;
    old_pod.killed();
    passes(&time, "the second is told of", async || {
        shop.events("payment").await.len() > 1
    })
    .await;
    assert!(time.now() >= instant, "too early");
    assert_eq!(new.records("payment").await, [both, both].concat());
    new.sets("three", time.now()).await;
    shop.is_told(3).await;
}

/// Why: the limit of two copies, as the scheduler's page states it, and the reason for the
/// order of the chart's release. An alarm goes off through the one copy, which ends before
/// the payment is told. The other looked before that at what waited, and looks no more:
/// it has all of its own work done, minutes pass, and the payment has heard nothing. The
/// next start tells it.
#[tokio::test(flavor = "multi_thread")]
async fn what_a_copy_leaves_waits_for_a_start_though_another_copy_stands() {
    let database = database().await;
    let [old, new, next] = [(); 3].map(|()| Place::on(&database));
    let shop = Shop::with_alarms_at(new.at).await;
    let time = Arc::new(ManualTime::default());
    let ends = old.on_time(&shop, time.clone()).await;
    let _stands = new.on_time(&shop, time.clone()).await;
    shop.door.lets(Lets::Nothing);
    old.sets("one", time.now()).await;
    until("it goes off", async || {
        (new.records("payment").await == ["AlarmArmed", "AlarmFired"]).then_some(())
    })
    .await;
    lists(&database, 0).await;
    ends.killed();

    shop.door.lets(Lets::All);
    shop.is_to_pay_by(time.now()).await;
    passes(&time, "the order is cancelled", async || {
        shop.events("order").await == ["OrderPlaced", "OrderCancelled"]
    })
    .await;
    let minutes = time.now() + Duration::from_secs(10 * 60);
    passes(&time, "minutes are over", async || time.now() > minutes).await;
    shop.is_told(0).await;

    let _next = next.on_time(&shop, time.clone()).await;
    shop.is_told(1).await;
}
