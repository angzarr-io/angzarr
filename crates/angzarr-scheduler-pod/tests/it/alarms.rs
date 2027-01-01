//! Alarms on a clock that nothing but the test moves.

use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::{SignedDuration, Time as _, TimeLimit};

use crate::clock::Clock;
use crate::door::Lets;
use crate::pod::{
    Place, both_stand_at, database, listed, lists, recorded, schemas, through_a_pooler, unwritten,
};
use crate::program::{Lines, until};
use crate::shop::{Shop, payment};

/// What is left of a wait that a test looks for: no pause of anything else is as long.
const LAST: Duration = Duration::from_millis(7531);

/// Time passes, some ten seconds at a time and never while a step is under way, until `seen`
/// sees that it was enough.
async fn passes(time: &Clock, what: &str, seen: impl AsyncFnMut() -> bool) {
    pass([time], what, seen).await;
}

/// The same on each of `times`.
async fn pass<const N: usize>(times: [&Clock; N], what: &str, mut seen: impl AsyncFnMut() -> bool) {
    until(what, async || {
        if seen().await {
            return Some(());
        }
        times.iter().for_each(|time| time.passes_between_steps());
        None
    })
    .await;
    let had = times.iter().all(|time| time.had_a_step());
    assert!(had, "a step is known by another limit");
}

/// Why (760): the whole way round between pods. A policy elsewhere sets the alarm, and
/// the order elsewhere is told, but not before its instant; the scheduler's own word of
/// it is kept with what is its own.
#[tokio::test(flavor = "multi_thread")]
async fn an_order_nobody_pays_is_cancelled_at_its_instant() {
    let database = database().await;
    let place = Place::on(&database);
    let shop = Shop::with_alarms_at(place.at).await;
    let time = Arc::new(Clock::default());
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
    let time = Arc::new(Clock::default());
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

/// Why (866): the scheduler has a table beside its store's. Were either looked for in
/// another schema behind a pooler, an alarm would be lost, or be another component's.
#[tokio::test(flavor = "multi_thread")]
async fn an_alarm_goes_off_through_a_pooler_from_the_schedulers_own_schema() {
    let place = through_a_pooler().await;
    let shop = Shop::with_alarms_at(place.at).await;
    let time = Arc::new(Clock::default());
    let _pod = place.on_time(&shop, time.clone()).await;
    place
        .sets("one", time.now() + Duration::from_secs(60))
        .await;
    passes(&time, "the payment is told", async || {
        !shop.events("payment").await.is_empty()
    })
    .await;
    assert_eq!(schemas(&place).await, ["agg-scheduler"]);
}

/// Why (760): two copies run for a moment as a node is drained. Both find an alarm due, and
/// the payment is told once; and an alarm that is on the list by the time that its copy is
/// killed goes off through the other, although no broker told that one.
#[tokio::test(flavor = "multi_thread")]
async fn two_copies_tell_of_an_alarm_once_and_either_stands_in_for_the_other() {
    let database = database().await;
    let [old, new] = [Place::on(&database), Place::on(&database)];
    let shop = Shop::with_alarms_at(old.at).await;
    let time = Arc::new(Clock::default());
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

/// Why (788): an alarm went off through the one copy, which was killed before the payment was
/// told. No clock finds that alarm due again, its stream is quiet, and no broker has it. The
/// other copy has long looked at what waited as it started, and must look again: nobody
/// starts another.
#[tokio::test(flavor = "multi_thread")]
async fn an_alarm_that_went_off_in_a_copy_that_is_gone_is_told_of_by_the_one_that_stands() {
    let database = database().await;
    let [old, new] = [(); 2].map(|()| Place::on(&database));
    let shop = Shop::with_alarms_at(new.at).await;
    let time = Arc::new(Clock::default());
    let _stands = new.that_has_looked(&shop, time.clone()).await;
    let ends = old.on_time(&shop, time.clone()).await;
    shop.door.lets(Lets::Nothing);
    old.sets("one", time.now()).await;
    until("it goes off", async || {
        (new.records("payment").await == ["AlarmArmed", "AlarmFired"]).then_some(())
    })
    .await;
    lists(&database, 0).await;
    ends.killed();
    shop.is_told(0).await;

    shop.door.lets(Lets::All);
    passes(&time, "the payment is told", async || {
        !shop.events("payment").await.is_empty()
    })
    .await;
    // Its own events come in order, so by the second alarm all of the first is over.
    new.sets("two", time.now()).await;
    shop.is_told(2).await;
}

/// Why (788): whoever set the alarm was answered, so it is set, whatever becomes of the copy
/// that answered. Here that one can do nothing more: the list is not written before it is
/// gone. The alarm must be on the list of the one that stands, and ring at its instant.
#[tokio::test(flavor = "multi_thread")]
async fn an_alarm_whose_copy_was_killed_as_it_answered_rings_at_its_instant() {
    let database = database().await;
    let [old, new] = [(); 2].map(|()| Place::on(&database));
    let shop = Shop::with_alarms_at(new.at).await;
    let time = Arc::new(Clock::default());
    let _stands = new.that_has_looked(&shop, time.clone()).await;
    let ends = old.on_time(&shop, time.clone()).await;
    let list = unwritten(&database, "projector-scheduler-list").await;
    // Further off than time gets before the list has it, however slowly the copy gets its turns.
    let instant = time.now() + Duration::from_secs(24 * 60 * 60);
    old.sets("one", instant).await;
    until("the list is to have it", async || {
        (list.waiting().await == 1).then_some(())
    })
    .await;
    ends.killed();
    list.without_those_who_wait().await;
    lists(&database, 0).await;

    passes(&time, "it is on the list", async || {
        listed(&database).await == 1
    })
    .await;
    let left = instant.duration_since(time.now()) - SignedDuration::from_secs(60);
    time.pass(TimeLimit::from(left).into());
    shop.is_told(0).await;
    passes(&time, "the payment is told", async || {
        !shop.events("payment").await.is_empty()
    })
    .await;
    assert!(time.now() >= instant, "too early");
    assert_eq!(new.records("payment").await, ["AlarmArmed", "AlarmFired"]);
}

/// Why (788): an alarm goes off in one copy, and the look of the other finds it before the
/// first has saved that the payment was told. So both tell the payment, and both come to save
/// the same: Delivery, and the list that the alarm is taken off. The payment counts one, one
/// save of each two lands, and neither copy tries again.
#[tokio::test(flavor = "multi_thread")]
async fn two_copies_that_come_to_save_one_position_tell_of_the_alarm_once() {
    let database = database().await;
    let [old, new] = [(); 2].map(|()| Place::on(&database));
    let shop = Shop::with_alarms_at(new.at).await;
    // Each has a clock, so that the first stands still at its save, and does nothing twice.
    let times = [(); 2].map(|()| Arc::new(Clock::default()));
    let _both = [
        new.that_has_looked(&shop, times[1].clone()).await,
        old.on_time(&shop, times[0].clone()).await,
    ];
    let minute = Duration::from_secs(60);
    old.sets("one", times[0].now() + minute).await;
    // Else a save of the first event would be counted below as one of the second.
    until("both have saved the first", async || {
        both_stand_at(&database, 1).await.then_some(())
    })
    .await;
    let positions = unwritten(&database, "positions").await;
    let first = "the first comes to save both";
    passes(&times[0], first, async || positions.waiting().await == 2).await;
    shop.is_told(1).await;
    let other = "the other comes to save them too";
    passes(&times[1], other, async || positions.waiting().await == 4).await;
    positions.written().await;

    // A save that waited here for longer than the database lets it is tried again later.
    let saved = "both have saved the second";
    let both = times.each_ref().map(|time| &**time);
    pass(both, saved, async || both_stand_at(&database, 2).await).await;
    new.sets("two", times[0].now()).await;
    for time in &times {
        let later = time.now() + 10 * minute;
        passes(time, "minutes are over", async || time.now() > later).await;
    }
    shop.is_told(2).await;
    lists(&database, 0).await;
}

/// Why (788): a node stands still for a minute, and its pod with it, in the middle of telling
/// the payment. That copy is not gone: it goes on as if nothing had been, with what the other
/// did long ago in its hand. Nothing may be told twice, nor be on the list again.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_that_stood_still_for_a_minute_does_nothing_twice() {
    let database = database().await;
    let [old, new] = [(); 2].map(|()| Place::on(&database));
    let shop = Shop::with_alarms_at(new.at).await;
    let time = Arc::new(Clock::default());
    let _stands = new.that_has_looked(&shop, time.clone()).await;
    let still = old.program(&shop, &Lines::default()).await;
    shop.door.lets(Lets::NoAnswer);
    old.sets("one", time.now()).await;
    shop.is_told(1).await;
    lists(&database, 0).await;
    still.signalled(libc::SIGSTOP);

    let before = shop.door.came();
    shop.door.lets(Lets::All);
    let minute = time.now() + Duration::from_secs(60);
    passes(&time, "the other tells it as well", async || {
        time.now() > minute && shop.door.came() > before
    })
    .await;
    new.sets("two", time.now()).await;
    passes(&time, "the second is told of", async || {
        shop.events("payment").await.len() > 1
    })
    .await;
    still.signalled(libc::SIGCONT);
    old.sets("three", time.now()).await;
    shop.is_told(3).await;
    // The copy that stood still may have put back what it had in its hand: a clock takes it
    // away again, a pause later.
    passes(&time, "nothing is on the list", async || {
        listed(&database).await == 0
    })
    .await;
    let each = ["AlarmArmed", "AlarmFired"];
    assert_eq!(new.records("payment").await, [each; 3].concat());
    let ended = still.terminated().await;
    assert!(ended.success(), "{ended}");
    shop.is_told(3).await;
}

/// Why (788): a release that lets the new copy stand before the old one ends. The payments are
/// away all the while, so the old copy leaves every alarm that went off in it, more than a
/// look has room for. Of 400 not one may be lost, nor told of twice.
#[tokio::test(flavor = "multi_thread")]
async fn a_rolling_release_loses_no_alarm_and_tells_of_none_twice() {
    const MANY: u16 = 400;
    let database = database().await;
    let [old, new] = [(); 2].map(|()| Place::on(&database));
    let shop = Shop::with_alarms_at(new.at).await;
    // Its clock stands still, so each of them goes off in the old one.
    let time = Arc::new(Clock::default());
    let _stands = new.that_has_looked(&shop, time.clone()).await;
    let ends = old.program(&shop, &Lines::default()).await;
    shop.door.lets(Lets::Nothing);
    for n in 0..MANY {
        old.sets_for(payment(n), "one", time.now()).await;
    }
    until("all go off", async || {
        (recorded(&database).await == 2 * i64::from(MANY)).then_some(())
    })
    .await;
    lists(&database, 0).await;
    assert!(ends.terminated().await.success());

    shop.door.lets(Lets::All);
    let told = async || shop.told_each(MANY).await.iter().sum::<usize>();
    let all = usize::from(MANY);
    passes(&time, "each payment is told", async || told().await >= all).await;
    let later = time.now() + Duration::from_secs(10 * 60);
    passes(&time, "minutes are over", async || time.now() > later).await;
    assert_eq!(shop.told_each(MANY).await, vec![1; all]);
}
