//! A handler that fails on an event is tried a few times, and then the event
//! waits with its stream, for that handler alone, until something has the
//! stream looked at again: nothing tries it by itself.
//!
//! The clock is tokio's, stopped: a wait of an hour is one in which whatever
//! would try again by itself has tried many times over.

use super::direct_tests::{
    closes, does, message, notes, noting, three, Desk, Does, Fails, Live, Message, Rule, World,
    GONE, HOUR, POLICY,
};
use crate::angzarr_router::error::{Code, CodedError};
use crate::angzarr_router::Deadline;
use crate::toys::cover;
use crate::{Registry, Remote, StoreError};
use angzarr_bus::Outcome;
use angzarr_ports::faulty::Fault;
use angzarr_ports::{BoxFuture, Cause};
use angzarr_proto::unreachable;
use angzarr_proto_transport_distributed::v1 as distributed;
use angzarr_proto_transport_distributed::v1::replay_dead_letters_request::Which;
use angzarr_proto_transport_distributed::v1::{
    command_result, Accepted, CatchUpOutcome, CommandHandlerCoordinatorService, CommandResult,
};

const UNHANDLED: &str = "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR";
const UNAVAILABLE: &str = "ANGZARR_REASON_HANDLER_UNAVAILABLE";
/// A failure that may pass, as its logic says.
const AWAY: Fails = Fails::With(Code::Unavailable, "test-away");

/// All that comes by itself has come.
async fn left_alone(live: &Live) {
    live.quiet().await;
    tokio::time::sleep(HOUR).await;
}

/// Why (C-1485, C-2256, ruling 436a): a failure that may pass is given three
/// calls and no more, a crash as an answer. Tried for ever, a handler that
/// cannot do its event would cost its host without end; and its other streams
/// must not wait for it.
#[tokio::test(start_paused = true)]
async fn an_event_is_tried_three_times_and_again_with_the_next() {
    for (fails, last) in [(AWAY, "test-away"), (Fails::Panics, UNHANDLED)] {
        let world = World::usual([noting().failing([fails; 3])]);
        let live = world.started().await;
        world.records("order", 1, 10).await;
        left_alone(&live).await;
        assert_eq!(world.asked(POLICY), [10, 10, 10], "{fails:?}");
        assert_eq!(world.stands_at(1), 0, "{fails:?}");
        assert_eq!(world.letter(), (0, last.to_string(), 3), "{fails:?}");
        assert_eq!(world.alerts(), 1, "{fails:?}: once");
        assert_eq!(world.reports.tried().len(), 3, "{fails:?}: each is logged");

        world.records("order", 2, 20).await;
        left_alone(&live).await;
        assert_eq!(world.stands_at(2), 1, "{fails:?}: another stream");

        world.records("order", 1, 11).await;
        left_alone(&live).await;
        let asked = world.asked(POLICY);
        assert_eq!(asked[4..], [10, 11], "{fails:?}: in order, each once");
        assert_eq!(world.recorded("stock", 7), [20, 10, 11], "{fails:?}");
        assert_eq!(world.stands_at(1), 2, "{fails:?}");
        assert_eq!(world.letters(), [], "{fails:?}: gone with its event");
        assert_eq!(world.alerts(), 1, "{fails:?}");
    }
}

/// Why (C-2256): how many calls a failure is given is the application's to
/// say.
#[tokio::test(start_paused = true)]
async fn an_application_that_wants_five_tries_has_five() {
    let world = World::trying(4, [noting().failing([AWAY; 5])]);
    let live = world.started().await;
    world.records("order", 1, 10).await;
    left_alone(&live).await;
    assert_eq!(world.asked(POLICY).len(), 5);
    assert_eq!(world.letter(), (0, "test-away".to_string(), 5));
}

/// Why (C-1158, C-1165): a failure that will not pass is called once for each
/// time its stream is looked at, and never the event behind it. It is the one
/// letter, which counts on, and a person is told each time.
#[tokio::test(start_paused = true)]
async fn a_failure_that_will_not_pass_is_called_once_for_each_look() {
    let wrong = Fails::With(Code::Internal, "test-wrong");
    let world = World::usual([noting().failing([wrong; 2])]);
    let live = world.started().await;
    for (value, asked, times) in [(10, vec![10], 1), (11, vec![10, 10], 2)] {
        world.records("order", 1, value).await;
        left_alone(&live).await;
        assert_eq!(world.asked(POLICY), asked);
        assert_eq!(world.letter(), (0, "test-wrong".to_string(), times));
        assert_eq!(world.alerts(), times as usize);
    }
    assert_eq!(world.stands_at(1), 0);
    let mended = world.caught_up(1).await;
    assert_eq!(mended, CatchUpOutcome::CaughtUp, "mended, and asked to");
    assert_eq!(world.asked(POLICY)[2..], [10, 11]);
    assert_eq!(world.letters(), []);
}

/// Why (BUS-RUN-005, ruling 423): a dead letter with nothing behind it is not tried by a
/// start: a process that ends at an event would otherwise end at every start.
#[tokio::test(start_paused = true)]
async fn a_start_tries_no_failed_event() {
    for fails in [
        vec![AWAY; 3],
        vec![Fails::With(Code::Internal, "test-wrong")],
    ] {
        let world = World::usual([noting().failing(fails.clone())]);
        let live = world.started().await;
        world.records("order", 1, 10).await;
        left_alone(&live).await;
        live.crash().await;

        let live = world.started().await;
        left_alone(&live).await;
        assert_eq!(world.asked(POLICY).len(), fails.len(), "{fails:?}");
        world.records("order", 1, 11).await;
        left_alone(&live).await;
        assert_eq!(world.asked(POLICY)[fails.len()..], [10, 11], "{fails:?}");
        assert_eq!(world.stands_at(1), 2, "{fails:?}");
    }
}

/// Why (C-1166, C-2289, C-0981): a message that its target was given and failed on
/// is sent three times under one id, and the handler asked nothing meanwhile, a
/// reactor's verdict neither: it would run an effect in the world again. Then
/// it is the event that waits. The other messages are there, once.
#[tokio::test(start_paused = true)]
async fn a_message_is_sent_three_times_and_then_its_event_waits() {
    let transient = Does::Fails(Code::Unavailable, "test-away");
    for (reactor, how, last) in [
        (false, transient, "test-away"),
        (true, transient, "test-away"),
        (false, Does::Panics, UNHANDLED),
        (false, Does::Ends, UNAVAILABLE),
        (false, Does::Late, UNAVAILABLE),
    ] {
        let rule = if reactor { three().reactor() } else { three() };
        let verdicts = std::sync::Arc::clone(&rule.verdicts);
        let world = World::usual([rule]);
        let eighth = cover("stock", 8);
        world.desk.answers(&eighth, [how; 3]);
        let live = world.started().await;
        world.records("order", 1, 10).await;
        left_alone(&live).await;
        let reached = world.desk.reached(&eighth);
        assert_eq!(reached.len(), 3, "reactor: {reactor}");
        assert!(reached.iter().all(|one| one.id == reached[0].id));
        assert_eq!(world.asked(POLICY), [10], "reactor: {reactor}");
        assert_eq!(*verdicts.lock().unwrap(), u32::from(reactor));
        assert_eq!(world.stands_at(1), 0);
        assert_eq!(
            world.letter(),
            (0, last.to_string(), 3),
            "reactor: {reactor}"
        );
        assert_eq!(world.alerts(), 1);

        world.records("order", 1, 11).await;
        left_alone(&live).await;
        for n in [7, 8, 9] {
            assert_eq!(world.recorded("stock", n), [10, 11], "stock {n}");
        }
        assert_eq!(world.desk.reached(&eighth)[3].id, reached[0].id);
        assert_eq!(world.stands_at(1), 2);
    }
}

/// Why (C-2457, ruling 690): a target whose logic was not given the message says
/// nothing of the message. With a dead letter for each event that met it, a restart
/// or a peak there would leave work for an operator. The event waits for as long as
/// it takes, a person is told, and it goes on with no event more.
// @spec BUS-AWAY-001
#[tokio::test(start_paused = true)]
async fn while_the_target_of_its_message_is_away_an_event_waits() {
    for (reactor, message, how) in [
        (false, does as Message, Does::Away),
        (true, does, Does::Away),
        (false, notes, Does::Away),
    ] {
        let case = format!("reactor: {reactor}, {how:?}");
        let to_stock = move |value, _: &crate::v1::Cover| vec![message("stock", 7, value)];
        let rule = Rule::new((POLICY, "order"), to_stock);
        let world = World::usual([if reactor { rule.reactor() } else { rule }]);
        let stock = cover("stock", 7);
        world.desk.answers(&stock, [how; 10_000]);
        let live = world.started().await;
        world.records("order", 1, 10).await;
        world.records("order", 1, 11).await;
        tokio::time::sleep(6 * HOUR).await;
        assert_eq!(world.letters(), [], "{case}");
        assert_eq!(world.stands_at(1), 0, "{case}: not past it");
        let alerted = alerted(&world);
        assert!(alerted.len() > 100, "{case}: it is tried on and on");
        assert!(alerted.iter().all(|alert| *alert), "{case}: {alerted:?}");

        world.desk.answers(&stock, []);
        left_alone(&live).await;
        assert_eq!(world.recorded("stock", 7), [10, 11], "{case}: each once");
        assert_eq!(world.stands_at(1), 2, "{case}");
        let reached = world.desk.reached(&stock);
        let first = |one: &&super::direct_tests::Reached| one.value == 10;
        assert!(reached
            .iter()
            .filter(first)
            .all(|one| one.id == reached[0].id));
    }
}

/// The keys that a coordinator answers where it did not give its logic the message.
const TURNED_AWAY: [&str; 5] = [
    "ANGZARR_REASON_COMPONENT_BUSY",
    "ANGZARR_REASON_COMPONENT_STOPPED",
    "ANGZARR_REASON_STORE_UNAVAILABLE",
    "ANGZARR_REASON_STORE_LOST",
    "ANGZARR_REASON_UPCASTER_UNAVAILABLE",
];

/// A coordinator elsewhere that answers what its desk's script says.
struct Elsewhere(std::sync::Arc<Desk>);

impl CommandHandlerCoordinatorService for Elsewhere {
    fn handle<'a>(
        &'a self,
        book: &'a crate::v1::CommandBook,
        _: Deadline,
    ) -> BoxFuture<'a, Result<CommandResult, CodedError>> {
        Box::pin(async move {
            let page = book.page.clone().expect("a page");
            let payload = page.payload.expect("a payload");
            let told = (book.cover.clone(), &payload, page.command_id);
            self.0.decided(told).await?;
            Ok(CommandResult {
                answer: Some(command_result::Answer::Accepted(Accepted::default())),
                serialization: None,
            })
        })
    }

    fn record<'a>(
        &'a self,
        book: &'a crate::v1::ReferenceBook,
        _: Deadline,
    ) -> BoxFuture<'a, Result<Accepted, CodedError>> {
        Box::pin(async move {
            let page = book.page.clone().expect("a page");
            let payload = page.payload.expect("a payload");
            let told = (book.cover.clone(), &payload, page.fact_id);
            self.0.decided(told).await?;
            Ok(Accepted::default())
        })
    }

    crate::toys::never_called! {
        handle_sync(distributed::HandleSyncRequest) -> distributed::CommandSyncResult,
        record_sync(distributed::RecordSyncRequest) -> distributed::AcceptedSync,
    }
}

/// Why (C-2457, ruling 690): what the target's coordinator says of itself is not its
/// logic's failure: a peak there, or its restart, passes with no letter.
// @spec BUS-AWAY-001
#[tokio::test(start_paused = true)]
async fn while_the_targets_coordinator_turns_its_message_away_an_event_waits() {
    for (n, key) in TURNED_AWAY.into_iter().enumerate() {
        for (kind, fact) in [("Do", false), ("Note", true)] {
            let to_bank = move |value, _: &crate::v1::Cover| {
                let message = message("bank", kind, value);
                vec![crate::outputs::output(
                    "bank",
                    crate::toys::root(7),
                    message,
                    fact,
                )]
            };
            let kinds = ["test.bank.v1.Do", "test.bank.v1.Note"];
            let rule = Rule::new((POLICY, "order"), to_bank);
            let rule = kinds.into_iter().fold(rule, Rule::sending);
            let desk = std::sync::Arc::new(Desk::default());
            let mut registry = Registry::new();
            let bank = Elsewhere(std::sync::Arc::clone(&desk));
            (registry.remote("bank", Remote::new(bank))).expect("registered");
            let rule = if n % 2 == 0 { rule.reactor() } else { rule };
            let world = World::over(registry, 2, [rule]);
            let bank = cover("bank", 7);
            desk.answers(&bank, [Does::Fails(Code::Unavailable, key); 10_000]);
            let live = world.started().await;
            world.records("order", 1, 10).await;
            tokio::time::sleep(6 * HOUR).await;
            assert_eq!(world.letters(), [], "{key}");
            assert_eq!(world.stands_at(1), 0, "{key}: not past it");
            assert!(alerted(&world).len() > 100, "{key}: it is tried on and on");

            desk.answers(&bank, []);
            left_alone(&live).await;
            assert_eq!(world.stands_at(1), 1, "{key}");
        }
    }
}

/// Why (ruling 690a): a target's logic that answers such a key ran, as where it passes
/// on what another service told it. Taken at its word, its event would go round for
/// ever, with nobody told what fails.
// @spec BUS-AWAY-001 BUS-STUCK-002
#[tokio::test(start_paused = true)]
async fn a_target_whose_logic_says_that_somebody_is_away_has_failed() {
    for key in TURNED_AWAY {
        for message in [does as Message, notes] {
            let to_stock = move |value, _: &crate::v1::Cover| vec![message("stock", 7, value)];
            let world = World::usual([Rule::new((POLICY, "order"), to_stock)]);
            let stock = cover("stock", 7);
            (world.desk).answers(&stock, [Does::Fails(Code::Unavailable, key); 100]);
            let live = world.started().await;
            world.records("order", 1, 10).await;
            left_alone(&live).await;
            assert_eq!(world.letter(), (0, UNHANDLED.to_string(), 3), "{key}");
            assert_eq!(world.desk.reached(&stock).len(), 3, "{key}");
        }
    }
}

/// Why: a handler works on a few streams at a time. Were each that waits for a target
/// tried quickly again in each round, it would keep a place while nothing happens, and
/// many of them would hold up for minutes those whose targets are well. The clock
/// stands still here while the healthy stream is handled: it waited for nobody.
// @spec BUS-AWAY-001
#[tokio::test(start_paused = true)]
async fn many_streams_that_wait_do_not_hold_up_a_healthy_one() {
    const WAITING: u64 = 400;
    let to = |value, _: &crate::v1::Cover| vec![does("stock", u128::from(value), value)];
    let world = World::usual([Rule::new((POLICY, "order"), to)]);
    let live = world.started().await;
    for n in 1..=WAITING {
        let stock = cover("stock", u128::from(n));
        world.desk.answers(&stock, [Does::Away; 1000]);
        world.records("order", u128::from(n), n).await;
    }
    tokio::time::sleep(HOUR).await;
    let held = alerted(&world).len();
    for n in WAITING + 1..WAITING + 200 {
        let since = tokio::time::Instant::now();
        world.records("order", u128::from(n), n).await;
        while world.stands_at(u128::from(n)) == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        let took = since.elapsed();
        assert!(took <= std::time::Duration::from_millis(1), "{took:?}");
        tokio::time::sleep(std::time::Duration::from_millis(701)).await;
    }
    assert!(
        alerted(&world).len() > held + WAITING as usize,
        "all the while"
    );
    assert_eq!(world.letters(), []);
    live.crash().await;
}

/// Why (C-2458): a policy sends to several targets. One that is away holds up the
/// streams whose events need it, and no other.
// @spec BUS-AWAY-001
#[tokio::test(start_paused = true)]
async fn a_target_that_is_away_holds_up_only_the_streams_that_need_it() {
    let to = |value, _: &crate::v1::Cover| vec![does("stock", u128::from(value), value)];
    let world = World::usual([Rule::new((POLICY, "order"), to)]);
    (world.desk).answers(&cover("stock", 7), [Does::Away; 10_000]);
    let live = world.started().await;
    world.records("order", 1, 7).await;
    world.records("order", 2, 8).await;
    tokio::time::sleep(HOUR).await;
    assert_eq!(world.recorded("stock", 8), [8]);
    assert_eq!((world.stands_at(1), world.stands_at(2)), (0, 1));
    assert_eq!(world.letters(), []);
    live.crash().await;
}

/// Why (C-2455): a command that brings its target down meets, sent again, a target
/// that is away, and then takes it down once more. Were the tries begun anew each
/// time, that would go on for ever, and nobody would be told which event it is.
/// Those of one message are not another's: the second command here fails twice
/// alone, and is then taken.
// @spec BUS-STUCK-002
#[tokio::test(start_paused = true)]
async fn a_command_that_ends_its_target_each_time_is_given_up_after_three_tries() {
    let round = [vec![Does::Ends], vec![Does::Away; 4]].concat();
    for ends in [Does::Ends, Does::Panics, Does::Late] {
        let world = World::usual([three()]);
        let (eighth, ninth) = (cover("stock", 8), cover("stock", 9));
        let rounds = [round.clone(), round.clone(), vec![ends]].concat();
        world.desk.answers(&eighth, rounds.clone());
        world.desk.answers(&ninth, [Does::Panics; 2]);
        let live = world.started().await;
        world.records("order", 1, 10).await;
        left_alone(&live).await;
        let reached = world.desk.reached(&eighth).len();
        assert_eq!(reached, rounds.len(), "{ends:?}: and no more");
        let (at, _, failures) = world.letter();
        assert_eq!((at, failures), (0, 3), "{ends:?}");
        assert_eq!(world.recorded("stock", 9), [10], "{ends:?}");

        // What was counted went into the letter: an operator's try begins anew.
        world.desk.answers(&eighth, [Does::Ends; 2]);
        assert_eq!(world.caught_up(1).await, CatchUpOutcome::CaughtUp);
        assert_eq!(world.recorded("stock", 8), [10], "{ends:?}");
        assert_eq!(world.letters(), [], "{ends:?}");
    }
}

/// Why: an operator who puts an event back, or brings a stream up to date, while the
/// target of its message is away is told so, and not that the event failed again: of
/// the stream, as its outcome. Where the handler's own logic is away no stream could go
/// on, and the call fails. The dead letter stands as it was, for the next call.
// @spec BUS-AWAY-001
#[tokio::test(start_paused = true)]
async fn a_put_back_and_a_backfill_say_that_the_target_is_away() {
    for targets in [true, false] {
        let gone = Fails::Unanswered(unreachable::NOT_RUNNING);
        let own = [vec![AWAY; 3], vec![gone; 6]].concat();
        let rule = if targets {
            three()
        } else {
            three().failing(own)
        };
        let world = World::usual([rule]);
        if targets {
            let does = [vec![Does::Ends; 3], vec![Does::Away; 6]].concat();
            world.desk.answers(&cover("stock", 8), does);
        }
        let live = world.started().await;
        world.records("order", 1, 10).await;
        left_alone(&live).await;
        let letter = world.letter();
        assert_eq!(letter.2, 3, "of a target: {targets}");

        let back = async || {
            let which = Some(Which::Handler(POLICY.to_string()));
            let mut back = (world.kernel.put_back(&*world.store, which).await).expect("put back");
            back.next().await.expect("the one letter")
        };
        let told = back().await.expect_err("not handled");
        assert_eq!(told.key, UNAVAILABLE, "of a target: {targets}");
        match (targets, world.catches_up(1).await) {
            (true, Ok(ended)) => assert_eq!(ended, CatchUpOutcome::Away),
            (false, Err(ended)) => assert!(ended.to_string().contains(UNAVAILABLE), "{ended}"),
            (_, ended) => panic!("of a target: {targets}, {ended:?}"),
        }
        assert_eq!(world.letter(), letter, "of a target: {targets}");
        assert_eq!(world.stands_at(1), 0, "of a target: {targets}");

        back().await.expect("handled");
        left_alone(&live).await;
        assert_eq!(world.letters(), [], "of a target: {targets}");
        assert_eq!(world.recorded("stock", 8), [10], "of a target: {targets}");
    }
}

/// An order whose event waits for a target that is away, held for as long as a hold
/// ever is, and the target back.
async fn back_in_the_middle_of_the_longest_hold(orders: u64) -> (World, Live) {
    let to = |value, _: &crate::v1::Cover| vec![does("stock", u128::from(value / 10), value)];
    let world = World::usual([Rule::new((POLICY, "order"), to)]);
    let live = world.started().await;
    let stocks = || (1..=orders).map(|n| cover("stock", u128::from(n)));
    stocks().for_each(|stock| world.desk.answers(&stock, [Does::Away; 10_000]));
    for n in 1..=orders {
        world.records("order", u128::from(n), n * 10).await;
    }
    tokio::time::sleep(HOUR).await;
    // A try has just failed, and the next is due in a minute or two.
    let tried = alerted(&world).len();
    while alerted(&world).len() == tried {
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
    stocks().for_each(|stock| world.desk.answers(&stock, []));
    (world, live)
}

/// Far less than a hold that has grown.
const MOMENT: std::time::Duration = std::time::Duration::from_millis(10);

/// Why: an operator, or an application that sees the target come back, need not wait
/// for the rest of a hold that has grown to minutes. And once the stream is caught up
/// nothing holds it: its next event is handed as it is recorded.
// @spec BUS-AWAY-001
#[tokio::test(start_paused = true)]
async fn a_catch_up_tries_a_held_stream_at_once_and_ends_its_hold() {
    use crate::toys::Scope;
    let behind = || Scope::Behind(distributed::CatchUpBehind { aggregate: None });
    for scope in [Scope::Stream(cover("order", 1)), behind()] {
        let (world, live) = back_in_the_middle_of_the_longest_hold(1).await;
        let since = tokio::time::Instant::now();
        let caught = world.kernel.catch_up(&*world.store, POLICY, scope.clone());
        let caught = crate::testing::to_end(caught).await.expect("caught up");
        assert_eq!(caught[0].outcome(), CatchUpOutcome::CaughtUp, "{scope:?}");
        assert_eq!(world.recorded("stock", 1), [10], "{scope:?}");
        assert!(since.elapsed() < MOMENT, "{scope:?}");
        world.records("order", 1, 11).await;
        tokio::time::sleep(MOMENT).await;
        assert_eq!(world.recorded("stock", 1), [10, 11], "{scope:?}");
        live.crash().await;
    }
}

/// Why: one call for a target that many streams wait for sends each of their
/// messages once and ends, and an event of another stream is handed meanwhile. While
/// the target is still away each is told so, and tried no second time.
// @spec BUS-AWAY-001
#[tokio::test(start_paused = true)]
async fn a_catch_up_of_many_held_streams_tries_each_once_and_holds_up_no_other() {
    const WAITING: u64 = 200;
    let (world, live) = back_in_the_middle_of_the_longest_hold(WAITING).await;
    let since = tokio::time::Instant::now();
    let reached = |world: &World| -> usize {
        let stocks = (1..=WAITING).map(|n| cover("stock", u128::from(n)));
        stocks.map(|stock| world.desk.reached(&stock).len()).sum()
    };
    let behind = || crate::toys::Scope::Behind(distributed::CatchUpBehind { aggregate: None });
    let before = reached(&world);
    (1..=WAITING).for_each(|n| (world.desk).answers(&cover("stock", n.into()), [Does::Away]));
    let caught = world.kernel.catch_up(&*world.store, POLICY, behind());
    let away = crate::testing::to_end(caught)
        .await
        .expect("each is told of");
    assert_eq!(away.len(), WAITING as usize);
    let is_away = |one: &distributed::StreamCatchUp| one.outcome() == CatchUpOutcome::Away;
    assert!(away.iter().all(is_away), "{away:?}");
    let once = before + WAITING as usize;
    assert_eq!(reached(&world), once, "one try each, and no more");

    (1..=WAITING).for_each(|n| world.desk.answers(&cover("stock", n.into()), []));
    let caught = world.kernel.catch_up(&*world.store, POLICY, behind());
    let mut caught = caught.await.expect("begun");
    let mut ended = 0;
    while let Some(one) = caught.next().await {
        assert_eq!(one.expect("ended").outcome(), CatchUpOutcome::CaughtUp);
        ended += 1;
        if ended == 1 {
            world.records("order", 5000, 50_000).await;
            tokio::time::sleep(MOMENT).await;
            assert_eq!(world.stands_at(5000), 1, "another stream goes on");
        }
    }
    assert_eq!(ended, WAITING);
    assert!(since.elapsed() < 3 * MOMENT, "{:?}", since.elapsed());
    tokio::time::sleep(HOUR).await;
    assert_eq!(reached(&world), once + WAITING as usize, "each once");
    assert_eq!(world.recorded("stock", 1), [10]);
    live.crash().await;
}

/// Why (C-2482): one target that is down would hide from the operator, for as long as it
/// is, that the streams behind the first one that needs it could go on. Each says how it
/// ended, the one that waits before its event, and is tried again whenever asked.
// @spec MANAGE-BACKFILL-001
#[tokio::test(start_paused = true)]
async fn a_catch_up_goes_on_past_a_stream_whose_target_is_away() {
    let to = |value, _: &crate::v1::Cover| match value {
        20 => vec![does("stock", 2, value)],
        value => vec![does("stock", 1, value)],
    };
    let world = World::usual([Rule::new((POLICY, "order"), to)]);
    world.desk.answers(&cover("stock", 1), [Does::Away; 10_000]);
    // Held as the others when the call comes, and its target back by then.
    (world.desk).answers(&cover("stock", 2), [Does::Away; 10_000]);
    for (n, value) in [(1, 10), (2, 20), (3, 30)] {
        world.records("order", n, value).await;
    }
    let live = world.started().await;
    tokio::time::sleep(HOUR).await;
    world.desk.answers(&cover("stock", 2), []);
    let behind = async || {
        let scope = crate::toys::Scope::Behind(distributed::CatchUpBehind { aggregate: None });
        let caught = world.kernel.catch_up(&*world.store, POLICY, scope);
        let caught = crate::testing::to_end(caught).await.expect("each ended");
        let ends = caught.into_iter().map(|one| {
            assert_eq!(one.dead_lettered, 0, "{one:?}");
            // What is away: its operator would else have to look for the alert.
            let away = one.outcome() == CatchUpOutcome::Away;
            assert_eq!(one.reason.is_some(), away, "{one:?}");
            let position = one.position.expect("where it stands");
            let ended = (one.outcome(), position, (one.done, one.total));
            (one.cover.expect("its stream"), ended)
        });
        ends.collect::<Vec<_>>()
    };
    let order = |n| cover("order", n);
    let before = (CatchUpOutcome::Away, crate::v1::Sequence::at(0));
    let past = (CatchUpOutcome::CaughtUp, crate::v1::Sequence::at(1));
    let ended = |(outcome, position), of| (outcome, position, of);
    let all = [
        (order(1), ended(before, (1, 3))),
        (order(2), ended(past, (2, 3))),
        (order(3), ended(before, (3, 3))),
    ];
    assert_eq!(behind().await, all);
    assert_eq!(world.letters(), []);

    world.desk.answers(&cover("stock", 1), []);
    let left = [
        (order(1), ended(past, (1, 2))),
        (order(3), ended(past, (2, 2))),
    ];
    assert_eq!(behind().await, left);
    live.crash().await;
}

/// Why: a start, a hold and an operator's catch-up can meet on one stream. The pause is
/// the hold's alone: were the start or the stream's next event to try beside it, a target
/// that is down would be called more often the more happens. And the catch-up that finds
/// the target back lets the stream go on at once, with what the start had brought.
// @spec BUS-AWAY-001 BUS-RUN-005
#[tokio::test(start_paused = true)]
async fn a_start_a_hold_and_a_catch_up_on_one_stream_try_it_once_a_round() {
    let to = |value, _: &crate::v1::Cover| vec![does("stock", u128::from(value / 10), value)];
    let world = World::usual([Rule::new((POLICY, "order"), to)]);
    let stock = cover("stock", 1);
    // Nobody runs: two events that a crash left.
    world.records("order", 1, 10).await;
    world.records("order", 1, 11).await;
    world.desk.answers(&stock, [Does::Away; 10_000]);
    let live = world.started().await;
    tokio::time::sleep(HOUR).await;
    let rounds = alerted(&world).len();
    let before = world.desk.reached(&stock).len();
    while alerted(&world).len() == rounds {
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
    let tried = world.desk.reached(&stock).len();
    assert_eq!(tried, before + 1, "once a round");
    world.records("order", 1, 12).await;
    tokio::time::sleep(MOMENT).await;
    assert_eq!(world.desk.reached(&stock).len(), tried, "it is held");

    world.desk.answers(&stock, []);
    let scope = crate::toys::Scope::Stream(cover("order", 1));
    let caught = world.kernel.catch_up(&*world.store, POLICY, scope);
    crate::testing::to_end(caught).await.expect("caught up");
    tokio::time::sleep(MOMENT).await;
    assert_eq!(world.recorded("stock", 1), [10, 11, 12]);
    tokio::time::sleep(HOUR).await;
    assert_eq!(world.desk.reached(&stock).len(), tried + 3, "each once");
    live.crash().await;
}

/// Why (C-2456): what cannot mend by itself would wait unseen for as long as another
/// target is away. So it is where a message's tries are over: with the other away for
/// long, it would be sent three times more in each round, for ever.
// @spec BUS-STUCK-002
#[tokio::test(start_paused = true)]
async fn a_message_that_failed_ends_its_event_though_another_target_is_away() {
    let wrong = Does::Fails(Code::Internal, "test-wrong");
    for (fails, reason, times) in [(wrong, "test-wrong", 1), (Does::Ends, UNAVAILABLE, 3)] {
        for (failing, away) in [(7, 9), (9, 7)] {
            let world = World::usual([three()]);
            world
                .desk
                .answers(&cover("stock", failing), [fails; 10_000]);
            world
                .desk
                .answers(&cover("stock", away), [Does::Away; 10_000]);
            let live = world.started().await;
            world.records("order", 1, 10).await;
            left_alone(&live).await;
            assert_eq!(world.letter(), (0, reason.to_string(), times));
            assert_eq!(world.asked(POLICY), [10], "at once");
            assert_eq!(world.alerts(), 1);
            assert_eq!(world.recorded("stock", 8), [10]);
        }
    }
}

/// Why (C-1526, ruling 436e): a target that fails for good is not sent the
/// message again by itself, and its event is not passed over: what it led to
/// was never recorded.
#[tokio::test(start_paused = true)]
async fn a_target_that_fails_for_good_is_sent_the_message_once() {
    let wrong = Does::Fails(Code::Internal, "test-wrong");
    for message in [does, notes] {
        let to_stock = move |value, _: &crate::v1::Cover| vec![message("stock", 7, value)];
        let world = World::usual([Rule::new((POLICY, "order"), to_stock)]);
        let stock = cover("stock", 7);
        world.desk.answers(&stock, [wrong]);
        let live = world.started().await;
        world.records("order", 1, 10).await;
        left_alone(&live).await;
        assert_eq!(world.desk.reached(&stock).len(), 1);
        assert_eq!(world.stands_at(1), 0, "not past it");
        assert_eq!(world.letter(), (0, "test-wrong".to_string(), 1));
        assert_eq!(world.alerts(), 1);

        world.records("order", 1, 11).await;
        left_alone(&live).await;
        assert_eq!(world.recorded("stock", 7), [10, 11]);
    }
}

/// A policy of the order that sends each event's value to a stock of its own: a
/// deleted stream's to stock 8.
fn to_its_stock() -> Rule {
    Rule::new(
        (POLICY, "order"),
        |value, _: &crate::v1::Cover| match value {
            GONE => vec![does("stock", 8, 1)],
            value => vec![does("stock", u128::from(value), value)],
        },
    )
}

/// Why (C-2620): with the stream deleted nobody needs what the event led to, and its target
/// may stay away for ever. What the delete itself leads to is a message as any other: it
/// waits for its own target, and is alerted by its own sequence.
// @spec BUS-AWAY-001
#[cfg(feature = "delete")]
#[tokio::test(start_paused = true)]
async fn a_deleted_stream_waits_for_the_target_of_its_delete_alone() {
    let world = World::usual([to_its_stock()]);
    for stock in [10, 8] {
        world
            .desk
            .answers(&cover("stock", stock), [Does::Away; 10_000]);
    }
    let live = world.started().await;
    world.records("order", 1, 10).await;
    tokio::time::sleep(HOUR).await;
    assert!(world.alerts() >= 2, "alerted again and again");
    let order = cover("order", 1);
    crate::toys::deletes(&world.kernel, &*world.store, &order, 1).await;
    tokio::time::sleep(HOUR).await;
    let last = world.reports.failed().pop().expect("it waits");
    assert_eq!(last.sequence, Some(1), "the delete's");
    assert_eq!(world.stands_at(1), 0);

    world.desk.answers(&cover("stock", 8), []);
    left_alone(&live).await;
    assert_eq!(world.stands_at(1), 2);
    assert_eq!(world.recorded("stock", 8), [1]);
    assert_eq!(world.letters(), []);
}

/// Why (C-2288): nobody knows whether a save landed whose answer was lost, so its handlers
/// look, and people are alerted for as long as the store is away, of the event that may be
/// there. It is handled once if it is, and nothing waits if it was never saved.
// @spec BUS-AWAY-001
#[tokio::test(start_paused = true)]
async fn a_look_for_a_save_with_no_known_outcome_is_alerted_and_ends() {
    for (before, lands) in [(0, true), (0, false), (1, true), (1, false)] {
        let world = World::usual([to_its_stock()]);
        let live = world.started().await;
        if before == 1 {
            world.records("order", 1, 9).await;
        }
        live.quiet().await;
        let first = match lands {
            true => Fault::LandsThenFails,
            false => Fault::Unavailable,
        };
        let away = std::iter::repeat_n(Fault::Unavailable, 12);
        world.store.fail(std::iter::once(first).chain(away));
        let sent = world.sends(&cover("order", 1), 10).await;
        // Its own second try finds what landed.
        assert_eq!(sent.is_ok(), lands);
        left_alone(&live).await;
        assert!(world.alerts() > 0, "the store was away for long");
        let told = world.reports.failed().pop().expect("it waited").sequence;
        assert_eq!(told, Some(before));
        assert_eq!(world.stands_at(1), before + u64::from(lands));
    }
}

/// Why (C-2288): where the handler stands could not be read for a moment. The host hears of
/// it as of any failure, and nobody is called: it went on by itself.
// @spec BUS-AWAY-001
#[tokio::test(start_paused = true)]
async fn one_failed_read_of_the_position_is_told_and_raises_no_alert() {
    let world = World::usual([to_its_stock()]);
    world.records("order", 1, 9).await;
    let live = world.started().await;
    world.store.fail_read(2);
    world.records("order", 1, 10).await;
    left_alone(&live).await;
    let told = world.reports.failed();
    let outcomes: Vec<_> = told.iter().map(|failed| failed.outcome).collect();
    assert_eq!(outcomes, [Outcome::Held { alert: false }]);
    assert_eq!(world.stands_at(1), 2);
}

/// Why (C-1526): a write larger than the store takes is refused every
/// time, and says nothing of the store, which takes others: it is the failure
/// of the one whose write it is, the handler's or its target's, at once.
#[tokio::test(start_paused = true)]
async fn a_write_larger_than_the_store_takes_fails_its_event_at_once() {
    // The order's own write lands; then the stock's, and the position's.
    for landing in [1, 2] {
        let world = World::usual([noting()]);
        let live = world.started().await;
        let before = std::iter::repeat_n(Fault::Sound, landing);
        world.store.fail(before.chain([Fault::Error(too_large())]));
        world.records("order", 1, 10).await;
        left_alone(&live).await;
        assert_eq!(world.asked(POLICY), [10], "{landing}");
        let reason = "ANGZARR_REASON_WRITE_TOO_LARGE".to_string();
        assert_eq!(world.letter(), (0, reason, 1), "{landing}");
        assert_eq!((world.stands_at(1), world.alerts()), (0, 1), "{landing}");

        world.records("order", 1, 11).await;
        left_alone(&live).await;
        assert_eq!(world.recorded("stock", 7), [10, 11], "{landing}: each once");
        assert_eq!(world.letters(), [], "{landing}");
    }
}

/// Why (BUS-AWAY-001: the target of a message is not something that every event
/// needs; C-1526): one damaged stream, which no wait mends, would hold a stream
/// of every handler that sends to it, for ever and without a letter. It is that
/// target's failure, at once, and the handler's other streams go on.
#[tokio::test(start_paused = true)]
async fn a_damaged_target_stream_is_the_targets_failure() {
    let unreadable = StoreError::Unreadable {
        stream: Box::new(cover("stock", 7)),
        sequence: 0,
        reason: Cause::new("test-unreadable", []),
    };
    for (reads, error) in [(true, unreadable), (true, damaged()), (false, damaged())] {
        let world = World::usual([noting()]);
        let live = world.started().await;
        match reads {
            // After the order's own.
            true => world.store.fail_read_with(2, error.clone()),
            false => (world.store).fail([Fault::Sound, Fault::Error(error.clone())]),
        }
        world.records("order", 1, 10).await;
        left_alone(&live).await;
        assert_eq!(world.stands_at(1), 0, "{error:?}: not past it");
        let (sequence, _, failures) = world.letter();
        assert_eq!((sequence, failures), (0, 1), "{error:?}");
        assert_eq!(world.alerts(), 1, "{error:?}");
        world.records("order", 2, 20).await;
        left_alone(&live).await;
        assert_eq!(world.stands_at(2), 1, "{error:?}: another stream");
    }
}

/// Why (C-1192, BUS-AWAY-001): damage that the handler's own write meets is not
/// its event's, and a store that is away or lost is so for every stream,
/// whoever met it: a letter for each event would bury the ones that did fail.
/// The stream waits, and goes on by itself.
#[tokio::test(start_paused = true)]
async fn the_handlers_own_damage_and_a_store_that_is_away_are_no_failure() {
    let lost = StoreError::Lost {
        cause: Cause::new("test-lost", []),
    };
    let own = vec![Fault::Sound, Fault::Sound, Fault::Error(damaged())];
    let targets = vec![Fault::Sound, Fault::Error(lost)];
    // The last is of its own stream, which an event that nobody was told of is
    // read from.
    for (writes, missed) in [(own, None), (targets, None), (vec![], Some(9))] {
        let world = World::usual([noting()]);
        if let Some(value) = missed {
            world.records("order", 1, value).await;
        }
        let live = world.started().await;
        world.store.fail(writes);
        if missed.is_some() {
            world.store.fail_read_with(2, damaged());
        }
        world.records("order", 1, 10).await;
        left_alone(&live).await;
        let writes = world.store.writes();
        assert!(writes.iter().all(|write| write.failure.is_none()));
        let events: Vec<u64> = missed.into_iter().chain([10]).collect();
        assert_eq!(world.stands_at(1), events.len() as u64, "by itself");
        assert_eq!(world.recorded("stock", 7), events);
    }
}

/// Why: a letter that the store takes no more than its event cannot be kept, and
/// nothing can then say that the stream waits but the alerts: with none, the
/// event would be forgotten.
#[tokio::test(start_paused = true)]
async fn a_letter_too_large_to_keep_is_alerted_for_as_long_as_it_is() {
    let world = World::usual([noting()]);
    let live = world.started().await;
    let refused = std::iter::repeat_n(Fault::Error(too_large()), 1000);
    (world.store).fail(std::iter::once(Fault::Sound).chain(refused));
    world.records("order", 1, 10).await;
    tokio::time::sleep(HOUR).await;
    assert_eq!(world.letters(), []);
    assert!(world.alerts() > 10, "{}", world.alerts());
    world.store.fail([]);
    left_alone(&live).await;
    assert_eq!(world.stands_at(1), 1);
}

/// What the store refuses for its size.
fn too_large() -> StoreError {
    StoreError::TooLarge {
        cause: Cause::new("test-too-large", []),
    }
}

/// The store says that what it holds is damaged.
fn damaged() -> StoreError {
    StoreError::Damaged {
        cause: Cause::new("test-damaged", []),
    }
}

/// Why (C-1521): what the refusal callback fails on is the event's failure,
/// whose other messages are recorded once all the same. A letter of the refusal
/// alone would have the event pass without them.
#[tokio::test(start_paused = true)]
async fn a_failed_refusal_callback_leaves_a_letter_of_its_event() {
    let bare = || Some(crate::Any::default());
    let panics = || panic!("the callback panics");
    type Callback = fn() -> Option<crate::Any>;
    let callbacks: [(Callback, u32, bool); 4] = [
        (bare, 1, false),
        (panics, 3, false),
        (bare, 1, true),
        (panics, 3, true),
    ];
    for (callback, times, reactor) in callbacks {
        let to = |value, _: &crate::v1::Cover| {
            vec![
                notes("stock", 7, value),
                does("stock", 8, value),
                notes("stock", 9, value),
            ]
        };
        let rule = Rule::new((POLICY, "order"), to);
        let rule = rule.refused(move |_| callback());
        let rule = if reactor { rule.reactor() } else { rule };
        let world = World::usual([rule]);
        world.desk.answers(&cover("stock", 8), [Does::Refuses; 3]);
        let live = world.started().await;
        world.records("order", 1, 10).await;
        left_alone(&live).await;
        assert_eq!(world.asked(POLICY), [10], "asked for the event once");
        let (sequence, _, failures) = world.letter();
        assert_eq!((sequence, failures), (0, times));
        assert_eq!((world.stands_at(1), world.alerts()), (0, 1));
        for (n, values) in [(7, vec![10]), (8, vec![]), (9, vec![10])] {
            assert_eq!(world.recorded("stock", n), values, "stock {n}");
        }
        let refused = world.desk.reached(&cover("stock", 8));
        assert_eq!(refused.len(), 1, "a refusal is an answer: not sent again");
    }
}

/// Why (C-1521): the letter is of the event, so that once the callback is
/// mended the event is handed again whole, the refusal with it. What its targets
/// had taken before must not be recorded a second time.
#[tokio::test(start_paused = true)]
async fn a_mended_refusal_callback_is_told_again_and_nothing_is_recorded_twice() {
    for reactor in [false, true] {
        let to =
            |value, _: &crate::v1::Cover| vec![does("stock", 7, value), notes("stock", 8, value)];
        let told = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let heard = std::sync::Arc::clone(&told);
        let rule = Rule::new((POLICY, "order"), to).refused(move |refused| {
            heard.lock().unwrap().push(refused.refusal.is_some());
            None
        });
        let rule = rule.failing_told([Fails::With(Code::Internal, "test-broken")]);
        let rule = if reactor { rule.reactor() } else { rule };
        let world = World::usual([rule]);
        world.desk.answers(&cover("stock", 7), [Does::Refuses; 2]);
        let live = world.started().await;
        world.records("order", 1, 10).await;
        left_alone(&live).await;
        assert_eq!(world.letter(), (0, "test-broken".to_string(), 1));
        assert_eq!((world.stands_at(1), world.alerts()), (0, 1));
        assert_eq!(world.recorded("stock", 8), [10]);

        assert_eq!(world.caught_up(1).await, CatchUpOutcome::CaughtUp);
        assert_eq!(world.asked(POLICY), [10, 10]);
        assert_eq!(*told.lock().unwrap(), [true, true], "of the refusal, again");
        assert_eq!(world.recorded("stock", 7), [0; 0]);
        assert_eq!(world.recorded("stock", 8), [10], "once");
        assert_eq!((world.stands_at(1), world.letters()), (1, vec![]));
    }
}

/// Why (C-0981): a target whose command lists no refusal can only fail on it.
/// Its own key, meant as a refusal, must reach a person as it was given: taken
/// for a refusal, the command would be lost.
#[tokio::test(start_paused = true)]
async fn a_key_of_the_targets_own_is_the_reason_of_its_senders_letter() {
    let rule = Rule::new((POLICY, "order"), |value, _| {
        vec![closes("stock", 7, value)]
    });
    let world = World::usual([rule.refused(|_| panic!("a failure is no refusal"))]);
    let stock = cover("stock", 7);
    let closed = Does::Fails(Code::FailedPrecondition, "ACCOUNT_CLOSED");
    world.desk.answers(&stock, [closed; 9]);
    let live = world.started().await;
    world.records("order", 1, 10).await;
    left_alone(&live).await;
    assert_eq!(world.desk.reached(&stock).len(), 1, "not sent again");
    assert_eq!(world.letter(), (0, "ACCOUNT_CLOSED".to_string(), 1));
    assert_eq!((world.stands_at(1), world.alerts()), (0, 1));
}

/// Why (C-2288, C-1190): while the store does not answer, or takes no write,
/// no event has failed: a letter for each would bury the ones that did. A
/// person is told once the few quick tries are spent, and it goes on by itself.
#[tokio::test(start_paused = true)]
async fn while_the_store_is_away_no_event_has_failed() {
    let world = World::usual([noting()]);
    let live = world.started().await;
    // The order's own write lands, and none after it until the store is back.
    let away = std::iter::repeat_n(Fault::Unavailable, 1000);
    world.store.fail(std::iter::once(Fault::Sound).chain(away));
    world.records("order", 1, 10).await;
    tokio::time::sleep(HOUR).await;
    assert_eq!(world.letters(), []);
    assert_eq!(world.stands_at(1), 0);
    let alerted = alerted(&world);
    let tried = world.reports.tried().len();
    assert_eq!(tried, 3 + alerted.len() - 1, "once each time from then on");
    assert!(alerted.iter().all(|alert| *alert), "{alerted:?}");

    world.store.fail([]);
    left_alone(&live).await;
    assert_eq!(world.recorded("stock", 7), [10], "with no event more");
    assert_eq!(world.stands_at(1), 1);
}

/// Why (C-2288): a stream that cannot be read is not tried again where it
/// failed, so its first holds are its quick tries. An alert at each would have
/// a person called for one read that failed.
#[tokio::test(start_paused = true)]
async fn a_stream_that_cannot_be_read_is_alerted_after_a_few_holds() {
    let world = World::usual([noting()]);
    // Nobody is told of the first, which is then to be read.
    world.records("order", 1, 9).await;
    let live = world.started().await;
    for nth in 2..=20 {
        (world.store).fail_read_with(nth, StoreError::transient(Cause::new("test-away", [])));
    }
    world.records("order", 1, 10).await;
    left_alone(&live).await;
    assert_eq!(alerted(&world)[..4], [false, false, true, true]);
    assert_eq!(world.stands_at(1), 2);
}

/// Why (C-2362, C-1540): an event whose call broke off is one failed try, and
/// while the logic cannot be reached none is made of it. Counted, the time that
/// a process takes to start again would use up an event's tries; forgotten, no
/// event that ends the process would ever have had them.
// @spec BUS-AWAY-001
#[tokio::test(start_paused = true)]
async fn while_its_logic_is_away_an_events_tries_are_neither_counted_nor_forgotten() {
    use Fails::Unanswered;
    for reactor in [false, true] {
        for gone in [
            unreachable::NOT_RUNNING,
            unreachable::NOT_SERVING,
            unreachable::TRANSPORT,
        ] {
            let broken = std::iter::once(Unanswered(unreachable::BROKEN_OFF));
            // A few tries of the runtime's own, more than once.
            let away = std::iter::repeat_n(Unanswered(gone), 7);
            let handler = noting().failing(broken.chain(away));
            let handler = if reactor { handler.reactor() } else { handler };
            let world = World::usual([handler]);
            let live = world.started().await;
            world.records("order", 1, 10).await;
            left_alone(&live).await;
            assert_eq!(world.asked(POLICY).len(), 9, "{gone}: with no event more");
            assert_eq!(world.letters(), [], "{gone}");
            assert_eq!(world.stands_at(1), 1, "{gone}");
            assert_eq!(world.recorded("stock", 7), [10], "{gone}");
            assert!(world.alerts() > 0, "{gone}: a person is told");
        }
    }
}

/// Why (C-2378): an event that ends its logic's process each time is given again
/// each time the process is back. Its tries begun anew then, it would end the
/// process for ever, and nobody would be told which event does.
// @spec PLATFORM-CALL-002
#[tokio::test(start_paused = true)]
async fn an_event_that_ends_its_logic_each_time_is_given_up_after_three_tries() {
    use Fails::Unanswered;
    let ends = [
        Unanswered(unreachable::BROKEN_OFF),
        Unanswered(unreachable::NOT_RUNNING),
        Unanswered(unreachable::NOT_RUNNING),
        Unanswered(unreachable::NOT_RUNNING),
        Unanswered(unreachable::NOT_SERVING),
    ];
    let world = World::usual([noting().failing([ends; 3].concat())]);
    let live = world.started().await;
    world.records("order", 1, 10).await;
    left_alone(&live).await;
    assert_eq!(
        world.asked(POLICY).len(),
        11,
        "none once it broke off thrice"
    );
    assert_eq!(world.letter(), (0, UNAVAILABLE.to_string(), 3));
    assert_eq!(world.stands_at(1), 0);

    // What is left of the script: away once more, which counts for nothing, and
    // the event's tries begin anew, its letter being what counts on.
    world.records("order", 1, 11).await;
    left_alone(&live).await;
    assert_eq!(world.recorded("stock", 7), [10, 11]);
    assert_eq!(world.letters(), []);
}

/// Why (C-2306): logic that was reached and did not answer in its time is tried
/// again as a crash is, a few times: it is not away, and to wait for it without
/// end would hide an event that it never gets through.
#[tokio::test(start_paused = true)]
async fn logic_that_does_not_answer_in_its_time_was_tried() {
    let late = Fails::Unanswered(unreachable::TIMEOUT);
    let world = World::usual([noting().failing([late; 3])]);
    let live = world.started().await;
    world.records("order", 1, 10).await;
    left_alone(&live).await;
    assert_eq!(world.asked(POLICY).len(), 3);
    assert_eq!(world.letter(), (0, UNAVAILABLE.to_string(), 3));
}

/// Whether a person was told, at each time that the stream was held.
fn alerted(world: &World) -> Vec<bool> {
    use angzarr_bus::Outcome::Held;
    let failed = world.reports.failed().into_iter();
    let holds = failed.filter_map(|one| match one.outcome {
        Held { alert } => Some(alert),
        _ => None,
    });
    holds.collect()
}

/// Why (C-1485, C-1166): a component elsewhere that sent a command here tries
/// it again itself and keeps the letter, which is the one alert. Tried and told
/// of here too, its event's calls and alerts would be multiplied.
#[tokio::test(start_paused = true)]
async fn a_crash_on_a_components_command_is_its_senders_to_try_and_to_tell() {
    use crate::v1::{command_page::Provenance, CommandBook, EventRef, Produced, Sequence};
    use crate::CommandBookExt as _;
    let world = World::usual([noting()]);
    let order = cover("order", 1);
    world.desk.answers(&order, [Does::Panics; 3]);
    let mut book = CommandBook::command(order.clone(), message("order", "Do", 10));
    let page = book.page.as_mut().expect("its page");
    page.command_id = Some(crate::toys::command_id(1));
    page.provenance = Some(Provenance::Produced(Produced {
        causation: Some(EventRef {
            stream: Some(cover("stock", 1)),
            sequence: Some(Sequence::at(0)),
        }),
        component: "elsewhere".to_string(),
        depth: 1,
    }));
    let logged = crate::testing::Logged::new();
    let failed = logged
        .during(world.sent(book))
        .await
        .expect_err("it crashes");
    assert_eq!(failed.recovery(), crate::Recovery::Retry);
    assert_eq!(world.desk.reached(&order).len(), 1);
    assert_eq!(logged.of(crate::log::HANDLER), []);
}

/// Why (C-1714): a client whose command meets a crash is told that sending it
/// again may help, and a person is told once for each call, not once for each
/// try. There is nothing to keep: the client has its command still.
#[tokio::test(start_paused = true)]
async fn a_crash_on_a_clients_command_is_alerted_once_a_call() {
    let world = World::usual([noting()]);
    let order = cover("order", 1);
    world.desk.answers(&order, [Does::Panics; 6]);
    let logged = crate::testing::Logged::new();
    for calls in 1..=2 {
        let sent = world.sends(&order, 10);
        let failed = logged.during(sent).await.expect_err("it crashes");
        assert_eq!(failed.recovery(), crate::Recovery::Retry);
        assert_eq!(world.desk.reached(&order).len(), 3 * calls);
        let alerts = logged.of(crate::log::HANDLER);
        assert_eq!(alerts.len(), calls);
        assert_eq!(alerts[calls - 1].field("component"), Some("order"));
    }
    assert_eq!(world.letters(), []);
    assert_eq!(world.recorded("order", 1), [0; 0]);
}
