//! An event handler whose logic hangs, on its hub: a person told, the logic asked no second
//! time while the first call runs, and every other stream going on.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_bus::event_hub::{StreamKey, Turned};
use angzarr_bus::Outcome;
use angzarr_ports::BoxFuture;

use super::tests::{account, key, Clock, World, POLICY, PROJECTOR};
use crate::angzarr_router::cpb;
use crate::angzarr_router::error::{Code, CodedError};
use crate::angzarr_router::policy::{caused_by, command};
use crate::angzarr_router::Deadline;
use crate::by_hand::{now, Hold, Host};
use crate::toys::prelude::*;
use crate::toys::{cover, ledger, ledger_root, registry, Account, AccountCmd, Named};
use crate::v1::{Cover, EventBook};
use crate::{Payload as _, Settings};

const LIMIT: Duration = Duration::from_secs(30);

/// The events a handler was handed, one stream's and another's, each with the
/// thread it may block.
#[derive(Clone, Default)]
struct Handed {
    hold: Arc<Hold>,
    events: Arc<Mutex<Vec<(Cover, u64)>>>,
}

impl Handed {
    fn event(&self, events: Option<&EventBook>) -> u64 {
        let book = events.expect("a book");
        let stream = book.cover.clone().expect("of a stream");
        let sequence = book.pages[0].plain_sequence();
        self.hold.enter(&stream);
        self.events.lock().unwrap().push((stream, sequence));
        sequence
    }

    /// The sequences it was handed of `stream` and got through.
    fn of(&self, stream: &Cover) -> Vec<u64> {
        let events = self.events.lock().unwrap();
        let of = events.iter().filter(|(one, _)| one == stream);
        of.map(|(_, sequence)| *sequence).collect()
    }
}

struct View(Handed);

impl cpb::ProjectorService for View {
    fn project<'a>(
        &'a self,
        request: &'a cpb::EventCall,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        assert_eq!(deadline, Deadline::NONE, "no caller's time is its limit");
        self.0.event(Some(&crate::toys::handed(request)));
        Box::pin(std::future::ready(Ok(cpb::ProjectResponse::default())))
    }
}

impl Named for View {
    fn name(&self) -> &str {
        PROJECTOR
    }
}

/// It books each event in the ledger.
struct Books(Handed);

impl cpb::PolicyService for Books {
    fn react<'a>(
        &'a self,
        request: &'a cpb::EventCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactResponse, CodedError>> {
        let source_sequence = self.0.event(Some(&crate::toys::handed(request)));
        let record = crate::pack(&ledger::Record {
            source_sequence,
            cents: 1,
        });
        let outputs = vec![command(Some(ledger_root()), record)];
        let sequence = crate::v1::Sequence::at(source_sequence);
        let outputs = caused_by(outputs, sequence);
        Box::pin(std::future::ready(Ok(cpb::ReactResponse {
            outputs,
            ..Default::default()
        })))
    }

    crate::toys::never_called! {
        handle_refusal(crate::v1::RefusedCommand) -> cpb::HandleRefusalResponse,
    }
}

impl Named for Books {
    fn name(&self) -> &str {
        POLICY
    }

    fn input_aggregates(&self) -> &[String] {
        crate::toys::sources!["account"]
    }

    fn sends(&self) -> &[String] {
        crate::toys::sends![ledger::Record]
    }
}

/// An application whose projector or policy is `handed` its events, on `host`,
/// [`LIMIT`] on it.
fn world(host: &Host, name: &str, handed: &Handed) -> World {
    let mut registry = registry();
    match name {
        PROJECTOR => registry.handler_projector(&["account"], View(handed.clone())),
        _ => registry.component_policy(Books(handed.clone())),
    }
    .unwrap();
    World::new(registry, |settings| host.within(LIMIT, settings))
}

impl World {
    /// `stream` opened, and deposits after it, up to `events` in all.
    async fn holds(&self, stream: &Cover, events: u8) {
        let head = crate::toys::pages(&*self.store, stream).len() as u8;
        for n in head..events {
            let payload = match n {
                0 => AccountCmd::Open,
                _ => AccountCmd::Deposit(5),
            };
            let when = self.kernel.time().now();
            let book = crate::toys::command(stream.clone(), payload.into_any());
            let handled = self.kernel.handle::<Account, _>(&*self.store, book, when);
            crate::toys::accepted(handled.await.expect("handled"));
        }
    }
}

/// The call that hangs past its limit, and an hour after it: whatever is tried again by
/// itself was, many times over.
async fn past_its_limit(host: &Host, hold: &Hold) {
    hold.asked(1).await;
    host.time.pass(LIMIT);
    tokio::time::sleep(Duration::from_secs(3600)).await;
}

/// Why (C-1538, C-2104): a thread that is blocked cannot be ended, so a second
/// call would block a second one, and so on until none is left. The person is
/// told; the stream waits, and what waited comes in its order as soon as the call has
/// ended; the other streams never notice.
#[tokio::test(start_paused = true)]
async fn logic_that_hangs_is_not_asked_again_until_its_call_has_ended() {
    for name in [PROJECTOR, POLICY] {
        let (host, handed) = (Host::default(), Handed::default());
        let world = world(&host, name, &handed);
        let told = Arc::default();
        let hub = world.telling_hub(name, &told);
        handed.hold.hang([&account()]);
        world.holds(&account(), 2).await;
        past_its_limit(&host, &handed.hold).await;
        let alert = (account(), Outcome::Held { alert: true });
        assert_eq!(told.lock().unwrap().last(), Some(&alert), "{name}");
        assert_eq!(world.letters(), [], "{name}");

        let other = cover("account", 2);
        world.holds(&other, 1).await;
        while handed.of(&other).is_empty() {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        assert_eq!((handed.hold.calls(), handed.hold.inside()), (2, 1));

        handed.hold.let_go();
        host.threads.ended();
        assert_eq!(world.position(name), 0, "the late answer is nobody's");
        hub.quiet().await;
        // The first of them is the call that nobody waited for.
        assert_eq!(handed.of(&account()), [0, 0, 1], "{name}");
        assert_eq!(world.letters(), []);
    }
}

/// Why (review S3): whoever asks for the stream meanwhile, a caller or an
/// operator, is told that an earlier call still runs: "suspended" would have him
/// look for a suspension to lift, and there is none.
#[tokio::test(start_paused = true)]
async fn whoever_asks_meanwhile_is_told_that_an_earlier_call_still_runs() {
    let (host, handed) = (Host::default(), Handed::default());
    let world = world(&host, PROJECTOR, &handed);
    let hub = world.hub(PROJECTOR);
    handed.hold.hang([&account()]);
    world.holds(&account(), 1).await;
    past_its_limit(&host, &handed.hold).await;
    for asked in [hub.call(&key(), 1, Deadline::NONE), hub.backfill(&key(), 0)] {
        match asked.await.expect("answered").turned {
            Turned::Away(why) | Turned::NeedAway(why) => {
                assert_eq!(why.args["cause"], "still-running");
            }
            other => panic!("{other:?}"),
        }
    }
    assert_eq!((handed.hold.calls(), world.letters()), (1, vec![]));
    handed.hold.let_go();
    host.threads.ended();
}

/// The ledger, its logic held.
struct HeldLedger(Arc<dyn cpb::CommandHandlerService>, Arc<Hold>);

impl cpb::CommandHandlerService for HeldLedger {
    fn handle<'a>(
        &'a self,
        request: &'a cpb::HandleCall,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        let stream = request.command.cover.as_ref();
        self.1.enter(stream.expect("a command of a stream"));
        self.0.handle(request, deadline)
    }

    crate::toys::never_called! {
        record(cpb::RecordCall) -> cpb::RecordResponse,
    }
}

/// Why (C-1538): a target that hangs in the application's own process is given no second
/// message while its call runs either, however often the event is tried, and takes it once
/// that has ended.
#[tokio::test(start_paused = true)]
async fn a_target_that_hangs_is_not_asked_again_until_its_call_has_ended() {
    let (host, handed) = (Host::default(), Handed::default());
    let toys = registry();
    let logic = |name| Arc::clone(toys.handler(name).expect("registered"));
    let hold = Arc::new(Hold::default());
    let mut registry = crate::Registry::new();
    crate::toys::register::<Account>(&mut registry, crate::toys::account_upcaster()).unwrap();
    let ledger = HeldLedger(logic("ledger"), Arc::clone(&hold));
    let descriptor = crate::toys::generated::<crate::toys::Ledger>();
    (registry.command_handler("ledger", ledger, descriptor)).unwrap();
    registry.component_policy(Books(handed.clone())).unwrap();
    let world = World::new(registry, |settings| host.within(LIMIT, settings));
    let hub = world.hub(POLICY);
    let ledger = Cover {
        aggregate: "ledger".to_string(),
        root: Some(ledger_root()),
        edition: None,
    };
    hold.hang([&ledger]);
    world.holds(&account(), 1).await;
    past_its_limit(&host, &hold).await;
    assert_eq!((world.letters(), hold.calls()), (vec![], 1));

    hold.let_go();
    host.threads.ended();
    hub.quiet().await;
    assert_eq!(world.position(POLICY), 1);
    assert_eq!(crate::toys::pages(&*world.store, &ledger).len(), 1);
}

/// Why (C-0677, too late): what a caller waits for is not cut short by his
/// leaving. His time is his own: the projector goes on, and the event is
/// projected once it is done, with no letter and nothing done twice, with a
/// limit of its own or without.
#[tokio::test(start_paused = true)]
async fn a_caller_who_stops_waiting_does_not_end_the_handlers_work() {
    for limited in [true, false] {
        let (host, view) = (Host::default(), super::tests::Scripted::default());
        let busy = Arc::new(tokio::sync::Notify::new());
        view.0.lock().unwrap().busy = Some(Arc::clone(&busy));
        let world = World::projecting_so(&view, |settings| match limited {
            true => host.within(LIMIT, settings),
            false => settings,
        });
        world.commit(1).await;
        // Started after the commit, the hub is told of it by the caller alone.
        let hub = world.hub(PROJECTOR);
        let within = Deadline::within(Duration::from_secs(5));
        let late = hub.call(&key(), 1, within).await.expect_err("too late");
        assert_eq!(late.code, Code::DeadlineExceeded);
        busy.notify_one();
        hub.quiet().await;
        assert_eq!((world.position(PROJECTOR), view.handed()), (1, vec![0]));
        assert_eq!(world.letters(), []);
        // One that leaves without a word is the same.
        world.commit(2).await;
        {
            let key = StreamKey::try_from(&account()).unwrap();
            let mut left = std::pin::pin!(hub.call(&key, 2, Deadline::NONE));
            assert!(now(left.as_mut()).await.is_none());
        }
        busy.notify_one();
        hub.quiet().await;
        assert_eq!(world.position(PROJECTOR), 2);
        host.threads.ended();
    }
}

/// An executor that drops tasks.
#[derive(Default)]
struct Drops(Mutex<Left>);

/// What it does yet: so many tasks run to their end, and after them so many begin. The
/// rest it never begins.
struct Left {
    run: usize,
    begin: usize,
}

impl Default for Left {
    fn default() -> Left {
        let run = usize::MAX;
        Left { run, begin: 0 }
    }
}

impl angzarr_ports::Spawn for Drops {
    fn spawn(&self, mut task: BoxFuture<'static, ()>) {
        let mut left = self.0.lock().unwrap();
        if left.run > 0 {
            left.run -= 1;
            drop(tokio::spawn(task));
        } else if left.begin > 0 {
            left.begin -= 1;
            drop(tokio::spawn(async move {
                assert!(now(task.as_mut()).await.is_none(), "it is at work");
            }));
        }
    }
}

/// A projector or a policy that `scripted` is, its logic on `tasks`.
fn on(tasks: &Arc<Drops>, name: &str, scripted: &super::tests::Scripted) -> World {
    let set = |settings: Settings| {
        let settings = settings.time_with(Arc::new(Clock)).logic_within(LIMIT);
        let settings = settings.spawn_on(tasks.clone());
        settings.dead_letter_after_crashes(3)
    };
    match name {
        PROJECTOR => World::projecting_so(scripted, set),
        _ => World::reacting_so(scripted, set),
    }
}

/// Why (C-2426, C-1715; BUS-RUN-005): a program that ends drops its tasks one after
/// another, and may drop the logic's, the handler's own or that of its message's target,
/// while the handler's still runs. With a dead letter written in that moment no start would
/// give the event again: it would stay undone until an operator came upon it. The logic
/// that was at work is one try, for it may have done half; what never began is none, so
/// the last of an event's three tries is left to it.
#[tokio::test(start_paused = true)]
async fn an_event_whose_program_ends_under_its_logic_is_given_again_at_the_next_start() {
    // Long enough for more tries than an event has.
    let moment = || tokio::time::sleep(Duration::from_secs(60));
    for (name, run, begin) in [
        (PROJECTOR, 0, 0),
        (POLICY, 0, 0),
        (POLICY, 1, 0),
        (PROJECTOR, 0, 1),
        (PROJECTOR, 0, 2),
    ] {
        let tasks = Arc::new(Drops::default());
        let scripted = super::tests::Scripted::default();
        let world = on(&tasks, name, &scripted);
        world.commit(1).await;
        *tasks.0.lock().unwrap() = Left { run, begin };
        scripted.0.lock().unwrap().busy = (begin > 0).then(Arc::default);
        let ends = world.hub(name);
        moment().await;
        assert_eq!(scripted.handed().len(), run + begin, "{name}: dropped");
        assert_eq!(world.letters(), [], "{name}: the event is not given up");
        drop(ends);

        *tasks.0.lock().unwrap() = Left::default();
        scripted.0.lock().unwrap().busy = None;
        let _starts = world.hub(name);
        moment().await;
        assert_eq!(world.position(name), 1, "{name}: given again");
    }
}

/// Why: an executor that goes on and drops whatever it has begun does so for good. A
/// person has to hear of it, so the event's crashes are counted there as where a program crashes at
/// it each time.
#[tokio::test(start_paused = true)]
async fn logic_that_its_executor_always_breaks_off_leaves_a_dead_letter() {
    let tasks = Arc::new(Drops::default());
    let scripted = super::tests::Scripted::default();
    let world = on(&tasks, PROJECTOR, &scripted);
    world.commit(1).await;
    let (run, begin) = (0, usize::MAX);
    *tasks.0.lock().unwrap() = Left { run, begin };
    scripted.0.lock().unwrap().busy = Some(Arc::default());
    let _hub = world.hub(PROJECTOR);
    tokio::time::sleep(Duration::from_secs(60)).await;
    let letters = world.letters();
    assert_eq!(letters.len(), 1);
    let why = crate::toys::last_code(&letters[0]);
    assert_eq!(why, "ANGZARR_REASON_HANDLER_UNAVAILABLE");
}
