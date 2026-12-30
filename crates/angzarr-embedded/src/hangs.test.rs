//! An event handler whose logic hangs, on its hub: the event's letter at once,
//! the logic asked no second time while the first call runs, and every other
//! stream going on.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_bus::event_hub::{start, Events, Hub, Parts, StreamKey, Turned};
use angzarr_bus::Outcome;
use angzarr_ports::faulty::{Fault, FaultyStore};
use angzarr_ports::{BoxFuture, CommitNotify as _};

use super::tests::{account, key, told_by, Clock, Tasks, World, POLICY, PROJECTOR, RETRY};
use super::EventHandler;
use crate::angzarr_router::cpb;
use crate::angzarr_router::error::{Code, CodedError};
use crate::angzarr_router::policy::{caused_by, command};
use crate::angzarr_router::Deadline;
use crate::by_hand::{now, Hold, Host};
use crate::toys::prelude::*;
use crate::toys::{at, cover, ledger, ledger_root, registry, Account, AccountCmd, Named};
use crate::v1::{Cover, EventBook};
use crate::{OnRetryable, Payload as _, Settings};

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
/// with the usual few tries.
fn world(host: &Host, name: &str, handed: &Handed) -> World {
    let mut registry = registry();
    match name {
        PROJECTOR => registry.handler_projector(&["account"], View(handed.clone())),
        _ => registry.component_policy(Books(handed.clone())),
    }
    .unwrap();
    World::new(registry, usual(host))
}

/// [`LIMIT`] on `host`, with the usual few tries.
fn usual(host: &Host) -> impl FnOnce(Settings) -> Settings + '_ {
    |settings| host.within(LIMIT, settings.on_retryable(OnRetryable::default()))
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
            let when = at(n as i64);
            let book = crate::toys::command(stream.clone(), payload.into_any());
            let handled = self.kernel.handle::<Account, _>(&*self.store, book, when);
            crate::toys::accepted(handled.await.expect("handled"));
        }
    }
}

/// The hub at rest, its host's time past the limit of the call that hangs.
async fn given_up(hub: &Hub<EventHandler<MemoryStore>>, host: &Host, handed: &Handed) {
    handed.hold.asked(1).await;
    host.time.pass(LIMIT);
    hub.quiet().await;
}

/// Why (C-1538, C-2104): a thread that is blocked cannot be ended, so a second
/// call would block a second one, and so on until none is left. The person is
/// told at once, once; the stream waits, and what waited comes in its order; the
/// other streams never notice.
#[tokio::test(start_paused = true)]
async fn logic_that_hangs_is_not_asked_again_until_its_call_has_ended() {
    for name in [PROJECTOR, POLICY] {
        let (host, handed) = (Host::default(), Handed::default());
        let world = world(&host, name, &handed);
        let told = Arc::default();
        let hub = world.telling_hub(name, &told);
        handed.hold.hang([&account()]);
        world.holds(&account(), 1).await;
        given_up(&hub, &host, &handed).await;
        let letters = world.letters();
        assert_eq!(letters.len(), 1, "{name}");
        let why = crate::toys::last_code(&letters[0]);
        assert_eq!(why, "ANGZARR_REASON_HANDLER_UNAVAILABLE");
        let said = [Outcome::Tried, Outcome::DeadLettered { behind: false }];
        assert_eq!(*told.lock().unwrap(), said.map(|how| (account(), how)));

        world.holds(&account(), 2).await;
        let other = cover("account", 2);
        world.holds(&other, 1).await;
        hub.quiet().await;
        assert_eq!(handed.of(&other), [0], "{name}: the others go on");
        assert_eq!((handed.hold.calls(), handed.hold.inside()), (2, 1));
        assert_eq!(world.letters(), letters, "as it was");
        assert_eq!(told.lock().unwrap().len(), 2, "no second alert");

        handed.hold.let_go();
        host.threads.ended();
        assert_eq!(world.position(name), 0, "the late answer is nobody's");
        world.holds(&account(), 3).await;
        hub.quiet().await;
        // The first of them is the call that nobody waited for.
        assert_eq!(handed.of(&account()), [0, 0, 1, 2], "{name}");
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
    given_up(&hub, &host, &handed).await;
    let letters = world.letters();
    for asked in [hub.call(&key(), 1, Deadline::NONE), hub.backfill(&key(), 0)] {
        match asked.await.expect("answered").turned {
            Turned::Stopped(why) => assert_eq!(why.args["cause"], "still-running"),
            other => panic!("{other:?}"),
        }
    }
    assert_eq!((handed.hold.calls(), world.letters()), (1, letters));
    handed.hold.let_go();
    host.threads.ended();
}

/// Why (C-2104): a hang is trouble of one stream, not of the handler, so it does
/// not go towards suspending it.
#[tokio::test(start_paused = true)]
async fn a_hang_does_not_suspend_its_handler() {
    let (host, handed) = (Host::default(), Handed::default());
    let mut registry = registry();
    let view = View(handed.clone());
    registry.handler_projector(&["account"], view).unwrap();
    let world = World::new(registry, |settings| {
        usual(&host)(settings.suspend_after(std::num::NonZeroU32::MIN))
    });
    let hub = world.hub(PROJECTOR);
    handed.hold.hang([&account()]);
    world.holds(&account(), 1).await;
    given_up(&hub, &host, &handed).await;
    assert_eq!(world.letters().len(), 1);
    world.holds(&cover("account", 2), 1).await;
    hub.quiet().await;
    assert_eq!(handed.of(&cover("account", 2)), [0]);
    handed.hold.let_go();
    host.threads.ended();
}

/// Why: the letter is written after the call was given up, and may fail to land.
/// Were the event taken to have it all the same, its stream would stop with
/// nobody told.
#[tokio::test(start_paused = true)]
async fn a_letter_that_did_not_land_is_written_while_the_call_still_runs() {
    let (host, handed) = (Host::default(), Handed::default());
    let world = world(&host, PROJECTOR, &handed);
    let hub = |store: &Arc<FaultyStore<Arc<MemoryStore>>>| {
        let handler = EventHandler::all(&world.kernel, store).remove(0);
        let parts = Parts {
            positions: handler.positions(),
            handler: Arc::new(handler),
            events: Arc::new(Events::new(Arc::clone(store))),
            instances: std::num::NonZeroUsize::MIN,
            retry: RETRY,
        };
        told_by(
            start(PROJECTOR, parts, &Tasks, Arc::new(Clock)),
            world.store.follow(),
        )
    };
    let store = Arc::new(FaultyStore::new(Arc::clone(&world.store)));
    let hub = hub(&store);
    store.fail([Fault::Unavailable]);
    handed.hold.hang([&account()]);
    world.holds(&account(), 1).await;
    handed.hold.asked(1).await;
    host.time.pass(LIMIT);
    hub.quiet().await;
    assert_eq!((store.attempts(), world.letters().len()), (2, 1));
    assert_eq!(handed.hold.calls(), 1);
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

/// Why (BUS-STUCK-002): a hang in the application's own process is given up at
/// once, a target's as the handler's own: another try would find the same call
/// still running, and hold the policy for nothing.
#[tokio::test(start_paused = true)]
async fn a_message_whose_target_hangs_is_its_events_letter_at_once() {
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
    let world = World::new(registry, usual(&host));
    let hub = world.hub(POLICY);
    let ledger = Cover {
        aggregate: "ledger".to_string(),
        root: Some(ledger_root()),
        edition: None,
    };
    hold.hang([&ledger]);
    world.holds(&account(), 1).await;
    hold.asked(1).await;
    host.time.pass(LIMIT);
    hub.quiet().await;
    let letters = world.letters();
    assert_eq!((letters.len(), letters[0].failures), (1, 1));
    assert_eq!((handed.of(&account()), hold.calls()), (vec![0], 1));

    hold.let_go();
    host.threads.ended();
    world.holds(&account(), 2).await;
    hub.quiet().await;
    assert_eq!(world.letters(), []);
    assert_eq!(crate::toys::pages(&*world.store, &ledger).len(), 2);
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
        settings.on_retryable(OnRetryable {
            max_retries: 2,
            ..OnRetryable::default()
        })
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
/// person has to hear of it, so the event's tries end there as where a program crashes at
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
    assert_eq!(letters[0].failures, 3, "each of its tries");
    let why = crate::toys::last_code(&letters[0]);
    assert_eq!(why, "ANGZARR_REASON_HANDLER_UNAVAILABLE");
}
