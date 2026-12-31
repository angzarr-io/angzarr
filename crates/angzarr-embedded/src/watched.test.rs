//! A call of business logic held to a limit: what is answered, what is ended,
//! and what is remembered of one that cannot be.

use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_ports::trace::OpenTelemetry;
use angzarr_ports::{BoxFuture, Spawn};
use angzarr_proto::unreachable::{BROKEN_OFF, NOT_RUNNING};
use angzarr_proto::CodedError;
use angzarr_router::cpb::{self, CommandHandlerService};
use angzarr_router::Deadline;
use tracing::Instrument as _;

use super::{watched, PAST_LIMIT, STILL_RUNNING};
use crate::by_hand::{now, Hold, Host};
use crate::toys::prelude::*;
use crate::toys::{accepted, at, cover, nth, registry, Account, AccountCmd};
use crate::traced::Traced;
use crate::v1::{AngzarrReason, Cover};
use crate::{Failure, Kernel, KernelError, Payload as _, Registry, Settings};

const LIMIT: Duration = Duration::from_secs(30);
const MOMENT: Duration = Duration::from_millis(1);

/// A kernel on `host`, its logic given up after [`LIMIT`].
fn kernel(host: &Host) -> Kernel {
    Kernel::new(host.within(LIMIT, Settings::new(registry())))
}

/// `component` asked about `stream` by logic that `hold` holds.
async fn asked(
    kernel: &Kernel,
    component: &str,
    stream: &Cover,
    hold: &Arc<Hold>,
) -> Result<&'static str, CodedError> {
    let (hold, about) = (Arc::clone(hold), stream.clone());
    let call = move || async move {
        hold.enter(&about);
        Ok("answered")
    };
    watched(kernel.watch(component), stream, call).await
}

#[track_caller]
fn unavailable(error: &CodedError, component: &str, cause: &str) {
    assert_eq!(error.key, "ANGZARR_REASON_HANDLER_UNAVAILABLE");
    assert_eq!(error.args["component"], component);
    assert_eq!(error.args["cause"], cause, "which of the three it is");
}

/// Why (reason-keys.md section 10.8): whoever reads the error knows an aggregate by the
/// name of its streams, which its component's name need not be, and an event handler by
/// its own. One argument for both would hold now the one and now the other.
#[tokio::test]
async fn logic_that_hangs_is_named_as_an_aggregate_or_as_a_handler() {
    let stream = cover("account", 1);
    for (named, not) in [
        (("aggregate", "account"), "component"),
        (("component", "teller"), "aggregate"),
    ] {
        let (host, hold) = (Host::default(), Arc::new(Hold::default()));
        let kernel = kernel(&host);
        hold.hang([&stream]);
        let ask = || {
            let (hold, about) = (Arc::clone(&hold), stream.clone());
            let call = move || async move {
                hold.enter(&about);
                Ok(())
            };
            let watch = match not {
                "component" => kernel.watch_aggregate("teller"),
                _ => kernel.watch("teller"),
            };
            watched(watch, &stream, call)
        };
        let mut first = pin!(ask());
        assert!(now(first.as_mut()).await.is_none());
        hold.asked(1).await;
        host.time.pass(LIMIT);
        for (asked, cause) in [(first.await, PAST_LIMIT), (ask().await, STILL_RUNNING)] {
            let args = asked.expect_err("it hangs").args;
            assert_eq!((named.0, &*args[named.0]), named);
            assert_eq!((args.get(not), &*args["cause"]), (None, cause));
        }
        hold.let_go();
        host.threads.ended();
    }
}

/// Why (C-2104): a hang here is not tried again, for the next call would hang as well.
/// Whether it is here, only the name says, and an aggregate's is not its component's:
/// taken for that, the limits of the wrong component decide.
#[test]
fn a_hang_is_one_of_the_component_that_the_error_names() {
    let host = Host::default();
    let mut registry = Registry::new();
    let mut descriptor = crate::toys::generated::<Account>();
    descriptor.name = "teller".to_string();
    let logic = Arc::clone(
        crate::toys::registry()
            .handler("account")
            .expect("registered"),
    );
    let hold = Arc::default();
    registry
        .command_handler("account", Held { logic, hold }, descriptor)
        .unwrap();
    let settings = host.within(LIMIT, Settings::new(registry));
    let kernel = Kernel::new(settings.component_without_limit("account"));
    let told = |arg: &str, name: &str, cause: &str| {
        let args = [(arg, name), ("cause", cause)];
        let args = args.map(|(name, value)| (name.to_string(), value.to_string()));
        KernelError::Router(CodedError::spec(AngzarrReason::HandlerUnavailable, args))
    };
    for (arg, name, cause, hangs) in [
        ("component", "view", PAST_LIMIT, true),
        ("component", "view", STILL_RUNNING, true),
        ("component", "view", BROKEN_OFF, false),
        ("component", "account", PAST_LIMIT, false),
        ("aggregate", "account", PAST_LIMIT, true),
        ("aggregate", "elsewhere", PAST_LIMIT, false),
    ] {
        let error = told(arg, name, cause);
        assert_eq!(kernel.hangs(&error), hangs, "{arg} {name} {cause}");
    }
}

/// Why (ruling 492; C-2306, no limit): a host that sets no limit pays for none:
/// a task a call would be a cost, and a thread, that nobody asked for. A limit
/// that nothing can measure, or run a call beside, is none either: a time that
/// does not wait would give every call up at once.
#[tokio::test]
async fn without_a_limit_a_call_runs_in_place_and_nothing_is_spawned() {
    let host = Host::default();
    let bare = || Settings::new(registry());
    let limited = || host.within(LIMIT, bare());
    let settings = [
        bare(),
        host.within(LIMIT, bare()).logic_without_limit(),
        limited().component_without_limit("account"),
        bare().logic_within(LIMIT).spawn_on(host.threads.clone()),
        bare().logic_within(LIMIT).time_with(host.time.clone()),
    ];
    let here = std::thread::current().id();
    for settings in settings {
        let kernel = Kernel::new(settings);
        let call = move || async move { Ok(std::thread::current().id()) };
        let ran = watched(kernel.watch("account"), &cover("account", 1), call).await;
        assert_eq!(ran, Ok(here));
    }
    assert_eq!(host.threads.spawned(), 0);
}

/// Why (C-0786, C-2105): a blocked thread cannot be taken back, so whoever asked
/// is answered at the limit and no sooner, and the stream has no second thread
/// blocked while the first is. Every other stream, and the stream at every other
/// component, goes on.
#[tokio::test]
async fn a_call_that_blocks_is_given_up_and_not_made_again_until_it_has_ended() {
    let (host, hold) = (Host::default(), Arc::new(Hold::default()));
    let kernel = kernel(&host);
    let (one, other) = (cover("account", 1), cover("account", 2));
    hold.hang([&one]);
    let mut first = pin!(asked(&kernel, "account", &one, &hold));
    assert!(now(first.as_mut()).await.is_none());
    hold.asked(1).await;
    host.time.pass(LIMIT - MOMENT);
    assert!(now(first.as_mut()).await.is_none(), "it has its time");
    host.time.pass(MOMENT);
    unavailable(&first.await.unwrap_err(), "account", PAST_LIMIT);

    let again = asked(&kernel, "account", &one, &hold).await;
    unavailable(&again.unwrap_err(), "account", STILL_RUNNING);
    assert_eq!((hold.calls(), hold.inside()), (1, 1), "logic is not asked");
    assert_eq!(
        asked(&kernel, "account", &other, &hold).await,
        Ok("answered")
    );

    hold.let_go();
    host.threads.ended();
    assert_eq!(asked(&kernel, "account", &one, &hold).await, Ok("answered"));
}

/// Why: what still runs is one component's: another that reads the same stream
/// is in no trouble.
#[tokio::test]
async fn a_call_that_still_runs_holds_up_its_own_component_alone() {
    let (host, hold) = (Host::default(), Arc::new(Hold::default()));
    let kernel = kernel(&host);
    let stream = cover("account", 1);
    hold.hang([&stream]);
    {
        let mut left = pin!(asked(&kernel, "account", &stream, &hold));
        assert!(now(left.as_mut()).await.is_none());
        hold.asked(1).await;
    }
    let same = asked(&kernel, "account", &stream, &hold).await;
    unavailable(&same.unwrap_err(), "account", STILL_RUNNING);
    let call = || async { Ok("answered") };
    let other = watched(kernel.watch("audit"), &stream, call).await;
    assert_eq!(other, Ok("answered"));
    hold.let_go();
    host.threads.ended();
}

/// An executor whose tasks go on when the test says.
#[derive(Default)]
struct Kept(Mutex<Vec<BoxFuture<'static, ()>>>);

impl Spawn for Kept {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        self.0.lock().unwrap().push(task);
    }
}

impl Kept {
    /// Each task polled once; how many go on.
    async fn turn(&self) -> usize {
        let mut going_on = Vec::new();
        let tasks = std::mem::take(&mut *self.0.lock().unwrap());
        for mut task in tasks {
            if now(task.as_mut()).await.is_none() {
                going_on.push(task);
            }
        }
        let many = going_on.len();
        self.0.lock().unwrap().extend(going_on);
        many
    }
}

/// Why (fork 3): a call that only waits can be ended, so it is: at the limit, or
/// when whoever asked leaves, begun or not. Its stream is free there and then,
/// with no turn of the executor between, and its task ends at its next.
#[tokio::test]
async fn a_call_that_only_waits_is_ended_with_nothing_left_of_it() {
    let (host, tasks) = (Host::default(), Arc::new(Kept::default()));
    let settings = host.within(LIMIT, Settings::new(registry()));
    let kernel = Kernel::new(settings.spawn_on(tasks.clone()));
    let stream = cover("account", 1);
    for (begun, at_the_limit) in [(true, true), (true, false), (false, true), (false, false)] {
        let logic = Arc::new(());
        let held = Arc::clone(&logic);
        let call = move || async move {
            let _held = held;
            std::future::pending::<()>().await;
            Ok(())
        };
        {
            let mut asked = pin!(watched(kernel.watch("account"), &stream, call));
            assert!(now(asked.as_mut()).await.is_none());
            if begun {
                assert_eq!(tasks.turn().await, 1, "it waits");
            }
            if at_the_limit {
                host.time.pass(LIMIT);
                unavailable(&asked.await.unwrap_err(), "account", PAST_LIMIT);
            }
        }
        assert_eq!(Arc::strong_count(&logic), 1, "dropped by now");
        let call = || async { Ok(()) };
        let mut next = pin!(watched(kernel.watch("account"), &stream, call));
        assert!(now(next.as_mut()).await.is_none(), "made, not refused");
        assert_eq!(tasks.turn().await, 0);
        assert_eq!(next.await, Ok(()));
    }
}

/// Why (C-1714): on a task of its own a panic would end the task, and whoever
/// asked would wait for the limit. It is answered as a crash, as in place.
#[tokio::test]
async fn a_call_that_panics_is_a_crash() {
    let host = Host::default();
    let panics = || async { panic!("a toy's crash") };
    let stream = cover("account", 1);
    let crashed: Result<(), _> = watched(kernel(&host).watch("account"), &stream, panics).await;
    assert_eq!(crashed, Err(CodedError::panicked()));
}

/// Why (reason-keys.md section 10.8): a program ends, and drops its tasks. Whoever still
/// asks has to know whether the logic was given the call: if it was, it may have done half
/// of its work.
#[tokio::test]
async fn a_dropped_call_was_never_begun_or_broke_off() {
    for (begun, cause) in [(false, NOT_RUNNING), (true, BROKEN_OFF)] {
        let (host, tasks) = (Host::default(), Arc::new(Kept::default()));
        let settings = host.within(LIMIT, Settings::new(registry()));
        let kernel = Kernel::new(settings.spawn_on(tasks.clone()));
        let stream = cover("account", 1);
        let call = || std::future::pending::<Result<(), CodedError>>();
        let mut asked = pin!(watched(kernel.watch("account"), &stream, call));
        assert!(now(asked.as_mut()).await.is_none());
        if begun {
            assert_eq!(tasks.turn().await, 1, "it waits");
        }
        tasks.0.lock().unwrap().clear();
        unavailable(&asked.await.unwrap_err(), "account", cause);
    }
}

/// Why: whatever the logic holds is dropped with it, and a destructor may panic.
/// Whoever asked is told of a crash, and one who left of nothing: a panic that
/// went through him would end his own task.
#[tokio::test]
async fn a_call_whose_destructor_panics_is_a_crash_and_reaches_nobody() {
    struct Panics;
    impl Drop for Panics {
        fn drop(&mut self) {
            if !std::thread::panicking() {
                panic!("a toy's destructor");
            }
        }
    }
    let (host, tasks) = (Host::default(), Arc::new(Kept::default()));
    let settings = host.within(LIMIT, Settings::new(registry()));
    let kernel = Kernel::new(settings.spawn_on(tasks.clone()));
    let stream = cover("account", 1);
    let kept = Panics;
    let answers = move || async move {
        let _kept = &kept;
        Ok(())
    };
    let answered: Result<(), _> = watched(None, &stream, answers).await;
    assert_eq!(answered, Err(CodedError::panicked()), "in place");

    let waits = || async {
        let _panics = Panics;
        std::future::pending::<Result<(), CodedError>>().await
    };
    let watch = || kernel.watch("account");
    let mut given_up = pin!(watched(watch(), &stream, waits));
    assert!(now(given_up.as_mut()).await.is_none());
    assert_eq!(tasks.turn().await, 1, "it waits");
    host.time.pass(LIMIT);
    assert_eq!(given_up.await, Err(CodedError::panicked()));

    {
        let mut left = pin!(watched(watch(), &stream, waits));
        assert!(now(left.as_mut()).await.is_none());
        assert_eq!(tasks.turn().await, 1, "it waits");
    }
    assert_eq!(tasks.turn().await, 0, "ended");

    // Left while its thread is in the logic, which the host's executor then drops.
    let [entered, gone] = [(); 2].map(|()| Arc::new(std::sync::Barrier::new(2)));
    let inside = [&entered, &gone].map(Arc::clone);
    let blocks = move || async move {
        let _panics = Panics;
        std::future::poll_fn(|_| {
            for met in &inside {
                met.wait();
            }
            std::task::Poll::<Result<(), CodedError>>::Pending
        })
        .await
    };
    let mut left = Box::pin(watched(watch(), &stream, blocks));
    assert!(now(left.as_mut()).await.is_none());
    std::thread::scope(|threads| {
        threads.spawn(|| crate::testing::block_on_ready(tasks.turn()));
        entered.wait();
        drop(left);
        gone.wait();
    });
    assert_eq!(tasks.turn().await, 0, "ended, and its panic with it");
}

/// Why (ctxloom's StillHeld): an application that is answered may close what its
/// logic holds, so nothing of the call holds the logic by then.
#[tokio::test]
async fn whoever_is_answered_has_the_logics_last_handle() {
    let host = Host::default();
    let kernel = kernel(&host);
    let logic = Arc::new(());
    let held = Arc::clone(&logic);
    let call = move || async move {
        drop(held.clone());
        Ok(())
    };
    let answered = watched(kernel.watch("account"), &cover("account", 1), call).await;
    assert_eq!(answered, Ok(()));
    assert_eq!(Arc::strong_count(&logic), 1);
}

// ------------------------------------------------------- an aggregate's call

/// The account's logic, held by `hold`.
struct Held {
    logic: Arc<dyn CommandHandlerService>,
    hold: Arc<Hold>,
}

impl CommandHandlerService for Held {
    fn handle<'a>(
        &'a self,
        request: &'a cpb::HandleCall,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        let stream = request.command.cover.as_ref();
        self.hold.enter(stream.expect("a command of a stream"));
        self.logic.handle(request, deadline)
    }

    fn record<'a>(
        &'a self,
        request: &'a cpb::RecordCall,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        self.logic.record(request, deadline)
    }
}

/// The toys' account alone, its logic held by `hold`.
fn holding(hold: &Arc<Hold>) -> Registry {
    let toys = registry();
    let logic = Arc::clone(toys.handler("account").expect("registered"));
    let held = Held {
        logic,
        hold: Arc::clone(hold),
    };
    let mut registry = Registry::new();
    let descriptor = crate::toys::generated::<Account>();
    registry
        .command_handler("account", held, descriptor)
        .unwrap();
    registry
}

/// Why (C-0786, C-2123; review M2): what is the caller's to answer does not
/// change with a limit set: accepted, and the refusal its handler made, typed.
#[tokio::test]
async fn an_answer_is_the_same_with_a_limit() {
    let host = Host::default();
    let kernel = kernel(&host);
    let store = MemoryStore::new();
    let handled = kernel.handle::<Account, _>(&store, nth(1), at(1)).await;
    accepted(handled.expect("handled"));
    let refused = crate::toys::command(cover("account", 1), AccountCmd::Withdraw(1_000).into_any());
    let answered = kernel.handle_any(&store, refused, at(2)).await;
    let refused = crate::toys::refused(answered.expect("answered"));
    assert!(refused.rejection::<crate::toys::Refused>().is_some());
    assert_eq!(host.threads.spawned(), 2, "each on a task of its own");
}

/// Why (C-0786): the sender is told that the same again may help, once: angzarr
/// tries a hang no second time by itself, for that would hold the caller for as
/// many limits more. Nothing is recorded, also when the logic answers later.
#[tokio::test]
async fn a_command_whose_logic_hangs_is_answered_at_the_limit_and_recorded_once_later() {
    let (host, hold) = (Host::default(), Arc::new(Hold::default()));
    let kernel = Kernel::new(host.within(LIMIT, Settings::new(holding(&hold))));
    let store = MemoryStore::new();
    let stream = cover("account", 1);
    hold.hang([&stream]);
    let failed = |answered: Result<crate::Answer, Failure<_>>, cause: &str| match answered {
        Err(Failure::Kernel(KernelError::HandlerUnavailable {
            stream: of,
            cause: met,
            ..
        })) => {
            assert_eq!((*of, &*met), (cover("account", 1), cause));
        }
        other => panic!("unavailable, not {:?}", other.map(drop)),
    };
    {
        let when = at(1);
        let mut call = pin!(kernel.handle::<Account, _>(&store, nth(1), when));
        assert!(now(call.as_mut()).await.is_none());
        hold.asked(1).await;
        host.time.pass(LIMIT);
        failed(call.await, PAST_LIMIT);
    }
    failed(
        kernel.handle::<Account, _>(&store, nth(1), at(2)).await,
        STILL_RUNNING,
    );
    assert_eq!(hold.calls(), 1);
    hold.let_go();
    host.threads.ended();
    assert_eq!(crate::toys::pages(&store, &stream), [], "nobody waited");
    let again = kernel.handle::<Account, _>(&store, nth(1), at(3)).await;
    accepted(again.expect("handled"));
}

// ------------------------------------------------------------------ in a trace

/// Why (C-2400): with a limit the logic runs on a task of its own, as it does by
/// default. A step that an author opens in it is of the request that it is asked for.
#[tokio::test]
async fn a_step_of_the_logics_own_stands_where_the_logic_is_asked() {
    let traced = Traced::new();
    let _installed = tracing::dispatcher::set_default(&traced.dispatch());
    let host = Host::default();
    let settings = host.within(LIMIT, Settings::new(registry()));
    let kernel = Kernel::new(settings.spawn_on(Arc::new(crate::event_handler::tests::Tasks)));
    let call = || async {
        drop(tracing::info_span!("its own"));
        Ok(())
    };
    let stream = cover("account", 1);
    let asked = watched(kernel.watch("account"), &stream, call);
    let asked = asked.instrument(tracing::info_span!("asks")).await;
    assert_eq!(asked, Ok(()));
    let its_own = traced.named("its own").remove(0);
    assert_eq!(its_own.under, Some(traced.named("asks")[0].id));
}

/// Why (C-2407): a command is answered at its limit though the logic hangs, and whoever
/// looks why it took so long needs its step then. One that comes out when the logic
/// ends never does, for logic that hangs for good.
#[tokio::test]
async fn the_step_of_a_command_ends_with_its_answer_though_the_logic_hangs() {
    let traced = Traced::new();
    let _installed = tracing::dispatcher::set_default(&traced.dispatch());
    let (host, hold) = (Host::default(), Arc::new(Hold::default()));
    let settings = Settings::new(holding(&hold)).traces(Arc::new(OpenTelemetry));
    let kernel = Kernel::new(host.within(LIMIT, settings));
    let store = MemoryStore::new();
    hold.hang([&cover("account", 1)]);
    let mut asked = pin!(kernel.handle::<Account, _>(&store, nth(1), at(1)));
    assert!(now(asked.as_mut()).await.is_none());
    hold.asked(1).await;
    host.time.pass(LIMIT);
    assert!(asked.await.is_err());
    assert_eq!(hold.inside(), 1, "it hangs still");
    let command = traced.named("command");
    assert_eq!(command.len(), 1, "{:?}", traced.steps());

    hold.let_go();
    host.threads.ended();
    let decide = traced.named("decide").remove(0);
    assert_eq!(decide.under, Some(command[0].id));
    assert_eq!(decide.trace, command[0].trace);
}
