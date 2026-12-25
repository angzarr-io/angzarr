//! A component on tasks: whose the tasks are, what its notices do beside its
//! calls, and that it ends whole, whatever ends first. The calls' own
//! contract is beside the client (`component/local.test.rs`); what runs next
//! is beside the lanes (`component/lanes.test.rs`).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::{BoxFuture, CommitSignal, Spawn, Touched};
use angzarr_proto::google::rpc::Code;
use angzarr_proto::v1::AngzarrReason;
use angzarr_proto::CodedError;

use super::fixture::{
    at_once, dispatcher, ended, held, ledger, poll_once, some, unreachable_target, Book, Gated,
    ManualTime, Rig, COMPONENT,
};
use super::local_pool::LocalPool;
use super::{start, Behind, Deadline, Hold, Limits};

const SECOND: Duration = Duration::from_secs(1);

/// `answer` says the component has stopped.
fn assert_stopped(answer: Option<Result<u32, CodedError>>) {
    let refused = answer.expect("answered").expect_err("it has stopped");
    assert_eq!(refused.key, AngzarrReason::ComponentStopped.as_str_name());
}

/// The host's spawner, counted.
struct Counting {
    inner: Arc<dyn Spawn>,
    spawned: AtomicUsize,
}

impl Spawn for Counting {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        self.spawned.fetch_add(1, Ordering::SeqCst);
        self.inner.spawn(task);
    }
}

/// Why: the library principle (CLAUDE.md, IoC): angzarr starts no runtime
/// and no task of its own. A component's dispatcher and its instances are
/// spawned through the host's spawner when it starts, and none after (one
/// task per instance, the owner's D6: a blocking instance stalls only
/// itself); and nothing runs until the host's executor runs.
#[test]
fn a_components_tasks_are_spawned_only_through_the_hosts_spawner() {
    let mut pool = LocalPool::new();
    let counting = Counting {
        inner: pool.spawner(),
        spawned: AtomicUsize::new(0),
    };
    let gated = Arc::new(Gated::default());
    let limits = Limits {
        instances: some(3),
        waiting: 4,
    };
    let events = CommitSignal::new().follow();
    let time = Arc::new(ManualTime::default());
    let running = start(COMPONENT, gated.clone(), events, limits, &counting, time);
    assert_eq!(
        counting.spawned.load(Ordering::SeqCst),
        4,
        "a dispatcher and three instances"
    );
    let client = running.client();
    let mut calls: Vec<_> = (1..=3)
        .map(|id| client.call(ledger(id as u8), id, Deadline::NONE))
        .collect();
    for call in &mut calls {
        assert!(poll_once(call).is_pending());
    }
    assert!(
        gated.started().is_empty(),
        "nothing runs off the host's executor"
    );

    pool.run_until_stalled();

    assert_eq!(gated.started(), [1, 2, 3]);
    assert_eq!(
        counting.spawned.load(Ordering::SeqCst),
        4,
        "a call spawns no task"
    );
}

/// Why: a busy component must not lose an event. A call can be refused, for
/// its caller hears of it and makes it again; nobody would hear of a refused
/// notice. So with every instance busy and every place taken, each stream
/// told of is still handed once an instance is free: once, at its highest
/// head, however often it was told of.
#[test]
fn a_notice_is_never_refused_for_room() {
    let (_running, mut rig) = Rig::new(1, 1);
    let calls = [rig.ask(1, 1)];
    rig.run();
    let _waiting = rig.ask(1, 2);
    rig.run();
    let refused = rig.ask(1, 3);
    rig.run();
    let refused = refused.take().expect("answered");
    let refused = refused.expect_err("no room for a call");
    assert_eq!(refused.key, AngzarrReason::ComponentBusy.as_str_name());

    for head in 1..=1000 {
        rig.wrote(7, head);
        rig.run();
    }
    rig.wrote(8, 5);
    rig.run();
    assert!(rig.gated.handed().is_empty(), "the one instance is busy");

    rig.gated.open(1);
    rig.gated.open(2);
    rig.run();

    assert_eq!(calls[0].take(), Some(Ok(1)));
    assert_eq!(
        rig.gated.handed(),
        [(ledger(7), 1000), (ledger(8), 5)],
        "each stream once, at its highest head"
    );
}

/// Why: an instance that has come free takes a call, though its caller is heard
/// before the instance is. Refused as busy then, a call would be turned away by a
/// component with nothing to do. One free instance takes one call, no more.
#[test]
fn an_instance_just_free_takes_a_call_that_is_heard_with_it() {
    let (_running, mut rig) = Rig::new(0, 1);
    let first = rig.ask(1, 1);
    rig.run();
    let mut calls = [2, 3].map(|id| rig.client.call(ledger(id as u8), id, Deadline::NONE));
    rig.gated.open(1);
    for call in &mut calls {
        assert!(poll_once(call).is_pending());
    }
    let calls = calls.map(|call| rig.pool.spawn_watched(call));
    rig.gated.open(2);
    rig.run();
    assert_eq!(first.take(), Some(Ok(1)));
    let [taken, refused] = calls.map(|call| call.take().expect("answered"));
    assert_eq!(taken, Ok(2));
    let refused = refused.expect_err("no room for two");
    assert_eq!(refused.key, AngzarrReason::ComponentBusy.as_str_name());
}

/// Why: a stream takes one call at a time, so an instance that comes free is of no
/// use to a call whose stream is taken, or has a call waiting already. Let in
/// because of that instance, one call more waits than the host allows, and its
/// caller, told nothing, waits as long as the stream is busy.
#[test]
fn an_instance_just_free_makes_no_room_for_a_call_it_cannot_take() {
    for (streams, taken) in [([1, 1], 0), ([4, 4], 1)] {
        let (_running, mut rig) = Rig::new(0, 3);
        let _busy = [1, 2, 3].map(|n| rig.ask(n, u32::from(n)));
        rig.run();
        rig.gated.open(2);
        rig.gated.open(3);
        let mut call = 3;
        let calls = streams.map(|stream| {
            call += 1;
            rig.client.call(ledger(stream), call, Deadline::NONE)
        });
        let calls = calls.map(|mut call| {
            assert!(poll_once(&mut call).is_pending());
            rig.pool.spawn_watched(call)
        });
        rig.run();
        let refused = calls.each_ref().map(|call| call.take());
        let refused = refused.into_iter().flatten().map(|call| {
            let refused = call.expect_err("no room");
            assert_eq!(refused.key, AngzarrReason::ComponentBusy.as_str_name());
        });
        assert_eq!(refused.count(), 2 - taken, "{streams:?}");
    }
}

/// What each of `calls` is refused with, made in the one moment in which stream 2's
/// instance comes free: one call may wait, of two instances the other has stream 1,
/// and `before` were made before that moment. A stream given with `false` is that of
/// a caller who leaves in the same moment.
fn beside_a_freed_instance(before: &[u8], calls: &[(u8, bool)]) -> Vec<bool> {
    let (_running, mut rig) = Rig::new(1, 2);
    let _busy = [1, 2].map(|n| rig.ask(n, u32::from(n)));
    rig.run();
    let _waits: Vec<_> = before.iter().map(|n| rig.ask(*n, 10)).collect();
    rig.run();
    rig.gated.open(2);
    let mut call = 20;
    let made = calls.iter().filter_map(|(stream, stays)| {
        call += 1;
        let mut call = rig.client.call(ledger(*stream), call, Deadline::NONE);
        assert!(poll_once(&mut call).is_pending());
        stays.then_some(call)
    });
    let made: Vec<_> = made.collect();
    let made = made.into_iter().map(|call| rig.pool.spawn_watched(call));
    let made: Vec<_> = made.collect();
    rig.run();
    let refused = made.iter().map(|call| {
        let refused = call.take()?.expect_err("nothing has ended");
        assert_eq!(refused.key, AngzarrReason::ComponentBusy.as_str_name());
        Some(())
    });
    refused.map(|refused| refused.is_some()).collect()
}

/// Why: a call that starts on an instance just free does not wait. Counted as one that
/// does, it takes the room of a call that has to, which is then told busy though
/// nothing waits. Nor is a call given more room than there is.
#[test]
fn a_call_that_starts_on_an_instance_just_free_takes_no_room_to_wait() {
    let (stays, leaves) = (true, false);
    let both = [false, false];
    assert_eq!(
        beside_a_freed_instance(&[], &[(1, stays), (3, stays)]),
        both
    );
    assert_eq!(
        beside_a_freed_instance(&[], &[(3, stays), (1, stays)]),
        both
    );
    let one_waits = beside_a_freed_instance(&[], &[(3, stays), (1, stays), (1, stays)]);
    assert_eq!(one_waits, [false, false, true]);
    let two_can_start = beside_a_freed_instance(&[], &[(3, stays), (4, stays), (5, stays)]);
    assert_eq!(two_can_start, [false, false, true], "one of them does");
    let waited_for_it = beside_a_freed_instance(&[2], &[(1, stays), (1, stays)]);
    assert_eq!(waited_for_it, [false, true]);
    let left = beside_a_freed_instance(&[], &[(3, leaves), (1, stays), (1, stays)]);
    assert_eq!(left, [false, true]);
}

/// Why: a held stream frees its instance and is tried again with no further
/// event, call or person: its delay ends on the host's timer. The attempt is
/// told what it follows, so the step can lengthen the delay.
#[test]
fn a_held_stream_is_tried_again_once_its_delay_has_passed() {
    let (_running, mut rig) = Rig::new(1, 1);
    rig.gated.book(Book::Comes(held(5 * SECOND)));
    rig.wrote(1, 3);
    rig.run();
    rig.wrote(2, 1);
    rig.run();
    assert_eq!(
        rig.gated.handed(),
        [(ledger(1), 3), (ledger(2), 1)],
        "the instance is another stream's meanwhile"
    );

    rig.time.pass(4 * SECOND);
    rig.run();
    assert_eq!(rig.gated.handed().len(), 2, "not before its delay");
    rig.time.pass(SECOND);
    rig.run();

    let hold = Hold {
        failures: 1,
        error: unreachable_target(),
    };
    let again = Behind {
        stream: ledger(1),
        head: 3,
        look: true,
        hold: Some(hold),
    };
    assert_eq!(rig.gated.last_handed(), again);
}

/// Why: a hold that ends sooner than the one slept for must end the sleep
/// sooner, or a short delay waits out another stream's long one.
#[test]
fn a_shorter_hold_does_not_wait_for_a_longer_one() {
    let (_running, mut rig) = Rig::new(1, 1);
    rig.gated.book(Book::Comes(held(60 * SECOND)));
    rig.gated.book(Book::Comes(held(SECOND)));
    rig.wrote(1, 1);
    rig.run();
    rig.wrote(2, 1);
    rig.run();

    rig.time.pass(SECOND);
    rig.run();

    let handed = rig.gated.handed();
    assert_eq!(handed, [(ledger(1), 1), (ledger(2), 1), (ledger(2), 1)]);
    rig.time.pass(59 * SECOND);
    rig.run();
    assert_eq!(rig.gated.handed().len(), 4, "and the longer one ends too");
}

/// Why: the host's clock is a wall clock, and a wall clock can be set back.
/// The delay is what passed, not what the clock says: were it read again
/// after the sleep, an hour's correction would hold the stream an hour more.
#[test]
fn a_clock_set_back_does_not_lengthen_a_hold() {
    let (_running, mut rig) = Rig::new(1, 1);
    rig.gated.book(Book::Comes(held(5 * SECOND)));
    rig.wrote(1, 1);
    rig.run();

    rig.time.set_back(3600 * SECOND);
    rig.time.pass(5 * SECOND);
    rig.run();

    assert_eq!(rig.gated.handed().len(), 2, "tried again on time");
}

/// Why: a panic is one step's failure. Its caller hears of it as gRPC's
/// would (UNAVAILABLE, caused by HANDLER_PANICKED) instead of waiting for ever,
/// and the instance goes on: were it lost, each panic would leave the
/// component one instance fewer until it silently did nothing.
#[test]
fn a_call_whose_step_panics_is_answered_and_the_instance_goes_on() {
    let (running, mut rig) = Rig::new(2, 1);
    rig.gated.panics(1);
    let panicked = rig.ask(1, 1);
    let next = rig.ask(1, 2);
    rig.gated.open(1);
    rig.gated.open(2);

    rig.run();

    let panicked = panicked.take().expect("answered").expect_err("a panic");
    assert_eq!(panicked, CodedError::panicked());
    assert_eq!(panicked.code, Code::Unavailable, "it may be sent again");
    assert_eq!(next.take(), Some(Ok(2)), "the stream's next call runs");
    assert_eq!(running.lost(), 0);
}

/// Why: nobody waits for a book, so its panic must be kept where it is seen:
/// the stream is held under the panic's error, which its next attempt, and a
/// stop's report, are given. It is not forgotten (an event lost in silence)
/// nor tried again at once (a busy loop).
#[test]
fn a_book_whose_step_panics_holds_its_stream_with_the_panic() {
    let (_running, mut rig) = Rig::new(1, 1);
    rig.gated.book(Book::Panics);
    rig.wrote(1, 4);
    rig.run();
    assert_eq!(rig.gated.handed().len(), 1, "not again at once");

    rig.time.pass(SECOND);
    rig.run();

    let hold = Hold {
        failures: 1,
        error: CodedError::panicked(),
    };
    assert_eq!(rig.gated.last_handed().hold, Some(hold));
}

/// Why: a panic after other failures is one more in the row: its delay goes
/// on from theirs, or a step that fails and panics in turn is tried every
/// second for ever.
#[test]
fn a_panic_on_a_held_stream_goes_on_from_the_failures_before_it() {
    let (_running, mut rig) = Rig::new(1, 1);
    rig.gated.book(Book::Comes(held(SECOND)));
    rig.gated.book(Book::Panics);
    rig.wrote(1, 4);
    rig.run();
    rig.time.pass(SECOND);
    rig.run();
    rig.time.pass(SECOND);
    rig.run();
    assert_eq!(rig.gated.handed().len(), 2, "the second delay is longer");
    rig.time.pass(SECOND);
    rig.run();

    let hold = rig.gated.last_handed().hold.expect("it was held");
    assert_eq!((hold.failures, hold.error), (2, CodedError::panicked()));
}

/// Why: the host's executor may drop a task (a runtime shut down, a task
/// aborted) in the middle of a step. The caller must not wait for ever, the
/// stream must not stay taken for ever, and the host must be able to see
/// that the component is an instance short.
#[test]
fn an_instance_dropped_during_a_call_answers_its_caller_and_frees_its_stream() {
    let (running, mut rig) = Rig::new(4, 2);
    let cut = rig.ask(1, 1);
    rig.run();
    let next = rig.ask(1, 2);
    rig.gated.open(2);
    rig.run();
    assert_eq!(rig.gated.started(), [1]);

    rig.pool.abort(0);
    rig.run();

    assert_stopped(cut.take());
    assert_eq!(next.take(), Some(Ok(2)), "on the instance left");
    assert_eq!(running.lost(), 1);
}

/// Why: an instance with nothing to do can be dropped as well. Work given to
/// it from then on would never be done, and its stream never freed.
#[test]
fn an_idle_instance_dropped_is_given_nothing_more() {
    let (running, mut rig) = Rig::new(4, 2);
    rig.run();
    rig.pool.abort(0);
    rig.run();
    rig.gated.open(1);
    rig.gated.open(2);

    let calls = [rig.ask(1, 1), rig.ask(2, 2)];
    rig.run();

    let answers = calls.each_ref().map(|call| call.take());
    assert_eq!(answers, [Some(Ok(1)), Some(Ok(2))]);
    assert_eq!(running.lost(), 1);
}

/// Why: the same where the call is heard with the loss of the instance. Given to
/// it, the call is answered that the component stopped, while another instance is
/// free.
#[test]
fn a_call_heard_with_the_loss_of_an_idle_instance_goes_to_another() {
    let (_running, mut rig) = Rig::new(4, 2);
    rig.run();
    rig.pool.abort(0);
    rig.gated.open(1);
    let mut call = rig.client.call(ledger(1), 1, Deadline::NONE);
    assert!(poll_once(&mut call).is_pending());
    let call = rig.pool.spawn_watched(call);
    rig.run();
    assert_eq!(call.take(), Some(Ok(1)));
}

/// Why: a notice has no caller to make it again: the book of an instance
/// that was dropped goes to another, or its event is lost in silence.
#[test]
fn an_instance_dropped_during_a_book_leaves_the_book_to_another() {
    let (running, mut rig) = Rig::new(1, 2);
    rig.gated.book(Book::Waits(9));
    rig.wrote(1, 3);
    rig.run();

    rig.pool.abort(0);
    rig.run();

    assert_eq!(rig.gated.handed(), [(ledger(1), 3), (ledger(1), 3)]);
    let stopped = rig.pool.spawn_watched(running.stop());
    rig.run();
    let stopped = stopped.take().expect("the stop ended");
    assert_eq!((stopped.unhandled, stopped.lost), (vec![], 1));
}

/// Why: with no instance left nothing can ever run, so to go on accepting
/// calls would be to hang every caller. Each is answered, waiting or new, and
/// the events not handled are named.
#[test]
fn a_component_whose_every_instance_was_dropped_is_stopped() {
    let (running, mut rig) = Rig::new(4, 1);
    let cut = rig.ask(1, 1);
    let waiting = rig.ask(2, 2);
    rig.run();
    rig.wrote(3, 6);
    rig.run();

    rig.pool.abort(0);
    rig.run();

    assert_stopped(cut.take());
    assert_stopped(waiting.take());
    let refused = at_once(rig.client.call(ledger(1), 3, Deadline::NONE));
    assert_stopped(Some(refused));
    assert_eq!(rig.pool.live(), 0);
    let stopped = rig.pool.spawn_watched(running.stop());
    rig.run();
    let owed = Behind {
        stream: ledger(3),
        head: 6,
        look: true,
        hold: None,
    };
    let stopped = stopped.take().expect("the stop ended");
    assert_eq!((stopped.unhandled, stopped.lost), (vec![owed], 1));
}

/// Why: the dispatcher is the only way in, so its loss is the component's.
/// A step already running still ends and answers; everyone else is told at
/// once; and what it owed, the book being handed included, is still named.
#[test]
fn a_component_whose_dispatcher_was_dropped_is_stopped_and_names_what_it_owed() {
    let (running, mut rig) = Rig::new(4, 2);
    rig.gated.book(Book::Waits(9));
    rig.wrote(3, 6);
    rig.run();
    let runs = rig.ask(1, 1);
    rig.run();
    let waiting = rig.ask(2, 2);
    rig.run();

    rig.pool.abort(dispatcher(2));
    rig.run();

    assert_stopped(waiting.take());
    let refused = at_once(rig.client.call(ledger(1), 3, Deadline::NONE));
    assert_stopped(Some(refused));
    rig.gated.open(1);
    rig.gated.open(9);
    let stopped = rig.pool.spawn_watched(running.stop());
    rig.run();
    assert_eq!(runs.take(), Some(Ok(1)), "what ran is answered");
    let stopped = stopped.take().expect("the stop ends");
    let owed: Vec<_> = stopped
        .unhandled
        .iter()
        .map(|b| (&b.stream, b.head))
        .collect();
    assert_eq!((owed, stopped.lost), (vec![(&ledger(3), 6)], 1));
    assert_eq!(rig.pool.live(), 0, "and no task stays behind");
}

/// Why: a host that shuts its runtime down drops tasks it never ran. They
/// must be told of as well, or a stop awaited on another runtime never ends.
#[test]
fn tasks_dropped_before_they_ever_ran_still_end_the_stop() {
    let (running, mut rig) = Rig::new(1, 1);
    rig.pool.abort(0);
    rig.pool.abort(dispatcher(1));

    let stopped = at_once(running.stop());

    assert_eq!((stopped.unhandled, stopped.lost), (vec![], 1));
}

/// Why: a commit lands and its component's task is dropped before it hears of
/// it. The stop's report is where such an event is still named; left out, the
/// host would believe that nothing is owed.
#[test]
fn a_stream_told_of_and_never_heard_of_is_named_by_the_stop() {
    let (running, mut rig) = Rig::new(1, 1);
    rig.wrote(1, 3);
    rig.pool.abort(dispatcher(1));

    let stopped = at_once(running.stop());

    let owed = Behind {
        stream: ledger(1),
        head: 3,
        look: true,
        hold: None,
    };
    assert_eq!(stopped.unhandled, [owed]);
}

/// Why: accepting a call is a promise to answer it (Q16), and the promise
/// must hold where the two race: calls made before the stop, none of them
/// yet seen by the dispatcher, are served; one made after it is not.
#[test]
fn a_stop_serves_the_calls_made_before_it_and_none_made_after() {
    let (running, mut rig) = Rig::new(4, 1);
    for id in 1..=2 {
        rig.gated.open(id);
    }
    let mut before = rig.client.call(ledger(1), 1, Deadline::NONE);
    let mut second = rig.client.call(ledger(1), 2, Deadline::NONE);
    assert!(poll_once(&mut before).is_pending());
    assert!(poll_once(&mut second).is_pending());

    let stop = running.stop();
    let after = at_once(rig.client.call(ledger(1), 3, Deadline::NONE));

    assert_stopped(Some(after));
    let stopped = rig.pool.spawn_watched(stop);
    rig.run();
    assert!(stopped.take().is_some());
    assert_eq!((at_once(before), at_once(second)), (Ok(1), Ok(2)));
}

/// Why: a stop starts nothing that nobody waits for, and must not wait for a
/// hold that may last for ever. What it leaves is not lost: the stop names
/// each stream, how far it is owed and why it was held, for the host to save
/// and to warn of (ruling 75).
#[test]
fn a_stop_names_the_streams_it_leaves_and_why() {
    let (running, mut rig) = Rig::new(1, 1);
    rig.gated.book(Book::Comes(held(3600 * SECOND)));
    rig.gated.book(Book::Waits(9));
    rig.wrote(1, 3);
    rig.run();
    rig.wrote(2, 1);
    rig.run();
    rig.wrote(3, 8);
    rig.run();
    let stopped = rig.pool.spawn_watched(running.stop());
    rig.run();
    assert!(stopped.take().is_none(), "stream 2's book is being handed");
    rig.wrote(4, 2);
    rig.run();
    rig.gated.open(9);
    rig.run();

    let stopped = stopped.take().expect("the hold is not waited for");
    let mut left = stopped.unhandled;
    left.sort_by_key(|behind| behind.head);
    let heads: Vec<_> = left.iter().map(|b| (&b.stream, b.head)).collect();
    assert_eq!(
        heads,
        [(&ledger(4), 2), (&ledger(1), 3), (&ledger(3), 8)],
        "one told of during the stop included, one finished not"
    );
    let errors: Vec<_> = (left.iter())
        .map(|b| b.hold.as_ref().map(|hold| &hold.error))
        .collect();
    assert_eq!(errors, [None, Some(&unreachable_target()), None]);
    assert_eq!(rig.gated.handed().len(), 2, "none was started");
    assert_eq!(rig.pool.live(), 0);
}

/// Why: a host gives a stop so much time and no more. A step that waits for
/// something that never comes, a book's or a call's, is dropped then: its
/// caller hears that the component stopped, and its stream is still owed.
#[test]
fn a_stop_whose_time_is_up_drops_the_steps_that_run_and_owes_their_streams() {
    let (running, mut rig) = Rig::new(2, 1);
    rig.gated.book(Book::Waits(9));
    rig.wrote(1, 3);
    let mut calls = [2, 3].map(|n| {
        let mut call = rig.client.call(ledger(n), n.into(), Deadline::NONE);
        assert!(poll_once(&mut call).is_pending());
        call
    });
    rig.run();
    let cut = running.cut();
    let stopped = rig.pool.spawn_watched(running.stop());
    rig.run();
    assert!(stopped.take().is_none(), "it waits for its steps");

    cut.fire();
    rig.run();
    let left = stopped.take().expect("it waits no longer").unhandled;
    let owed: Vec<_> = left.iter().map(|b| (&b.stream, b.head)).collect();
    assert_eq!(owed, [(&ledger(1), 3)]);
    assert_eq!(rig.gated.dropped(), [2], "the call begun, with the book");
    calls.each_mut().into_iter().for_each(|call| {
        let std::task::Poll::Ready(answer) = poll_once(call) else {
            panic!("its caller waits for nothing");
        };
        assert_stopped(Some(answer));
    });
    assert_eq!(rig.pool.live(), 0);
}

/// Why: a host that drops the component without stopping it (an error on its
/// way up) must not leave its tasks running with nobody to stop them. A
/// client still held does not keep it alive: it is told.
#[test]
fn a_component_dropped_is_stopped() {
    let (running, mut rig) = Rig::new(1, 2);
    rig.run();

    drop(running);
    rig.run();

    assert_eq!(rig.pool.live(), 0);
    let refused = at_once(rig.client.call(ledger(1), 1, Deadline::NONE));
    assert_stopped(Some(refused));
}

/// Why: a synchronous call to a projector and the commit's own notice carry
/// the same events. In one lane they never run side by side, and the one
/// that comes second reads from the position the first left, so an event is
/// handed once: the notice's turn finds nothing.
#[test]
fn a_call_and_the_notice_of_the_same_events_do_not_run_side_by_side() {
    let (_running, mut rig) = Rig::new(1, 2);
    rig.gated.leaves(1, ended(4));
    let call = rig.ask(1, 1);
    rig.run();
    rig.wrote(1, 4);
    rig.run();
    assert!(rig.gated.handed().is_empty(), "though an instance is free");

    rig.gated.open(1);
    rig.run();

    assert_eq!(call.take(), Some(Ok(1)));
    assert_eq!(rig.gated.handed(), [(ledger(1), 4)], "one turn, after it");
}

/// Why: a commit is not the only thing a stream is looked at for: a
/// broker's message, a person's request. Its own handle
/// reaches the one component concerned, as a commit does: with every instance
/// busy and every place taken, merged, and looked at once.
#[test]
fn a_component_is_told_of_a_stream_through_a_handle_of_its_own() {
    let (running, mut rig) = Rig::new(1, 1);
    let _runs = rig.ask(1, 1);
    rig.run();
    let _waits = rig.ask(1, 2);
    rig.run();
    let notices = running.notices().clone();
    let tell = |head| {
        let stream = ledger(7);
        notices.tell(Touched::at(stream, head))
    };

    assert!([4, u64::MAX, 5].into_iter().all(|head| tell(head).is_ok()));
    rig.wrote(7, 6);
    rig.run();
    rig.gated.open(1);
    rig.gated.open(2);
    rig.run();

    assert_eq!(rig.gated.handed(), [(ledger(7), u64::MAX)]);
}

/// Why: a component that stops takes no more, and says so to whoever tells
/// it: a stream it kept silent about would be believed handled. What it took
/// before the stop, heard of or not, the stop names.
#[test]
fn a_stream_told_of_after_the_stop_is_given_back_and_one_before_is_named() {
    let (running, mut rig) = Rig::new(1, 1);
    let notices = running.notices();
    let before = Touched::at(ledger(1), 3);
    assert!(notices.tell(before).is_ok());
    let stop = running.stop();

    let after = Touched::at(ledger(2), 5);
    let given_back = notices.tell(after).expect_err("stopped");
    assert_eq!((given_back.stream, given_back.head), (ledger(2), 5));
    let stopped = rig.pool.spawn_watched(stop);
    rig.run();
    let stopped = stopped.take().expect("the stop ended");
    let owed = Behind {
        stream: ledger(1),
        head: 3,
        look: true,
        hold: None,
    };
    assert_eq!(stopped.unhandled, [owed]);
}

/// Why: the same promise when the dispatcher is dropped with the notice
/// unheard in its inbox: taken, so named.
#[test]
fn a_stream_told_of_as_the_dispatcher_is_dropped_is_named_by_the_stop() {
    let (running, mut rig) = Rig::new(1, 1);
    let (stream, head) = (ledger(1), 3);
    let told = running.notices().tell(Touched::at(stream, head));
    assert!(told.is_ok());
    let mut waiting = rig.client.call(ledger(1), 1, Deadline::NONE);
    assert!(poll_once(&mut waiting).is_pending());

    rig.pool.abort(dispatcher(1));

    let stopped = at_once(running.stop());
    let owed: Vec<_> = stopped.unhandled.iter().map(|b| b.head).collect();
    assert_eq!(owed, [3]);
    assert_stopped(Some(at_once(waiting)));
}

/// Why: a synchronous call can find its events handled already and its stream
/// stuck further on. It did nothing there, so it must be able to say so: were
/// that a success, each such call would end the hold, and callers would try
/// the failing event at their own pace.
#[test]
fn a_call_that_left_its_stream_as_it_was_does_not_end_the_hold() {
    let (_running, mut rig) = Rig::new(1, 1);
    rig.gated.book(Book::Comes(held(5 * SECOND)));
    rig.wrote(1, 9);
    rig.run();
    rig.gated.open(1);
    let call = rig.ask(1, 1);
    rig.run();
    assert_eq!(call.take(), Some(Ok(1)));
    assert_eq!(rig.gated.handed().len(), 1, "still held");

    rig.time.pass(5 * SECOND);
    rig.run();

    let hold = rig.gated.last_handed().hold.expect("after a failure");
    assert_eq!((rig.gated.handed().len(), hold.failures), (2, 1));
}

/// Why: a call that panics did nothing for sure, so a book owed on its stream
/// is owed still. Nobody would ask for it again.
#[test]
fn a_call_that_panics_leaves_the_book_owed_on_its_stream() {
    let (_running, mut rig) = Rig::new(1, 2);
    rig.gated.book(Book::Comes(held(5 * SECOND)));
    rig.wrote(1, 9);
    rig.run();
    rig.gated.panics(1);
    rig.gated.open(1);
    let call = rig.ask(1, 1);
    rig.run();
    assert_eq!(call.take(), Some(Err(CodedError::panicked())));

    rig.time.pass(5 * SECOND);
    rig.run();

    assert_eq!(rig.gated.handed().len(), 2);
}

/// Why: a store tells of every stream written, and a component reads a few of
/// them. One it does not read must take no instance, for it would keep the
/// others waiting at every commit, and must not be named by the stop. Its own handle is no way
/// round it.
#[test]
fn a_stream_the_component_does_not_want_takes_no_turn_and_is_not_owed() {
    let (running, mut rig) = Rig::new(1, 1);
    rig.gated.unwanted(ledger(1));
    rig.wrote(1, 3);
    rig.run();
    let (stream, head) = (ledger(1), 3);
    assert!(running.notices().tell(Touched::at(stream, head)).is_ok());
    rig.wrote(2, 4);
    rig.run();
    assert_eq!(rig.gated.handed(), [(ledger(2), 4)]);

    let stop = running.stop();
    rig.wrote(1, 5);
    let stopped = rig.pool.spawn_watched(stop);
    rig.run();

    assert!(stopped.take().expect("ended").unhandled.is_empty());
}

/// Why: whether a stream is wanted is asked on the dispatcher's own task, the
/// one the whole component stands on. A panic there must not end it; and an
/// unanswered question must not lose an event, so the stream is looked at.
#[test]
fn a_component_that_panics_when_asked_what_it_wants_is_told() {
    let (running, mut rig) = Rig::new(1, 1);
    rig.gated.panics_when_asked();
    rig.wrote(1, 3);
    rig.run();
    assert_eq!(rig.gated.handed(), [(ledger(1), 3)]);
    assert_eq!(running.lost(), 0);
}

/// Why: a hold is what passed, for each hold by itself. With the wall clock
/// behind where it was, the failures of other streams must not start a hold
/// again: a busy component would never try it.
#[test]
fn a_clock_set_back_does_not_let_other_holds_lengthen_one() {
    let (_running, mut rig) = Rig::new(1, 1);
    rig.gated.book(Book::Comes(held(60 * SECOND)));
    rig.wrote(1, 1);
    rig.run();
    rig.time.set_back(3600 * SECOND);
    for root in 2..=7 {
        rig.time.pass(9 * SECOND);
        rig.run();
        rig.gated.book(Book::Comes(held(SECOND)));
        rig.wrote(root, 1);
        rig.run();
        rig.time.pass(SECOND);
        rig.run();
    }

    let tries = |of| rig.gated.handed().iter().filter(|h| h.0 == of).count();
    assert_eq!(tries(ledger(1)), 2, "sixty seconds have passed");
    assert_eq!(tries(ledger(7)), 2);
}

/// Why: the same for a call on the held stream itself. One that is cancelled
/// changes nothing, so the hold ends when it would have: also when that is
/// while the call still runs.
#[test]
fn a_cancelled_call_does_not_start_a_hold_again() {
    let (_running, mut rig) = Rig::new(1, 1);
    rig.gated.book(Book::Comes(held(5 * SECOND)));
    rig.wrote(1, 1);
    rig.run();
    rig.time.set_back(3600 * SECOND);
    for id in 1..=2 {
        let mut call = rig.client.call(ledger(1), id, Deadline::NONE);
        assert!(poll_once(&mut call).is_pending());
        rig.run();
        rig.time.pass(3 * SECOND);
        rig.run();
        drop(call);
        rig.run();
    }

    assert_eq!(rig.gated.started(), [1, 2]);
    assert_eq!(rig.gated.handed().len(), 2, "six seconds have passed");
}

/// Why: a step is told an instant and gives a service a span, so each step
/// would write the subtraction. A past instant is no time at all: read as
/// no bound, the call its caller has left would run for ever.
#[test]
fn the_time_a_caller_leaves_is_counted_from_now() {
    let at = |second| angzarr_ports::UnixTime::from_since_epoch(second * SECOND);
    let now = at(100);
    let asked = |deadline| super::Asked {
        stream: ledger(1),
        request: (),
        head: 0,
        look: false,
        hold: None,
        deadline,
        cancellation: Default::default(),
    };
    let left = |second| asked(Some(at(second))).left(now);
    assert_eq!(left(105), Deadline::within(5 * SECOND));
    assert_eq!(left(100), Deadline::within(Duration::ZERO));
    assert_eq!(left(95), Deadline::within(Duration::ZERO));
    assert_eq!(asked(None).left(now), Deadline::NONE);
}
