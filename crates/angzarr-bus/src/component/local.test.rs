//! The local client's contract: a bounded number of waiting calls, the next
//! one shed; a one-shot reply; one dispatcher giving streams to instances;
//! gRPC's deadline and cancellation; and a stop that drains. Each test drives
//! the component on a [`LocalPool`](super::super::local_pool::LocalPool), so
//! every hop between tasks is a step the test takes.

use std::future::Future;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Wake, Waker};
use std::time::Duration;

use angzarr_ports::{SignedDuration, Time, TimeLimit};
use angzarr_proto::google::rpc::Code;
use angzarr_proto::v1::AngzarrReason;
use angzarr_proto::CodedError;
use futures_channel::mpsc;

use super::super::fixture::{
    at_once, held, ledger, poll_once, unreachable_target, Book, ManualTime, Rig, COMPONENT,
};
use super::super::instance::Call;
use super::super::local_pool::locked;
use super::super::Hold;
use super::{Deadline, LocalClient, Message, Reach};

/// `refused` is `reason` as the spec declares it: its key and status, naming
/// the component.
fn assert_names_the_component(refused: &CodedError, reason: AngzarrReason) {
    assert_eq!(refused.key, reason.as_str_name());
    assert_eq!(refused.code, Code::Unavailable, "retryable");
    assert_eq!(
        refused.args.get("component").map(String::as_str),
        Some(COMPONENT)
    );
}

/// Why: the owner ruled shed, not block: a caller of a busy
/// component is answered at once, retryable, so one slow component never
/// holds its callers' tasks. The answer is the spec's key naming the
/// component, so the gRPC client, whose server sheds under the same key,
/// sees the same failure (portability). Requests already accepted still run,
/// and the refused one never does.
#[test]
fn a_full_inbox_answers_component_busy_at_once_and_never_blocks() {
    let (_running, mut rig) = Rig::new(2, 1);
    let first = rig.ask(1, 1);
    rig.run();
    assert_eq!(
        rig.gated.started(),
        [1],
        "one instance, one request running"
    );
    let waiting = [rig.ask(1, 2), rig.ask(1, 3)];
    rig.run();

    let refused = rig.ask(1, 4);
    rig.run();

    let refused = refused.take().expect("answered while the others wait");
    let refused = refused.expect_err("two requests wait, and there is room for two");

    assert_names_the_component(&refused, AngzarrReason::ComponentBusy);
    for id in 1..=3 {
        rig.gated.open(id);
        rig.run();
    }
    assert_eq!(first.take(), Some(Ok(1)));
    let answers = waiting.each_ref().map(|w| w.take());
    assert_eq!(answers, [Some(Ok(2)), Some(Ok(3))]);
    assert_eq!(rig.gated.started(), [1, 2, 3], "the refused one never ran");
}

/// Why: the full-inbox key is the spec's, not this crate's: a key travels as
/// itself on every transport and is declared, with its args, in the spec's
/// reasons.proto (decision 14.60).
#[test]
fn the_component_busy_key_is_the_specs_and_names_the_component() {
    let declared = angzarr_proto::reason_key_args("ANGZARR_REASON_COMPONENT_BUSY");
    assert!(declared.expect("a spec key").contains(&"component"));
}

/// Why: a request's answer is its own (a one-shot reply per call): two
/// callers in flight at once never receive each other's answer, and each
/// request is served exactly once.
#[test]
fn each_call_receives_its_own_answer_once() {
    let (_running, mut rig) = Rig::new(4, 2);
    let one = rig.ask(1, 10);
    let two = rig.ask(2, 20);
    rig.gated.open(20);
    rig.gated.open(10);

    rig.run();

    assert_eq!(one.take(), Some(Ok(10)));
    assert_eq!(two.take(), Some(Ok(20)));
    let mut started = rig.gated.started();
    started.sort_unstable();
    assert_eq!(started, [10, 20], "each request served once");
}

/// Why: one stream's requests are its history's order: the second must see
/// what the first wrote, so it never starts before the first has answered,
/// however many instances are free (one stream on one instance at a time).
#[test]
fn two_requests_for_one_stream_run_in_order_on_one_instance() {
    let (_running, mut rig) = Rig::new(4, 2);
    let first = rig.ask(1, 1);
    let second = rig.ask(1, 2);
    rig.run();
    assert_eq!(
        rig.gated.started(),
        [1],
        "the stream's second waits, an instance free or not"
    );

    rig.gated.open(1);
    rig.run();
    assert_eq!(rig.gated.started(), [1, 2]);
    rig.gated.open(2);
    rig.run();

    assert_eq!(rig.gated.finished(), [1, 2]);
    assert_eq!(first.take(), Some(Ok(1)));
    assert_eq!(second.take(), Some(Ok(2)));
}

/// Why: stall isolation is the point of the tasks: a slow stream holds its
/// own instance only, so other streams run beside it, up to the instances;
/// their number bounds the work in flight, and a freed one takes the next.
#[test]
fn requests_for_distinct_streams_run_together_up_to_the_credit() {
    let (_running, mut rig) = Rig::new(4, 2);
    let calls = [rig.ask(1, 1), rig.ask(2, 2), rig.ask(3, 3)];
    rig.run();
    assert_eq!(
        rig.gated.started(),
        [1, 2],
        "two instances, two streams at once"
    );

    rig.gated.open(2);
    rig.run();

    assert_eq!(
        rig.gated.started(),
        [1, 2, 3],
        "the freed instance takes stream 3"
    );
    assert_eq!(calls[1].take(), Some(Ok(2)));
    assert!(calls[0].take().is_none(), "stream 1 still runs");
}

/// Why: gRPC parity (Q11): a cancelled gRPC call drops the server's handler
/// future, so a dropped local call does too; the instance is then free for
/// the stream's next request.
#[test]
fn a_caller_that_drops_its_call_cancels_the_handler() {
    let (_running, mut rig) = Rig::new(4, 1);
    let mut call = rig.client.call(ledger(1), 1, Deadline::NONE);
    assert!(poll_once(&mut call).is_pending());
    rig.run();
    assert_eq!(rig.gated.started(), [1]);

    drop(call);
    rig.run();

    assert_eq!(rig.gated.dropped(), [1], "the step's future was dropped");
    assert!(rig.gated.finished().is_empty());
    let next = rig.ask(1, 2);
    rig.gated.open(2);
    rig.run();
    assert_eq!(next.take(), Some(Ok(2)));
}

/// Why: a deadline is the caller's, timed on the host's timer (Q7: the host
/// supplies the time), and answered as a gRPC server answers it:
/// DEADLINE_EXCEEDED under the spec's key naming the instant (Q12), the
/// step's future dropped.
#[test]
fn a_call_past_its_deadline_answers_deadline_exceeded() {
    let (_running, mut rig) = Rig::new(4, 1);
    let deadline = Duration::from_millis(250);
    let call = rig.client.call(ledger(1), 1, Deadline::within(deadline));
    let call = rig.pool.spawn_watched(call);
    rig.run();
    assert_eq!(rig.time.asked(), [deadline], "timed on the host's timer");
    rig.time.pass(deadline - Duration::from_millis(1));
    rig.run();
    assert!(call.take().is_none(), "the deadline has not passed");

    rig.time.pass(Duration::from_millis(1));
    rig.run();

    let answer = call.take().expect("answered once the deadline passed");
    let passed = answer.expect_err("past its deadline");
    assert_eq!(passed.code, Code::DeadlineExceeded);
    assert_eq!(passed.key, AngzarrReason::DeadlinePassed.as_str_name());
    assert_eq!(
        passed.args.get("deadline").map(String::as_str),
        Some("1970-01-12T13:46:40.250Z"),
        "when the call was made, and its span"
    );
    assert_eq!(rig.gated.dropped(), [1], "the step's future was dropped");
}

/// Why: a component stops without losing what it accepted (Q16): a call in
/// flight finishes and is answered; a call after the stop is refused at once,
/// retryable, naming the component (Q13); and the stop ends only when every
/// task of the component has ended.
#[test]
fn a_stopped_dispatcher_finishes_in_flight_and_refuses_new_calls() {
    let (running, mut rig) = Rig::new(4, 1);
    let in_flight = rig.ask(1, 1);
    rig.run();
    let stopped = rig.pool.spawn_watched(running.stop());
    rig.run();

    let refused = at_once(rig.client.call(ledger(2), 2, Deadline::NONE))
        .expect_err("a stopped component takes no call");
    assert_names_the_component(&refused, AngzarrReason::ComponentStopped);
    assert!(
        stopped.take().is_none(),
        "the stop waits for the call in flight"
    );

    rig.gated.open(1);
    rig.run();

    assert_eq!(in_flight.take(), Some(Ok(1)));
    let stopped = stopped.take().expect("the stop ended");
    assert_eq!((stopped.unhandled, stopped.lost), (vec![], 0));
    assert_eq!(rig.gated.started(), [1]);
    assert_eq!(rig.pool.live(), 0, "every task of the component ended");
}

/// Why: only the request value crosses into a component: a call borrows
/// nothing of its caller, so its future is `'static` and `Send` off wasm,
/// and any task of the host's can await it, even after the client it came
/// from is dropped. A type-level test: it is decided when it compiles.
#[test]
fn a_call_is_a_static_send_future_that_borrows_nothing() {
    fn crosses<F: std::future::Future + Send + 'static>(_: &F) {}
    /// The call, its client gone when it returns.
    fn outliving(client: LocalClient<u32, u32>) -> impl std::future::Future + Send {
        client.call(ledger(1), 1, Deadline::NONE)
    }
    let (_running, rig) = Rig::new(1, 1);
    let call = outliving(rig.client.clone());
    crosses(&call);
}

/// Why: a caller that gives up while its call still waits (its deadline is
/// shorter than the queue) must not have it done behind its back, and must
/// not keep a place: else calls nobody waits for shed the ones somebody does.
/// The next call comes while the first still runs, so that only the leaving
/// can have freed the place.
#[test]
fn a_caller_that_leaves_before_its_call_starts_takes_it_back_and_frees_its_place() {
    let (_running, mut rig) = Rig::new(1, 1);
    let first = rig.ask(1, 1);
    rig.run();
    let mut given_up = rig.client.call(ledger(2), 2, Deadline::NONE);
    assert!(poll_once(&mut given_up).is_pending());
    rig.run();
    drop(given_up);
    rig.run();

    let next = rig.ask(3, 3);
    rig.run();
    assert!(next.take().is_none(), "it waits, and was not refused");
    rig.gated.open(3);
    rig.gated.open(1);
    rig.run();

    assert_eq!(first.take(), Some(Ok(1)));
    assert_eq!(next.take(), Some(Ok(3)), "the place was free");
    assert_eq!(rig.gated.started(), [1, 3], "what was taken back never ran");
}

/// Why: a call can be given to an instance just before its caller leaves,
/// and met by the instance just after. The caller was told nothing of it, so
/// not even its first line may run.
#[test]
fn a_caller_that_leaves_as_its_call_is_given_has_no_step_begun() {
    let (running, mut rig) = Rig::new(2, 1);
    let first = rig.ask(1, 1);
    rig.run();
    let mut second = rig.client.call(ledger(2), 2, Deadline::NONE);
    assert!(poll_once(&mut second).is_pending());
    // Stopping, the dispatcher hears of no caller that leaves: the instance
    // is the one to find it gone.
    let stopped = rig.pool.spawn_watched(running.stop());
    rig.run();
    drop(second);
    rig.gated.open(1);
    rig.run();

    assert_eq!(first.take(), Some(Ok(1)));
    assert_eq!(rig.gated.started(), [1]);
    assert!(
        stopped.take().is_some(),
        "and the stop does not wait for it"
    );
}

/// Why: the write lands or not as one (Q11). A step dropped after it began
/// may have written while its component goes on as if it had not, so from
/// there it runs to its end, its outcome counts, and only its answer goes
/// nowhere. Here it left its stream held, which only a counted outcome shows.
#[test]
fn a_caller_that_leaves_once_the_write_has_begun_does_not_stop_the_step() {
    let (_running, mut rig) = Rig::new(2, 1);
    rig.gated.writes(1);
    rig.gated.leaves(1, held(Duration::from_secs(5)));
    let mut call = rig.client.call(ledger(1), 1, Deadline::NONE);
    assert!(poll_once(&mut call).is_pending());
    rig.run();
    drop(call);
    rig.run();
    assert!(rig.gated.dropped().is_empty(), "the step goes on");

    rig.gated.open(1);
    rig.run();
    assert_eq!(rig.gated.finished(), [1]);
    assert!(rig.gated.handed().is_empty(), "the stream is held");
    rig.time.pass(Duration::from_secs(5));
    rig.run();

    assert_eq!(rig.gated.handed(), [(ledger(1), 0)], "and tried again");
}

/// Why: a deadline is a promise to the caller, kept even when the write has
/// begun: it is answered then, and not told that nothing happened (the key
/// is DEADLINE_EXCEEDED's, under which the work may have been done).
#[test]
fn a_deadline_passed_during_the_write_answers_the_caller_and_lets_the_step_finish() {
    let (_running, mut rig) = Rig::new(2, 1);
    rig.gated.writes(1);
    let deadline = Duration::from_millis(250);
    let call = rig.client.call(ledger(1), 1, Deadline::within(deadline));
    let call = rig.pool.spawn_watched(call);
    rig.run();
    rig.time.pass(deadline);
    rig.run();

    let passed = call.take().expect("answered").expect_err("too late");
    assert_eq!(passed.key, AngzarrReason::DeadlinePassed.as_str_name());
    rig.gated.open(1);
    rig.run();
    assert_eq!(rig.gated.finished(), [1]);
}

/// Why: an answer that is ready when the deadline passes is the answer: the
/// work was done, and "too late" would have the caller do it again.
#[test]
fn an_answer_ready_as_the_deadline_passes_is_given() {
    let (_running, mut rig) = Rig::new(2, 1);
    let deadline = Duration::from_millis(250);
    let mut call = rig.client.call(ledger(1), 1, Deadline::within(deadline));
    assert!(poll_once(&mut call).is_pending());
    rig.gated.open(1);
    rig.run();
    rig.time.pass(deadline);

    assert_eq!(at_once(call), Ok(1));
}

/// Why: a deadline so long that no clock can name it (a caller's "never")
/// must not overflow into one already passed. It is timed as any other is.
#[test]
fn a_deadline_past_what_the_clock_counts_does_not_pass() {
    let (_running, mut rig) = Rig::new(1, 1);
    let never = Deadline::within(Duration::MAX);
    let call = rig.client.call(ledger(1), 1, never);
    let call = rig.pool.spawn_watched(call);
    rig.gated.open(1);
    rig.run();

    assert_eq!(call.take(), Some(Ok(1)));
    let longest = Duration::from(TimeLimit::from(SignedDuration::MAX));
    assert_eq!(rig.time.asked(), [longest], "as given");
}

/// Why: every client is the host's to hand out; one more must not mean one
/// more limit, or the limit is no limit.
#[test]
fn every_client_of_a_component_shares_its_places() {
    let (running, mut rig) = Rig::new(1, 1);
    let _runs = rig.ask(1, 1);
    rig.run();
    let _waits = rig.ask(1, 2);
    rig.run();

    let call = running.client().call(ledger(2), 3, Deadline::NONE);
    let refused = rig.pool.spawn_watched(call);
    rig.run();

    let refused = refused.take().expect("answered");
    let refused = refused.expect_err("the one place is taken");
    assert_names_the_component(&refused, AngzarrReason::ComponentBusy);
}

/// Why: stall isolation again, at the door: the callers of one stuck stream
/// take every place, and a call to another stream, with an instance free to
/// do it, must not be refused for them. One more to the stuck stream is.
#[test]
fn callers_of_one_stuck_stream_do_not_shut_out_the_others() {
    let (_running, mut rig) = Rig::new(2, 2);
    let _stuck = [1, 2, 3].map(|id| {
        let call = rig.ask(1, id);
        rig.run();
        call
    });

    rig.gated.open(9);
    let other = rig.ask(2, 9);
    let more = rig.ask(1, 4);
    rig.run();

    assert_eq!(other.take(), Some(Ok(9)));
    let idle = rig.ask(1, 5);
    rig.run();
    let refused = idle.take().expect("answered").expect_err("no place");
    assert_names_the_component(&refused, AngzarrReason::ComponentBusy);
    let refused = more.take().expect("answered").expect_err("no place");
    assert_names_the_component(&refused, AngzarrReason::ComponentBusy);
}

/// Why: calls made together before the dispatcher runs do not wait for one
/// another when there is an instance for each. Counted as waiting, a burst
/// would be shed by a component with nothing to do.
#[test]
fn a_burst_with_an_instance_for_each_call_is_not_shed() {
    let (_running, mut rig) = Rig::new(1, 4);
    rig.run();
    let calls = [1, 2, 3, 4].map(|id| rig.ask(id as u8, id));
    let fifth = rig.ask(5, 5);
    let sixth = rig.ask(6, 6);
    rig.run();
    assert_eq!(rig.gated.started(), [1, 2, 3, 4]);
    for id in 1..=6 {
        rig.gated.open(id);
    }
    rig.run();

    let answers = calls.each_ref().map(|call| call.take());
    assert_eq!(answers, [1, 2, 3, 4].map(|id| Some(Ok(id))));
    assert_eq!(fifth.take(), Some(Ok(5)), "the one that waits has a place");
    let refused = sixth.take().expect("answered").expect_err("no place");
    assert_names_the_component(&refused, AngzarrReason::ComponentBusy);
}

/// Why: the time a call has is counted from when it is made, on what passes.
/// A caller may poll it later, and the wall clock be set back between: read
/// as an instant then, a deadline of a second would be one of an hour.
#[test]
fn a_clock_set_back_before_the_first_poll_does_not_move_the_deadline() {
    let (_running, mut rig) = Rig::new(4, 1);
    let second = Duration::from_secs(1);
    let call = rig.client.call(ledger(1), 1, Deadline::within(second));
    rig.time.set_back(3600 * second);
    rig.time.pass(second / 2);
    let call = rig.pool.spawn_watched(call);
    rig.run();
    assert!(call.take().is_none());
    rig.time.pass(second / 2);
    rig.run();

    let passed = call.take().expect("answered").expect_err("too late");
    assert_eq!(passed.key, AngzarrReason::DeadlinePassed.as_str_name());
}

/// Why: business code in a child process, or in another language, is told its
/// time limit with the call, to pass it on; and one asked on a stuck stream
/// is told what holds it, or it could answer a first attempt's delay only.
#[test]
fn a_call_is_told_its_deadline_and_what_holds_its_stream() {
    let (_running, mut rig) = Rig::new(4, 1);
    let second = Duration::from_secs(1);
    let ends = Some(rig.time.steady() + second);
    let call = rig.client.call(ledger(1), 1, Deadline::within(second));
    let _answer = rig.pool.spawn_watched(call);
    rig.gated.open(1);
    rig.run();
    assert_eq!(rig.gated.last_asked(), (None, ends));

    rig.gated.book(Book::Comes(held(60 * second)));
    rig.wrote(2, 1);
    rig.run();
    let _answer = rig.ask(2, 2);
    rig.run();

    let hold = Hold {
        failures: 1,
        error: unreachable_target(),
    };
    assert_eq!(rig.gated.last_asked(), (Some(hold), None));
}

/// Why: a step gives a service it asks the time its caller has left. The
/// computer's clock set back an hour meanwhile gave that service an hour more
/// than anybody waits for it.
#[test]
fn a_clock_set_back_does_not_lengthen_the_time_a_step_has_left() {
    let (_running, mut rig) = Rig::new(4, 1);
    let second = Duration::from_secs(1);
    let call = rig.client.call(ledger(1), 1, Deadline::within(second));
    let _answer = rig.pool.spawn_watched(call);
    rig.run();
    rig.time.pass(second / 4);
    rig.time.set_back(3600 * second);

    let (_, ends) = rig.gated.last_asked();
    let left = ends.map(|ends| ends - rig.time.steady());
    assert_eq!(left, Some(second * 3 / 4));
}

/// Why: a cancelled step is dropped where it stands, and what it holds may
/// panic as it goes. That is this step's failure as any panic is: were the
/// instance lost with it, callers that leave would use the component up.
#[test]
fn a_cancelled_step_that_panics_as_it_is_dropped_keeps_its_instance() {
    let (running, mut rig) = Rig::new(4, 1);
    rig.gated.panics_dropped(1);
    let mut call = rig.client.call(ledger(1), 1, Deadline::NONE);
    assert!(poll_once(&mut call).is_pending());
    rig.run();
    drop(call);
    rig.run();

    let next = rig.ask(1, 2);
    rig.gated.open(2);
    rig.run();

    assert_eq!(rig.gated.dropped(), [1]);
    assert_eq!((next.take(), running.lost()), (Some(Ok(2)), 0));
}

/// Why: a caller told "busy" comes back soon, and one told "stopped" does
/// not expect this component to. A component that stops with every place
/// taken is stopped, not busy.
#[test]
fn a_component_that_stops_while_full_says_stopped_not_busy() {
    let (running, rig) = Rig::new(1, 1);
    let mut taken = rig.client.call(ledger(1), 1, Deadline::NONE);
    assert!(poll_once(&mut taken).is_pending());
    let _stop = running.stop();

    let refused = at_once(rig.client.call(ledger(2), 2, Deadline::NONE));

    let refused = refused.expect_err("it stops");
    assert_names_the_component(&refused, AngzarrReason::ComponentStopped);
}

/// A dispatcher on another thread, as fast as can be: it looks whether the
/// caller of the call it has is gone, the moment it is woken.
struct Looking {
    has: Call<u32, u32>,
    left: Mutex<Option<bool>>,
}

impl Wake for Looking {
    fn wake(self: Arc<Self>) {
        *locked(&self.left) = Some(self.has.left());
    }
}

/// Why: the dispatcher is told that a caller left once, and may look before
/// the caller's next instruction. Were it told before the caller was gone,
/// it would find the caller there, keep the call, and never be told again:
/// a place lost until the call's turn comes.
#[test]
fn the_dispatcher_told_that_a_caller_left_finds_it_gone() {
    let (inbox, mut asked) = mpsc::unbounded();
    let time = Arc::new(ManualTime::default());
    let reach = Arc::new(Reach::<u32, u32>::new(COMPONENT, inbox, time));
    let pending = reach.send(ledger(1), 1, None).expect("it runs");
    let Ok(Message::Call { call, .. }) = asked.try_recv() else {
        panic!("the call was sent");
    };
    let looking = Arc::new(Looking {
        has: call,
        left: Mutex::new(None),
    });
    let waker = Waker::from(looking.clone());
    let mut told = pin!(asked.recv());
    assert!(told
        .as_mut()
        .poll(&mut Context::from_waker(&waker))
        .is_pending());

    drop(pending);

    assert_eq!(*locked(&looking.left), Some(true));
}
