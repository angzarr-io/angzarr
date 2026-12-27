//! Dead letters put back by their age, over an App whose clock the test moves and
//! whose store the test counts the reads of.

use angzarr_proto::time::{SignedDuration, TimeLimit};
use std::collections::BTreeMap;
use std::future::Future;
use std::num::NonZeroU32;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_embedded::angzarr_router::cpb;
use angzarr_embedded::angzarr_router::cpb::ProjectorService;
use angzarr_embedded::angzarr_router::error::{CodedError, RetryableStatus};
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::testing::Logged;
use angzarr_embedded::v1::{CommandBook, Uuid};
use angzarr_embedded::{log, DeadLetterStore, OnRetryable, Suspension};
use angzarr_ports::faulty::{At, FaultyStore};
use angzarr_ports::memory::MemoryStore;
use tokio::sync::Notify;

use super::PutBackAfterZero;
use crate::clock::ManualClock;
use crate::counted::{current, Living, Logging};
use crate::described::{Described as _, Named};
use crate::seating::{registry, send};
use crate::{App, AppBuilder, HostError};

const VIEW: &str = "projector-seating-view";

/// An hour: the age that these tests' dead letters are put back at.
const HOUR: Duration = Duration::from_secs(60 * 60);

/// Ten days: how far these tests set the clock.
const DAYS: Duration = Duration::from_secs(10 * 24 * 60 * 60);

type Stored = Arc<FaultyStore<MemoryStore>>;

/// What a projector of the table does with each stream, by its root's first byte.
#[derive(Clone, Default)]
struct View {
    /// How it fails on each stream that it fails on.
    fails: Arc<Mutex<BTreeMap<u8, Failing>>>,
    /// The stream of each event it was handed.
    handed: Arc<Mutex<Vec<u8>>>,
    /// What lets each of its calls go, one at a time.
    gate: Option<Arc<Notify>>,
}

#[derive(Clone, Copy)]
enum Failing {
    /// As a database that is away.
    Passing,
    /// For good.
    Permanent,
}

impl View {
    fn fails(&self, streams: impl IntoIterator<Item = u8>, how: Failing) {
        let mut fails = self.fails.lock().unwrap();
        fails.extend(streams.into_iter().map(|n| (n, how)));
    }

    fn copes(&self) {
        self.fails.lock().unwrap().clear();
    }

    /// The streams it was handed since this was asked last.
    fn handed(&self) -> Vec<u8> {
        std::mem::take(&mut self.handed.lock().unwrap())
    }
}

impl Named for View {
    fn name(&self) -> &str {
        VIEW
    }
}

impl ProjectorService for View {
    fn project<'a>(
        &'a self,
        request: &'a cpb::ProjectRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move {
            let cover = request.events.as_ref().and_then(|book| book.cover.as_ref());
            let root = cover.and_then(|cover| cover.root.as_ref());
            let stream = root.expect("a stream").value[0];
            self.handed.lock().unwrap().push(stream);
            if let Some(gate) = &self.gate {
                gate.notified().await;
            }
            match self.fails.lock().unwrap().get(&stream) {
                None => Ok(cpb::ProjectResponse::default()),
                Some(Failing::Passing) => {
                    let away = RetryableStatus::Unavailable;
                    Err(CodedError::retryable_bug(away, "toy-away", []))
                }
                Some(Failing::Permanent) => Err(CodedError::bug("toy-broken", [])),
            }
        })
    }
}

/// An App of `view` over `store` on `clock`, not started; each event tried once.
fn built(store: &Stored, view: &View, clock: &Arc<ManualClock>) -> AppBuilder<Stored> {
    let mut registry = registry();
    (registry.handler_projector(&["table"], view.clone())).unwrap();
    App::builder(Arc::clone(store), registry, Arc::clone(clock))
        .spawn_on(current())
        .logic_without_limit()
        .on_retryable(OnRetryable {
            max_retries: 0,
            ..OnRetryable::default()
        })
}

/// [`built`] with the setting, started.
async fn running(store: &Stored, view: &View, clock: &Arc<ManualClock>) -> App<Stored> {
    let built = built(store, view, clock).put_back_after(HOUR);
    built.start().await.expect("it starts")
}

/// The `nth` person seated at table `n`.
fn seat(n: u8, nth: u8) -> CommandBook {
    let mut command = send("table", nth, "test.table.v1.Seat");
    let cover = command.cover.as_mut().expect("its cover");
    cover.root = Some(Uuid::from_bytes([n; 16]));
    command
}

/// The first person seated at each of `tables`, and the view done with each before
/// the next.
async fn seated(app: &App<Stored>, tables: impl IntoIterator<Item = u8>) {
    for n in tables {
        app.handle(seat(n, 1)).await.expect("recorded");
        settled().await;
    }
}

/// Once every task that can go on has gone as far as it can: on a test's one
/// thread, each yield runs every other task that is ready.
async fn settled() {
    for _ in 0..1_000 {
        tokio::task::yield_now().await;
    }
}

/// `by` passed on `clock`, which something sleeps on, and everything done that
/// comes of it.
async fn passes(clock: &ManualClock, by: Duration) {
    settled().await;
    clock.advance(by);
    settled().await;
}

/// When the first of what sleeps on `clock` wakes; none, nothing does.
fn next_wake(clock: &ManualClock) -> Option<Duration> {
    clock.wakes().first().copied()
}

/// The ids of the dead letters `store` keeps.
async fn letters(store: &Stored) -> Vec<u64> {
    let letters = store.letters(None, None, None, 100).await.expect("read");
    letters.iter().map(|letter| letter.id.0).collect()
}

/// Why (C-1547): an outage that is over is over for a quiet stream too, with nobody
/// asked: its dead letter is put back when its age says so, not before, and is gone
/// once the event is handled. Until then the task sleeps to that very moment, and
/// afterwards on nothing: a pace of its own would read every store for ever.
#[tokio::test]
async fn a_dead_letter_is_put_back_when_it_is_old_enough_and_nothing_is_looked_for_between() {
    let (store, view, clock) = (Stored::default(), View::default(), ManualClock::new());
    let app = running(&store, &view, &clock).await;
    settled().await;
    assert_eq!(store.passing_reads(), 1, "the first, as the store opens");
    assert_eq!(next_wake(&clock), None, "none is kept: nothing to wait for");
    view.fails([1], Failing::Passing);
    seated(&app, [1]).await;
    assert_eq!(view.handed(), [1]);
    let kept = store.passing_reads();
    assert_eq!(next_wake(&clock), Some(HOUR), "until it is due");

    view.copes();
    passes(&clock, HOUR - Duration::from_secs(1)).await;
    assert_eq!((view.handed(), letters(&store).await), (vec![], vec![1]));
    assert_eq!(store.passing_reads(), kept, "nothing is looked for");
    passes(&clock, Duration::from_secs(1)).await;
    assert_eq!((view.handed(), letters(&store).await), (vec![1], vec![]));
    assert_eq!(next_wake(&clock), None);
    app.shutdown(Duration::ZERO).await;
}

/// Why (BUS-STUCK-005, ruling 587): the age is for a stream that nobody looks after. Its
/// dead letter gone, what was recorded behind it would wait for an event that may never
/// come, and nothing would show it.
#[tokio::test]
async fn what_waits_behind_a_dead_letter_put_back_by_age_follows_it() {
    let (store, view, clock) = (Stored::default(), View::default(), ManualClock::new());
    let app = running(&store, &view, &clock).await;
    view.fails([1], Failing::Passing);
    for nth in [1, 2, 3] {
        app.handle(seat(1, nth)).await.expect("recorded");
        settled().await;
    }
    assert_eq!(view.handed(), [1, 1, 1], "the first, for each");
    view.copes();
    passes(&clock, HOUR).await;
    assert_eq!((view.handed(), letters(&store).await), (vec![1; 3], vec![]));
    assert_eq!(next_wake(&clock), None);
    app.shutdown(Duration::ZERO).await;
}

/// Why (ruling 530): off, an application pays nothing: no task beside its store and
/// no read of its dead letters. On, it is one task for each open store.
#[tokio::test]
async fn it_is_one_task_for_a_store_and_off_neither_a_task_nor_a_read() {
    let tasks = async |on: bool| {
        let (store, view, clock) = (Stored::default(), View::default(), ManualClock::new());
        let living = Living::default();
        let mut built = built(&store, &view, &clock).spawn_on(Arc::new(living.clone()));
        if on {
            built = built.put_back_after(HOUR);
        }
        let app = built.start().await.expect("it starts");
        view.fails([1], Failing::Passing);
        seated(&app, [1]).await;
        let there = living.0.load(Ordering::SeqCst);
        let reads = store.passing_reads();
        assert_eq!(next_wake(&clock), on.then_some(HOUR));
        app.shutdown(Duration::ZERO).await;
        settled().await;
        assert_eq!(living.0.load(Ordering::SeqCst), 0, "each ends with the App");
        (there, reads)
    };
    let (off, none) = tasks(false).await;
    let (on, reads) = tasks(true).await;
    assert_eq!(none, 0);
    assert_eq!(on, off + 1);
    assert_eq!(reads, 3, "as the store opened, and two of the failure");
}

/// Why (ruling 530): an application that was down for longer than the age finds what
/// came due meanwhile as its store opens, by the one read that finds the first; and
/// sleeps for the rest of the age of one that is not due yet.
#[tokio::test]
async fn what_came_due_while_the_application_was_down_is_put_back_as_its_store_opens() {
    let (store, view, clock) = (Stored::default(), View::default(), ManualClock::new());
    let app = built(&store, &view, &clock).start().await.expect("starts");
    view.fails([1, 2], Failing::Passing);
    seated(&app, [1]).await;
    clock.set_ahead(HOUR / 2);
    seated(&app, [2]).await;
    app.shutdown(Duration::ZERO).await;
    assert_eq!((view.handed(), store.passing_reads()), (vec![1, 2], 0));

    view.copes();
    clock.set_ahead(HOUR);
    let app = running(&store, &view, &clock).await;
    settled().await;
    assert_eq!((view.handed(), letters(&store).await), (vec![1], vec![2]));
    let reads = "one for each found, and one for what is stamped later than now";
    assert_eq!(store.passing_reads(), 3, "{reads}");
    assert_eq!(next_wake(&clock), Some(HOUR / 2), "what is left of its age");
    passes(&clock, HOUR / 2).await;
    assert_eq!((view.handed(), letters(&store).await), (vec![2], vec![]));
    app.shutdown(Duration::ZERO).await;
}

/// Why (C-1547): a permanent failure fails again however often it is tried, and each
/// try alerts again: it waits for an operator, whatever its age, also where its event
/// failed at first for something that was away.
#[tokio::test]
async fn a_permanent_failure_is_never_put_back() {
    let (store, view, clock) = (Stored::default(), View::default(), ManualClock::new());
    let app = running(&store, &view, &clock).await;
    view.fails([1], Failing::Permanent);
    view.fails([2], Failing::Passing);
    seated(&app, [1, 2]).await;
    view.fails([2], Failing::Permanent);
    passes(&clock, HOUR).await;
    assert_eq!(
        view.handed(),
        [1, 2, 2],
        "the one that could pass, once more"
    );
    passes(&clock, HOUR).await;
    assert_eq!((view.handed(), letters(&store).await), (vec![], vec![1, 2]));
    assert_eq!(next_wake(&clock), None, "neither is waited for");
    app.shutdown(Duration::ZERO).await;
}

/// Why (C-1725): one that fails again is not tried at every moment from then on: its
/// age begins with its latest failure, whoever had it tried.
#[tokio::test]
async fn a_new_failure_starts_the_whole_age_again() {
    let (store, view, clock) = (Stored::default(), View::default(), ManualClock::new());
    let app = running(&store, &view, &clock).await;
    view.fails([1], Failing::Passing);
    seated(&app, [1]).await;
    passes(&clock, HOUR).await;
    assert_eq!(view.handed(), [1, 1]);
    assert_eq!(next_wake(&clock), Some(2 * HOUR));
    passes(&clock, HOUR / 2).await;
    app.handle(seat(1, 2)).await.expect("recorded");
    settled().await;
    assert_eq!(view.handed(), [1], "with its stream's next event");
    passes(&clock, HOUR / 2).await;
    assert_eq!(
        view.handed(),
        [0; 0],
        "an hour after the failure before the latest"
    );
    passes(&clock, HOUR / 2).await;
    assert_eq!(view.handed(), [1]);
    app.shutdown(Duration::ZERO).await;
}

/// Why: a suspended handler is given nothing until an operator resumes it, which may
/// be in a week. Its dead letters, due all that time, are looked at once in an age
/// and hold up no other handler's; and once it is resumed they are put back at once,
/// with no operator to name them.
#[tokio::test]
async fn a_suspended_handlers_dead_letters_wait_for_its_resume_without_being_tried_all_the_time() {
    let (store, view, clock) = (Stored::default(), View::default(), ManualClock::new());
    let built = built(&store, &view, &clock).put_back_after(HOUR);
    let app = (built.suspend_after(NonZeroU32::MIN).start().await).expect("starts");
    view.fails([1, 2], Failing::Passing);
    seated(&app, [1, 2]).await;
    view.fails([3], Failing::Permanent);
    seated(&app, [3]).await;
    assert_eq!(view.handed(), [1, 2, 3]);
    view.copes();
    let before = store.passing_reads();
    passes(&clock, HOUR).await;
    assert_eq!(
        (view.handed(), letters(&store).await),
        (vec![], vec![1, 2, 3])
    );
    assert_eq!(store.passing_reads(), before + 3, "each once, and no more");
    assert_eq!(next_wake(&clock), Some(2 * HOUR), "a whole age later");

    let whole = Suspension::of_handler(VIEW);
    app.resume(&(), &whole).await.expect("resumed");
    settled().await;
    assert_eq!(
        (view.handed(), letters(&store).await),
        (vec![1, 2], vec![3])
    );
    app.shutdown(Duration::ZERO).await;
}

/// Why: while the store cannot be read, the task does not ask it as fast as it can
/// answer: it waits out the pauses that everything else waits, and goes on by
/// itself once the store is back.
#[tokio::test]
async fn while_the_store_cannot_be_read_it_is_asked_after_each_longer_pause() {
    let (store, view, clock) = (Stored::default(), View::default(), ManualClock::new());
    let app = built(&store, &view, &clock).start().await.expect("starts");
    view.fails([1], Failing::Passing);
    seated(&app, [1]).await;
    app.shutdown(Duration::ZERO).await;
    view.copes();
    view.handed();
    clock.set_ahead(HOUR);
    store.fail_passing_reads(2);
    let app = running(&store, &view, &clock).await;
    for (reads, pause) in [(1, 1.0), (2, 1.6)] {
        settled().await;
        assert_eq!((store.passing_reads(), view.handed()), (reads, vec![]));
        let pause = Duration::from_secs_f64(pause);
        assert_eq!(next_wake(&clock), Some(clock.elapsed() + pause));
        clock.advance(pause);
    }
    settled().await;
    assert_eq!((view.handed(), letters(&store).await), (vec![1], vec![]));
    app.shutdown(Duration::ZERO).await;
}

/// Why: where the store is away just as a dead letter is put back, the event has not
/// failed. The task pauses once instead of trying again at once, holds up none of
/// the others, and does not leave that one for a whole further age, which may be a
/// day.
#[tokio::test]
async fn a_dead_letter_that_met_a_store_away_has_another_turn_and_holds_up_no_other() {
    let (store, view, clock) = (Stored::default(), View::default(), ManualClock::new());
    let app = running(&store, &view, &clock).await;
    view.fails([1, 2], Failing::Passing);
    seated(&app, [1, 2]).await;
    view.handed();
    let before = store.passing_reads();
    store.fail_read(1);
    passes(&clock, HOUR).await;
    assert_eq!(view.handed(), [0; 0], "nothing could be read");
    assert_eq!(store.passing_reads(), before + 1);
    assert_eq!(next_wake(&clock), Some(HOUR + Duration::from_secs(1)));
    passes(&clock, Duration::from_secs(1)).await;
    assert_eq!(view.handed(), [2], "the other, after one pause");
    view.copes();
    passes(&clock, TimeLimit::from(crate::report::RETRY.max).into()).await;
    assert_eq!(
        letters(&store).await,
        [2],
        "handled long before a whole age"
    );
    app.shutdown(Duration::ZERO).await;
}

/// Why: an operator, or the stream's next event, may have the event handled at the
/// very moment that its dead letter is due. It is there no more then; the task goes
/// on to the next, and does not look for it again.
#[tokio::test]
async fn a_dead_letter_gone_as_it_is_put_back_is_passed_over() {
    let (store, view, clock) = (Stored::default(), View::default(), ManualClock::new());
    let app = running(&store, &view, &clock).await;
    view.fails([1, 2], Failing::Passing);
    seated(&app, [1, 2]).await;
    view.copes();
    view.handed();
    let handled = store.inner().clone();
    store.before(At::Letters, move |_| handled_elsewhere(&handled, 1));
    let before = store.passing_reads();
    passes(&clock, HOUR).await;
    assert_eq!((view.handed(), letters(&store).await), (vec![2], vec![]));
    assert_eq!(store.passing_reads(), before + 3);
    assert_eq!(next_wake(&clock), None);
    app.shutdown(Duration::ZERO).await;
}

/// The view handled the first event of table `n`, through another copy of it.
fn handled_elsewhere(store: &MemoryStore, n: u8) {
    use angzarr_embedded::StreamRef;
    use angzarr_ports::contract::mark;
    use angzarr_ports::{EventStore, PositionKey, Write};
    let stream = StreamRef::main("table", angzarr_ports::Uuid::from_bytes([n; 16]));
    let key = PositionKey {
        handler: VIEW,
        stream,
    };
    let marks = [mark(key, 0, 1)];
    let write = store.write(Write::marks(VIEW, &marks));
    let mut write = std::pin::pin!(write);
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(
        write.as_mut().poll(&mut cx).is_ready(),
        "it answers at once"
    );
}

/// Why (ruling 530): after a long outage many come back together. They are put back
/// one after the other, each once the one before it has ended: all at once would be
/// the load that brings the thing that was away down again. A stop meanwhile begins
/// no further one, and waits no longer than it was given.
#[tokio::test]
async fn many_due_together_come_one_after_the_other_and_none_after_a_stop() {
    let (store, clock) = (Stored::default(), ManualClock::new());
    let failing = View::default();
    let app = built(&store, &failing, &clock);
    let app = app.start().await.expect("starts");
    failing.fails(1..=5, Failing::Passing);
    seated(&app, 1..=5).await;
    app.shutdown(Duration::ZERO).await;

    clock.set_ahead(HOUR);
    let gate = Arc::new(Notify::new());
    let view = View {
        gate: Some(Arc::clone(&gate)),
        ..View::default()
    };
    let living = Living::default();
    let built = built(&store, &view, &clock).put_back_after(HOUR);
    let app = built.spawn_on(Arc::new(living.clone())).start().await;
    let app = app.expect("starts");
    for n in 1..=3 {
        settled().await;
        assert_eq!(view.handed(), [n], "one at a time");
        gate.notify_one();
    }
    settled().await;
    assert_eq!(view.handed(), [4]);
    let stopped = async {
        app.shutdown(Duration::from_secs(5)).await;
    };
    let meanwhile = async {
        settled().await;
        assert_eq!(next_wake(&clock), Some(Duration::from_secs(5)));
        clock.advance(Duration::from_secs(5));
    };
    tokio::join!(stopped, meanwhile);
    settled().await;
    assert_eq!(view.handed(), [0; 0], "the fifth is not begun");
    assert_eq!(letters(&store).await, [4, 5]);
    assert_eq!(living.0.load(Ordering::SeqCst), 0, "no task is left");
}

/// Why: a clock is set back, by NTP a little or by a person a lot, and what failed
/// before then is stamped later than the clock reads. The task that sleeps for such
/// a dead letter finds it due when it wakes, not when the clock is there again.
#[tokio::test]
async fn a_clock_set_back_does_not_hold_up_the_dead_letter_that_is_waited_for() {
    let (store, view, clock) = (Stored::default(), View::default(), ManualClock::new());
    clock.set_ahead(DAYS);
    let app = running(&store, &view, &clock).await;
    view.fails([1], Failing::Passing);
    seated(&app, [1]).await;
    view.copes();
    clock.set_ahead(Duration::ZERO);
    passes(&clock, HOUR).await;
    assert_eq!((view.handed(), letters(&store).await), (vec![1, 1], vec![]));
    assert_eq!(next_wake(&clock), None);
    app.shutdown(Duration::ZERO).await;
}

/// Why: a round that has passed a dead letter stamped before the clock was set back
/// must not pass over what fails after, whose stamps are all earlier: each is put
/// back at its age, whether or not a round is under way.
#[tokio::test]
async fn a_clock_set_back_holds_up_no_dead_letter_that_fails_after() {
    for under_way in [false, true] {
        let (store, view, clock) = (Stored::default(), View::default(), ManualClock::new());
        clock.set_ahead(DAYS);
        let app = running(&store, &view, &clock).await;
        view.fails([1, 2], Failing::Passing);
        seated(&app, [1]).await;
        if under_way {
            passes(&clock, HOUR).await;
            assert_eq!(view.handed(), [1, 1], "it had its turn and failed again");
        }
        clock.set_ahead(Duration::ZERO);
        seated(&app, [2]).await;
        view.copes();
        view.handed();
        passes(&clock, HOUR).await;
        assert_eq!(view.handed(), [1, 2], "{under_way}");
        assert_eq!(letters(&store).await, [0; 0], "{under_way}");
        assert_eq!(next_wake(&clock), None);
        app.shutdown(Duration::ZERO).await;
    }
}

/// Why: one dead letter that fails again at every age is always the first by the
/// clock, once that was set back: the one from before then must not wait behind it
/// until the clock is there again.
#[tokio::test]
async fn one_that_fails_again_and_again_does_not_hold_up_one_from_before_the_clock_was_set_back() {
    let (store, view, clock) = (Stored::default(), View::default(), ManualClock::new());
    clock.set_ahead(DAYS);
    let app = built(&store, &view, &clock).start().await.expect("starts");
    view.fails([1, 2], Failing::Passing);
    seated(&app, [1]).await;
    clock.set_ahead(Duration::ZERO);
    seated(&app, [2]).await;
    app.shutdown(Duration::ZERO).await;
    view.copes();
    view.fails([2], Failing::Passing);
    let app = running(&store, &view, &clock).await;
    for _ in 0..3 {
        passes(&clock, HOUR).await;
    }
    assert_eq!(letters(&store).await, [2]);
    let tried = view.handed().into_iter().filter(|n| *n == 2).count();
    assert_eq!(tried, 4, "as it was recorded, and once at each age");
    app.shutdown(Duration::ZERO).await;
}

/// Why: a suspended handler's dead letter keeps its stamp, however far that is ahead
/// of a clock set back. It is due at every look until the clock is there, and is all
/// the same looked at no more often than once in an age.
#[tokio::test]
async fn one_that_cannot_be_put_back_is_passed_over_also_while_its_stamp_is_ahead() {
    let (store, view, clock) = (Stored::default(), View::default(), ManualClock::new());
    clock.set_ahead(DAYS);
    let built = built(&store, &view, &clock).put_back_after(HOUR);
    let app = (built.suspend_after(NonZeroU32::MIN).start().await).expect("starts");
    view.fails([1, 2], Failing::Passing);
    view.fails([3], Failing::Permanent);
    seated(&app, [1, 3]).await;
    assert_eq!(view.handed(), [1, 3], "suspended from here on");
    clock.set_ahead(Duration::ZERO);
    let before = store.passing_reads();
    for age in 1..=3 {
        passes(&clock, HOUR).await;
        assert_eq!(next_wake(&clock), Some((age + 1) * HOUR));
        assert_eq!(store.passing_reads(), before + 2 * age);
    }
    assert_eq!((view.handed(), letters(&store).await), (vec![], vec![1, 2]));
    app.shutdown(Duration::ZERO).await;
}

/// Why: a clock set forward makes a dead letter look older than it is. That may
/// have it put back early, once; but none may be lost by it, neither the one that
/// the task sleeps for nor one that fails behind a round that has begun.
#[tokio::test]
async fn a_clock_set_forward_loses_no_dead_letter() {
    for under_way in [false, true] {
        let (store, view, clock) = (Stored::default(), View::default(), ManualClock::new());
        let app = running(&store, &view, &clock).await;
        view.fails([1, 2], Failing::Passing);
        seated(&app, [1]).await;
        if under_way {
            passes(&clock, HOUR).await;
        }
        clock.set_ahead(DAYS);
        seated(&app, [2]).await;
        view.copes();
        passes(&clock, HOUR).await;
        assert_eq!(letters(&store).await, [0; 0], "{under_way}");
        assert_eq!(next_wake(&clock), None);
        app.shutdown(Duration::ZERO).await;
    }
}

/// What `logged` says of dead letters put back by their age: the stream and what
/// became of each. Nothing is said to be an operator's act.
fn put_back_by_age(logged: &Logged) -> Vec<(String, String)> {
    assert!(logged.of(log::ACTS).is_empty(), "nobody asked");
    let lines = logged.of(log::BUS).into_iter().filter_map(|line| {
        let field = |name| line.field(name).unwrap_or_default().to_string();
        let told = field("message") == "a dead letter was put back by its age";
        told.then(|| {
            assert_eq!(field(log::SUBSCRIPTION), VIEW);
            assert_eq!(field(log::SEQUENCE), "0");
            (field(log::STREAM), field(log::OUTCOME))
        })
    });
    lines.collect()
}

/// `n`'s table and what became of its dead letter, as the log has it.
fn said(n: u8, outcome: &str) -> (String, String) {
    let root = angzarr_ports::Uuid::from_bytes([n; 16]);
    (format!("table/{root}"), outcome.to_string())
}

/// Why: the log of what operators did is read to know what people did. What the
/// age did is no person's act, and says so, once for each dead letter whose event
/// was handed out.
#[tokio::test]
async fn the_log_says_that_the_age_put_a_dead_letter_back_and_no_operator() {
    let (store, view, clock) = (Stored::default(), View::default(), ManualClock::new());
    let logged = Logged::new();
    let built = built(&store, &view, &clock).put_back_after(HOUR);
    let built = built.spawn_on(Arc::new(Logging(logged.clone())));
    let app = built.start().await.expect("it starts");
    view.fails([1, 2], Failing::Passing);
    seated(&app, [1, 2]).await;
    view.copes();
    view.fails([2], Failing::Passing);
    passes(&clock, HOUR).await;
    let lines = [said(1, "handled"), said(2, "failed_again")];
    assert_eq!(put_back_by_age(&logged), lines);
    app.shutdown(Duration::ZERO).await;
}

/// Why: the dead letters of a handler that is suspended for a week, or that the
/// application no longer has, come due at every age. Nothing is done with them, and
/// a line for each at each age, without end, would bury the log.
#[tokio::test]
async fn one_that_is_passed_over_writes_no_line_at_any_age() {
    let (store, view, clock) = (Stored::default(), View::default(), ManualClock::new());
    let suspends = built(&store, &view, &clock).suspend_after(NonZeroU32::MIN);
    let app = suspends.start().await.expect("starts");
    view.fails([1, 2], Failing::Passing);
    view.fails([3], Failing::Permanent);
    seated(&app, [1, 2, 3]).await;
    app.shutdown(Duration::ZERO).await;
    let there = built(&store, &view, &clock);
    let gone = App::builder(Arc::clone(&store), registry(), Arc::clone(&clock));
    for (handler, built) in [("suspended", there), ("gone", gone)] {
        let logged = Logged::new();
        let built = built.spawn_on(Arc::new(Logging(logged.clone())));
        let app = built.put_back_after(HOUR).start().await.expect("starts");
        for _ in 0..3 {
            passes(&clock, HOUR).await;
        }
        assert!(put_back_by_age(&logged).is_empty(), "{handler}");
        assert_eq!(letters(&store).await, [1, 2, 3], "{handler}");
        app.shutdown(Duration::ZERO).await;
    }
}

/// Why: an age of zero would hand a failing event out again without a pause, for as
/// long as it fails. It is refused as the application starts, as any wrong setting
/// is, never read as "off". A negative one counts as zero (ruling 544).
#[tokio::test]
async fn an_age_of_zero_is_refused_at_the_start() {
    for age in [SignedDuration::ZERO, SignedDuration::from_secs(-1)] {
        let (store, view, clock) = (Stored::default(), View::default(), ManualClock::new());
        let built = built(&store, &view, &clock).put_back_after(age);
        let refused = built.start().await.err();
        let cause = coded_diagnostic::Report::of(&PutBackAfterZero);
        assert_eq!(refused, Some(HostError::Register { cause }));
        assert_eq!(store.passing_reads(), 0, "before anything runs");
    }
}
