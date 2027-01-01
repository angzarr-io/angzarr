//! The clock, on a list in memory, a time that the test moves by hand
//! and a scheduler that keeps what it is told and answers as the test says. The
//! list has no projector here, so a row stays until the test takes it away: a list
//! that is behind, for as long as a test wants it.

use angzarr_proto::time::TimeLimit;
use std::collections::BTreeSet;
use std::future::Future;
use std::sync::{Mutex, MutexGuard};

use angzarr_embedded::Any;
use angzarr_embedded::angzarr_bus::{StopHandle, stop};
use angzarr_embedded::angzarr_proto::google::rpc::Code;
use angzarr_embedded::angzarr_proto::{BoxFuture, CodedError, Deadline};
use angzarr_embedded::angzarr_proto_transport_distributed::v1 as distributed;
use angzarr_embedded::coded_diagnostic::Diagnostic as _;
use angzarr_embedded::markup::{AsyncProjector as _, ProjectionContext, Received, pack_message};
use angzarr_embedded::v1::{CommandBook, Cover, EventMeta, ReferenceBook, fact_page};
use prost::Message as _;

use super::*;
use crate::domain::{AlarmArmed, AlarmFired};
use crate::memory::MemoryAlarms;
use crate::wire;

const MINUTE: Duration = Duration::from_secs(60);

/// How long the clock lets the scheduler take to answer.
const LIMIT: Duration = Duration::from_secs(10);

/// How long a test waits for the clock before it fails: never the way it passes.
const SAFETY_NET: Duration = Duration::from_secs(20);

fn seconds(seconds: u64) -> Duration {
    Duration::from_secs(seconds)
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().expect("no test panics with it")
}

/// A look at the list that has ended in a wait: what the time read as it began,
/// and how long the wait is.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Look {
    began: Duration,
    waits: Duration,
}

/// The host's time, moved by hand. Its instant can be set apart from what has
/// passed on it, as a computer's clock is.
#[derive(Default)]
struct HandTime {
    passed: watch::Sender<Duration>,
    reads: Mutex<Duration>,
    /// What it read first since the last wait.
    began: Mutex<Option<Duration>>,
    looks: watch::Sender<Vec<Look>>,
}

impl HandTime {
    fn at(reads: u64) -> Arc<HandTime> {
        let time = HandTime::default();
        time.set(seconds(reads));
        Arc::new(time)
    }

    /// The computer's clock set to `reads`: no time passes by it.
    fn set(&self, reads: Duration) {
        *locked(&self.reads) = reads;
    }

    /// `span` passes.
    fn passes(&self, span: Duration) {
        *locked(&self.reads) += span;
        self.passed.send_modify(|passed| *passed += span);
    }
}

impl Time for HandTime {
    fn sleep(&self, after: Duration) -> BoxFuture<'_, ()> {
        let end = self.passed.borrow().saturating_add(after);
        let began = locked(&self.began).take().expect("the time was read");
        let look = Look {
            began,
            waits: after,
        };
        self.looks.send_modify(|looks| looks.push(look));
        let mut passed = self.passed.subscribe();
        Box::pin(async move {
            let _ = passed.wait_for(|passed| *passed >= end).await;
        })
    }

    fn now(&self) -> Timestamp {
        let reads = *locked(&self.reads);
        locked(&self.began).get_or_insert(reads);
        Timestamp::UNIX_EPOCH + reads
    }

    fn steady(&self) -> Duration {
        *self.passed.borrow()
    }

    fn draw(&self) -> f64 {
        0.5
    }
}

/// A fact that the scheduler was told, and how long it had to answer.
type Told = (ReferenceBook, Option<Duration>);

/// The scheduler that the clock calls.
#[derive(Clone, Default)]
struct Scheduler {
    /// Its deadlines pass on it.
    time: Arc<HandTime>,
    told: Arc<Mutex<Vec<Told>>>,
    /// The alarms, by name, that it fails each time it is told of.
    fails: Arc<Mutex<BTreeSet<&'static str>>>,
    /// The alarms, by name, about which it does not answer in time.
    hangs: Arc<Mutex<BTreeSet<String>>>,
    /// Each alarm that it was told of, by name, and what had passed by then.
    asked: Arc<watch::Sender<Vec<(String, Duration)>>>,
}

/// The fact in `book`.
fn due_in(book: &ReferenceBook) -> wire::RecordAlarmDue {
    let page = book.page.as_ref().expect("a page");
    let payload = page.payload.as_ref().expect("a payload");
    wire::RecordAlarmDue::decode(payload.value.clone()).expect("a RecordAlarmDue")
}

impl Scheduler {
    /// The alarms that it was told of, by name, in order.
    fn names(&self) -> Vec<String> {
        let told = locked(&self.told);
        told.iter().map(|(book, _)| due_in(book).alarm_id).collect()
    }

    fn answered(&self, book: &ReferenceBook) -> Result<distributed::Accepted, CodedError> {
        let named = due_in(book).alarm_id;
        match locked(&self.fails).contains(&*named) {
            true => Err(CodedError::from_diagnostic(
                Code::Internal,
                &angzarr_embedded::DiagnosticToWire::to_wire(&SchedulerError::AlarmWithoutName),
            )),
            false => Ok(distributed::Accepted::default()),
        }
    }

    /// The answer of a client whose call hangs, once `deadline`, counted from
    /// here, has passed.
    fn given_up(
        &self,
        deadline: Deadline,
    ) -> impl Future<Output = Result<distributed::Accepted, CodedError>> + use<> {
        let mut passed = self.time.passed.subscribe();
        let end = deadline
            .span()
            .map(|span| *passed.borrow() + TimeLimit::from(span).into());
        let fell = self.time.now();
        async move {
            let over = |passed: &Duration| end.is_some_and(|end| *passed >= end);
            drop(passed.wait_for(over).await.expect("the time is there"));
            Err(CodedError::deadline_passed(fell))
        }
    }
}

impl distributed::CommandHandlerCoordinatorService for Scheduler {
    fn record<'a>(
        &'a self,
        book: &'a ReferenceBook,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<distributed::Accepted, CodedError>> {
        locked(&self.told).push((
            book.clone(),
            deadline.span().map(|span| TimeLimit::from(span).into()),
        ));
        let named = due_in(book).alarm_id;
        let hangs = locked(&self.hangs).contains(&named);
        let given_up = hangs.then(|| self.given_up(deadline));
        let at = self.time.steady();
        self.asked.send_modify(|asked| asked.push((named, at)));
        Box::pin(async move {
            match given_up {
                Some(given_up) => given_up.await,
                None => self.answered(book),
            }
        })
    }

    fn handle<'a>(
        &'a self,
        _: &'a CommandBook,
        _: Deadline,
    ) -> BoxFuture<'a, Result<distributed::CommandResult, CodedError>> {
        unreachable!("the clock sends facts")
    }

    fn handle_sync<'a>(
        &'a self,
        _: &'a distributed::HandleSyncRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<distributed::CommandSyncResult, CodedError>> {
        unreachable!("the clock sends facts")
    }

    fn record_sync<'a>(
        &'a self,
        _: &'a distributed::RecordSyncRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<distributed::AcceptedSync, CodedError>> {
        unreachable!("the clock waits for no handler")
    }
}

/// A clock and what it is given.
struct Fixture {
    table: MemoryAlarms,
    list: AlarmList,
    time: Arc<HandTime>,
    scheduler: Scheduler,
    reported: Arc<Mutex<Vec<SchedulerError>>>,
    pause: Option<Duration>,
    stop: StopHandle,
    stopped: Stop,
}

/// `ends`, or the test fails.
async fn soon<T>(what: &str, ends: impl Future<Output = T>) -> T {
    let ended = tokio::time::timeout(SAFETY_NET, ends).await;
    ended.unwrap_or_else(|_| panic!("never happened: {what}"))
}

fn root(byte: u8) -> Uuid {
    Uuid::from_bytes([byte; 16])
}

impl Fixture {
    /// A list with nothing in it, and a clock not yet run, at the second `now`.
    async fn at(now: u64) -> Fixture {
        let table = MemoryAlarms::default();
        let list = AlarmList::on(table.clone()).await.expect("made");
        let (stop, stopped) = stop();
        let time = HandTime::at(now);
        Fixture {
            table,
            list,
            scheduler: Scheduler {
                time: time.clone(),
                ..Scheduler::default()
            },
            time,
            reported: Arc::default(),
            pause: None,
            stop,
            stopped,
        }
    }

    /// `event`, at `sequence` of the scheduler's stream `stream`, in the list.
    async fn handed(&self, stream: u8, sequence: u64, event: Any) {
        let scheduler = Cover {
            aggregate: "scheduler".to_string(),
            root: Some(root(stream)),
            edition: None,
        };
        let meta = EventMeta {
            correlation_id: Some(root(stream.wrapping_add(0xc0))),
            ..EventMeta::default()
        };
        let ctx = ProjectionContext::of(scheduler, sequence, meta);
        let mut list = self.list.clone();
        let event = Received::packed(&event);
        let kept = list.project(&event, &ctx).expect("followed").await;
        kept.expect("kept");
    }

    /// The alarm `name`, set for the second `at` by the event at `sequence` of the
    /// scheduler's stream `stream`.
    async fn set(&self, stream: (u8, u64), name: &str, at: i64) {
        self.set_at(stream, name, Timestamp::constant(at, 0)).await;
    }

    /// The same, for the instant `at`.
    async fn set_at(&self, (stream, sequence): (u8, u64), name: &str, at: Timestamp) {
        let armed = AlarmArmed {
            target: Cover {
                aggregate: "order".to_string(),
                root: Some(root(stream)),
                edition: None,
            },
            alarm_id: name.to_string(),
            at,
        };
        self.handed(stream, sequence, pack_message(armed)).await;
    }

    /// The alarm `name`, set in the scheduler's stream `stream`, has fired there.
    async fn fired(&self, stream: u8, name: &str) {
        let fired = AlarmFired {
            target: Cover::default(),
            alarm_id: name.to_string(),
            at: Timestamp::default(),
        };
        self.handed(stream, 1, pack_message(fired)).await;
    }

    /// The scheduler does not answer in time about the alarm `name`.
    fn hangs(&self, name: &str) {
        locked(&self.scheduler.hangs).insert(name.to_string());
    }

    /// What the scheduler is told `nth`, counted from 1, once it is: the alarm's
    /// name, and how many seconds had passed.
    async fn asked(&self, nth: usize) -> (String, u64) {
        let mut asked = self.scheduler.asked.subscribe();
        let what = format!("the scheduler is told of an alarm, time {nth}");
        let told = soon(&what, asked.wait_for(|asked| asked.len() >= nth)).await;
        let (name, at) = told.expect("the scheduler is there")[nth - 1].clone();
        (name, at.as_secs())
    }

    /// The clock, running as the host's task.
    fn runs(&self) -> tokio::task::JoinHandle<()> {
        let client = SchedulerAggregateClient::new(self.scheduler.clone());
        let clock = Clock::of(self.list.clone(), client, self.time.clone());
        let clock = match self.pause {
            Some(longest) => clock.pause(longest),
            None => clock,
        };
        let reported = self.reported.clone();
        let report = move |error: &SchedulerError| locked(&reported).push(error.clone());
        tokio::spawn(clock.run(self.stopped.clone(), report))
    }

    /// The clock's `nth` look, counted from 1, once it has ended.
    async fn look(&self, nth: usize) -> Look {
        let mut looks = self.time.looks.subscribe();
        let looked = soon("a look", looks.wait_for(|looks| looks.len() >= nth)).await;
        looked.expect("the time is there")[nth - 1]
    }

    /// How many looks there were.
    fn looks(&self) -> usize {
        self.time.looks.borrow().len()
    }

    /// The codes reported, each with the alarm it names.
    fn reports(&self) -> Vec<String> {
        let reported = locked(&self.reported);
        let short = |error: &SchedulerError| match error {
            SchedulerError::NotFired { alarm_id, .. } => format!("{} {alarm_id}", error.code()),
            _ => error.code().to_string(),
        };
        reported.iter().map(short).collect()
    }
}

/// Why (C-1927, C-1929, C-1932): a start tells the scheduler of what came due
/// while nothing ran, earliest first, and of nothing that is not due. The fact
/// holds what the scheduler needs to know the setting by, under an id that any
/// other clock gives it too, and belongs to the work that set the alarm.
#[tokio::test]
async fn what_is_due_is_told_at_the_start_earliest_first() {
    let f = Fixture::at(1_000).await;
    f.set((1, 4), "late", 900).await;
    f.set((2, 7), "later", 1_000).await;
    f.set((3, 0), "first", 700).await;
    f.set((4, 0), "waits", 1_030).await;
    f.runs();
    let look = f.look(1).await;
    assert_eq!(f.scheduler.names(), ["first", "late", "later"]);
    assert_eq!(look.waits, seconds(30), "until the next one is due");
    let (book, limit) = locked(&f.scheduler.told)[1].clone();
    let to = book.cover.clone().expect("a cover");
    assert_eq!((&*to.aggregate, to.root), ("scheduler", Some(root(1))));
    let page = book.page.clone().expect("a page");
    assert_eq!(due_in(&book).armed_at_sequence, Some(Sequence::at(4)));
    assert_eq!(page.correlation_id, Some(root(0xc1)));
    let Some(fact_page::Provenance::External(origin)) = page.provenance else {
        panic!("an outside fact: {page:?}");
    };
    assert_eq!(origin.external_id, "4");
    assert_eq!(limit, Some(LIMIT), "nobody waits for ever");
}

/// Why (C-1927): an alarm waits for its instant to the end, then fires at once
/// and not at the pause that would have come later.
#[tokio::test]
async fn an_alarm_fires_at_its_instant() {
    let f = Fixture::at(1_000).await;
    f.set((1, 0), "pay", 1_030).await;
    f.runs();
    assert_eq!(f.look(1).await.waits, seconds(30));
    assert_eq!(f.scheduler.names(), Vec::<String>::new());
    f.time.passes(seconds(30));
    assert_eq!(f.look(2).await.began, seconds(1_030));
    assert_eq!(f.scheduler.names(), ["pay"]);
}

/// Why: what is recorded has whole microseconds. An alarm that is set finer, and went off
/// in its very microsecond, would be recorded before its own deadline: an aggregate that
/// checks that takes it for too early, and it never comes again.
#[tokio::test]
async fn an_alarm_finer_than_a_microsecond_fires_once_a_record_can_say_so() {
    let (fine, rest) = (Duration::from_nanos(789), Duration::from_nanos(211));
    let f = Fixture::at(1_000).await;
    f.set_at((1, 0), "pay", Timestamp::constant(1_030, 789))
        .await;
    f.runs();
    assert_eq!(f.look(1).await.waits, seconds(30) + fine);
    f.time.passes(seconds(30) + fine);
    // It rests, and does not look again and again until the microsecond is over.
    assert_eq!(f.look(2).await.waits, fine);
    assert_eq!(f.scheduler.names(), Vec::<String>::new());
    f.time.passes(rest);
    f.time.passes(fine);
    f.look(3).await;
    assert_eq!(f.scheduler.names(), ["pay"]);
}

/// Why (C-1922): a deadline that has passed when it is set is not left to the next
/// pause: the row wakes the clock, no time passing.
#[tokio::test]
async fn an_alarm_that_is_set_wakes_the_clock() {
    let f = Fixture::at(1_000).await;
    f.runs();
    assert_eq!(f.look(1).await.waits, MINUTE, "nothing is set");
    f.set((1, 0), "pay", 900).await;
    f.look(2).await;
    assert_eq!(f.scheduler.names(), ["pay"]);
    f.set((2, 0), "later", 1_010).await;
    assert_eq!(f.look(3).await.waits, seconds(10), "the earlier instant");
}

/// Why (C-2266): a computer that slept, or whose clock was set, ends no wait. The
/// pause does, a minute or what the host says, so an alarm that came due by the
/// jump is that late at most.
#[tokio::test]
async fn a_jump_of_the_time_is_noticed_at_the_pause() {
    for (named, pause) in [(None, MINUTE), (Some(seconds(10)), seconds(10))] {
        let mut f = Fixture::at(1_000).await;
        f.pause = named;
        f.set((1, 0), "pay", 1_900).await;
        f.runs();
        assert_eq!(f.look(1).await.waits, pause);
        f.time.set(seconds(2_000));
        f.time.passes(pause);
        f.look(2).await;
        assert_eq!(f.scheduler.names(), ["pay"]);
    }
}

/// Why (C-1930, SCHED-FIRE-004): one alarm that cannot be fired, its scheduler's
/// store away for instance, is no reason for another to wait. The operator is
/// told which, and why, each time: the row stays, and nobody else would say that
/// the target waits in vain. It is tried once in a pause, however often the list
/// changes meanwhile, or a list that is busy would make it spin.
#[tokio::test]
async fn one_that_fails_is_reported_and_tried_again_after_the_pause() {
    let f = Fixture::at(1_000).await;
    locked(&f.scheduler.fails).insert("settle");
    f.set((1, 0), "settle", 900).await;
    f.set((2, 0), "pay", 950).await;
    f.runs();
    assert_eq!(f.look(1).await.waits, MINUTE, "it does not spin");
    assert_eq!(f.scheduler.names(), ["settle", "pay"]);
    let failed = locked(&f.reported)[0].clone();
    let SchedulerError::NotFired {
        aggregate,
        root: target,
        cause,
        ..
    } = &failed
    else {
        panic!("not fired: {failed:?}");
    };
    assert_eq!((&**aggregate, target), ("order", &root(1).to_string()));
    assert_eq!(cause.code(), "angzarr-scheduler-alarm-without-name");

    f.set((3, 0), "other", 2_000).await;
    f.look(2).await;
    assert_eq!(f.scheduler.names(), ["settle", "pay"], "not yet again");
    f.fired(2, "pay").await;

    for nth in 2..4 {
        f.time.passes(MINUTE);
        f.look(nth + 1).await;
        assert_eq!(f.reports(), vec!["angzarr-scheduler-not-fired settle"; nth]);
    }
    locked(&f.scheduler.fails).clear();
    f.time.passes(MINUTE);
    f.look(5).await;
    assert_eq!(f.scheduler.names().len(), 5, "and once it can be, it is");
    assert_eq!(f.reports().len(), 3);
}

/// Why (C-1930, SCHED-FIRE-004): an alarm about which the scheduler does not
/// answer is given up, and then rests for a whole pause, as one that fails at once
/// does. Counted from when it was sent, its rest would be over as it is given up,
/// and it would take up all of the clock's time.
#[tokio::test]
async fn an_alarm_that_hangs_rests_for_a_pause_once_it_is_given_up() {
    let f = Fixture::at(1_000).await;
    f.hangs("stuck");
    f.set((1, 0), "stuck", 900).await;
    f.set((2, 0), "pay", 950).await;
    f.runs();
    assert_eq!(f.asked(1).await, ("stuck".to_string(), 0));
    f.time.passes(LIMIT);
    assert_eq!(f.asked(2).await, ("pay".to_string(), 10));
    assert_eq!(f.look(1).await.waits, MINUTE);
    assert_eq!(f.reports(), ["angzarr-scheduler-not-fired stuck"]);
    f.fired(2, "pay").await;

    f.time.passes(seconds(20));
    f.set((3, 0), "other", 950).await;
    assert_eq!(f.asked(3).await, ("other".to_string(), 30), "at once");
    assert_eq!(f.look(2).await.waits, seconds(40), "the rest of the pause");
    f.fired(3, "other").await;
    f.time.passes(seconds(40));
    assert_eq!(f.asked(4).await, ("stuck".to_string(), 70));
}

/// Why (C-1930, SCHED-FIRE-004): one that is tried again comes after those that
/// the scheduler was never told of, though it is the oldest, and several of them
/// do not come first either: an alarm that is set, or whose instant is reached,
/// while one hangs waits for that one and not for the rest.
#[tokio::test]
async fn what_is_tried_again_gives_way_to_what_was_not_told_yet() {
    for waits_already in [false, true] {
        let f = Fixture::at(1_000).await;
        for (stream, name) in [(1, "stuck"), (2, "stuck too")] {
            f.hangs(name);
            f.set((stream, 0), name, 900).await;
        }
        f.runs();
        for nth in 1..=2 {
            f.asked(nth).await;
            f.time.passes(LIMIT);
        }
        f.look(1).await;
        if waits_already {
            f.set((3, 0), "pay", 1_085).await;
            f.look(2).await;
        }
        f.time.passes(MINUTE);
        assert_eq!(f.asked(3).await, ("stuck".to_string(), 80));
        if !waits_already {
            f.set((3, 0), "pay", 950).await;
        }
        f.time.passes(LIMIT);
        assert_eq!(f.asked(4).await, ("pay".to_string(), 90));
        assert_eq!(f.asked(5).await, ("stuck too".to_string(), 90));
    }
}

/// Why: how late the hundredth of a hundred alarms that are due at once is, those
/// before it hanging: the limit for each that hangs, once. The first of them have
/// rested their pause by then, and still come after it.
#[tokio::test]
async fn the_hundredth_alarm_is_late_by_one_limit_for_each_that_hangs() {
    for hanging in [1, 60] {
        let f = Fixture::at(1_000).await;
        for n in 1..=100 {
            let name = format!("alarm {n}");
            f.set((n, 0), &name, 900).await;
            if n <= hanging {
                f.hangs(&name);
            }
        }
        f.runs();
        for nth in 1..=hanging {
            f.asked(nth.into()).await;
            f.time.passes(LIMIT);
        }
        let late = u64::from(hanging) * LIMIT.as_secs();
        assert_eq!(f.asked(100).await, ("alarm 100".to_string(), late));
    }
}

/// Why: a host that names a pause shorter than the limit wants a clock that is not
/// held up for longer than that.
#[tokio::test]
async fn the_scheduler_has_no_longer_to_answer_than_the_pause() {
    let mut f = Fixture::at(1_000).await;
    f.pause = Some(seconds(3));
    f.set((1, 0), "pay", 900).await;
    f.runs();
    f.look(1).await;
    assert_eq!(locked(&f.scheduler.told)[0].1, Some(seconds(3)));
}

/// Why (C-1930): an alarm that failed is tried again a pause later, not at the end
/// of whichever pause the clock is in by then, which could be almost two.
#[tokio::test]
async fn the_clock_wakes_when_a_failed_alarm_has_rested() {
    let f = Fixture::at(1_000).await;
    locked(&f.scheduler.fails).insert("settle");
    f.set((1, 0), "settle", 900).await;
    f.runs();
    f.look(1).await;
    f.time.passes(seconds(59));
    f.set((2, 0), "other", 2_000).await;
    assert_eq!(f.look(2).await.waits, seconds(1));
    f.time.passes(seconds(1));
    assert_eq!(f.asked(2).await, ("settle".to_string(), 60));
    assert_eq!(f.look(3).await.waits, MINUTE, "and rests again");
}

/// Why (C-1928, second row): while the list is behind, the row of an alarm that
/// fired is still there. The clock says so again, under the same id, for it cannot
/// know better, but once in a pause.
#[tokio::test]
async fn a_row_that_stays_is_told_again_under_the_same_id() {
    let f = Fixture::at(1_000).await;
    f.set((1, 5), "pay", 900).await;
    f.runs();
    f.look(1).await;
    f.time.passes(MINUTE);
    f.look(2).await;
    let told = locked(&f.scheduler.told).clone();
    assert_eq!(told.len(), 2);
    assert_eq!(told[0], told[1]);
}

/// Why: a copy that stood still can put the row of an alarm back after the event that
/// took it away, and no event comes for it any more: the clock would tell of it for
/// ever. It is taken away once the scheduler has confirmed it twice, a pause apart,
/// and one that the scheduler does not answer for is not.
#[tokio::test]
async fn a_row_that_no_event_takes_away_goes_in_the_end() {
    let f = Fixture::at(1_000).await;
    locked(&f.scheduler.fails).insert("settle");
    f.set((1, 5), "pay", 900).await;
    f.set((2, 0), "settle", 950).await;
    f.runs();
    for nth in 1..=3 {
        f.look(nth).await;
        f.time.passes(MINUTE);
    }
    f.look(4).await;
    let told = f.scheduler.names();
    let of = |name| told.iter().filter(|told| *told == name).count();
    assert_eq!((of("pay"), of("settle")), (2, 4));
    let left = f.list.due(Timestamp::MAX).await.expect("read");
    let left: Vec<_> = left.iter().map(|alarm| &*alarm.alarm_id).collect();
    assert_eq!(left, ["settle"]);
}

/// Why: the alarm can be set again between the scheduler's answer and the removal, and
/// the row is then the new setting's.
#[tokio::test]
async fn a_row_that_was_set_since_it_was_read_is_left() {
    let f = Fixture::at(1_000).await;
    f.set((1, 5), "pay", 900).await;
    let read = f.list.due(Timestamp::MAX).await.expect("read");
    f.set((1, 6), "pay", 2_000).await;
    f.list.forget(&read[0]).await.expect("asked");
    let left = f.list.due(Timestamp::MAX).await.expect("read");
    assert_eq!(left[0].armed_at, 6);
    f.list.forget(&left[0]).await.expect("asked");
    assert_eq!(f.list.due(Timestamp::MAX).await.expect("read"), []);
}

/// Why (C-1923): an alarm that was set again is another one, though its name is
/// the same: it does not wait for the pause of the first.
#[tokio::test]
async fn an_alarm_set_again_is_told_of_at_once() {
    let f = Fixture::at(1_000).await;
    f.set((1, 0), "pay", 900).await;
    f.runs();
    f.look(1).await;
    f.set((1, 2), "pay", 900).await;
    f.look(2).await;
    let told = locked(&f.scheduler.told).clone();
    let sequences = told.iter().map(|(book, _)| due_in(book).armed_at_sequence);
    let expected = [0, 2].map(|sequence| Some(Sequence::at(sequence)));
    assert_eq!(sequences.collect::<Vec<_>>(), expected);
}

/// Why: a list that cannot be read, its database away for instance, fires nothing. An
/// operator hears of it, the clock tries again after the pause and does not spin,
/// and what came due meanwhile fires once it can be read.
#[tokio::test]
async fn a_list_that_cannot_be_read_is_reported_and_read_again() {
    let f = Fixture::at(1_000).await;
    f.set((1, 0), "pay", 900).await;
    f.table.is_away(true);
    f.runs();
    assert_eq!(f.look(1).await.waits, MINUTE);
    assert_eq!(f.reports(), ["angzarr-scheduler-list"]);
    f.table.is_away(false);
    f.time.passes(MINUTE);
    f.look(2).await;
    assert_eq!(f.reports(), ["angzarr-scheduler-list"]);
    assert_eq!(f.scheduler.names(), ["pay"]);
}

/// Why (C-2272): a host stops the clock first, and waits for it before it stops
/// the application. A clock that waited for its call, or for its pause, would use
/// up the time that the application has to stop in.
#[tokio::test]
async fn a_stop_ends_the_clock_at_once() {
    let waiting = Fixture::at(1_000).await;
    let clock = waiting.runs();
    waiting.look(1).await;
    waiting.stop.fire();
    soon("the clock ends", clock).await.expect("it ends");

    let calling = Fixture::at(1_000).await;
    calling.hangs("pay");
    calling.set((1, 0), "pay", 900).await;
    let clock = calling.runs();
    calling.asked(1).await;
    calling.stop.fire();
    soon("the clock ends", clock).await.expect("it ends");
    assert_eq!(calling.looks(), 0, "it was in its first look");
}

/// Why (C-2272): a clock that is started into a stop fires nothing during it.
#[tokio::test]
async fn a_clock_that_is_stopped_already_tells_nothing() {
    let f = Fixture::at(1_000).await;
    f.set((1, 0), "pay", 900).await;
    f.stop.fire();
    soon("the clock ends", f.runs()).await.expect("it ends");
    assert_eq!(f.scheduler.names(), Vec::<String>::new());
}
