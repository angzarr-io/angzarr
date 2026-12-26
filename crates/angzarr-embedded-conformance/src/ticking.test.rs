//! The scheduler's clock in the run of a scenario's App ([`crate::tests::hosted`]):
//! run and stopped as a host does it, on the scenario's time, and seen at each of
//! its looks, so that a step moves the time and goes on once the clock has looked.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_embedded::angzarr_bus::{stop, StopHandle};
use angzarr_embedded::angzarr_ports::BoxFuture;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::{
    Accepted, AcceptedSync, CommandHandlerCoordinatorService, CommandResult, CommandSyncResult,
    HandleSyncRequest, RecordSyncRequest,
};
use angzarr_embedded::angzarr_router::error::{Code, CodedError};
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::v1::{CommandBook, ReferenceBook};
use angzarr_embedded::{Input, Time, Timestamp};
use angzarr_embedded_host::App;
use angzarr_scheduler::domain::SchedulerAggregateClient;
use angzarr_scheduler::wire::RecordAlarmDue;
use angzarr_scheduler::{Alarms, SchedulerError};
use prost::Message as _;
use tokio::runtime::Handle;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::tests::clock::ManualClock;
use crate::tests::hosted::{comes_within, Store, SAFETY_NET};
use crate::tests::policy::locked;

/// Whether the clock was waited for in vain in this run of the tier.
static IN_VAIN: AtomicBool = AtomicBool::new(false);

/// How long a wait for the clock lasts before it fails the scenario: the runner's
/// [`SAFETY_NET`], until one lasted that long. The run fails then, and a clock that
/// does not wake or does not stop would hold up each scenario after it as long: many
/// minutes together, which whoever runs the tier takes for a run that hangs.
fn net() -> Duration {
    match IN_VAIN.load(Ordering::SeqCst) {
        true => Duration::from_secs(1),
        false => SAFETY_NET,
    }
}

/// Fails the scenario: `what` was waited for in vain.
#[track_caller]
fn in_vain(what: &str) -> ! {
    IN_VAIN.store(true, Ordering::SeqCst);
    panic!("never happened: {what}")
}

#[track_caller]
fn until(what: &str, holds: impl FnMut() -> bool) {
    if !comes_within(net(), holds) {
        in_vain(what);
    }
}

/// The clock, on its task.
pub(crate) struct Ticking {
    stop: StopHandle,
    task: JoinHandle<()>,
    pub(crate) looks: Arc<Looks>,
    pub(crate) line: Arc<Line>,
    /// What it reported.
    pub(crate) reported: Arc<Mutex<Vec<SchedulerError>>>,
}

/// The scenario's time as the clock is given it. The clock ends each of its looks
/// with a wait, so what it waits for says that it has looked.
pub(crate) struct Looks {
    clock: Arc<ManualClock>,
    seen: Mutex<Seen>,
}

#[derive(Default)]
struct Seen {
    looks: usize,
    /// When the last wait ends, in what has passed on the clock.
    rests_until: Duration,
}

impl Looks {
    /// How often it has looked.
    pub(crate) fn many(&self) -> usize {
        locked(&self.seen).looks
    }

    /// Whether it waits, and has looked since the time was moved last.
    fn rests(&self) -> bool {
        locked(&self.seen).rests_until > self.clock.elapsed()
    }
}

impl Time for Looks {
    fn sleep(&self, after: Duration) -> BoxFuture<'_, ()> {
        let mut seen = locked(&self.seen);
        seen.looks += 1;
        seen.rests_until = self.clock.elapsed().saturating_add(after);
        self.clock.sleep(after)
    }

    fn now(&self) -> Timestamp {
        Time::now(&*self.clock)
    }

    fn steady(&self) -> Duration {
        self.clock.steady()
    }

    fn draw(&self) -> f64 {
        self.clock.draw()
    }
}

/// What the clock's client calls: the App, once a step lets a call through.
pub(crate) struct Line {
    app: Arc<App<Arc<Store>>>,
    /// The alarms that the scheduler was told are due, by name, in order.
    told: Mutex<Vec<String>>,
    /// The alarm at which the scheduler fails, if a Given says.
    fails: Option<String>,
    /// Whether a call goes through.
    open: watch::Sender<bool>,
}

impl Line {
    /// The alarms that the scheduler was told are due, by name, in order.
    pub(crate) fn told(&self) -> Vec<String> {
        locked(&self.told).clone()
    }

    /// Every call is held from here on, until [`Line::opens`].
    pub(crate) fn holds(&self) {
        self.open.send_replace(false);
    }

    pub(crate) fn opens(&self) {
        self.open.send_replace(true);
    }
}

/// The name of the alarm that `book` tells is due.
fn due(book: &ReferenceBook) -> String {
    let input = Input::Fact(book.clone());
    let payload = input.payload().expect("a payload").value.clone();
    let due = RecordAlarmDue::decode(payload).expect("a RecordAlarmDue");
    due.alarm_id
}

/// The scheduler, failing.
fn failure() -> CodedError {
    CodedError {
        code: Code::Internal,
        ..CodedError::bug("scheduler-in-trouble", [])
    }
}

/// [`Line`] as a client holds it.
struct Called(Arc<Line>);

impl CommandHandlerCoordinatorService for Called {
    fn record<'a>(
        &'a self,
        book: &'a ReferenceBook,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<Accepted, CodedError>> {
        Box::pin(async move {
            let line = &self.0;
            let alarm = due(book);
            locked(&line.told).push(alarm.clone());
            let mut open = line.open.subscribe();
            let opened = open.wait_for(|open| *open).await;
            drop(opened.expect("the line is there"));
            if line.fails.as_ref() == Some(&alarm) {
                return Err(failure());
            }
            let app: &dyn CommandHandlerCoordinatorService = &*line.app;
            app.record(book, deadline).await
        })
    }

    fn handle<'a>(
        &'a self,
        _: &'a CommandBook,
        _: Deadline,
    ) -> BoxFuture<'a, Result<CommandResult, CodedError>> {
        unreachable!("the clock sends facts alone")
    }

    fn handle_sync<'a>(
        &'a self,
        _: &'a HandleSyncRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<CommandSyncResult, CodedError>> {
        unreachable!("the clock sends facts alone")
    }

    fn record_sync<'a>(
        &'a self,
        _: &'a RecordSyncRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<AcceptedSync, CodedError>> {
        unreachable!("the clock waits for no handler")
    }
}

/// How a scenario has the clock run.
#[derive(Clone, Default)]
pub(crate) struct Runs {
    /// The longest pause that the platform names, if it does.
    pub(crate) pause: Option<Duration>,
    /// The alarm at which the scheduler fails each time.
    pub(crate) fails: Option<String>,
    /// Whether the first call is held, as [`Line::holds`] has it.
    pub(crate) held: bool,
}

impl Ticking {
    /// The clock of `alarms` over `app`, on `runtime` and the scenario's `clock`.
    pub(crate) fn on(
        runtime: &Handle,
        alarms: &Alarms,
        app: &Arc<App<Arc<Store>>>,
        clock: &Arc<ManualClock>,
        runs: Runs,
    ) -> Ticking {
        let looks = Arc::new(Looks {
            clock: Arc::clone(clock),
            seen: Mutex::default(),
        });
        let line = Arc::new(Line {
            app: Arc::clone(app),
            told: Mutex::default(),
            fails: runs.fails,
            open: watch::Sender::new(!runs.held),
        });
        let client = SchedulerAggregateClient::new(Called(Arc::clone(&line)));
        let ticks = alarms.clock(client, Arc::clone(&looks));
        let ticks = match runs.pause {
            Some(longest) => ticks.pause(longest),
            None => ticks,
        };
        let (stop, stopped) = stop();
        let reported = Arc::<Mutex<Vec<SchedulerError>>>::default();
        let kept = Arc::clone(&reported);
        let report = move |error: &SchedulerError| locked(&kept).push(error.clone());
        Ticking {
            stop,
            task: runtime.spawn(ticks.run(stopped, report)),
            looks,
            line,
            reported,
        }
    }

    /// It has looked since the time was moved last, and waits.
    pub(crate) fn rests(&self) {
        until("the scheduler's clock looks", || self.looks.rests());
    }

    /// It has looked again since it had looked `many` times.
    pub(crate) fn looked_since(&self, many: usize) {
        until("the scheduler's clock looks again", || {
            self.looks.many() > many
        });
        self.rests();
    }

    /// The host's stop of it.
    pub(crate) async fn stops(self) {
        self.stop.fire();
        let ended = tokio::time::timeout(net(), self.task).await;
        let ended = ended.unwrap_or_else(|_| in_vain("the scheduler's clock stops"));
        ended.expect("the clock does not panic");
    }
}
