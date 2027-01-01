//! The clock: what tells the scheduler that an alarm is due.
//!
//! It is an ordinary client of the scheduler, on a task and a time that the host
//! gives. It reads the list alone, never a stream. A row goes by the scheduler's own
//! events, and what the clock takes away itself is only a row that no event will.

use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_bus::Stop;
use angzarr_embedded::coded_diagnostic::{Diagnostic as _, Report};
use angzarr_embedded::markup::AggregateRoot as _;
use angzarr_embedded::v1::{AngzarrReason, Sequence, Uuid};
use angzarr_embedded::{SendOptions, Time, TimeLimit, Timestamp};
use tokio::sync::watch;

use crate::SchedulerError;
use crate::domain::SchedulerAggregateClient;
use crate::list::AlarmList;
use crate::table::SetAlarm;

/// The longest wait between two looks, unless the host says otherwise.
const PAUSE: Duration = Duration::from_secs(60);

/// How long the scheduler has to answer about one alarm, the pause at most. The
/// alarms are told of one at a time, so it is how long one that hangs holds up the
/// others: far shorter than the pause, and longer than the five seconds that a store
/// waits for another's lock, unless its host says otherwise, so that a store that is
/// locked still answers why.
const ANSWER: Duration = Duration::from_secs(10);

/// A setting of an alarm: the root of the scheduler's stream, and where in it the
/// event stands that set it.
type Setting = (Vec<u8>, u64);

/// Tells the scheduler which alarms are due, for as long as the host runs it
/// ([`Clock::run`]). Made by [`Alarms::clock`](crate::Alarms::clock).
///
/// Two clocks over one list, of two processes or of one, fire each alarm once: the
/// fact that tells of it has the same id from both.
#[must_use = "a clock does nothing until it is run"]
pub struct Clock {
    list: AlarmList,
    /// Told of each alarm that is set in this process.
    set: watch::Receiver<()>,
    scheduler: SchedulerAggregateClient,
    time: Arc<dyn Time>,
    pause: Duration,
    /// The settings that the scheduler was told of and whose rows are still there:
    /// until when, on the time's steady count, each is not told again.
    told: BTreeMap<Setting, Duration>,
}

impl Clock {
    pub(crate) fn of(
        list: AlarmList,
        scheduler: SchedulerAggregateClient,
        time: Arc<dyn Time>,
    ) -> Clock {
        Clock {
            set: list.watched(),
            list,
            scheduler,
            time,
            pause: PAUSE,
            told: BTreeMap::new(),
        }
    }

    /// This clock, waiting `longest` at most between two looks at the list; a
    /// minute, unless said. It is how late a time that was changed, a computer that
    /// slept or an alarm that another process set can be noticed, and how long after
    /// its answer, or after it was given up, an alarm that did not fire is tried
    /// again.
    ///
    /// A database that does not answer adds to that. Each look asks the list twice, and
    /// each time may wait for one of the pool's connections and then for the answer, for
    /// as long as the host has set for both (Postgres: `PostgresTables::with_settings`,
    /// a minute unless said; SQLite: the pool's `busy_timeout`). So with a silent server
    /// an alarm can be told of that much later than the pause. It is neither lost nor
    /// told of early.
    ///
    /// A pause of less than ten seconds is also how long the scheduler has to
    /// answer about one alarm.
    ///
    /// A pause of zero is no clock to run: it never rests, and it gives up every
    /// alarm that is not answered at once and reports it, again and again.
    pub fn pause(self, longest: impl Into<TimeLimit>) -> Clock {
        Clock {
            pause: longest.into().into(),
            ..self
        }
    }

    /// Runs until `stopped` fires, on the task that the host gives it. It looks at
    /// once, so what came due while nothing ran fires now, and then at each instant
    /// that an alarm is set for, at each alarm that is set, and after each pause.
    ///
    /// `report` is told, each time it happens, of the list that could not be read
    /// and of each alarm that is due and that the scheduler did not confirm. Such an
    /// alarm stays in the list and is told of again after a pause, for as long as its
    /// row is there.
    ///
    /// What the scheduler confirmed has fired, or is not set any more, and the
    /// scheduler's events take its row away. A row that is still there a pause later is
    /// confirmed once more and then taken away here: a copy of the application that
    /// stood still may have put it back after those events, and none would come for it.
    /// So may one of a scheduler's stream that was deleted or has ended, which confirms
    /// nothing: it is reported once and taken away.
    ///
    /// The alarms are told of one at a time, so one that the scheduler does not
    /// answer about holds up the others until it is given up, after ten seconds, or
    /// the pause if that is shorter. What is told again comes after what was not told
    /// yet.
    ///
    /// The stop ends it at once, a call to the scheduler too. What that call was
    /// about is told again at the next start, and recorded once. A host stops the
    /// clock first, and then the application.
    pub async fn run(mut self, stopped: Stop, mut report: impl FnMut(&SchedulerError) + Send) {
        tokio::select! {
            biased;
            () = stopped.fired() => {}
            never = self.looking(&mut report) => match never {},
        }
    }

    async fn looking(&mut self, report: &mut (impl FnMut(&SchedulerError) + Send)) -> Infallible {
        loop {
            // Seen before the list is read: an alarm set from here on ends the wait.
            self.set.mark_unchanged();
            let wait = match self.look(report).await {
                Ok(wait) => wait,
                Err(error) => {
                    report(&error);
                    self.pause
                }
            };
            tokio::select! {
                biased;
                // The list, which this clock holds, tells it for as long as it runs.
                _ = self.set.changed() => {}
                () = self.time.sleep(wait) => {}
            }
        }
    }

    /// Tells the scheduler of what is due, earliest first, then again of what it was
    /// told a pause ago and is still there, and answers how long until the next look.
    async fn look(
        &mut self,
        report: &mut (impl FnMut(&SchedulerError) + Send),
    ) -> Result<Duration, SchedulerError> {
        let now = self.now();
        let due = self.list.due(now).await?;
        let there: BTreeSet<Setting> = due.iter().map(setting).collect();
        self.told.retain(|setting, _| there.contains(setting));
        let (again, new): (Vec<_>, Vec<_>) =
            (due.into_iter()).partition(|alarm| self.told.contains_key(&setting(alarm)));
        for alarm in new {
            self.tell(alarm, report).await;
        }
        self.tell_again(again, report).await;
        let next = self.list.next(now).await?;
        Ok(self.rest(next))
    }

    /// Tells the scheduler again of those of `told` that have rested, the longest
    /// rested first, for as long as one answer may take: after one that hangs the
    /// others wait for the next look, which finds what was set or came due meanwhile.
    async fn tell_again(
        &mut self,
        told: Vec<SetAlarm>,
        report: &mut (impl FnMut(&SchedulerError) + Send),
    ) {
        let begun = self.time.steady();
        let until = |alarm: SetAlarm| Some((*self.told.get(&setting(&alarm))?, alarm));
        let mut rested: Vec<_> = told.into_iter().filter_map(until).collect();
        rested.retain(|(until, _)| *until <= begun);
        rested.sort_by_key(|(until, _)| *until);
        for (_, alarm) in rested {
            self.tell(alarm, report).await;
            if self.time.steady().saturating_sub(begun) >= self.limit() {
                return;
            }
        }
    }

    /// The time in whole microseconds, as the application records it: an alarm that is set
    /// finer is due once a record of it can have its instant, and is waited for till then.
    fn now(&self) -> Timestamp {
        let now = self.time.now();
        Timestamp::from_microsecond(now.as_microsecond()).unwrap_or(now)
    }

    /// How long the scheduler has to answer about one alarm.
    fn limit(&self) -> Duration {
        ANSWER.min(self.pause)
    }

    /// How long until the next look: until `next`, the first instant after this one
    /// that an alarm is set for, or until an alarm that was told has rested, the pause
    /// at most.
    fn rest(&self, next: Option<Timestamp>) -> Duration {
        let next = next.map(|next| TimeLimit::from(next.duration_since(self.now())).into());
        let steady = self.time.steady();
        let rested = (self.told.values().min()).map(|until| until.saturating_sub(steady));
        let first = next.into_iter().chain(rested).min();
        first.map_or(self.pause, |first| first.min(self.pause))
    }

    /// Tells the scheduler that `alarm` is due, and `report` if it did not confirm it. The
    /// row goes that is still there after an earlier word, or whose stream is over. The
    /// alarm rests for a pause from the answer on: then it failed, or its row waits for
    /// the list to follow.
    async fn tell(&mut self, alarm: SetAlarm, report: &mut (impl FnMut(&SchedulerError) + Send)) {
        let setting = setting(&alarm);
        let gone = match self.confirmed(alarm.clone()).await {
            Ok(()) => self.told.contains_key(&setting),
            Err(error) => {
                report(&error);
                is_over(&error)
            }
        };
        if gone && let Err(error) = self.list.forget(&alarm).await {
            report(&error);
        }
        let until = self.time.steady().saturating_add(self.pause);
        self.told.insert(setting, until);
    }

    async fn confirmed(&self, alarm: SetAlarm) -> Result<(), SchedulerError> {
        let due = (self.scheduler.record_alarm_due(alarm.scheduler))
            .alarm_id(alarm.alarm_id.clone())
            .armed_at_sequence(Sequence::at(alarm.armed_at));
        let id = alarm.armed_at.to_string();
        let options = SendOptions::new(id.as_str()).within(self.limit());
        let options = match alarm.correlation {
            Some(correlation) => options.correlation_id(correlation),
            None => options,
        };
        let told = due.send_with(options).await;
        told.map(drop).map_err(|cause| SchedulerError::NotFired {
            aggregate: alarm.target.aggregate,
            root: (alarm.target.root.as_ref()).map_or_else(String::new, Uuid::to_string),
            alarm_id: alarm.alarm_id,
            cause: Report::of(&cause),
        })
    }
}

/// Whether the scheduler did not confirm an alarm because its stream was deleted or has
/// ended: it takes no word of it any more, and no event will take its row away.
fn is_over(error: &SchedulerError) -> bool {
    let over = [AngzarrReason::StreamDeleted, AngzarrReason::StreamEnded];
    let over = over.map(|reason| reason.as_str_name());
    matches!(error, SchedulerError::NotFired { cause, .. } if over.contains(&cause.code()))
}

fn setting(alarm: &SetAlarm) -> Setting {
    (alarm.scheduler.uuid().value.to_vec(), alarm.armed_at)
}

#[cfg(test)]
#[path = "clock.test.rs"]
mod tests;
