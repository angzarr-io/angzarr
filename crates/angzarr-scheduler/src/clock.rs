//! The clock: what tells the scheduler that an alarm is due.
//!
//! It is an ordinary client of the scheduler, on a task and a time that the host
//! gives. It reads the list alone, never a stream, and writes to nothing: a row
//! goes by the scheduler's own events.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_bus::Stop;
use angzarr_embedded::coded_diagnostic::Report;
use angzarr_embedded::markup::AggregateRoot as _;
use angzarr_embedded::v1::{Sequence, Uuid};
use angzarr_embedded::{Time, Timestamp, UnixTime};
use tokio::sync::watch;

use crate::SchedulerError;
use crate::domain::SchedulerAggregateClient;
use crate::list::{AlarmList, DueAlarm};

/// The longest wait between two looks, unless the host says otherwise.
const PAUSE: Duration = Duration::from_secs(60);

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
    /// Until when, on the time's steady count, each setting that the scheduler was
    /// told of is not told again.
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
    /// slept or an alarm that another process set can be noticed, how soon an alarm
    /// that did not fire is tried again, and how long the scheduler has to answer.
    /// With none at all the clock would never rest.
    pub fn pause(self, longest: Duration) -> Clock {
        Clock {
            pause: longest,
            ..self
        }
    }

    /// Runs until `stopped` fires, on the task that the host gives it. It looks at
    /// once, so what came due while nothing ran fires now, and then at each instant
    /// that an alarm is set for, at each alarm that is set, and after each pause.
    ///
    /// `report` is told, each time it happens, of the list that could not be read
    /// and of each alarm that is due and that the scheduler did not confirm. Such an
    /// alarm holds up no other. It stays in the list and is told of again after a
    /// pause, for as long as its row is there: only the scheduler's events take it
    /// away.
    ///
    /// The stop ends it at once, a call to the scheduler too. What that call was
    /// about is told again at the next start, and recorded once. A host stops the
    /// clock first, and then the application.
    pub async fn run(mut self, stopped: Stop, mut report: impl FnMut(&SchedulerError) + Send) {
        tokio::select! {
            biased;
            () = std::future::pending() => drop(stopped),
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

    /// Tells the scheduler of what is due, earliest first, and answers how long
    /// until the next look: until the first instant after this one that an alarm is
    /// set for, the pause at most. What is due already does not count, or an alarm
    /// that cannot fire would leave no wait at all.
    async fn look(
        &mut self,
        report: &mut (impl FnMut(&SchedulerError) + Send),
    ) -> Result<Duration, SchedulerError> {
        let steady = self.time.steady();
        self.told.retain(|_, until| *until > steady);
        let now = Timestamp::from(self.time.now());
        for alarm in self.list.due(now).await? {
            if let Err(error) = self.tell(alarm).await {
                report(&error);
            }
        }
        let next = self.list.next(now).await?;
        let until = |at| UnixTime::from(at).duration_since(self.time.now());
        Ok(next.map_or(self.pause, until).min(self.pause))
    }

    /// Tells the scheduler that `alarm` is due, unless it was told within the last
    /// pause: then it failed, or its row waits for the list to follow.
    async fn tell(&mut self, alarm: DueAlarm) -> Result<(), SchedulerError> {
        let setting = (alarm.scheduler.uuid().value.to_vec(), alarm.armed_at);
        if self.told.contains_key(&setting) {
            return Ok(());
        }
        let until = self.time.steady().saturating_add(self.pause);
        self.told.insert(setting, until);
        // Not built yet: nothing is told.
        match self.pause.is_zero() {
            true => self.confirmed(alarm).await,
            false => Ok(()),
        }
    }

    async fn confirmed(&self, alarm: DueAlarm) -> Result<(), SchedulerError> {
        let due = (self.scheduler.record_alarm_due(alarm.scheduler))
            .alarm_id(alarm.alarm_id.clone())
            .armed_at_sequence(Sequence::at(alarm.armed_at));
        let due = match alarm.correlation {
            Some(correlation) => due.correlation_id(correlation),
            None => due,
        };
        let told = due.send(&alarm.armed_at.to_string(), self.pause).await;
        told.map(drop).map_err(|cause| SchedulerError::NotFired {
            aggregate: alarm.target.aggregate,
            root: (alarm.target.root.as_ref()).map_or_else(String::new, Uuid::to_string),
            alarm_id: alarm.alarm_id,
            cause: Report::of(&cause),
        })
    }
}

#[cfg(test)]
#[path = "clock.test.rs"]
mod tests;
