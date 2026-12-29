//! The list, a projector: every alarm that is set, in one table ([`AlarmTable`]), so
//! that what is due is found by its instant and no stream is read for it.
//!
//! Each event leaves the table as it would if it came once: a row is put there, or
//! taken away, by its key, and one that a later event set is left alone.

use std::fmt;
use std::sync::Arc;

use angzarr_embedded::markup::{
    AggregateRoot as _, AsyncProjector, Bug, Projecting, ProjectionContext, Received, Report,
    RetryableStatus, projecting,
};
use angzarr_embedded::v1::{StreamDeleted, StreamEnded};
use angzarr_embedded::{
    DiagnosticToWire as _, Payload as _, PayloadError, StoreError, Timestamp, type_name,
};
use prost::Name as _;
use tokio::sync::watch;

use crate::SchedulerError;
use crate::domain::{AlarmArmed, SchedulerAggregateEvent, SchedulerAggregateRoot};
use crate::table::{AlarmTable, SetAlarm};

/// The name that the list is declared by, which its table has in a database.
pub(crate) const DECLARED: &str = "projector-scheduler-list";

/// The list. Its clones are one: the projector's writes to it, the clocks' read it.
#[derive(Clone)]
pub(crate) struct AlarmList {
    table: Arc<dyn AlarmTable>,
    /// Told of each alarm that this process puts there.
    set: watch::Sender<()>,
}

impl fmt::Debug for AlarmList {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AlarmList").finish_non_exhaustive()
    }
}

/// What an event changes in the list.
enum Change {
    /// The alarm is set: its row is put there, in place of an earlier one.
    Set(AlarmArmed),
    /// The alarm of this name is no longer set.
    Gone(String),
    /// The scheduler's stream is over, and all its alarms with it.
    AllGone,
}

impl AlarmList {
    /// The list in `table`, which is made if there is none.
    pub(crate) async fn on(table: impl AlarmTable + 'static) -> Result<AlarmList, SchedulerError> {
        let made = table.make().await;
        made.map_err(|error| SchedulerError::in_list(&error))?;
        Ok(AlarmList {
            table: Arc::new(table),
            set: watch::Sender::default(),
        })
    }

    /// Makes `change`, of the event that `ctx` is of.
    async fn keep(&self, change: Change, ctx: &ProjectionContext) -> Result<(), StoreError> {
        let root = ctx.stream().root.clone().unwrap_or_default();
        let scheduler = SchedulerAggregateRoot::of(root);
        match change {
            Change::Set(armed) => {
                let alarm = SetAlarm {
                    scheduler,
                    alarm_id: armed.alarm_id,
                    target: armed.target,
                    at: armed.at,
                    correlation: ctx.correlation_id().cloned(),
                    armed_at: ctx.sequence(),
                };
                self.table.put(alarm).await?;
                self.set.send_replace(());
                Ok(())
            }
            Change::Gone(alarm_id) => {
                self.table
                    .remove(&scheduler, &alarm_id, ctx.sequence())
                    .await
            }
            Change::AllGone => self.table.remove_all(&scheduler, ctx.sequence()).await,
        }
    }

    /// Told of each alarm that this process puts in the list from now on.
    pub(crate) fn watched(&self) -> watch::Receiver<()> {
        self.set.subscribe()
    }

    /// The alarms whose instant is `now` or has passed, earliest first.
    pub(crate) async fn due(&self, now: Timestamp) -> Result<Vec<SetAlarm>, SchedulerError> {
        let due = self.table.due(now).await;
        due.map_err(|error| SchedulerError::in_list(&error))
    }

    /// The row of `alarm`, which was read here and is set no more, taken away; not one
    /// that was set since.
    pub(crate) async fn forget(&self, alarm: &SetAlarm) -> Result<(), SchedulerError> {
        let after = alarm.armed_at.saturating_add(1);
        let gone = self.table.remove(&alarm.scheduler, &alarm.alarm_id, after);
        gone.await.map_err(|error| SchedulerError::in_list(&error))
    }

    /// The first instant after `now` that an alarm is set for.
    pub(crate) async fn next(&self, now: Timestamp) -> Result<Option<Timestamp>, SchedulerError> {
        let next = self.table.next(now).await;
        next.map_err(|error| SchedulerError::in_list(&error))
    }
}

impl AsyncProjector for AlarmList {
    fn project<'a>(
        &'a mut self,
        event: &'a Received<'a>,
        ctx: &'a ProjectionContext,
    ) -> Option<Projecting<'a>> {
        let change = match changes(event) {
            Ok(change) => change?,
            Err(error) => return Some(projecting(async move { Err(Report::of(&error)) })),
        };
        Some(projecting(async move {
            let kept = self.keep(change, ctx).await;
            kept.map_err(|error| retried(&SchedulerError::in_list(&error)))
        }))
    }
}

/// Whether `event` says that its stream is over: deleted, or ended.
pub(crate) fn is_over(event: &Received<'_>) -> bool {
    let named = type_name(event.type_url());
    named == StreamDeleted::full_name() || named == StreamEnded::full_name()
}

/// What `event` changes; `None` for one that the list does not follow.
fn changes(event: &Received<'_>) -> Result<Option<Change>, PayloadError> {
    if is_over(event) {
        return Ok(Some(Change::AllGone));
    }
    match SchedulerAggregateEvent::from_any(event.any()) {
        Ok(SchedulerAggregateEvent::AlarmArmed(armed)) => Ok(Some(Change::Set(armed))),
        Ok(SchedulerAggregateEvent::AlarmFired(fired)) => Ok(Some(Change::Gone(fired.alarm_id))),
        Ok(SchedulerAggregateEvent::AlarmCancelled(cancelled)) => {
            Ok(Some(Change::Gone(cancelled.alarm_id)))
        }
        Err(PayloadError::UnknownType { .. }) => Ok(None),
        Err(error) => Err(error),
    }
}

/// `error` as a failure that passes: the event is tried again.
fn retried(error: &SchedulerError) -> Bug {
    let wire = error.to_wire();
    Bug::retryable(RetryableStatus::Unavailable, &wire.code, wire.flat_args())
}

#[cfg(test)]
#[path = "list.test.rs"]
mod tests;
