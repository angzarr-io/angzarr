//! The port that the list reaches its table through.

use angzarr_embedded::angzarr_proto::BoxFuture;
use angzarr_embedded::v1::{Cover, Uuid};
use angzarr_embedded::{StoreError, Timestamp};

use crate::domain::SchedulerAggregateRoot;

/// An alarm that is set, as the list keeps it.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct SetAlarm {
    /// The scheduler's stream that it was set in, which with its name is its key.
    pub(crate) scheduler: SchedulerAggregateRoot,
    /// Its name.
    pub(crate) alarm_id: String,
    /// Whose alarm it is.
    pub(crate) target: Cover,
    /// The instant that it is set for.
    pub(crate) at: Timestamp,
    /// The correlation of the event that set it, if that had one.
    pub(crate) correlation: Option<Uuid>,
    /// Where that event stands in the scheduler's stream.
    pub(crate) armed_at: u64,
}

/// Where the list of the alarms that are set is kept: in a database of either kind
/// ([`SqlAlarms`](crate::SqlAlarms)). What a method did is there when it answers, and
/// stays there. A failure of it is tried again.
///
/// Two copies of an application may be handed the same event, and what one of them
/// does may land long after the other went on to later ones. So a row is changed only
/// by what is not older than the event that set it.
pub(crate) trait AlarmTable: Send + Sync {
    /// The table made, if there is none. Two copies of an application may ask at once.
    fn make(&self) -> BoxFuture<'_, Result<(), StoreError>>;

    /// `alarm` put there, in place of the one that has its key; not if that was set by
    /// a later event.
    fn put(&self, alarm: SetAlarm) -> BoxFuture<'_, Result<(), StoreError>>;

    /// The alarm `alarm_id` of the stream `scheduler` taken away, if it is there and was
    /// set before the event at `sequence`.
    fn remove<'a>(
        &'a self,
        scheduler: &'a SchedulerAggregateRoot,
        alarm_id: &'a str,
        sequence: u64,
    ) -> BoxFuture<'a, Result<(), StoreError>>;

    /// Every alarm of the stream `scheduler` that was set before the event at
    /// `sequence` taken away.
    fn remove_all<'a>(
        &'a self,
        scheduler: &'a SchedulerAggregateRoot,
        sequence: u64,
    ) -> BoxFuture<'a, Result<(), StoreError>>;

    /// The alarms whose instant is `now` or has passed, earliest first, and those of one
    /// instant by their scheduler and their name.
    fn due(&self, now: Timestamp) -> BoxFuture<'_, Result<Vec<SetAlarm>, StoreError>>;

    /// The first instant after `now` that an alarm is set for.
    fn next(&self, now: Timestamp) -> BoxFuture<'_, Result<Option<Timestamp>, StoreError>>;
}
