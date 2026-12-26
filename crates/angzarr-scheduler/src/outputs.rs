//! How a policy sets and cancels an alarm.

use angzarr_embedded::Timestamp;
use angzarr_embedded::markup::{Outputs, Sends};
use angzarr_embedded::v1::Cover;

use crate::domain::{ArmAlarm, CancelAlarm};
use crate::scheduler_of;

/// The alarms of what a policy's reaction sends, `M` being the policy's
/// generated marker. The target is named once, and is both in the message and
/// what the scheduler's stream for it is computed from, so the two agree. Each
/// compiles only for a policy that declares the message among its `Sends`.
pub trait AlarmOutputs<M> {
    /// These outputs and the alarm `name` of `target`, which is sent
    /// `RecordAlarm` once `at` is reached. Set already, it moves to `at`.
    #[must_use]
    fn alarm(self, target: &Cover, name: &str, at: Timestamp) -> Self
    where
        M: Sends<ArmAlarm>;

    /// These outputs and the cancel of the alarm `name` of `target`. One that is
    /// not set is left as it is.
    #[must_use]
    fn cancel_alarm(self, target: &Cover, name: &str) -> Self
    where
        M: Sends<CancelAlarm>;
}

impl<M> AlarmOutputs<M> for Outputs<M> {
    fn alarm(self, target: &Cover, name: &str, at: Timestamp) -> Self
    where
        M: Sends<ArmAlarm>,
    {
        let arm = ArmAlarm {
            target: target.clone(),
            alarm_id: name.to_string(),
            at,
        };
        self.send_to(scheduler_of(target), arm)
    }

    fn cancel_alarm(self, target: &Cover, name: &str) -> Self
    where
        M: Sends<CancelAlarm>,
    {
        let cancel = CancelAlarm {
            target: target.clone(),
            alarm_id: name.to_string(),
        };
        self.send_to(scheduler_of(target), cancel)
    }
}

#[cfg(test)]
#[path = "outputs.test.rs"]
mod tests;
