//! Delivery, a policy: an alarm that fired becomes the fact of its target.
//!
//! It is written on the kernel's [`Policy`], not on the interface generated from
//! its declaration: that one names the aggregate it sends to by a type, and
//! Delivery sends to whichever its event names.

use angzarr_embedded::angzarr_router::policy;
use angzarr_embedded::markup::{
    Bug, IntoBug as _, Output, Policy, PolicyContext, Received, Report, pack_message,
};
use angzarr_embedded::{GeneratedDescriptors as _, Misconfigured, Registry};

use crate::descriptors::DESCRIPTORS;
use crate::domain::{AlarmFired, RecordAlarm, SchedulerAggregateEvent};
use crate::list::is_over;

/// The name that Delivery is declared by. It is in the id of every `RecordAlarm`.
pub(crate) const DECLARED: &str = "policy-scheduler-delivery";

/// Registers Delivery.
pub(crate) fn register(registry: &mut Registry) -> Result<(), Misconfigured> {
    let descriptor = DESCRIPTORS.descriptor(DECLARED)?;
    registry.policy(descriptor, Delivery)?;
    Ok(())
}

/// Tells an alarm's target that its instant was reached.
pub(crate) struct Delivery;

impl Policy for Delivery {
    type Sources = SchedulerAggregateEvent;

    fn on_event(
        &self,
        event: &Received<'_>,
        _: &PolicyContext,
    ) -> Result<Option<Vec<Output>>, Bug> {
        if is_over(event) {
            return Ok(Some(Vec::new()));
        }
        let read = event.read::<AlarmFired>();
        let fired = read.map_err(|error| Report::of(&error).into_bug())?;
        Ok(fired.map(|fired| vec![told(&fired)]))
    }
}

/// The fact that `fired` is to its target.
fn told(fired: &AlarmFired) -> Output {
    let alarm = RecordAlarm {
        alarm_id: fired.alarm_id.clone(),
        at: fired.at,
    };
    Output {
        cover: Some(fired.target.clone()),
        ..policy::fact(None, pack_message(alarm))
    }
}

#[cfg(test)]
#[path = "delivery.test.rs"]
mod tests;
