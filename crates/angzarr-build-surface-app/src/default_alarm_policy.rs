//! DefaultAlarmPolicy: an order placed raises an alarm on the stock, the buy-in
//! and the pot of the order's root, each named with its root, since any aggregate
//! may take an alarm. The pot does not.

use crate::domain::surface::alarms::v1::RecordAlarmOutputs as _;
use crate::domain::surface::v1::*;

#[derive(Clone, Debug, Default)]
pub struct DefaultAlarmPolicy;

impl AlarmPolicy for DefaultAlarmPolicy {
    fn order_placed(
        &self,
        event: &OrderPlaced,
        ctx: &PolicyContext,
    ) -> Result<Outputs<AlarmPolicySends>, Bug> {
        let root = ctx.source_root();
        Ok(Outputs::new()
            .record_alarm(PotRoot::of(root.clone()))
            .note(&event.address)
            .send()
            .record_alarm(StockRoot::of(root.clone()))
            .note(&event.address)
            .send()
            .record_alarm(BuyInRoot::of(root.clone()))
            .note(&event.address)
            .send())
    }
}

#[cfg(test)]
#[path = "default_alarm_policy.test.rs"]
mod tests;
