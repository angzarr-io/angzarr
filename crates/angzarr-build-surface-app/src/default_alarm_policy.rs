//! DefaultAlarmPolicy: an order placed raises an alarm on the stock, the buy-in
//! and the pot of the order's root, each named with its root, since any aggregate
//! may take an alarm. The pot does not.

use crate::domain::surface::alarms::v1::RecordAlarm;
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
        let note = event.address.clone();
        let alarm = RecordAlarm { note };
        Ok(Outputs::new()
            .send_to_any(PotRoot::of(root.clone()), alarm.clone())
            .send_to_any(StockRoot::of(root.clone()), alarm.clone())
            .send_to_any(BuyInRoot::of(root.clone()), alarm))
    }
}

#[cfg(test)]
#[path = "default_alarm_policy.test.rs"]
mod tests;
