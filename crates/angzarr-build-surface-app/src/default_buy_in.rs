//! DefaultBuyIn: the buy-in, an aggregate, started by StartBuyIn; a
//! lost hold or its expiry fails it.

use crate::domain::surface::alarms::v1::RecordAlarm;
use crate::domain::surface::v1::*;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct DefaultBuyIn {
    pub started: bool,
    pub failed: bool,
}

impl BuyIn for DefaultBuyIn {
    fn start_buy_in(
        &self,
        cmd: &StartBuyIn,
        _ctx: &Context,
    ) -> Result<StartBuyInEmits<Self>, Failed<AlreadyStarted>> {
        if self.started {
            return Err(AlreadyStarted {}.into());
        }
        Ok(BuyInStarted {
            wallet: cmd.wallet.clone(),
            cents: cmd.cents,
        }
        .into())
    }

    fn hold_lost(&self, fact: &HoldLost, _ctx: &Context) -> Result<HoldLostEmits, Bug> {
        Ok(BuyInFailed { short: fact.short }.into())
    }

    fn buy_in_expired(
        &self,
        _fact: &BuyInExpired,
        _ctx: &Context,
    ) -> Result<BuyInExpiredEmits, Bug> {
        Ok(BuyInFailed { short: 0 }.into())
    }

    fn record_alarm(
        &self,
        _fact: &RecordAlarm,
        _ctx: &Context,
    ) -> Result<BuyInRecordAlarmEmits, Bug> {
        Ok(BuyInFailed { short: 0 }.into())
    }

    fn apply_buy_in_started(state: &mut Self, _event: &BuyInStarted, _page: &PageContext<'_>) {
        state.started = true;
    }

    fn apply_buy_in_failed(state: &mut Self, _event: &BuyInFailed, _page: &PageContext<'_>) {
        state.failed = true;
    }
}
