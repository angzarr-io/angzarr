//! DefaultPayment: a payment expires at each alarm that it is told of. It
//! compares nothing, so its stream shows how often it was told.

use crate::domain::*;

#[derive(Clone, Debug, Default)]
pub struct DefaultPayment;

impl Payment for DefaultPayment {
    fn expire_payment(
        &self,
        _cmd: &ExpirePayment,
        _ctx: &Context,
    ) -> Result<ExpirePaymentEmits<Self>, Failed<Unrefusable>> {
        Ok(PaymentExpired {}.into())
    }

    fn record_alarm(
        &self,
        _fact: &RecordAlarm,
        _ctx: &Context,
    ) -> Result<PaymentRecordAlarmEmits, Bug> {
        Ok(PaymentExpired {}.into())
    }

    fn apply_payment_expired(_state: &mut Self, _event: &PaymentExpired, _page: &PageContext<'_>) {}
}
