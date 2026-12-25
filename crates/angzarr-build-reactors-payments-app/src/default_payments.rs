//! DefaultPayments: the scaffold of `Payments`'s implementation,
//! bodies written: a payment is taken; one of no cents is declined.

use crate::domain::*;

/// The state the `apply_` methods fold: its domain type.
#[derive(Clone, Debug, Default)]
pub struct DefaultPayments {
    pub state: PaymentsState,
}

impl Payments for DefaultPayments {
    fn take_payment(
        &self,
        cmd: &TakePayment,
        _ctx: &Context,
    ) -> Result<TakePaymentEmits<Self>, Failed<PaymentDeclined>> {
        if cmd.cents == 0 {
            return Err(PaymentDeclined {
                reason: "no cents".to_string(),
            }
            .into());
        }
        Ok(PaymentTaken { cents: cmd.cents }.into())
    }

    fn apply_payment_taken(state: &mut Self, event: &PaymentTaken, _page: &PageContext<'_>) {
        state.state.taken += event.cents;
    }

    fn snapshot(&self) -> Option<PaymentsState> {
        Some(self.state.clone())
    }

    fn restore(&mut self, state: PaymentsState) -> Result<(), Report> {
        self.state = state;
        Ok(())
    }
}
