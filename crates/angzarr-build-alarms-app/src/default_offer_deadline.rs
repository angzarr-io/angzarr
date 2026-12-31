//! DefaultOfferDeadline: an offer that is made sets the alarm for its end, and one that is
//! accepted cancels it.

use angzarr_scheduler::AlarmOutputs as _;

use crate::domain::*;

/// The alarm's name.
pub const END: &str = "end";

#[derive(Clone, Debug, Default)]
pub struct DefaultOfferDeadline;

impl OfferDeadline for DefaultOfferDeadline {
    fn offer_made(
        &self,
        event: &OfferMade,
        ctx: &PolicyContext,
    ) -> Result<Outputs<OfferDeadlineSends>, Bug> {
        let offer = ctx.trigger().stream.clone().unwrap_or_default();
        Ok(Outputs::new().alarm(&offer, END, event.open_until))
    }

    fn offer_accepted(
        &self,
        _event: &OfferAccepted,
        ctx: &PolicyContext,
    ) -> Result<Outputs<OfferDeadlineSends>, Bug> {
        let offer = ctx.trigger().stream.clone().unwrap_or_default();
        Ok(Outputs::new().cancel_alarm(&offer, END))
    }

    fn stream_deleted(&self, _ctx: &PolicyContext) -> Result<Outputs<OfferDeadlineSends>, Bug> {
        Ok(Outputs::new())
    }

    fn stream_ended(&self, _ctx: &PolicyContext) -> Result<Outputs<OfferDeadlineSends>, Bug> {
        Ok(Outputs::new())
    }
}
