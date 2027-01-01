//! DefaultOffer: an offer is open until it is accepted, or until the alarm for its end.

use crate::default_offer_deadline::END;
use crate::domain::*;

/// The state the `apply_` methods fold.
#[derive(Clone, Debug, Default)]
pub struct DefaultOffer {
    /// Until when, while it is open.
    pub open_until: Option<angzarr_embedded::Timestamp>,
}

impl Offer for DefaultOffer {
    fn make_offer(
        &self,
        cmd: &MakeOffer,
        _ctx: &Context,
    ) -> Result<MakeOfferEmits<Self>, Failed<Unrefusable>> {
        let open_until = cmd.open_until;
        Ok(OfferMade { open_until }.into())
    }

    fn accept_offer(
        &self,
        _cmd: &AcceptOffer,
        _ctx: &Context,
    ) -> Result<AcceptOfferEmits<Self>, Failed<OfferNotOpen>> {
        match self.open_until {
            Some(_) => Ok(OfferAccepted {}.into()),
            None => Err(OfferNotOpen {}.into()),
        }
    }

    fn record_alarm(
        &self,
        fact: &RecordAlarm,
        _ctx: &Context,
    ) -> Result<OfferRecordAlarmEmits, Bug> {
        // One that was accepted, or made anew, waits for another alarm or for none.
        // Its end is the sender's, and may be finer than a policy in Python hands it back.
        let end = self.open_until.map(|end| end.as_microsecond());
        let due = fact.alarm_id == END && end == Some(fact.at.as_microsecond());
        Ok(match due {
            true => OfferLapsed {}.into(),
            false => OfferRecordAlarmEmits::none(),
        })
    }

    fn apply_offer_made(state: &mut Self, event: &OfferMade, _page: &PageContext<'_>) {
        state.open_until = Some(event.open_until);
    }

    fn apply_offer_accepted(state: &mut Self, _event: &OfferAccepted, _page: &PageContext<'_>) {
        state.open_until = None;
    }

    fn apply_offer_lapsed(state: &mut Self, _event: &OfferLapsed, _page: &PageContext<'_>) {
        state.open_until = None;
    }
}
