//! DefaultReturns: an aggregate that takes no alarms.

use crate::domain::*;

#[derive(Clone, Debug, Default)]
pub struct DefaultReturns;

impl Returns for DefaultReturns {
    fn request_return(
        &self,
        _cmd: &RequestReturn,
        _ctx: &Context,
    ) -> Result<RequestReturnEmits<Self>, Failed<Unrefusable>> {
        Ok(ReturnRequested {}.into())
    }

    fn apply_return_requested(
        _state: &mut Self,
        _event: &ReturnRequested,
        _page: &PageContext<'_>,
    ) {
    }
}
