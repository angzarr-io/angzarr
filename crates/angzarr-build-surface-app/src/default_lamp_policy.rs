//! DefaultLampPolicy: a lamp aimed is switched on. SwitchOn declares no
//! refusal, so there is no refusal callback to write.

use crate::domain::surface::v1::*;

#[derive(Clone, Debug, Default)]
pub struct DefaultLampPolicy;

impl LampPolicy for DefaultLampPolicy {
    fn aimed(&self, _event: &Aimed, ctx: &PolicyContext) -> Result<Outputs<LampPolicySends>, Bug> {
        let lamp = LampRoot::of(ctx.source_root().clone());
        Ok(Outputs::new().send_to(lamp, SwitchOn {}))
    }
}

#[cfg(test)]
#[path = "default_lamp_policy.test.rs"]
mod tests;
