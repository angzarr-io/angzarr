//! DefaultLights: one projector of two source aggregates, the wallet's
//! openings and the lamp's switchings, as its events name it, writing what
//! it sees to the port the host hands it (by the generated
//! `register_lights`).

use std::sync::{Arc, Mutex};

use crate::domain::surface::v1::*;

/// The events the projector saw, by type name and source aggregate.
#[derive(Clone, Debug, Default)]
pub struct TrailPort {
    pub seen: Arc<Mutex<Vec<(String, String)>>>,
}

#[derive(Clone, Debug, Default)]
pub struct DefaultLights {
    pub port: TrailPort,
}

impl DefaultLights {
    fn see(&self, name: &str, ctx: &ProjectionContext) {
        let aggregate = ctx.stream().aggregate.clone();
        let mut seen = self.port.seen.lock().expect("the port's lock");
        seen.push((name.to_string(), aggregate));
    }
}

impl Lights for DefaultLights {
    async fn opened(&mut self, _event: &Opened, ctx: &ProjectionContext) -> Result<(), Bug> {
        self.see("Opened", ctx);
        Ok(())
    }

    async fn switched_on(
        &mut self,
        _event: &SwitchedOn,
        ctx: &ProjectionContext,
    ) -> Result<(), Bug> {
        self.see("SwitchedOn", ctx);
        Ok(())
    }
}

#[cfg(test)]
#[path = "default_lights.test.rs"]
mod tests;
