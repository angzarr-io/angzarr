//! DefaultLights: one projector of two source aggregates, the wallet's
//! openings and the lamp's switchings, as its events name it. Built by
//! `Default` in the generated `register()`, it writes to the port of the
//! thread that registers it ([`TrailPort::of_this_thread`]).

use std::sync::{Arc, Mutex};

use crate::domain::*;

/// The events the projector saw, by type name and source aggregate.
#[derive(Clone, Debug, Default)]
pub struct TrailPort {
    pub seen: Arc<Mutex<Vec<(String, String)>>>,
}

impl TrailPort {
    /// This thread's port: every projector built on it writes here.
    pub fn of_this_thread() -> TrailPort {
        thread_local! {
            static PORT: TrailPort = TrailPort::default();
        }
        PORT.with(TrailPort::clone)
    }
}

#[derive(Clone, Debug)]
pub struct DefaultLights {
    pub port: TrailPort,
}

/// A projector writing to this thread's port.
impl Default for DefaultLights {
    fn default() -> Self {
        DefaultLights {
            port: TrailPort::of_this_thread(),
        }
    }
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
