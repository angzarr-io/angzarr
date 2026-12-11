//! TallyImpl: the implementation of `TallyInterface`, the generated domain layer's
//! interface, written once by `angzarr scaffold rust` and yours from then on:
//! `--missing` adds the required methods it lacks, each `todo!()`.

use crate::domain::*;

/// The projection the methods update.
#[derive(Clone, Debug, Default)]
pub struct TallyImpl {
    pub state: crate::wire::Tally,
}

impl TallyInterface for TallyImpl {
    async fn posted(&mut self, _event: &Posted, ctx: &ProjectionContext) -> Result<(), Bug> {
        println!("tally: Posted from {}", ctx.stream().aggregate);
        Ok(())
    }

    async fn noted(&mut self, _event: &Noted, ctx: &ProjectionContext) -> Result<(), Bug> {
        println!("tally: Noted from {}", ctx.stream().aggregate);
        Ok(())
    }
}
