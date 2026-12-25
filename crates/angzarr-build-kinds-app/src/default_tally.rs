//! DefaultTally: the first implementation of `Tally`, the generated domain layer's
//! interface, written once by `angzarr scaffold rust` and yours from then on:
//! `--missing` adds the required methods it lacks, each `todo!()`.

use crate::domain::*;

#[derive(Clone, Debug, Default)]
pub struct DefaultTally;

impl Tally for DefaultTally {
    async fn posted(&mut self, _event: &Posted, ctx: &ProjectionContext) -> Result<(), Bug> {
        println!("tally: Posted from {}", ctx.stream().aggregate);
        Ok(())
    }

    async fn noted(&mut self, _event: &Noted, ctx: &ProjectionContext) -> Result<(), Bug> {
        println!("tally: Noted from {}", ctx.stream().aggregate);
        Ok(())
    }
}
