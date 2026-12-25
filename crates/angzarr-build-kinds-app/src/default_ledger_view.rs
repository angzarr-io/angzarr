//! DefaultLedgerView: the first implementation of `LedgerView`, the generated domain layer's
//! interface, written once by `angzarr scaffold rust` and yours from then on:
//! `--missing` adds the required methods it lacks, each `todo!()`.

use crate::domain::*;

/// How many events this instance has seen.
#[derive(Clone, Debug, Default)]
pub struct DefaultLedgerView {
    pub seen: i64,
}

impl LedgerView for DefaultLedgerView {
    async fn posted(&mut self, _event: &Posted, ctx: &ProjectionContext) -> Result<(), Bug> {
        self.seen += 1;
        println!(
            "view: Posted from {} ({})",
            ctx.stream().aggregate,
            self.seen
        );
        Ok(())
    }

    async fn audited(&mut self, _event: &Audited, ctx: &ProjectionContext) -> Result<(), Bug> {
        self.seen += 1;
        println!(
            "view: Audited from {} ({})",
            ctx.stream().aggregate,
            self.seen
        );
        Ok(())
    }
}
