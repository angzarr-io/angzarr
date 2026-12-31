//! DefaultLedgerView: the first implementation of `LedgerView`, the generated domain layer's
//! interface, written once by `angzarr scaffold components` and yours from then on:
//! `--missing` adds the functions it lacks. One that is not written yet warns when
//! it is built, and fails when it is run.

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

    async fn stream_deleted(&mut self, _ctx: &ProjectionContext) -> Result<(), Bug> {
        // Copies of a deleted stream are yours to erase.
        Ok(())
    }

    async fn stream_ended(&mut self, _ctx: &ProjectionContext) -> Result<(), Bug> {
        Ok(())
    }
}
