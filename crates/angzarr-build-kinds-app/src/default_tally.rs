//! DefaultTally: the first implementation of `Tally`, the generated domain layer's
//! interface, written once by `angzarr scaffold components` and yours from then on:
//! `--missing` adds the functions it lacks. One that is not written yet warns when
//! it is built, and fails when it is run.

use crate::domain::*;

#[derive(Clone, Debug, Default)]
pub struct DefaultTally;

impl From<std::io::Error> for Bug {
    fn from(error: std::io::Error) -> Bug {
        Bug::new("file-failed").arg("ext_err_txt", error)
    }
}

impl Tally for DefaultTally {
    async fn posted(&mut self, _event: &Posted, ctx: &ProjectionContext) -> Result<(), Bug> {
        println!("tally: Posted from {}", ctx.stream().aggregate);
        Ok(())
    }

    async fn noted(&mut self, _event: &Noted, ctx: &ProjectionContext) -> Result<(), Bug> {
        println!("tally: Noted from {}", ctx.stream().aggregate);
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
