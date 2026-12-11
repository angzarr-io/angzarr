//! DefaultLedger: the first implementation of `Ledger`, the generated domain layer's
//! interface, written once by `angzarr scaffold rust` and yours from then on:
//! `--missing` adds the required methods it lacks, each `todo!()`.

use crate::domain::*;

/// The state the `apply_` methods fold: the anchor's domain type.
#[derive(Clone, Debug, Default)]
pub struct DefaultLedger {
    pub state: LedgerState,
}

impl Ledger for DefaultLedger {
    /// Always refused: over the limit, with every kind of arg set.
    fn post(&self, _cmd: &Post, _ctx: &Context) -> Result<PostEmits<Self>, Failed<PostRefuses>> {
        Err(Failed::rejected(PostRefused {
            reason: PostRefusedReason::OverLimit,
            small: -1,
            big: 2,
            count: 3,
            total: 4,
            text: "t".to_string(),
            data: vec![0xab, 0x01],
            flag: true,
            ratio: 0.5,
            share: 1.5,
            tone: Tone::Loud,
            limit: Some(9),
            maybe: None,
            note: Note {
                text: "n".to_string(),
            },
            list: vec![1],
            table: Default::default(),
        }))
    }

    fn open(&self, _cmd: &Open, _ctx: &Context) -> Result<OpenEmits<Self>, Failed<Unrefusable>> {
        Ok(OpenEmits::from(Posted {}).and(Noted {}))
    }

    fn four(&self, _cmd: &Four, _ctx: &Context) -> Result<FourEmits<Self>, Failed<Unrefusable>> {
        Ok(FourEmits::Each(vec![
            Posted {}.into(),
            Noted {}.into(),
            Cleared {}.into(),
            Closed {}.into(),
        ]))
    }

    fn maybe(&self, _cmd: &Maybe, _ctx: &Context) -> Result<MaybeEmits<Self>, Failed<Unrefusable>> {
        Ok(MaybeEmits::none())
    }

    fn maybe_both(
        &self,
        _cmd: &MaybeBoth,
        _ctx: &Context,
    ) -> Result<MaybeBothEmits<Self>, Failed<Unrefusable>> {
        Ok(MaybeBothEmits::from(Posted {}).and(Noted {}))
    }

    fn batch(&self, _cmd: &Batch, _ctx: &Context) -> Result<BatchEmits<Self>, Failed<PostRefused>> {
        Ok(BatchEmits::from(Noted {}).and(Posted {}))
    }

    fn raw(&self, _cmd: &Raw, _ctx: &Context) -> Result<RawEmits<Self>, Failed<Unrefusable>> {
        Ok(RawEmits::none())
    }

    fn arrived(&self, _fact: &Arrived, _ctx: &Context) -> Result<ArrivedEmits, Bug> {
        Ok(ArrivedEmits::none())
    }

    fn swept(&self, _fact: &Swept, _ctx: &Context) -> Result<SweptEmits, Bug> {
        Ok(SweptEmits::from(Posted {}).and(Noted {}))
    }

    fn apply_posted(_state: &mut Self, _event: &Posted, _page: &PageContext<'_>) {}

    fn apply_noted(_state: &mut Self, _event: &Noted, _page: &PageContext<'_>) {}

    fn apply_cleared(_state: &mut Self, _event: &Cleared, _page: &PageContext<'_>) {}

    fn apply_closed(_state: &mut Self, _event: &Closed, _page: &PageContext<'_>) {}
}
