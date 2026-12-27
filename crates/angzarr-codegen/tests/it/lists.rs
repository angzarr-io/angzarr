//! Every decision returns its input's emits enum (the owner's ruling "R9
//! generated API", decision 14.146): exactly the events its `emits` lists,
//! none included, `Each` for several and, for a command, `then` a step on
//! the state; so a handler recording an event its input does not emit does
//! not compile. The kinds fixture (`kinds/v1/kinds.proto`) has commands
//! and facts of one, two and four emits types, and one of none; its domain
//! layer (its interfaces in it), scaffold and adapters are pinned by
//! `tests/it/refusals.rs`'s golden files.

use crate::common;

use angzarr_codegen::{adapters, markup_domain};
use common::*;

const KINDS: &str = "kinds/v1/kinds.proto";

/// The kinds fixture's domain layer, the ledger's interface in it.
fn interface() -> String {
    markup_domain(
        &descriptors(&[KINDS]),
        &[KINDS],
        &[("kinds.v1", "crate::wire")],
    )
    .unwrap()
    .remove(0)
    .source
}

/// `text` without spacing, as rustfmt may lay it out.
fn flat(text: &str) -> String {
    text.replace([' ', '\n'], "").replace(",)", ")")
}

#[test]
fn test_every_handler_returns_its_inputs_emits_enum() {
    let source = interface();
    for expected in [
        "fn open(&self, cmd: &Open, ctx: &Context) -> Result<OpenEmits<Self>, Failed<Unrefusable>>;",
        "fn four(&self, cmd: &Four, ctx: &Context) -> Result<FourEmits<Self>, Failed<Unrefusable>>;",
        "fn maybe(&self, cmd: &Maybe, ctx: &Context) -> Result<MaybeEmits<Self>, Failed<Unrefusable>>;",
        ") -> Result<BatchEmits<Self>, Failed<PostRefused>>;",
        "fn raw(&self, cmd: &Raw, ctx: &Context) -> Result<RawEmits<Self>, Failed<Unrefusable>>;",
        "fn arrived(&self, fact: &Arrived, ctx: &Context) -> Result<ArrivedEmits, Bug>;",
        "fn swept(&self, fact: &Swept, ctx: &Context) -> Result<SweptEmits, Bug>;",
    ] {
        assert!(
            flat(&source).contains(&flat(expected)),
            "{expected}:\n{source}"
        );
    }
}

#[test]
fn test_an_emits_enum_holds_exactly_its_inputs_emits() {
    let source = interface();
    // Four emits four types; Maybe one; Raw none: only the structural arms.
    for expected in [
        "pub enum FourEmits<S> { Posted(Posted), Noted(Noted), Cleared(Cleared), Closed(Closed), Each(Vec<FourEmits<S>>), AndEnd(::std::boxed::Box<FourEmits<S>>), Then(",
        "pub enum MaybeEmits<S> { Posted(Posted), Each(Vec<MaybeEmits<S>>), AndEnd(::std::boxed::Box<MaybeEmits<S>>), Then(",
        "pub enum RawEmits<S> { Each(Vec<RawEmits<S>>), AndEnd(::std::boxed::Box<RawEmits<S>>), Then(",
        // A fact's has no step.
        "pub enum ArrivedEmits { Posted(Posted), Noted(Noted), Each(Vec<ArrivedEmits>), AndEnd(::std::boxed::Box<ArrivedEmits>), }",
        // A step fails as its command does.
        "Then(::std::boxed::Box<BatchEmits<S>>, ::angzarr_embedded::markup::Continuation<S, BatchEmits<S>, PostRefused>)",
        // Every input's may end the stream, and nothing is added to that.
        "pub fn and_end(self) -> ::angzarr_embedded::markup::Ended<RawEmits<S>> {",
        "pub fn and_end(self) -> ::angzarr_embedded::markup::Ended<ArrivedEmits> {",
        // Each converts from its events, and none is an empty `Each`.
        "impl<S> From<Cleared> for FourEmits<S>",
        "pub fn none() -> Self { MaybeEmits::Each(Vec::new()) }",
    ] {
        assert!(
            flat(&source).contains(&flat(expected)),
            "{expected}:\n{source}"
        );
    }
    assert!(!flat(&source).contains(&flat("impl<S> From<Noted> for MaybeEmits<S>")));
}

#[test]
fn test_the_adapter_hands_the_markup_each_inputs_events_and_steps() {
    let source = adapters(&descriptors(&[KINDS]), &[KINDS], &[]).unwrap();
    let flat = flat(&source);
    for expected in [
        // One conversion per input: each event the markup's, `Each` in
        // order, `Then` its continuation, failing as the handler does.
        "fnfour_emits(emits:FourEmits<I>)->Emit<Self>{",
        "FourEmits::Cleared(event)=>Emit::of(event)",
        "FourEmits::Each(all)=>{all.into_iter().fold(Emit::none(),|emit,next|emit.and(Self::four_emits(next)))}",
        "step.run(&this.0,ctx).map(Self::batch_emits)",
        // A fact's events, packed.
        "fnarrived_emits(emits:ArrivedEmits)->::std::vec::Vec<::angzarr_embedded::Any>{",
        "crate::domain::Ledger::arrived(&self.0,fact,ctx).map(|emits|FactEmit::of(Self::arrived_emits(emits)))",
        // Each handler converts its own.
        "crate::domain::Ledger::raw(&self.0,cmd,ctx).map(Self::raw_emits)",
    ] {
        assert!(flat.contains(expected), "{expected}:\n{source}");
    }
}
