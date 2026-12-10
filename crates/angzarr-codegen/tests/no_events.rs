//! An aggregate with no events (`bare/v1/bare.proto`): each decision's
//! emits enum has only its structural arms, and the adapter still builds
//! each decision's `Emit` of no events, `Emit::none()`. Its event type is
//! an aggregate message nothing decodes to.
//! `angzarr-build`'s `tests/local` bare-app type-checks the result against
//! angzarr-embedded.

mod common;

use angzarr_codegen::{adapters, markup_domain};
use common::*;

const BARE: &[&str] = &["bare/v1/bare.proto"];

fn aggregate() -> String {
    let generated = markup_domain(&descriptors(BARE), BARE, &[("bare.v1", "crate::wire")]).unwrap();
    let [one] = generated.as_slice() else {
        panic!("one package expected");
    };
    one.source.clone()
}

#[test]
fn an_aggregate_without_events_decides_an_emit_of_none() {
    let source = adapters(&descriptors(BARE), BARE, &[]).unwrap();
    // Nothing the layer does not define: no rejection of its own.
    assert!(!source.contains("BareStateRejection"), "{source}");
    let flat = source.replace([' ', '\n'], "");
    assert!(
        flat.contains(".fold(Emit::none(),") && !flat.contains("Emit::of("),
        "{source}"
    );
}

#[test]
fn the_event_type_of_an_aggregate_without_events_is_an_aggregate_message_nothing_decodes_to() {
    let source = aggregate();
    let flat = source.replace([' ', '\n'], "");
    assert!(
        flat.contains("implDomainMessageforBareStateEvent")
            || flat.contains("impl::angzarr_embedded::markup::DomainMessageforBareStateEvent"),
        "{source}"
    );
    // Its wire type is the aggregate's state message: a prost message, and a
    // type URL no event of the aggregate has.
    assert!(
        flat.contains("typeWire=crate::wire::BareState;"),
        "{source}"
    );
    assert!(flat.contains("match*self{}"), "{source}");
}
