//! A reactor's generated code (rulings 463, 468 to 470 and 477): the interface
//! that its author implements, its scaffold, and what registers it. That it
//! compiles and runs is angzarr-build-surface-app's
//! (`src/default_shipment_booker.test.rs`, `tests/it/undeclared_send.rs`).

use crate::common;

use angzarr_codegen::{
    CodegenError, MarkupError, ProtoError, Warning, adapters, markup_domain, register, scaffold,
    skipped,
};
use common::*;

const BOOKING: &[&str] = &["booking/v1/booking.proto"];

/// `text`, without spacing and without the comma that ends a list.
fn flat(text: &str) -> String {
    let text: String = text.split_whitespace().collect();
    text.replace(",)", ")").replace(",>", ">")
}

fn layer() -> String {
    let layers = markup_domain(
        &descriptors(BOOKING),
        BOOKING,
        &[("booking.v1", "crate::wire")],
    );
    layers.unwrap().remove(0).source
}

/// The interface of `reactor`: its methods, each its whole signature and
/// whether it has a default.
fn interface(reactor: &str) -> Vec<(String, bool)> {
    let file = syn::parse_file(&layer()).unwrap();
    let found = file.items.into_iter().find_map(|item| match item {
        syn::Item::Trait(found) if found.ident == reactor => Some(found.items),
        _ => None,
    });
    let methods = found.unwrap_or_else(|| panic!("no interface {reactor}"));
    let methods = methods.into_iter().filter_map(|item| match item {
        syn::TraitItem::Fn(method) => Some(method),
        _ => None,
    });
    methods
        .map(|method| {
            let signature = &method.sig;
            let text = flat(&quote::quote!(#signature).to_string());
            (text, method.default.is_some())
        })
        .collect()
}

/// `(name, parameters after the receiver, what it answers, has a default)` as
/// [`interface`] reads the method: an async one's future is of what it answers.
fn method(name: &str, params: &str, answers: &str, default: bool) -> (String, bool) {
    let text = format!(
        "fn {name}(&self, {params}) -> impl std::future::Future<Output = Result<{answers}, Bug>> + Send"
    );
    (flat(&text), default)
}

/// Why (rulings 463, 468, 469): a reactor's act is done outside, where nothing
/// but its author can say whether it was done already. So each act has a verdict
/// of its own, handed what the act is handed, the key that every delivery of the
/// event has among it; and what follows a refusal may be an act too. The
/// delete's and the end's have defaults: there is nothing to skip until their
/// act is written.
#[test]
fn an_interface_asks_for_a_verdict_beside_each_act() {
    let outputs = "Outputs<ShipmentBookerSends>";
    let verdict = "Verdict<Outputs<ShipmentBookerSends>>";
    let event = "event: &OrderPlaced, ctx: &ReactorContext";
    let refusal =
        "command: ShipmentBookerCommand, refusal: ShipmentBookerRefusal, ctx: &ReactorContext";
    let over = "ctx: &ReactorContext";
    let compensation = "Option<ShipmentBookerCompensation>";
    assert_eq!(
        interface("ShipmentBooker"),
        [
            method("order_placed_verdict", event, verdict, false),
            method("order_placed", event, outputs, false),
            method(
                "refused_verdict",
                refusal,
                &format!("Verdict<{compensation}>"),
                false
            ),
            method("refused", refusal, compensation, false),
            method("stream_deleted_verdict", over, verdict, true),
            method("stream_deleted", over, outputs, true),
            method("stream_ended_verdict", over, verdict, true),
            method("stream_ended", over, outputs, true),
        ]
    );
}

/// Why (C-2142, C-0861): what nothing would call is not asked for: the verdict
/// of a reactor whose every act may run again, and the callback of one whose
/// messages cannot be refused.
#[test]
fn an_idempotent_reactor_has_no_verdict_and_one_that_is_never_refused_no_callback() {
    let outputs = "Outputs<ParcelLabellerSends>";
    let event = "event: &OrderPlaced, ctx: &ReactorContext";
    let over = "ctx: &ReactorContext";
    assert_eq!(
        interface("ParcelLabeller"),
        [
            method("order_placed", event, outputs, false),
            method("stream_deleted", over, outputs, true),
            method("stream_ended", over, outputs, true),
        ]
    );
}

/// Why (test 8 of ruling 477): an author starts from a file that has every
/// function they must fill in, and none that they need not.
#[test]
fn a_scaffold_has_every_function_that_the_author_must_write() {
    let files = scaffold(&descriptors(BOOKING), BOOKING).unwrap();
    let methods = |path: &str| {
        let found = files.iter().find(|file| file.path == path);
        let file = syn::parse_file(&found.unwrap_or_else(|| panic!("no {path}")).source).unwrap();
        let methods = file.items.into_iter().find_map(|item| match item {
            syn::Item::Impl(found) if found.trait_.is_some() => Some(found.items),
            _ => None,
        });
        (methods.expect("an implementation").into_iter())
            .map(|item| match item {
                syn::ImplItem::Fn(method) => {
                    assert!(method.sig.asyncness.is_some(), "{path}");
                    method.sig.ident.to_string()
                }
                _ => panic!("{path}: a function alone"),
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(
        methods("default_shipment_booker.rs"),
        [
            "order_placed_verdict",
            "order_placed",
            "refused_verdict",
            "refused"
        ]
    );
    assert_eq!(methods("default_parcel_labeller.rs"), ["order_placed"]);
}

/// Why: the registry asks an idempotent reactor for no verdict and any other
/// before each act, and refuses either registered as the other: an application
/// that calls the generated `register` never sees the difference.
#[test]
fn each_reactor_is_registered_as_it_is_declared() {
    let source = register(&descriptors(BOOKING), BOOKING, &[], "1.0.0").unwrap();
    let source = flat(&source);
    for (function, call) in [
        ("register_shipment_booker", "registry.reactor("),
        ("register_parcel_labeller", "registry.idempotent_reactor("),
    ] {
        let start = source.find(&format!("pubfn{function}<"));
        let from = &source[start.unwrap_or_else(|| panic!("no {function}: {source}"))..];
        let body = &from[..from.find("Ok(())").expect("its end")];
        assert!(body.contains(call), "{body}");
        assert!(source.contains(&format!("{function}::<")), "{function}");
    }
}

/// Why (rulings 470, 477; C-2286): no reactor's kept state is built. Generated
/// all the same, its author would find out at the start of the application.
#[test]
fn a_reactor_that_keeps_a_state_is_refused_naming_it() {
    let file = "bad/v1/reactor_keeps.proto";
    let refused = adapters(&descriptors(&[file]), &[file], &[]).expect_err("refused");
    assert_eq!(
        refused,
        CodegenError::Markup(MarkupError::Misplaced {
            message: "bad.v1.ShipmentBooker".to_string(),
            type_name: "bad.v1.ShipmentBooker.Keeps".to_string(),
        })
    );
}

/// Why: a layer that has a reactor names its `Verdict` and `ReactorContext`.
/// A message of either name there would clash in code that no author wrote.
#[test]
fn a_message_named_as_a_reactors_verdict_is_refused() {
    let file = "bad/v1/verdict_name.proto";
    let wire = &[("bad.v1", "crate::wire")];
    let refused = markup_domain(&descriptors(&[file]), &[file], wire).expect_err("refused");
    assert_eq!(
        refused,
        CodegenError::Proto(ProtoError::InterfaceName {
            message: "bad.v1.Verdict".to_string(),
            name: "Verdict".to_string(),
            component: "bad.v1.ShipmentBooker".to_string(),
        })
    );
}

/// Why: the verdict on `OrderPlaced` and the act on an event called
/// `OrderPlacedVerdict` would be one function, and no author could see why
/// their generated code does not build.
#[test]
fn an_event_named_as_the_verdict_on_another_is_refused() {
    let file = "bad/v1/verdict_taken.proto";
    let refused = adapters(&descriptors(&[file]), &[file], &[]).expect_err("refused");
    assert_eq!(
        refused,
        CodegenError::Proto(ProtoError::NameTaken {
            name: "order_placed_verdict".to_string(),
            first: "bad.v1.OrderPlaced".to_string(),
            second: "bad.v1.OrderPlacedVerdict".to_string(),
        })
    );
}

/// Why: a reactor whose aggregate is generated elsewhere cannot be run here. It
/// is left out as a policy is, and the build says so: in silence, its author
/// would wait for acts that nobody does.
#[test]
fn a_reactor_without_its_aggregate_is_left_out_and_named() {
    let files = &["booking/v1/reminder.proto"];
    let set = descriptors(files);
    let source = adapters(&set, files, &[]).unwrap();
    assert!(!source.contains("OrderReminder"), "{source}");
    let layers = markup_domain(&set, files, &[("booking.v1", "crate::wire")]).unwrap();
    assert!(layers.iter().all(|l| !l.source.contains("ReactorContext")));
    let skipped = skipped(&set, files).unwrap();
    assert!(
        skipped.contains(&Warning::PolicySkipped {
            policy: "booking.v1.OrderReminder".to_string(),
            aggregate: "order".to_string(),
        }),
        "{skipped:?}"
    );
}
