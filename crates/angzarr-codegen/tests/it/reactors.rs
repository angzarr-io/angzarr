//! A reactor's generated code (rulings 463, 468 to 470 and 477): the interface
//! that its author implements, its scaffold, and what registers it. That it
//! compiles and runs is angzarr-build-surface-app's
//! (`src/default_shipment_booker.test.rs`, `tests/it/undeclared_send.rs`).

use crate::common;

use angzarr_codegen::{
    CodegenError, MarkupError, ProtoError, UseError, Warning, adapters, adapters_with,
    markup_domain, markup_domain_with, register, register_with, scaffold, scaffold_with, skipped,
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

/// What `ParcelLabeller`, the idempotent reactor, follows.
const LABELLED: &str = "OrderPlaced order_placed = 1;\n  }\n  message Sends {\n    RecordB";

/// How the generation of the booking protos ends, `renamed` in them: the domain
/// layer's refusal, else the adapters'.
fn refusal_of(renamed: &[(&str, &str)]) -> Option<CodegenError> {
    let file = BOOKING[0];
    let mut source = read_to_string(format!("tests/fixtures/{file}")).unwrap();
    for (from, to) in renamed {
        assert!(source.contains(from), "{from}");
        source = source.replace(from, to);
    }
    let set = descriptors_of(&[(file, &source)], BOOKING);
    let layer = markup_domain(&set, BOOKING, &[("booking.v1", "crate::wire")]);
    (layer.err()).or_else(|| adapters(&set, BOOKING, &[]).err())
}

/// Why: a reactor's adapter has functions of its own beside those named after
/// its events, `on_event` and its verdict, and its interface asks for a verdict
/// on a refusal. An event that names a second one is refused, naming the reactor.
#[test]
fn an_event_named_as_a_function_of_the_reactor_itself_is_refused() {
    for (event, function) in [
        ("OnEvent", "on_event_verdict"),
        ("OnEventVerdict", "on_event_verdict"),
        ("RefusedVerdict", "refused_verdict"),
    ] {
        assert_eq!(
            refusal_of(&[("OrderPlaced", event)]),
            Some(CodegenError::Proto(ProtoError::NameTaken {
                name: function.to_string(),
                first: format!("booking.v1.{event}"),
                second: "booking.v1.ShipmentBooker".to_string(),
            })),
            "{event}"
        );
    }
    let labelled = LABELLED.replace("OrderPlaced", "StockShort");
    assert_eq!(
        refusal_of(&[(LABELLED, &labelled), ("StockShort", "OnEvent")]),
        Some(CodegenError::Proto(ProtoError::NameTaken {
            name: "on_event".to_string(),
            first: "booking.v1.OnEvent".to_string(),
            second: "booking.v1.ParcelLabeller".to_string(),
        }))
    );
}

/// Why: a name is refused where the reactor has the function, and nowhere else:
/// one declared idempotent, none of whose messages can be refused, has neither
/// verdict; and no reactor's service takes a name from its events.
#[test]
fn an_event_named_as_a_function_that_the_reactor_does_not_have_is_generated() {
    for event in ["OnEventVerdict", "RefusedVerdict"] {
        let followed = LABELLED.replace("OrderPlaced", "StockShort");
        let renamed = [(LABELLED, followed.as_str()), ("StockShort", event)];
        assert_eq!(refusal_of(&renamed), None, "{event}");
    }
    for event in ["React", "HandleRefusal"] {
        assert_eq!(refusal_of(&[("OrderPlaced", event)]), None, "{event}");
    }
}

/// Why: beside its interface, a layer declares what each component sends,
/// compensates with and records, each under the component's name. A component, or
/// a message, of such a name is refused, naming both.
#[test]
fn what_is_named_as_an_item_of_another_component_is_refused() {
    let taken = |message: &str, name: &str, component: &str| {
        Some(CodegenError::Proto(ProtoError::InterfaceName {
            message: format!("booking.v1.{message}"),
            name: name.to_string(),
            component: format!("booking.v1.{component}"),
        }))
    };
    for item in ["Sends", "Command", "Refusal", "Compensation"] {
        let name = format!("ShipmentBooker{item}");
        assert_eq!(
            refusal_of(&[("ParcelLabeller", &name)]),
            taken("ShipmentBooker", &name, &name)
        );
        assert_eq!(
            refusal_of(&[("BookingRecorded", &name)]),
            taken(&name, &name, "ShipmentBooker")
        );
    }
    for name in [
        "OrderCommand",
        "OrderEvent",
        "OrderFact",
        "OrderRoot",
        "PlaceOrderEmits",
    ] {
        assert_eq!(
            refusal_of(&[("ParcelLabeller", name)]),
            taken(name, name, "Order")
        );
    }
    const REFUSED: &str = "    OutOfStock out_of_stock = 1;";
    let either = format!("{REFUSED}\n    StockReserved reserved = 2;");
    let choice = "ReserveStockRefuses";
    assert_eq!(
        refusal_of(&[(REFUSED, &either), ("ParcelLabeller", choice)]),
        taken(choice, choice, "Stock")
    );
}

/// Why: the layer names the runtime's types, and the adapters import more of
/// them. A component, or an event that an adapter names, called as one of those
/// is refused, naming it.
#[test]
fn what_is_named_as_a_type_of_the_runtime_is_refused() {
    let reserved = |name: &str| {
        Some(CodegenError::Proto(ProtoError::ReservedName {
            message: format!("booking.v1.{name}"),
            name: name.to_string(),
        }))
    };
    for name in [
        "Context", "Bug", "Outputs", "Report", "Commands", "Emit", "IntoBug",
    ] {
        for renamed in ["ParcelLabeller", "OrderPlaced"] {
            assert_eq!(refusal_of(&[(renamed, name)]), reserved(name), "{renamed}");
        }
    }
    for name in ["Verdict", "ReactorContext"] {
        for renamed in ["ParcelLabeller", "ShipmentBooker", "message Stock "] {
            let to = match renamed.strip_suffix("Stock ") {
                Some(message) => format!("{message}{name} "),
                None => name.to_string(),
            };
            assert_eq!(refusal_of(&[(renamed, &to)]), reserved(name), "{renamed}");
        }
    }
}

/// A file of another package that follows and sends to the booking's.
const OTHER: &str = "other/v1/other.proto";

/// [`OTHER`] declaring `messages`, and the booking protos.
fn beside(messages: &str) -> (Vec<u8>, [&'static str; 2]) {
    let source = format!(
        "syntax = \"proto3\";\npackage other.v1;\n\
         import \"booking/v1/booking.proto\";\n\
         import \"io/angzarr/v1/options.proto\";\n{messages}"
    );
    let files = [BOOKING[0], OTHER];
    (descriptors_of(&[(OTHER, &source)], &files), files)
}

/// Why: an adapter, a `register_<component>` and a first implementation's file
/// are named after the component alone, whatever its package: a reactor of the
/// name of an aggregate would declare each of them twice.
#[test]
fn a_reactor_of_the_name_of_an_aggregate_of_another_package_is_refused() {
    let (set, files) = beside(
        "message Stock {
           option (io.angzarr.v1.component) = {component_name: \"other-stock\" reactor: {}};
           message Follows { booking.v1.OrderPlaced order_placed = 1; }
         }",
    );
    let taken = Some(CodegenError::Use(UseError::PolicyNameTaken {
        name: "Stock".to_string(),
        first: "booking.v1.Stock".to_string(),
        second: "other.v1.Stock".to_string(),
    }));
    let paths = [("booking.v1", "crate::a"), ("other.v1", "crate::b")];
    let layers = markup_domain_with(&set, &files, &paths, &paths);
    assert_eq!(layers.err(), taken);
    assert_eq!(adapters_with(&set, &files, &[], &paths).err(), taken);
    let registered = register_with(&set, &files, &[], "1.0.0", &paths);
    assert_eq!(registered.err(), taken);
    let scaffolded = scaffold_with(&set, &files, &paths, &paths);
    assert_eq!(scaffolded.err(), taken);
}

/// Why: what a reactor may be handed back is a choice with an arm for each
/// command, and for each refusal, named after its message: two of one name, of
/// two packages, would be one arm twice.
#[test]
fn two_messages_of_one_name_that_a_reactor_is_handed_back_are_refused() {
    let returned = |command: &str, refusal: &str| {
        let (set, files) = beside(&format!(
            "message Shelf {{
               option (io.angzarr.v1.component) = {{component_name: \"shelf\" aggregate: {{aggregate: \"shelf\"}}}};
               message Takes {{ {command} command = 1; }}
             }}
             message {command} {{
               option (io.angzarr.v1.command) = {{}};
               message Emits {{ ShelfTaken taken = 1; }}
               message Refuses {{ {refusal} refusal = 1; }}
             }}
             message ShelfTaken {{}}
             message {refusal} {{}}
             message Picker {{
               option (io.angzarr.v1.component) = {{component_name: \"picker\" reactor: {{}}}};
               message Follows {{ booking.v1.OrderPlaced order_placed = 1; }}
               message Sends {{ booking.v1.ReserveStock one = 1; {command} other = 2; }}
             }}"
        ));
        let paths = [("booking.v1", "crate::a"), ("other.v1", "crate::b")];
        let refused = markup_domain_with(&set, &files, &paths, &paths).err();
        refused.map(|refused| refused.to_string())
    };
    for (command, refusal, name) in [
        ("ReserveStock", "ShelfEmpty", "ReserveStock"),
        ("TakeShelf", "OutOfStock", "OutOfStock"),
    ] {
        let taken = format!(
            "ANGZARR_REASON_GENERATED_NAME_TAKEN name={name} first=booking.v1.{name} second=other.v1.{name}"
        );
        assert_eq!(returned(command, refusal), Some(taken));
    }
    assert_eq!(returned("TakeShelf", "ShelfEmpty"), None);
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
