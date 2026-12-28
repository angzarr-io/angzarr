//! The domain layer of the generated components: every domain type the
//! components reach, with its wire conversions and its angzarr-embedded
//! `DomainMessage` impl, and nothing the adapters implement; and what
//! the generator refuses. Whether the generated code compiles and converts
//! correctly is held by the crates that build on it (angzarr-build's local
//! app); these tests hold what is generated, read back as Rust items.

use crate::common;

use angzarr_codegen::{
    CodegenError, Generated, MarkupError, ProtoError, UseError, markup_domain, markup_domain_with,
};
use coded_diagnostic::Diagnostic;
use common::*;

const SHOP: &str = "shop/v1/shop.proto";
const SHOP_WIRE: &[(&str, &str)] = &[("shop.v1", "::shop_proto::v1")];
const BAD_WIRE: &[(&str, &str)] = &[("bad.v1", "::bad_proto::v1")];

fn buyin() -> syn::File {
    let generated = markup_domain(&descriptors(BUYIN), BUYIN, BUYIN_WIRE).unwrap();
    let [Generated { package, source }] = generated.as_slice() else {
        panic!("one package expected, got {generated:#?}");
    };
    assert_eq!(package, "buyin.v1");
    syn::parse_file(source).expect("generated source parses")
}

fn shop() -> syn::File {
    let generated = markup_domain(&descriptors(&[SHOP]), &[SHOP], SHOP_WIRE).unwrap();
    let [Generated { package, source }] = generated.as_slice() else {
        panic!("one package expected, got {generated:#?}");
    };
    assert_eq!(package, "shop.v1");
    syn::parse_file(source).expect("generated source parses")
}

fn refusal(file: &str) -> CodegenError {
    markup_domain(&descriptors(&[file]), &[file], BAD_WIRE).expect_err("refused")
}

fn item_struct<'a>(file: &'a syn::File, name: &str) -> &'a syn::ItemStruct {
    file.items
        .iter()
        .find_map(|i| match i {
            syn::Item::Struct(s) if s.ident == name => Some(s),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no struct {name}"))
}

fn fields(file: &syn::File, name: &str) -> Vec<(String, String)> {
    item_struct(file, name)
        .fields
        .iter()
        .map(|f| (f.ident.as_ref().unwrap().to_string(), text(&f.ty)))
        .collect()
}

fn variants(file: &syn::File, name: &str) -> Vec<(String, String)> {
    let e = file
        .items
        .iter()
        .find_map(|i| match i {
            syn::Item::Enum(e) if e.ident == name => Some(e),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no enum {name}"));
    e.variants
        .iter()
        .map(|v| (v.ident.to_string(), text(&v.fields)))
        .collect()
}

/// `(trait, type)` of every impl in the file.
fn impls(file: &syn::File) -> Vec<(String, String)> {
    file.items
        .iter()
        .filter_map(|i| match i {
            syn::Item::Impl(imp) => Some((
                imp.trait_
                    .as_ref()
                    .map(|(path, _)| text(path))
                    .unwrap_or_default(),
                text(&imp.self_ty),
            )),
            _ => None,
        })
        .collect()
}

#[test]
fn test_markup_domain_implements_domain_message_for_every_anchor_input_event_and_refusal() {
    let impls = impls(&buyin());
    let mut messages: Vec<&str> = impls
        .iter()
        .filter(|(t, _)| t == "::angzarr_embedded::markup::DomainMessage")
        .map(|(_, ty)| ty.as_str())
        .collect();
    messages.sort();
    assert_eq!(
        messages,
        [
            "BuyInFailed",
            "BuyInHeld",
            "BuyInStarted",
            "BuyInState",
            "CaptureHeld",
            "Captured",
            "Deposit",
            "DepositRefused",
            "Deposited",
            "Held",
            "Hold",
            "InsufficientFunds",
            "JoinTable",
            "RecordHeld",
            "RecordHoldRefused",
            "RecordSeatRequested",
            "RefundCaptured",
            "Refunded",
            "SeatPlayer",
            "SeatRequested",
            "Seated",
            "TableFull",
            "TableState",
            "WalletState",
        ]
    );
}

#[test]
fn test_markup_domain_leaves_the_state_to_the_markup() {
    let impls = impls(&buyin());
    let left: Vec<&(String, String)> = impls
        .iter()
        .filter(|(t, _)| t == "::angzarr_embedded::State")
        .collect();
    assert_eq!(left, Vec::<&(String, String)>::new());
}

/// Every command, event and fact enum the layer names carries its
/// `Payload`: the one nameable payload of its aggregate, which the
/// adapters' `Aggregate` names as its `Command`, `Event` and `Fact`.
#[test]
fn test_markup_domain_implements_payload_for_every_command_and_event_enum() {
    let file = buyin();
    let enums: Vec<String> = file
        .items
        .iter()
        .filter_map(|i| match i {
            syn::Item::Enum(e) => Some(e.ident.to_string()),
            _ => None,
        })
        .filter(|name| {
            name.ends_with("Command")
                || name.ends_with("Event")
                || name.ends_with("Fact")
                || name.ends_with("Refusal")
        })
        .collect();
    let mut payloads: Vec<String> = impls(&file)
        .into_iter()
        .filter(|(t, _)| t == "::angzarr_embedded::Payload")
        .map(|(_, ty)| ty)
        .collect();
    payloads.sort();
    // A policy's refusal choice is no payload: nothing sends one. Its `read`
    // tells the arms.
    let mut expected: Vec<String> = (enums.iter())
        .filter(|name| !name.ends_with("Refusal"))
        .cloned()
        .collect();
    expected.sort();
    assert!(!expected.is_empty(), "the buy-in names its enums");
    assert_eq!(payloads, expected);
}

/// An enum's payload packs each variant as its message, reads each of its
/// types back by type URL, refuses any other, and lists its types: the
/// markup's own functions, so the hand-written path is the same code.
#[test]
fn test_markup_domain_payload_is_written_on_markups_functions() {
    let generated = markup_domain(&descriptors(BUYIN), BUYIN, BUYIN_WIRE).unwrap();
    let source = &generated[0].source;
    for call in [
        "::angzarr_embedded::markup::pack_message(value)",
        "::angzarr_embedded::markup::decode_message::<Hold>(any)?",
        "markup::type_url_of::<Hold>()",
        "::angzarr_embedded::PayloadError::UnknownType",
    ] {
        assert!(source.contains(call), "no `{call}` in:\n{source}");
    }
}

#[test]
fn test_markup_domain_accepts_policy_components() {
    // COMPONENT_KIND_POLICY marker messages are components, not refused as
    // a kind the generator does not emit, and carry no domain type.
    let generated = markup_domain(&descriptors(BUYIN), BUYIN, BUYIN_WIRE);
    let generated = generated.expect("policies are accepted");
    assert!(
        generated
            .iter()
            .all(|g| !g.source.contains("struct BuyInWalletPolicy")),
        "a policy's marker message is no domain type"
    );
    assert!(!generated.is_empty());
}

/// A message named as one of the names the domain layer gives the
/// runtime's types (`Context`, `PolicyContext`, `CommandContext`,
/// `Rejection`, `Bug`, `Failed`, `RetryableStatus`) is
/// refused, naming
/// both, never renamed.
#[test]
fn test_markup_domain_refuses_a_message_named_as_a_reserved_name() {
    const FILE: &str = "bad/v1/reserved_name.proto";
    assert_eq!(
        markup_domain(
            &descriptors(&[FILE]),
            &[FILE],
            &[("bad.v1", "::bad_proto::v1")]
        ),
        Err(CodegenError::Proto(ProtoError::ReservedName {
            message: "bad.v1.Context".to_string(),
            name: "Context".to_string(),
        }))
    );
}

/// `RetryableStatus` is reserved as well: the status a handler's
/// retryable bug goes out under, re-exported by the domain layer.
#[test]
fn test_markup_domain_refuses_a_message_named_retryable_status() {
    const FILE: &str = "bad/v1/reserved_retryable_status.proto";
    assert_eq!(
        markup_domain(
            &descriptors(&[FILE]),
            &[FILE],
            &[("bad.v1", "::bad_proto::v1")]
        ),
        Err(CodegenError::Proto(ProtoError::ReservedName {
            message: "bad.v1.RetryableStatus".to_string(),
            name: "RetryableStatus".to_string(),
        }))
    );
}

/// `Bug` is reserved as well: the name a defect's class takes in the
/// domain layers.
#[test]
fn test_markup_domain_refuses_a_message_named_bug() {
    const FILE: &str = "bad/v1/reserved_bug.proto";
    assert_eq!(
        markup_domain(
            &descriptors(&[FILE]),
            &[FILE],
            &[("bad.v1", "::bad_proto::v1")]
        ),
        Err(CodegenError::Proto(ProtoError::ReservedName {
            message: "bad.v1.Bug".to_string(),
            name: "Bug".to_string(),
        }))
    );
}

/// The names of the file's top-level enums and structs.
fn items(file: &syn::File) -> Vec<String> {
    file.items
        .iter()
        .filter_map(|i| match i {
            syn::Item::Enum(e) => Some(e.ident.to_string()),
            syn::Item::Struct(s) => Some(s.ident.to_string()),
            _ => None,
        })
        .collect()
}

/// Each aggregate has its command and event choices, each input's emits enum
/// and its root type; each policy sending a command its choices of that command
/// and how it comes back (decision 14.126). What a policy sends is no choice:
/// its `Outputs` hold it (the owner's ruling "R9 generated API"). An aggregate
/// has no refusal choice of its own: no policy is handed one.
#[test]
fn test_markup_domain_has_each_components_command_event_and_refusal_enums() {
    let names = items(&buyin());
    for name in [
        "WalletCommand",
        "WalletEvent",
        "BuyInEvent",
        "BuyInCommand",
        "BuyInFact",
        "BuyInRoot",
        "BuyInWalletPolicyCommand",
        "BuyInWalletPolicyRefusal",
        "DepositEmits",
        "CaptureHeldEmits",
        "WalletRoot",
        "TableRoot",
        "WalletTablePolicyCommand",
        "WalletTablePolicyRefusal",
    ] {
        assert!(names.contains(&name.to_string()), "{name}: {names:?}");
    }
    for name in [
        "WalletStateRefusal",
        "BuyInStateRefusal",
        "BuyInOutput",
        "BuyInRefusal",
        "TableBuyInPolicyCommand",
        "TableBuyInPolicyRefusal",
        "BuyInWalletPolicyOutput",
        "WalletTablePolicyOutput",
    ] {
        assert!(!names.contains(&name.to_string()), "{name}: {names:?}");
    }
}

/// The domain layer gives the user's files the runtime's contexts and what
/// a handler fails with under its own names, so a user file imports only
/// `crate::domain`: a handler's `Context`, a policy reaction's
/// `PolicyContext`, a refused command's `CommandContext`, the refused answer `Refused`, `Failed`,
/// `Unrefusable` and `RetryableStatus`, and `Bug`, a diagnostic key and its args, which a
/// command handler's `Failed` of its rejection or of a typed refusal takes
/// by `?`.
#[test]
fn test_markup_domain_gives_the_users_files_the_contexts_and_the_bug() {
    let file = buyin();
    let reexports: Vec<String> = file
        .items
        .iter()
        .filter_map(|item| match item {
            syn::Item::Use(u) => Some(
                quote::ToTokens::to_token_stream(&u.tree)
                    .to_string()
                    .replace(' ', ""),
            ),
            _ => None,
        })
        .collect();
    for name in [
        "Context",
        "PolicyContext",
        "CommandContext",
        "Refused",
        "{Failed,RetryableStatus,Unrefusable}",
    ] {
        assert!(
            reexports.contains(&format!("angzarr_embedded::markup::{name}")),
            "{name}: {reexports:?}"
        );
    }
    assert!(
        items(&file).contains(&"Bug".to_string()),
        "{:?}",
        items(&file)
    );
    let impls = impls(&file);
    assert!(impls.contains(&(
        "::angzarr_embedded::coded_diagnostic::Diagnostic".to_string(),
        "Bug".to_string()
    )));
    for failed in ["Failed<Unrefusable>", "Failed<InsufficientFunds>"] {
        assert!(
            impls.contains(&("::core::convert::From<Bug>".to_string(), failed.to_string())),
            "{failed}: {impls:?}"
        );
    }
}

#[test]
fn test_markup_domain_gives_a_typed_refusal_its_diagnostic() {
    assert!(impls(&buyin()).contains(&(
        "::angzarr_embedded::coded_diagnostic::Diagnostic".to_string(),
        "InsufficientFunds".to_string()
    )));
}

#[test]
fn test_markup_domain_maps_a_nested_enum_after_its_message() {
    const FILES: &[&str] = &[
        "io/angzarr/examples/v1/table.proto",
        "io/angzarr/examples/v1/player.proto",
    ];
    let generated = markup_domain(
        &descriptors(BLACKJACK),
        FILES,
        &[("io.angzarr.examples.v1", "crate::wire")],
    )
    .expect("SeatOutcome.Outcome is mapped");
    let file = syn::parse_file(&generated[0].source).unwrap();
    assert!(
        items(&file).contains(&"SeatOutcomeOutcome".to_string()),
        "{:?}",
        items(&file)
    );
}

/// A domain type derives `Default` when every field has one: a closed
/// enum has none (its zero is no value), so a type holding one singular
/// has none either; a list of them, or an `Option`, has.
#[test]
fn test_markup_domain_derives_default_where_every_field_has_one() {
    let defaulted: Vec<String> = shop()
        .items
        .iter()
        .filter_map(|i| match i {
            syn::Item::Struct(s)
                if s.attrs
                    .iter()
                    .any(|a| a.path().is_ident("derive") && text(a).contains("Default")) =>
            {
                Some(s.ident.to_string())
            }
            _ => None,
        })
        .collect::<Vec<String>>();
    assert!(
        defaulted.contains(&"CheckedOut".to_string()),
        "{defaulted:?}"
    );
    assert!(!defaulted.contains(&"Line".to_string()), "{defaulted:?}");
}

#[test]
fn test_markup_domain_command_enum_holds_the_commands_not_the_facts() {
    let file = buyin();
    let variants: Vec<String> = file
        .items
        .iter()
        .find_map(|i| match i {
            syn::Item::Enum(e) if e.ident == "WalletCommand" => {
                Some(e.variants.iter().map(|v| v.ident.to_string()).collect())
            }
            _ => None,
        })
        .expect("WalletCommand");
    assert_eq!(variants, ["Deposit", "Hold"]);
}

#[test]
fn test_markup_domain_message_fields_are_required_and_optional_scalars_stay_optional() {
    let file = shop();
    assert_eq!(
        fields(&file, "CheckedOut"),
        s(&[
            ("owner", "String"),
            ("lines", "Vec<Line>"),
            ("totals", "::std::collections::BTreeMap<String,i64>"),
            ("discount", "Option<i32>"),
            ("opened_at", "::angzarr_embedded::Timestamp"),
            ("by_sku", "::std::collections::BTreeMap<String,Line>"),
        ])
    );
}

/// A component addressing another stream holds angzarr's own `Cover`, and
/// one naming an event there its `Sequence` (the spec's scheduler does:
/// ArmAlarm.target, RecordAlarmDue.armed_at_sequence), so the generator maps
/// them as it maps `UUID`: angzarr-proto's type on both sides, no wire or
/// domain path for `io.angzarr.v1` asked of the app, and no domain copy.
#[test]
fn test_markup_domain_holds_angzarrs_cover_and_sequence_as_their_own_types() {
    const ADDRESSED: &str = "addressed/v1/addressed.proto";
    let generated = markup_domain(
        &descriptors(&[ADDRESSED]),
        &[ADDRESSED],
        &[("addressed.v1", "::addressed_proto::v1")],
    )
    .expect("a Cover and a Sequence field generate");
    let packages: Vec<&str> = generated.iter().map(|g| g.package.as_str()).collect();
    assert_eq!(
        packages,
        ["addressed.v1"],
        "no domain layer of io.angzarr.v1"
    );
    let file = syn::parse_file(&generated[0].source).expect("generated source parses");
    assert_eq!(
        fields(&file, "Armed"),
        s(&[
            ("target", "::angzarr_embedded::v1::Cover"),
            ("previous", "Option<::angzarr_embedded::v1::Cover>"),
            ("copies", "Vec<::angzarr_embedded::v1::Cover>"),
            ("at_sequence", "::angzarr_embedded::v1::Sequence"),
        ])
    );
    assert_eq!(
        fields(&file, "Arm"),
        s(&[("target", "::angzarr_embedded::v1::Cover")])
    );
}

#[test]
fn test_markup_domain_enums_are_closed_and_omit_the_zero_value() {
    let file = shop();
    assert_eq!(
        fields(&file, "Line"),
        s(&[
            ("sku", "String"),
            ("count", "i64"),
            ("status", "Status"),
            ("history", "Vec<Status>"),
            ("last", "Option<Status>"),
            ("note", "Vec<u8>"),
        ])
    );
    assert_eq!(
        variants(&file, "Status"),
        s(&[("Open", ""), ("Shipped", "")])
    );
}

#[test]
fn test_markup_domain_converts_each_type_to_and_from_its_wire_message() {
    let impls = impls(&shop());
    for name in ["Line", "AddLine", "Checkout", "LineAdded", "CheckedOut"] {
        let wire = format!("::shop_proto::v1::{name}");
        assert!(
            impls.contains(&(format!("From<{name}>"), wire.clone())),
            "{name} into {wire}: {impls:?}"
        );
        assert!(
            impls.contains(&(format!("TryFrom<{wire}>"), name.to_string())),
            "{wire} into {name}: {impls:?}"
        );
    }
    assert!(impls.contains(&("From<Status>".to_string(), "i32".to_string())));
    assert!(impls.contains(&("TryFrom<i32>".to_string(), "Status".to_string())));
}

#[test]
fn test_markup_domain_maps_a_map_field_without_a_type_for_its_entry() {
    let names: Vec<String> = shop()
        .items
        .iter()
        .filter_map(|i| match i {
            syn::Item::Struct(s) => Some(s.ident.to_string()),
            _ => None,
        })
        .collect();
    assert!(names.contains(&"Line".to_string()), "{names:?}");
    assert!(!names.iter().any(|n| n.ends_with("Entry")), "{names:?}");
}

/// Why: types that several crates use are generated once, in a crate that declares no
/// component: nothing there reaches them, and each that is missing would be written
/// again, another type, wherever it is used. The layer has what a message's user needs
/// and nothing that a handler does, so a crate that imports two layers has one `Bug`.
// @spec GEN-DECLARE-001
#[test]
fn test_a_package_of_types_alone_has_every_type_of_it() {
    let files = &["words/v1/words.proto"];
    let source = r#"syntax = "proto3";
        package words.v1;
        message Name { string text = 1; Tone tone = 2; }
        message Place { oneof at { string city = 1; Name named = 2; } }
        enum Tone { TONE_UNSPECIFIED = 0; TONE_LOUD = 1; }
        enum Unused { UNUSED_UNSPECIFIED = 0; UNUSED_ONE = 1; }"#;
    let set = common::descriptors_of(&[(files[0], source)], files);
    let layers = markup_domain(&set, files, &[("words.v1", "crate::wire")]).unwrap();
    let packages: Vec<&str> = layers.iter().map(|layer| layer.package.as_str()).collect();
    assert_eq!(packages, ["words.v1"]);
    let layer = squash(&layers[0].source);
    for has in [
        "pubstructName{",
        "pubstructPlace{",
        "pubenumTone{",
        "pubenumUnused{",
        "markup::DomainMessageforName{",
        "markup::DomainMessageforPlace{",
    ] {
        assert_eq!(layer.matches(has).count(), 1, "{has}: {layer}");
    }
    assert!(
        !layer.contains("Bug") && !layer.contains("Failed"),
        "{layer}"
    );
}

/// Why: a type has one layer, its own package's. A package of types alone that wrote
/// what another's message needs would do it for a type that is not there, and not
/// compile (surface-app's `parts` and `units` are compiled).
// @spec GEN-DECLARE-001
#[test]
fn test_a_package_of_types_alone_has_nothing_of_the_types_that_it_holds() {
    let units = r#"syntax = "proto3"; package units.v1; message Money { int64 cents = 1; }"#;
    let parts = r#"syntax = "proto3"; package parts.v1; import "units/v1/units.proto";
        message Price { units.v1.Money each = 1; }"#;
    let files = &["parts/v1/parts.proto", "units/v1/units.proto"];
    let set = common::descriptors_of(&[(files[0], parts), (files[1], units)], files);
    let wire = [
        ("parts.v1", "crate::wire::parts"),
        ("units.v1", "crate::wire::units"),
    ];
    let domain = [
        ("parts.v1", "crate::domain::parts"),
        ("units.v1", "crate::domain::units"),
    ];
    let layers = markup_domain_with(&set, files, &wire, &domain).unwrap();
    let mut both = layers.iter().map(|layer| squash(&layer.source));
    let (parts, units) = (both.next().unwrap(), both.next().unwrap());
    assert!(parts.contains("DomainMessageforPrice{"), "{parts}");
    assert!(!parts.contains("DomainMessageforMoney{"), "{parts}");
    assert!(units.contains("DomainMessageforMoney{"), "{units}");
}

#[test]
fn test_markup_domain_refuses_an_aggregate_taking_a_message_that_is_no_input() {
    assert_eq!(
        refusal("bad/v1/takes_no_input.proto"),
        CodegenError::Markup(MarkupError::Misplaced {
            message: "bad.v1.Thing".to_string(),
            type_name: "bad.v1.Plain".to_string(),
        })
    );
}

#[test]
fn test_markup_domain_refuses_an_enum_whose_zero_is_a_value() {
    assert_eq!(
        refusal("bad/v1/enum_zero.proto"),
        CodegenError::Proto(ProtoError::EnumZero {
            enum_name: "bad.v1.Mood".to_string(),
            value: "MOOD_CALM".to_string(),
        })
    );
}

/// A oneof is mapped: a choice of its arms (`<Message><Oneof>`), held
/// once in the message.
#[test]
fn test_markup_domain_maps_a_oneof() {
    let generated = markup_domain(
        &descriptors(&["bad/v1/oneof.proto"]),
        &["bad/v1/oneof.proto"],
        BAD_WIRE,
    )
    .expect("a oneof is mapped");
    let file = syn::parse_file(&generated[0].source).unwrap();
    assert_eq!(
        variants(&file, "PokeShape"),
        s(&[("Round", "(String)"), ("Square", "(String)")])
    );
    assert_eq!(fields(&file, "Poke"), s(&[("shape", "PokeShape")]));
}

/// A nested message is mapped, named after its enclosing message
/// (`<Message><Nested>`), as a nested enum is.
#[test]
fn test_markup_domain_maps_a_nested_message() {
    let generated = markup_domain(
        &descriptors(&["bad/v1/nested.proto"]),
        &["bad/v1/nested.proto"],
        BAD_WIRE,
    )
    .expect("a nested message is mapped");
    let file = syn::parse_file(&generated[0].source).unwrap();
    assert_eq!(fields(&file, "Poke"), s(&[("inner", "PokeInner")]));
    assert_eq!(fields(&file, "PokeInner"), s(&[("x", "String")]));
}

#[test]
fn test_markup_domain_refuses_a_component_of_no_kind() {
    assert_eq!(
        refusal("bad/v1/unspecified_kind.proto"),
        CodegenError::Markup(MarkupError::UnsupportedKind {
            component: "bad.v1.ThingState".to_string(),
            kind: 0,
        })
    );
}

#[test]
fn test_markup_domain_refuses_a_well_known_type_it_does_not_map() {
    assert_eq!(
        refusal("bad/v1/well_known.proto"),
        CodegenError::Proto(ProtoError::WellKnownType {
            message: "bad.v1.Poke".to_string(),
            field: "timeout".to_string(),
            type_name: "google.protobuf.Struct".to_string(),
        })
    );
}

#[test]
fn test_markup_domain_refuses_a_package_without_a_wire_path() {
    assert_eq!(
        markup_domain(&descriptors(&[SHOP]), &[SHOP], &[]),
        Err(CodegenError::Use(UseError::NoWirePath {
            package: "shop.v1".to_string(),
        }))
    );
}

/// Why: a Rust path that does not parse (`::shop-proto::v1`) was dropped
/// as though never given: a wire path was then refused as missing, and a
/// domain path silently replaced by `crate::domain`, the generated code
/// naming a module the caller never asked for. Every entry point taking
/// Rust paths refuses it, naming the package and the text it was given.
#[test]
fn test_every_entry_point_taking_rust_paths_refuses_one_that_does_not_parse() {
    use angzarr_codegen::{adapters_with, policies, register_with, scaffold_with};
    let set = descriptors(&[SHOP]);
    let bad: &[(&str, &str)] = &[("shop.v1", "::shop-proto::v1")];
    let refusals = [
        ("markup_domain", markup_domain(&set, &[SHOP], bad).err()),
        (
            "markup_domain_with",
            markup_domain_with(&set, &[SHOP], SHOP_WIRE, bad).err(),
        ),
        (
            "scaffold_with's wire",
            scaffold_with(&set, &[SHOP], bad, &[]).err(),
        ),
        (
            "scaffold_with's domain",
            scaffold_with(&set, &[SHOP], &[], bad).err(),
        ),
        (
            "adapters_with",
            adapters_with(&set, &[SHOP], &[], bad).err(),
        ),
        (
            "register_with",
            register_with(&set, &[SHOP], &[], "1.0.0", bad).err(),
        ),
        ("policies", policies(&set, &[SHOP], bad, &[], "1.0.0").err()),
    ];
    for (entry, refused) in refusals {
        let refused = refused.unwrap_or_else(|| panic!("{entry}: generated"));
        assert_eq!(
            refused.to_string(),
            "angzarr-codegen-unparsable-path package=shop.v1 path=::shop-proto::v1",
            "{entry}"
        );
    }
}

#[test]
fn test_markup_domain_refuses_a_file_not_in_the_set() {
    assert_eq!(
        markup_domain(&descriptors(&[SHOP]), &["shop/v1/absent.proto"], SHOP_WIRE),
        Err(CodegenError::Use(UseError::FileNotInSet {
            file: "shop/v1/absent.proto".to_string(),
        }))
    );
}

/// Why: a third party's error text (here the descriptor decoder's) is
/// carried verbatim under the platform's one arg for it, `ext_err_txt`,
/// so a catalog renders every such text alike and none is mistaken for
/// angzarr's own words.
#[test]
fn test_markup_domain_refuses_bytes_that_are_not_a_descriptor_set() {
    let error = markup_domain(&[0xff, 0xff], &[SHOP], SHOP_WIRE).unwrap_err();
    assert!(
        matches!(error, CodegenError::Proto(ProtoError::Descriptors { .. })),
        "{error:?}"
    );
    let names: Vec<&str> = error.args().into_iter().map(|(name, _)| name).collect();
    assert_eq!(names, ["ext_err_txt"]);
}

/// Diagnostics, one of each.
type Samples = Vec<Box<dyn coded_diagnostic::Diagnostic>>;

/// The samples refused under a spec key (decision 14.157), and the rest,
/// under this crate's codes.
fn keyed_and_own() -> (Samples, Samples) {
    angzarr_codegen::diagnostic_samples()
        .into_iter()
        .partition(|d| angzarr_proto::reason_key_args(d.code()).is_some())
}

#[test]
fn test_every_error_has_a_catalog_message_with_its_args() {
    let (keyed, own) = keyed_and_own();
    let problems =
        coded_diagnostic::catalog::check(angzarr_codegen::EN_US.0, angzarr_codegen::EN_US.1, &own);
    assert!(problems.is_empty(), "{problems:#?}");
    // Fluent's own parser and formatter agree: every message formats with
    // exactly its error's args, a spec key's the spec's catalog's.
    let fluent =
        presentation::Catalog::en_us(&[angzarr_codegen::EN_US, angzarr_proto::REASONS_EN_US])
            .expect("the catalogs load");
    for sample in keyed.iter().chain(&own) {
        fluent
            .render(&**sample)
            .unwrap_or_else(|e| panic!("{}: {e:?}", sample.code()));
    }
}

/// Why: decision 14.157 refuses each generation failure the protos
/// declare, and each `angzarr lint app` lint a host refuses at start, under
/// its spec key, its args exactly the key's in the key's order, never a
/// code of this crate's: one key for the condition wherever it is found.
#[test]
fn test_a_spec_keyed_refusal_gives_exactly_its_keys_args() {
    let (keyed, _) = keyed_and_own();
    assert!(!keyed.is_empty(), "the generator's refusals are keyed");
    for sample in &keyed {
        let declared = angzarr_proto::reason_key_args(sample.code()).unwrap();
        let given: Vec<&str> = sample.args().iter().map(|(name, _)| *name).collect();
        assert_eq!(given, declared, "{}", sample.code());
    }
}

#[test]
fn test_every_catalog_message_is_the_code_of_a_sample() {
    let mut messages: Vec<&str> = angzarr_codegen::EN_US
        .1
        .lines()
        .filter_map(|line| line.split_once(" = ").map(|(id, _)| id))
        .collect();
    messages.sort_unstable();
    let (_, own) = keyed_and_own();
    let mut codes: Vec<&str> = own.iter().map(|d| d.code()).collect();
    codes.sort_unstable();
    assert_eq!(codes, messages);
}

/// Every error displays as its code and args, never English (decision
/// 14.37), and core's catalog check agrees with the catalog: the English is
/// rendered where it is shown (angzarr-build's build script, the CLI).
#[test]
fn test_every_error_displays_as_its_code_and_args() {
    let (krate, ftl) = angzarr_codegen::EN_US;
    let (_, own) = keyed_and_own();
    let problems = coded_diagnostic::catalog::check(krate, ftl, &own);
    assert_eq!(problems, Vec::new());
}

/// A policy's interface is in its target's layer, beside the outputs it
/// names, even when the policy is declared in a package with no domain
/// types of its own (item S).
#[test]
fn test_a_policys_interface_is_its_targets_layers() {
    const FILES: &[&str] = &["split/v1/depot.proto", "split/policy/v1/route.proto"];
    let layers = markup_domain(&descriptors(FILES), FILES, &[("split.v1", "crate::wire")])
        .expect("one layer, the depot's");
    assert_eq!(layers.len(), 1);
    assert!(
        layers[0].source.contains("pub trait RoutePolicy: Sized +"),
        "{}",
        layers[0].source
    );
}

/// The runtime types a layer re-exports for the handlers it serves, by the
/// name each `pub use` gives them.
fn handler_reexports(source: &str) -> Vec<String> {
    let file = syn::parse_file(source).expect("generated source parses");
    let mut names = Vec::new();
    for item in &file.items {
        if let syn::Item::Use(u) = item {
            collect_use_names(&u.tree, &mut names);
        }
    }
    names
}

fn collect_use_names(tree: &syn::UseTree, names: &mut Vec<String>) {
    match tree {
        syn::UseTree::Path(p) => collect_use_names(&p.tree, names),
        syn::UseTree::Name(n) => names.push(n.ident.to_string()),
        syn::UseTree::Group(g) => g.items.iter().for_each(|t| collect_use_names(t, names)),
        _ => {}
    }
}

/// A package holding only types another package's component reaches has
/// no handler to serve: its layer re-exports none of the handlers'
/// contexts, so a consumer denying `unused_imports` builds it, while the
/// component's own layer keeps every one.
#[test]
fn test_a_types_only_layer_reexports_no_handler_context() {
    const FILES: &[&str] = &["foreign/enum/v1/enum.proto", "foreign/other/v1/other.proto"];
    let layers = markup_domain_with(
        &descriptors(FILES),
        FILES,
        &[
            ("foreign.enum.v1", "crate::wire::holder"),
            ("foreign.other.v1", "crate::wire::other"),
        ],
        &[
            ("foreign.enum.v1", "crate::holder"),
            ("foreign.other.v1", "crate::other"),
        ],
    )
    .unwrap();
    let layer = |package: &str| {
        let found = layers
            .iter()
            .find(|g| g.package == package)
            .unwrap_or_else(|| panic!("no layer {package}: {layers:#?}"));
        handler_reexports(&found.source)
    };
    const HANDLERS: [&str; 7] = [
        "Context",
        "PolicyContext",
        "CommandContext",
        "Refused",
        "ProjectionContext",
        "Report",
        "RetryableStatus",
    ];
    let types_only = layer("foreign.other.v1");
    for name in HANDLERS {
        assert!(
            !types_only.contains(&name.to_string()),
            "{name}: {types_only:?}"
        );
    }
    let holder = layer("foreign.enum.v1");
    for name in HANDLERS {
        assert!(holder.contains(&name.to_string()), "{name}: {holder:?}");
    }
}

/// Each aggregate's `<Component>Event` is a `markup::EventSource`, its
/// aggregate and the full names of its events, as its adapter's is: what a
/// policy's adapter names as its source, so a policy generated in another crate
/// reads its source through the source's domain layer alone, never its adapters
/// (decision 14.153).
#[test]
fn test_each_aggregates_event_choice_is_its_event_source() {
    let file = buyin();
    for (ty, aggregate, event) in [
        ("WalletEvent", "wallet", "buyin.v1.Deposited"),
        ("TableEvent", "table", "buyin.v1.Seated"),
        ("BuyInEvent", "buyin", "buyin.v1.BuyInStarted"),
    ] {
        let source = file
            .items
            .iter()
            .find_map(|i| match i {
                syn::Item::Impl(imp)
                    if text(&imp.self_ty) == ty
                        && imp
                            .trait_
                            .as_ref()
                            .is_some_and(|(t, _)| text(t).ends_with("markup::EventSource")) =>
                {
                    Some(text(imp))
                }
                _ => None,
            })
            .unwrap_or_else(|| panic!("{ty} is no EventSource"));
        assert!(
            source.contains(&format!("constAGGREGATE:&'staticstr=\"{aggregate}\";")),
            "{source}"
        );
        assert!(source.contains(&format!("\"{event}\"")), "{source}");
    }
}
