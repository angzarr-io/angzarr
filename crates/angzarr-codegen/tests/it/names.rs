//! A component's name in an application (decisions 14.50 and 14.87): its
//! one required `component_name`, no default, through `component_names`
//! (what the generator, the app config and hand-written code share).

use crate::common;

use angzarr_codegen::{
    CodegenError, ComponentName, MarkupError, NameKind, component_names, markup_domain,
};
use common::*;

#[test]
fn test_component_names_are_the_declared_names() {
    let names: Vec<(String, NameKind, String, String)> =
        component_names(&descriptors(COURIER), COURIER)
            .unwrap()
            .into_iter()
            .map(
                |ComponentName {
                     component,
                     kind,
                     name,
                     aggregate,
                 }| (component, kind, name, aggregate),
            )
            .collect();
    let at = |component: &str| {
        names
            .iter()
            .find(|n| n.0 == format!("courier.v1.{component}"))
            .unwrap_or_else(|| panic!("{component}: {names:?}"))
    };
    let s = |v: &str| v.to_string();
    assert_eq!(
        at("DepotAggregate"),
        &(
            s("courier.v1.DepotAggregate"),
            NameKind::Aggregate,
            s("depot"),
            s("depot")
        )
    );
    // The name is the declared one, not a formula of the kind and aggregates.
    assert_eq!(at("PickUpAggregate").2, "pick-up");
    assert_eq!(at("PickUpAggregate").1, NameKind::Aggregate);
    assert_eq!(at("DepotCarrierPolicy").2, "policy-depot-carrier");
    assert_eq!(at("DepotCarrierPolicy").3, "");
    assert_eq!(at("CarrierBoardProjector").2, "projector-carrier-board");
    assert_eq!(at("DepotBoardProjector").2, "projector-depot-board");
    assert_eq!(at("DepotBoardProjector").1, NameKind::Projector);
}

#[test]
fn test_generation_refuses_a_malformed_component_name() {
    const FILE: &str = "bad/v1/component_name.proto";
    assert_eq!(
        markup_domain(&descriptors(&[FILE]), &[FILE], &[("bad.v1", "crate::wire")])
            .expect_err("refused"),
        CodegenError::Markup(MarkupError::ComponentName {
            component: "bad.v1.Thing".to_string(),
            name: "Things_1".to_string(),
        })
    );
}

/// Generation refuses `file`'s declaration of `component` for its name.
fn refused_name(file: &str, component: &str, name: &str) {
    assert_eq!(
        markup_domain(&descriptors(&[file]), &[file], &[("bad.v1", "crate::wire")])
            .expect_err("refused"),
        CodegenError::Markup(MarkupError::ComponentName {
            component: component.to_string(),
            name: name.to_string(),
        })
    );
}

#[test]
fn test_a_component_declaring_no_name_is_refused_with_no_default() {
    refused_name("bad/v1/component_name_empty.proto", "bad.v1.Thing", "");
}

#[test]
fn test_a_name_is_lower_case_letters_digits_and_dashes_from_a_letter() {
    refused_name(
        "bad/v1/component_name_digit.proto",
        "bad.v1.Thing",
        "1-thing",
    );
    refused_name("bad/v1/component_name_case.proto", "bad.v1.Thing", "Thing");
    refused_name("bad/v1/component_name.proto", "bad.v1.Thing", "Things_1");
}

#[test]
fn test_a_name_of_letters_digits_and_dashes_is_the_name() {
    const FILE: &str = "bad/v1/component_name_ok.proto";
    let names = component_names(&descriptors(&[FILE]), &[FILE]).unwrap();
    assert_eq!(names.len(), 1);
    assert_eq!(names[0].name, "a1-b");
    assert_eq!(names[0].kind, NameKind::Aggregate);
}
