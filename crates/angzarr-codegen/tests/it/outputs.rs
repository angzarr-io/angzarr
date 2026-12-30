//! The functions of `Outputs` that are written for each aggregate and each fact that any
//! aggregate may take (`rust/outputs.rs`): their names, and what is said of them. That they
//! compile, and what they do, are angzarr-build-surface-app's tests.

use crate::common;

use angzarr_codegen::markup_domain_with;
use common::*;

const SHOP: &str = "shop/v1/shop.proto";
const ALARMS: &str = "alarms/v1/alarms.proto";

/// Two facts that any aggregate may take, in a package with no aggregate.
const ALARM: &str = r#"
syntax = "proto3";
package alarms.v1;
import "io/angzarr/v1/options.proto";

message Ring {
  option (io.angzarr.v1.fact) = {};
  string note = 1;
}
message Delete {
  option (io.angzarr.v1.fact) = {};
}
"#;

/// A shelf that takes `Fill`, a ring and a command named `also`.
fn shop(also: &str) -> String {
    format!(
        r#"
syntax = "proto3";
package shop.v1;
import "io/angzarr/v1/options.proto";
import "alarms/v1/alarms.proto";

message Shelf {{
  option (io.angzarr.v1.component) = {{
    component_name: "shelf"
    aggregate: {{aggregate: "shelf"}}
  }};
  message Takes {{
    Fill fill = 1;
    alarms.v1.Ring ring = 2;
    {also} also = 3;
  }}
  message Ring {{
    message Emits {{
      Filled filled = 1;
    }}
  }}
}}
message Fill {{
  option (io.angzarr.v1.command) = {{}};
  message Emits {{
    Filled filled = 1;
  }}
  string shelf = 1 [(io.angzarr.v1.root) = true];
  int64 count = 2;
}}
message {also} {{
  option (io.angzarr.v1.command) = {{}};
  message Emits {{
    Filled filled = 1;
  }}
  int64 count = 1;
}}
message Filled {{}}
"#
    )
}

/// The layers of the shop, whose second command is named `also`, and of the alarms.
fn layers(also: &str) -> (String, String) {
    let set = descriptors_of(&[(SHOP, &shop(also)), (ALARMS, ALARM)], &[SHOP, ALARMS]);
    let wire = [("shop.v1", "crate::wire"), ("alarms.v1", "crate::rung")];
    let domain = [("shop.v1", "crate::domain"), ("alarms.v1", "crate::alarms")];
    let layers = markup_domain_with(&set, &[SHOP, ALARMS], &wire, &domain).expect("generates");
    let of = |package: &str| {
        let layer = layers.iter().find(|layer| layer.package == package);
        layer.expect(package).source.clone()
    };
    (of("shop.v1"), of("alarms.v1"))
}

/// What is said right before `item` in `layer`, without the marks of a comment.
fn said_of(layer: &str, item: &str) -> String {
    let at = layer.find(item).expect(item);
    let lines = layer[..at].trim_end().lines().rev();
    let lines = lines.take_while(|line| line.trim().starts_with(['/', '#']));
    let mut lines: Vec<&str> = lines.map(|line| line.trim()).collect();
    lines.reverse();
    lines.join("\n").replace("///", "")
}

/// The trait `name` of `layer`, without its line breaks.
fn declared<'a>(layer: &'a str, name: &str) -> &'a str {
    let at = layer.find(&format!("pub trait {name}<")).expect(name);
    let rest = &layer[at..];
    &rest[..rest.find("\n}").expect("its end")]
}

/// Why (rulings 786 and 787): one form for a message, whoever sends it. A policy finds it as
/// a function of the target aggregate, which asks for a root where a client is asked for one,
/// and only a policy whose `sends` lists the message has it.
#[test]
fn test_each_message_of_an_aggregate_is_a_function_of_the_outputs() {
    let (shop, _) = layers("Dust");
    let outputs = squash(declared(&shop, "ShelfOutputs"));
    for wanted in [
        "fn fill(self) -> FillCall<::angzarr_embedded::markup::Outputs<MarkerT>> where MarkerT: \
         ::angzarr_embedded::markup::Sends<Fill>;",
        "fn dust(self, root: ShelfRoot) -> \
         DustCall<(::angzarr_embedded::markup::Outputs<MarkerT>, ShelfRoot)> where MarkerT: \
         ::angzarr_embedded::markup::Sends<Dust>;",
    ] {
        assert!(outputs.contains(&squash(wanted)), "{wanted}:\n{shop}");
    }
}

/// Why (C-2146): a fact that any aggregate may take has one function, in the layer that
/// declares it, for its sender names the aggregate. A second one with each aggregate that
/// takes it would make every call of it ambiguous.
#[test]
fn test_a_fact_that_any_aggregate_may_take_is_one_function() {
    let (shop, alarms) = layers("Dust");
    let ring = squash(declared(&alarms, "RingOutputs"));
    let wanted = squash("fn ring<RootT>(self, root: RootT) -> RingCall<(");
    assert!(ring.contains(&wanted), "{alarms}");
    let outputs = squash(declared(&shop, "ShelfOutputs"));
    assert!(!outputs.contains("fnring"), "{shop}");
}

/// Why (787, and "allow the struct too"): what the author gives up is said where he reads it,
/// with the form that does not give it up.
#[test]
fn test_what_the_compiler_does_not_find_is_said_at_the_function() {
    let (shop, alarms) = layers("Dust");
    for (layer, of, whole) in [
        (&shop, "ShelfOutputs", "`send(Fill { .. })`"),
        (&shop, "ShelfOutputs", "`send_to(root, Dust { .. })`"),
        (&alarms, "RingOutputs", "`send_to_any(root, Ring { .. })`"),
    ] {
        let of = squash(declared(layer, of));
        assert!(of.contains(&squash(whole)), "{whole}:\n{layer}");
    }
    let said = squash("a test that compares the whole message");
    let ring = declared(&alarms, "RingOutputs").replace("///", "");
    assert!(squash(&ring).contains(&said), "{alarms}");
}

/// Why (787): the same, of a client's function: a caller who builds a message reads there, and
/// not on a page, that nobody finds a field that may be left out.
#[test]
fn test_what_the_compiler_does_not_find_is_said_at_the_clients_function() {
    let (shop, _) = layers("Dust");
    for (function, whole) in [
        ("pub fn fill(", "`send(Fill { .. }, id)`"),
        ("pub fn dust(", "`send_to(root, Dust { .. }, id)`"),
    ] {
        let said = squash(&said_of(&shop, function));
        for wanted in [whole, "is found by nobody"] {
            assert!(said.contains(&squash(wanted)), "{wanted}: {said}");
        }
    }
}

/// Why (ruling 534): a fact that any aggregate may take has its functions to itself, so
/// where it can have none there is nothing beside which to say so, but the fact. Else its
/// author looks for a builder that he read of, and finds no word of why there is none.
#[test]
fn test_a_fact_for_any_aggregate_that_has_no_builder_says_why() {
    let sends = ALARM.replace("string note", "string send");
    for (alarms, fact, why) in [
        (
            &sends,
            "Ring",
            "the last step of a builder is called `send`, as its field is",
        ),
        (
            &ALARM.to_string(),
            "Delete",
            "`Outputs` has a `delete` itself",
        ),
    ] {
        let set = descriptors_of(&[(ALARMS, alarms)], &[ALARMS]);
        let wire = [("alarms.v1", "crate::rung")];
        let layers = markup_domain_with(&set, &[ALARMS], &wire, &[]).expect("generates");
        let layer = &layers[0].source;
        assert!(!layer.contains(&format!("{fact}Outputs")), "{layer}");
        let said = squash(&said_of(layer, &format!("pub struct {fact} ")));
        let whole = format!("`send_to_any(root, {fact} {{ .. }})`");
        for wanted in [why, &whole] {
            assert!(said.contains(&squash(wanted)), "{wanted}: {said}");
        }
    }
}

/// Why (ruling 534): `Outputs` has functions of its own, which a message of such a name
/// would never be reached beside. No name is taken from its author for that: the message
/// is sent whole as ever, and only its builder for a policy is not there. A client has
/// functions that send a whole message too, and is dealt with alike. The layer says so by
/// name.
#[test]
fn test_a_message_named_as_a_function_of_the_outputs_has_no_builder_there() {
    for (message, function) in [
        ("Send", "send"),
        ("SendTo", "send_to"),
        ("SendToAny", "send_to_any"),
        ("Delete", "delete"),
        ("IsEmpty", "is_empty"),
        ("IntoOutputs", "into_outputs"),
    ] {
        let (shop, alarms) = layers(message);
        let outputs = declared(&shop, "ShelfOutputs");
        assert!(!outputs.contains(&format!("fn {function}(")), "{outputs}");
        assert!(outputs.contains("fn fill("), "{outputs}");
        let client = shop.contains(&format!("pub fn {function}(&self, root: ShelfRoot)"));
        let without = squash(&format!("`{message}` has no `{function}` of its own"));
        let without = squash(&shop.replace("///", "")).contains(&without);
        let is_the_clients = ["send", "send_to"].contains(&function);
        assert_eq!(
            (client, without),
            (!is_the_clients, is_the_clients),
            "{shop}"
        );
        let at = shop.find("pub trait ShelfOutputs<").unwrap();
        let head = &shop[..at];
        let head = &head[head.rfind("\n}").unwrap_or(0)..];
        let named = format!("`{message}` has no function here");
        assert!(
            squash(&head.replace("///", "")).contains(&squash(&named)),
            "{head}"
        );
        assert!(!alarms.contains("DeleteOutputs"), "{alarms}");
    }
}
