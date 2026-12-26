//! The client written for each aggregate (`rust/client.rs`): what it is made of,
//! and the names that its functions and types take. That it compiles, and what it
//! does, are angzarr-build-surface-app's tests; which refusals its answer has is
//! C-1047's.

use crate::common;

use angzarr_codegen::{CodegenError, ProtoError, markup_domain_with};
use common::*;

const TOYS: &str = "toys/v1/toys.proto";
const ALARMS: &str = "alarms/v1/alarms.proto";

/// A fact of another package, that any aggregate may take.
const ALARM: &str = r#"
syntax = "proto3";
package alarms.v1;
import "io/angzarr/v1/options.proto";

message Ring {
  option (io.angzarr.v1.fact) = {};
  oneof how {
    string loud = 1;
    bool softly = 2;
  }
}
"#;

/// The toys, their event holding a message named `held`.
fn toys(held: &str) -> String {
    format!(
        r#"
syntax = "proto3";
package toys.v1;
import "io/angzarr/v1/options.proto";
import "alarms/v1/alarms.proto";

message Shelf {{
  option (io.angzarr.v1.component) = {{
    component_name: "shelf"
    aggregate: {{aggregate: "shelf"}}
  }};
  message Takes {{
    New new = 1;
    alarms.v1.Ring ring = 2;
  }}
}}

message Clerk {{
  option (io.angzarr.v1.component) = {{
    component_name: "clerk"
    policy: {{}}
  }};
  message Follows {{
    Stocked stocked = 1;
  }}
  message Sends {{
    New new = 1;
  }}
}}

message New {{
  option (io.angzarr.v1.command) = {{}};
  message Emits {{
    Stocked stocked = 1;
  }}
  message Refuses {{
    Full full = 1;
  }}
  string call = 1;
  string self = 2;
  bool send = 3;
}}
message Stocked {{
  {held} held = 1;
}}
message Full {{}}
message {held} {{}}
"#
    )
}

/// The layer of the toys, a message in it named `held`.
fn layer(held: &str) -> Result<String, CodegenError> {
    let toys = toys(held);
    let set = descriptors_of(&[(TOYS, &toys), (ALARMS, ALARM)], &[TOYS, ALARMS]);
    let wire = [("toys.v1", "crate::wire"), ("alarms.v1", "crate::rung")];
    let domain = [("toys.v1", "crate::domain"), ("alarms.v1", "crate::alarms")];
    let layers = markup_domain_with(&set, &[TOYS, ALARMS], &wire, &domain)?;
    let toys = layers.into_iter().find(|layer| layer.package == "toys.v1");
    Ok(toys.expect("the toys").source)
}

/// Why: a field or a message may be named as a function that a call or a client
/// has of its own. Both are reached, the author's with `_` after it, and the
/// names that are no Rust identifier as everywhere else.
#[test]
fn test_a_name_that_the_client_has_itself_has_an_underscore() {
    let source = layer("Toy").expect("generates");
    let flat = squash(&source);
    for wanted in [
        "pub fn new(calls:",
        "pub fn new_(&self, root: ShelfRoot) -> NewCall",
        "pub fn call(mut self, value: impl Into<String>) -> Self",
        "pub fn self_(mut self, value: impl Into<String>) -> Self",
        "pub fn send_(mut self, value: bool) -> Self",
        "pub async fn send(self,",
        "NewCall { call_: self.0.call().to(root),",
    ] {
        assert!(flat.contains(&squash(wanted)), "{wanted}:\n{source}");
    }
}

/// Why: several aggregates may take one fact of another package, each by its own
/// client, so its call is named by both; and its types are its own layer's.
#[test]
fn test_a_fact_of_another_package_is_each_aggregates_own_call() {
    let source = layer("Toy").expect("generates");
    let flat = squash(&source);
    for wanted in [
        "pub fn ring(&self, root: ShelfRoot) -> ShelfRingCall",
        "pub fn how(mut self, value: crate::alarms::RingHow) -> Self",
        "id: &str, limit: ::std::time::Duration)",
        "Result<::angzarr_embedded::Accepted<ShelfEvent>, ::angzarr_embedded::KernelError>",
    ] {
        assert!(flat.contains(&squash(wanted)), "{wanted}:\n{source}");
    }
}

/// Why: only what takes messages is called.
#[test]
fn test_no_other_component_has_a_client() {
    let source = layer("Toy").expect("generates");
    assert_eq!(source.matches("::markup::Client);").count(), 1, "{source}");
    assert!(!source.contains("ClerkClient"), "{source}");
}

/// Why: a message of the client's own names would be a second item of one name,
/// and the author would be shown generated code that does not compile.
#[test]
fn test_a_message_named_as_a_type_of_the_client_is_refused() {
    for name in ["ShelfClient", "NewCall", "NewAnswer", "ShelfRingCall"] {
        let taken = layer(name).expect_err(name);
        let CodegenError::Proto(ProtoError::InterfaceName {
            message,
            name: named,
            component,
        }) = taken
        else {
            panic!("{name}: {taken}")
        };
        assert_eq!(
            (message, named),
            (format!("toys.v1.{name}"), name.to_string())
        );
        assert_eq!(component, "toys.v1.Shelf");
    }
    layer("ShelfRingAnswer").expect("a fact answers with no choice");
}
