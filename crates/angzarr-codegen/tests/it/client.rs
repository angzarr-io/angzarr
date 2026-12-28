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

/// What the toys name so.
struct Toys<'a> {
    /// The message that the event holds.
    held: &'a str,
    /// A command that the shelf takes beside `Fill`.
    also: &'a str,
    /// The last field of `Fill`.
    field: &'a str,
}

const PLAIN: Toys = Toys {
    held: "Toy",
    also: "Dust",
    field: "bool sent = 3;",
};

fn toys(Toys { held, also, field }: &Toys) -> String {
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
    Fill fill = 1;
    alarms.v1.Ring ring = 2;
    {also} also = 3;
  }}
  message Ring {{
    message Emits {{
      Stocked stocked = 1;
    }}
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
    Fill fill = 1;
  }}
}}

message Fill {{
  option (io.angzarr.v1.command) = {{}};
  message Emits {{
    Stocked stocked = 1;
  }}
  message Refuses {{
    Full full = 1;
  }}
  string call = 1;
  string self = 2;
  {field}
}}
message {also} {{
  option (io.angzarr.v1.command) = {{}};
  message Emits {{
    Stocked stocked = 1;
  }}
}}
message Stocked {{
  {held} held = 1;
}}
message Full {{}}
message {held} {{}}
"#
    )
}

/// The layer of the toys, `declared` so.
fn layer(declared: &Toys) -> Result<String, CodegenError> {
    let toys = toys(declared);
    let set = descriptors_of(&[(TOYS, &toys), (ALARMS, ALARM)], &[TOYS, ALARMS]);
    let wire = [("toys.v1", "crate::wire"), ("alarms.v1", "crate::rung")];
    let domain = [("toys.v1", "crate::domain"), ("alarms.v1", "crate::alarms")];
    let layers = markup_domain_with(&set, &[TOYS, ALARMS], &wire, &domain)?;
    let toys = layers.into_iter().find(|layer| layer.package == "toys.v1");
    Ok(toys.expect("the toys").source)
}

/// Why (ruling 534): the builder holds the message's fields alone, so a field may
/// have the name of anything that is said about the sending; names that are no Rust
/// identifier are as everywhere else.
#[test]
fn test_a_field_is_named_as_its_author_named_it() {
    let field = "uint64 expected_sequence = 3; string correlation_id = 4; int64 wait_for = 5;";
    let source = layer(&Toys { field, ..PLAIN }).expect("generates");
    let flat = squash(&source);
    for wanted in [
        "pub fn new(calls:",
        "pub fn fill(&self, root: ShelfRoot) -> FillCall",
        "pub fn call(mut self, value: impl Into<String>) -> Self",
        "pub fn self_(mut self, value: impl Into<String>) -> Self",
        "pub fn expected_sequence(mut self, value: u64) -> Self",
        "pub fn correlation_id(mut self, value: impl Into<String>) -> Self",
        "pub fn wait_for(mut self, value: i64) -> Self",
        "pub async fn send(self,",
        "pub async fn send_with(self,",
        "FillCall { call_: self.0.call().to(root),",
    ] {
        assert!(flat.contains(&squash(wanted)), "{wanted}:\n{source}");
    }
}

/// Why (ruling 534): nothing is renamed silently. The author is told which field
/// or message of his to rename, and not shown generated code that does not compile.
#[test]
fn test_a_name_that_the_client_has_itself_is_refused() {
    let taken = |declared: &str, name: &str, item: &str| {
        Err(CodegenError::Proto(ProtoError::MemberTaken {
            declared: format!("toys.v1.{declared}"),
            name: name.to_string(),
            item: item.to_string(),
        }))
    };
    for (field, named, name) in [
        ("bool send = 3;", "send", "send"),
        ("bool send_with = 3;", "send_with", "send_with"),
        ("repeated string SendWith = 3;", "SendWith", "send_with"),
        ("oneof send { bool now = 3; }", "send", "send"),
    ] {
        let declared = Toys { field, ..PLAIN };
        let refused = taken(&format!("Fill.{named}"), name, "FillCall");
        assert_eq!(layer(&declared), refused, "{field}");
    }
    let new = Toys {
        also: "New",
        ..PLAIN
    };
    assert_eq!(layer(&new), taken("New", "new", "ShelfClient"));
}

/// Why: several aggregates may take one fact of another package, each by its own
/// client, so its call is named by both; and its types are its own layer's.
#[test]
fn test_a_fact_of_another_package_is_each_aggregates_own_call() {
    let source = layer(&PLAIN).expect("generates");
    let flat = squash(&source);
    for wanted in [
        "pub fn ring(&self, root: ShelfRoot) -> ShelfRingCall",
        "pub fn how(mut self, value: crate::alarms::RingHow) -> Self",
        "id: &str, limit: impl Into<::angzarr_embedded::TimeLimit>)",
        "options: ::angzarr_embedded::SendOptions<&str>)",
        "Result<::angzarr_embedded::Accepted<ShelfEvent>, ::angzarr_embedded::KernelError>",
    ] {
        assert!(flat.contains(&squash(wanted)), "{wanted}:\n{source}");
    }
}

/// Why: only what takes messages is called.
#[test]
fn test_no_other_component_has_a_client() {
    let source = layer(&PLAIN).expect("generates");
    assert_eq!(source.matches("::markup::Client);").count(), 1, "{source}");
    assert!(!source.contains("ClerkClient"), "{source}");
}

/// Why: a message of the client's own names would be a second item of one name,
/// and the author would be shown generated code that does not compile.
#[test]
fn test_a_message_named_as_a_type_of_the_client_is_refused() {
    for name in ["ShelfClient", "FillCall", "FillAnswer", "ShelfRingCall"] {
        let taken = layer(&Toys {
            held: name,
            ..PLAIN
        })
        .expect_err(name);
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
    let held = "ShelfRingAnswer";
    layer(&Toys { held, ..PLAIN }).expect("a fact answers with no choice");
}
