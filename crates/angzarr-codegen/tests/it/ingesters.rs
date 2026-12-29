//! An ingester's generated code: the interface that its author implements, its scaffold,
//! and what its declaration may not say (component-options.md; docs/design/ingesters.md
//! section 1). That it compiles and runs is angzarr-build-surface-app's
//! (`src/default_bank_feed.test.rs`, `tests/it/undeclared_send.rs`).

use angzarr_codegen::{
    CodegenError, MarkupError, ProtoError, adapters, descriptors, markup_domain, policies,
    register, scaffold, warnings,
};
use angzarr_proto::v1::ComponentDescriptor;
use angzarr_proto::v1::component_descriptor::Kind;
use prost::Message as _;

use crate::common::descriptors_of;

const FILE: &str = "settling/v1/settling.proto";
const WIRE: &[(&str, &str)] = &[("settling.v1", "crate::wire")];

/// A payment's aggregate and an ingester for it, `body` in the ingester's marker.
fn settling(body: &str) -> Vec<u8> {
    descriptors_of(&[(FILE, &source(body))], &[FILE])
}

fn source(body: &str) -> String {
    format!(
        r#"syntax = "proto3";
package settling.v1;
import "io/angzarr/v1/options.proto";
import "io/angzarr/v1/types.proto";

message Payment {{
  option (io.angzarr.v1.component) = {{
    component_name: "payment" aggregate: {{aggregate: "payment"}} }};
  message Takes {{
    ChargeCard charge_card = 1;
    RecordSettled record_settled = 2;
  }}
}}
message ChargeCard {{
  option (io.angzarr.v1.command) = {{}};
  message Emits {{ Settled settled = 1; }}
}}
message RecordSettled {{
  option (io.angzarr.v1.fact) = {{}};
  message Emits {{ Settled settled = 1; }}
  int64 cents = 1;
}}
message Settled {{ int64 cents = 1; }}

message PaymentsFeed {{
  option (io.angzarr.v1.component) = {{
    component_name: "payments-feed" ingester: {{}} }};
  {body}
}}
"#
    )
}

const SENDS: &str = "message Sends { RecordSettled record_settled = 1; }";

fn refused(body: &str) -> MarkupError {
    match markup_domain(&settling(body), &[FILE], WIRE) {
        Err(CodegenError::Markup(why)) => why,
        Err(other) => panic!("refused as {other:?}"),
        Ok(_) => panic!("it is generated"),
    }
}

/// Why: a scaffold asks its author for one function, handed what takes only the facts
/// that the proto lists; any more would be angzarr's work put on the author.
#[test]
fn an_ingesters_author_writes_its_drain_alone() {
    let files = scaffold(&settling(SENDS), &[FILE]).unwrap();
    let file = (files.iter()).find(|file| file.path == "default_payments_feed.rs");
    let source = &file.expect("its file").source;
    let written = "impl PaymentsFeed for DefaultPaymentsFeed {\n    \
                   async fn drain(&self, _feeds: Feeds<PaymentsFeedSends>) -> Result<(), IngestError> {\n        \
                   unwritten!(\"Read the source and hand in its facts, then delete this line.\");\n        \
                   Ok(())\n    }\n}\n";
    assert!(source.ends_with(written), "{source}");
}

/// Why: what is refused at hand-in, and what an operator reads of the ingester, is its
/// descriptor's; and an application must not be asked for a component that it would not
/// run.
#[test]
fn an_ingester_is_described_and_is_no_field_of_components() {
    let set = settling(SENDS);
    let all = descriptors(&set, &[FILE], "1.0.0").unwrap();
    let described = all.iter().find(|d| d.name == "payments-feed").unwrap();
    let descriptor = ComponentDescriptor::decode(described.encoded.as_slice()).unwrap();
    let Some(Kind::Ingester(declared)) = descriptor.kind else {
        panic!("no ingester: {descriptor:?}");
    };
    assert_eq!(declared.sends, ["settling.v1.RecordSettled"]);

    let registration = register(&set, &[FILE], &[], "1.0.0").unwrap();
    assert!(registration.contains("pub payment:"), "{registration}");
    assert!(!registration.contains("PaymentsFeed"), "{registration}");
    let adapters = adapters(&set, &[FILE], &[]).unwrap();
    assert!(adapters.contains("pub struct PaymentsFeed<"), "{adapters}");
}

/// Why (C-1301): what an outside system reports has happened. Its aggregate could refuse
/// a command, and nobody would be there to hear it; so could nobody hear that a delete
/// was refused.
#[test]
fn an_ingester_that_sends_a_command_or_a_delete_is_refused_by_name() {
    for (sent, name) in [
        ("ChargeCard", "settling.v1.ChargeCard"),
        (
            "io.angzarr.v1.DeleteStreamRequest",
            "io.angzarr.v1.DeleteStreamRequest",
        ),
    ] {
        let sends = format!("message Sends {{ RecordSettled a = 1; {sent} b = 2; }}");
        let why = MarkupError::SendsNotInput {
            component: "settling.v1.PaymentsFeed".to_string(),
            sends: name.to_string(),
        };
        assert_eq!(refused(&sends), why);
    }
}

/// Why: its source wakes an ingester, never an event. One that follows events is a
/// reactor, and its author is told so while they write it.
#[test]
fn an_ingester_that_follows_events_is_refused() {
    let why = MarkupError::Misplaced {
        message: "settling.v1.PaymentsFeed".to_string(),
        type_name: "settling.v1.PaymentsFeed.Follows".to_string(),
    };
    let body = format!("{SENDS} message Follows {{ Settled settled = 1; }}");
    assert_eq!(refused(&body), why);
}

/// Why (decision 14.153): an ingester may send to aggregates of several crates, so a
/// crate of its own generates it as one does a policy, over their layers.
#[test]
fn a_wiring_crate_generates_an_ingester() {
    let domain = [("settling.v1", "::settling::domain")];
    let layer = policies(&settling(SENDS), &[FILE], &domain, &[], "1.0.0").unwrap();
    let sends = "Sends<::settling::domain::RecordSettled>\nfor PaymentsFeedSends";
    assert!(layer.domain.contains(sends), "{}", layer.domain);
    assert!(layer.domain.contains("pub trait PaymentsFeed:"));
    assert!(layer.adapters.contains("::Ingester"), "{}", layer.adapters);
}

/// Why: a message called as what the layer names for an ingester would take its place
/// there, and the author would be shown a compiler's error in code that is not theirs.
/// Without an ingester the name is free.
#[test]
fn a_message_named_as_an_ingesters_fact_is_refused_beside_one() {
    let named = |name: &str| {
        let event = "message Settled { int64 cents = 1; }";
        let holding = format!("message Settled {{ {name} why = 1; }} message {name} {{}}");
        let source = source(SENDS).replace(event, &holding);
        let set = descriptors_of(&[(FILE, &source)], &[FILE]);
        markup_domain(&set, &[FILE], WIRE)
    };
    let taken = ProtoError::InterfaceName {
        message: "settling.v1.Fact".to_string(),
        name: "Fact".to_string(),
        component: "settling.v1.PaymentsFeed".to_string(),
    };
    assert_eq!(named("Fact"), Err(CodegenError::Proto(taken)));
    assert!(named("Verdict").is_ok(), "a reactor's alone");
}

/// Why: a warning that its author can do nothing about hides the next one.
#[test]
fn an_ingester_draws_no_warning() {
    let found = warnings(&settling(SENDS), &[FILE]).unwrap();
    assert!(!format!("{found:?}").contains("PaymentsFeed"), "{found:?}");
}
