//! An ingester's generated code: the client that its author's program calls, and what its
//! declaration may not say (component-options.md; docs/design/ingesters.md section 1).
//! That it compiles and runs is angzarr-build-surface-app's (`src/bank_feed.test.rs`,
//! `tests/it/undeclared_send.rs`).

use angzarr_codegen::{
    AppLint, CodegenError, MarkupError, ProtoError, adapters, descriptors, lint_app, markup_domain,
    policies, register, scaffold, warnings,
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

/// Why: angzarr calls nothing of an ingester, so a host refuses to launch one, at each
/// start; its author, who runs it himself, is told before.
#[test]
fn lint_app_flags_an_ingester_that_is_launched() {
    let set = settling(SENDS);
    let lints = |feed: &str| {
        let config = format!("schema_version: 7\ncomponents:\n  payment: {{}}\n{feed}");
        let found = lint_app("angzarr.yaml", &config, &set, &[FILE]).unwrap();
        found.lints
    };
    let launched = AppLint::IngesterLaunched {
        name: "payments-feed".to_string(),
    };
    assert_eq!(lints("  payments-feed: {launch: [./feed]}\n"), [launched]);
    assert_eq!(lints(""), []);
}

const SENDS: &str = "message Sends { RecordSettled record_settled = 1; }";

fn refused(body: &str) -> MarkupError {
    match markup_domain(&settling(body), &[FILE], WIRE) {
        Err(CodegenError::Markup(why)) => why,
        Err(other) => panic!("refused as {other:?}"),
        Ok(_) => panic!("it is generated"),
    }
}

/// The domain layer of `body`'s ingester and its payment.
fn layer(body: &str) -> String {
    let mut layers = markup_domain(&settling(body), &[FILE], WIRE).unwrap();
    layers.remove(0).source
}

/// Why (ruling 784): an ingester's author writes any program, so angzarr asks nothing of
/// it and starts no file for it: it gets a client, and calls that.
#[test]
fn an_ingesters_author_is_given_a_client_and_asked_for_nothing() {
    let files = scaffold(&settling(SENDS), &[FILE]).unwrap();
    let names: Vec<&str> = files.iter().map(|file| file.path.as_str()).collect();
    assert_eq!(names, ["default_payment.rs"]);
    let layer = layer(SENDS);
    assert!(layer.contains("pub struct PaymentsFeedClient("), "{layer}");
    assert!(!layer.contains("trait PaymentsFeed"), "{layer}");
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
    assert!(!adapters.contains("PaymentsFeed"), "{adapters}");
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
    let started =
        "root: ::settling::domain::PaymentRoot,\n    ) -> ::settling::domain::RecordSettledCall<";
    assert_eq!(layer.domain.matches(started).count(), 2, "{}", layer.domain);
    assert!(
        !layer.adapters.contains("PaymentsFeed"),
        "{}",
        layer.adapters
    );
}

/// Why: a message called as the client would take its place in the layer, and the author
/// would be shown a compiler's error in code that is not theirs.
#[test]
fn a_message_named_as_an_ingesters_client_is_refused() {
    for name in ["PaymentsFeedClient", "PaymentsFeedAt"] {
        let event = "message Settled { int64 cents = 1; }";
        let holding = format!("message Settled {{ {name} why = 1; }} message {name} {{}}");
        let source = source(SENDS).replace(event, &holding);
        let set = descriptors_of(&[(FILE, &source)], &[FILE]);
        let taken = ProtoError::InterfaceName {
            message: format!("settling.v1.{name}"),
            name: name.to_string(),
            component: "settling.v1.PaymentsFeed".to_string(),
        };
        let layer = markup_domain(&set, &[FILE], WIRE);
        assert_eq!(layer, Err(CodegenError::Proto(taken)));
    }
}

/// Why: a fact called as a function that the client has itself would be shown to its
/// author as an error in code that is not theirs.
#[test]
fn a_fact_named_as_a_function_of_the_client_is_refused() {
    let source = source(SENDS).replace("RecordSettled", "Feed");
    let set = descriptors_of(&[(FILE, &source)], &[FILE]);
    let taken = ProtoError::MemberTaken {
        declared: "settling.v1.Feed".to_string(),
        name: "feed".to_string(),
        item: "PaymentsFeedClient".to_string(),
    };
    let layer = markup_domain(&set, &[FILE], WIRE);
    assert_eq!(layer, Err(CodegenError::Proto(taken)));
}

/// Why (ruling 534): the client hands in a whole fact by functions of its own. One of their
/// name keeps its name, and only its builder is not there; the layer says so.
#[test]
fn a_fact_named_as_a_function_that_sends_is_handed_in_whole() {
    for (fact, function) in [
        ("Send", "send"),
        ("SendTo", "send_to"),
        ("SendToAny", "send_to_any"),
    ] {
        let source = source(SENDS).replace("RecordSettled", fact);
        let set = descriptors_of(&[(FILE, &source)], &[FILE]);
        let layer = markup_domain(&set, &[FILE], WIRE).unwrap().remove(0).source;
        let client = &layer[layer.find("impl PaymentsFeedClient {").unwrap()..];
        assert!(
            client.contains(&format!("pub async fn {function}<")),
            "{client}"
        );
        assert!(!client.contains(&format!("pub fn {function}(")), "{client}");
        let said = format!("`settling.v1.{fact}` has no `{function}` of its own");
        assert!(client.contains(&said), "{client}");
    }
}

/// Why (component-options.md section 7): a fact that any aggregate may take says nothing
/// of whose stream it is for, so its sender does, by a root; and its call is made where
/// it is declared, for no aggregate there has one.
#[test]
fn a_fact_that_any_aggregate_may_take_is_handed_in_to_the_one_whose_root_is_given() {
    let body = "message Sends { RecordNoted record_noted = 1; }";
    let noted = "message RecordNoted { option (io.angzarr.v1.fact) = {}; string note = 1; }";
    let source = format!("{}\n{noted}", source(body));
    let set = descriptors_of(&[(FILE, &source)], &[FILE]);
    let layer = markup_domain(&set, &[FILE], WIRE).unwrap().remove(0).source;
    assert!(
        layer.contains("pub struct RecordNotedCall<ToT> {"),
        "{layer}"
    );
    let started =
        "root: impl ::angzarr_embedded::markup::AggregateRoot,\n    ) -> RecordNotedCall<";
    assert_eq!(layer.matches(started).count(), 2, "{layer}");
}

/// Why (ruling 534): the last step of a call is `send`, so a call with a step of that name has
/// two functions `send`, and the layer does not compile. No aggregate here takes the fact and
/// refuses its field, so the fact is there, without a call, and the client says so.
#[test]
fn a_fact_for_any_aggregate_with_a_field_named_send_has_no_call() {
    let body = "message Sends { RecordNoted record_noted = 1; }";
    let noted = "message RecordNoted { option (io.angzarr.v1.fact) = {}; string send = 1; }";
    let source = format!("{}\n{noted}", source(body));
    let set = descriptors_of(&[(FILE, &source)], &[FILE]);
    let layer = markup_domain(&set, &[FILE], WIRE).unwrap().remove(0).source;
    assert!(!layer.contains("RecordNotedCall"), "{layer}");
    assert!(!layer.contains("pub fn record_noted("), "{layer}");
    let said = "`settling.v1.RecordNoted` has no `record_noted` of its own";
    assert!(layer.contains(said), "{layer}");
    assert!(layer.contains("pub async fn send_to_any<"), "{layer}");
}

/// Why: a warning that its author can do nothing about hides the next one.
#[test]
fn an_ingester_draws_no_warning() {
    let found = warnings(&settling(SENDS), &[FILE]).unwrap();
    assert!(!format!("{found:?}").contains("PaymentsFeed"), "{found:?}");
}
