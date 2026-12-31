//! Binds angzarr-project's handler-contract tier
//! (features/handler-contract/handling.feature; the spec is the source, read
//! from the `angzarr-project` package) to the Rust core: the order aggregate
//! and the order-fulfillment policy, built by hand over the tier's orders.v1
//! fixture messages, on the component contract's messages (decision 14.118).

mod common;

use angzarr_router::angzarr_proto::time::WireTime;
use angzarr_router::cpb;
use angzarr_router::cpb::CommandHandlerService;
use angzarr_router::error::{Code, CodedError, RetryableStatus};
use angzarr_router::pb;
use angzarr_router::policy::PolicyDispatch;
use angzarr_router::router::RouterBuilder;
use angzarr_router::Deadline;
use angzarr_router_conformance as conf;
use cucumber::writer::Stats as _;
use cucumber::{given, then, when, World};
use futures::FutureExt as _;

/// The business process's registered component.
struct Registered(angzarr_router::router::Router);

impl std::fmt::Debug for Registered {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Registered(Router)")
    }
}

#[derive(Debug, Default, World)]
struct HandlingWorld {
    program_version: String,
    behaviour: conf::OrderBehaviour,
    seen: conf::OrderSink,
    /// The answer to a Handle or a Record, as one shape.
    result: Option<Result<Answer, CodedError>>,
    registered: Option<Registered>,
    second_refusal: Option<CodedError>,
    /// When the delivery says its input was accepted (C-0671).
    recorded_at: Option<prost_types::Timestamp>,
    /// The last input dispatched, as delivered.
    delivered: Option<Input>,
    /// A handler's panic that escaped the router, with its text.
    escaped: Option<String>,
    /// The answer to one of C-0670's conditions: `Ok` when it was not
    /// refused.
    outcome: Option<Result<(), CodedError>>,
}

/// A Handle or a Record answer, as one shape: its accepted arm (events and
/// state), its refused arm (a Handle's only; decision 14.124) and the program
/// version it reports.
#[derive(Debug, Clone, PartialEq)]
struct Answer {
    accepted: Option<cpb::Accepted>,
    refused: Option<angzarr_router::angzarr_proto::Any>,
    program_version: String,
}

impl From<cpb::HandleResponse> for Answer {
    fn from(answer: cpb::HandleResponse) -> Self {
        let (accepted, refused) = match answer.answer {
            Some(cpb::handle_response::Answer::Accepted(accepted)) => (Some(accepted), None),
            Some(cpb::handle_response::Answer::Refused(refusal)) => (None, Some(refusal)),
            None => (None, None),
        };
        Answer {
            accepted,
            refused,
            program_version: answer.program_version,
        }
    }
}

impl From<cpb::RecordResponse> for Answer {
    fn from(answer: cpb::RecordResponse) -> Self {
        Answer {
            accepted: answer.accepted,
            refused: None,
            program_version: answer.program_version,
        }
    }
}

/// An input to the order aggregate: a command for Handle or a fact for
/// Record (two verbs, decision 14.121).
#[derive(Debug, Clone)]
enum Input {
    Command(cpb::HandleCall),
    Fact(cpb::RecordCall),
}

impl Input {
    fn accepted_at(&mut self, at: Option<prost_types::Timestamp>) {
        match self {
            Input::Command(req) => req.recorded_at = at,
            Input::Fact(req) => req.recorded_at = at,
        }
    }

    /// The input's payload, to set its type or its bytes.
    fn payload(&mut self) -> &mut angzarr_router::angzarr_proto::Any {
        let payload = match self {
            Input::Command(req) => req.command.page.as_mut().and_then(|p| p.payload.as_mut()),
            Input::Fact(req) => req.fact.page.as_mut().and_then(|p| p.payload.as_mut()),
        };
        payload.expect("a payload")
    }
}

/// `input` answered by `order`, through the verb its kind takes.
async fn answer_of(
    order: &angzarr_router::aggregate::AggregateDispatch<conf::orders::v1::OrderState>,
    input: &Input,
) -> Result<Answer, CodedError> {
    match input {
        Input::Command(req) => CommandHandlerService::handle(order, req, Deadline::NONE)
            .await
            .map(Answer::from),
        Input::Fact(req) => CommandHandlerService::record(order, req, Deadline::NONE)
            .await
            .map(Answer::from),
    }
}

impl HandlingWorld {
    fn order(&self) -> angzarr_router::aggregate::AggregateDispatch<conf::orders::v1::OrderState> {
        conf::order_aggregate(
            conf::OrderBehaviour {
                program_version: self.program_version.clone(),
                ..self.behaviour.clone()
            },
            self.seen.clone(),
        )
    }

    /// Dispatches through the kernel-facing [`CommandHandlerService`], awaiting
    /// its answer.
    async fn dispatch(&mut self, mut input: Input) {
        if self.recorded_at.is_some() {
            input.accepted_at(self.recorded_at);
        }
        self.delivered = Some(input.clone());
        let order = self.order();
        // A handler's panic is the router's to answer (decision 14.37);
        // one that escapes is recorded, for the Then steps to fail on.
        let answer = std::panic::AssertUnwindSafe(answer_of(&order, &input))
            .catch_unwind()
            .await;
        match answer {
            Ok(answer) => self.result = Some(answer),
            Err(panic) => {
                self.escaped = Some(
                    panic
                        .downcast_ref::<String>()
                        .cloned()
                        .or_else(|| panic.downcast_ref::<&str>().map(|t| t.to_string()))
                        .unwrap_or_default(),
                )
            }
        }
    }

    /// The error the scenario's call failed with: one of C-0670's
    /// conditions, a HandleRefusal's, or the handled input's.
    fn the_error(&self) -> &CodedError {
        if let Some(outcome) = &self.outcome {
            return outcome
                .as_ref()
                .expect_err("expected the condition refused, it was not");
        }
        self.refusal()
    }

    fn refusal(&self) -> &CodedError {
        if let Some(text) = &self.escaped {
            panic!(
                "the handler's panic escaped the router instead of being answered \
                 ANGZARR_REASON_UNHANDLED_HANDLER_ERROR with cause \
                 ANGZARR_REASON_HANDLER_PANICKED: {text:?}"
            );
        }
        self.result
            .as_ref()
            .expect("an input was handled")
            .as_ref()
            .expect_err("expected a refusal")
    }

    fn observed(&self) -> conf::OrderObserved {
        self.seen
            .lock()
            .unwrap()
            .last()
            .cloned()
            .expect("business code ran")
    }
}

/// The quoted strings of `text`, in order.
fn quoted(text: &str) -> Vec<String> {
    text.split('"')
        .skip(1)
        .step_by(2)
        .map(str::to_string)
        .collect()
}

/// The spec's name of `code` (`FAILED_PRECONDITION`): `google.rpc.Code`'s.
fn grpc_name(code: Code) -> &'static str {
    Code::try_from(code as i32)
        .expect("every router status is a google.rpc.Code")
        .as_str_name()
}

/// `name "value"` and bare `name` (present, any value) pairs of
/// `sequence "3" and state_type_url`.
fn expected_metadata(text: &str) -> Vec<(String, Option<String>)> {
    text.split(" and ")
        .map(|part| {
            let part = part.trim();
            match part.split_once(' ') {
                Some((name, value)) => (
                    name.to_string(),
                    Some(value.trim().trim_matches('"').to_string()),
                ),
                None => (part.to_string(), None),
            }
        })
        .collect()
}

// --- the version -------------------------------------------------------------

#[given(regex = r#"^an "order" business binary built as version "([^"]*)"$"#)]
async fn order_binary(w: &mut HandlingWorld, version: String) {
    w.program_version = version;
}

// --- registration (C-0580) ----------------------------------------------------

#[given(r#"the "order" business binary has its "order" aggregate registered"#)]
async fn order_registered(w: &mut HandlingWorld) {
    // The descriptor angzarr-cli generates for it (decision 14.42).
    let descriptor = pb::ComponentDescriptor {
        name: "order".to_string(),
        program_version: w.program_version.clone(),
        kind: Some(pb::component_descriptor::Kind::Aggregate(
            pb::AggregateDescriptor {
                aggregate: "order".to_string(),
                state: Some(pb::StateDescriptor {
                    type_name: "orders.v1.OrderState".to_string(),
                }),
                ..Default::default()
            },
        )),
    };
    w.registered = Some(Registered(
        RouterBuilder::new()
            .aggregate("order", w.order())
            .descriptor(descriptor)
            .build()
            .expect("the order aggregate"),
    ));
}

// The native builder takes a process's component at once: registering a
// second beside the order aggregate refuses the whole configuration, and the
// process keeps the one it has.
#[when(
    regex = r#"^an? (aggregate|policy|projector) component "([^"]*)" is registered in the same business process$"#
)]
async fn second_registered(w: &mut HandlingWorld, kind: String, name: String) {
    let builder = RouterBuilder::new().aggregate("order", w.order());
    let builder = match kind.as_str() {
        "aggregate" => builder.aggregate(
            name.clone(),
            angzarr_router::aggregate::AggregateDispatch::new(
                name.clone(),
                name,
                angzarr_router::rebuild::Rebuilder::new(|| ()),
            ),
        ),
        "policy" => builder.policy(PolicyDispatch::new(name)),
        _ => builder.projector(
            name.clone(),
            angzarr_router::projector::ProjectorDispatch::new(name, || ()),
        ),
    };
    w.second_refusal = builder.build().err();
}

#[then(regex = r"^the registration is refused INTERNAL with reason (\w+)$")]
async fn registration_refused(w: &mut HandlingWorld, reason: String) {
    let err = w.second_refusal.as_ref().expect("refused");
    assert_eq!(err.key, reason);
    assert_eq!(err.code, Code::Internal);
}

async fn registered_and_refused(w: &mut HandlingWorld, registered: String, refused: String) {
    let err = match &w.second_refusal {
        Some(err) => err,
        None => w.the_error(),
    };
    assert_eq!(err.args.get("registered"), Some(&registered));
    assert_eq!(err.args.get("refused"), Some(&refused));
}

#[then(r#"the business process describes only the "order" aggregate"#)]
async fn describes_only_order(w: &mut HandlingWorld) {
    let described = w
        .registered
        .as_ref()
        .expect("registered")
        .0
        .component_descriptor()
        .expect("its description");
    assert_eq!(described.name, "order");
    assert!(matches!(
        described.kind,
        Some(pb::component_descriptor::Kind::Aggregate(_))
    ));
}

// --- inputs --------------------------------------------------------------------

#[when(regex = r#"^(\w+) "([^"]*)" is handled over no prior events$"#)]
async fn handled(w: &mut HandlingWorld, command: String, item: String) {
    w.dispatch(Input::Command(conf::order_command(&command, &item, &[])))
        .await;
}

#[when(regex = r#"^a fact (\w+) "([^"]*)" is recorded over no prior events$"#)]
async fn fact_recorded(w: &mut HandlingWorld, fact: String, item: String) {
    w.dispatch(Input::Fact(conf::order_fact(&fact, &item, &[])))
        .await;
}

// --- answers: a business answer is OK, a status no business answer (14.124) ---

/// A failure as a scenario names it, after "business code for X ".
fn failure(text: &str) -> conf::AddItemFails {
    let args = |text: &str| -> Vec<(String, String)> {
        let quoted = quoted(text);
        let name = text
            .split(" and arg ")
            .nth(1)
            .and_then(|rest| rest.split(' ').next())
            .expect("an arg name");
        vec![(name.to_string(), quoted[0].clone())]
    };
    let code = |text: &str| -> String {
        text.split("code ")
            .nth(1)
            .and_then(|rest| rest.split([' ', ',']).next())
            .expect("a code")
            .to_string()
    };
    if let Some(rest) = text.strip_prefix("fails with a retryable bug under ") {
        let status = match rest.split(',').next().unwrap() {
            "UNAVAILABLE" => RetryableStatus::Unavailable,
            "DEADLINE_EXCEEDED" => RetryableStatus::DeadlineExceeded,
            "RESOURCE_EXHAUSTED" => RetryableStatus::ResourceExhausted,
            other => panic!("no retryable status {other}"),
        };
        return conf::AddItemFails::BugRetryable {
            status,
            code: code(text),
            args: args(text),
            logs: String::new(),
        };
    }
    if text.starts_with("fails with code ") {
        return conf::AddItemFails::Bug {
            code: code(text),
            args: args(text),
            logs: String::new(),
        };
    }
    panic!("no failure {text}")
}

#[given(regex = r#"^business code for AddItem (fails with .*)$"#)]
async fn add_item_fails(w: &mut HandlingWorld, fails: String) {
    w.behaviour.fails = Some(failure(&fails));
}

#[then(
    regex = r"^(?:the command|it) is refused (\w+) with reason (\w+), which is also its status message$"
)]
async fn refused_with_reason(w: &mut HandlingWorld, status: String, reason: String) {
    let err = w.the_error();
    assert_eq!(err.key, reason, "the reason key ({err:?})");
    assert_eq!(grpc_name(err.code), status, "the gRPC status");
}

#[then(regex = r"^the refusal's error info carries (.+)$")]
async fn error_info_carries(w: &mut HandlingWorld, metadata: String) {
    if metadata.starts_with("registered ") {
        return registered_and_refused(
            w,
            quoted(&metadata)[0].clone(),
            quoted(&metadata)[1].clone(),
        )
        .await;
    }
    let err = w.the_error();
    // A trailing gloss ("..., the refusal's key") is the spec's prose.
    let metadata = metadata
        .split_once(", the ")
        .map_or(metadata.as_str(), |(m, _)| m);
    match metadata {
        "no other metadata" => assert!(
            err.args.is_empty(),
            "expected no metadata, got {:?}",
            err.args
        ),
        "no cause" => assert!(
            !err.args
                .keys()
                .any(|k| k == "cause" || k.starts_with("cause.")),
            "expected no cause, got {:?}",
            err.args
        ),
        _ if metadata.starts_with("no ") => {
            let name = metadata.trim_start_matches("no ");
            assert!(
                !err.args.contains_key(name),
                "expected no {name}, got {:?}",
                err.args
            );
        }
        _ => {
            for (name, value) in expected_metadata(metadata) {
                let carried = err.args.get(&name);
                match value {
                    Some(value) => assert_eq!(
                        carried,
                        Some(&value),
                        "error info {name} (all: {:?})",
                        err.args
                    ),
                    None => assert!(
                        carried.is_some_and(|v| !v.is_empty()),
                        "error info carries {name} (all: {:?})",
                        err.args
                    ),
                }
            }
        }
    }
}

#[then(regex = r#"^no part of the answer carries the text "([^"]*)"$"#)]
async fn no_text(w: &mut HandlingWorld, text: String) {
    let shown = match w.result.as_ref() {
        Some(Ok(answer)) => vec![("answer", format!("{answer:?}"))],
        _ => {
            let err = w.the_error();
            vec![
                ("status message", err.key.clone()),
                ("display", err.to_string()),
                ("error", format!("{err:?}")),
            ]
        }
    };
    for (part, shown) in shown {
        assert!(
            !shown.contains(&text),
            "the {part} carries {text:?}: {shown}"
        );
    }
}

// --- C-0670's conditions, each driven through the router's public API ----------

fn condition(w: &mut HandlingWorld, outcome: Result<(), CodedError>) {
    w.outcome = Some(outcome);
}

fn items(n: u64) -> Vec<String> {
    (0..n).map(|i| format!("item-{i}")).collect()
}

async fn order_outcome(w: &HandlingWorld, input: Input) -> Result<(), CodedError> {
    answer_of(&w.order(), &input).await.map(|_| ())
}

#[when(regex = r"^the state fold fails on a persisted event at sequence (\d+)$")]
async fn fold_fails_persisted(w: &mut HandlingWorld, sequence: u64) {
    let mut history = items(sequence);
    history.push(conf::ROTTEN_ITEM.to_string());
    let outcome = order_outcome(
        w,
        Input::Command(conf::order_command("AddItem", "apple", &history)),
    )
    .await;
    condition(w, outcome);
}

#[when(
    regex = r"^the state fold (fails|crashes) on an event the (command|fact) emitted at sequence (\d+)$"
)]
async fn fold_stops_emitted(w: &mut HandlingWorld, stops: String, kind: String, sequence: u64) {
    let history = items(sequence);
    let item = match stops.as_str() {
        "fails" => conf::ROTTEN_ITEM,
        _ => conf::EXPLOSIVE_ITEM,
    };
    let input = match kind.as_str() {
        "command" => Input::Command(conf::order_command("AddItem", item, &history)),
        _ => Input::Fact(conf::order_fact("RecordItemDelivery", item, &history)),
    };
    let outcome = order_outcome(w, input).await;
    condition(w, outcome);
}

fn with_payload_type(mut input: Input, type_url: &str) -> Input {
    input.payload().type_url = type_url.to_string();
    input
}

#[when(regex = r#"^a command of type "([^"]*)" arrives$"#)]
async fn command_of_type(w: &mut HandlingWorld, type_url: String) {
    let input = with_payload_type(
        Input::Command(conf::order_command("AddItem", "x", &[])),
        &type_url,
    );
    let outcome = order_outcome(w, input).await;
    condition(w, outcome);
}

#[when(regex = r#"^a fact of type "([^"]*)" arrives$"#)]
async fn fact_of_type(w: &mut HandlingWorld, type_url: String) {
    let input = with_payload_type(
        Input::Fact(conf::order_fact("RecordItemDelivery", "x", &[])),
        &type_url,
    );
    let outcome = order_outcome(w, input).await;
    condition(w, outcome);
}

#[when("a fact RecordItemDelivery arrives whose payload does not decode")]
async fn undecodable_fact(w: &mut HandlingWorld) {
    let mut input = Input::Fact(conf::order_fact("RecordItemDelivery", "x", &[]));
    input.payload().value = vec![0xff, 0xff, 0xff].into();
    let outcome = order_outcome(w, input).await;
    condition(w, outcome);
}

/// The ReserveStock the order-fulfillment policy sent: to the "inventory"
/// stream of "inv-7", produced by the OrderPlaced of "order" "order-1" at
/// sequence 3, as the coordinator stamped it.
fn sent_reserve_stock() -> pb::CommandBook {
    pb::CommandBook {
        cover: Some(conf::cover_of("inventory", "inv-7")),
        page: Some(pb::CommandPage {
            payload: Some(conf::any_of(&conf::orders::v1::ReserveStock {
                item: "apple".to_string(),
            })),
            provenance: Some(pb::command_page::Provenance::Produced(pb::Produced {
                causation: Some(pb::EventRef {
                    stream: Some(conf::cover_of("order", "order-1")),
                    sequence: Some(pb::Sequence::at(3)),
                }),
                component: "order-fulfillment".to_string(),
                depth: 1,
            })),
            command_id: Some(conf::uuid_of("reserve-1")),
            correlation_id: Some(conf::uuid_of("order-1")),
            serialization: None,
        }),
    }
}

/// HandleRefusal's request: the trigger book, the ReserveStock as sent, and the
/// typed refusal `refusal`.
fn handle_refusal_request(
    refusal: angzarr_router::angzarr_proto::Any,
) -> angzarr_router::pb::RefusedCommand {
    angzarr_router::pb::RefusedCommand {
        trigger: Some(conf::order_placed_book(&[3])),
        command: Some(sent_reserve_stock()),
        refusal: Some(refusal),
        serialization: None,
    }
}

fn stock_short(item: &str, on_hand: u32) -> angzarr_router::angzarr_proto::Any {
    conf::any_of(&conf::orders::v1::StockShort {
        item: item.to_string(),
        on_hand,
    })
}

#[when(
    "a policy written by hand with no refusal callback is given a refusal of a ReserveStock it sent"
)]
async fn no_refusal_callback(w: &mut HandlingWorld) {
    let router = RouterBuilder::new()
        .policy(PolicyDispatch::new("order-fulfillment"))
        .build()
        .expect("one policy");
    let outcome = router
        .dispatch_handle_refusal(&handle_refusal_request(stock_short("apple", 0)))
        .await
        .map(|_| ());
    condition(w, outcome);
}

#[when(r#"a policy is dispatched to the business process hosting the "order" aggregate"#)]
async fn policy_to_aggregate(w: &mut HandlingWorld) {
    let router = RouterBuilder::new()
        .aggregate("order", w.order())
        .build()
        .expect("the order aggregate");
    let outcome = router
        .dispatch_react(&conf::order_placed(0))
        .await
        .map(|_| ());
    condition(w, outcome);
}

#[when(r#"the router is built with the "order" aggregate and then a "payment" aggregate"#)]
async fn two_components(w: &mut HandlingWorld) {
    let outcome = RouterBuilder::new()
        .aggregate("order", w.order())
        .aggregate(
            "payment",
            angzarr_router::aggregate::AggregateDispatch::new(
                "payment",
                "payment",
                angzarr_router::rebuild::Rebuilder::new(|| ()),
            ),
        )
        .build()
        .map(|_| ());
    condition(w, outcome);
}

// --- recorded_at (C-0671; decision 14.37) ---------------------------------------

#[given(regex = r#"^the delivery says its input was accepted at "([^"]*)"$"#)]
async fn accepted_at(w: &mut HandlingWorld, at: String) {
    w.recorded_at = Some(at.parse().expect("an RFC 3339 timestamp"));
}

#[then(regex = r#"^business code read "([^"]*)" as when its input was accepted$"#)]
async fn read_accepted_at(w: &mut HandlingWorld, at: String) {
    let expected: prost_types::Timestamp = at.parse().expect("an RFC 3339 timestamp");
    assert_eq!(
        w.observed().recorded_at,
        Some(expected).and_then(|at| at.time()),
        "CommandContext.recorded_at is the delivery's HandleCall.recorded_at"
    );
}

/// When an input was accepted, as no clock reads it now: the first second
/// of 1970.
const NO_CLOCK_READS: prost_types::Timestamp = prost_types::Timestamp {
    seconds: 1,
    nanos: 0,
};

/// What business code reads as when its input was accepted is the
/// delivery's and nothing else (decision 14.37): the same input delivered
/// again saying another time, one no clock reads now, is read as that
/// time, and delivered saying none is read as none. A clock read anywhere
/// between the delivery and business code shows in one of the two.
#[then("business code read no clock of its own for it")]
async fn read_no_clock(w: &mut HandlingWorld) {
    let delivered = w.delivered.clone().expect("an input was delivered");
    for said in [Some(NO_CLOCK_READS), None] {
        let mut again = delivered.clone();
        again.accepted_at(said);
        let _ = answer_of(&w.order(), &again).await;
        assert_eq!(
            w.observed().recorded_at,
            said.and_then(|at| at.time()),
            "business code read what the delivery said, not a clock"
        );
    }
}

/// Held out: C-0580's row for a reactor. The router hosts none, so there is no
/// second component of that kind for it to refuse; angzarr-embedded runs a
/// reactor in the application's own process.
fn held_out(scenario: &cucumber::gherkin::Scenario) -> bool {
    let of_a_reactor = |step: &cucumber::gherkin::Step| step.value.starts_with("a reactor ");
    scenario.tags.iter().any(|tag| tag == "C-0580") && scenario.steps.iter().any(of_a_reactor)
}

#[tokio::main]
async fn main() {
    let tier = HandlingWorld::cucumber()
        .fail_on_skipped()
        .filter_run(common::tier("handling.feature"), |_, _, scenario| {
            !held_out(scenario)
        })
        .await;
    common::exit(tier.execution_has_failed());
}
