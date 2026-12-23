//! Binds angzarr-project's handler-contract tier
//! (features/handler-contract/handling.feature; the spec is the source, read
//! from the `angzarr-project` package) to the Rust core: the order aggregate, the
//! fulfillment process manager (an event handler with its own state,
//! decision 14.118) and the order-fulfillment policy, built by hand over the
//! tier's orders.v1 fixture messages, on the component contract's messages
//! (decision 14.118).

mod common;

use angzarr_router::aggregate::{Emit, FactEmit, NotIdempotent};
use angzarr_router::cpb;
use angzarr_router::cpb::CommandHandlerService;
use angzarr_router::error::{Code, CodedError, HandlerError, RetryableStatus};
use angzarr_router::pb;
use angzarr_router::policy::{self, PolicyDispatch};
use angzarr_router::router::RouterBuilder;
use angzarr_router::Deadline;
use angzarr_router_conformance as conf;
use cucumber::writer::Stats as _;
use cucumber::{given, then, when, World};
use futures::FutureExt as _;
use prost::Message;
use std::sync::{Arc, Mutex};

/// The business process's registered component.
struct Registered(angzarr_router::router::Router);

impl std::fmt::Debug for Registered {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Registered(Router)")
    }
}

/// How the order-fulfillment policy's one refusal callback answers.
#[derive(Debug, Clone, Default)]
enum Callback {
    /// No callback: a policy written by hand without one.
    #[default]
    None,
    /// A StockShort is translated into the "order" fact RecordStockUnavailable;
    /// every other refusal answers a Bug (C-0971, C-0854).
    StockShortToRecordStockUnavailable,
}

/// The step C-0853's helper checks, recording OrderNoteAdded of its note.
#[derive(Debug, Clone, Copy)]
enum StepUnderCheck {
    /// Records its note only while no such note is in the state.
    OnlyWhileAbsent,
    /// Records its note whenever it runs.
    Always,
}

#[derive(Debug, Default, World)]
struct HandlingWorld {
    rules_version: String,
    pm_rules_version: String,
    behaviour: conf::OrderBehaviour,
    seen: conf::OrderSink,
    /// What a continuation step saw (C-0849).
    step_seen: conf::OrderSink,
    snapshot: Option<pb::Snapshot>,
    /// The pages of a delivery after its snapshot (C-0688).
    delivery_pages: Vec<pb::EventPage>,
    /// The answer to a Handle or a Record, as one shape.
    result: Option<Result<Answer, CodedError>>,
    pm_result: Option<Result<cpb::RecordResponse, CodedError>>,
    pm_sends: Option<conf::Sends>,
    policy: Option<(String, String, String)>,
    /// What the policy's business code answers each OrderPlaced with.
    policy_outputs: Vec<cpb::Output>,
    react_result: Option<Result<cpb::ReactResponse, CodedError>>,
    callback: Callback,
    /// The refused commands and refusals the callback was called with.
    translated: Arc<
        Mutex<
            Vec<(
                angzarr_router::angzarr_proto::Any,
                angzarr_router::angzarr_proto::Any,
            )>,
        >,
    >,
    translate_result: Option<Result<cpb::HandleRefusalResponse, CodedError>>,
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
    step_under_check: Option<StepUnderCheck>,
    /// The note the step under check records.
    step_note: String,
    /// Whether the step under check is a fact's (C-0878), not a command's.
    step_is_fact: bool,
    step_check: Option<Result<(), NotIdempotent>>,
}

/// A Handle or a Record answer, as one shape: its accepted arm (events and
/// state), its refused arm (a Handle's only; decision 14.124) and the rules
/// version it reports.
#[derive(Debug, Clone, PartialEq)]
struct Answer {
    accepted: Option<cpb::Accepted>,
    refused: Option<angzarr_router::angzarr_proto::Any>,
    rules_version: String,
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
            rules_version: answer.rules_version,
        }
    }
}

impl From<cpb::RecordResponse> for Answer {
    fn from(answer: cpb::RecordResponse) -> Self {
        Answer {
            accepted: answer.accepted,
            refused: None,
            rules_version: answer.rules_version,
        }
    }
}

/// An input to the order aggregate: a command for Handle or a fact for
/// Record (two verbs, decision 14.121).
#[derive(Debug, Clone)]
enum Input {
    Command(cpb::HandleRequest),
    Fact(cpb::RecordRequest),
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
            Input::Command(req) => req
                .command
                .as_mut()
                .and_then(|b| b.page.as_mut())
                .and_then(|p| p.payload.as_mut()),
            Input::Fact(req) => req
                .fact
                .as_mut()
                .and_then(|b| b.page.as_mut())
                .and_then(|p| p.payload.as_mut()),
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
                rules_version: self.rules_version.clone(),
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
        if let Some(translated) = &self.translate_result {
            return translated
                .as_ref()
                .expect_err("expected HandleRefusal to fail");
        }
        self.refusal()
    }

    fn answer(&self) -> &Answer {
        if let Some(text) = &self.escaped {
            panic!("the handler's panic escaped the router: {text:?}");
        }
        self.result
            .as_ref()
            .expect("an input was handled")
            .as_ref()
            .expect("expected an OK answer")
    }

    fn accepted(&self) -> &cpb::Accepted {
        self.answer()
            .accepted
            .as_ref()
            .expect("expected the input accepted")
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

/// The type name and decoded string field 1 of an orders.v1 payload.
fn order_payload(any: &angzarr_router::angzarr_proto::Any) -> (String, String) {
    let name = angzarr_router::type_name_from_url(&any.type_url).to_string();
    // Every orders.v1 event the scenarios name carries its text in field 1.
    let text = conf::orders::v1::ItemAdded::decode(any.value.clone())
        .map(|m| m.item)
        .unwrap_or_default();
    (name, text)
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
    w.rules_version = version;
}

#[given(regex = r#"^a "fulfillment" process manager built as version "([^"]*)"$"#)]
async fn fulfillment(w: &mut HandlingWorld, version: String) {
    w.pm_rules_version = version;
}

async fn pm_react(w: &mut HandlingWorld, sends: conf::Sends, sequences: &[u64]) {
    w.pm_sends = Some(sends);
    let pm = conf::fulfillment_pm(&w.pm_rules_version, sends);
    w.pm_result = Some(
        CommandHandlerService::record(&pm, &conf::order_placed_delivery(sequences), Deadline::NONE)
            .await,
    );
}

#[when("the process manager handles an OrderPlaced event")]
async fn pm_handles(w: &mut HandlingWorld) {
    pm_react(w, conf::Sends::Nothing, &[0]).await;
}

#[given(
    regex = r#"^a "fulfillment" process manager whose business code answers an OrderPlaced event with a FulfillmentStarted event and a ReserveStock command$"#
)]
async fn pm_sending(w: &mut HandlingWorld) {
    w.pm_sends = Some(conf::Sends::ReserveStock);
}

#[when(
    regex = r#"^the process manager records OrderPlaced of order "order-1" at sequence (\d+), over its state with no prior events$"#
)]
async fn pm_handed(w: &mut HandlingWorld, sequence: u64) {
    let sends = w.pm_sends.unwrap_or(conf::Sends::Nothing);
    pm_react(w, sends, &[sequence]).await;
}

fn pm_answer(w: &HandlingWorld) -> &cpb::RecordResponse {
    w.pm_result
        .as_ref()
        .expect("the PM handled")
        .as_ref()
        .expect("the PM answered")
}

/// The process manager's accepted answer: Record has no other (decision
/// 14.168).
fn pm_accepted(w: &HandlingWorld) -> &cpb::Accepted {
    pm_answer(w).accepted.as_ref().expect("the PM accepted")
}

#[then(regex = r#"^the answer reports rules version "([^"]*)"$"#)]
async fn reports(w: &mut HandlingWorld, version: String) {
    let reported = match (&w.result, &w.pm_result) {
        (_, Some(_)) => pm_answer(w).rules_version.clone(),
        (Some(_), None) => w.answer().rules_version.clone(),
        (None, None) => panic!("nothing was handled"),
    };
    assert_eq!(reported, version);
}

#[then("the answer's state has FulfillmentStarted folded in")]
async fn pm_state(w: &mut HandlingWorld) {
    assert_eq!(pm_accepted(w).state, Some(conf::fulfillment_state(1)));
}

#[then("the answer is accepted, and its events are one FulfillmentStarted payload")]
async fn pm_events(w: &mut HandlingWorld) {
    let answered: Vec<&str> = (pm_accepted(w).events.iter())
        .map(|event| angzarr_router::type_name_from_url(&event.type_url))
        .collect();
    assert_eq!(answered, ["orders.v1.FulfillmentStarted"]);
}

#[then(
    regex = r"^the answer's one output is a ReserveStock in the command arm naming sequence (\d+) as its cause$"
)]
async fn pm_output(w: &mut HandlingWorld, cause: u64) {
    let outputs = &pm_accepted(w).outputs;
    assert_eq!(outputs.len(), 1, "one output");
    assert!(matches!(
        &outputs[0].body,
        Some(cpb::output::Body::Command(any)) if any.type_url == "/orders.v1.ReserveStock"
    ));
    assert_eq!(outputs[0].cause, Some(pb::Sequence::at(cause)));
}

#[given(
    regex = r#"^a delivered snapshot of the order state recorded under rules version "([^"]*)"$"#
)]
async fn delivered_snapshot(w: &mut HandlingWorld, version: String) {
    w.snapshot = Some(conf::order_snapshot(&["fig"], &version));
}

#[when(regex = r#"^AddItem "([^"]*)" is handled over that snapshot$"#)]
async fn over_snapshot(w: &mut HandlingWorld, item: String) {
    let snapshot = w.snapshot.clone();
    w.dispatch(Input::Command(conf::order_command(
        "AddItem",
        &item,
        &[],
        snapshot,
    )))
    .await;
}

#[then("business code decides on the snapshot's state")]
async fn decided_on_snapshot(w: &mut HandlingWorld) {
    assert_eq!(w.observed().items, vec!["fig".to_string()]);
}

#[then("the command is accepted")]
async fn command_accepted(w: &mut HandlingWorld) {
    w.accepted();
}

// --- registration (C-0580) ----------------------------------------------------

#[given(r#"the "order" business binary has its "order" aggregate registered"#)]
async fn order_registered(w: &mut HandlingWorld) {
    // The descriptor angzarr-cli generates for it (decision 14.42).
    let descriptor = pb::ComponentDescriptor {
        name: "order".to_string(),
        rules_version: w.rules_version.clone(),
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
    regex = r#"^an? (aggregate|policy|process manager|projector) component "([^"]*)" is registered in the same business process$"#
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
        "process manager" => builder.process_manager(
            name.clone(),
            angzarr_router::process_manager::ProcessManagerDispatch::new(
                name.clone(),
                name,
                angzarr_router::rebuild::Rebuilder::new(|| ()),
            ),
        ),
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

// --- the state on every answer (C-0570; decisions 14.12, 14.14) ---------------

#[given("business code that never mentions snapshots")]
async fn never_mentions_snapshots(_w: &mut HandlingWorld) {}

#[when(regex = r#"^(.+) is (?:handled|recorded) over ItemAdded "([^"]*)"$"#)]
async fn delivery_over(w: &mut HandlingWorld, delivery: String, prior: String) {
    let history = [("ItemAdded".to_string(), prior)];
    let input = if delivery == "a command that business code answers with no events" {
        Input::Command(conf::order_command("Acknowledge", "", &history, None))
    } else if let Some(fact) = delivery.strip_prefix("a fact ") {
        let name = fact.split(' ').next().unwrap();
        Input::Fact(conf::order_fact(name, &quoted(fact)[0], &history))
    } else {
        let command = delivery.split(' ').next().unwrap().to_string();
        Input::Command(conf::order_command(
            &command,
            &quoted(&delivery)[0],
            &history,
            None,
        ))
    };
    w.dispatch(input).await;
}

/// The answer's state, read back.
fn answered_state(w: &HandlingWorld) -> (String, Vec<(String, u32)>, Vec<String>, String) {
    let state = w.accepted().state.as_ref().expect("the answer's state");
    conf::read_order_state(state)
}

#[then(regex = r#"^the answer carries the order state with (.+) as its state$"#)]
async fn answer_carries_state(w: &mut HandlingWorld, described: String) {
    if described == "both folded in" {
        // C-0848: ItemAdded "apple" and OrderNoteAdded "restock apple".
        let (_, items, _, notes) = answered_state(w);
        assert_eq!(items, vec![("apple".to_string(), 1)]);
        assert_eq!(notes, "restock apple");
        return;
    }
    // `items "pear" and "apple"`, `item "pear"`, `item "apple"`, or `item
    // "pear" and "apple" delivered` (the last quoted item delivered).
    let quoted = quoted(&described);
    let (items, delivered) = if described.ends_with("delivered") {
        quoted.split_at(quoted.len() - 1)
    } else {
        (quoted.as_slice(), &[][..])
    };
    let mut expected: Vec<(String, u32)> = items.iter().map(|i| (i.to_string(), 1)).collect();
    expected.sort();
    let (type_url, items, delivered_items, _) = answered_state(w);
    assert_eq!(
        (type_url, items, delivered_items),
        (
            "/orders.v1.OrderState".to_string(),
            expected,
            delivered.to_vec()
        )
    );
}

// --- inputs --------------------------------------------------------------------

#[when(regex = r#"^(\w+) "([^"]*)" is handled over no prior events$"#)]
async fn handled(w: &mut HandlingWorld, command: String, item: String) {
    w.dispatch(Input::Command(conf::order_command(
        &command,
        &item,
        &[],
        None,
    )))
    .await;
}

#[when(regex = r#"^a fact (\w+) "([^"]*)" is recorded over no prior events$"#)]
async fn fact_recorded(w: &mut HandlingWorld, fact: String, item: String) {
    w.dispatch(Input::Fact(conf::order_fact(&fact, &item, &[])))
        .await;
}

#[then("business code is not invoked")]
async fn not_invoked(w: &mut HandlingWorld) {
    assert!(w.seen.lock().unwrap().is_empty());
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
    if text.starts_with("refuses with the refusal object ItemOutOfStock") {
        let quoted = quoted(text);
        let on_hand = text.rsplit(' ').next().unwrap().parse().unwrap();
        return conf::AddItemFails::Refuses {
            item: quoted[0].clone(),
            on_hand,
        };
    }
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
    if text.starts_with("fails with an unclassified error") {
        let text = quoted(text).first().cloned().unwrap_or_default();
        return conf::AddItemFails::Errs { text };
    }
    if text.starts_with("panics with ") {
        return conf::AddItemFails::Panics {
            text: quoted(text)[0].clone(),
        };
    }
    panic!("no failure {text}")
}

#[given(regex = r#"^business code for AddItem (refuses with .*|fails with .*|panics with .*)$"#)]
async fn add_item_fails(w: &mut HandlingWorld, fails: String) {
    w.behaviour.fails = Some(failure(&fails));
}

#[given(regex = r#"^business code for the fact RecordItemDelivery (fails with .*)$"#)]
async fn fact_fails(w: &mut HandlingWorld, fails: String) {
    w.behaviour.fact = conf::FactReturns::Fails(failure(&fails));
}

// A fact's handler fails only with a Bug (decision 14.121): a refusal object
// reaches the answer only through the explicit `Bug::from_error`, which
// `fail_as_bug` applies to a refusal.
#[given(
    regex = r#"^business code for the fact RecordItemDelivery fails by passing the refusal object ItemOutOfStock with item "([^"]*)" and on_hand (\d+) through Bug::from_error$"#
)]
async fn fact_fails_through_from_error(w: &mut HandlingWorld, item: String, on_hand: u32) {
    w.behaviour.fact = conf::FactReturns::Fails(conf::AddItemFails::Refuses { item, on_hand });
}

#[then(regex = r"^the call fails with status (\w+) and reason (\w+)$")]
async fn call_fails(w: &mut HandlingWorld, status: String, reason: String) {
    let err = w.the_error();
    assert_eq!(err.key, reason, "the reason key ({err:?})");
    assert_eq!(grpc_name(err.code), status, "the gRPC status");
}

#[then("neither an accepted nor a refused answer is given")]
async fn no_answer(w: &mut HandlingWorld) {
    assert!(w.result.as_ref().expect("handled").is_err());
}

#[then("the answer is accepted")]
async fn answer_accepted(w: &mut HandlingWorld) {
    w.accepted();
}

#[then("the call does not fail")]
async fn call_does_not_fail(w: &mut HandlingWorld) {
    if let Some(reacted) = &w.react_result {
        assert!(reacted.is_ok(), "{reacted:?}");
        return;
    }
    w.answer();
}

#[then(
    regex = r#"^the answer is refused, carrying (?:the|that) ItemOutOfStock(?: with item "([^"]*)" and on_hand (\d+))?$"#
)]
async fn refused_out_of_stock(w: &mut HandlingWorld, item: String, on_hand: String) {
    // "that ItemOutOfStock" is the one the step refused with: "apple", 0.
    let (item, on_hand) = match item.is_empty() {
        true => ("apple".to_string(), 0),
        false => (item, on_hand.parse().expect("on_hand")),
    };
    let refusal = w.answer().refused.as_ref().expect("a refused answer");
    assert_eq!(refusal.type_url, "/orders.v1.ItemOutOfStock");
    assert_eq!(
        conf::orders::v1::ItemOutOfStock::decode(refusal.value.clone()).expect("ItemOutOfStock"),
        conf::orders::v1::ItemOutOfStock { item, on_hand }
    );
}

#[then(regex = r#"^the answer is refused, carrying the PriceMoved with item "([^"]*)"$"#)]
async fn refused_price_moved(w: &mut HandlingWorld, item: String) {
    let refusal = w.answer().refused.as_ref().expect("a refused answer");
    assert_eq!(refusal.type_url, "/orders.v1.PriceMoved");
    assert_eq!(
        conf::orders::v1::PriceMoved::decode(refusal.value.clone()).expect("PriceMoved"),
        conf::orders::v1::PriceMoved { item }
    );
}

#[then(regex = r#"^the answer's events are one ItemAdded "([^"]*)" payload$"#)]
async fn one_item_added(w: &mut HandlingWorld, item: String) {
    let answered: Vec<_> = w.accepted().events.iter().map(order_payload).collect();
    assert_eq!(answered, vec![("orders.v1.ItemAdded".to_string(), item)]);
}

#[then("the answer carries no cover, no sequence, no command id and no event metadata")]
async fn no_coordinator_fields(w: &mut HandlingWorld) {
    // An accepted answer is the events as payloads and the state, beside
    // the rules version, and nothing the coordinator stamps (decision
    // 14.78).
    let cpb::Accepted {
        events: _,
        state: _,
        outputs,
        causes,
    } = w.accepted();
    // An aggregate sends nothing and names no cause (decisions 14.168 and
    // 14.174).
    assert!(causes.is_empty());
    assert!(outputs.is_empty());
}

#[then("the answer carries no refusal_type and no status details")]
async fn no_refusal_parts(w: &mut HandlingWorld) {
    // A status carries its key and args only: no refusal object rides it
    // (decision 14.124).
    let err = w.the_error();
    assert!(!err.args.contains_key("refusal_type"), "{err:?}");
}

// --- typed refusals (decisions 14.82, 14.124) ----------------------------------

#[given(
    regex = r#"^business code refuses AddItem with the refusal object ItemOutOfStock with item "([^"]*)" and on_hand (\d+)$"#
)]
async fn refuses_out_of_stock(w: &mut HandlingWorld, item: String, on_hand: u32) {
    w.behaviour.fails = Some(conf::AddItemFails::Refuses { item, on_hand });
}

#[given("AddItem declares no refuses types")]
async fn no_refuses(_w: &mut HandlingWorld) {}

// A command whose refuses names nothing cannot refuse: the router has no
// untyped rejection, so business code's own key is a bug's cause.
#[given(
    regex = r#"^business code rejects AddItem with code (\w+) and arg (\w+) "([^"]*)", and logs "([^"]*)" for itself$"#
)]
async fn rejects_untyped(
    w: &mut HandlingWorld,
    code: String,
    name: String,
    value: String,
    logs: String,
) {
    w.behaviour.fails = Some(conf::AddItemFails::Bug {
        code,
        args: vec![(name, value)],
        logs,
    });
}

#[given("AddItem declares the refusal PriceMoved")]
async fn declares_price_moved(_w: &mut HandlingWorld) {}

#[given(
    regex = r#"^business code refuses AddItem with the refusal object PriceMoved with item "([^"]*)", and logs "([^"]*)" for itself$"#
)]
async fn refuses_price_moved(w: &mut HandlingWorld, item: String, logs: String) {
    w.behaviour.fails = Some(conf::AddItemFails::PriceMoved { item, logs });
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

fn items(n: u64) -> Vec<(String, String)> {
    (0..n)
        .map(|i| ("ItemAdded".to_string(), format!("item-{i}")))
        .collect()
}

async fn order_outcome(w: &HandlingWorld, input: Input) -> Result<(), CodedError> {
    answer_of(&w.order(), &input).await.map(|_| ())
}

#[when(regex = r"^the state fold fails on a persisted event at sequence (\d+)$")]
async fn fold_fails_persisted(w: &mut HandlingWorld, sequence: u64) {
    let mut history = items(sequence);
    history.push(("ItemAdded".to_string(), conf::ROTTEN_ITEM.to_string()));
    let outcome = order_outcome(
        w,
        Input::Command(conf::order_command("AddItem", "apple", &history, None)),
    )
    .await;
    condition(w, outcome);
}

#[when(regex = r"^the state fold fails on an event the command emitted at sequence (\d+)$")]
async fn fold_fails_emitted(w: &mut HandlingWorld, sequence: u64) {
    let history = items(sequence);
    let outcome = order_outcome(
        w,
        Input::Command(conf::order_command(
            "AddItem",
            conf::ROTTEN_ITEM,
            &history,
            None,
        )),
    )
    .await;
    condition(w, outcome);
}

fn with_payload_type(mut input: Input, type_url: &str) -> Input {
    input.payload().type_url = type_url.to_string();
    input
}

#[when(regex = r#"^a command of type "([^"]*)" arrives$"#)]
async fn command_of_type(w: &mut HandlingWorld, type_url: String) {
    let input = with_payload_type(
        Input::Command(conf::order_command("AddItem", "x", &[], None)),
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
            expected_sequence: None,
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
        instance: None,
        moved: None,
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
        .dispatch_react(&cpb::ReactRequest {
            events: Some(conf::order_placed_book(&[0])),
        })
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

// --- Emit (decision 14.104) ----------------------------------------------------

#[given(
    regex = r#"^business code for AddItem returns Emit of ItemAdded "([^"]*)", then a step that records OrderNoteAdded "([^"]*)" when an item's quantity reaches 1 and continues nowhere$"#
)]
async fn emit_restock(w: &mut HandlingWorld, item: String, note: String) {
    w.behaviour.emits = Some(item);
    w.behaviour.returns = conf::AddItemReturns::ThenRestockNote(note);
}

#[given(regex = r#"^business code for AddItem returns Emit of ItemAdded "([^"]*)", then a step$"#)]
async fn emit_observing(w: &mut HandlingWorld, item: String) {
    w.behaviour.emits = Some(item);
    w.behaviour.returns = conf::AddItemReturns::ThenObserve(w.step_seen.clone());
}

#[given(
    regex = r#"^business code for AddItem returns Emit of ItemAdded "([^"]*)", then a step that (refuses with .*|fails with .*)$"#
)]
async fn emit_failing(w: &mut HandlingWorld, item: String, fails: String) {
    w.behaviour.emits = Some(item);
    w.behaviour.returns = conf::AddItemReturns::ThenFails(failure(&fails));
}

#[given(
    regex = r#"^business code for AddItem returns Emit of ItemAdded "([^"]*)", then (\d+) steps, each recording one OrderNoteAdded and continuing to the next$"#
)]
async fn emit_chain(w: &mut HandlingWorld, item: String, steps: u32) {
    w.behaviour.emits = Some(item);
    w.behaviour.returns = conf::AddItemReturns::ThenChain(steps);
}

#[given(
    regex = r#"^business code for the fact RecordItemDelivery returns FactEmit of the fact's own event, then a step that records OrderNoteAdded "([^"]*)"$"#
)]
async fn fact_emit(w: &mut HandlingWorld, note: String) {
    w.behaviour.fact = conf::FactReturns::ThenDeliveredNote(note);
}

/// The answer's events, as `(type name, text)` pairs.
fn answered_events(w: &HandlingWorld) -> Vec<(String, String)> {
    w.accepted().events.iter().map(order_payload).collect()
}

#[then(
    regex = r#"^the answer's events are ItemAdded "([^"]*)" and OrderNoteAdded "([^"]*)", in that order$"#
)]
async fn item_then_note(w: &mut HandlingWorld, item: String, note: String) {
    assert_eq!(
        answered_events(w),
        vec![
            ("orders.v1.ItemAdded".to_string(), item),
            ("orders.v1.OrderNoteAdded".to_string(), note),
        ]
    );
}

#[then(regex = r#"^the step saw items (.+) in its state$"#)]
async fn step_saw(w: &mut HandlingWorld, list: String) {
    let mut expected = quoted(&list);
    expected.sort();
    let seen = w
        .step_seen
        .lock()
        .unwrap()
        .last()
        .cloned()
        .expect("the step ran");
    assert_eq!(seen.items, expected);
}

#[then("no events are answered")]
async fn no_events_answered(w: &mut HandlingWorld) {
    // A refused answer has no accepted arm, and a failed call no answer.
    let accepted = w
        .result
        .as_ref()
        .expect("handled")
        .as_ref()
        .ok()
        .and_then(|answer| answer.accepted.as_ref());
    assert_eq!(accepted, None, "no events are answered");
}

#[then(
    regex = r#"^the answer's events are the fact's own event and OrderNoteAdded "([^"]*)", in that order$"#
)]
async fn fact_then_note(w: &mut HandlingWorld, note: String) {
    assert_eq!(
        answered_events(w),
        vec![
            ("orders.v1.ItemDelivered".to_string(), "apple".to_string()),
            ("orders.v1.OrderNoteAdded".to_string(), note),
        ]
    );
}

#[then(
    regex = r#"^the answer's events are ItemAdded "([^"]*)" and (\d+) OrderNoteAdded events, in order$"#
)]
async fn item_then_notes(w: &mut HandlingWorld, item: String, n: u32) {
    let mut expected = vec![("orders.v1.ItemAdded".to_string(), item)];
    expected.extend((1..=n).map(|k| ("orders.v1.OrderNoteAdded".to_string(), format!("note {k}"))));
    assert_eq!(answered_events(w), expected);
}

#[then("the call is not refused")]
async fn not_refused(w: &mut HandlingWorld) {
    w.accepted();
}

#[given(
    regex = r#"^a step that records OrderNoteAdded "([^"]*)" (only while no such note is in the state|whenever it runs)$"#
)]
async fn step_under_check(w: &mut HandlingWorld, note: String, when: String) {
    w.step_is_fact = false;
    w.step_note = note;
    w.step_under_check = Some(match when.as_str() {
        "whenever it runs" => StepUnderCheck::Always,
        _ => StepUnderCheck::OnlyWhileAbsent,
    });
}

#[given(
    regex = r#"^a fact step that records OrderNoteAdded "([^"]*)" (only while no such note is in the state|whenever it runs)$"#
)]
async fn fact_step_under_check(w: &mut HandlingWorld, note: String, when: String) {
    step_under_check(w, note, when).await;
    w.step_is_fact = true;
}

#[when("the client library's fact step-idempotence test helper runs it")]
async fn fact_helper_runs(w: &mut HandlingWorld) {
    let state = conf::orders::v1::OrderState {
        items: [("apple".to_string(), 1)].into(),
        ..Default::default()
    };
    let ctx = angzarr_router::context::CommandContext::default();
    let order = w.order();
    let wanted = w.step_note.clone();
    w.step_check = Some(match w.step_under_check.expect("a step") {
        StepUnderCheck::OnlyWhileAbsent => {
            order.check_fact_step_idempotent(&state, &ctx, |state, _ctx| {
                if state.notes == wanted {
                    return Ok(FactEmit::none());
                }
                Ok(FactEmit::of([conf::note(&wanted)]))
            })
        }
        StepUnderCheck::Always => order.check_fact_step_idempotent(&state, &ctx, |_state, _ctx| {
            Ok(FactEmit::of([conf::note(&wanted)]))
        }),
    });
}

#[when("the client library's step-idempotence test helper runs it")]
async fn helper_runs(w: &mut HandlingWorld) {
    let state = conf::orders::v1::OrderState {
        items: [("apple".to_string(), 1)].into(),
        ..Default::default()
    };
    let ctx = angzarr_router::context::CommandContext::default();
    let order = w.order();
    let wanted = w.step_note.clone();
    let restock = conf::restock_step("apple".to_string(), wanted.clone());
    w.step_check = Some(match w.step_under_check.expect("a step") {
        StepUnderCheck::OnlyWhileAbsent => order.check_step_idempotent(&state, &ctx, restock),
        StepUnderCheck::Always => order.check_step_idempotent(&state, &ctx, |_state, _ctx| {
            Ok(Emit::of([conf::note(&wanted)]))
        }),
    });
}

#[then(regex = r"^the helper (passes|fails, naming the events the second run emitted)$")]
async fn helper_verdict(w: &mut HandlingWorld, verdict: String) {
    let check = w.step_check.as_ref().expect("the helper ran");
    match verdict.as_str() {
        "passes" => assert_eq!(check, &Ok(())),
        _ => assert_eq!(
            check,
            &Err(NotIdempotent::EmittedAgain(vec![conf::note(&w.step_note)]))
        ),
    }
}

// --- folding what it is given (C-0688; decision 14.40) -------------------------

#[given(
    regex = r#"^a delivered snapshot at sequence (\d+) of the order state with item "([^"]*)"$"#
)]
async fn snapshot_at(w: &mut HandlingWorld, sequence: u64, item: String) {
    let mut snapshot = conf::order_snapshot(&[&item], "1.0.0");
    snapshot.sequence = Some(pb::Sequence::at(sequence));
    w.snapshot = Some(snapshot);
}

#[given(regex = r"^the delivery's pages are (.+)$")]
async fn delivery_pages(w: &mut HandlingWorld, list: String) {
    // `ItemAdded "plum" at sequence 5 and ItemAdded "fig" at sequence 6`.
    w.delivery_pages = list
        .split(" and ")
        .map(|part| {
            let item = quoted(part)[0].clone();
            let sequence = part.rsplit(' ').next().unwrap().parse().unwrap();
            conf::event_page(
                sequence,
                conf::any_of(&conf::orders::v1::ItemAdded { item }),
            )
        })
        .collect();
}

#[when(regex = r#"^AddItem "([^"]*)" is handled over that delivery$"#)]
async fn over_delivery(w: &mut HandlingWorld, item: String) {
    let mut req = conf::order_command("AddItem", &item, &[], w.snapshot.clone());
    let history = req.history.as_mut().expect("a history");
    history.pages = w.delivery_pages.clone();
    history.next_sequence = conf::head(
        w.delivery_pages
            .last()
            .map_or(0, |p| p.plain_sequence() + 1),
    );
    w.dispatch(Input::Command(req)).await;
}

#[then(regex = r#"^business code saw items (.+) in its state$"#)]
async fn saw_items(w: &mut HandlingWorld, list: String) {
    let mut expected = quoted(&list);
    expected.sort();
    assert_eq!(w.observed().items, expected);
}

// --- policies: React and HandleRefusal (decisions 14.69, 14.89, 14.118) -----------

#[given(
    regex = r#"^an? "([^"]*)" policy translating "([^"]*)" events into "([^"]*)" inputs(?:, that declares a book per call)?$"#
)]
async fn policy_translating(w: &mut HandlingWorld, name: String, input: String, output: String) {
    w.policy = Some((name, input, output));
}

fn reserve_stock(root: Option<pb::Uuid>) -> cpb::Output {
    policy::command(
        root,
        conf::any_of(&conf::orders::v1::ReserveStock {
            item: "apple".to_string(),
        }),
    )
}

fn stock_hold_requested() -> cpb::Output {
    policy::fact(
        Some(conf::uuid_of("inv-7")),
        conf::any_of(&conf::orders::v1::RecordStockHoldRequest {
            item: "apple".to_string(),
        }),
    )
}

#[given("its business code answers each OrderPlaced event with one ReserveStock command")]
async fn answers_reserve_stock(w: &mut HandlingWorld) {
    w.policy_outputs = vec![reserve_stock(Some(conf::uuid_of("inv-7")))];
}

#[given(
    "its business code answers an OrderPlaced event with a ReserveStock command that names no root"
)]
async fn answers_rootless(w: &mut HandlingWorld) {
    w.policy_outputs = vec![reserve_stock(None)];
}

#[given(
    "its business code answers an OrderPlaced event with a ReserveStock command and then a RecordStockHoldRequest fact"
)]
async fn answers_command_then_fact(w: &mut HandlingWorld) {
    w.policy_outputs = vec![
        reserve_stock(Some(conf::uuid_of("inv-7"))),
        stock_hold_requested(),
    ];
}

async fn react(w: &mut HandlingWorld, trigger: pb::EventBook) {
    let (name, input, _) = w.policy.clone().expect("a policy");
    let outputs = w.policy_outputs.clone();
    let policy =
        PolicyDispatch::new(name).on_event(&input, "orders.v1.OrderPlaced", move |_e, _c| {
            Ok(outputs.clone())
        });
    let router = RouterBuilder::new()
        .policy(policy)
        .build()
        .expect("one policy");
    w.react_result = Some(
        router
            .dispatch_react(&cpb::ReactRequest {
                events: Some(trigger),
            })
            .await,
    );
}

#[when(
    regex = r#"^React is handed a book of order "order-1" holding OrderPlaced at sequences (\d+) and (\d+)$"#
)]
async fn react_at(w: &mut HandlingWorld, first: u64, second: u64) {
    react(w, conf::order_placed_book(&[first, second])).await;
}

/// The sequence of "that OrderPlaced event": the one book React is handed.
const THAT_EVENT: u64 = 1;

#[when("React is handed a book holding only that OrderPlaced event")]
async fn react_that(w: &mut HandlingWorld) {
    react(w, conf::order_placed_book(&[THAT_EVENT])).await;
}

fn reacted(w: &HandlingWorld) -> &[cpb::Output] {
    &w.react_result
        .as_ref()
        .expect("the policy reacted")
        .as_ref()
        .expect("the policy answered")
        .outputs
}

/// `outputs` as the router answers them for the event at `cause`.
fn caused(outputs: Vec<cpb::Output>, cause: u64) -> Vec<cpb::Output> {
    outputs
        .into_iter()
        .map(|output| cpb::Output {
            cause: Some(pb::Sequence::at(cause)),
            ..output
        })
        .collect()
}

#[then("the answer holds two ReserveStock outputs in the command arm")]
async fn two_reserve_outputs(w: &mut HandlingWorld) {
    let outputs = reacted(w);
    assert_eq!(outputs.len(), 2);
    for output in outputs {
        assert!(matches!(
            &output.body,
            Some(cpb::output::Body::Command(any)) if any.type_url == "/orders.v1.ReserveStock"
        ));
    }
}

#[then(regex = r"^the first names sequence (\d+) as its cause and the second sequence (\d+)$")]
async fn causes_in_order(w: &mut HandlingWorld, first: u64, second: u64) {
    let causes: Vec<_> = reacted(w).iter().map(|output| output.cause).collect();
    assert_eq!(
        causes,
        vec![
            Some(pb::Sequence::at(first)),
            Some(pb::Sequence::at(second))
        ]
    );
}

#[then(
    "the answer's one output carries that ReserveStock in the command arm, with no root, naming that event as its cause"
)]
async fn rootless_output(w: &mut HandlingWorld) {
    assert_eq!(reacted(w), caused(vec![reserve_stock(None)], THAT_EVENT));
}

#[then("the output carries no aggregate, no edition, no command id and no correlation")]
async fn output_carries_nothing_else(w: &mut HandlingWorld) {
    // An Output is a Cover, a payload in its arm, its cause and a
    // command's expected sequence (decisions 14.78, 14.179 and 14.196);
    // the router leaves all of the Cover but its root to the coordinator.
    let cpb::Output {
        cover,
        body: _,
        cause: _,
        expected_sequence,
    } = &reacted(w)[0];
    assert_eq!(cover, &Some(pb::Cover::default()));
    assert_eq!(expected_sequence, &None);
}

#[then(
    "the answer's outputs are the ReserveStock in the command arm and then the RecordStockHoldRequest in the fact arm, unchanged"
)]
async fn command_then_fact(w: &mut HandlingWorld) {
    assert_eq!(
        reacted(w),
        caused(
            vec![
                reserve_stock(Some(conf::uuid_of("inv-7"))),
                stock_hold_requested()
            ],
            THAT_EVENT
        )
    );
}

#[given(
    regex = r#"^an "([^"]*)" policy whose sends lists the "order" fact RecordStockUnavailable, and whose refusal callback answers a ReserveStock refused StockShort with that fact for the trigger's root$"#
)]
async fn callback_translates(w: &mut HandlingWorld, name: String) {
    w.policy = Some((name, "order".to_string(), "inventory".to_string()));
    w.callback = Callback::StockShortToRecordStockUnavailable;
}

#[given(
    regex = r#"^an "([^"]*)" policy whose refusal callback answers a Bug for every refusal but StockShort$"#
)]
async fn callback_bugs(w: &mut HandlingWorld, name: String) {
    w.policy = Some((name, "order".to_string(), "inventory".to_string()));
    w.callback = Callback::StockShortToRecordStockUnavailable;
}

async fn handle_refusal(w: &mut HandlingWorld, typed: angzarr_router::angzarr_proto::Any) {
    let (name, _, _) = w.policy.clone().expect("a policy");
    let translated = w.translated.clone();
    let policy = match w.callback {
        Callback::None => PolicyDispatch::new(name),
        Callback::StockShortToRecordStockUnavailable => {
            PolicyDispatch::new(name).on_refused(move |command, refusal, ctx| {
                translated
                    .lock()
                    .unwrap()
                    .push((command.clone(), refusal.clone()));
                if angzarr_router::type_name_from_url(&refusal.type_url) != "orders.v1.StockShort" {
                    // Every other arm answers a Bug (decision 14.89).
                    return Err(CodedError::bug("UNHANDLED_REFUSAL", []).into());
                }
                let short = conf::orders::v1::StockShort::decode(refusal.value.clone())
                    .map_err(|e| HandlerError::Other(e.to_string()))?;
                let root = ctx.trigger.cover.and_then(|cover| cover.root.clone());
                let unavailable =
                    conf::any_of(&conf::orders::v1::RecordStockUnavailable { item: short.item });
                Ok(vec![policy::fact(root, unavailable)])
            })
        }
    };
    let router = RouterBuilder::new()
        .policy(policy)
        .build()
        .expect("one policy");
    w.translate_result = Some(
        router
            .dispatch_handle_refusal(&handle_refusal_request(typed))
            .await,
    );
}

#[when(
    regex = r#"^HandleRefusal is handed the refusal StockShort with item "([^"]*)" and on_hand (\d+) of a ReserveStock it sent$"#
)]
async fn translate_stock_short(w: &mut HandlingWorld, item: String, on_hand: u32) {
    handle_refusal(w, stock_short(&item, on_hand)).await;
}

#[when("HandleRefusal is handed a refusal of another type of a ReserveStock it sent")]
async fn translate_other(w: &mut HandlingWorld) {
    handle_refusal(
        w,
        conf::any_of(&conf::orders::v1::ItemOutOfStock {
            item: "apple".to_string(),
            on_hand: 0,
        }),
    )
    .await;
}

#[then("the callback is called with that ReserveStock and that StockShort")]
async fn callback_called(w: &mut HandlingWorld) {
    let translated = w.translated.lock().unwrap();
    assert_eq!(translated.len(), 1, "called once");
    let (command, refusal) = &translated[0];
    let sent = sent_reserve_stock().page.and_then(|page| page.payload);
    assert_eq!(Some(command), sent.as_ref());
    assert_eq!(refusal, &stock_short("apple", 0));
}

#[then(
    "the answer's outputs are the RecordStockUnavailable in the fact arm, with the trigger's root and the trigger as its cause"
)]
async fn answer_is_stock_unavailable(w: &mut HandlingWorld) {
    let answer = w
        .translate_result
        .as_ref()
        .expect("translated")
        .as_ref()
        .expect("answered");
    let trigger = conf::order_placed_book(&[3]);
    let root = trigger.cover.and_then(|cover| cover.root);
    let unavailable = conf::any_of(&conf::orders::v1::RecordStockUnavailable {
        item: "apple".to_string(),
    });
    assert_eq!(
        answer.outputs,
        caused(vec![policy::fact(root, unavailable)], 3)
    );
}

#[then("the answer sets no cover, no provenance and no identity")]
async fn answer_sets_nothing_else(w: &mut HandlingWorld) {
    // HandleRefusalResponse is outputs, each a Cover naming a root, a
    // payload and a cause (decision 14.140), and a reactor's state, which a
    // policy has none of: no provenance or identity.
    let answer = w
        .translate_result
        .as_ref()
        .expect("translated")
        .as_ref()
        .expect("answered");
    assert_eq!(answer.state, None);
    for output in &answer.outputs {
        let cover = output.cover.as_ref().expect("a cover naming the root");
        let root = cover.root.clone();
        assert_eq!(
            cover,
            &pb::Cover {
                root,
                ..pb::Cover::default()
            }
        );
    }
}

#[then("no output is answered")]
async fn no_fact(w: &mut HandlingWorld) {
    assert!(w.translate_result.as_ref().expect("translated").is_err());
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
        Some(expected),
        "CommandContext.recorded_at is the delivery's HandleRequest.recorded_at"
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
            said,
            "business code read what the delivery said, not a clock"
        );
    }
}

/// The scenarios this harness does not run, each with why.
const HELD_OUT: &[(&str, &str)] = &[(
    "C-1509",
    "the router dispatches no reactor: a host implements `ReactorService` \
     itself and is handed the request as it came. The router's own dispatch \
     of a moved target is a process manager's \
     (`angzarr_router::process_manager`'s tests)",
)];

#[tokio::main]
async fn main() {
    for (id, why) in HELD_OUT {
        println!("handling: {id} is not run: {why}");
    }
    let tier = HandlingWorld::cucumber()
        .fail_on_skipped()
        .filter_run(common::tier("handling.feature"), |_, _, scenario| {
            !HELD_OUT
                .iter()
                .any(|(id, _)| scenario.tags.iter().any(|tag| tag == id))
        })
        .await;
    common::exit(tier.execution_has_failed());
}
