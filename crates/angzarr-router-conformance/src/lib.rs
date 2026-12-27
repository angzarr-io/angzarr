//! Conformance harness support: the generated fixture types, a descriptor pool
//! for parsing `.txtpb` fixtures, the tier's components built on the router
//! core (the CounterAggregate, OrderPolicy and CounterProjector of
//! fixture/FIXTURE.md; the order aggregate, the order-fulfillment policy of
//! handling.feature), and the "parse a skeleton, set the scenario's data"
//! helpers the step definitions call. The requests are the component contract's
//! (`io.angzarr.component.v1`, decision 14.118). The cucumber step defs live in
//! `tests/`.

use std::sync::{Arc, Mutex, OnceLock};

use angzarr_router::aggregate::{AggregateDispatch, Emit, FactEmit};
use angzarr_router::error::{BugExt, CodedError, HandlerError, RetryableStatus};
use angzarr_router::policy::{self, PolicyDispatch};
use angzarr_router::projector::ProjectorDispatch;
use angzarr_router::rebuild::Rebuilder;
use prost::Message;
use prost_reflect::{DescriptorPool, DynamicMessage};

/// Generated `test.counter` fixture messages (Increased, IncreaseBy, …).
pub mod counter {
    include!(concat!(env!("OUT_DIR"), "/test.counter.rs"));
}

/// Generated `orders.v1` fixture messages: the handler-contract tier's
/// order vocabulary.
pub mod orders {
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/orders.v1.rs"));
    }
}

/// Re-export the router's framework types under `pb` and `cpb`.
pub use angzarr_router::{cpb, pb};
pub use counter::CounterState;

const FILE_DESCRIPTOR_SET: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/conformance_fds.bin"));

// The orthogonal request skeletons — structural scaffold only; the
// test-meaningful field is omitted and supplied by the step definitions.
const SKEL_INCREASE: &str = include_str!(concat!(
    env!("ANGZARR_SPEC_FEATURES"),
    "/handler-contract/fixture/txtpb/command_increase.txtpb"
));
const SKEL_UNHANDLED: &str = include_str!(concat!(
    env!("ANGZARR_SPEC_FEATURES"),
    "/handler-contract/fixture/txtpb/command_unhandled.txtpb"
));

const HANDLE_REQUEST: &str = "io.angzarr.component.v1.HandleRequest";

/// The descriptor pool over the fixture and framework protos — resolves
/// `io.angzarr.v1.*` envelopes, `io.angzarr.component.v1.*` requests and
/// `test.counter.*` payloads, so Any-expanded textproto fixtures decode.
pub fn pool() -> &'static DescriptorPool {
    static POOL: OnceLock<DescriptorPool> = OnceLock::new();
    POOL.get_or_init(|| {
        DescriptorPool::decode(FILE_DESCRIPTOR_SET).expect("conformance descriptor set must decode")
    })
}

/// Parse a `.txtpb` fixture (textproto, Any-expansion allowed) into a typed
/// prost message. `full_name` is the fixture's root message type.
pub fn parse_txtpb<M>(full_name: &str, text: &str) -> M
where
    M: prost::Message + Default,
{
    let descriptor = pool()
        .get_message_by_name(full_name)
        .unwrap_or_else(|| panic!("{full_name} not in conformance pool"));
    let dynamic = DynamicMessage::parse_text_format(descriptor, text)
        .unwrap_or_else(|e| panic!("parse {full_name} txtpb: {e}"));
    dynamic
        .transcode_to::<M>()
        .unwrap_or_else(|e| panic!("transcode {full_name}: {e}"))
}

/// `msg` packed under the canonical bare prefix.
pub fn any_of<M: prost::Message + prost::Name>(msg: &M) -> angzarr_router::angzarr_proto::Any {
    angzarr_router::angzarr_proto::Any {
        type_url: angzarr_router::type_url(&M::full_name()),
        value: msg.encode_to_vec().into(),
    }
}

/// A page whose body is the aggregate event `event`.
pub fn event_page(sequence: u64, event: angzarr_router::angzarr_proto::Any) -> pb::EventPage {
    pb::EventPage {
        body: Some(pb::event_page::Body::Event(event)),
        meta: None,
        sequence: Some(pb::Sequence::at(sequence)),
        serialization: None,
    }
}

/// The book head after `n` events: `next_sequence` n.
pub fn head(n: u64) -> Option<pb::Sequence> {
    Some(pb::Sequence::at(n))
}

/// A client's command page carrying `payload`, with no Handling.
pub fn command_page(payload: angzarr_router::angzarr_proto::Any) -> pb::CommandPage {
    pb::CommandPage {
        payload: Some(payload),
        provenance: Some(pb::command_page::Provenance::Client(
            pb::ClientProvenance::default(),
        )),
        ..Default::default()
    }
}

/// An external fact's page carrying `payload`, from `external_id`.
pub fn fact_page(payload: angzarr_router::angzarr_proto::Any, external_id: &str) -> pb::FactPage {
    pb::FactPage {
        payload: Some(payload),
        provenance: Some(pb::fact_page::Provenance::External(pb::FactOrigin {
            external_id: external_id.to_string(),
            description: "conformance".to_string(),
        })),
        ..Default::default()
    }
}

// ---------------------------------------------------------------------------
// The fixture: CounterAggregate on the router (the tier's fixture/FIXTURE.md).
// ---------------------------------------------------------------------------

/// Build the CounterAggregate dispatch table (appliers and handlers).
pub fn counter_aggregate() -> AggregateDispatch<CounterState> {
    let rebuilder = Rebuilder::of_message().apply(
        "test.counter.Increased",
        |state: &mut CounterState, event| {
            // Decode the payload so a corrupt persisted event fails the fold
            // (ANGZARR_REASON_FOLD_FAILED: a failing fold is a handler bug).
            // Increased is empty, so every well-formed event decodes and
            // simply increments.
            counter::Increased::decode(event.value.clone())?;
            state.count += 1;
            Ok(())
        },
    );

    AggregateDispatch::new("counter", "counter", rebuilder).on_command(
        "test.counter.IncreaseBy",
        |any, _state, _ctx| {
            let cmd = counter::IncreaseBy::decode(any.value.clone())
                .map_err(|e| HandlerError::Other(format!("decode IncreaseBy: {e}")))?;
            Ok(Emit::of((0..cmd.n).map(|_| increased_any())))
        },
    )
}

fn increased_any() -> angzarr_router::angzarr_proto::Any {
    any_of(&counter::Increased {})
}

// ---------------------------------------------------------------------------
// The fixture: CounterProjector on the router core (read-side dispatch).
// ---------------------------------------------------------------------------

/// Build the CounterProjector dispatch table: over `aggregates` it publishes one
/// Increased for each that it is given.
pub fn counter_projector(
    aggregates: &[&str],
) -> ProjectorDispatch<Vec<angzarr_router::angzarr_proto::Any>> {
    ProjectorDispatch::new("counter-projector", Vec::new)
        .for_aggregates(aggregates.iter().copied())
        .on_event("test.counter.Increased", |given: &mut Vec<_>, event, _| {
            given.push(event.clone());
            Ok(())
        })
        .finish(|given, _events| Ok(std::mem::take(given)))
}

/// A run of `n` Increased events whose cover carries `aggregate` — the
/// projector's delivery.
pub fn delivery(aggregate: &str, n: u32) -> cpb::ProjectRequest {
    cpb::ProjectRequest {
        events: Some(pb::EventBook {
            cover: Some(pb::Cover {
                aggregate: aggregate.to_string(),
                ..Default::default()
            }),
            pages: (0..u64::from(n))
                .map(|seq| event_page(seq, increased_any()))
                .collect(),
            ..Default::default()
        }),
    }
}

// ---------------------------------------------------------------------------
// The fixture: OrderPolicy on the router core (translation-side dispatch).
// ---------------------------------------------------------------------------

/// The root business code names for the OrderPolicy's Reserve.
pub const RESERVE_ROOT: &str = "inv-7";

/// Build the OrderPolicy dispatch table: it answers each Increased trigger
/// with one Reserve command rooted at [`RESERVE_ROOT`]
/// (passed through unstamped), recording each trigger's sequence in `seen`.
/// Undeclared events are skipped.
pub fn order_policy(seen: SequenceSink) -> PolicyDispatch {
    PolicyDispatch::new("order-policy").on_event(
        "counter",
        "test.counter.Increased",
        move |_any, source| {
            seen.lock().unwrap().push(source.sequence.sequence);
            Ok(vec![reserve_output()])
        },
    )
}

fn reserve_output() -> cpb::Output {
    policy::command(
        Some(pb::Uuid {
            value: root_of(RESERVE_ROOT).into(),
        }),
        any_of(&counter::Reserve {}),
    )
}

/// React's request: a book holding one event of `event_fq` in the
/// "counter" aggregate at sequence `seq`.
pub fn policy_event_source(event_fq: &str, seq: u64) -> cpb::ReactRequest {
    cpb::ReactRequest {
        events: Some(pb::EventBook {
            cover: Some(pb::Cover {
                aggregate: "counter".to_string(),
                ..Default::default()
            }),
            pages: vec![event_page(
                seq,
                angzarr_router::angzarr_proto::Any {
                    type_url: angzarr_router::type_url(event_fq),
                    value: Default::default(),
                },
            )],
            ..Default::default()
        }),
    }
}

// ---------------------------------------------------------------------------
// Skeleton → request helpers: parse the orthogonal request, then SET the
// scenario's data by field (never string-templating the textproto).
// ---------------------------------------------------------------------------

/// An IncreaseBy request with the scenario's `n` set on the inner message.
pub fn increase_command(n: u32) -> cpb::HandleCall {
    let mut req = parse_command(SKEL_INCREASE);
    let any = inner_command_any(&mut req);
    let mut inner =
        counter::IncreaseBy::decode(any.value.clone()).expect("decode IncreaseBy skeleton");
    inner.n = n;
    any.value = inner.encode_to_vec().into();
    req
}

/// A request whose command type has no registered handler (drives
/// ANGZARR_REASON_UNKNOWN_COMMAND_TYPE).
pub fn unhandled_command() -> cpb::HandleCall {
    parse_command(SKEL_UNHANDLED)
}

/// A fixture's one part, the command, as the call of a stream without history.
fn parse_command(skeleton: &str) -> cpb::HandleCall {
    let part: cpb::HandleRequest = parse_txtpb(HANDLE_REQUEST, skeleton);
    cpb::Parts::gathered(vec![part]).expect("the fixture is a command")
}

fn inner_command_any(req: &mut cpb::HandleCall) -> &mut angzarr_router::angzarr_proto::Any {
    (req.command.page.as_mut())
        .and_then(|page| page.payload.as_mut())
        .expect("conformance fixtures carry a command payload")
}

// ---------------------------------------------------------------------------
// Context fixtures: facts, cover access, projector page context
// (context.feature).
// ---------------------------------------------------------------------------

/// The root bytes for a label: UUID v5 in the OID namespace.
pub fn root_of(label: &str) -> Vec<u8> {
    uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_OID, label.as_bytes())
        .as_bytes()
        .to_vec()
}

/// The wire UUID for a label ([`root_of`]).
pub fn uuid_of(label: &str) -> pb::Uuid {
    pb::Uuid {
        value: root_of(label).into(),
    }
}

/// A cover in `aggregate` with the root for `label`.
pub fn cover_of(aggregate: &str, label: &str) -> pb::Cover {
    pb::Cover {
        aggregate: aggregate.to_string(),
        root: Some(uuid_of(label)),
        ..Default::default()
    }
}

/// Covers a handler observed.
pub type CoverSink = Arc<Mutex<Vec<Option<pb::Cover>>>>;

/// Page sequences an applier observed.
pub type SequenceSink = Arc<Mutex<Vec<u64>>>;

fn increased_page(seq: u64) -> pb::EventPage {
    event_page(seq, increased_any())
}

/// What a policy handler or a projector fold read of one event: its book's
/// root, its sequence and its whole metadata (context.feature, C-0757 and
/// C-0758).
pub type MetaSink = Arc<Mutex<Vec<(Vec<u8>, u64, Option<pb::EventMeta>)>>>;

/// An event's metadata, every field set: produced by the fact whose id is
/// the label `command`'s UUID v5 and whose external id is `fact` (the
/// causation's fact arm with its provenance, decisions 14.102 and 14.127),
/// in correlation
/// `correlation`, decided under `rules_version`, recorded at `second`.
pub fn full_meta(
    command: &str,
    correlation: &str,
    fact: &str,
    rules_version: &str,
    second: i64,
) -> pb::EventMeta {
    pb::EventMeta {
        causation: Some(pb::event_meta::Causation::Fact(pb::FactCause {
            fact_id: Some(uuid_of(command)),
            provenance: Some(pb::fact_cause::Provenance::External(pb::FactOrigin {
                external_id: fact.to_string(),
                ..Default::default()
            })),
        })),
        correlation_id: Some(uuid_of(correlation)),
        recorded_at: Some(prost_types::Timestamp {
            seconds: second,
            nanos: 0,
        }),
        rules_version: rules_version.to_string(),
    }
}

/// One Increased event of "counter" root `label` at `sequence`, delivered
/// with `meta`.
pub fn metadata_book(label: &str, sequence: u64, meta: pb::EventMeta) -> pb::EventBook {
    pb::EventBook {
        cover: Some(cover_of("counter", label)),
        pages: vec![pb::EventPage {
            meta: Some(meta),
            ..increased_page(sequence)
        }],
        ..Default::default()
    }
}

/// What a handler's page context holds, as a [`MetaSink`] keeps it.
fn read_back(ctx: &angzarr_router::PageContext<'_>) -> (Vec<u8>, u64, Option<pb::EventMeta>) {
    let root = ctx
        .cover
        .and_then(|c| c.root.as_ref())
        .map(|r| r.value.to_vec())
        .unwrap_or_default();
    (root, ctx.sequence.sequence, ctx.meta.cloned())
}

/// The order policy, reading back each Increased
/// event's whole context.
pub fn metadata_policy(seen: MetaSink) -> PolicyDispatch {
    PolicyDispatch::new("order-policy").on_event(
        "counter",
        "test.counter.Increased",
        move |_any, ctx| {
            seen.lock().unwrap().push(read_back(ctx));
            Ok(vec![reserve_output()])
        },
    )
}

/// The tracking projector reading back each Increased event's whole
/// context.
pub fn metadata_projector(seen: MetaSink) -> ProjectorDispatch<()> {
    ProjectorDispatch::new("tracker", || ()).on_event(
        "test.counter.Increased",
        move |_p, _e, ctx| {
            seen.lock().unwrap().push(read_back(ctx));
            Ok(())
        },
    )
}

/// The ledger aggregate (aggregate "ledger") over CounterState: Increased folds
/// count += 1 and records the page sequence it applied; a starting state
/// decodes as CounterState; IncreaseBy records the handled cover and emits one
/// Increased; it takes no fact.
pub fn ledger_aggregate(seen: CoverSink, applied: SequenceSink) -> AggregateDispatch<CounterState> {
    let rebuilder = Rebuilder::of_message().apply_with_context(
        "test.counter.Increased",
        move |state: &mut CounterState, _, ctx| {
            state.count += 1;
            applied.lock().unwrap().push(ctx.sequence.sequence);
            Ok(())
        },
    );
    AggregateDispatch::new("ledger", "ledger", rebuilder).on_command(
        "test.counter.IncreaseBy",
        move |_cmd, _state, cctx| {
            seen.lock().unwrap().push(cctx.cover.clone());
            Ok(Emit::of([increased_any()]))
        },
    )
}

/// An IncreaseBy command for the ledger root `label`.
pub fn ledger_command(label: &str) -> cpb::HandleCall {
    cpb::HandleCall {
        command: pb::CommandBook {
            cover: Some(cover_of("ledger", label)),
            page: Some(command_page(any_of(&counter::IncreaseBy { n: 1 }))),
        },
        ..Default::default()
    }
}

/// [`ledger_command`] over prior Increased events at `sequences`.
pub fn ledger_command_over(label: &str, sequences: &[u64]) -> cpb::HandleCall {
    let mut req = ledger_command(label);
    req.history = pb::EventBook {
        pages: sequences.iter().map(|s| increased_page(*s)).collect(),
        next_sequence: head(sequences.last().map_or(0, |s| s + 1)),
        ..Default::default()
    };
    req
}

/// A run of Increased events of "counter" root `label` at `sequences`.
pub fn tracked_book(label: &str, sequences: &[u64]) -> cpb::ProjectRequest {
    cpb::ProjectRequest {
        events: Some(pb::EventBook {
            cover: Some(cover_of("counter", label)),
            pages: sequences.iter().map(|s| increased_page(*s)).collect(),
            ..Default::default()
        }),
    }
}

// ---------------------------------------------------------------------------
// The order aggregate and the order-fulfillment policy: the
// handler-contract tier (angzarr-project
// features/handler-contract/handling.feature).
// ---------------------------------------------------------------------------

/// What business code saw when it ran.
#[derive(Debug, Clone, PartialEq)]
pub struct OrderObserved {
    /// The fully-qualified type business code received.
    pub handled: String,
    pub item: String,
    /// The item keys of the state it decided on, sorted.
    pub items: Vec<String>,
    /// When its input was accepted, as its context said
    /// (CommandContext.recorded_at; decision 14.37).
    pub recorded_at: Option<angzarr_router::angzarr_proto::time::Timestamp>,
}

/// How the order aggregate's AddItem handler (or a fact handler) fails,
/// when it does (decision 14.37). The text each "logs for itself" is for
/// the handler's own log: it is handed to nothing that crosses a boundary.
#[derive(Debug, Clone)]
pub enum AddItemFails {
    /// A bug with its own `code` and `args`: what a key of business code's
    /// own is, a rejection that is not a typed refusal included.
    Bug {
        code: String,
        args: Vec<(String, String)>,
        logs: String,
    },
    /// A bug the handler marks retryable, under the `status` it picks,
    /// with its own `code` and `args`.
    BugRetryable {
        status: RetryableStatus,
        code: String,
        args: Vec<(String, String)>,
        logs: String,
    },
}

impl AddItemFails {
    /// The failure as business code answers it.
    pub fn fail(&self) -> HandlerError {
        match self {
            AddItemFails::Bug { code, args, logs } => {
                let _ = logs; // the handler's own log
                CodedError::bug(code, args.clone()).into()
            }
            AddItemFails::BugRetryable {
                status,
                code,
                args,
                logs,
            } => {
                let _ = logs; // the handler's own log
                CodedError::retryable_bug(*status, code, args.clone()).into()
            }
        }
    }
}

/// How the order aggregate is built for a scenario.
#[derive(Debug, Clone, Default)]
pub struct OrderBehaviour {
    pub rules_version: String,
    /// How AddItem fails, when it does.
    pub fails: Option<AddItemFails>,
}

/// Sink the harness passes into the order fixtures.
pub type OrderSink = Arc<Mutex<Vec<OrderObserved>>>;

fn sorted_items(state: &orders::v1::OrderState) -> Vec<String> {
    let mut items: Vec<String> = state.items.keys().cloned().collect();
    items.sort();
    items
}

/// The item whose ItemAdded the order aggregate's fold refuses to fold
/// (C-0670's failing folds).
pub const ROTTEN_ITEM: &str = "rotten";

/// The order state's rebuilder: ItemAdded bumps an item (and fails on
/// [`ROTTEN_ITEM`]), ItemDelivered records a delivery.
pub fn order_rebuilder() -> Rebuilder<orders::v1::OrderState> {
    Rebuilder::of_message()
        .apply(
            "orders.v1.ItemAdded",
            |state: &mut orders::v1::OrderState, event| {
                let item = orders::v1::ItemAdded::decode(event.value.clone())?.item;
                if item == ROTTEN_ITEM {
                    return Err(format!("cannot fold the {ROTTEN_ITEM} item").into());
                }
                *state.items.entry(item).or_default() += 1;
                Ok(())
            },
        )
        .apply(
            "orders.v1.ItemDelivered",
            |state: &mut orders::v1::OrderState, event| {
                let item = orders::v1::ItemDelivered::decode(event.value.clone())?.item;
                state.delivered.push(item);
                Ok(())
            },
        )
}

/// The order aggregate (aggregate "order") behaving as `behaviour`: AddItem
/// records what business code saw in `seen`, then fails or records
/// ItemAdded; the fact RecordItemDelivery is recorded as ItemDelivered.
pub fn order_aggregate(
    behaviour: OrderBehaviour,
    seen: OrderSink,
) -> AggregateDispatch<orders::v1::OrderState> {
    let facts = seen.clone();
    let OrderBehaviour {
        rules_version,
        fails,
    } = behaviour;
    AggregateDispatch::new("order", "order", order_rebuilder())
        .with_rules_version(rules_version)
        .on_command("orders.v1.AddItem", move |cmd, state, cctx| {
            let item = angzarr_router::decode_message::<orders::v1::AddItem>(
                angzarr_router::error::PayloadKind::Command,
                cmd,
            )?
            .item;
            seen.lock().unwrap().push(OrderObserved {
                handled: angzarr_router::type_name_from_url(&cmd.type_url).to_string(),
                item: item.clone(),
                items: sorted_items(state),
                recorded_at: cctx.recorded_at,
            });
            if let Some(fails) = &fails {
                return Err(fails.fail());
            }
            Ok(Emit::of([any_of(&orders::v1::ItemAdded { item })]))
        })
        .on_fact(
            "orders.v1.RecordItemDelivery",
            move |payload, state, cctx| {
                // A payload that does not decode is PAYLOAD_UNDECODABLE, kind
                // fact, naming its message type (C-0670).
                let item = angzarr_router::decode_message::<orders::v1::RecordItemDelivery>(
                    angzarr_router::error::PayloadKind::Fact,
                    payload,
                )
                .bug()?
                .item;
                facts.lock().unwrap().push(OrderObserved {
                    handled: angzarr_router::type_name_from_url(&payload.type_url).to_string(),
                    item: item.clone(),
                    items: sorted_items(state),
                    recorded_at: cctx.recorded_at,
                });
                // The fact records its own event, ItemDelivered (the
                // imperative naming of 14.167: a fact asks, its event says).
                Ok(FactEmit::of([any_of(&orders::v1::ItemDelivered { item })]))
            },
        )
}

/// The order stream's history of ItemAdded of each of `history`, at
/// sequences 0..
pub fn order_history(history: &[String]) -> pb::EventBook {
    pb::EventBook {
        cover: Some(cover_of("order", "order-1")),
        snapshot: None,
        pages: history
            .iter()
            .zip(0u64..)
            .map(|(item, sequence)| {
                event_page(
                    sequence,
                    any_of(&orders::v1::ItemAdded { item: item.clone() }),
                )
            })
            .collect(),
        next_sequence: head(history.len() as u64),
    }
}

/// An `orders.v1.<command>` command for `item` to the order aggregate, over
/// `history`.
pub fn order_command(command: &str, item: &str, history: &[String]) -> cpb::HandleCall {
    cpb::HandleCall {
        command: pb::CommandBook {
            cover: Some(cover_of("order", "order-1")),
            page: Some(command_page(angzarr_router::angzarr_proto::Any {
                type_url: angzarr_router::type_url(&format!("orders.v1.{command}")),
                // Every orders.v1 command carries its item in field 1.
                value: orders::v1::AddItem {
                    item: item.to_string(),
                }
                .encode_to_vec()
                .into(),
            })),
        },
        history: order_history(history),
        recorded_at: None,
        window: Vec::new(),
    }
}

/// An `orders.v1.<fact>` fact for `item`, recorded in a reference book over
/// `history`.
pub fn order_fact(fact: &str, item: &str, history: &[String]) -> cpb::RecordCall {
    cpb::RecordCall {
        fact: pb::ReferenceBook {
            cover: Some(cover_of("order", "order-1")),
            page: Some(fact_page(
                angzarr_router::angzarr_proto::Any {
                    type_url: angzarr_router::type_url(&format!("orders.v1.{fact}")),
                    value: orders::v1::RecordItemDelivery {
                        item: item.to_string(),
                    }
                    .encode_to_vec()
                    .into(),
                },
                "delivery-1",
            )),
        },
        history: order_history(history),
        recorded_at: None,
    }
}

/// A book of the order stream "order-1": OrderPlaced events at
/// `sequences`.
pub fn order_placed_book(sequences: &[u64]) -> pb::EventBook {
    pb::EventBook {
        cover: Some(cover_of("order", "order-1")),
        pages: sequences
            .iter()
            .map(|sequence| event_page(*sequence, any_of(&orders::v1::OrderPlaced {})))
            .collect(),
        ..Default::default()
    }
}

/// The accepted arm of a Handle answer, when it is accepted.
pub fn accepted(answer: &cpb::HandleResponse) -> Option<&cpb::Accepted> {
    match &answer.answer {
        Some(cpb::handle_response::Answer::Accepted(accepted)) => Some(accepted),
        _ => None,
    }
}

/// The typed refusal of a Handle answer, when it is refused.
pub fn refused(answer: &cpb::HandleResponse) -> Option<&angzarr_router::angzarr_proto::Any> {
    match &answer.answer {
        Some(cpb::handle_response::Answer::Refused(refusal)) => Some(refusal),
        _ => None,
    }
}

#[cfg(test)]
#[path = "lib.test.rs"]
mod tests;
