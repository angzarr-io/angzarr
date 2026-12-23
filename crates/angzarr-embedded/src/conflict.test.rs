//! A client's expected sequence, judged by its command's conflict mode
//! (angzarr-project `docs/design/pipeline.md` §5;
//! `features/coordinator-contract/concurrency.feature`; the conflict-modes
//! review, 2026-12-09), on an `order` stream holding OrderCreated,
//! ItemAdded and OrderNoteAdded at 0 to 2 (its head at 3).
//!
//! - **STRICT** (unset): anything but the head is ABORTED
//!   `ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH {expected, actual}` before
//!   business code, and a race lost at the write goes back the same way.
//! - **AGGREGATE_HANDLES**: decided at the head, handed the window (the
//!   events from the expected sequence to the head); a lost race widens it.
//! - **COMMUTATIVE**: decided once at the head, accepted only when every
//!   (window event, answered event) pair of types is declared commuting;
//!   otherwise ABORTED `ANGZARR_REASON_CONFLICT_NOT_COMMUTATIVE`.
//! - In every mode an expected sequence ahead of the head, or a window
//!   longer than the kernel's window cap, is the mismatch.
//!
//! And a refusal its command does not declare is the handler's bug,
//! INTERNAL `ANGZARR_REASON_UNDECLARED_REFUSAL` (decision 14.124).
//!
//! Each race is forced, never timed: business code lands the other write
//! while it decides, so it lands after the load and before the append.

use crate::Settings;
use std::sync::Arc;
use std::sync::Mutex;

use angzarr_router::cpb::CommandHandlerService;
use angzarr_router::cpb::{self, HandleRequest, HandleResponse, RecordRequest, RecordResponse};
use angzarr_router::error::{Code, CodedError};
use angzarr_router::send::BoxFuture;
use angzarr_router::Deadline;

use crate::toys::prelude::*;
use crate::toys::{at, command, cover, mismatch_of, Edit};
use crate::v1::{
    component_descriptor, AggregateDescriptor, AngzarrReason, CommandBook, CommandDescriptor,
    ComponentDescriptor, ConflictMode, Cover, EventDescriptor, EventPage, Sequence,
    StateDescriptor,
};
use crate::{Answer, Any, Failure, Kernel, KernelError, MemoryDeadLetters, Registry};

const ORDER_CREATED: &str = "toy.order.v1.OrderCreated";
const ITEM_ADDED: &str = "toy.order.v1.ItemAdded";
const NOTE_ADDED: &str = "toy.order.v1.OrderNoteAdded";
const ADDRESS_CHANGED: &str = "toy.order.v1.ShippingAddressChanged";
const ORDER_CANCELLED: &str = "toy.order.v1.OrderCancelled";
const ADD_ITEM: &str = "toy.order.v1.AddItem";
const CHANGE_ADDRESS: &str = "toy.order.v1.ChangeShippingAddress";
const ORDER_CLOSED: &str = "toy.order.v1.OrderClosed";
const OUT_OF_STOCK: &str = "toy.order.v1.OutOfStock";

fn any(full_name: &str) -> Any {
    Any {
        type_url: format!("type.googleapis.com/{full_name}"),
        value: Default::default(),
    }
}

/// The order stream every test runs on.
fn order() -> Cover {
    cover("order", 1)
}

/// One delivery as business code saw it: the head it was handed and the
/// window's event types.
#[derive(Clone, Debug, PartialEq)]
struct Seen {
    head: u64,
    window: Vec<(u64, String)>,
}

/// The `order` aggregate, hand-written as the generated `CommandHandlerService`:
/// AddItem answers ItemAdded, ChangeShippingAddress answers
/// ShippingAddressChanged, or `refusal` when one is scripted; while it
/// decides each of its first `races` deliveries, `racing` lands on the
/// stream.
struct Orders {
    store: MemoryStore,
    races: usize,
    racing: &'static str,
    refusal: Option<&'static str>,
    seen: Mutex<Vec<Seen>>,
}

impl Orders {
    fn new(store: &MemoryStore) -> &'static Orders {
        Box::leak(Box::new(Orders {
            store: store.clone(),
            races: 0,
            racing: NOTE_ADDED,
            refusal: None,
            seen: Mutex::new(Vec::new()),
        }))
    }

    /// Losing the race on its first `races` deliveries to a `racing` event.
    fn racing(store: &MemoryStore, races: usize, racing: &'static str) -> &'static Orders {
        Box::leak(Box::new(Orders {
            store: store.clone(),
            races,
            racing,
            refusal: None,
            seen: Mutex::new(Vec::new()),
        }))
    }

    /// Refusing every command with `refusal`.
    fn refusing(store: &MemoryStore, refusal: &'static str) -> &'static Orders {
        Box::leak(Box::new(Orders {
            store: store.clone(),
            races: 0,
            racing: NOTE_ADDED,
            refusal: Some(refusal),
            seen: Mutex::new(Vec::new()),
        }))
    }

    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }

    async fn land(&self, event: &str) {
        let head = self
            .store
            .read(sref(&order()), 0, None)
            .await
            .unwrap()
            .next_sequence;
        let stream = order();
        let pages = [page(head, event)];
        let write = Write::append(&stream.aggregate, sref(&stream), head, &pages);
        self.store.write(write).await.unwrap();
    }
}

impl CommandHandlerService for &'static Orders {
    fn handle<'a>(
        &'a self,
        request: &'a HandleRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<HandleResponse, CodedError>> {
        Box::pin(async move {
            let head = request.history.as_ref().map_or(0, |e| e.head());
            let window = (request.window.iter())
                .map(|page| (page.plain_sequence(), event_type(page)))
                .collect();
            let races = {
                let mut seen = self.seen.lock().unwrap();
                seen.push(Seen { head, window });
                seen.len() <= self.races
            };
            if races {
                self.land(self.racing).await;
            }
            if let Some(refusal) = self.refusal {
                return Ok(HandleResponse {
                    answer: Some(cpb::handle_response::Answer::Refused(any(refusal))),
                    rules_version: "order-1".to_string(),
                });
            }
            let command = (request.command.as_ref())
                .and_then(|book| book.page.as_ref())
                .and_then(|page| page.payload.as_ref())
                .map(|payload| crate::type_name(&payload.type_url).to_string())
                .unwrap_or_default();
            let event = match command.as_str() {
                CHANGE_ADDRESS => ADDRESS_CHANGED,
                _ => ITEM_ADDED,
            };
            Ok(HandleResponse {
                answer: Some(cpb::handle_response::Answer::Accepted(cpb::Accepted {
                    events: vec![any(event)],
                    state: None,
                    outputs: Vec::new(),
                    causes: Vec::new(),
                })),
                rules_version: "order-1".to_string(),
            })
        })
    }

    fn record<'a>(
        &'a self,
        _: &'a RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<RecordResponse, CodedError>> {
        Box::pin(async move {
            Err(CodedError {
                errors: Vec::new(),
                key: "toy-order-takes-no-fact".to_string(),
                args: Default::default(),
                code: Code::Internal,
            })
        })
    }
}

/// The payload type of `page`.
fn event_type(page: &EventPage) -> String {
    crate::angzarr_router::page_event(page)
        .map(|event| crate::type_name(&event.type_url).to_string())
        .unwrap_or_default()
}

/// An event of type `event` at `sequence` of the order stream.
fn page(sequence: u64, event: &str) -> EventPage {
    EventPage {
        sequence: Some(Sequence::at(sequence)),
        body: Some(crate::v1::event_page::Body::Event(any(event))),
        ..EventPage::default()
    }
}

/// The order aggregate's descriptor: AddItem and ChangeShippingAddress in
/// the modes given, AddItem refusing OrderClosed; ItemAdded commuting with
/// OrderNoteAdded, and ShippingAddressChanged with OrderNoteAdded only.
fn descriptor(add_item: ConflictMode, change_address: ConflictMode) -> ComponentDescriptor {
    let command = |type_name: &str, conflict: ConflictMode, refuses: &[&str], emits: &str| {
        CommandDescriptor {
            type_name: type_name.to_string(),
            conflict: conflict as i32,
            refuses: refuses.iter().map(|r| r.to_string()).collect(),
            emits: vec![emits.to_string()],
            ..Default::default()
        }
    };
    let event = |type_name: &str, commutes_with: &[&str]| EventDescriptor {
        type_name: type_name.to_string(),
        commutes_with: commutes_with.iter().map(|e| e.to_string()).collect(),
    };
    ComponentDescriptor {
        name: "Order".to_string(),
        rules_version: "order-1".to_string(),
        kind: Some(component_descriptor::Kind::Aggregate(AggregateDescriptor {
            aggregate: "order".to_string(),
            state: Some(StateDescriptor {
                type_name: "toy.order.v1.State".to_string(),
            }),
            commands: vec![
                command(ADD_ITEM, add_item, &[ORDER_CLOSED], ITEM_ADDED),
                command(CHANGE_ADDRESS, change_address, &[], ADDRESS_CHANGED),
            ],
            events: vec![
                event(ITEM_ADDED, &[NOTE_ADDED]),
                event(ADDRESS_CHANGED, &[NOTE_ADDED]),
                event(NOTE_ADDED, &[]),
                event(ORDER_CREATED, &[]),
                event(ORDER_CANCELLED, &[]),
            ],
            ..Default::default()
        })),
    }
}

/// A registry of `orders`, AddItem in mode `add_item`, ChangeShippingAddress
/// in `change_address`.
fn registry_of(
    orders: &'static Orders,
    add_item: ConflictMode,
    change_address: ConflictMode,
) -> Registry {
    let mut registry = Registry::new();
    registry
        .command_handler("order", orders, descriptor(add_item, change_address))
        .unwrap();
    registry
}

/// The background: OrderCreated, ItemAdded, OrderNoteAdded at 0 to 2.
fn store_at_three() -> MemoryStore {
    let store = MemoryStore::new();
    let pages = [
        page(0, ORDER_CREATED),
        page(1, ITEM_ADDED),
        page(2, NOTE_ADDED),
    ];
    let stream = order();
    let write = Write::append(&stream.aggregate, sref(&stream), 0, &pages);
    store.write(write).ready().unwrap();
    store
}

/// `payload` to the order stream from a client expecting `expected`.
fn expecting(payload: &str, expected: u64) -> CommandBook {
    command(order(), any(payload)).id(1).expecting(expected)
}

/// The order stream's event types, in sequence order.
fn stored(store: &MemoryStore) -> Vec<String> {
    pages(store, &order()).iter().map(event_type).collect()
}

/// The background's types, then `more`.
fn background_and(more: &[&str]) -> Vec<String> {
    [ORDER_CREATED, ITEM_ADDED, NOTE_ADDED]
        .iter()
        .chain(more)
        .map(|t| t.to_string())
        .collect()
}

/// Waits that complete at once: a race's re-run backs off on them, so it
/// runs to completion in the test's one poll.
struct AtOnce;

impl crate::Time for AtOnce {
    fn sleep(
        &self,
        _: std::time::Duration,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        Box::pin(std::future::ready(()))
    }

    fn draw(&self) -> f64 {
        0.0
    }

    fn now(&self) -> crate::UnixTime {
        crate::UnixTime::EPOCH
    }
}

/// `book` handled by a kernel over `registry` and `store`, its window cap
/// `cap` when given.
fn handled(
    registry: &Arc<Registry>,
    store: &MemoryStore,
    book: CommandBook,
    cap: Option<u64>,
) -> Result<Answer, Failure<std::convert::Infallible>> {
    let log = Arc::new(MemoryDeadLetters::new());
    let mut settings = Settings::new(registry.clone())
        .log_with(log.clone())
        .time_with(Arc::new(AtOnce));
    if let Some(cap) = cap {
        settings = settings.window_cap(cap);
    }
    Kernel::new(settings)
        .handle_any(store, book, &at(10))
        .ready()
}

/// The coded error `failure` answered, if it is the kernel's router-shaped
/// one.
fn coded<R>(failure: &Failure<R>) -> &CodedError {
    match failure {
        Failure::Kernel(KernelError::Router(coded)) => coded,
        _ => panic!("a coded kernel failure"),
    }
}

/// `failure` is ABORTED `ANGZARR_REASON_CONFLICT_NOT_COMMUTATIVE` naming
/// `window` and `command` as its args.
#[track_caller]
fn assert_not_commutative<R>(failure: &Failure<R>, window: &[&str], command: &[&str]) {
    let coded = coded(failure);
    assert_eq!(
        coded.key,
        AngzarrReason::ConflictNotCommutative.as_str_name()
    );
    assert_eq!(coded.code, Code::Aborted);
    let arg = |name: &str| coded.args.get(name).cloned().unwrap_or_default();
    use crate::v1::reason_args;
    assert_eq!(arg(reason_args::WINDOW_EVENT_TYPES), window.join(", "));
    assert_eq!(arg(reason_args::COMMAND_EVENT_TYPES), command.join(", "));
}

// ---------------------------------------------------------------- STRICT

/// C-1008, C-1020: a STRICT command behind or ahead of the head is
/// ABORTED with the mismatch before business code, nothing written: the
/// caller re-reads and decides again, and the answer is a status, never a
/// refusal.
#[test]
fn a_strict_command_not_at_the_head_is_aborted_before_business_code() {
    for expected in [1, 2, 4, 7] {
        let store = store_at_three();
        let orders = Orders::new(&store);
        let registry = Arc::new(registry_of(
            orders,
            ConflictMode::Unspecified,
            ConflictMode::Unspecified,
        ));
        let failure = handled(&registry, &store, expecting(ADD_ITEM, expected), None)
            .expect_err("a status, not an answer");
        assert_eq!(mismatch_of(&failure), Some((expected, 3)), "{expected}");
        assert_eq!(coded(&failure).code, Code::Aborted);
        assert!(orders.seen().is_empty(), "business code is not invoked");
        assert_eq!(stored(&store), background_and(&[]));
    }
}

/// C-1010: a STRICT command at the head that loses the race at its write
/// goes back to its caller with the new head, never re-run: its expected
/// sequence was the caller's decision, not the kernel's to move.
#[test]
fn a_strict_command_losing_the_race_at_its_write_goes_back_never_re_run() {
    let store = store_at_three();
    let orders = Orders::racing(&store, 1, NOTE_ADDED);
    let registry = Arc::new(registry_of(
        orders,
        ConflictMode::Unspecified,
        ConflictMode::Unspecified,
    ));
    let failure = handled(&registry, &store, expecting(ADD_ITEM, 3), None).expect_err("a status");
    assert_eq!(mismatch_of(&failure), Some((3, 4)));
    assert_eq!(orders.seen().len(), 1, "business code is invoked once");
    assert_eq!(stored(&store), background_and(&[NOTE_ADDED]));
}

// ---------------------------------------------------------------- AGGREGATE_HANDLES

/// C-1013: an AGGREGATE_HANDLES command behind the head is decided once at
/// the head, handed the window from its expected sequence: nothing is
/// folded to the expected sequence, the handler resolves the window.
#[test]
fn an_aggregate_handles_command_behind_the_head_is_handed_the_window() {
    let store = store_at_three();
    let orders = Orders::new(&store);
    let registry = Arc::new(registry_of(
        orders,
        ConflictMode::AggregateHandles,
        ConflictMode::Unspecified,
    ));
    let answer = handled(&registry, &store, expecting(ADD_ITEM, 1), None).unwrap();
    assert!(matches!(answer, Answer::Accepted(_)));
    let window = vec![(1, ITEM_ADDED.to_string()), (2, NOTE_ADDED.to_string())];
    assert_eq!(orders.seen(), vec![Seen { head: 3, window }]);
    assert_eq!(stored(&store), background_and(&[ITEM_ADDED]));
}

/// C-1014: at the head the window is empty, and the mode does not change:
/// the handler is still the one that decides.
#[test]
fn an_aggregate_handles_command_at_the_head_is_handed_an_empty_window() {
    let store = store_at_three();
    let orders = Orders::new(&store);
    let registry = Arc::new(registry_of(
        orders,
        ConflictMode::AggregateHandles,
        ConflictMode::Unspecified,
    ));
    handled(&registry, &store, expecting(ADD_ITEM, 3), None).unwrap();
    let window = Vec::new();
    assert_eq!(orders.seen(), vec![Seen { head: 3, window }]);
    assert_eq!(stored(&store), background_and(&[ITEM_ADDED]));
}

/// C-1015: a lost race widens the window: the handler is called again at
/// the new head with the events from its expected sequence to it.
#[test]
fn an_aggregate_handles_command_losing_the_race_is_handed_the_widened_window() {
    let store = store_at_three();
    let orders = Orders::racing(&store, 1, NOTE_ADDED);
    let registry = Arc::new(registry_of(
        orders,
        ConflictMode::AggregateHandles,
        ConflictMode::Unspecified,
    ));
    handled(&registry, &store, expecting(ADD_ITEM, 2), None).unwrap();
    let first = vec![(2, NOTE_ADDED.to_string())];
    let widened = vec![(2, NOTE_ADDED.to_string()), (3, NOTE_ADDED.to_string())];
    assert_eq!(
        orders.seen(),
        vec![
            Seen {
                head: 3,
                window: first
            },
            Seen {
                head: 4,
                window: widened
            },
        ]
    );
    assert_eq!(stored(&store), background_and(&[NOTE_ADDED, ITEM_ADDED]));
}

// ---------------------------------------------------------------- produced

/// `payload` to the order stream from an event handler reacting to that
/// stream's event 0, expecting `expected`.
fn produced_expecting(payload: &str, expected: u64) -> CommandBook {
    let trigger = crate::v1::EventRef {
        stream: Some(order()),
        sequence: Some(Sequence::at(0)),
    };
    let mut book = command(order(), any(payload)).id(1);
    let page = book.page_mut();
    page.expected_sequence = Some(Sequence::at(expected));
    page.provenance = Some(crate::v1::command_page::Provenance::Produced(
        crate::v1::Produced {
            causation: Some(trigger),
            component: "desk".to_string(),
            depth: 1,
        },
    ));
    book
}

/// C-1497 (decision 14.196): an event handler's expected sequence is
/// judged by its command's own conflict mode, as a client's is: at the
/// head it is decided; stale under STRICT, or ahead of the head in any
/// mode, it is the mismatch, business code never called; stale under
/// AGGREGATE_HANDLES the handler decides, handed the window. Guards the
/// number ignored, a handler's stale decision landing on events it never
/// saw.
#[test]
fn a_produced_commands_expected_sequence_is_judged_by_its_commands_mode() {
    use ConflictMode::{AggregateHandles, Commutative, Unspecified as Strict};
    let window = vec![(2, NOTE_ADDED.to_string())];
    let decided = |window| Ok(vec![Seen { head: 3, window }]);
    for (mode, expected, outcome) in [
        (Strict, 3, decided(Vec::new())),
        (Strict, 1, Err((1, 3))),
        (AggregateHandles, 2, decided(window)),
        (AggregateHandles, 4, Err((4, 3))),
        (Commutative, 2, decided(Vec::new())),
        (Commutative, 4, Err((4, 3))),
    ] {
        let store = store_at_three();
        let orders = Orders::new(&store);
        let registry = Arc::new(registry_of(orders, mode, ConflictMode::Unspecified));
        let book = produced_expecting(ADD_ITEM, expected);
        let answered = handled(&registry, &store, book, None)
            .map(|_| orders.seen())
            .map_err(|failure| mismatch_of(&failure).expect("the mismatch"));
        assert_eq!(answered, outcome, "{mode:?}, expecting {expected}");
        assert_eq!(
            stored(&store).len(),
            if outcome.is_ok() { 4 } else { 3 },
            "{mode:?}, expecting {expected}"
        );
    }
}

/// C-1497: a produced COMMUTATIVE command whose events do not commute with
/// what its target recorded since is answered the ONE key of a stale
/// expected sequence, EXPECTED_SEQUENCE_MISMATCH {expected, actual}, not a
/// client's CONFLICT_NOT_COMMUTATIVE: its handler is told one thing, that
/// the target has moved. Nothing is recorded.
#[test]
fn a_produced_commands_non_commuting_window_is_the_mismatch() {
    let store = store_at_three();
    let orders = Orders::new(&store);
    let registry = Arc::new(registry_of(
        orders,
        ConflictMode::Commutative,
        ConflictMode::Unspecified,
    ));
    let failure = handled(&registry, &store, produced_expecting(ADD_ITEM, 1), None).unwrap_err();
    assert_eq!(mismatch_of(&failure), Some((1, 3)), "{failure:?}");
    assert_eq!(stored(&store), background_and(&[]));
}

// ---------------------------------------------------------------- COMMUTATIVE

/// C-1016: a stale COMMUTATIVE command whose answered events are declared
/// commuting with every event of the window is accepted at the head, from
/// ONE call: the pairs are declared, never inferred by a second decision.
/// The declaration on one of the pair's events suffices.
#[test]
fn a_stale_commutative_command_whose_pairs_are_declared_is_accepted_at_the_head() {
    let store = store_at_three();
    let orders = Orders::new(&store);
    let registry = Arc::new(registry_of(
        orders,
        ConflictMode::Commutative,
        ConflictMode::Unspecified,
    ));
    let answer = handled(&registry, &store, expecting(ADD_ITEM, 2), None).unwrap();
    assert!(matches!(answer, Answer::Accepted(_)));
    assert_eq!(orders.seen().len(), 1);
    assert_eq!(orders.seen()[0].head, 3);
    assert!(
        orders.seen()[0].window.is_empty(),
        "a COMMUTATIVE handler is handed no window: the coordinator checks it"
    );
    assert_eq!(stored(&store), background_and(&[ITEM_ADDED]));
}

/// C-1016: the acceptance of a stale COMMUTATIVE command is recorded in
/// the kernel's log seam only, never on its event: the mode, the expected
/// sequence, the head it was accepted at and the pairs matched, so an
/// operator can tell a blind write that went through from a plain one.
#[test]
fn a_stale_commutative_commands_acceptance_is_logged_naming_its_pairs() {
    let store = store_at_three();
    let orders = Orders::new(&store);
    let registry = Arc::new(registry_of(
        orders,
        ConflictMode::Commutative,
        ConflictMode::Unspecified,
    ));
    let logged = crate::testing::Logged::new();
    tracing::dispatcher::with_default(&logged.dispatch(), || {
        handled(&registry, &store, expecting(ADD_ITEM, 2), None).unwrap();
    });
    let accepted = logged.of(crate::log::CONFLICT);
    assert_eq!(accepted.len(), 1, "{accepted:?}");
    let field = |name| accepted[0].field(name).unwrap_or_default().to_string();
    assert_eq!(field(crate::log::MODE), "COMMUTATIVE");
    assert_eq!(field(crate::log::EXPECTED), "2");
    assert_eq!(field(crate::log::HEAD), "3");
    assert_eq!(
        field(crate::log::PAIRS),
        format!("{NOTE_ADDED}~{ITEM_ADDED}")
    );
    assert_eq!(
        field(crate::log::STREAM),
        crate::error::cover_text(&order())
    );
}

/// A stale command of any other mode, and a COMMUTATIVE one at the head,
/// log no acceptance: there was nothing to accept blind.
#[test]
fn a_commutative_command_at_the_head_logs_no_acceptance() {
    let store = store_at_three();
    let orders = Orders::new(&store);
    let registry = Arc::new(registry_of(
        orders,
        ConflictMode::Commutative,
        ConflictMode::Unspecified,
    ));
    let logged = crate::testing::Logged::new();
    tracing::dispatcher::with_default(&logged.dispatch(), || {
        handled(&registry, &store, expecting(ADD_ITEM, 3), None).unwrap();
    });
    assert!(logged.of(crate::log::CONFLICT).is_empty());
}

/// C-1017: an undeclared pair is a conflict, ABORTED back to the caller
/// with the window's types and the answered ones, nothing written: a blind
/// write must not overwrite what the window wrote.
#[test]
fn a_stale_commutative_command_with_an_undeclared_pair_is_aborted() {
    let store = store_at_three();
    let orders = Orders::new(&store);
    let registry = Arc::new(registry_of(
        orders,
        ConflictMode::Unspecified,
        ConflictMode::Commutative,
    ));
    let failure =
        handled(&registry, &store, expecting(CHANGE_ADDRESS, 1), None).expect_err("a status");
    assert_not_commutative(&failure, &[ITEM_ADDED, NOTE_ADDED], &[ADDRESS_CHANGED]);
    assert_eq!(orders.seen().len(), 1, "business code is invoked once");
    assert_eq!(stored(&store), background_and(&[]));
}

/// C-1018: at the head a COMMUTATIVE command has nothing to check.
#[test]
fn a_commutative_command_at_the_head_has_nothing_to_check() {
    let store = store_at_three();
    let orders = Orders::new(&store);
    let registry = Arc::new(registry_of(
        orders,
        ConflictMode::Unspecified,
        ConflictMode::Commutative,
    ));
    handled(&registry, &store, expecting(CHANGE_ADDRESS, 3), None).unwrap();
    assert_eq!(stored(&store), background_and(&[ADDRESS_CHANGED]));
}

/// C-1019: a COMMUTATIVE command that loses the race is run again at the
/// new head and its pairs checked again, against the widened window: the
/// racing write may be one it does not commute with.
#[test]
fn a_commutative_command_losing_the_race_has_its_pairs_checked_again() {
    let store = store_at_three();
    let orders = Orders::racing(&store, 1, ORDER_CANCELLED);
    let registry = Arc::new(registry_of(
        orders,
        ConflictMode::Commutative,
        ConflictMode::Unspecified,
    ));
    let failure = handled(&registry, &store, expecting(ADD_ITEM, 2), None).expect_err("a status");
    assert_not_commutative(&failure, &[NOTE_ADDED, ORDER_CANCELLED], &[ITEM_ADDED]);
    let heads: Vec<u64> = orders.seen().iter().map(|seen| seen.head).collect();
    assert_eq!(heads, vec![3, 4]);
    assert_eq!(stored(&store), background_and(&[ORDER_CANCELLED]));
}

// ---------------------------------------------------------------- every mode

/// C-1020: in every mode an expected sequence ahead of the head is the
/// mismatch: there is no window to resolve or check.
#[test]
fn in_every_mode_an_expected_sequence_ahead_of_the_head_is_the_mismatch() {
    for mode in [ConflictMode::AggregateHandles, ConflictMode::Commutative] {
        let store = store_at_three();
        let orders = Orders::new(&store);
        let registry = Arc::new(registry_of(orders, mode, ConflictMode::Unspecified));
        let failure = handled(&registry, &store, expecting(ADD_ITEM, 5), None).expect_err("status");
        assert_eq!(mismatch_of(&failure), Some((5, 3)), "{mode:?}");
        assert!(orders.seen().is_empty(), "{mode:?}");
    }
}

/// C-1021: a window longer than the kernel's window cap is the mismatch,
/// before business code: the cap bounds what is read and handed.
#[test]
fn in_every_mode_a_window_longer_than_the_cap_is_the_mismatch() {
    for mode in [ConflictMode::AggregateHandles, ConflictMode::Commutative] {
        let store = store_at_three();
        let orders = Orders::new(&store);
        let registry = Arc::new(registry_of(orders, mode, ConflictMode::Unspecified));
        let failure =
            handled(&registry, &store, expecting(ADD_ITEM, 0), Some(2)).expect_err("a status");
        assert_eq!(mismatch_of(&failure), Some((0, 3)), "{mode:?}");
        assert!(orders.seen().is_empty(), "{mode:?}");
    }
}

/// The window cap is 1000 events unless configured (pipeline.md §5): a
/// window of 3 is handed whole.
#[test]
fn the_window_cap_is_a_thousand_events_by_default() {
    assert_eq!(crate::DEFAULT_WINDOW_CAP, 1000);
    let store = store_at_three();
    let orders = Orders::new(&store);
    let registry = Arc::new(registry_of(
        orders,
        ConflictMode::AggregateHandles,
        ConflictMode::Unspecified,
    ));
    handled(&registry, &store, expecting(ADD_ITEM, 0), None).unwrap();
    assert_eq!(orders.seen()[0].window.len(), 3);
}

/// Why: a host that sets the cap (AppBuilder::window_cap) must be able to
/// see the kernel it built took it; the kernel tells its cap, the default
/// until set.
#[test]
fn the_kernel_tells_the_window_cap_it_judges_by() {
    let store = store_at_three();
    let registry = Arc::new(registry_of(
        Orders::new(&store),
        ConflictMode::Unspecified,
        ConflictMode::Unspecified,
    ));
    let kernel = crate::Kernel::new(Settings::new(registry.clone()));
    assert_eq!(kernel.window_capped_at(), crate::DEFAULT_WINDOW_CAP);
    let capped = crate::Kernel::new(Settings::new(registry).window_cap(2));
    assert_eq!(capped.window_capped_at(), 2);
}

// ---------------------------------------------------------------- refusals

/// C-1022: a refusal the command declares is the business's answer, OK
/// and refused, nothing written.
#[test]
fn a_declared_refusal_is_answered_refused() {
    let store = store_at_three();
    let orders = Orders::refusing(&store, ORDER_CLOSED);
    let registry = Arc::new(registry_of(
        orders,
        ConflictMode::Unspecified,
        ConflictMode::Unspecified,
    ));
    let answer = handled(
        &registry,
        &store,
        command(order(), any(ADD_ITEM)).id(1),
        None,
    )
    .unwrap();
    let Answer::Refused(rejected) = answer else {
        panic!("refused");
    };
    assert_eq!(
        rejected.refusal_object().type_url,
        any(ORDER_CLOSED).type_url
    );
    assert_eq!(stored(&store), background_and(&[]));
}

/// Decision 14.124, C-0674: a refusal its command does not declare is the
/// handler's bug, INTERNAL `ANGZARR_REASON_UNDECLARED_REFUSAL` naming the
/// command and refusal types, never handed to the caller as a business
/// answer; and a command that declares no refusal cannot refuse.
#[test]
fn an_undeclared_refusal_is_internal_undeclared_refusal() {
    for (payload, refusal) in [(ADD_ITEM, OUT_OF_STOCK), (CHANGE_ADDRESS, ORDER_CLOSED)] {
        let store = store_at_three();
        let orders = Orders::refusing(&store, refusal);
        let registry = Arc::new(registry_of(
            orders,
            ConflictMode::Unspecified,
            ConflictMode::Unspecified,
        ));
        let book = command(order(), any(payload)).id(1);
        let failure = handled(&registry, &store, book, None).expect_err("a bug");
        let coded = coded(&failure);
        assert_eq!(coded.key, AngzarrReason::UndeclaredRefusal.as_str_name());
        assert_eq!(coded.code, Code::Internal);
        use crate::v1::reason_args;
        let arg = |name: &str| coded.args.get(name).cloned().unwrap_or_default();
        assert_eq!(arg(reason_args::COMMAND_TYPE), payload);
        assert_eq!(arg(reason_args::REFUSAL_TYPE), refusal);
        assert_eq!(stored(&store), background_and(&[]));
    }
}
