//! The host carries policy and projector children beside its aggregates.
//!
//! - A child that describes itself as a policy is a `PolicyService`, run
//!   by the kernel as any policy of its source; one that is a projector
//!   a `ProjectorService`, run after each commit of its source's
//!   events, its failures following the four classes (decision 14.37). A
//!   child that describes itself as nothing that is launched is refused at start.
//!
//! Each reader runs beside the call, as an App runs it
//! (`angzarr_embedded::testing::Attended`), and its failure, never the
//! call's, is read from what the host is told and from the dead letters.

use angzarr_embedded::Settings;
use angzarr_proto::time::SignedDuration;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_embedded::angzarr_bus;
use angzarr_embedded::angzarr_bus::Outcome;
use angzarr_embedded::angzarr_router::cpb;
use angzarr_embedded::angzarr_router::cpb::CommandHandlerService;
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::testing::Attended;
use angzarr_embedded::v1::{
    command_page, component_descriptor, AggregateDescriptor, ClientProvenance, CommandBook,
    CommandDescriptor, CommandPage, ComponentDescriptor, Cover, FactDescriptor, StateDescriptor,
    Uuid,
};
use angzarr_embedded::{
    Any, DeadLetterStore, EventStore, Failure, Kernel, Letter, OnRetryable, Registry, StreamRef,
    Timestamp, UpcasterReadiness,
};
use angzarr_ports::memory::MemoryStore;
use coded_diagnostic::Diagnostic;

use super::Host;
use crate::config::{ComponentConfig, Launch};
use crate::error::HostError;
use crate::fake_child::{
    aggregate, config, health, kind, mode, with, Entry, CONTROL_ENV, HEALTH_ENV, HOLD,
    HOLD_TOO_MUCH, INPUT_ENV, KIND_ENV, LOG_ENV, SEAT_RELEASED, SOCKETS,
};
use crate::hooks::Hooks;
use test_dir::TestFile;

fn root() -> Uuid {
    Uuid::from_bytes([0x0b; 16])
}

fn cover(aggregate: &str) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        root: Some(root()),
        edition: None,
    }
}

fn any(type_url: &str) -> Any {
    Any {
        type_url: type_url.to_string(),
        value: Default::default(),
    }
}

/// Command `n` to `aggregate`'s stream, as a client sends it.
fn send(aggregate: &str, n: u8, payload: Any) -> CommandBook {
    CommandBook {
        cover: Some(cover(aggregate)),
        page: Some(CommandPage {
            payload: Some(payload),
            provenance: Some(command_page::Provenance::Client(ClientProvenance {
                handling: None,
            })),
            command_id: Some(Uuid::from_bytes([n; 16])),
            ..CommandPage::default()
        }),
    }
}

fn sampled(n: u8) -> Timestamp {
    Timestamp::constant(i64::from(n), 0)
}

fn payloads(store: &MemoryStore, stream: &Cover) -> Vec<Option<Any>> {
    let stream = StreamRef::try_from(stream).unwrap();
    block_on(store.read(stream, 0, None))
        .unwrap()
        .pages
        .iter()
        .map(|p| angzarr_embedded::angzarr_router::page_event(p).cloned())
        .collect()
}

fn block_on<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(future)
}

/// An aggregate's descriptor, `name` in the aggregate `name` lowercased, its
/// state `state_type`.
fn descriptor(name: &str, state_type: &str) -> ComponentDescriptor {
    ComponentDescriptor {
        name: name.to_string(),
        program_version: format!("{name}-1"),
        kind: Some(component_descriptor::Kind::Aggregate(AggregateDescriptor {
            aggregate: name.to_lowercase(),
            state: Some(StateDescriptor {
                type_name: state_type.to_string(),
            }),
            commands: TABLE_SEATS.iter().map(|seat| seating(seat)).collect(),
            // The fact a remote policy's on_refused records, as it arrives.
            facts: vec![FactDescriptor {
                type_name: SEAT_RELEASED[1..].to_string(),
                emits: vec![SEAT_RELEASED[1..].to_string()],
            }],
            ..AggregateDescriptor::default()
        })),
    }
}

/// The table's commands, `/test.table.v1.Seat<X>` by `<X>`: each records
/// `Seated<X>` ([`Table`]).
const TABLE_SEATS: &[&str] = &["", "Big", "Break", "Refuse", "Down", "Flaky", "Stale"];

/// `Seat<X>` as the table's descriptor lists it, emitting `Seated<X>`.
fn seating(x: &str) -> CommandDescriptor {
    CommandDescriptor {
        type_name: format!("test.table.v1.Seat{x}"),
        emits: vec![format!("test.table.v1.Seated{x}")],
        ..CommandDescriptor::default()
    }
}

/// The payload of a command.
fn input(req: &cpb::HandleCall) -> Any {
    (req.command.page.as_ref())
        .and_then(|p| p.payload.clone())
        .unwrap_or_default()
}

/// The payload of a fact.
fn fact_input(req: &cpb::RecordCall) -> Any {
    (req.fact.page.as_ref())
        .and_then(|p| p.payload.clone())
        .unwrap_or_default()
}

fn one_event(payload: Any, program_version: &str) -> cpb::HandleResponse {
    cpb::HandleResponse {
        answer: Some(cpb::handle_response::Answer::Accepted(cpb::Accepted {
            events: vec![payload],
            state: None,
        })),
        program_version: program_version.to_string(),
        serialization: None,
    }
}

/// An in-process `table`: a command `/test.table.v1.Seat<X>` records
/// `/test.table.v1.Seated<X>`; a fact is recorded as it arrives.
struct Table;

impl CommandHandlerService for Table {
    fn handle<'a>(
        &'a self,
        req: &'a cpb::HandleCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move {
            let sent = input(req);
            let event = any(&sent.type_url.replacen("Seat", "Seated", 1));
            Ok(one_event(event, "Table-1"))
        })
    }

    fn record<'a>(
        &'a self,
        req: &'a cpb::RecordCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move {
            Ok(cpb::RecordResponse {
                accepted: Some(cpb::Accepted {
                    events: vec![fact_input(req)],
                    state: None,
                }),
                program_version: "Table-1".to_string(),
                serialization: None,
            })
        })
    }
}

/// An in-process `wallet`: `Hold` records `Held`; `HoldTooMuch` is
/// refused with the typed refusal [`INSUFFICIENT`], which it declares
/// ([`wallet_descriptor`]).
struct Wallet;

const HELD: &str = "/test.wallet.v1.Held";
const INSUFFICIENT: &str = "/test.wallet.v1.Insufficient";

impl CommandHandlerService for Wallet {
    fn handle<'a>(
        &'a self,
        req: &'a cpb::HandleCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move {
            if input(req).type_url == HOLD_TOO_MUCH {
                return Ok(cpb::HandleResponse {
                    answer: Some(cpb::handle_response::Answer::Refused(any(INSUFFICIENT))),
                    program_version: "Wallet-1".to_string(),
                    serialization: None,
                });
            }
            Ok(one_event(any(HELD), "Wallet-1"))
        })
    }

    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move { unreachable!("the wallet takes no facts") })
    }
}

/// [`Wallet`]'s descriptor: `HoldTooMuch` declares [`INSUFFICIENT`].
fn wallet_descriptor() -> ComponentDescriptor {
    let mut described = descriptor("Wallet", "test.wallet.v1.State");
    if let Some(component_descriptor::Kind::Aggregate(aggregate)) = described.kind.as_mut() {
        aggregate.commands = vec![
            CommandDescriptor {
                type_name: HOLD_TOO_MUCH[1..].to_string(),
                refuses: vec![INSUFFICIENT[1..].to_string()],
                ..CommandDescriptor::default()
            },
            CommandDescriptor {
                type_name: HOLD[1..].to_string(),
                emits: vec![HELD[1..].to_string()],
                ..CommandDescriptor::default()
            },
        ];
    }
    described
}

/// A fresh call log for a fake policy or projector, by test, removed with
/// its directory when the guard drops.
fn log_file(test: &str) -> TestFile {
    TestFile::new("angzarr-fake", &format!("{test}.log"))
}

fn log_lines(path: &Path) -> Vec<String> {
    crate::disk::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(str::to_string)
        .collect()
}

// ---------------------------------------------------------------------
// A remote policy.
// ---------------------------------------------------------------------

/// A remote policy `table-wallet`, from `table` to
/// `wallet`, logging its calls to `log`.
fn policy_aggregate(log: &Path) -> Entry {
    with(
        aggregate("table-wallet", "table-wallet", mode::SERVE),
        &[
            (KIND_ENV, kind::POLICY),
            (INPUT_ENV, "table"),
            (LOG_ENV, log.to_str().unwrap()),
        ],
    )
}

/// A child that describes itself as a policy is handed back as a
/// policy (named by its descriptor, its sources its descriptor's inputs,
/// what it sends its descriptor's), never as an aggregate.
#[test]
fn a_policy_child_comes_up_as_a_policy_not_an_aggregate() {
    let log = log_file("policy-comes-up");
    let host = Host::start_blocking(config(vec![policy_aggregate(&log)])).expect("the host starts");

    let policy = host
        .policy("table-wallet")
        .expect("handed back as a policy");
    let Some(component_descriptor::Kind::Policy(declared)) = policy.descriptor().kind else {
        panic!("a policy's descriptor");
    };
    assert_eq!(declared.input_aggregates, ["table"]);
    assert_eq!(
        declared.sends,
        [
            "test.wallet.v1.Hold",
            "test.wallet.v1.HoldTooMuch",
            "test.table.v1.SeatReleased"
        ],
        "its descriptor's sends, which the kernel holds its outputs to"
    );
    assert_eq!(policy.configured(), "table-wallet");
    assert_eq!(policy.descriptor().name, "table-wallet");
    assert!(format!("{policy:?}").contains("table-wallet"), "{policy:?}");
    assert!(
        host.handler("table-wallet").is_none(),
        "a policy is not an aggregate"
    );
    host.shutdown_blocking();
}

/// The kernel runs the remote policy on its source's events: the table's
/// `Seated` reaches the child, whose `Hold` the wallet records.
#[test]
fn a_remote_policy_turns_its_sources_events_into_commands_through_the_kernel() {
    let log_path = log_file("policy-commands");
    let host =
        Host::start_blocking(config(vec![policy_aggregate(&log_path)])).expect("the host starts");
    let mut registry = Registry::new();
    registry
        .command_handler("table", Table, descriptor("Table", "test.table.v1.State"))
        .unwrap();
    registry
        .command_handler("wallet", Wallet, wallet_descriptor())
        .unwrap();
    host.register(&mut registry)
        .expect("a policy child registers as a policy");
    let registry = Arc::new(registry);
    let store = MemoryStore::new();
    let kernel = Attended::new(Kernel::new(Settings::new(registry.clone())));

    block_on(kernel.handle_any(
        &store,
        send("table", 1, any("/test.table.v1.Seat")),
        sampled(1),
    ))
    .expect("handled");

    assert_eq!(
        log_lines(&log_path),
        ["handle /test.table.v1.Seated"],
        "the child saw the event"
    );
    assert_eq!(payloads(&store, &cover("wallet")), [Some(any(HELD))]);
    assert_eq!(letters(&store), []);
    host.shutdown_blocking();
}

/// The wallet refuses the remote policy's command: the kernel calls the
/// child's OnRefused with the refusal (the typed refusal included), and
/// the fact it answers lands on the table's stream, the trigger's. The
/// wallet records nothing.
#[test]
fn a_refusal_of_a_remote_policys_command_is_answered_by_its_on_refused() {
    let log_path = log_file("policy-refused");
    let host =
        Host::start_blocking(config(vec![policy_aggregate(&log_path)])).expect("the host starts");
    let mut registry = Registry::new();
    registry
        .command_handler("table", Table, descriptor("Table", "test.table.v1.State"))
        .unwrap();
    registry
        .command_handler("wallet", Wallet, wallet_descriptor())
        .unwrap();
    host.register(&mut registry)
        .expect("a policy child registers as a policy");
    let registry = Arc::new(registry);
    let store = MemoryStore::new();
    let kernel = Attended::new(Kernel::new(Settings::new(registry.clone())));

    let handled = block_on(kernel.handle_any(
        &store,
        send("table", 1, any("/test.table.v1.SeatBig")),
        sampled(1),
    ));

    assert!(
        log_lines(&log_path).contains(&format!("refused {INSUFFICIENT}")),
        "OnRefused got the typed refusal: {:?}",
        log_lines(&log_path)
    );
    let released = Any {
        type_url: SEAT_RELEASED.to_string(),
        value: HOLD_TOO_MUCH.as_bytes().to_vec().into(),
    };
    assert_eq!(
        payloads(&store, &cover("table")),
        [Some(any("/test.table.v1.SeatedBig")), Some(released)]
    );
    assert!(payloads(&store, &cover("wallet")).is_empty());
    assert!(
        handled.is_ok(),
        "the refusal was answered: {:?}",
        handled.err()
    );
    host.shutdown_blocking();
}

// ---------------------------------------------------------------------
// A remote projector.
// ---------------------------------------------------------------------

/// A remote projector `table-view`, of `table`,
/// logging its calls to `log`.
fn projector_aggregate(log: &Path) -> Entry {
    with(
        aggregate("table-view", "table-view", mode::SERVE),
        &[
            (KIND_ENV, kind::PROJECTOR),
            (INPUT_ENV, "table"),
            (LOG_ENV, log.to_str().unwrap()),
        ],
    )
}

/// The host, the in-process table and the remote projector, registered.
fn projected(log_path: &Path) -> (Host, Arc<Registry>) {
    let host =
        Host::start_blocking(config(vec![projector_aggregate(log_path)])).expect("the host starts");
    let mut registry = Registry::new();
    registry
        .command_handler("table", Table, descriptor("Table", "test.table.v1.State"))
        .unwrap();
    host.register(&mut registry)
        .expect("a projector child registers as a projector");
    let registry = Arc::new(registry);
    (host, registry)
}

/// Retrying quickly, so the tests are.
fn quick() -> OnRetryable {
    OnRetryable {
        max_retries: 3,
        max_race_runs: angzarr_embedded::DEFAULT_RACE_RUNS,
        backoff: angzarr_embedded::Backoff {
            initial: SignedDuration::from_millis(5),
            multiplier: 1.0,
            max: SignedDuration::from_millis(5),
            jitter: 0.0,
        },
    }
}

/// `kind: projector` launches a `ProjectorService` child, handed back as
/// a projector of its descriptor's inputs, never as an aggregate.
#[test]
fn a_projector_child_comes_up_as_a_projector_not_an_aggregate() {
    let log = log_file("projector-comes-up");
    let host =
        Host::start_blocking(config(vec![projector_aggregate(&log)])).expect("the host starts");

    let projector = host
        .projector("table-view")
        .expect("handed back as a projector");
    assert_eq!(projector.descriptor().name, "table-view");
    assert_eq!(projector.sources(), ["table"]);
    assert_eq!(projector.configured(), "table-view");
    assert!(
        format!("{projector:?}").contains("table-view"),
        "{projector:?}"
    );
    assert!(
        host.handler("table-view").is_none(),
        "a projector is not an aggregate"
    );
    host.shutdown_blocking();
}

/// The kernel runs the remote projector after the commit, on its source's
/// events.
#[test]
fn a_remote_projector_receives_its_sources_committed_events() {
    let log_path = log_file("projector-receives");
    let (host, registry) = projected(&log_path);
    let store = MemoryStore::new();
    let kernel = Attended::new(Kernel::new(Settings::new(registry.clone())));

    block_on(kernel.handle_any(
        &store,
        send("table", 1, any("/test.table.v1.Seat")),
        sampled(1),
    ))
    .expect("handled");

    assert_eq!(log_lines(&log_path), ["handle /test.table.v1.Seated"]);
    host.shutdown_blocking();
}

/// child-protocol.md section 8: an event that is committed while the child's connection is
/// closed waits, and is handled once the same child is connected to again.
///
/// Why: the component stayed out of work for good, and every event after it with it.
#[test]
fn an_event_that_waited_for_a_closed_connection_goes_on_with_the_same_child() {
    let log_path = log_file("projector-closed");
    let socket = TestFile::new("angzarr-ctl", "p.sock");
    let control = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    let mut projector = projector_aggregate(&log_path);
    let told = socket.to_str().unwrap().to_string();
    (projector.1.env).insert(CONTROL_ENV.to_string(), told);
    let mut config = config(vec![projector]);
    // Long enough for the event to be committed before the child is dialled.
    config.supervision.start_poll_ms = 200u64.try_into().unwrap();
    let (applied, acted) = std::sync::mpsc::channel();
    let hooks = Hooks {
        applied: Some(applied),
        ..Hooks::default()
    };
    let host = Host::start_with(config, Path::new(SOCKETS), hooks).expect("the host starts");
    let mut registry = Registry::new();
    registry
        .command_handler("table", Table, descriptor("Table", "test.table.v1.State"))
        .unwrap();
    host.register(&mut registry).unwrap();
    let (mut fake, _) = control.accept().unwrap();
    let store = Arc::new(MemoryStore::new());
    let runtime = crate::fake_child::runtime();
    let spawn = crate::TokioSpawn::new(runtime.handle().clone());
    let app = crate::App::builder(Arc::clone(&store), registry, crate::TokioTime::new())
        .host(host)
        .spawn_on(Arc::new(spawn))
        .on_retryable(quick());
    let app = runtime.block_on(app.start()).expect("it starts");
    let acted = || acted.recv_timeout(Duration::from_secs(20));
    assert_eq!(acted(), Ok(true), "it came up");

    std::io::Write::write_all(&mut fake, &[crate::fake_child::CLOSE]).unwrap();
    assert_eq!(acted(), Ok(false), "its connection closed");
    let seat = send("table", 1, any("/test.table.v1.Seat"));
    runtime.block_on(app.handle(seat)).expect("handled");
    assert_eq!(acted(), Ok(true), "connected to again");
    let quiet = runtime
        .block_on(async { tokio::time::timeout(Duration::from_secs(20), app.quiet()).await });
    quiet.expect("nothing waits any more");
    assert_eq!(log_lines(&log_path), ["handle /test.table.v1.Seated"]);
    assert_eq!(letters(&store), []);
    runtime.block_on(app.shutdown(Duration::ZERO));
}

/// A projector's bug (INTERNAL: bug, fatal) is never retried: the call
/// fails after the commit (the events stay), naming the projector and the
/// child's code, and the bug is dead-lettered.
#[test]
fn a_remote_projectors_bug_is_fatal_not_retried_and_dead_lettered() {
    let log_path = log_file("projector-bug");
    let (host, registry) = projected(&log_path);
    let store = MemoryStore::new();
    let reports = Reports::new();
    let kernel = Attended::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(quick()),
    ))
    .told(reports.told());

    let handled = block_on(kernel.handle_any(
        &store,
        send("table", 1, any("/test.table.v1.SeatBreak")),
        sampled(1),
    ));

    assert_eq!(
        log_lines(&log_path),
        ["handle /test.table.v1.SeatedBreak"],
        "called once"
    );
    assert!(
        handled.is_ok(),
        "the call's own answer: {:?}",
        handled.err()
    );
    assert!(
        !payloads(&store, &cover("table")).is_empty(),
        "the events stay committed"
    );
    let failures = reports.failed();
    assert_eq!(
        outcomes(&failures),
        [Outcome::Tried, Outcome::DeadLettered { behind: false }]
    );
    assert_eq!(failures[0].subscription, "table-view");
    assert!(
        failures[0].cause.to_string().contains("PROJECTOR_BROKE"),
        "{}",
        failures[0].cause
    );
    lettered(&store, "PROJECTOR_BROKE", 1);
    host.shutdown_blocking();
}

/// A projector has no business refusal (decision 14.41): a business
/// status from one (FAILED_PRECONDITION) is its bug, dead-lettered as a
/// fatal one, never retried.
#[test]
fn a_remote_projectors_business_status_is_its_bug() {
    let log_path = log_file("projector-business");
    let (host, registry) = projected(&log_path);
    let store = MemoryStore::new();
    let reports = Reports::new();
    let kernel = Attended::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(quick()),
    ))
    .told(reports.told());

    let handled = block_on(kernel.handle_any(
        &store,
        send("table", 1, any("/test.table.v1.SeatRefuse")),
        sampled(1),
    ));

    assert_eq!(
        log_lines(&log_path),
        ["handle /test.table.v1.SeatedRefuse"],
        "called once"
    );
    assert!(
        handled.is_ok(),
        "the call's own answer: {:?}",
        handled.err()
    );
    let failures = reports.failed();
    assert_eq!(
        outcomes(&failures),
        [Outcome::Tried, Outcome::DeadLettered { behind: false }]
    );
    assert!(
        failures[0].cause.to_string().contains("VIEW_REFUSED"),
        "{}",
        failures[0].cause
    );
    lettered(&store, "VIEW_REFUSED", 1);
    host.shutdown_blocking();
}

/// A retryable failure that keeps failing is retried up to the cap, then the
/// event is dead-lettered, each call counted.
#[test]
fn a_remote_projectors_retryable_failure_is_dead_lettered_at_the_cap() {
    let log_path = log_file("projector-cap");
    let (host, registry) = projected(&log_path);
    let store = MemoryStore::new();
    let reports = Reports::new();
    let kernel = Attended::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(quick()),
    ))
    .told(reports.told());

    let handled = block_on(kernel.handle_any(
        &store,
        send("table", 1, any("/test.table.v1.SeatDown")),
        sampled(1),
    ));

    assert_eq!(
        log_lines(&log_path).len(),
        4,
        "the first call and three retries"
    );
    assert!(
        handled.is_ok(),
        "the call's own answer: {:?}",
        handled.err()
    );
    let failures = reports.failed();
    let tried = [Outcome::Tried; 4];
    assert_eq!(outcomes(&failures)[..4], tried);
    assert_eq!(
        outcomes(&failures)[4..],
        [Outcome::DeadLettered { behind: false }]
    );
    lettered(&store, "VIEW_DB_DOWN", 4);
    host.shutdown_blocking();
}

/// What became of each of `failures`, in the order told.
fn outcomes(failures: &[angzarr_bus::Failed]) -> Vec<Outcome> {
    failures.iter().map(|failed| failed.outcome).collect()
}

/// Every letter `store` holds.
fn letters(store: &MemoryStore) -> Vec<Letter> {
    block_on(store.letters(None, None, None, 10)).expect("read")
}

/// `store`'s one letter is the projector's, for the child's own `key` as it
/// answered it, `failures` calls counted.
#[track_caller]
fn lettered(store: &MemoryStore, key: &str, failures: u32) {
    let [letter] = &letters(store)[..] else {
        panic!("one letter: {:?}", letters(store));
    };
    let angzarr_embedded::Why::Reasons(reasons) = &letter.latest.why else {
        panic!("a reason: {letter:?}");
    };
    let [reason] = &reasons.items[..] else {
        panic!("one reason: {reasons:?}");
    };
    assert_eq!(
        (letter.handler.as_str(), letter.handler_kind),
        ("table-view", angzarr_embedded::v1::ComponentKind::Projector)
    );
    assert_eq!((reason.code.as_str(), letter.failures), (key, failures));
}

// ---------------------------------------------------------------------
// The kind a child describes itself as.
// ---------------------------------------------------------------------

/// Why: an ingester sends and is never called, so one that is launched here would be a
/// component that nothing becomes of; a host that is attached to one takes it.
#[test]
fn a_launched_ingester_is_refused() {
    let ingester = aggregate("feed", "feed", mode::SERVE);
    let ingester = with(ingester, &[(KIND_ENV, kind::INGESTER)]);
    assert_eq!(
        Host::start_blocking(config(vec![ingester])).err(),
        Some(HostError::Descriptor {
            aggregate: "feed".to_string(),
            cause: angzarr_embedded::Misconfigured::DescriptorNoKind {
                component: "feed".to_string(),
            },
        })
    );
}

/// Why: an upcaster stands in its component's entry. One with an entry of its own would be
/// refused as a component of no kind, which says neither what is wrong nor what to write.
#[test]
fn an_upcaster_with_an_entry_of_its_own_is_told_where_it_belongs() {
    let upcaster = aggregate("order-upcaster", "agg-order-upcaster", mode::SERVE);
    let env = [
        (KIND_ENV, kind::UPCASTER),
        (crate::fake_child::NAME_ENV, "agg-order"),
    ];
    let upcaster = with(upcaster, &env);
    let refused = Host::start_blocking(config(vec![upcaster])).err().unwrap();
    assert_eq!(
        refused,
        HostError::UpcasterApart {
            aggregate: "agg-order-upcaster".to_string(),
            component: "agg-order".to_string(),
        }
    );
    let told = format!("{refused:?}");
    assert!(told.contains("`components.agg-order-upcaster`"), "{told}");
    assert!(told.contains("under `agg-order`'s `upcaster:`"), "{told}");
}

/// Why: whoever says where a program starts, and not which, has forgotten the `launch`: the
/// component would be looked for in the application's own program, and what he wrote would
/// do nothing. It is told before any child starts.
#[test]
fn what_goes_with_a_launch_is_refused_without_one() {
    let (name, mut entry) = crate::fake_child::in_program("agg-order");
    entry.dir = Some("order".into());
    let refused = Host::start_blocking(config(vec![(name, entry)])).err();
    let refused = refused.expect("nothing is launched there");
    assert_eq!(
        refused,
        HostError::NoLaunch {
            aggregate: "agg-order".to_string(),
            setting: "dir",
        }
    );
    let told = format!("{refused:?}");
    assert!(told.contains("`components.agg-order.dir`"), "{told}");
    assert!(told.contains("`launch`"), "{told}");
}

/// A policy or projector child that names no input aggregate is refused at
/// start by the kernel's validation of its descriptor, under the spec's key
/// (C-0747; decision 14.55): there is no wildcard aggregate.
#[test]
fn a_reader_child_with_no_input_is_refused_under_its_key() {
    use coded_diagnostic::Diagnostic;
    let policy_log = log_file("policy-no-input");
    let projector_log = log_file("projector-no-input");
    let mut policy = policy_aggregate(&policy_log);
    policy.1.env.remove(INPUT_ENV);
    let mut projector = projector_aggregate(&projector_log);
    projector.1.env.remove(INPUT_ENV);
    for (child, name, kind) in [
        (policy, "table-wallet", "COMPONENT_KIND_POLICY"),
        (projector, "table-view", "COMPONENT_KIND_PROJECTOR"),
    ] {
        let refused = Host::start_blocking(config(vec![child])).err();
        let Some(HostError::Descriptor { aggregate, cause }) = &refused else {
            panic!("refused for its descriptor: {refused:?}");
        };
        assert_eq!(aggregate, name);
        assert_eq!(cause.code(), "ANGZARR_REASON_NO_INPUT_AGGREGATE");
        assert_eq!(
            cause,
            &angzarr_embedded::Misconfigured::NoInputAggregate {
                component: if name == "table-wallet" {
                    "table-wallet"
                } else {
                    "table-view"
                }
                .to_string(),
                kind: kind.to_string(),
            }
        );
    }
}

/// A projector's retryable bug (UNAVAILABLE) is retried under the
/// kernel's backoff: the second call succeeds, and the call is answered.
#[test]
fn a_remote_projectors_retryable_status_is_retried() {
    let log_path = log_file("projector-retry-Flaky");
    let (host, registry) = projected(&log_path);
    let store = MemoryStore::new();
    let kernel = Attended::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(quick()),
    ));

    let handled = block_on(kernel.handle_any(
        &store,
        send("table", 1, any("/test.table.v1.SeatFlaky")),
        sampled(1),
    ));

    let line = "handle /test.table.v1.SeatedFlaky".to_string();
    assert_eq!(log_lines(&log_path), [line.clone(), line], "retried once");
    assert!(handled.is_ok(), "{:?}", handled.err());
    assert_eq!(letters(&store), []);
    host.shutdown_blocking();
}

/// ABORTED is the coordinator's alone (the owner's ruling Q1): a remote
/// projector answering it has a bug, dead-lettered at once as its
/// handler's, never retried as a race would be.
#[test]
fn a_remote_projectors_own_aborted_is_its_bug_never_retried() {
    let log_path = log_file("projector-retry-Stale");
    let (host, registry) = projected(&log_path);
    let store = MemoryStore::new();
    let reports = Reports::new();
    let kernel = Attended::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(quick()),
    ))
    .told(reports.told());

    let handled = block_on(kernel.handle_any(
        &store,
        send("table", 2, any("/test.table.v1.SeatStale")),
        sampled(2),
    ));

    let line = "handle /test.table.v1.SeatedStale".to_string();
    assert_eq!(log_lines(&log_path), [line], "never run again");
    assert!(
        handled.is_ok(),
        "the call's own answer: {:?}",
        handled.err()
    );
    let told = outcomes(&reports.failed());
    assert_eq!(
        told,
        [Outcome::Tried, Outcome::DeadLettered { behind: false }]
    );
    lettered(&store, "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR", 1);
    host.shutdown_blocking();
}

/// The host validates a child's descriptor at start (decision 14.42,
/// C-0687): a policy child whose descriptor names no input aggregate is
/// refused, naming the component and the reason, and no child is left
/// running.
#[test]
fn a_policy_child_with_no_input_aggregate_is_refused_at_start() {
    let log = log_file("policy-no-input");
    let mut policy = policy_aggregate(&log);
    policy.1.env.remove(INPUT_ENV);
    let refused = Host::start_blocking(config(vec![policy])).err();
    assert_eq!(
        refused,
        Some(HostError::Descriptor {
            aggregate: "table-wallet".to_string(),
            cause: angzarr_embedded::Misconfigured::NoInputAggregate {
                component: "table-wallet".to_string(),
                kind: "COMPONENT_KIND_POLICY".to_string(),
            },
        })
    );
}

/// The entry of the `Table` component, which is in the program and has a sidecar
/// (decision 14.39), its child given `env` besides,
/// launched by the host and serving `UpcasterService`, described as the
/// upcaster of `Table` (decision 14.155).
fn table_upcast(env: &[(&str, &str)]) -> Entry {
    let kind = [(KIND_ENV, kind::UPCASTER)];
    let (name, child) = with(with(aggregate("table", "Table", mode::SERVE), &kind), env);
    let entry = ComponentConfig {
        upcaster: Some(Launch {
            command: child.launch.unwrap_or_default(),
            dir: None,
            env: child.env,
            inherit_env: false,
        }),
        ..ComponentConfig::default()
    };
    (name, entry)
}

/// The host, the in-process table and the table's remote upcaster,
/// registered.
fn upcast() -> (Host, Arc<Registry>) {
    let host = Host::start_blocking(config(vec![table_upcast(&[])])).expect("the host starts");
    let mut registry = Registry::new();
    registry
        .command_handler("table", Table, descriptor("Table", "test.table.v1.State"))
        .unwrap();
    host.register(&mut registry)
        .expect("an upcaster registers as its aggregate's sidecar");
    let registry = Arc::new(registry);
    (host, registry)
}

/// An entry's `upcaster` launches an `UpcasterService` child, handed back as
/// its component's sidecar, never as an aggregate.
#[test]
fn an_upcaster_child_comes_up_as_its_aggregates_sidecar() {
    let host = Host::start_blocking(config(vec![table_upcast(&[])])).expect("the host starts");
    let upcaster = host
        .upcaster("Table-upcaster")
        .expect("handed back as an upcaster");
    assert_eq!(upcaster.configured(), "Table-upcaster");
    assert_eq!(upcaster.upcasts(), "Table");
    let shown = format!("{upcaster:?}");
    assert!(
        shown.contains("Table-upcaster") && shown.contains("\"Table\""),
        "{shown}"
    );
    assert!(host.handler("Table-upcaster").is_none(), "not an aggregate");
    assert!(host.upcaster("Table").is_none());
}

/// A remote upcaster sidecar upcasts its aggregate's inputs before the kernel
/// dispatches them (decision 14.39): an old `Sit` reaches the in-process
/// table as the current `Seat`, which it records as `Seated`.
#[test]
fn a_remote_upcaster_upcasts_its_aggregates_inputs_before_dispatch() {
    let (_host, registry) = upcast();
    let store = MemoryStore::new();
    let kernel = Attended::new(Kernel::new(Settings::new(registry.clone())));
    block_on(kernel.handle_any(
        &store,
        send("table", 1, any("/test.table.v0.Sit")),
        sampled(1),
    ))
    .expect("handled");
    assert_eq!(
        payloads(&store, &cover("table")),
        [Some(any("/test.table.v1.Seated"))]
    );
}

/// A sidecar that dies mid-call is not serving (C-0681): the input is not
/// delivered, and its caller is answered to retry.
#[test]
fn a_remote_upcaster_that_is_down_is_retryable() {
    let (_host, registry) = upcast();
    let store = MemoryStore::new();
    let kernel = Kernel::new(Settings::new(registry.clone()).on_retryable(OnRetryable {
        max_retries: 0,
        ..OnRetryable::default()
    }));
    let failure = block_on(kernel.handle_any(
        &store,
        send("table", 1, any("/test.table.v0.Die")),
        sampled(1),
    ))
    .expect_err("not delivered");
    assert!(
        matches!(
            &failure,
            Failure::Kernel(angzarr_embedded::KernelError::Upcast {
                error: angzarr_embedded::UpcastError::Unavailable { .. },
                ..
            })
        ),
        "{failure:?}"
    );
    assert_eq!(failure.recovery(), angzarr_embedded::Recovery::Retry);
    let Failure::Kernel(angzarr_embedded::KernelError::Upcast {
        error: angzarr_embedded::UpcastError::Unavailable { cause, .. },
        ..
    }) = &failure
    else {
        unreachable!()
    };
    assert!(
        cause
            .args()
            .iter()
            .any(|(name, arg)| *name == "aggregate" && format!("{arg:?}") == "Str(\"table\")"),
        "the sidecar's aggregate: {cause:?}"
    );
    assert!(payloads(&store, &cover("table")).is_empty());
}

/// A rule the sidecar fails on is a bug (decision 14.39, 5.8): the
/// upcast's failure, naming the rule's reason, never retried.
#[test]
fn a_remote_upcasters_failing_rule_is_a_bug() {
    let (_host, registry) = upcast();
    let store = MemoryStore::new();
    let failure = block_on(Kernel::new(Settings::new(registry.clone())).handle_any(
        &store,
        send("table", 1, any("/test.table.v0.Bad")),
        sampled(1),
    ))
    .expect_err("not delivered");
    let Failure::Kernel(angzarr_embedded::KernelError::Upcast {
        error: angzarr_embedded::UpcastError::Rule { source, error },
        ..
    }) = &failure
    else {
        panic!("the rule's failure: {failure:?}");
    };
    assert_eq!(source, "test.table.v0.Bad");
    // The child's own code, verbatim (decision 14.60), with its args.
    assert_eq!(
        error.code(),
        "UPCAST_RULE_BROKE",
        "the child's reason: {error:?}"
    );
    assert_eq!(failure.recovery(), angzarr_embedded::Recovery::Bug);
}

/// Whether `failure` is the upcast's `Unavailable`: the sidecar is not
/// serving (C-0681).
fn not_serving<R>(failure: &Failure<R>) -> bool {
    matches!(
        failure,
        Failure::Kernel(angzarr_embedded::KernelError::Upcast {
            error: angzarr_embedded::UpcastError::Unavailable { .. },
            ..
        })
    )
}

/// A sidecar is up only while its gRPC health reports SERVING (decision
/// 14.39) and it is described (decision 14.155): one that connects but
/// reports NOT_SERVING is handed back, undescribed, and nothing that needs
/// it is delivered (C-0681); once it turns SERVING it is described and
/// used; once it turns NOT_SERVING again its description is withdrawn, to
/// be described again when it comes back (C-1113). Each turn is forced through the fake's
/// control socket, and the supervisor's acting on it awaited, never
/// polled for: the timeout is a safety net, never the way the test passes.
#[test]
fn a_sidecar_is_up_only_while_its_health_reports_serving() {
    let socket = TestFile::new("angzarr-ctl", "c.sock");
    let control = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    let sidecar = table_upcast(&[
        (HEALTH_ENV, health::NOT_SERVING),
        (CONTROL_ENV, socket.to_str().unwrap()),
    ]);
    let (applied, acted) = std::sync::mpsc::channel();
    let hooks = Hooks {
        applied: Some(applied),
        ..Hooks::default()
    };
    let host = Host::start_with(config(vec![sidecar]), Path::new(SOCKETS), hooks)
        .expect("the host starts");
    let mut registry = Registry::new();
    registry
        .command_handler("table", Table, descriptor("Table", "test.table.v1.State"))
        .unwrap();
    host.register(&mut registry).unwrap();
    let registry = Arc::new(registry);
    let (mut fake, _) = control.accept().unwrap();
    let _ = crate::disk::remove_file(&socket);
    let store = MemoryStore::new();
    let kernel = Kernel::new(Settings::new(registry.clone()).on_retryable(OnRetryable {
        max_retries: 0,
        ..OnRetryable::default()
    }));
    // Command `n`, an old `Sit`, to the table: how it failed, if it did.
    let sit = |n| {
        block_on(kernel.handle_any(
            &store,
            send("table", n, any("/test.table.v0.Sit")),
            sampled(n),
        ))
        .err()
    };
    let mut turned = |status: &[u8]| {
        use std::io::Write;
        if !status.is_empty() {
            fake.write_all(status).unwrap();
        }
        acted.recv_timeout(Duration::from_secs(20))
    };

    let readiness = || registry.catalog().upcaster_readiness("table");
    assert_eq!(turned(b""), Ok(false), "came up NOT_SERVING");
    assert_eq!(readiness(), Some(UpcasterReadiness::Undescribed));
    let refused = sit(1).expect("not delivered");
    assert!(not_serving(&refused), "{refused:?}");
    assert_eq!(refused.recovery(), angzarr_embedded::Recovery::Retry);
    assert!(payloads(&store, &cover("table")).is_empty());

    assert_eq!(turned(b"1"), Ok(true), "turned SERVING");
    assert_eq!(readiness(), Some(UpcasterReadiness::Ready), "described");
    let delivered = sit(2);
    assert!(delivered.is_none(), "delivered, upcast: {delivered:?}");
    assert_eq!(
        payloads(&store, &cover("table")),
        [Some(any("/test.table.v1.Seated"))]
    );

    assert_eq!(turned(b"0"), Ok(false), "turned NOT_SERVING");
    assert_eq!(
        readiness(),
        Some(UpcasterReadiness::Undescribed),
        "withdrawn"
    );
    let refused = sit(3).expect("not delivered");
    assert!(not_serving(&refused), "{refused:?}");
    assert_eq!(payloads(&store, &cover("table")).len(), 1);

    assert_eq!(turned(b"1"), Ok(true), "back SERVING");
    assert_eq!(
        readiness(),
        Some(UpcasterReadiness::Ready),
        "described again"
    );
}

/// Why (C-0681, BUS-AWAY-001): an operator is told that old events wait, once for each
/// outage, and not of a sidecar that is only starting or gone for a moment.
#[test]
fn a_sidecar_that_stays_away_is_alerted_once_for_one_outage() {
    let socket = TestFile::new("angzarr-ctl", "a.sock");
    let control = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    let sidecar = table_upcast(&[
        (HEALTH_ENV, health::NOT_SERVING),
        (CONTROL_ENV, socket.to_str().unwrap()),
    ]);
    let (applied, acted) = std::sync::mpsc::channel();
    let (judged, checked) = std::sync::mpsc::channel();
    let clock = crate::clock::ManualClock::drawing(0.5);
    let logged = angzarr_embedded::testing::Logged::new();
    let hooks = Hooks {
        applied: Some(applied),
        judged: Some(judged),
        clock: Some(clock.clone()),
        logged: Some(logged.clone()),
        ..Hooks::default()
    };
    let mut config = config(vec![sidecar]);
    // It is not launched again for its health.
    config.supervision.unhealthy_grace_ms = 3_600_000;
    config.supervision.health_check_interval_ms = 1_000u64.try_into().unwrap();
    let interval = Duration::from_secs(1);
    let host = Host::start_with(config, Path::new(SOCKETS), hooks).expect("the host starts");
    let mut registry = Registry::new();
    registry
        .command_handler("table", Table, descriptor("Table", "test.table.v1.State"))
        .unwrap();
    host.register(&mut registry).unwrap();
    let (mut fake, _) = control.accept().unwrap();
    let _ = crate::disk::remove_file(&socket);
    let safely = Duration::from_secs(20);
    let alerts = || logged.of(angzarr_embedded::log::UPCASTER).len();
    // Each goes on once its check is judged. One still under way as the sidecar comes and
    // goes would find it away, and tell of the next outage before that one's first check.
    let checks = |until: &dyn Fn(usize) -> bool| {
        let done = (0..100).any(|passed| {
            clock.advance_ending(interval);
            checked.recv_timeout(safely).expect("a check is judged");
            until(passed)
        });
        assert!(done, "after {} alerts", alerts());
    };
    let mut turned = |status: &[u8]| {
        use std::io::Write;
        fake.write_all(status).unwrap();
        acted.recv_timeout(safely)
    };

    assert_eq!(acted.recv_timeout(safely), Ok(false), "came up NOT_SERVING");
    assert_eq!(alerts(), 0, "it is starting");
    checks(&|_| alerts() == 1);
    checks(&|passed| passed == 5);
    assert_eq!(alerts(), 1);
    assert_eq!(turned(b"1"), Ok(true));
    assert_eq!(turned(b"0"), Ok(false));
    assert_eq!(alerts(), 1, "it may be back at once");
    checks(&|_| alerts() == 2);
}

/// A sidecar's description is held to its aggregate's (decision 14.155,
/// C-1114): a table that no longer has the `Seat` the sidecar's rules end
/// in refuses it, the sidecar unreachable and the old `Sit` not
/// delivered, retryable as any unreachable sidecar's is.
#[test]
fn a_sidecar_whose_rules_end_in_no_type_of_its_aggregate_is_refused() {
    let host = Host::start_blocking(config(vec![table_upcast(&[])])).expect("the host starts");
    let mut registry = Registry::new();
    let mut table = descriptor("Table", "test.table.v1.State");
    if let Some(component_descriptor::Kind::Aggregate(aggregate)) = table.kind.as_mut() {
        aggregate
            .commands
            .retain(|c| c.type_name != "test.table.v1.Seat");
    }
    registry.command_handler("table", Table, table).unwrap();
    host.register(&mut registry).unwrap();
    let registry = Arc::new(registry);
    let Some(UpcasterReadiness::Refused(refusal)) = registry.catalog().upcaster_readiness("table")
    else {
        panic!(
            "refused: {:?}",
            registry.catalog().upcaster_readiness("table")
        );
    };
    assert_eq!(refusal.code(), "ANGZARR_REASON_UPCAST_CHAIN_NOT_CURRENT");
    let store = MemoryStore::new();
    let failure = block_on(Kernel::new(Settings::new(registry.clone())).handle_any(
        &store,
        send("table", 1, any("/test.table.v0.Sit")),
        sampled(1),
    ))
    .expect_err("not delivered");
    assert!(not_serving(&failure), "{failure:?}");
    assert!(payloads(&store, &cover("table")).is_empty());
}

/// A sidecar is up only while its health reports SERVING, not merely while
/// it does not report NOT_SERVING: one that reports UNKNOWN or
/// SERVICE_UNKNOWN is handed back down, and nothing that needs it is
/// delivered. The supervisor's acting on the status is awaited, never
/// polled for.
#[test]
fn a_sidecar_whose_health_is_unknown_is_not_up() {
    for status in [health::UNKNOWN, health::SERVICE_UNKNOWN] {
        let sidecar = table_upcast(&[(HEALTH_ENV, status)]);
        let (applied, acted) = std::sync::mpsc::channel();
        let hooks = Hooks {
            applied: Some(applied),
            ..Hooks::default()
        };
        let host = Host::start_with(config(vec![sidecar]), Path::new(SOCKETS), hooks)
            .expect("the host starts");
        let mut registry = Registry::new();
        registry
            .command_handler("table", Table, descriptor("Table", "test.table.v1.State"))
            .unwrap();
        host.register(&mut registry).unwrap();
        let registry = Arc::new(registry);
        let store = MemoryStore::new();
        let kernel = Kernel::new(Settings::new(registry.clone()).on_retryable(OnRetryable {
            max_retries: 0,
            ..OnRetryable::default()
        }));

        assert_eq!(
            acted.recv_timeout(Duration::from_secs(20)),
            Ok(false),
            "came up {status}"
        );
        let refused = block_on(kernel.handle_any(
            &store,
            send("table", 1, any("/test.table.v0.Sit")),
            sampled(1),
        ))
        .expect_err("not delivered");
        assert!(not_serving(&refused), "{status}: {refused:?}");
        assert!(payloads(&store, &cover("table")).is_empty(), "{status}");
    }
}

/// A sidecar that serves no gRPC health breaks the child protocol, and is
/// not one still starting: refused at start at once,
/// `EMBEDDED_REASON_CHILD_NOT_SERVING` its status `UNIMPLEMENTED`
/// (decision 14.164; child-protocol.md §2). Its limit is long, so a
/// refusal that waited it out would not come within the test's guard.
#[test]
fn a_sidecar_serving_no_health_is_refused_at_start() {
    let sidecar = table_upcast(&[(HEALTH_ENV, health::NONE)]);
    let mut config = config(vec![sidecar]);
    config.supervision.handshake_timeout_ms = 3_600_000u64.try_into().unwrap();
    assert_eq!(
        Host::start_blocking(config).err(),
        Some(HostError::NotServing {
            component: "Table-upcaster".to_string(),
            status: "UNIMPLEMENTED".to_string(),
            timeout_ms: 3_600_000,
            exited: None,
        })
    );
}

/// The failures the handlers of an [`Attended`] reported, kept in the order
/// reported ([`Reports::told`] is its observer): a reaction's failure is
/// read here, never in a call's answer.
pub(crate) struct Reports {
    kept: Arc<Mutex<Vec<angzarr_bus::Failed>>>,
    told: angzarr_embedded::Telling,
}

impl Reports {
    /// Nothing reported yet.
    pub(crate) fn new() -> Reports {
        let kept = Arc::<Mutex<Vec<angzarr_bus::Failed>>>::default();
        let keeping = Arc::clone(&kept);
        let told = move |report: &angzarr_bus::Report<'_>| {
            let angzarr_bus::Report::Failed(failed) = report else {
                return;
            };
            keeping.lock().unwrap().push((*failed).clone());
        };
        Reports {
            kept,
            told: Arc::new(told),
        }
    }

    /// The observer an [`Attended`] is told its reports by.
    pub(crate) fn told(&self) -> angzarr_embedded::Telling {
        Arc::clone(&self.told)
    }

    /// Every failure reported, in order.
    pub(crate) fn failed(&self) -> Vec<angzarr_bus::Failed> {
        self.kept.lock().unwrap().clone()
    }
}
