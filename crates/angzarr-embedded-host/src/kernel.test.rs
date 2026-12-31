//! The host's remote aggregates through angzarr-embedded's kernel: a command
//! for the remote aggregate handled by `Kernel::handle_any`, its events
//! written to the store; and a policy step from an in-process aggregate into
//! the remote one.

use crate::described::Described as _;
use angzarr_embedded::angzarr_router::cpb;
use angzarr_embedded::angzarr_router::cpb::CommandHandlerService;
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::policy::PolicyDispatch;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::v1::{
    command_page, component_descriptor, AggregateDescriptor, ClientProvenance, CommandBook,
    CommandPage, ComponentDescriptor, Cover, EventPage, StateDescriptor, Uuid,
};
use angzarr_embedded::{log, Settings};
use angzarr_embedded::{
    Answer, Any, EventStore, Failure, Handled, Kernel, KernelError, Misconfigured, Recovery,
    Registry, StreamRef, Timestamp,
};
use angzarr_ports::memory::MemoryStore;
use std::sync::Arc;

use super::Host;
use crate::fake_child::{aggregate, config, mode, noted};

fn root() -> Uuid {
    Uuid::from_bytes([0x0a; 16])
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

fn pages(store: &MemoryStore, stream: &Cover) -> Vec<EventPage> {
    let stream = StreamRef::try_from(stream).unwrap();
    block_on(store.read(stream, 0, None)).unwrap().pages
}

fn block_on<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(future)
}

fn state(type_name: &str) -> Option<StateDescriptor> {
    Some(StateDescriptor {
        type_name: type_name.to_string(),
    })
}

/// The aggregate events of `pages`, in order.
fn events(pages: &[EventPage]) -> Vec<Option<Any>> {
    (pages.iter())
        .map(|p| angzarr_embedded::angzarr_router::page_event(p).cloned())
        .collect()
}

/// An in-process Rust aggregate, `table`, hand-written as the router's
/// `CommandHandlerService`: every command is answered with one `Seated` event.
struct Table;

const SEATED: &str = "test.table.v1.Seated";

impl CommandHandlerService for Table {
    fn handle<'a>(
        &'a self,
        _: &'a cpb::HandleCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move {
            Ok(cpb::HandleResponse {
                answer: Some(cpb::handle_response::Answer::Accepted(cpb::Accepted {
                    events: vec![any(&format!("/{SEATED}"))],
                    state: None,
                })),
                program_version: "table-1".to_string(),
                serialization: None,
            })
        })
    }

    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move { unreachable!("the table takes no facts") })
    }
}

/// [`Table`]'s descriptor, as angzarr-build generates it.
fn table_descriptor() -> ComponentDescriptor {
    descriptor_in("table")
}

/// [`Table`]'s descriptor, its aggregate `aggregate`.
fn descriptor_in(aggregate: &str) -> ComponentDescriptor {
    ComponentDescriptor {
        name: "Table".to_string(),
        program_version: "table-1".to_string(),
        kind: Some(component_descriptor::Kind::Aggregate(AggregateDescriptor {
            aggregate: aggregate.to_string(),
            state: state("test.table.v1.State"),
            commands: vec![angzarr_embedded::v1::CommandDescriptor {
                type_name: "test.table.v1.Seat".to_string(),
                emits: vec![SEATED.to_string()],
                ..Default::default()
            }],
            ..AggregateDescriptor::default()
        })),
    }
}

fn host() -> Host {
    Host::start_blocking(config(vec![aggregate(
        "player",
        "PlayerAggregate",
        mode::SERVE,
    )]))
    .expect("the host starts")
}

/// A command for the remote aggregate, handled through the kernel: the
/// child decides, and its events land on the aggregate's stream, stamped with
/// its program version; the next command reaches the child with them.
#[test]
fn a_remote_command_round_trips_through_the_kernel_into_the_store() {
    let host = host();
    let mut registry = Registry::new();
    host.register(&mut registry).unwrap();
    let registry = Arc::new(registry);
    let store = MemoryStore::new();
    let kernel = Kernel::new(Settings::new(registry.clone()));
    let program_version = host
        .handler("player")
        .unwrap()
        .descriptor()
        .program_version
        .clone();

    let handled = block_on(kernel.handle_any(
        &store,
        send("player", 1, any("/test.player.v1.SitDown")),
        sampled(1),
    ))
    .expect("handled");
    assert!(matches!(handled, Answer::Accepted(Handled::Applied(_))));
    block_on(kernel.handle_any(
        &store,
        send("player", 2, any("/test.player.v1.Bet")),
        sampled(2),
    ))
    .expect("handled");

    let written = pages(&store, &cover("player"));
    assert_eq!(events(&written), [Some(noted(0)), Some(noted(1))]);
    assert_eq!(
        written[0].meta.as_ref().map(|m| m.program_version.as_str()),
        Some(program_version.as_str())
    );
    host.shutdown_blocking();
}

/// Why (C-1603; aggregates-design.md, "A snapshot"): a child decodes its state
/// itself, so only it finds that a snapshot is damaged, and it answers so over
/// the wire. Taken as its failure, that would refuse every command to the
/// stream for ever.
#[test]
fn a_snapshot_the_child_cannot_decode_is_logged_and_the_events_decide() {
    let host = host();
    let mut registry = Registry::new();
    host.register(&mut registry).unwrap();
    let store = MemoryStore::new();
    let kernel = Kernel::new(Settings::new(Arc::new(registry)));
    let sent = async |n, command: &str| {
        let book = send("player", n, any(&format!("/test.player.v1.{command}")));
        let handled = kernel.handle_any(&store, book, sampled(n)).await;
        let handled = handled.expect("handled");
        assert!(matches!(handled, Answer::Accepted(Handled::Applied(_))));
    };
    block_on(sent(1, "SitDown"));
    block_on(sent(2, "Bet"));
    let descriptor = host.handler("player").unwrap().descriptor();
    let snapshot = angzarr_embedded::v1::Snapshot {
        sequence: Some(angzarr_embedded::v1::Sequence::at(0)),
        state: Some(Any {
            type_url: "/test.player.v1.State".to_string(),
            value: b"\xff".to_vec().into(),
        }),
        program_version: descriptor.program_version.clone(),
        serialization: None,
    };
    let player = cover("player");
    let stream = StreamRef::try_from(&player).unwrap();
    block_on(angzarr_ports::contract::put_snapshot(
        &store, stream, &snapshot,
    ))
    .unwrap();

    let logged = angzarr_embedded::testing::Logged::new();
    block_on(logged.during(sent(3, "Count")));
    let written = pages(&store, &player);
    let decided = crate::fake_child::counted(2, false);
    assert_eq!(events(&written)[2], Some(decided), "every event, alone");
    let lines = logged.of(log::STORE);
    assert_eq!(lines.len(), 1, "{lines:?}");
    let reason = Some("ANGZARR_REASON_PAYLOAD_UNDECODABLE");
    assert_eq!(lines[0].field(log::REASON), reason);
    host.shutdown_blocking();
}

/// A policy from the in-process `table` into the remote `player`: the
/// table's event sets off a step the bus dispatches through the child,
/// and both streams are written; the call answers its own stream's.
#[test]
fn a_policy_step_from_an_in_process_aggregate_reaches_the_remote_one() {
    let host = host();
    let mut registry = Registry::new();
    registry
        .command_handler("table", Table, table_descriptor())
        .unwrap();
    host.register(&mut registry).unwrap();
    registry
        .dispatch_policy(
            PolicyDispatch::new("table-player")
                .sending(["test.player.v1.SitDown"])
                .on_event("table", SEATED, |_, page| {
                    Ok(vec![angzarr_embedded::angzarr_router::policy::command(
                        page.cover.and_then(|c| c.root.clone()),
                        any("/test.player.v1.SitDown"),
                    )])
                }),
        )
        .unwrap();
    let registry = Arc::new(registry);
    let store = MemoryStore::new();
    let kernel =
        angzarr_embedded::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));

    let handled = block_on(kernel.handle_any(
        &store,
        send("table", 1, any("/test.table.v1.Seat")),
        sampled(1),
    ))
    .expect("handled")
    .accepted()
    .expect("accepted");
    assert_eq!(handled.books().len(), 1, "the table's step");

    assert_eq!(
        events(&pages(&store, &cover("table"))),
        [Some(any(&format!("/{SEATED}")))]
    );
    assert_eq!(events(&pages(&store, &cover("player"))), [Some(noted(0))]);
    host.shutdown_blocking();
}

/// A child's refusal is the aggregate's answer, through the kernel: refused
/// with its typed refusal whole (decision 14.124), and nothing written.
#[test]
fn a_remote_refusal_is_the_refused_answer() {
    let host = host();
    let mut registry = Registry::new();
    host.register(&mut registry).unwrap();
    let registry = Arc::new(registry);
    let store = MemoryStore::new();
    let kernel = Kernel::new(Settings::new(registry.clone()));
    let answer = block_on(kernel.handle_any(
        &store,
        send("player", 1, any("/test.player.v1.Refuse")),
        sampled(1),
    ))
    .expect("answered");
    let Answer::Refused(rejected) = &answer else {
        panic!("refused: {answer:?}");
    };
    assert_eq!(
        rejected.refusal_object(),
        &crate::fake_child::refusal(),
        "its typed refusal"
    );
    assert!(
        pages(&store, &cover("player")).is_empty(),
        "nothing written"
    );
    host.shutdown_blocking();
}

/// A child's INTERNAL under a code of its own, one the router does not
/// know, is a bug through the kernel, never a rejection: the router's
/// error, `Recovery::Bug`, with the child's own code and args.
#[test]
fn a_remote_internal_failure_under_its_own_code_is_a_bug() {
    let host = host();
    let mut registry = Registry::new();
    host.register(&mut registry).unwrap();
    let registry = Arc::new(registry);
    let store = MemoryStore::new();
    let kernel = Kernel::new(Settings::new(registry.clone()));
    let failed = block_on(kernel.handle_any(
        &store,
        send("player", 1, any("/test.player.v1.Break")),
        sampled(1),
    ))
    .expect_err("failed");
    let Failure::Kernel(KernelError::Router(error)) = &failed else {
        panic!("{failed:?}");
    };
    assert_eq!(error.key, "PLAYER_BROKE");
    assert!(error.to_string().contains("seat=3"), "its args: {error}");
    assert_eq!(failed.recovery(), Recovery::Bug);
    assert!(
        pages(&store, &cover("player")).is_empty(),
        "nothing written"
    );
    host.shutdown_blocking();
}

/// Registering is by aggregate, refused as the registry refuses: an aggregate
/// registered already.
#[test]
fn register_is_refused_for_an_aggregate_registered_already() {
    let host = host();
    let mut registry = Registry::new();
    registry
        .command_handler("player", Table, descriptor_in("player"))
        .unwrap();
    assert_eq!(
        host.register(&mut registry),
        Err(Misconfigured::DuplicateComponent {
            component: "player".to_string(),
        })
    );
    host.shutdown_blocking();
}

/// C-0563: a child that restarts is described again, and its new
/// descriptor is what the aggregate is registered by before the new child
/// gets any work. The fake reports `pid-<n>`, so every child is a new
/// build. The restart is forced (the child dies mid-call) and awaited by
/// the supervisor's count of children published, never polled for: at the
/// moment the second child is published, the registry already holds its
/// version, and the next command's events are stamped with it.
#[test]
fn a_restarted_child_is_registered_at_its_new_version_before_it_gets_work() {
    let host = host();
    let mut registry = Registry::new();
    host.register(&mut registry).unwrap();
    let registry = Arc::new(registry);
    let handler = host.handler("player").unwrap();
    let first = registry
        .catalog()
        .program_version("player")
        .map(|v| v.to_string())
        .expect("registered");
    let mut generations = handler.generations();
    let died = block_on(handler.handle(
        &cpb::HandleCall {
            command: send("player", 9, any("/test.player.v1.Die")),
            ..Default::default()
        },
        Deadline::NONE,
    ));
    assert!(died.is_err(), "the child died mid-call: {died:?}");
    // The timeout is a safety net for a broken restart, never the way the
    // test passes.
    let published = block_on(async {
        tokio::time::timeout(
            std::time::Duration::from_secs(20),
            generations.wait_for(|n| *n >= 2),
        )
        .await
        .map(|seen| seen.is_ok())
    });
    assert_eq!(published, Ok(true), "the child was restarted");
    let registered = registry
        .catalog()
        .program_version("player")
        .map(|v| v.to_string())
        .expect("registered");
    assert_ne!(
        registered, first,
        "the new child's descriptor is registered before it is published"
    );

    let store = MemoryStore::new();
    let kernel = Kernel::new(Settings::new(registry.clone()));
    block_on(kernel.handle_any(
        &store,
        send("player", 1, any("/test.player.v1.SitDown")),
        sampled(1),
    ))
    .expect("handled");
    let written = pages(&store, &cover("player"));
    assert_eq!(
        written[0].meta.as_ref().map(|m| m.program_version.as_str()),
        Some(registered.as_str()),
        "stamped with the build that decided"
    );
    assert_eq!(
        host.handler("player").unwrap().descriptor().program_version,
        registered,
        "the handler's descriptor is the new child's"
    );
    host.shutdown_blocking();
}

/// WHY (ruling 576): business logic in another language is where most of a request's
/// time goes. Its child is told the place in the trace that it is called from, in the
/// headers that every language's OpenTelemetry reads, so its own steps stand there.
#[test]
fn a_child_is_called_with_the_place_in_the_trace_that_it_is_called_from() {
    let traced = crate::traced::Traced::new();
    let _installed = tracing::dispatcher::set_default(&traced.dispatch());
    let host = host();
    let mut registry = Registry::new();
    host.register(&mut registry).unwrap();
    let store = MemoryStore::new();
    let settings = Settings::new(Arc::new(registry));
    let settings = settings.traces(Arc::new(angzarr_ports::trace::OpenTelemetry));
    let kernel = Kernel::new(settings);
    let book = send("player", 1, any("/test.player.v1.Trace"));
    let handled = block_on(kernel.handle_any(&store, book, sampled(1)));
    assert!(matches!(handled, Ok(Answer::Accepted(_))));

    let decide = traced.named("decide").remove(0);
    let from = format!("00-{}-{}-01", decide.trace, decide.id);
    let written = pages(&store, &cover("player"));
    let told = events(&written)[0].clone().expect("an event").value;
    assert_eq!(String::from_utf8_lossy(&told), from);
    host.shutdown_blocking();
}
