//! The tags on the scenarios the runner does not run, each naming why: the
//! one record of where angzarr-embedded and the coordinator contract part.
//!
//! - `divergence_*`: angzarr-embedded is not angzarr. The wire meaning is
//!   shared, the execution model is not, and here the difference is
//!   deliberate: the tag's `why` is the design's reason. Some step of its
//!   scenario fails, one embedded cannot drive or a Then it does not
//!   meet, though others may pass.
//! - `unsupported_*`: angzarr-embedded has no surface of the kind the
//!   scenario drives, so its scenario cannot pass.
//! - `unbound_*`: angzarr-embedded may well satisfy it, but no step binding
//!   drives it yet, so its scenario cannot pass.
//! - `pending_*`: the spec decided it, and a later piece of the master
//!   sequence builds it: the tag's `why` names the piece, which binds the
//!   scenario and drops the tag.
//!
//! No kind promises a pass. The tagged scenarios run on their own after the
//! rest ([`angzarr_scenario_tags::stale`]): one that passes fails the run,
//! naming its tag, which no longer holds: bind its scenario, or, if
//! embedded does not meet it, make the binding that let it pass assert what
//! its line says.
//!
//! A tag names a scenario by its ID (`C-0558`) or one row of an outline's
//! examples, counted from 1 across its tables (`C-0558#4`). The rules are
//! angzarr-scenario-tags'; this module holds the coordinator-contract
//! tier's tags.

pub(crate) use angzarr_scenario_tags::{id, key, stale, values, Ended, Ending, Tag, Tier};

/// The command chain runs in process and waits to settle. A command
/// commits on its own stream; each policy step after it is its own atomic
/// write to one stream, with the policy's position on its source, run
/// before the call returns. No command is ever queued: there is no
/// HandleAsync, no command waiting for its component to register, and no
/// mode chooses how much of the chain a caller waits for: every caller
/// waits for all of it, a SIMPLE call (`Kernel::handle_sync`, whose named
/// projectors' projections it answers too) as a DECISION call. A step left
/// undone (a crash, a failed store) is run by position when its stream's
/// next event arrives, or at a catch-up an operator triggers
/// (`Kernel::catch_up`), and deduplicated by its derived command id. angzarr
/// runs the same steps asynchronously, from a queue of commands.
///
/// The bus (`Bus`, in `bus.rs`) is the other path and is not this
/// divergence: it delivers stored EVENTS asynchronously to the projectors
/// and policies the registry does not hold, from the store's positions,
/// retried and dead-lettered by the hub's policy. It carries no command, so
/// the scenarios of an asynchronous command stay tagged.
const IN_PROCESS_CHAIN: Tag = Tag {
    name: "divergence_in_process_chain",
    why: "commands run in process and the caller waits for all of the chain, whatever the mode: no command is queued, so no asynchronous command exists (the bus delivers events, not commands)",
};

/// No edition administration RPC. Editions are core (the kernel reads
/// and writes them, refuses an input to a stream not forked or ended, and
/// ends an edition, `Kernel::end_edition`), but ForkStream and ListEditions
/// are the distributed transport's (docs/design/edition-meta-events.md):
/// angzarr-embedded serves neither. An application forks a stream, and
/// lists its editions, through its store. EndEdition is served by
/// angzarr-embedded-serve, through angzarr-coordinator-grpc's edge, over
/// the kernel's (C-1085).
const NO_EDITION_ADMIN: Tag = Tag {
    name: "unsupported_edition_admin",
    why: "the edition administration RPCs ForkStream and ListEditions are the distributed transport's: angzarr-embedded serves neither (EndEdition is Kernel::end_edition, served by angzarr-embedded-serve)",
};

/// A query is never answered with a snapshot. angzarr-embedded-serve
/// serves GetEvents and Subscribe through angzarr-reads' engine, whose
/// every book starts at sequence 0 or at the query's lower bound: it
/// offers no snapshot, so it never judges one by the snapshot rule
/// (rules version, state type) or by a temporal query's point. The rows
/// whose answer holds no snapshot are bound (`steps/queries.test.rs`).
const NO_QUERY_SNAPSHOT: Tag = Tag {
    name: "unsupported_query_snapshot",
    why: "the read engine (angzarr-reads) never answers a query with a snapshot: every book starts at sequence 0 or the query's lower bound, so no snapshot is offered, judged by the rules version or cut at a temporal point",
};

/// No correlation read is served. angzarr-coordinator-grpc's edge answers
/// GetCorrelatedEvents and a Subscribe naming a correlation
/// (`CorrelationFrom`) UNIMPLEMENTED, malformed or not: neither the query
/// nor the subscription of a correlation's streams exists to drive.
const NO_CORRELATION_READS: Tag = Tag {
    name: "unsupported_correlation_reads",
    why: "GetCorrelatedEvents and Subscribe's CorrelationFrom are answered UNIMPLEMENTED by angzarr-coordinator-grpc's edge, which angzarr-embedded-serve serves",
};

/// The DLQ admin in process: angzarr-embedded answers its calls as the
/// kernel's (`Kernel::list_dead_letters`, `dead_letter`,
/// `delete_dead_letter`, `replay_dead_letter`), each with DlqAdminService's
/// message, but not as the service, so it has no caller to deny, keeps no
/// publisher's DeadLetterEnvelope (its payload is the kept letter
/// enveloped, with no captured stack), and pages by id with no filter or
/// page token to parse.
const DLQ_ADMIN_IN_PROCESS: Tag = Tag {
    name: "divergence_dlq_admin_in_process",
    why: "the DLQ admin is the kernel's, in process, answering DlqAdminService's messages but not as the service: no caller to deny, no publisher's DeadLetterEnvelope (the kept letter enveloped, no stack), no filter or page token (it pages by id)",
};

/// A replay reaches an event handler the registry runs; a handler a bus
/// serves is no receiver the in-process replay knows, so its letter's
/// replay is recorded FAILED, receiver unknown.
const NO_BUS_REPLAY: Tag = Tag {
    name: "unsupported_bus_replay",
    why: "a replay reaches a handler the registry runs; a bus-served handler is no receiver of the in-process replay",
};

/// No CloudEvents output: angzarr-embedded publishes nothing to a sink.
const NO_CLOUDEVENTS: Tag = Tag {
    name: "unsupported_cloudevents",
    why: "no CloudEvents sink: nothing is published outside the process",
};

/// No payload is stored by reference (a claim check), so none can fail to
/// be retrieved.
const NO_CLAIM_CHECK: Tag = Tag {
    name: "unsupported_claim_check",
    why: "no payload is stored by reference",
};

/// The host's component discovery (a child described once serving, its
/// descriptor validated) and a component's serving status drive a child
/// process: no binding runs one here yet. The host's own tests pin them.
const UNBOUND_HOST: Tag = Tag {
    name: "unbound_host",
    why: "the host's: a child's discovery and serving status; no binding runs a child process yet",
};

/// The embedded runtime takes a component's shape (its name, kind and
/// routing) only when it starts: its kernel routes by it for good. A
/// restarted child describing another component than its first child did
/// is refused (`ANGZARR_REASON_DESCRIPTOR_NOT_ITS_COMPONENT`, or
/// `ANGZARR_REASON_DESCRIPTOR_NO_KIND` for another kind), stopped, and the
/// component stays registered as the first child described it (C-1128,
/// angzarr-embedded-host's). A distributed coordinator takes a reconnected
/// business process's new description instead (decision 14.10).
const SHAPE_AT_START: Tag = Tag {
    name: "divergence_shape_at_start",
    why: "embedded takes a component's shape only at start (decision 14.157)",
};

/// The fold is business code's: angzarr-router's `Rebuilder` folds the
/// book the kernel assembles. The kernel's part, the book (its usable
/// snapshot, only the pages after it, its next_sequence), is bound:
/// C-0287 and C-0295 to C-0298 (`steps/state_building.test.rs`). No runner
/// runs these: angzarr-router-conformance runs the handler-contract tier
/// only, whose fold scenarios are its own (handling.feature's C-0688 and
/// C-0670's fold rows, counter_dispatch.feature's C-0698), and this tier's
/// business code is scripted, with no typed state to fold. Two would not
/// pass against the router as written: C-0293 asks
/// ANGZARR_REASON_PAYLOAD_UNDECODABLE, kind `event`, for an event whose
/// bytes do not decode, where the handler-contract tier (C-0698) and the
/// router answer ANGZARR_REASON_FOLD_FAILED; and C-0294's missing required field has no
/// proto3 meaning.
const UNBOUND_FOLD: Tag = Tag {
    name: "unbound_router_fold",
    why: "the fold is business code's (angzarr-router's Rebuilder), and no runner runs these: the router's runs the handler-contract tier only, and this tier's scripted business code folds no typed state",
};

const UNBOUND: Tag = Tag {
    name: "unbound",
    why: "no step binding drives it yet",
};

/// Wire versioning (decision 14.113) is a persistent store's and the
/// spec's: angzarr-store-sqlite stamps a store with its package, tells a
/// legacy one by the shape of its rows and refuses one it cannot read
/// (`stamp`, `probe::detect_wire`, under its own tests), and the
/// frozen-package and breaking gates are angzarr-project's (`proto-frozen`,
/// `proto-breaking`). This runner runs the kernel over angzarr-ports'
/// MemoryStore, which keeps no rows to stamp or open, and no binding drives
/// a SQLite store or a proto gate.
const UNBOUND_WIRE_VERSIONING: Tag = Tag {
    name: "unbound_wire_versioning",
    why: "the stamp, legacy detection and refusals are angzarr-store-sqlite's and the frozen and breaking gates angzarr-project's; this runner's in-memory store keeps no rows to stamp, and no binding drives a SQLite store or a proto gate",
};

/// A process manager is handed one stored event per step: the kernel runs
/// one step per trigger (its instance read, its answer written with the
/// trigger's position), so a book of several events never reaches one.
/// Each event's own cause is bound by C-0559 and C-1079.
const DIVERGENCE_PM_ONE_EVENT: Tag = Tag {
    name: "divergence_pm_one_event_per_step",
    why: "the kernel hands a process manager one stored event per step, never a book of several; each event's own cause is bound (C-0559, C-1079)",
};

/// A process manager's step held for a transient cause: its instance's
/// stream not forked in the trigger's edition (decision 14.152). The
/// kernel refuses the step before business code and holds the position,
/// as it holds a fact's sender; the longer, transient bound at which the
/// trigger is dead-lettered and the position moves on is built with
/// policies on their own tasks (task gloomy-widget).
const UNBOUND_PM_TRANSIENT: Tag = Tag {
    name: "unbound_pm_transient",
    why: "the transient bound is built with policies on their own tasks (gloomy-widget): a process manager's step whose instance is not forked in the edition holds its position and is never dead-lettered yet",
};

/// A component's admission (decision 14.156): its bounded inbox, shedding
/// a call that finds it full (`ANGZARR_REASON_COMPONENT_BUSY`), its stop,
/// serving what it accepted and refusing what comes after
/// (`ANGZARR_REASON_COMPONENT_STOPPED`), a caller's deadline
/// (`ANGZARR_REASON_DEADLINE_PASSED`), and a step whose write has begun
/// completed though its caller is gone, are the local dispatcher's, slice
/// S2 of components on their own tasks (task gloomy-widget), which the
/// components are served through from S4 and S5. Until then a call is its
/// caller's own future, run in process: it has no inbox to fill, no stop
/// to find and no deadline, and nothing completes a write its caller
/// dropped. A call dropped before its write begins is bound (C-1124#2).
const UNBOUND_COMPONENT_TASKS: Tag = Tag {
    name: "unbound_component_tasks",
    why: "the inbox, the stop and the caller's deadline are the local dispatcher's (slice S2 of components on their own tasks, gloomy-widget), which components are served through from S4 and S5: until then a call is its caller's own future, with no inbox, no stop, no deadline, and nothing to complete a begun write its caller dropped",
};

/// angzarr-embedded takes no event book from outside: every book it hands
/// a handler it builds itself, from the store, splicing its upcaster's
/// answer (angzarr-proto's `split::splice`), which refuses a split not
/// answered whole as the upcaster's rule bug (C-0821#3). No surface
/// receives a book it could refuse ANGZARR_REASON_SPLIT_INCOMPLETE.
const NO_BOOK_INPUT: Tag = Tag {
    name: "unsupported_book_input",
    why: "no surface takes an event book from outside: every book is built by the kernel's own upcast splice, which refuses a split not answered whole as the upcaster's rule bug",
};

/// A policy's rooted output (decision 14.150): the generated sender
/// derives its root from its field, which this business-blind tier never
/// runs.
const UNBOUND_ROOT_FIELD: Tag = Tag {
    name: "unbound_root_field",
    why: "R9: a generated policy derives a rooted output's root from its field (markup::Outputs::send over the generated Rooted, bound in angzarr-codegen as C-1100, and run end to end on generated code in angzarr-build-surface-app's roots tests); this business-blind tier scripts its policies' outputs on the wire, so no generated sender runs here",
};

/// An outline whose step is a placeholder named with a space
/// (`<destination failure>`): the runner leaves it unsubstituted, so the
/// step reaches the bindings as `<destination failure>` and none matches.
/// A one-word name would be substituted; the spec's to rename.
const SPACED_PLACEHOLDER: Tag = Tag {
    name: "unbound_spaced_placeholder",
    why: "the outline's step is a placeholder named with a space, which the runner leaves unsubstituted, so no binding can match it",
};

/// The failure setting (PARK, HALT; decision 14.163) is built for every
/// event handler and bound in handler_failure.test.rs; no binding drives a
/// destination's router that cannot decode a policy's fact (C-1145).
const UNBOUND_FAILURE_SETTING: Tag = Tag {
    name: "unbound_failure_setting",
    why: "the failure setting (decision 14.163) is built for every event handler; a destination that cannot decode the policy's fact is not bound yet",
};

/// The DLQ admin (decisions 14.132 and 14.162), served in process and
/// held by angzarr-embedded's own tests (`dlq_admin.test.rs`), not yet
/// bound to this scenario: its admin store is set up as a distributed
/// deployment's, by id rows, or its redrive is a step not bound yet.
const UNBOUND_DLQ_ADMIN: Tag = Tag {
    name: "unbound_dlq_admin",
    why: "the in-process DLQ admin (decisions 14.132 and 14.162) is held by angzarr-embedded's dlq_admin tests; this scenario's admin store by id rows, or its redrive step, is not bound yet",
};

/// A runtime's own liveness and readiness (decision 14.164) asked of its
/// host's health service and readiness admin: the runtime's conditions are
/// the App's (`App::runtime_conditions`, set by its start, its shutdown and
/// its calls' store outcomes) and the statuses angzarr-coordinator-grpc's
/// `Server::runtime` serves from them, each proved by those crates' own
/// tests (`tests/it/runtime_health.rs`, `runtime_health.test.rs`,
/// `bus.test.rs`); this runner drives the kernel over a store and binds no
/// App, listener or health service.
const UNBOUND_RUNTIME_HEALTH: Tag = Tag {
    name: "unbound_runtime_health",
    why: "a runtime's health statuses and runtime readiness (decision 14.164) are an App's served by a bound listener, proved by angzarr-coordinator-grpc's and angzarr-embedded-host's own tests; this runner drives the kernel and binds neither",
};

/// What decision 14.164 asks of an App beyond reporting its conditions
/// that is built: the failed write retained and retried until it commits
/// (C-1188: `angzarr_embedded::Retained`, the App's calls), no new
/// delivery while unwritable (C-1190: the App's bus), the gauge of
/// halted handlers (C-1195), and a store damaged alerted and conditioned
/// by the App's store (`Observed`) and never dead-lettered for, its step
/// held or its output owed to be run again (C-1192:
/// `handle_retries.test.rs`, `bus.test.rs`), each proved by
/// angzarr-embedded's and angzarr-embedded-host's own tests
/// (`retained.test.rs`, `observed.test.rs`, `app.test.rs`, `bus.test.rs`,
/// `failures.test.rs`); this runner drives the kernel over a store and
/// binds no App, bus, meter or alert.
const UNBOUND_APP_RUNTIME_HEALTH: Tag = Tag {
    name: "unbound_app_runtime_health",
    why: "decision 14.164's retained write retry, delivery pause while unwritable, halted-handler gauge and letter-free damaged store are an App's, proved by angzarr-embedded's and angzarr-embedded-host's own tests; this runner drives the kernel and binds no App",
};

/// What decision 14.164 asks of a runtime beyond reporting its conditions,
/// not built in angzarr-embedded yet: the distributed coordinator's own
/// conditions (C-1197, C-1198: no embedded component answers Describe
/// late, and no sidecar's reach is a runtime condition there).
const UNBUILT_RUNTIME_HEALTH: Tag = Tag {
    name: "unbound_runtime_health_unbuilt",
    why: "decision 14.164's coordinator conditions are not built in angzarr-embedded yet",
};

/// An operator's suspension of a handler at one root or a whole aggregate
/// (decision 14.163), and SUSPENDED: built in its own unit of work.
const UNBOUND_SUSPENSION: Tag = Tag {
    name: "unbound_suspension",
    why: "an operator's suspension of a handler (decision 14.163) is its own unit of work",
};

/// A start catches up only the subscriptions whose positions the store
/// keeps, from the restart cursor (decision 14.166 as amended; the bus's
/// `restart.rs`): a projector keeping its own position (decision 14.172)
/// keeps no cursor beside its positions, so it is asked and caught up when
/// an event of a stream arrives for it or a catch-up is triggered, never
/// at a start.
const DIVERGENCE_OWN_POSITION_START: Tag = Tag {
    name: "divergence_own_position_start",
    why: "a start catches up only subscriptions whose positions the store keeps (restart cursor, decision 14.166 as amended); a projector keeping its own position is asked and caught up when an event of a stream arrives or a catch-up is triggered, never at a start",
};

/// The runtime asks a projector keeping its own position where it is
/// before it hands a stream (a serve reads its positions at its start, a
/// drive each stream's), so after the coordinator's crash a run the
/// projector committed is never handed again: the redelivery the
/// projector would deduplicate does not happen.
const DIVERGENCE_OWN_POSITION_REDELIVERY: Tag = Tag {
    name: "divergence_own_position_redelivery",
    why: "the runtime asks a projector keeping its own position where it is before handing a stream, so a run it committed before the coordinator crashed is never handed again",
};

/// The in-memory store has no identity (`EventStore::identity` answers
/// none), so a store replaced under a projector keeping its own position
/// cannot be told from the one it was handed from. The identity check is
/// proved over SQLite, which has one, by angzarr-embedded's
/// `kept.test.rs`.
const NO_IN_MEMORY_STORE_IDENTITY: Tag = Tag {
    name: "unsupported_in_memory_store_identity",
    why: "the in-memory store has no identity, so a store replaced under a projector cannot be told apart; the identity check is proved over SQLite by angzarr-embedded's kept.test.rs",
};

/// The readiness admin service, ReadinessAdminService (decision 14.162,
/// A1): built in its own unit of work. Readiness itself is read through
/// the host, `App::readiness` (readiness.feature).
const UNBOUND_READINESS_ADMIN: Tag = Tag {
    name: "unbound_readiness_admin_service",
    why: "ReadinessAdminService (decision 14.162, A1) is its own unit of work; readiness is read through App::readiness",
};

/// Decision 14.167's admin application: a component's registration with
/// it, its reflection of what each component serves, its forwarding and
/// its leases, and the embedded host's internal admin API. None is built
/// in angzarr-embedded yet; its DLQ, readiness and suspension admin are
/// the kernel's, in process.
const UNBUILT_ADMIN_APPLICATION: Tag = Tag {
    name: "unbound_admin_application",
    why: "decision 14.167's admin application (registration, reflection, forwarding, leases) and the embedded host's internal admin API are not built in angzarr-embedded yet",
};

/// Decision 14.168's event receiver scenarios (event_receiver.feature):
/// built in angzarr-embedded (the park mark, release with an immediate
/// catch-up, a park kept across a restart, a DUPLICATE second replay, a
/// resequenced replay validated, warned, a projector's by its opt-in and
/// held by a park) and held to it by angzarr-embedded's own tests
/// (`dlq_admin.test.rs`, `restart_lift.test.rs`, `bus.test.rs`), but their
/// Background (an inventory aggregate refusing StockShort, an order policy,
/// a fulfillment process manager and an order projector) and their steps
/// are not bound by this runner yet.
const UNBOUND_RECEIVER: Tag = Tag {
    name: "unbound_event_receiver",
    why: "event_receiver.feature's Background and steps (an order policy, a fulfillment process manager and an order projector over an inventory aggregate) are not bound by this runner yet; angzarr-embedded's own tests hold decision 14.168's receiver rules",
};

/// Decision 14.168's process manager scenarios that need a step this
/// runner does not bind yet: an instance seeded with a snapshot, a
/// handler that fails on one stream's event under a setting, two
/// deliveries or two sources raced at once, a completed instance. The
/// step itself, a trigger recorded as a fact through Record, is bound by
/// the process manager scenarios before them and by angzarr-embedded's
/// own tests (`process_manager.test.rs`).
const UNBOUND_PM_PIPELINE: Tag = Tag {
    name: "unbound_pm_pipeline",
    why: "no step binding seeds a process manager's snapshot, fails it on one stream's event, races two of its deliveries or two sources, or completes an instance yet",
};

/// A stored snapshot's state upcast as stored (the owner's ruling of
/// 2026-12-16, beside decision 14.170): no binding drives an upcaster
/// sidecar over a snapshot yet.
const UNBOUND_SNAPSHOT_UPCAST: Tag = Tag {
    name: "unbound_snapshot_upcast",
    why: "no step binding drives an upcaster sidecar over a stored snapshot's state yet",
};

/// Event handlers on their own tasks, fed by one hub: a handler waits on a
/// stream at a failure that may pass, for as long as it takes, and holds it
/// at an event that does not decode; what it waited on is marked in its
/// position and gone on with at a start; its start time; HandleSync through
/// the same entry; a stop that says what was left; and a held stream's
/// reason in its readiness. The runtime here retries within its cap, passes
/// an undecodable event and reads the change feed at a start.
const PENDING_HANDLERS_ON_TASKS: Tag = Tag {
    name: "pending_handlers_on_tasks",
    why: "piece K5 (event handlers on their own tasks): the runtime still retries within a cap, passes an event that does not decode, and catches up from the change feed at a start",
};

/// Fair reading in books: a handler declaring CALL_SHAPE_BOOK handed several
/// events in one call. The kernel hands every handler one event a call; a
/// book's verdicts, causes and output indexes are judged by
/// angzarr-embedded's own tests (`reactor.test.rs`, `process_manager.test.rs`).
const PENDING_BOOKS: Tag = Tag {
    name: "pending_book_per_call",
    why: "pieces K4 and K5 (fair reading in books): the kernel hands every handler one event a call, whatever it declares",
};

/// One step for every handler (docs/design/reactors.md): its outputs sent
/// directly, before its own write; a message its destination cannot take
/// sent again until it does, or until the time limit its host set, when it
/// is given up in one write; a moved target asked again a bounded number of
/// times. The kernel writes a handler's outputs with its position, sends
/// them after, and letters one that keeps failing at the retry cap.
const PENDING_ONE_STEP: Tag = Tag {
    name: "pending_one_step",
    why: "piece K8 (one step: outputs sent directly, sent again without a cap, the host's time limit): the kernel still sends after its write and gives up at the retry cap",
};

/// A broker as a feed (NATS): an event settled once handled or marked, read
/// again from the store when its bytes are damaged. A broker here is a
/// server this runner does not have; the rows that need none are bound.
const PENDING_BROKER_FEED: Tag = Tag {
    name: "pending_broker_feed",
    why: "piece K7 (NATS as a feed): a broker is not a dependency of this runner, and its feed is rewritten by that piece",
};

/// A handler in another process fed by a coordinator's stream
/// (`Subscribe`, followed), from its own positions.
const PENDING_REMOTE_FEED: Tag = Tag {
    name: "pending_remote_feed",
    why:
        "piece K6 (gRPC's feed): no handler in another process is fed by a coordinator's stream yet",
};

/// A reactor's kept state, handed with its trigger and its verdict and
/// replaced in the step's write by what it returns. The kernel hands None and keeps
/// nothing; what a verdict's state must keep to is judged already
/// (C-1461).
const PENDING_REACTOR_STATE: Tag = Tag {
    name: "pending_reactor_state",
    why: "piece K10 (reactor state): the kernel hands a reactor no state and stores none",
};

/// A projection held in memory, built from the beginning when its host asks
/// for it.
const PENDING_READ_MODEL: Tag = Tag {
    name: "pending_read_model",
    why: "piece K11 (read models in memory): no projector is registered as kept in memory",
};

/// The message outbox a host may give a handler: its answer saved with its
/// position, then sent, and sent after a crash without asking the handler
/// again.
const PENDING_MESSAGE_OUTBOX: Tag = Tag {
    name: "pending_message_outbox",
    why: "piece C1 (MessageOutbox): no host gives a handler an outbox of its own",
};

/// Events a broker could not be sent, kept and published in order when it
/// is back.
const PENDING_PUBLISH_OUTBOX: Tag = Tag {
    name: "pending_publish_outbox",
    why: "piece C2 (PublishOutbox): events a broker did not take are not kept",
};

/// A projector keeping its own position: its letters' replays settled by the
/// next operation on them, and the change to and from keeping its own.
const PENDING_OWN_POSITION: Tag = Tag {
    name: "pending_own_position",
    why: "piece C3 (projectors keeping their own position): a replay it applied before a crash is settled only when its position is next asked for, and a change of who keeps the position is not told to the record",
};

/// Purge as the spec has it: the stream erased but for one StreamClosed, the
/// purge event told to every handler, its unsent messages dropped, one
/// stream ended by EditionEnded, and what a purge reached read back. The
/// purge here deletes a stream's events and leaves its tombstone at the
/// head, where a later write goes on.
const PENDING_PURGE: Tag = Tag {
    name: "pending_purge",
    why: "piece C4 (purge, ending a stream, GetPurgeReach): a purge still leaves its tombstone at the head of a stream that may be written again, and no operation ends one stream",
};

/// Finding out whether the store can be written without leaving a trace in
/// it (`EventStore::probe`), and how long to wait between tries.
const PENDING_DISK_PROBE: Tag = Tag {
    name: "pending_disk_probe",
    why: "piece A5 (the disk probe): the runtime retries the write that failed instead of probing its store",
};

/// An operator's suspension of a stream in one edition. The stored
/// suspension names an aggregate and a root and no edition, so it needs a
/// migration and a transfer generation, which follow piece A6's.
const PENDING_SUSPENDED_EDITION: Tag = Tag {
    name: "pending_suspended_edition",
    why: "the stored suspension names no edition: its migration follows piece A6's, and piece K5 reads it",
};

/// A command's events and the snapshot due with them are one write
/// (`Append::snapshot`), so a snapshot that cannot be stored stores no
/// event: held by angzarr-ports' conformance suite, which every store runs.
/// No step fails a store's write of a snapshot alone.
const UNBOUND_SNAPSHOT_WRITE: Tag = Tag {
    name: "unbound_snapshot_write",
    why: "a command's events and its due snapshot are one write, held by angzarr-ports' conformance suite over every store; no step binding fails a snapshot's write yet",
};

/// Every tagged scenario, by ID or outline row, in the tier's file order.
const TAGGED: &[(&str, Tag)] = &[
    // admin.feature
    ("C-1222", UNBUILT_ADMIN_APPLICATION),
    ("C-1223", UNBUILT_ADMIN_APPLICATION),
    ("C-1224", UNBUILT_ADMIN_APPLICATION),
    ("C-1225", UNBUILT_ADMIN_APPLICATION),
    ("C-1226", UNBUILT_ADMIN_APPLICATION),
    ("C-1227", UNBUILT_ADMIN_APPLICATION),
    ("C-1228", UNBUILT_ADMIN_APPLICATION),
    ("C-1229", UNBUILT_ADMIN_APPLICATION),
    ("C-1473#1", PENDING_PURGE),
    ("C-1473#2", PENDING_PURGE),
    ("C-1473#3", PENDING_PURGE),
    // answer_declarations.feature
    // component_admission.feature
    ("C-1119", UNBOUND_COMPONENT_TASKS),
    ("C-1120", UNBOUND_COMPONENT_TASKS),
    ("C-1121", UNBOUND_COMPONENT_TASKS),
    // The bus pulls a subscription only within its credit and sheds
    // nothing (angzarr-bus's contract, credit_bounds_what_is_in_flight); no
    // step holds a bus subscription full yet.
    ("C-1122", UNBOUND),
    ("C-1123", UNBOUND_COMPONENT_TASKS),
    ("C-1124#1", UNBOUND_COMPONENT_TASKS),
    ("C-1125", UNBOUND_COMPONENT_TASKS),
    // component_discovery.feature
    ("C-0561", UNBOUND_HOST),
    ("C-0562", UNBOUND_HOST),
    ("C-0563", UNBOUND_HOST),
    ("C-1127", SHAPE_AT_START),
    ("C-0564", UNBOUND_HOST),
    ("C-0687", UNBOUND_HOST),
    ("C-0836", UNBOUND_HOST),
    ("C-0566", UNBOUND_HOST),
    ("C-0567", UNBOUND_HOST),
    // catch_up.feature
    ("C-1449", PENDING_HANDLERS_ON_TASKS),
    ("C-1450", PENDING_HANDLERS_ON_TASKS),
    ("C-1451", PENDING_REMOTE_FEED),
    ("C-1477", PENDING_HANDLERS_ON_TASKS),
    ("C-1478", PENDING_HANDLERS_ON_TASKS),
    ("C-1479", PENDING_HANDLERS_ON_TASKS),
    ("C-1480", PENDING_HANDLERS_ON_TASKS),
    ("C-1481", PENDING_HANDLERS_ON_TASKS),
    ("C-1510", PENDING_BROKER_FEED),
    ("C-1511", PENDING_BROKER_FEED),
    ("C-1512", PENDING_BROKER_FEED),
    ("C-1482", PENDING_READ_MODEL),
    // concurrency.feature
    ("C-1009", IN_PROCESS_CHAIN),
    ("C-0460", UNBOUND),
    ("C-1012", PENDING_ONE_STEP),
    // dead_letter_queue.feature
    ("C-0996", IN_PROCESS_CHAIN),
    ("C-0738", IN_PROCESS_CHAIN),
    ("C-0744", IN_PROCESS_CHAIN),
    ("C-0447", NO_CLAIM_CHECK),
    ("C-0732", IN_PROCESS_CHAIN),
    ("C-0733", IN_PROCESS_CHAIN),
    ("C-0444", PENDING_ONE_STEP),
    ("C-0445", PENDING_ONE_STEP),
    ("C-1141#1", PENDING_HANDLERS_ON_TASKS),
    ("C-1141#2", PENDING_HANDLERS_ON_TASKS),
    ("C-1141#3", PENDING_HANDLERS_ON_TASKS),
    ("C-1141#4", PENDING_HANDLERS_ON_TASKS),
    // dlq_admin.feature
    ("C-0802", DLQ_ADMIN_IN_PROCESS),
    ("C-1029", UNBOUND_DLQ_ADMIN),
    ("C-0804", UNBOUND_DLQ_ADMIN),
    ("C-1030", DLQ_ADMIN_IN_PROCESS),
    ("C-1031", UNBOUND_DLQ_ADMIN),
    ("C-1032", DLQ_ADMIN_IN_PROCESS),
    ("C-1142", UNBOUND_DLQ_ADMIN),
    ("C-1153", UNBOUND_DLQ_ADMIN),
    ("C-1154#1", DLQ_ADMIN_IN_PROCESS),
    ("C-1154#2", DLQ_ADMIN_IN_PROCESS),
    ("C-1154#3", DLQ_ADMIN_IN_PROCESS),
    ("C-1154#4", DLQ_ADMIN_IN_PROCESS),
    ("C-1155", UNBOUND_DLQ_ADMIN),
    // edition_forks.feature
    ("C-1110", UNBOUND_PM_TRANSIENT),
    ("C-0628", NO_EDITION_ADMIN),
    ("C-0812", NO_EDITION_ADMIN),
    ("C-0817#2", NO_CORRELATION_READS),
    ("C-0814", NO_EDITION_ADMIN),
    ("C-0636", NO_EDITION_ADMIN),
    ("C-1057", NO_EDITION_ADMIN),
    ("C-0630", PENDING_ONE_STEP),
    ("C-1051", PENDING_ONE_STEP),
    ("C-1333", PENDING_PURGE),
    ("C-1334", PENDING_PURGE),
    ("C-1335", PENDING_PURGE),
    ("C-1336", PENDING_PURGE),
    ("C-1337", PENDING_PURGE),
    ("C-1338", PENDING_PURGE),
    ("C-1339", PENDING_PURGE),
    // edition_propagation.feature
    // event_receiver.feature
    ("C-1238", UNBOUND_RECEIVER),
    ("C-1239", UNBOUND_RECEIVER),
    ("C-1240", UNBOUND_RECEIVER),
    ("C-1241", UNBOUND_RECEIVER),
    ("C-1242", UNBOUND_RECEIVER),
    ("C-1243", UNBOUND_RECEIVER),
    ("C-1244", UNBOUND_RECEIVER),
    ("C-1245", UNBOUND_RECEIVER),
    ("C-1247", UNBOUND_RECEIVER),
    ("C-1248", UNBOUND_RECEIVER),
    ("C-1249", UNBOUND_RECEIVER),
    ("C-1250", UNBOUND_RECEIVER),
    ("C-1246", UNBOUND_RECEIVER),
    // fact_flow.feature
    // handler_failure.feature
    ("C-1160#1", SPACED_PLACEHOLDER),
    ("C-1160#2", SPACED_PLACEHOLDER),
    ("C-1166#1", SPACED_PLACEHOLDER),
    ("C-1166#2", SPACED_PLACEHOLDER),
    ("C-1166#3", SPACED_PLACEHOLDER),
    ("C-1166#4", SPACED_PLACEHOLDER),
    ("C-1508#1", PENDING_HANDLERS_ON_TASKS),
    ("C-1508#2", PENDING_HANDLERS_ON_TASKS),
    ("C-1165#1", PENDING_HANDLERS_ON_TASKS),
    ("C-1165#2", PENDING_HANDLERS_ON_TASKS),
    ("C-1483", PENDING_BROKER_FEED),
    ("C-1484", PENDING_ONE_STEP),
    ("C-1485", PENDING_HANDLERS_ON_TASKS),
    ("C-1486#1", PENDING_ONE_STEP),
    ("C-1486#2", PENDING_ONE_STEP),
    ("C-1486#3", PENDING_ONE_STEP),
    ("C-1487#1", PENDING_PURGE),
    ("C-1487#2", PENDING_PURGE),
    ("C-1487#3", PENDING_ONE_STEP),
    ("C-1487#4", PENDING_ONE_STEP),
    ("C-1456#1", PENDING_ONE_STEP),
    ("C-1456#2", PENDING_ONE_STEP),
    ("C-1472", PENDING_ONE_STEP),
    ("C-1167#1", PENDING_ONE_STEP),
    ("C-1167#2", PENDING_ONE_STEP),
    ("C-1167#3", PENDING_ONE_STEP),
    ("C-1168", PENDING_MESSAGE_OUTBOX),
    // handler_suspension.feature
    ("C-1176", UNBOUND_SUSPENSION),
    ("C-1177", UNBOUND_SUSPENSION),
    ("C-1178#1", UNBOUND_SUSPENSION),
    ("C-1178#2", UNBOUND_SUSPENSION),
    ("C-1178#3", UNBOUND_SUSPENSION),
    ("C-1179", UNBOUND_SUSPENSION),
    ("C-1180#1", UNBOUND_SUSPENSION),
    ("C-1180#2", UNBOUND_SUSPENSION),
    ("C-1181", UNBOUND_SUSPENSION),
    ("C-1182", UNBOUND_SUSPENSION),
    ("C-1183#1", UNBOUND_SUSPENSION),
    ("C-1183#2", UNBOUND_SUSPENSION),
    ("C-1209", UNBOUND_SUSPENSION),
    ("C-1210", UNBOUND_SUSPENSION),
    ("C-1446", PENDING_SUSPENDED_EDITION),
    // per_call_delivery.feature
    ("C-1303", PENDING_BOOKS),
    ("C-1304", PENDING_BOOKS),
    ("C-1305#1", PENDING_BOOKS),
    ("C-1305#2", PENDING_BOOKS),
    ("C-1306", PENDING_BOOKS),
    ("C-1307", PENDING_BOOKS),
    ("C-1308", PENDING_BOOKS),
    ("C-1309", PENDING_BOOKS),
    ("C-1310", PENDING_BOOKS),
    ("C-1317#1", PENDING_PURGE),
    ("C-1317#2", PENDING_PURGE),
    ("C-1317#3", PENDING_PURGE),
    ("C-1317#4", PENDING_PURGE),
    ("C-1317#5", PENDING_PURGE),
    ("C-1317#6", PENDING_PURGE),
    // policy_addressing.feature
    // policy_facts.feature
    ("C-1097", UNBOUND_DLQ_ADMIN),
    ("C-0977", PENDING_ONE_STEP),
    ("C-1095", PENDING_ONE_STEP),
    ("C-1096", PENDING_ONE_STEP),
    ("C-1098", PENDING_ONE_STEP),
    ("C-1099", PENDING_ONE_STEP),
    ("C-1145#1", UNBOUND_FAILURE_SETTING),
    ("C-1145#2", UNBOUND_FAILURE_SETTING),
    ("C-1494#1", PENDING_ONE_STEP),
    ("C-1494#2", PENDING_MESSAGE_OUTBOX),
    ("C-1495", PENDING_ONE_STEP),
    ("C-1496", PENDING_MESSAGE_OUTBOX),
    // policy_refusal.feature
    ("C-1488", PENDING_ONE_STEP),
    ("C-0981#2", PENDING_ONE_STEP),
    ("C-0981#3", PENDING_ONE_STEP),
    ("C-1513", PENDING_ONE_STEP),
    ("C-0616", PENDING_MESSAGE_OUTBOX),
    ("C-0674", PENDING_ONE_STEP),
    ("C-0835", PENDING_ONE_STEP),
    // process_manager_delivery.feature
    ("C-1077", DIVERGENCE_PM_ONE_EVENT),
    ("C-1232", UNBOUND_PM_PIPELINE),
    ("C-1233", UNBOUND_PM_PIPELINE),
    ("C-1234", UNBOUND_PM_PIPELINE),
    ("C-1235", UNBOUND_PM_PIPELINE),
    ("C-1236", UNBOUND_PM_PIPELINE),
    ("C-1237", UNBOUND_PM_PIPELINE),
    ("C-1000", PENDING_MESSAGE_OUTBOX),
    ("C-1498", PENDING_ONE_STEP),
    ("C-1499", PENDING_ONE_STEP),
    ("C-1514", PENDING_ONE_STEP),
    // processed_state.feature
    ("C-0771", PENDING_PURGE),
    ("C-0772#1", PENDING_PURGE),
    ("C-0772#2", PENDING_PURGE),
    ("C-0772#3", PENDING_PURGE),
    ("C-0773", PENDING_PURGE),
    ("C-0880", PENDING_PURGE),
    ("C-0881", PENDING_PURGE),
    ("C-1087", PENDING_PURGE),
    ("C-0882", PENDING_PURGE),
    ("C-1312", PENDING_PURGE),
    ("C-1313", PENDING_PURGE),
    ("C-1314", PENDING_PURGE),
    ("C-1315#1", PENDING_PURGE),
    ("C-1315#2", PENDING_PURGE),
    ("C-1315#3", PENDING_PURGE),
    ("C-1316", PENDING_PURGE),
    ("C-1331", PENDING_PURGE),
    ("C-1332", PENDING_PURGE),
    ("C-1340", PENDING_PURGE),
    ("C-1341", PENDING_PURGE),
    ("C-1342", PENDING_PURGE),
    ("C-1344#1", PENDING_PURGE),
    ("C-1344#2", PENDING_PURGE),
    ("C-1347#1", PENDING_PURGE),
    ("C-1347#2", PENDING_PURGE),
    ("C-1348", PENDING_PURGE),
    ("C-1349", PENDING_PURGE),
    ("C-1365", PENDING_PURGE),
    ("C-1437", PENDING_PURGE),
    ("C-1442#1", PENDING_PURGE),
    ("C-1442#2", PENDING_PURGE),
    ("C-1443#1", PENDING_PURGE),
    ("C-1443#2", PENDING_PURGE),
    ("C-1444#1", PENDING_PURGE),
    ("C-1444#2", PENDING_PURGE),
    ("C-1444#3", PENDING_PURGE),
    ("C-1445#1", PENDING_PURGE),
    ("C-1445#2", PENDING_PURGE),
    ("C-1445#3", PENDING_PURGE),
    ("C-1464", PENDING_PURGE),
    ("C-1465", PENDING_PURGE),
    ("C-1466", PENDING_PURGE),
    ("C-1467", PENDING_PURGE),
    ("C-1468", PENDING_PURGE),
    ("C-1469#1", PENDING_PURGE),
    ("C-1469#2", PENDING_PURGE),
    ("C-1470", PENDING_PURGE),
    ("C-1471", PENDING_PURGE),
    // projector_own_position.feature
    ("C-1276", DIVERGENCE_OWN_POSITION_REDELIVERY),
    ("C-1277", DIVERGENCE_OWN_POSITION_START),
    ("C-1278", DIVERGENCE_OWN_POSITION_START),
    ("C-1279", NO_IN_MEMORY_STORE_IDENTITY),
    ("C-1281#1", PENDING_OWN_POSITION),
    ("C-1281#2", PENDING_OWN_POSITION),
    ("C-1281#3", PENDING_OWN_POSITION),
    ("C-1281#4", PENDING_OWN_POSITION),
    ("C-1430#1", PENDING_HANDLERS_ON_TASKS),
    ("C-1430#2", PENDING_HANDLERS_ON_TASKS),
    ("C-1431", PENDING_OWN_POSITION),
    ("C-1432", PENDING_OWN_POSITION),
    // projector_delivery.feature
    ("C-0838", UNBOUND),
    ("C-0841", NO_CLOUDEVENTS),
    ("C-0842", NO_CLOUDEVENTS),
    // delivery_configurations.feature
    ("C-1265#2", PENDING_BROKER_FEED),
    ("C-1266#1", PENDING_BROKER_FEED),
    ("C-1266#2", PENDING_BROKER_FEED),
    ("C-1474#1", PENDING_HANDLERS_ON_TASKS),
    ("C-1474#2", PENDING_BROKER_FEED),
    ("C-1475#1", PENDING_HANDLERS_ON_TASKS),
    ("C-1475#2", PENDING_REMOTE_FEED),
    ("C-1475#3", PENDING_BROKER_FEED),
    ("C-1476", PENDING_BROKER_FEED),
    // reactor_delivery.feature
    ("C-1507", PENDING_HANDLERS_ON_TASKS),
    ("C-1410", PENDING_REACTOR_STATE),
    ("C-1411", PENDING_REACTOR_STATE),
    ("C-1412", PENDING_REACTOR_STATE),
    ("C-1413", PENDING_REACTOR_STATE),
    ("C-1414", PENDING_REACTOR_STATE),
    ("C-1415", PENDING_REACTOR_STATE),
    ("C-1433", PENDING_REACTOR_STATE),
    ("C-1434", PENDING_REACTOR_STATE),
    ("C-1438", PENDING_REACTOR_STATE),
    ("C-1439#1", PENDING_REACTOR_STATE),
    ("C-1439#2", PENDING_REACTOR_STATE),
    ("C-1440", PENDING_REACTOR_STATE),
    ("C-1441", PENDING_REACTOR_STATE),
    ("C-1460", PENDING_REACTOR_STATE),
    ("C-1462#1", PENDING_REACTOR_STATE),
    ("C-1462#2", PENDING_REACTOR_STATE),
    ("C-1462#3", PENDING_REACTOR_STATE),
    ("C-1463#1", PENDING_REACTOR_STATE),
    ("C-1463#2", PENDING_REACTOR_STATE),
    // readiness.feature
    // A replay recorded applied or failed is the DLQ admin's; deleting a
    // letter from the store is bound (C-1131).
    ("C-1130", NO_BUS_REPLAY),
    ("C-1132", NO_BUS_REPLAY),
    ("C-1184", UNBOUND_SUSPENSION),
    ("C-1135", PENDING_ONE_STEP),
    ("C-1138#1", PENDING_HANDLERS_ON_TASKS),
    ("C-1138#2", PENDING_HANDLERS_ON_TASKS),
    ("C-1138#3", PENDING_HANDLERS_ON_TASKS),
    ("C-1500", PENDING_HANDLERS_ON_TASKS),
    ("C-1501", PENDING_OWN_POSITION),
    // readiness_admin.feature
    ("C-1149", UNBOUND_READINESS_ADMIN),
    ("C-1150", UNBOUND_READINESS_ADMIN),
    ("C-1151", UNBOUND_READINESS_ADMIN),
    ("C-1152#1", UNBOUND_READINESS_ADMIN),
    ("C-1152#2", UNBOUND_READINESS_ADMIN),
    // root_fields.feature
    ("C-1104", UNBOUND_ROOT_FIELD),
    ("C-1107", IN_PROCESS_CHAIN),
    // rules_version.feature
    ("C-0554#1", NO_QUERY_SNAPSHOT),
    ("C-0555#1", NO_QUERY_SNAPSHOT),
    ("C-0560#1", NO_QUERY_SNAPSHOT),
    ("C-1435", UNBOUND_SNAPSHOT_WRITE),
    // runtime_health.feature
    ("C-1185", UNBOUND_RUNTIME_HEALTH),
    ("C-1186", UNBOUND_RUNTIME_HEALTH),
    ("C-1187", UNBOUND_RUNTIME_HEALTH),
    ("C-1188", UNBOUND_APP_RUNTIME_HEALTH),
    ("C-1189", UNBOUND_RUNTIME_HEALTH),
    ("C-1190", UNBOUND_APP_RUNTIME_HEALTH),
    ("C-1191#1", UNBOUND_RUNTIME_HEALTH),
    ("C-1191#2", UNBOUND_RUNTIME_HEALTH),
    ("C-1191#3", UNBOUND_RUNTIME_HEALTH),
    ("C-1192", UNBOUND_APP_RUNTIME_HEALTH),
    ("C-1195", UNBOUND_APP_RUNTIME_HEALTH),
    ("C-1196", UNBOUND_RUNTIME_HEALTH),
    ("C-1197", UNBUILT_RUNTIME_HEALTH),
    ("C-1198", UNBUILT_RUNTIME_HEALTH),
    ("C-1199", UNBOUND_RUNTIME_HEALTH),
    ("C-1200", UNBOUND_RUNTIME_HEALTH),
    ("C-1502#1", PENDING_DISK_PROBE),
    ("C-1502#2", PENDING_DISK_PROBE),
    ("C-1502#3", PENDING_DISK_PROBE),
    ("C-1503", PENDING_DISK_PROBE),
    ("C-1504", PENDING_HANDLERS_ON_TASKS),
    ("C-1505", PENDING_HANDLERS_ON_TASKS),
    ("C-1506", PENDING_PUBLISH_OUTBOX),
    // state_building.feature
    ("C-0281", UNBOUND_FOLD),
    ("C-0282", UNBOUND_FOLD),
    ("C-0283", UNBOUND_FOLD),
    ("C-0284", UNBOUND_FOLD),
    ("C-0285", UNBOUND_FOLD),
    ("C-0286", UNBOUND_FOLD),
    ("C-0288", UNBOUND_FOLD),
    ("C-0289", UNBOUND_FOLD),
    ("C-0290", UNBOUND_FOLD),
    ("C-0291", UNBOUND_FOLD),
    ("C-0292", UNBOUND_FOLD),
    ("C-0293", UNBOUND_FOLD),
    ("C-0294", UNBOUND_FOLD),
    ("C-0299", UNBOUND_FOLD),
    ("C-0300", UNBOUND_FOLD),
    ("C-0301", UNBOUND_FOLD),
    ("C-0302", UNBOUND_FOLD),
    // subscriptions.feature
    ("C-0827", NO_CORRELATION_READS),
    ("C-0828", NO_CORRELATION_READS),
    ("C-0829", NO_CORRELATION_READS),
    ("C-0830#4", NO_CORRELATION_READS),
    ("C-0830#5", NO_CORRELATION_READS),
    ("C-0830#6", NO_CORRELATION_READS),
    ("C-0830#7", NO_CORRELATION_READS),
    ("C-0830#8", NO_CORRELATION_READS),
    ("C-0831#2", NO_CORRELATION_READS),
    ("C-1515#1", PENDING_PURGE),
    ("C-1515#2", PENDING_PURGE),
    ("C-1515#3", PENDING_PURGE),
    ("C-1515#4", PENDING_PURGE),
    // sync_modes.feature
    ("C-0425", IN_PROCESS_CHAIN),
    ("C-0427", IN_PROCESS_CHAIN),
    ("C-0429", IN_PROCESS_CHAIN),
    ("C-1457", PENDING_HANDLERS_ON_TASKS),
    ("C-1458#1", PENDING_HANDLERS_ON_TASKS),
    ("C-1458#2", PENDING_HANDLERS_ON_TASKS),
    ("C-1458#3", PENDING_HANDLERS_ON_TASKS),
    ("C-1459", PENDING_HANDLERS_ON_TASKS),
    // temporal_query.feature
    ("C-0402", NO_QUERY_SNAPSHOT),
    ("C-0404", NO_QUERY_SNAPSHOT),
    ("C-0405", NO_QUERY_SNAPSHOT),
    // upcasting.feature
    ("C-0586", UNBOUND),
    ("C-1007", NO_BOOK_INPUT),
    ("C-1251", UNBOUND_SNAPSHOT_UPCAST),
    // wire_versioning.feature
    ("C-0883", UNBOUND_WIRE_VERSIONING),
    ("C-0884", UNBOUND_WIRE_VERSIONING),
    ("C-0885", UNBOUND_WIRE_VERSIONING),
    ("C-0886", UNBOUND_WIRE_VERSIONING),
    ("C-0887", UNBOUND_WIRE_VERSIONING),
    ("C-0888", UNBOUND_WIRE_VERSIONING),
    ("C-0889", UNBOUND_WIRE_VERSIONING),
    ("C-0890", UNBOUND_WIRE_VERSIONING),
    ("C-0891", UNBOUND_WIRE_VERSIONING),
    ("C-0892", UNBOUND_WIRE_VERSIONING),
    ("C-0893", UNBOUND_WIRE_VERSIONING),
];

/// The coordinator-contract tier's tags, of the four kinds.
pub(crate) const TIER: Tier = Tier {
    name: "coordinator-contract",
    kinds: &["divergence_", "unsupported_", "unbound", "pending_"],
    tagged: TAGGED,
};

/// Every scenario carries one ID.
#[test]
fn every_scenario_has_one_id() {
    TIER.check_ids(&super::fs(), std::path::Path::new(&super::features()));
}

/// Every tag names a scenario, or one of its rows, of the tier, once.
#[test]
fn every_tag_names_a_scenario_once() {
    TIER.check_names(&super::fs(), std::path::Path::new(&super::features()));
}

/// Every tag is a divergence, an unsupported surface or unbound.
#[test]
fn every_tag_is_of_a_kind() {
    TIER.check_kinds();
}
