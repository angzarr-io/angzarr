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

pub(crate) use angzarr_scenario_tags::{key, stale, values, Ended, Ending, Tag, Tier};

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

/// Nothing reads or follows a correlation (ruling 352): it stays on each
/// event and in the log. angzarr-coordinator-grpc's edge answers
/// GetCorrelatedEvents and a Subscribe naming a correlation
/// (`CorrelationFrom`) UNIMPLEMENTED, malformed or not.
const NO_CORRELATION_READS: Tag = Tag {
    name: "unsupported_correlation_reads",
    why: "GetCorrelatedEvents and Subscribe's CorrelationFrom are dropped (ruling 352) and answered UNIMPLEMENTED by angzarr-coordinator-grpc's edge, which angzarr-embedded-serve serves",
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

/// No CloudEvents output: angzarr-embedded publishes nothing to a sink.
const NO_CLOUDEVENTS: Tag = Tag {
    name: "unsupported_cloudevents",
    why: "no CloudEvents sink: nothing is published outside the process",
};

/// The router's own tests hold these.
const UNBOUND_ROUTER: Tag = Tag {
    name: "unbound_router",
    why: "the router's: it answers for a type that no handler takes, before business logic; \
          this runner stands in for the router and the business logic at once",
};

/// The kernel uses a snapshot made under an earlier version of the same major
/// one, build metadata aside, as queries do (C-0554).
const PENDING_SAME_VERSION: Tag = Tag {
    name: "pending_same_version",
    why: "a snapshot made under a compatible earlier rules version is used; only one made under \
          the very same version is to be",
};

/// `reasons.proto` tells a client that its events do not commute with the
/// window's (`ANGZARR_REASON_CONFLICT_NOT_COMMUTATIVE`), and an event handler
/// that the target has moved.
const PENDING_SEQUENCE_ERROR: Tag = Tag {
    name: "pending_sequence_error",
    why: "a client's COMMUTATIVE command that conflicts is answered \
          ANGZARR_REASON_CONFLICT_NOT_COMMUTATIVE, as reasons.proto documents",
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

/// Subscribe sends what commits once the subscription is open, and nothing
/// older (ruling 80): no catch-up, no resume point and no cursor. The pinned
/// spec's scenarios ask for all three; the spec bump that removes them removes
/// these tags. The live behaviour is held by angzarr-coordinator-grpc's tests.
const LIVE_ONLY: Tag = Tag {
    name: "divergence_live_only",
    why: "Subscribe is live only (ruling 80): it sends what commits once open, reads no cursor and no resume point, and the pinned spec's scenarios ask for a catch-up",
};

/// An outline whose step is a placeholder named with a space
/// (`<destination failure>`): the runner leaves it unsubstituted, so the
/// step reaches the bindings as `<destination failure>` and none matches.
/// A one-word name would be substituted; the spec's to rename.
const SPACED_PLACEHOLDER: Tag = Tag {
    name: "unbound_spaced_placeholder",
    why: "the outline's step is a placeholder named with a space, which the runner leaves unsubstituted, so no binding can match it",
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
/// tests (`tests/it/runtime_health.rs`, `runtime_health.test.rs`);
/// this runner drives the kernel over a store and binds no
/// App, listener or health service.
const UNBOUND_RUNTIME_HEALTH: Tag = Tag {
    name: "unbound_runtime_health",
    why: "a runtime's health statuses and runtime readiness (decision 14.164) are an App's served by a bound listener, proved by angzarr-coordinator-grpc's and angzarr-embedded-host's own tests; this runner drives the kernel and binds neither",
};

/// What decision 14.164 asks of an App beyond reporting its conditions
/// that is built: the test write that finds a refused write's store takes
/// writes again (C-1188: `Observed::recover`, a task of the App's), which
/// leaves nothing in the store (C-1502: angzarr-store-sqlite's
/// `probe_write.test.rs`) and backs off until work lands (C-1503), no new
/// delivery while unwritable (C-1190: `EventHandlers`), the gauge of
/// halted handlers (C-1195), and a store damaged alerted and conditioned
/// by the App's store (`Observed`) and never dead-lettered for, its step
/// held or its output owed to be run again (C-1192:
/// `handle_retries.test.rs`, `served.test.rs`), each proved by
/// angzarr-embedded's and angzarr-embedded-host's own tests
/// (`recover.test.rs`, `observed.test.rs`, `app.test.rs`,
/// `handlers.test.rs`, `failures.test.rs`); this runner drives the kernel over a store and
/// binds no App, meter or alert.
const UNBOUND_APP_RUNTIME_HEALTH: Tag = Tag {
    name: "unbound_app_runtime_health",
    why: "decision 14.164's test write after a refused one, delivery pause while unwritable, halted-handler gauge and letter-free damaged store are an App's, proved by angzarr-embedded's and angzarr-embedded-host's own tests; this runner drives the kernel and binds no App",
};

/// What decision 14.164 asks of a runtime beyond reporting its conditions,
/// not built in angzarr-embedded yet: the distributed coordinator's own
/// conditions (C-1197, C-1198: no embedded component answers Describe
/// late, and no sidecar's reach is a runtime condition there).
const UNBUILT_RUNTIME_HEALTH: Tag = Tag {
    name: "unbound_runtime_health_unbuilt",
    why: "decision 14.164's coordinator conditions are not built in angzarr-embedded yet",
};

/// An operator's suspension of a handler at one stream or a whole aggregate
/// (decision 14.163), and SUSPENDED: built in its own unit of work.
const UNBOUND_SUSPENSION: Tag = Tag {
    name: "unbound_suspension",
    why: "an operator's suspension of a handler (decision 14.163) is its own unit of work",
};

/// The runtime asks a projector keeping its own position where it is
/// before it hands a stream (each stream's, as
/// the stream's turn comes), so after the coordinator's crash a run the
/// projector committed is never handed again: the redelivery the
/// projector would deduplicate does not happen.
const DIVERGENCE_OWN_POSITION_REDELIVERY: Tag = Tag {
    name: "divergence_own_position_redelivery",
    why: "the runtime asks a projector keeping its own position where it is before handing a stream, so a run it committed before the coordinator crashed is never handed again",
};

/// The readiness admin service, ReadinessAdminService (decision 14.162,
/// A1): built in its own unit of work. Readiness itself is read through
/// the host, `App::readiness` (readiness.feature).
const UNBOUND_READINESS_ADMIN: Tag = Tag {
    name: "unbound_readiness_admin_service",
    why: "ReadinessAdminService (decision 14.162, A1) is its own unit of work; readiness is read through App::readiness",
};

/// A suspension names its handler: none holds every handler at once (ruling
/// 403), so `angzarr_ports::Suspension` always has a component.
const NO_SUSPENSION_OF_EVERY_HANDLER: Tag = Tag {
    name: "unsupported_suspension_of_every_handler",
    why: "suspending every handler with one call is dropped (ruling 403): a suspension names its handler",
};

/// No feed of how a handler or the runtime stands is served (ruling 403):
/// WatchComponentReadiness and WatchRuntimeReadiness are answered
/// UNIMPLEMENTED; readiness is asked for, and `grpc.health.v1`'s own watch
/// is served.
const NO_READINESS_WATCH: Tag = Tag {
    name: "unsupported_readiness_watch",
    why: "WatchComponentReadiness and WatchRuntimeReadiness are dropped (ruling 403) and answered UNIMPLEMENTED by angzarr-coordinator-grpc; readiness is asked for",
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

/// Decision 14.168's event receiver scenarios (event_receiver.feature): built
/// in angzarr-embedded (the park mark, release with an immediate catch-up, a
/// park kept across a restart, a DUPLICATE second replay, a resequenced replay
/// validated, warned, a projector's by its opt-in and held by a park) and held
/// to it by angzarr-embedded's own tests (`dlq_admin.test.rs`, `halts.test.rs`,
/// `event_handler.test.rs`), but their Background (an inventory aggregate
/// refusing StockShort, an order policy, a fulfillment aggregate and an order
/// projector) and their steps are not bound by this runner yet.
const UNBOUND_RECEIVER: Tag = Tag {
    name: "unbound_event_receiver",
    why: "event_receiver.feature's Background and steps (an order policy, a fulfillment aggregate and an order projector over an inventory aggregate) are not bound by this runner yet; angzarr-embedded's own tests hold decision 14.168's receiver rules",
};

/// Event handlers on their own tasks, fed by one hub: a handler waits on a
/// stream at a failure that may pass, for as long as it takes, and holds it
/// at an event that does not decode; what it waited on is marked in its
/// position and gone on with at a start; its start time; HandleSync through
/// the same entry; a stop that says what was left; and a held stream's
/// reason in its readiness. An App runs them so; this runner starts them
/// beside one call and stops them after it.
const UNBOUND_HANDLERS_ON_TASKS: Tag = Tag {
    name: "unbound_handlers_on_tasks",
    why: "this runner starts the event handlers beside one call and stops them after it, so no step keeps one running across a wait, a restart or a stop; tested in angzarr-embedded and angzarr-embedded-host",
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

/// An output's id, made from the event, the handler, the stream it goes to,
/// its type and its rank among those of that type there, so that an answer
/// given again in another order repeats nothing; and a client's message
/// refused when nothing identifies it. The kernel makes an output's id from
/// its index in the answer, and an id from a message's bytes where a client
/// gives none.
const PENDING_MESSAGE_IDS: Tag = Tag {
    name: "pending_message_ids",
    why: "an output's id is made from its index in the answer, not from its stream, type and rank, and a client's message with no id is given one made from its bytes, not refused and not known by the fields its type marks",
};

/// What becomes of a handler that goes on failing: one letter a stream,
/// counting each failure, put back by itself once it is old enough; no
/// second call while one hangs; a handler suspended everywhere once too many
/// of its streams have stopped; and events left unhandled, with no letter,
/// while what every event needs is away.
const PENDING_HOLDS: Tag = Tag {
    name: "pending_handler_holds",
    why: "not built: a letter counting each failure and put back by its age, no second call while one hangs, a handler suspended everywhere at a number of stopped streams, and no letter while what every event needs is away",
};

/// A subject's sensitive values shredded, the event that tells each handler
/// so, and a key store that is away.
const PENDING_SHRED: Tag = Tag {
    name: "pending_shred",
    why: "not built: no value is sealed for a subject in the kernel, so nothing is shredded and no key store is asked",
};

/// The saved list of streams a handler has not finished, from which a start
/// goes on with no later event needed.
const PENDING_UNFINISHED: Tag = Tag {
    name: "pending_unfinished_streams",
    why: "not built: no list of unfinished streams is saved, so a stream left behind by a crash is looked at when its next event arrives or a person asks",
};

/// A projector's entry for a stream, kept by the platform: looked up, made
/// again from the stream, and read through an alias.
const PENDING_ENTRIES: Tag = Tag {
    name: "pending_projector_entries",
    why: "not built: the kernel keeps no projector's entry, so there is no lookup, no entry to make again and no alias",
};

/// A synchronous call's wait for handlers of any kind, each answered with a
/// result or an error of its own.
const PENDING_SYNC_HANDLERS: Tag = Tag {
    name: "pending_sync_handlers",
    why: "not built: a synchronous call names projectors alone and runs its whole chain first, and a projector that fails fails the call, not its own result",
};

/// An aggregate's answer naming an event as its cause: no message has a
/// field for it, so no business code can give the answer refused here.
const NO_NAMED_CAUSE: Tag = Tag {
    name: "unsupported_named_cause",
    why: "an aggregate's answer (component.v1 Accepted) has no field that names a cause, so no business code can give the answer the row refuses",
};

/// An output with no payload, refused with the whole answer it is in.
const PENDING_UNTYPED_OUTPUT: Tag = Tag {
    name: "pending_untyped_output",
    why: "an output whose payload names no type is sent, for its destination to refuse; it does not yet refuse the answer it is in before anything is sent",
};

/// An alert with no letter for a client's message that fails for good.
const PENDING_CLIENT_ALERT: Tag = Tag {
    name: "pending_client_alert",
    why: "a client's command that fails for good leaves a dead letter, whose line is the alert, and a client's fact leaves neither; an alert with no letter is not built for either",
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
    ("C-1473", PENDING_PURGE),
    // answer_declarations.feature
    ("C-1089#2", PENDING_CLIENT_ALERT),
    ("C-1089#5", NO_NAMED_CAUSE),
    ("C-1089#8", PENDING_CLIENT_ALERT),
    // catch_up.feature
    ("C-1520", UNBOUND),
    ("C-0994", UNBOUND),
    ("C-1449", UNBOUND_HANDLERS_ON_TASKS),
    ("C-1450", UNBOUND_HANDLERS_ON_TASKS),
    ("C-1476", PENDING_BROKER_FEED),
    ("C-1510", PENDING_BROKER_FEED),
    ("C-1511", PENDING_BROKER_FEED),
    ("C-0958", UNBOUND),
    ("C-1477", UNBOUND_HANDLERS_ON_TASKS),
    ("C-1478", UNBOUND_HANDLERS_ON_TASKS),
    ("C-1479", UNBOUND_HANDLERS_ON_TASKS),
    ("C-1518", PENDING_REMOTE_FEED),
    ("C-1532", PENDING_BROKER_FEED),
    ("C-1506", PENDING_PUBLISH_OUTBOX),
    // component_admission.feature
    ("C-1120", UNBOUND_COMPONENT_TASKS),
    // component_discovery.feature
    ("C-0561", UNBOUND_HOST),
    ("C-0562", UNBOUND_HOST),
    ("C-0563", UNBOUND_HOST),
    ("C-1127", SHAPE_AT_START),
    ("C-0564", UNBOUND_HOST),
    ("C-0687", UNBOUND_HOST),
    ("C-0836", UNBOUND_HOST),
    ("C-0566", UNBOUND_HOST),
    // concurrency.feature
    ("C-0728#6", PENDING_PURGE),
    ("C-1125", UNBOUND_COMPONENT_TASKS),
    ("C-1719", PENDING_MESSAGE_IDS),
    ("C-1720", PENDING_MESSAGE_IDS),
    ("C-1721", PENDING_MESSAGE_IDS),
    ("C-1016#3", PENDING_SHRED),
    ("C-1017#1", PENDING_SEQUENCE_ERROR),
    ("C-1017#3", PENDING_SEQUENCE_ERROR),
    ("C-0155#5", UNBOUND),
    // delivery_configurations.feature
    ("C-1265#2", PENDING_BROKER_FEED),
    ("C-1265#3", UNBOUND),
    ("C-1266#1", PENDING_BROKER_FEED),
    ("C-1266#2", PENDING_BROKER_FEED),
    ("C-1266#3", UNBOUND),
    ("C-1475#1", UNBOUND_HANDLERS_ON_TASKS),
    ("C-1475#2", PENDING_REMOTE_FEED),
    ("C-1475#3", PENDING_BROKER_FEED),
    ("C-1483", PENDING_BROKER_FEED),
    // dlq_admin.feature
    ("C-0802", DLQ_ADMIN_IN_PROCESS),
    ("C-1029", UNBOUND_DLQ_ADMIN),
    ("C-0804", UNBOUND_DLQ_ADMIN),
    ("C-1030", DLQ_ADMIN_IN_PROCESS),
    ("C-1031", UNBOUND_DLQ_ADMIN),
    ("C-1032", DLQ_ADMIN_IN_PROCESS),
    ("C-1153", UNBOUND_DLQ_ADMIN),
    ("C-1154", DLQ_ADMIN_IN_PROCESS),
    ("C-1155", UNBOUND_DLQ_ADMIN),
    // ended_streams.feature
    ("C-1316", PENDING_PURGE),
    ("C-1066", PENDING_PURGE),
    ("C-1333", PENDING_PURGE),
    ("C-1334", PENDING_PURGE),
    ("C-1064", PENDING_PURGE),
    ("C-1722", PENDING_PURGE),
    // event_receiver.feature
    ("C-1239", UNBOUND_RECEIVER),
    ("C-1238", UNBOUND_RECEIVER),
    ("C-0838", UNBOUND),
    // fact_flow.feature
    ("C-1069#4", UNBOUND),
    ("C-0682", UNBOUND_ROUTER),
    ("C-0965", UNBOUND),
    ("C-0786#1", UNBOUND),
    ("C-0786#2", UNBOUND),
    ("C-0786#4", UNBOUND),
    ("C-0786#5", UNBOUND),
    ("C-0786#6", UNBOUND),
    ("C-0786#8", UNBOUND),
    ("C-0786#9", UNBOUND),
    ("C-0786#10", UNBOUND),
    ("C-1714", UNBOUND),
    ("C-1124#1", UNBOUND_COMPONENT_TASKS),
    ("C-1124#2", UNBOUND),
    ("C-1530", UNBOUND),
    ("C-0518", UNBOUND),
    ("C-1600", UNBOUND),
    // handler_failure.feature
    ("C-1456", UNBOUND),
    ("C-1158", PENDING_HOLDS),
    ("C-1159", PENDING_HOLDS),
    ("C-1160", SPACED_PLACEHOLDER),
    ("C-1519", PENDING_REMOTE_FEED),
    ("C-1485", UNBOUND_HANDLERS_ON_TASKS),
    ("C-1715", PENDING_HOLDS),
    ("C-1538", PENDING_HOLDS),
    ("C-1166", SPACED_PLACEHOLDER),
    ("C-1165#1", UNBOUND_HANDLERS_ON_TASKS),
    ("C-1165#2", UNBOUND_HANDLERS_ON_TASKS),
    ("C-1165#3", UNBOUND),
    ("C-1526", UNBOUND),
    ("C-1547", PENDING_HOLDS),
    ("C-1725", PENDING_HOLDS),
    ("C-1716", PENDING_HOLDS),
    ("C-1723", PENDING_HOLDS),
    ("C-1717", PENDING_HOLDS),
    ("C-1718", PENDING_HOLDS),
    // handler_sources.feature
    ("C-1452", UNBOUND),
    ("C-1727", UNBOUND),
    ("C-1729", UNBOUND),
    // handler_suspension.feature
    ("C-1176", UNBOUND_SUSPENSION),
    ("C-1177", UNBOUND_SUSPENSION),
    ("C-1179", UNBOUND_SUSPENSION),
    ("C-1180", UNBOUND_SUSPENSION),
    ("C-1182", NO_SUSPENSION_OF_EVERY_HANDLER),
    ("C-1183", UNBOUND_SUSPENSION),
    ("C-1210", UNBOUND_SUSPENSION),
    ("C-1178", UNBOUND_SUSPENSION),
    // per_call_delivery.feature
    ("C-1317", PENDING_PURGE),
    ("C-1728", PENDING_PURGE),
    ("C-0772", PENDING_PURGE),
    ("C-1464", PENDING_PURGE),
    ("C-1466", PENDING_PURGE),
    ("C-1465", PENDING_PURGE),
    ("C-1053", PENDING_PURGE),
    ("C-1707", PENDING_SHRED),
    ("C-1712", PENDING_SHRED),
    // policy_addressing.feature
    ("C-0656#3", UNBOUND),
    ("C-0656#6", UNBOUND),
    ("C-0656#7", UNBOUND),
    ("C-0656#8", UNBOUND),
    ("C-0656#9", UNBOUND),
    ("C-1364", PENDING_MESSAGE_IDS),
    ("C-1453#2", PENDING_ONE_STEP),
    ("C-0992#2", UNBOUND),
    ("C-0992#3", UNBOUND),
    ("C-0992#4", PENDING_UNTYPED_OUTPUT),
    ("C-1167", PENDING_ONE_STEP),
    ("C-1437", PENDING_PURGE),
    ("C-1724", PENDING_PURGE),
    ("C-1349", PENDING_PURGE),
    ("C-1713", PENDING_PURGE),
    // policy_facts.feature
    ("C-1097", UNBOUND_DLQ_ADMIN),
    ("C-1494", PENDING_ONE_STEP),
    ("C-1487#1", PENDING_PURGE),
    ("C-1487#2", PENDING_PURGE),
    ("C-1487#3", PENDING_ONE_STEP),
    ("C-1487#4", PENDING_ONE_STEP),
    ("C-1488", PENDING_ONE_STEP),
    ("C-1726", PENDING_PURGE),
    ("C-1495", PENDING_ONE_STEP),
    // policy_refusal.feature
    ("C-0979#3", PENDING_REACTOR_STATE),
    ("C-1489#3", UNBOUND),
    ("C-1521", PENDING_ONE_STEP),
    // processed_state.feature
    ("C-0880", PENDING_PURGE),
    ("C-0881", PENDING_PURGE),
    ("C-1347", PENDING_PURGE),
    ("C-1348", PENDING_PURGE),
    ("C-1442", PENDING_PURGE),
    ("C-1443", PENDING_PURGE),
    ("C-1445", PENDING_PURGE),
    // projector_delivery.feature
    ("C-1276", DIVERGENCE_OWN_POSITION_REDELIVERY),
    ("C-0841", NO_CLOUDEVENTS),
    ("C-1701", PENDING_ENTRIES),
    ("C-1702", PENDING_ENTRIES),
    ("C-1703", PENDING_ENTRIES),
    ("C-1704", PENDING_ENTRIES),
    ("C-1705", PENDING_ENTRIES),
    // reactor_delivery.feature
    ("C-1289", PENDING_MESSAGE_IDS),
    ("C-1290", PENDING_MESSAGE_IDS),
    ("C-1709", UNBOUND),
    ("C-1291#1", UNBOUND),
    ("C-1291#2", UNBOUND),
    ("C-1291#3", PENDING_REACTOR_STATE),
    ("C-1291#4", PENDING_REACTOR_STATE),
    ("C-1463", PENDING_REACTOR_STATE),
    ("C-1410", PENDING_REACTOR_STATE),
    ("C-1413", PENDING_REACTOR_STATE),
    ("C-1441", PENDING_REACTOR_STATE),
    ("C-1462", PENDING_REACTOR_STATE),
    ("C-1411", PENDING_REACTOR_STATE),
    ("C-1700", PENDING_ENTRIES),
    ("C-1711", PENDING_ENTRIES),
    ("C-1439", PENDING_REACTOR_STATE),
    // readiness.feature
    ("C-1138", PENDING_HOLDS),
    ("C-1184", UNBOUND_SUSPENSION),
    ("C-1500", UNBOUND_HANDLERS_ON_TASKS),
    ("C-1501", PENDING_OWN_POSITION),
    ("C-1523", PENDING_HOLDS),
    ("C-1540", PENDING_HOLDS),
    ("C-1544", PENDING_SHRED),
    ("C-1549", PENDING_HOLDS),
    // readiness_admin.feature
    ("C-1149", UNBOUND_READINESS_ADMIN),
    ("C-1150", UNBOUND_READINESS_ADMIN),
    ("C-1528", UNBOUND_READINESS_ADMIN),
    ("C-1529", UNBOUND_READINESS_ADMIN),
    ("C-1151", NO_READINESS_WATCH),
    ("C-1152#1", UNBOUND_READINESS_ADMIN),
    ("C-1152#2", NO_READINESS_WATCH),
    // rules_version.feature
    ("C-0554#1", NO_QUERY_SNAPSHOT),
    ("C-0555#1", NO_QUERY_SNAPSHOT),
    ("C-0519", UNBOUND),
    ("C-0524#2", PENDING_SAME_VERSION),
    ("C-0524#3", PENDING_SAME_VERSION),
    ("C-0524#4", PENDING_SAME_VERSION),
    ("C-1435", UNBOUND),
    ("C-1603", UNBOUND),
    // runtime_health.feature
    ("C-1185", UNBOUND_RUNTIME_HEALTH),
    ("C-1186", UNBOUND_RUNTIME_HEALTH),
    ("C-1187", UNBOUND_RUNTIME_HEALTH),
    ("C-1188", UNBOUND_APP_RUNTIME_HEALTH),
    ("C-1502", UNBOUND_APP_RUNTIME_HEALTH),
    ("C-1503", UNBOUND_APP_RUNTIME_HEALTH),
    ("C-1189", UNBOUND_RUNTIME_HEALTH),
    ("C-1190", UNBOUND_APP_RUNTIME_HEALTH),
    ("C-1191", UNBOUND_RUNTIME_HEALTH),
    ("C-1192", UNBOUND_APP_RUNTIME_HEALTH),
    ("C-1193", PENDING_UNFINISHED),
    ("C-1195", UNBOUND_APP_RUNTIME_HEALTH),
    ("C-1197", UNBUILT_RUNTIME_HEALTH),
    ("C-1198", UNBUILT_RUNTIME_HEALTH),
    ("C-1199", UNBOUND_RUNTIME_HEALTH),
    ("C-1200", NO_READINESS_WATCH),
    ("C-1504", UNBOUND_HANDLERS_ON_TASKS),
    ("C-1539", PENDING_UNFINISHED),
    ("C-1541", PENDING_UNFINISHED),
    ("C-1542", PENDING_UNFINISHED),
    ("C-1545", PENDING_UNFINISHED),
    ("C-1548", PENDING_PURGE),
    // state_building.feature
    ("C-0283", UNBOUND_FOLD),
    ("C-1003", UNBOUND),
    ("C-0293", UNBOUND_FOLD),
    ("C-0288", UNBOUND_FOLD),
    // subscriptions.feature
    ("C-0822", LIVE_ONLY),
    ("C-0824", LIVE_ONLY),
    ("C-0825", LIVE_ONLY),
    ("C-1516", UNBOUND),
    ("C-0827", NO_CORRELATION_READS),
    ("C-0829", NO_CORRELATION_READS),
    ("C-0953", LIVE_ONLY),
    ("C-0956", LIVE_ONLY),
    ("C-0830#4", NO_CORRELATION_READS),
    ("C-0830#5", NO_CORRELATION_READS),
    ("C-1517", UNBOUND),
    // sync_modes.feature
    ("C-0985", UNBOUND),
    ("C-0204", UNBOUND),
    ("C-0986", UNBOUND),
    ("C-1474#1", UNBOUND_HANDLERS_ON_TASKS),
    ("C-1474#2", PENDING_BROKER_FEED),
    ("C-1522", PENDING_SYNC_HANDLERS),
    ("C-1457", UNBOUND_HANDLERS_ON_TASKS),
    ("C-0808", PENDING_SYNC_HANDLERS),
    ("C-1531", PENDING_SYNC_HANDLERS),
    ("C-0811", PENDING_SYNC_HANDLERS),
    ("C-1534", PENDING_SYNC_HANDLERS),
    ("C-1535", PENDING_SYNC_HANDLERS),
    ("C-0677", PENDING_SYNC_HANDLERS),
    ("C-1458", UNBOUND_HANDLERS_ON_TASKS),
    ("C-1536", PENDING_SYNC_HANDLERS),
    ("C-1537", PENDING_PURGE),
    ("C-1550", PENDING_PURGE),
    // temporal_query.feature
    ("C-0402", NO_QUERY_SNAPSHOT),
    ("C-0404", NO_QUERY_SNAPSHOT),
    ("C-0405", NO_QUERY_SNAPSHOT),
    // upcasting.feature
    ("C-0586", UNBOUND),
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
