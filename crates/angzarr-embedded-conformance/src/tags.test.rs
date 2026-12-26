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
//! A tag names a scenario by its ID (`C-1114`) or one row of an outline's
//! examples, counted from 1 across its tables (`C-1114#4`). The rules are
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

/// What an operator measures of the dead letters (MANAGE-MEASURE-001).
const PENDING_DLQ_MEASURES: Tag = Tag {
    name: "pending_dlq_measures",
    why: "no handler's dead letters are counted, nor their age told, on the meter that the host hands in",
};

/// An ingester's fact that fails is reported and stops its feed until the
/// next serve, the ingester's position left before the record: no
/// dead letter is kept of it (ruling 430).
const NO_INGESTER_LETTER: Tag = Tag {
    name: "divergence_no_ingester_letter",
    why: "no fact has a dead letter (ruling 430): one that fails is reported and stops its feed until the next serve, held by angzarr-embedded's ingester.test.rs",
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
/// (`ANGZARR_REASON_COMPONENT_STOPPED`) and a caller's deadline
/// (`ANGZARR_REASON_DEADLINE_PASSED`), are the local dispatcher's, slice
/// S2 of components on their own tasks (task gloomy-widget), which the
/// components are served through from S4 and S5. Until then a call is its
/// caller's own future, run in process: it has no inbox to fill, no stop
/// to find and no deadline. A call dropped before its write begins is bound
/// (C-1124#2).
const UNBOUND_COMPONENT_TASKS: Tag = Tag {
    name: "unbound_component_tasks",
    why: "the inbox, the stop and the caller's deadline are the local dispatcher's (slice S2 of components on their own tasks, gloomy-widget), which components are served through from S4 and S5: until then a call is its caller's own future, with no inbox, no stop and no deadline",
};

/// A runtime's own liveness and readiness (decision 14.164) asked of its
/// host's health service and readiness admin: the runtime's conditions are
/// the App's (`App::runtime_conditions`, set by its start, its shutdown and
/// its calls' store outcomes) and the statuses angzarr-coordinator-grpc's
/// `Server::runtime` serves from them, each proved by those crates' own
/// tests (`tests/it/runtime_health.rs`, `runtime_health.test.rs`). C-1185
/// and C-1189 are bound, on an App; no step drives these on one yet.
const UNBOUND_RUNTIME_HEALTH: Tag = Tag {
    name: "unbound_runtime_health",
    why: "a runtime's health statuses and runtime readiness (decision 14.164) are an App's served by a bound listener, proved by angzarr-coordinator-grpc's and angzarr-embedded-host's own tests; no step here drives it on this runner's App yet",
};

/// What decision 14.164 asks of an App beyond reporting its conditions
/// that is built: the test write that finds a refused write's store takes
/// writes again (C-1188: `Observed::recover`, a task of the App's), which
/// leaves nothing in the store (angzarr-store-sqlite's
/// `probe_write.test.rs`) and backs off until work lands (C-1503), a stuck
/// handler that never drains the runtime (C-1195), and a store damaged alerted and conditioned
/// by the App's store (`Observed`) and never dead-lettered for, its step
/// held to be run again (C-1192:
/// `handle_retries.test.rs`, `served.test.rs`), each proved by
/// angzarr-embedded's and angzarr-embedded-host's own tests
/// (`recover.test.rs`, `observed.test.rs`, `app.test.rs`,
/// `handlers.test.rs`). C-1190, no new delivery while unwritable, is bound, on
/// an App; no step drives these on one yet.
const UNBOUND_APP_RUNTIME_HEALTH: Tag = Tag {
    name: "unbound_app_runtime_health",
    why: "decision 14.164's test write after a refused one, undrained runtime beside a stuck handler and letter-free damaged store are an App's, proved by angzarr-embedded's and angzarr-embedded-host's own tests; no step here drives it on this runner's App yet",
};

/// What decision 14.164 asks of a runtime beyond reporting its conditions,
/// not built in angzarr-embedded yet: the distributed coordinator's own
/// conditions (C-1197, C-1198: no embedded component answers Describe
/// late, and no sidecar's reach is a runtime condition there).
const UNBUILT_RUNTIME_HEALTH: Tag = Tag {
    name: "unbound_runtime_health_unbuilt",
    why: "decision 14.164's coordinator conditions are not built in angzarr-embedded yet",
};

/// An operator's suspending of a handler, at one stream or a whole aggregate
/// (decision 14.163).
const UNBOUND_SUSPENSION: Tag = Tag {
    name: "unbound_suspension",
    why: "the spec parks an operator's suspending of a handler (@parked): only angzarr suspends one, and an operator resumes it",
};

/// The readiness admin service, ReadinessAdminService (decision 14.162,
/// A1): built in its own unit of work. No call answers how a handler
/// stands.
const UNBOUND_READINESS_ADMIN: Tag = Tag {
    name: "unbound_readiness_admin_service",
    why: "ReadinessAdminService (decision 14.162, A1) is its own unit of work; no call answers how a handler stands",
};

/// Decision 14.167's admin application: a component's registration with
/// it, its reflection of what each component serves, its forwarding and
/// its leases, and the embedded host's internal admin API. None is built
/// in angzarr-embedded yet; its suspension admin is the
/// kernel's, in process.
const UNBUILT_ADMIN_APPLICATION: Tag = Tag {
    name: "unbound_admin_application",
    why: "decision 14.167's admin application (registration, reflection, forwarding, leases) and the embedded host's internal admin API are not built in angzarr-embedded yet",
};

/// Decision 14.168's event receiver scenarios (event_receiver.feature): built
/// in angzarr-embedded and held to it by angzarr-embedded's own
/// tests (`handle.test.rs`, `event_handler.test.rs`), but their Background (an inventory aggregate
/// refusing StockShort, an order policy, a fulfillment aggregate and an order
/// projector) and their steps are not bound by this runner yet.
const UNBOUND_RECEIVER: Tag = Tag {
    name: "unbound_event_receiver",
    why: "event_receiver.feature's Background and steps (an order policy, a fulfillment aggregate and an order projector over an inventory aggregate) are not bound by this runner yet; angzarr-embedded's own tests hold decision 14.168's receiver rules",
};

/// Event handlers on their own tasks, fed by one hub: one stream waiting while
/// the others go on; its start time; and HandleSync through the same entry. An
/// App runs them so, and this runner's App too (`hosted.test.rs`); over the
/// kernel it starts them beside one call and stops them after it.
const UNBOUND_HANDLERS_ON_TASKS: Tag = Tag {
    name: "unbound_handlers_on_tasks",
    why: "it needs event handlers that keep running across a wait, a restart or a stop, as this runner's App has them; no step drives it there yet; tested in angzarr-embedded and angzarr-embedded-host",
};

/// A broker as a feed (NATS): an event settled once handled or given up, read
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

/// Events a broker could not be sent, kept and published in order when it
/// is back.
const PENDING_PUBLISH_OUTBOX: Tag = Tag {
    name: "pending_publish_outbox",
    why: "piece C2 (PublishOutbox): events a broker did not take are not kept",
};

/// A stream ended.
const PENDING_END: Tag = Tag {
    name: "pending_end",
    why: "piece H4: no request ends a stream",
};

/// A build without the feature `purge`.
const NOT_A_DELETE_BUILD_HERE: Tag = Tag {
    name: "unbound_plain_build",
    why: "this runner's kernel is built with `purge`; `just plain-purge` runs an application built without it",
};

/// A delete that waits for the handlers it names.
const PENDING_DELETE_WAITS: Tag = Tag {
    name: "pending_delete_waits",
    why: "not built: a delete that names handlers to be waited for is refused, UNIMPLEMENTED",
};

/// What a delete would take, asked for before it.
const PENDING_DELETE_PREVIEW: Tag = Tag {
    name: "pending_delete_preview",
    why: "not built: no call answers what a delete of a stream would take",
};

/// The listing of an aggregate's streams without its deleted ones.
const PENDING_DELETED_UNLISTED: Tag = Tag {
    name: "pending_deleted_unlisted",
    why: "piece H4: a deleted stream is listed, for it holds the mark that it was deleted",
};

/// One log line for each arrival of a client's message.
const PENDING_ARRIVAL_LOG: Tag = Tag {
    name: "pending_arrival_log",
    why: "not built: a message that fails is logged, one that is accepted, repeated or refused is not, and a malformed one is answered before anything is logged",
};

/// A state that cannot be turned into bytes.
const STATE_ALWAYS_BYTES: Tag = Tag {
    name: "divergence_state_always_bytes",
    why: "it cannot happen: a state is a protobuf message, whose encoding has no failure, or comes from its component as bytes",
};

/// A stream read from a time.
const PENDING_FROM_TIME: Tag = Tag {
    name: "pending_from_time",
    why: "not built: a query from a time is answered UNIMPLEMENTED",
};

/// A client's message that nothing identifies, refused; and a fact's id made
/// from the fields its type marks as its parts.
const PENDING_MESSAGE_IDS: Tag = Tag {
    name: "pending_message_ids",
    why: "a client's command with no id is given one, not refused, and a fact with none is not known by the fields its type marks",
};

/// What becomes of a handler that goes on failing: its letter's event put back
/// by itself once it is old enough; no second call while one hangs; a handler
/// suspended everywhere once too many of its streams have stopped; and events
/// left unhandled, with no letter, while its own process is away.
const PENDING_HOLDS: Tag = Tag {
    name: "pending_handler_holds",
    why: "not built: a letter's event put back by its age, no second call while one hangs, and no letter while the handler's own process is away",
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
    why: "not built: a synchronous call names projectors alone; a projector that fails fails the call, not its own result, and one that ordinary delivery told of the event first is said to have handled it already, without what it answered",
};

/// What the spec parks (`@parked`): nothing is built for it until it is needed.
const PARKED: Tag = Tag {
    name: "unsupported_parked",
    why: "the spec parks it (@parked): nothing is built for it until its revival condition holds",
};

/// A subscription held open while the store commits.
const UNBOUND_SUBSCRIPTION: Tag = Tag {
    name: "unbound_subscription",
    why: "no step keeps a subscription open while the store commits; held by angzarr-coordinator-grpc's subscribe tests",
};

/// The scheduler, its alarms and its clock.
const PENDING_SCHEDULER: Tag = Tag {
    name: "pending_scheduler",
    why: "not built: there is no scheduler, so no alarm is set, moved, cancelled or fired",
};

/// A store that takes no write, met by a client's message.
const NO_REFUSED_WRITE: Tag = Tag {
    name: "unbound_refused_write",
    why: "this runner's fact and command go to an in-memory store that refuses no write; held by angzarr-embedded's observed.test.rs and handle.test.rs",
};

/// What a platform hands an application, how its parts reach each other, and
/// what keeps it from starting: an App's.
const UNBOUND_APPLICATION: Tag = Tag {
    name: "unbound_application",
    why: "an App's: what its host hands it, the threads its hung calls take and what refuses its start; no step drives it on this runner's App yet",
};

/// Messages between components of one program, as objects.
const PENDING_OBJECTS_IN_PROCESS: Tag = Tag {
    name: "pending_objects_in_process",
    why: "not built (ruling 385): in one process a payload still travels as its encoded bytes, and each component decodes them",
};

/// What a store on disk keeps, through a crash, another process, an export.
const UNBOUND_STORE_KEEPING: Tag = Tag {
    name: "unbound_store_keeping",
    why: "a store on disk's: held by angzarr-ports' conformance suite and by angzarr-store-sqlite's and angzarr-store-transfer's tests; this runner's store is in memory",
};

/// A store keeps the snapshot that was written last. The kernel writes one with
/// the events it is taken after, so an older one is never the last.
const PENDING_OLDER_SNAPSHOT: Tag = Tag {
    name: "pending_older_snapshot",
    why: "a store keeps the snapshot written last and judges no sequence (angzarr-ports' contract), so an older one written by hand replaces a newer",
};

/// An unfit store or export, told by the reasons that the spec gives it.
const PENDING_STORE_REASONS: Tag = Tag {
    name: "pending_store_reasons",
    why: "not built: no store or import answers the reasons the spec has for an update that is needed or was done by another release, for content that has no place or for an import refused, and a store that was away is not judged when it is back",
};

/// While no description of an upcaster sidecar is held, only an old payload is
/// to wait.
const PENDING_CURRENT_TYPES_GO_ON: Tag = Tag {
    name: "pending_current_types_go_on",
    why: "while no checked description of an aggregate's upcaster sidecar is held, every payload waits, those of its current types too",
};

/// A call is its caller's future: dropped, by the caller or by the server that
/// keeps the caller's deadline, whatever of it had not ended ends.
/// angzarr-store-sqlite rolls a write back whose `COMMIT` had not begun.
const PENDING_BEGUN_WRITE: Tag = Tag {
    name: "pending_begun_write",
    why: "not built: nothing completes the write of a call that is dropped once the store was handed it, by its caller or at the deadline that a served call is ended at (one in process has none); unless its COMMIT had begun, the store rolls it back, so nothing is persisted, and the resend is decided anew",
};

/// No time limit ends a call to an aggregate's business logic (rulings 492
/// and 494).
const PENDING_TIME_LIMITS: Tag = Tag {
    name: "pending_time_limits",
    why: "not built: no time limit ends a call to an aggregate's business logic in process, so whoever sent the command that hangs waits for as long as it does, and is told nothing",
};

/// A stream with more to hand goes behind every stream that already waits
/// (angzarr-bus's `Lanes`), at a stop as before one.
const PENDING_LONGEST_WAITING_FIRST: Tag = Tag {
    name: "pending_longest_waiting_first",
    why: "the scenario is to be corrected in a later specification: its second event of order-1 is to be handled within the ten seconds of the stop, while events of many other orders wait: the bus gives the freed instance to the stream that has waited longest, so order-1's next event comes after theirs, and is cut off unless they are all handled in that time",
};

/// Several processes that take one aggregate's messages from a broker.
const PENDING_COMMAND_BUS: Tag = Tag {
    name: "pending_command_bus",
    why:
        "not built (task-nats.md): no command bus carries a message to a target in another process",
};

/// A command whose refusal was compensated, when its event is handled again.
const PENDING_COMPENSATED_ONCE: Tag = Tag {
    name: "pending_compensated_once",
    why: "not built (ruling 518, task-compensation.md): the trigger's stream is not looked in for a compensation before a command is sent again, so a compensated command is sent again and decided afresh",
};

/// Every tagged scenario, by ID or outline row, in the tier's file order.
const TAGGED: &[(&str, Tag)] = &[
    // admin.feature
    ("C-1222", UNBUILT_ADMIN_APPLICATION),
    ("C-1223", UNBUILT_ADMIN_APPLICATION),
    ("C-1224", UNBUILT_ADMIN_APPLICATION),
    ("C-1226", UNBUILT_ADMIN_APPLICATION),
    ("C-1227", UNBUILT_ADMIN_APPLICATION),
    ("C-1228", UNBUILT_ADMIN_APPLICATION),
    ("C-1229", UNBUILT_ADMIN_APPLICATION),
    // answer_declarations.feature
    ("C-1089#2", PENDING_SCHEDULER),
    ("C-1089#8", UNBOUND),
    // application.feature
    ("C-2100", UNBOUND_APPLICATION),
    ("C-2101#4", PENDING_COMMAND_BUS),
    ("C-2101#5", PENDING_COMMAND_BUS),
    ("C-2300", PENDING_COMMAND_BUS),
    ("C-2301", PENDING_COMMAND_BUS),
    ("C-2302", PENDING_COMMAND_BUS),
    ("C-2303", PENDING_COMMAND_BUS),
    ("C-2304", PENDING_COMMAND_BUS),
    ("C-2103#2", PARKED),
    ("C-2103#3", PARKED),
    ("C-2103#4", PARKED),
    ("C-2103#5", PARKED),
    ("C-2103#6", PARKED),
    ("C-2104#3", PENDING_TIME_LIMITS),
    ("C-2104#4", PARKED),
    ("C-2104#5", PARKED),
    ("C-2105", UNBOUND_APPLICATION),
    ("C-2106", UNBOUND_APPLICATION),
    ("C-2107", UNBOUND_APPLICATION),
    ("C-2108", PENDING_STORE_REASONS),
    ("C-2109", PENDING_OBJECTS_IN_PROCESS),
    ("C-2110", PENDING_OBJECTS_IN_PROCESS),
    ("C-2111", PENDING_OBJECTS_IN_PROCESS),
    // catch_up.feature
    ("C-0994", UNBOUND),
    ("C-2295", UNBOUND_HANDLERS_ON_TASKS),
    ("C-2296", UNBOUND_HANDLERS_ON_TASKS),
    ("C-2297", UNBOUND_HANDLERS_ON_TASKS),
    ("C-1449", UNBOUND_HANDLERS_ON_TASKS),
    ("C-1450", UNBOUND_HANDLERS_ON_TASKS),
    ("C-1476", PENDING_BROKER_FEED),
    ("C-1510", PENDING_BROKER_FEED),
    ("C-1511", PENDING_BROKER_FEED),
    ("C-0958", UNBOUND),
    ("C-1478", UNBOUND_HANDLERS_ON_TASKS),
    ("C-1479", UNBOUND_HANDLERS_ON_TASKS),
    ("C-1518", PENDING_REMOTE_FEED),
    ("C-1532", PENDING_BROKER_FEED),
    // component_admission.feature
    ("C-1199", UNBOUND_RUNTIME_HEALTH),
    ("C-1120", UNBOUND_COMPONENT_TASKS),
    ("C-2272", PENDING_SCHEDULER),
    ("C-2112", UNBOUND_COMPONENT_TASKS),
    ("C-2113", UNBOUND_COMPONENT_TASKS),
    ("C-2114", UNBOUND_COMPONENT_TASKS),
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
    ("C-0728#6", PENDING_END),
    ("C-1125#1", PENDING_BEGUN_WRITE),
    ("C-1125#2", PENDING_BEGUN_WRITE),
    ("C-1719", PENDING_MESSAGE_IDS),
    ("C-1720", PENDING_MESSAGE_IDS),
    ("C-1721", PENDING_MESSAGE_IDS),
    ("C-0155#5", UNBOUND),
    // dead_letter_queue.feature
    ("C-1477", UNBOUND_HANDLERS_ON_TASKS),
    ("C-2250", PENDING_DLQ_MEASURES),
    // delivery_configurations.feature
    ("C-1265#2", PENDING_BROKER_FEED),
    ("C-1265#3", UNBOUND),
    ("C-1266#1", PENDING_BROKER_FEED),
    ("C-1266#2", PENDING_BROKER_FEED),
    ("C-1266#3", UNBOUND),
    ("C-1475#2", PENDING_REMOTE_FEED),
    ("C-1475#3", PENDING_BROKER_FEED),
    ("C-1483", PENDING_BROKER_FEED),
    // ended_streams.feature
    ("C-1066", PENDING_END),
    ("C-1333", PENDING_END),
    ("C-1334", PENDING_END),
    ("C-1064", PENDING_END),
    ("C-1722#4", PENDING_END),
    // event_receiver.feature
    ("C-1238", UNBOUND_RECEIVER),
    ("C-0838", UNBOUND),
    // fact_flow.feature
    ("C-1069#4", UNBOUND),
    ("C-0682", UNBOUND_ROUTER),
    ("C-0965", UNBOUND),
    ("C-0786#2", UNBOUND),
    ("C-0786#3", UNBOUND_COMPONENT_TASKS),
    ("C-0786#4", UNBOUND_COMPONENT_TASKS),
    ("C-0786#5", UNBOUND_COMPONENT_TASKS),
    ("C-0786#6", UNBOUND_COMPONENT_TASKS),
    ("C-0786#7", NO_REFUSED_WRITE),
    ("C-0786#8", UNBOUND),
    ("C-0786#9", UNBOUND),
    ("C-1124#1", UNBOUND_COMPONENT_TASKS),
    ("C-1530", UNBOUND),
    ("C-0518", UNBOUND),
    ("C-2280#1", PENDING_END),
    ("C-2280#3", PENDING_END),
    ("C-2281#1", PENDING_END),
    ("C-1600", PENDING_ARRIVAL_LOG),
    ("C-2260#1", PENDING_MESSAGE_IDS),
    ("C-2260#2", PENDING_ARRIVAL_LOG),
    // handler_failure.feature
    ("C-2123", UNBOUND),
    ("C-1456", PENDING_ENTRIES),
    ("C-1519", PENDING_REMOTE_FEED),
    ("C-1485#1", UNBOUND),
    ("C-1485#2", UNBOUND),
    ("C-1485#3", PARKED),
    ("C-1715", UNBOUND_HANDLERS_ON_TASKS),
    ("C-1538", PENDING_HOLDS),
    ("C-1717#5", PARKED),
    ("C-1717#6", PARKED),
    ("C-1166#4", PARKED),
    ("C-1166#5", PARKED),
    ("C-1166#6", PARKED),
    ("C-1165#1", UNBOUND),
    ("C-1526#4", UNBOUND),
    ("C-2288", UNBOUND_HANDLERS_ON_TASKS),
    ("C-1540", PENDING_HOLDS),
    ("C-1549", PENDING_HOLDS),
    ("C-1506", PENDING_PUBLISH_OUTBOX),
    ("C-1547", PENDING_HOLDS),
    ("C-1725", PENDING_HOLDS),
    // handler_sources.feature
    ("C-1452", UNBOUND),
    ("C-1727", UNBOUND),
    ("C-1729", UNBOUND),
    // handler_suspension.feature
    ("C-1176", UNBOUND_SUSPENSION),
    ("C-1177", UNBOUND_SUSPENSION),
    ("C-1179", UNBOUND_SUSPENSION),
    ("C-1180", UNBOUND_SUSPENSION),
    ("C-1183", UNBOUND_SUSPENSION),
    ("C-1178", UNBOUND_SUSPENSION),
    ("C-2282", UNBOUND_SUSPENSION),
    // ingester_delivery.feature
    ("C-1300", NO_INGESTER_LETTER),
    // per_call_delivery.feature
    ("C-1317#2", UNBOUND),
    ("C-1317#3", UNBOUND),
    ("C-1466", PENDING_ENTRIES),
    ("C-1053", PENDING_END),
    // policy_addressing.feature
    ("C-0656#3", UNBOUND),
    ("C-0656#6", UNBOUND),
    ("C-0656#7", UNBOUND),
    ("C-0656#8", UNBOUND),
    ("C-0656#9", UNBOUND),
    ("C-2264", PENDING_SCHEDULER),
    ("C-1349", NOT_A_DELETE_BUILD_HERE),
    // policy_facts.feature
    ("C-1487#1", PENDING_END),
    ("C-1487#2", PENDING_END),
    // policy_refusal.feature
    ("C-2252", PENDING_COMPENSATED_ONCE),
    ("C-2299", PENDING_COMPENSATED_ONCE),
    // processed_state.feature
    ("C-1445", PENDING_DELETE_PREVIEW),
    ("C-1811", UNBOUND_STORE_KEEPING),
    ("C-1812", UNBOUND_STORE_KEEPING),
    ("C-1813", NOT_A_DELETE_BUILD_HERE),
    // projector_delivery.feature
    ("C-0841", NO_CLOUDEVENTS),
    ("C-1701", PENDING_ENTRIES),
    ("C-2261", NO_CLOUDEVENTS),
    ("C-1702", PENDING_ENTRIES),
    ("C-1703", PENDING_ENTRIES),
    ("C-1704", PENDING_ENTRIES),
    ("C-1705", PENDING_ENTRIES),
    ("C-2278", PENDING_ENTRIES),
    ("C-2279", PENDING_ENTRIES),
    // reactor_delivery.feature
    ("C-1709", UNBOUND),
    ("C-1291#1", UNBOUND),
    ("C-1291#2", UNBOUND),
    ("C-1291#3", UNBOUND),
    ("C-1291#4", UNBOUND),
    ("C-1291#5", PARKED),
    ("C-2262", UNBOUND),
    ("C-1463", PARKED),
    ("C-1410#1", PENDING_ENTRIES),
    ("C-1410#2", PENDING_ENTRIES),
    ("C-1410#3", PARKED),
    ("C-1410#4", PARKED),
    ("C-1410#5", PARKED),
    ("C-1413#1", PENDING_ENTRIES),
    ("C-1413#2", PARKED),
    ("C-1413#3", PARKED),
    ("C-1413#4", PARKED),
    ("C-1413#5", PARKED),
    ("C-1441", PARKED),
    ("C-1462", PARKED),
    ("C-1411#1", PENDING_ENTRIES),
    ("C-1411#2", PARKED),
    ("C-1411#3", PARKED),
    ("C-1700", PENDING_ENTRIES),
    ("C-2263", PENDING_ENTRIES),
    ("C-1711", PENDING_ENTRIES),
    ("C-1439#1", PENDING_ENTRIES),
    ("C-1439#2", PENDING_ENTRIES),
    ("C-1439#3", PARKED),
    ("C-1439#4", PARKED),
    ("C-1439#5", PARKED),
    ("C-1439#6", PARKED),
    // readiness.feature
    ("C-1138#1", UNBOUND_READINESS_ADMIN),
    ("C-1138#2", UNBOUND_READINESS_ADMIN),
    ("C-1138#3", UNBOUND_READINESS_ADMIN),
    ("C-1138#4", UNBOUND_READINESS_ADMIN),
    ("C-1138#5", UNBOUND_READINESS_ADMIN),
    ("C-1138#6", UNBOUND_READINESS_ADMIN),
    ("C-2290", UNBOUND_READINESS_ADMIN),
    ("C-1184", UNBOUND_SUSPENSION),
    ("C-1501#1", UNBOUND),
    ("C-1501#2", UNBOUND_READINESS_ADMIN),
    ("C-1523", PENDING_HOLDS),
    // readiness_admin.feature
    ("C-1149", UNBOUND_READINESS_ADMIN),
    ("C-1150", UNBOUND_READINESS_ADMIN),
    ("C-1529", UNBOUND_READINESS_ADMIN),
    ("C-1152", UNBOUND_READINESS_ADMIN),
    // rules_version.feature
    ("C-0519", UNBOUND),
    ("C-1435#1", STATE_ALWAYS_BYTES),
    // runtime_health.feature
    ("C-1186", UNBOUND_RUNTIME_HEALTH),
    ("C-2294", UNBOUND_APP_RUNTIME_HEALTH),
    ("C-1195", UNBOUND_APP_RUNTIME_HEALTH),
    ("C-1197", UNBUILT_RUNTIME_HEALTH),
    ("C-1198", UNBUILT_RUNTIME_HEALTH),
    // At once (#2) it is bound.
    ("C-1504#1", PENDING_LONGEST_WAITING_FIRST),
    ("C-1541#2", PARKED),
    ("C-1541#3", PARKED),
    ("C-1548#2", PENDING_END),
    // scheduler.feature
    ("C-1920", PENDING_SCHEDULER),
    ("C-1921", PENDING_SCHEDULER),
    ("C-2265", PENDING_SCHEDULER),
    ("C-1922", PENDING_SCHEDULER),
    ("C-1923", PENDING_SCHEDULER),
    ("C-1924", PENDING_SCHEDULER),
    ("C-1925", PENDING_SCHEDULER),
    ("C-1926", PENDING_SCHEDULER),
    ("C-1927", PENDING_SCHEDULER),
    ("C-1928", PENDING_SCHEDULER),
    ("C-1929", PENDING_SCHEDULER),
    ("C-1930", PENDING_SCHEDULER),
    ("C-1931", PENDING_SCHEDULER),
    ("C-1932", PENDING_SCHEDULER),
    ("C-1933", PENDING_SCHEDULER),
    ("C-2266", PENDING_SCHEDULER),
    ("C-1934", PENDING_SCHEDULER),
    // state_building.feature
    ("C-0283", UNBOUND_FOLD),
    ("C-1003", UNBOUND),
    ("C-0293", UNBOUND_FOLD),
    ("C-0288", UNBOUND_FOLD),
    ("C-2122", UNBOUND),
    // store_failure.feature
    ("C-1187", UNBOUND_RUNTIME_HEALTH),
    ("C-2268", UNBOUND_APP_RUNTIME_HEALTH),
    ("C-1188", UNBOUND_APP_RUNTIME_HEALTH),
    ("C-2269", UNBOUND_APP_RUNTIME_HEALTH),
    ("C-1503", UNBOUND_APP_RUNTIME_HEALTH),
    ("C-1191", UNBOUND_RUNTIME_HEALTH),
    ("C-1192", UNBOUND_APP_RUNTIME_HEALTH),
    ("C-1193", UNBOUND_APP_RUNTIME_HEALTH),
    // store_keeping.feature
    ("C-1800", UNBOUND_STORE_KEEPING),
    ("C-1801", UNBOUND_STORE_KEEPING),
    ("C-1802#1", UNBOUND_STORE_KEEPING),
    ("C-1802#2", UNBOUND_STORE_KEEPING),
    ("C-1802#3", PARKED),
    ("C-1803#1", UNBOUND_STORE_KEEPING),
    ("C-1803#2", UNBOUND_STORE_KEEPING),
    ("C-1803#3", UNBOUND_STORE_KEEPING),
    ("C-1803#4", UNBOUND_STORE_KEEPING),
    ("C-1803#5", PARKED),
    ("C-1520", UNBOUND),
    ("C-0569#2", PENDING_OLDER_SNAPSHOT),
    ("C-1804", UNBOUND_STORE_KEEPING),
    ("C-1805", UNBOUND_STORE_KEEPING),
    ("C-1806", UNBOUND_STORE_KEEPING),
    // store_transfer.feature
    ("C-1210", UNBOUND),
    ("C-1814", UNBOUND_STORE_KEEPING),
    ("C-2267", UNBOUND_STORE_KEEPING),
    ("C-1816", PENDING_STORE_REASONS),
    // subscriptions.feature
    ("C-1516", UNBOUND_SUBSCRIPTION),
    ("C-0956", UNBOUND_SUBSCRIPTION),
    ("C-1517", UNBOUND),
    ("C-0822", UNBOUND_SUBSCRIPTION),
    ("C-0953", UNBOUND_SUBSCRIPTION),
    ("C-0824", UNBOUND_SUBSCRIPTION),
    ("C-0825", UNBOUND_SUBSCRIPTION),
    ("C-2120", UNBOUND),
    ("C-1220", PENDING_DELETED_UNLISTED),
    // sync_modes.feature
    ("C-0985#2", UNBOUND),
    ("C-0985#5", UNBOUND),
    ("C-0204", UNBOUND),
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
    ("C-1458#1", UNBOUND_HANDLERS_ON_TASKS),
    ("C-1458#2", PARKED),
    ("C-1536", PENDING_SYNC_HANDLERS),
    ("C-1537", PENDING_END),
    ("C-2257", PENDING_DELETE_WAITS),
    // temporal_query.feature
    ("C-2121#1", UNBOUND),
    ("C-2121#2", UNBOUND),
    ("C-2121#3", UNBOUND),
    ("C-2121#4", UNBOUND),
    ("C-2121#5", UNBOUND),
    ("C-2121#6", PENDING_FROM_TIME),
    ("C-2121#7", UNBOUND),
    ("C-2121#8", UNBOUND),
    ("C-2254", UNBOUND),
    ("C-2273", UNBOUND),
    ("C-0402", NO_QUERY_SNAPSHOT),
    ("C-0404", NO_QUERY_SNAPSHOT),
    ("C-0405", NO_QUERY_SNAPSHOT),
    // upcasting.feature
    ("C-0586", UNBOUND),
    ("C-0681", PARKED),
    ("C-1114", PENDING_CURRENT_TYPES_GO_ON),
    // wire_versioning.feature
    ("C-0883", UNBOUND_WIRE_VERSIONING),
    ("C-0884", UNBOUND_WIRE_VERSIONING),
    ("C-0886", UNBOUND_WIRE_VERSIONING),
    ("C-0887", UNBOUND_WIRE_VERSIONING),
    ("C-1807", PENDING_STORE_REASONS),
    ("C-1194", PENDING_STORE_REASONS),
    ("C-1808", PENDING_STORE_REASONS),
    ("C-1809", PENDING_STORE_REASONS),
    ("C-1810", PENDING_STORE_REASONS),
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
