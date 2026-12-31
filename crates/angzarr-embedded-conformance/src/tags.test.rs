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
//! - `run_*`: bound, and run by a recipe of its own, which has the server it needs.
//!
//! No kind promises a pass here. The tagged scenarios run on their own after the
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

/// The embedded runtime takes a component's shape (its name, kind and
/// routing) only when it starts: its kernel routes by it for good. A
/// restarted child describing another component than its first child did
/// is refused (`ANGZARR_REASON_DESCRIPTOR_NOT_ITS_COMPONENT`, or
/// `ANGZARR_REASON_DESCRIPTOR_NO_KIND` for another kind, or as rerouted for a
/// policy or projector of other routing), stopped, and the
/// component stays registered as the first child described it (C-1128,
/// angzarr-embedded-host's). The coordinator's own program ends at other routing, and
/// its new start takes the new description (decision 14.10).
const SHAPE_AT_START: Tag = Tag {
    name: "divergence_shape_at_start",
    why: "a component's shape is taken only at start (decision 14.157): one program refuses a child of another routing until it starts anew, and the coordinator's own program ends, for a new start to take it",
};

/// A message sent to the root that its `(root)` field gives.
const UNBOUND_ROOT_FIELD: Tag = Tag {
    name: "unbound_root_field",
    why: "the root is worked out from the field by the code generated for the message's type, and this runner's policies answer with messages that have none; held by angzarr-embedded's outputs.test.rs",
};

/// An operator told, from the start, that a store cannot be written.
const PENDING_FULL_AT_START: Tag = Tag {
    name: "pending_full_at_start",
    why: "a full disk is met by the first write to it, and a start writes nothing, so nobody is alerted until something is sent",
};

/// What decision 14.164 asks of a runtime beyond reporting its conditions,
/// not shown by this runner: the distributed coordinator's own conditions. A
/// process that describes itself late is one that angzarr-embedded-host attaches
/// to, whose attach.test.rs holds C-1197, and this runner attaches to none; a child's
/// reach (C-2493) is no runtime condition, its upcaster's aside. That a child's
/// end is counted is held by angzarr-embedded-host's host.test.rs.
const UNBUILT_RUNTIME_HEALTH: Tag = Tag {
    name: "unbound_runtime_health_unbuilt",
    why: "this runner attaches to no process (C-1197 is held by angzarr-embedded-host's attach.test.rs), and the reach of a child's business logic is no runtime condition yet",
};

/// The readiness admin service, ReadinessAdminService (decision 14.162,
/// A1), beyond how one component stands (`Kernel::component_readiness`).
const UNBOUND_READINESS_ADMIN: Tag = Tag {
    name: "unbound_readiness_admin_service",
    why: "not built until somebody asks (ruling 529): ListComponentReadiness answers UNIMPLEMENTED, and an operator asks how one component stands",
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

/// A store that a handler finds away between an event's commit and its handing.
const UNBOUND_STORE_AWAY: Tag = Tag {
    name: "unbound_store_away",
    why: "nothing here takes the App's SQLite store away from its handlers and gives it back; held by angzarr-embedded's tries.test.rs over a store in memory",
};

/// What a broker is told of an event, and is given back, that its handler is not
/// done with.
const UNBOUND_BROKER_TOLD: Tag = Tag {
    name: "unbound_broker_told",
    why: "its steps are not written here, which would see what a broker is told as C-2459's do, or damage its copy; angzarr-bus's contract holds a feed to it, the trace that each delivery of an event brings and the name of its format among it, which the driver of each broker runs on a real server (tests/it/contract.rs)",
};

/// A scenario's row over RabbitMQ, bound, and run where there is a server
/// ([`crate::tests::over_rabbitmq`]).
pub(crate) const RUN_OVER_RABBITMQ: Tag = Tag {
    name: "run_over_rabbitmq",
    why: "it needs a RabbitMQ server, which this run has none of: `just test-rabbitmq` starts one and runs the row",
};

/// A build without the feature `delete`.
const NOT_A_DELETE_BUILD_HERE: Tag = Tag {
    name: "unbound_plain_build",
    why: "this runner's kernel is built with `delete`; `just plain-delete` runs an application built without it",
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

/// Events left unhandled, with no letter, while a handler's own process, or what
/// feeds it, is away.
const PENDING_HOLDS: Tag = Tag {
    name: "pending_handler_holds",
    why: "not built: no letter while the handler's own process is away",
};

/// A handler that handles one stream at a time.
const UNBOUND_ONE_STREAM: Tag = Tag {
    name: "unbound_one_stream",
    why: "no host says how many streams a handler handles at once: each handles eight (angzarr-embedded's event_handlers.rs)",
};

/// What the spec parks (`@parked`): nothing is built for it until it is needed.
const PARKED: Tag = Tag {
    name: "unsupported_parked",
    why: "the spec parks it (@parked): nothing is built for it until its revival condition holds",
};

/// What a scenario says of a Postgres store.
const UNBOUND_OVER_POSTGRES: Tag = Tag {
    name: "unbound_over_postgres",
    why: "this tier has no Postgres: angzarr-coordinator-app's tests/it/ingested.rs holds it over one",
};

/// Copies of a program over one shared database, where one is gone for good.
const UNBOUND_STANDING_COPY: Tag = Tag {
    name: "unbound_standing_copy",
    why: "this tier's stores are a file and memory, which no other copy uses: angzarr-embedded's given_again.test.rs, left_by_another.test.rs and starts.test.rs hold it over a store that says it is shared, and angzarr-scheduler-pod's tests/it/alarms.rs over Postgres, its copies killed",
};

/// What the coordinator's own program sends to a collector, and says of its broker and of
/// the upcaster beside it, and where an ingester's takes in.
const UNBOUND_COORDINATOR_PROGRAM: Tag = Tag {
    name: "unbound_coordinator_program",
    why: "it is of the coordinator's own program, which these scenarios do not start: angzarr-coordinator-app's tests/it hold it to them: telemetry.rs, with a collector and both brokers, upcaster.rs, with the example shop's upcasters, hung.rs, with a program that hangs, and payments.rs, with the example shop's ingester; angzarr-component-serve's serve.rs holds a long command (C-2562)",
};

/// An upcaster of a policy's, a projector's or a reactor's own.
const UNBOUND_HANDLERS_UPCASTER: Tag = Tag {
    name: "unbound_handlers_upcaster",
    why: "an event is old as it reaches a handler only where a broker kept it over a release, and these scenarios have no broker; held by angzarr-embedded's feeds.test.rs, over one in memory, and upcast_rules.test.rs",
};

/// Two copies of a handler, each with business logic of its own.
const UNBOUND_COPIES_OF_LOGIC: Tag = Tag {
    name: "unbound_copies_of_logic",
    why: "a broker brings an event to a copy of its own choice, and no step can have it bring the five to the copy that a scenario names; held by angzarr-embedded's given_alone.test.rs, which feeds a handler as a broker does and hears what each message is answered",
};

/// Copies of a reactor that compete for its events.
const UNBOUND_COPIES_OF_A_REACTOR: Tag = Tag {
    name: "unbound_copies_of_a_reactor",
    why: "a broker brings an event to a copy of its own choice, and no step can have it bring one to both, or to the copy that a scenario names; held by angzarr-embedded's starts.test.rs, which feeds copies on one store as a broker does, and whose tests name these scenarios, and over both brokers by angzarr-coordinator-app's receipts.rs, whose copies are programs on one database",
};

/// A subscription held open while the store commits.
const UNBOUND_SUBSCRIPTION: Tag = Tag {
    name: "unbound_subscription",
    why: "no step keeps a subscription open while the store commits; held by angzarr-coordinator-grpc's subscribe tests",
};

/// What an application does beyond what its host hands it (C-2100).
const UNBOUND_HANDED: Tag = Tag {
    name: "unbound_handed",
    why: "nothing here watches what a process opens, starts, listens on or reads of its environment; each crate's own tests count what it does with what it was handed",
};

/// An application with no store.
const UNBOUND_STORE_GIVEN: Tag = Tag {
    name: "unbound_store_given",
    why: "an App cannot be made without the store of its aggregates: it is an argument of App::builder, so nothing answers ANGZARR_REASON_AGGREGATE_NO_STORE",
};

/// A policy's answer to an event whose stream another process deleted
/// meanwhile.
const CONTRADICTED: Tag = Tag {
    name: "unbound_contradicted",
    why: "it says that nothing of the answer is sent, and C-1464, which the code meets, that its command is sent all the same: the owner's to decide",
};

/// A machine that loses its power.
const UNBOUND_POWER_LOSS: Tag = Tag {
    name: "unbound_power_loss",
    why: "a step ends the application's process, never the machine's power, and what the system had not written yet then stays; held by SQLite, which the store leaves at synchronous=FULL",
};

/// An export with a write in the middle of it.
const UNBOUND_EXPORT_MOMENT: Tag = Tag {
    name: "unbound_export_moment",
    why: "an export is read whole, in one read of the store, before a line of it is written, so no step can write in the middle of it; held by angzarr-store-sqlite's sqlite.test.rs",
};

/// What an export leaves out, told to whoever asked for it.
const PENDING_EXPORT_SAYS: Tag = Tag {
    name: "pending_export_says",
    why: "not built: an export says nothing of the tables that a projector keeps for itself in the store's file, which it does not hold",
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
    why: "not built: no store says what of an older one has no place in this release, not every store an App is given is judged before one is updated, and one that was away is not judged when it is back",
};

/// A row for another kind of handler than its scenario's steps script: a policy
/// and a reactor have one script (`policy.test.rs`), which has a stream deleted
/// before a policy's answer alone; a projector another (`projecting.test.rs`).
const UNBOUND_HANDLER_KIND: Tag = Tag {
    name: "unbound_handler_kind",
    why: "no step scripts this row's kind of handler for this scenario yet; its row of the kind that one does script is bound",
};

/// A trace that goes from one program to another.
const UNBOUND_TRACE_OF_TWO: Tag = Tag {
    name: "unbound_trace_of_two_programs",
    why: "no step here sends a client's command over gRPC in a trace; held by angzarr-embedded-host's forwarding.test.rs (two Apps) and angzarr-coordinator-grpc's arrival and subscribe tests",
};

/// What business logic traces itself, in a process of its own.
const UNBOUND_TRACE_OF_A_CHILD: Tag = Tag {
    name: "unbound_trace_of_a_child",
    why: "the steps of a child are its own library's to send; that it is told its place, in the headers, is held by angzarr-embedded-host's kernel.test.rs",
};

/// How long a step took, in a trace.
const UNBOUND_TRACE_TIMES: Tag = Tag {
    name: "unbound_trace_times",
    why: "a tracing system times a step by the machine's own clock, which no scenario makes pass; the step is there, as angzarr-embedded's trace_steps.test.rs holds, and what it takes is measured on the host's (C-2410)",
};

/// A wait and a handing over that this runtime has none of.
const NO_SUCH_STEP: Tag = Tag {
    name: "unsupported_step",
    why: "embedded has no such step: commands to one stream do not wait for each other but run again when overtaken, and the history goes to a child in the call of its business logic",
};

/// What a message says, looked for in a trace.
const UNBOUND_TRACED_CONTENTS: Tag = Tag {
    name: "unbound_traced_contents",
    why: "the messages of this runner's scripts say nothing; held by angzarr-embedded's trace_steps.test.rs, whose messages, refusal and failure each quote a number that no step and no measure shows",
};

/// An application under each platform that there is.
const UNBOUND_TRACE_PLATFORMS: Tag = Tag {
    name: "unbound_trace_platforms",
    why: "its other program is one that no scenario here shows the traces of; held by angzarr-embedded's trace_steps.test.rs (nothing, a listener alone) and angzarr-embedded-host's forwarding.test.rs (OpenTelemetry)",
};

/// Every tagged scenario, by ID or outline row, in the tier's file order.
/// What unit 3 of this branch builds.
const PENDING_UNIT_3: Tag = Tag {
    name: "pending_retry_unit_3",
    why: "built in unit 3 of this branch",
};

/// What unit 4 of this branch builds.
const PENDING_UNIT_4: Tag = Tag {
    name: "pending_retry_unit_4",
    why: "built in unit 4 of this branch",
};

/// What unit 5 of this branch builds.
const PENDING_UNIT_5: Tag = Tag {
    name: "pending_retry_unit_5",
    why: "built in unit 5 of this branch",
};

const TAGGED: &[(&str, Tag)] = &[
    // admin.feature
    ("C-1222", UNBUILT_ADMIN_APPLICATION),
    ("C-1223", UNBUILT_ADMIN_APPLICATION),
    ("C-1224", UNBUILT_ADMIN_APPLICATION),
    ("C-1226", UNBUILT_ADMIN_APPLICATION),
    ("C-1227", UNBUILT_ADMIN_APPLICATION),
    ("C-1228", UNBUILT_ADMIN_APPLICATION),
    ("C-1229", UNBUILT_ADMIN_APPLICATION),
    // application.feature
    ("C-2100", UNBOUND_HANDED),
    ("C-2103#2", PARKED),
    ("C-2103#3", PARKED),
    ("C-2103#4", PARKED),
    ("C-2103#5", PARKED),
    ("C-2103#6", PARKED),
    ("C-2103#7", PARKED),
    ("C-2104#4", PARKED),
    ("C-2104#5", PARKED),
    ("C-2306#4", PARKED),
    ("C-2306#5", PARKED),
    ("C-2106#4", UNBOUND_STORE_GIVEN),
    ("C-2107#1", PENDING_FULL_AT_START),
    ("C-2107#2", PARKED),
    ("C-2107#3", PARKED),
    ("C-2107#4", PARKED),
    ("C-2107#5", PARKED),
    ("C-2108", PENDING_STORE_REASONS),
    // business_process.feature
    ("C-2360#2", PARKED),
    ("C-2360#4", PARKED),
    ("C-2361#5", PARKED),
    ("C-2361#6", PARKED),
    ("C-2571#3", PARKED),
    ("C-2571#4", PARKED),
    ("C-2571#5", PARKED),
    ("C-2572#3", PARKED),
    ("C-2572#4", PARKED),
    ("C-2572#5", PARKED),
    ("C-2573#3", PARKED),
    ("C-2573#4", PARKED),
    ("C-2574#2", PARKED),
    ("C-2574#3", PARKED),
    ("C-2574#4", PARKED),
    ("C-2362#4", PARKED),
    ("C-2362#5", PARKED),
    ("C-2362#6", PARKED),
    ("C-2378#4", PARKED),
    ("C-2363#2", PARKED),
    ("C-2382#2", PARKED),
    ("C-2364", PARKED),
    ("C-2439#4", PARKED),
    ("C-2440#4", PARKED),
    ("C-2441#3", PARKED),
    ("C-2441#4", PARKED),
    ("C-2442#2", PARKED),
    ("C-2444#2", PARKED),
    ("C-2445#1", UNBOUND_COPIES_OF_LOGIC),
    ("C-2445#2", UNBOUND_COPIES_OF_LOGIC),
    ("C-2445#3", UNBOUND_COPIES_OF_LOGIC),
    ("C-2445#4", PARKED),
    ("C-2445#5", PARKED),
    ("C-2445#6", PARKED),
    ("C-2446#2", PARKED),
    ("C-2447#2", PARKED),
    ("C-2362#1", PENDING_UNIT_4),
    ("C-2362#2", PENDING_UNIT_4),
    ("C-2362#3", PENDING_UNIT_4),
    ("C-2378#1", PENDING_UNIT_4),
    ("C-2378#2", PENDING_UNIT_4),
    ("C-2378#3", PENDING_UNIT_4),
    ("C-2382#1", PENDING_UNIT_4),
    ("C-2439#1", PENDING_UNIT_4),
    ("C-2439#2", PENDING_UNIT_4),
    ("C-2439#3", PENDING_UNIT_4),
    ("C-2440#1", PENDING_UNIT_4),
    ("C-2440#2", PENDING_UNIT_4),
    ("C-2440#3", PENDING_UNIT_4),
    ("C-2632#1", PENDING_UNIT_4),
    ("C-2632#2", PARKED),
    ("C-2441#1", PENDING_UNIT_4),
    ("C-2441#2", PENDING_UNIT_4),
    ("C-2442#1", PENDING_UNIT_4),
    ("C-2444#1", PENDING_UNIT_4),
    ("C-2447#1", PENDING_UNIT_4),
    // catch_up.feature
    ("C-2530", PARKED),
    ("C-1215#2", UNBOUND_HANDLER_KIND),
    ("C-1215#3", UNBOUND_HANDLER_KIND),
    ("C-1217#2", UNBOUND_HANDLER_KIND),
    ("C-1217#3", UNBOUND_HANDLER_KIND),
    ("C-1476", UNBOUND_BROKER_TOLD),
    ("C-1510", UNBOUND_BROKER_TOLD),
    ("C-1511", UNBOUND_BROKER_TOLD),
    ("C-1218#4", PARKED),
    ("C-1218#5", PARKED),
    ("C-1479#3", PARKED),
    ("C-1479#4", PARKED),
    ("C-1479#5", PARKED),
    ("C-1532#2", RUN_OVER_RABBITMQ),
    ("C-2431", PARKED),
    ("C-2432", PARKED),
    ("C-2433", PARKED),
    ("C-2434", PARKED),
    ("C-2435", PARKED),
    ("C-2631", PARKED),
    // component_admission.feature
    ("C-2114", PARKED),
    // component_discovery.feature
    ("C-0561", PARKED),
    ("C-0562", PARKED),
    ("C-0563", PARKED),
    ("C-1127", SHAPE_AT_START),
    ("C-0564", PARKED),
    ("C-0687", PARKED),
    ("C-0836", PARKED),
    ("C-0566", PARKED),
    // concurrency.feature
    ("C-2390", PARKED),
    // dead_letter_queue.feature
    ("C-2621", PENDING_UNIT_4),
    ("C-1477#1", PENDING_UNIT_4),
    ("C-1477#3", PENDING_UNIT_4),
    ("C-1477#4", PENDING_UNIT_4),
    ("C-2633#5", PARKED),
    ("C-0802#4", UNBOUND_HANDLER_KIND),
    ("C-1155#2", UNBOUND_HANDLER_KIND),
    ("C-1155#3", UNBOUND_HANDLER_KIND),
    // delivery_configurations.feature
    ("C-2370", PARKED),
    ("C-2371", PARKED),
    ("C-2372", PARKED),
    ("C-2373", PARKED),
    ("C-2379", PARKED),
    ("C-2375#2", RUN_OVER_RABBITMQ),
    ("C-2375#3", PARKED),
    ("C-2375#4", PARKED),
    ("C-2375#5", PARKED),
    ("C-2375#6", PARKED),
    ("C-2376", PARKED),
    ("C-2503", UNBOUND_BROKER_TOLD),
    ("C-2377", PARKED),
    ("C-2380", PARKED),
    ("C-2383", PARKED),
    ("C-2384", PARKED),
    ("C-2385", PARKED),
    ("C-2386", PARKED),
    ("C-2387", PARKED),
    ("C-2388", PARKED),
    ("C-2389", PARKED),
    ("C-2473", PARKED),
    ("C-2478", PARKED),
    ("C-2479#2", RUN_OVER_RABBITMQ),
    ("C-2479#3", PARKED),
    ("C-2479#4", PARKED),
    ("C-1265#5", RUN_OVER_RABBITMQ),
    ("C-1265#6", RUN_OVER_RABBITMQ),
    ("C-1266#4", RUN_OVER_RABBITMQ),
    ("C-1266#5", RUN_OVER_RABBITMQ),
    ("C-1475#4", RUN_OVER_RABBITMQ),
    ("C-1483", UNBOUND_BROKER_TOLD),
    // ended_streams.feature
    // event_receiver.feature
    ("C-2365", PARKED),
    ("C-2366", PARKED),
    ("C-2367", PARKED),
    ("C-2368", PARKED),
    ("C-2369", PARKED),
    ("C-1238", UNBOUND_RECEIVER),
    // fact_flow.feature
    ("C-2391", PARKED),
    ("C-0682", UNBOUND_ROUTER),
    ("C-0786#8", PARKED),
    ("C-0786#9", PARKED),
    ("C-1600#9", PARKED),
    // handler_failure.feature
    ("C-2251", PENDING_UNIT_4),
    ("C-1485#1", PENDING_UNIT_4),
    ("C-1485#2", PENDING_UNIT_4),
    ("C-1485#3", PENDING_UNIT_4),
    ("C-1485#4", PENDING_UNIT_4),
    ("C-1485#5", PENDING_UNIT_4),
    ("C-1485#6", PARKED),
    ("C-1485#7", PARKED),
    ("C-1485#8", PARKED),
    ("C-2610", PENDING_UNIT_4),
    ("C-2611#1", PENDING_UNIT_4),
    ("C-2611#2", PARKED),
    ("C-2635", PENDING_UNIT_3),
    ("C-2612", PENDING_UNIT_4),
    ("C-2256", PENDING_UNIT_4),
    ("C-2616", PENDING_UNIT_4),
    ("C-2617", PENDING_UNIT_5),
    ("C-1538", PENDING_UNIT_4),
    ("C-1166#1", PENDING_UNIT_4),
    ("C-1166#2", PENDING_UNIT_4),
    ("C-1166#3", PENDING_UNIT_4),
    ("C-1166#4", PENDING_UNIT_4),
    ("C-1166#5", PARKED),
    ("C-2613", PENDING_UNIT_4),
    ("C-2634#1", PENDING_UNIT_4),
    ("C-2634#2", PENDING_UNIT_4),
    ("C-2634#3", PENDING_UNIT_4),
    ("C-2634#4", PARKED),
    ("C-2634#5", PARKED),
    ("C-2618", PENDING_UNIT_4),
    ("C-2614", PENDING_UNIT_4),
    ("C-1716#2", PENDING_UNIT_4),
    ("C-2500", UNBOUND_COORDINATOR_PROGRAM),
    ("C-2123#6", PARKED),
    ("C-2123#7", PARKED),
    ("C-2123#8", PARKED),
    ("C-2123#9", PARKED),
    ("C-2123#10", PARKED),
    ("C-2123#11", PARKED),
    ("C-2123#12", PARKED),
    ("C-2123#13", PARKED),
    ("C-2123#14", PARKED),
    ("C-2123#15", PARKED),
    ("C-2123#16", PARKED),
    ("C-2123#17", PARKED),
    ("C-1170#3", UNBOUND_HANDLER_KIND),
    ("C-1170#4", UNBOUND_HANDLER_KIND),
    ("C-1170#5", UNBOUND_HANDLER_KIND),
    ("C-1170#6", UNBOUND_HANDLER_KIND),
    ("C-1158#2", UNBOUND_HANDLER_KIND),
    ("C-1158#3", UNBOUND_HANDLER_KIND),
    ("C-1159#4", UNBOUND_HANDLER_KIND),
    ("C-1159#5", UNBOUND_HANDLER_KIND),
    ("C-1160#2", UNBOUND_HANDLER_KIND),
    ("C-1160#3", UNBOUND_HANDLER_KIND),
    ("C-1717#5", PARKED),
    ("C-1717#6", PARKED),
    ("C-1717#7", PARKED),
    ("C-1717#8", PARKED),
    ("C-2455#1", PARKED),
    ("C-2455#2", PARKED),
    ("C-2459#2", RUN_OVER_RABBITMQ),
    ("C-2466#2", RUN_OVER_RABBITMQ),
    ("C-2474#2", RUN_OVER_RABBITMQ),
    ("C-1165#4", UNBOUND_HANDLER_KIND),
    ("C-2288", UNBOUND_STORE_AWAY),
    ("C-1540", PENDING_HOLDS),
    ("C-1549", PENDING_HOLDS),
    ("C-1506#2", RUN_OVER_RABBITMQ),
    ("C-2305#2", PARKED),
    // handler_sources.feature
    // handler_suspension.feature
    ("C-1176", PARKED),
    ("C-1177", PARKED),
    ("C-1179", PARKED),
    ("C-1180", PARKED),
    ("C-1183", PARKED),
    ("C-1178", PARKED),
    ("C-1905#5", UNBOUND_HANDLER_KIND),
    ("C-1905#6", UNBOUND_HANDLER_KIND),
    ("C-2287#2", UNBOUND_HANDLER_KIND),
    ("C-2287#3", UNBOUND_HANDLER_KIND),
    ("C-2282", PARKED),
    // ingester_delivery.feature
    ("C-2511#2", UNBOUND_OVER_POSTGRES),
    ("C-2516#2", UNBOUND_OVER_POSTGRES),
    ("C-2596", UNBOUND_STANDING_COPY),
    ("C-2597", UNBOUND_STANDING_COPY),
    ("C-2598", UNBOUND_STANDING_COPY),
    ("C-2519#1", UNBOUND_COORDINATOR_PROGRAM),
    ("C-2519#2", UNBOUND_COORDINATOR_PROGRAM),
    // per_call_delivery.feature
    ("C-1466#3", PARKED),
    // policy_addressing.feature
    ("C-0656#3", UNBOUND_ROOT_FIELD),
    ("C-1349", NOT_A_DELETE_BUILD_HERE),
    // policy_facts.feature
    ("C-2626#1", PENDING_UNIT_4),
    ("C-2506", PENDING_UNIT_4),
    // policy_refusal.feature
    ("C-2449", PARKED),
    ("C-2381", PARKED),
    // processed_state.feature
    ("C-2436", PARKED),
    ("C-1445", PENDING_DELETE_PREVIEW),
    ("C-1813", NOT_A_DELETE_BUILD_HERE),
    // projector_delivery.feature
    ("C-0841", NO_CLOUDEVENTS),
    ("C-2261", NO_CLOUDEVENTS),
    // reactor_delivery.feature
    ("C-2420", UNBOUND_COPIES_OF_A_REACTOR),
    ("C-2421", UNBOUND_COPIES_OF_A_REACTOR),
    ("C-2422", UNBOUND_COPIES_OF_A_REACTOR),
    ("C-2437", UNBOUND_COPIES_OF_A_REACTOR),
    ("C-1291#4", PENDING_UNIT_4),
    ("C-2438", PENDING_UNIT_4),
    ("C-2423", UNBOUND_COPIES_OF_A_REACTOR),
    ("C-2424", UNBOUND_COPIES_OF_A_REACTOR),
    ("C-2425", UNBOUND_COPIES_OF_A_REACTOR),
    ("C-2427", UNBOUND_COPIES_OF_A_REACTOR),
    ("C-2428", UNBOUND_COPIES_OF_A_REACTOR),
    ("C-2429", UNBOUND_COPIES_OF_A_REACTOR),
    // readiness.feature
    ("C-1184", PARKED),
    ("C-2487", PARKED),
    ("C-2488", PARKED),
    ("C-1523", PENDING_HOLDS),
    ("C-1138#1", PENDING_UNIT_4),
    ("C-1138#6", PENDING_UNIT_4),
    // readiness_admin.feature
    ("C-1149", UNBOUND_READINESS_ADMIN),
    ("C-1529", UNBOUND_READINESS_ADMIN),
    // program_version.feature
    ("C-1435#1", STATE_ALWAYS_BYTES),
    // runtime_health.feature
    ("C-1186", PARKED),
    ("C-1195", PARKED),
    ("C-1197", UNBUILT_RUNTIME_HEALTH),
    ("C-2560", UNBOUND_COORDINATOR_PROGRAM),
    ("C-2561", UNBOUND_COORDINATOR_PROGRAM),
    ("C-2562", UNBOUND_COORDINATOR_PROGRAM),
    ("C-2563", UNBOUND_COORDINATOR_PROGRAM),
    ("C-1541#5", RUN_OVER_RABBITMQ),
    ("C-2469", PARKED),
    ("C-2637", PENDING_UNIT_3),
    ("C-2636", UNBOUND_STANDING_COPY),
    // scheduler.feature
    ("C-2615", PENDING_UNIT_4),
    ("C-2467#4", PARKED),
    ("C-2467#5", PARKED),
    // store_failure.feature
    ("C-2602", PENDING_UNIT_4),
    ("C-1187#2", PARKED),
    // store_keeping.feature
    ("C-1800#2", UNBOUND_POWER_LOSS),
    ("C-1800#3", UNBOUND_POWER_LOSS),
    ("C-1803#3", CONTRADICTED),
    ("C-0569#2", PENDING_OLDER_SNAPSHOT),
    // store_transfer.feature
    ("C-2392", PARKED),
    ("C-1814", UNBOUND_EXPORT_MOMENT),
    ("C-2267", PENDING_EXPORT_SAYS),
    // subscriptions.feature
    ("C-1516", UNBOUND_SUBSCRIPTION),
    ("C-0956", UNBOUND_SUBSCRIPTION),
    ("C-1517", PARKED),
    ("C-0822", UNBOUND_SUBSCRIPTION),
    ("C-0953", UNBOUND_SUBSCRIPTION),
    ("C-0824", UNBOUND_SUBSCRIPTION),
    ("C-0825", UNBOUND_SUBSCRIPTION),
    // sync_modes.feature
    ("C-1522#1", UNBOUND_ONE_STREAM),
    ("C-1522#2", PARKED),
    ("C-0677#1", PENDING_UNIT_4),
    ("C-1458#2", PARKED),
    ("C-2257", PENDING_DELETE_WAITS),
    // temporal_query.feature
    ("C-2121#6", PENDING_FROM_TIME),
    // tracing.feature
    ("C-2400#2", UNBOUND_TRACE_OF_TWO),
    ("C-2402#2", UNBOUND_TRACE_OF_A_CHILD),
    ("C-2402#3", UNBOUND_TRACE_OF_A_CHILD),
    ("C-2403#2", UNBOUND_TRACE_OF_TWO),
    ("C-2403#3", UNBOUND_TRACE_OF_TWO),
    ("C-2406", UNBOUND_BROKER_TOLD),
    ("C-2407#1", UNBOUND_TRACE_TIMES),
    ("C-2407#4", NO_SUCH_STEP),
    ("C-2407#5", UNBOUND_TRACE_TIMES),
    ("C-2407#6", NO_SUCH_STEP),
    ("C-2407#7", UNBOUND_TRACE_TIMES),
    ("C-2407#8", UNBOUND_TRACE_TIMES),
    ("C-2408", UNBOUND_TRACED_CONTENTS),
    ("C-2409", UNBOUND_TRACE_PLATFORMS),
    ("C-2493#2", UNBUILT_RUNTIME_HEALTH),
    ("C-2493#3", UNBOUND_COORDINATOR_PROGRAM),
    ("C-2493#4", UNBOUND_COORDINATOR_PROGRAM),
    ("C-2495#3", PARKED),
    ("C-2495#4", PARKED),
    ("C-2495#5", PARKED),
    ("C-2496", UNBOUND_COORDINATOR_PROGRAM),
    ("C-2497", UNBOUND_COORDINATOR_PROGRAM),
    ("C-2502", PARKED),
    // upcasting.feature
    ("C-0586#4", PARKED),
    ("C-0586#5", PARKED),
    ("C-0586#6", PARKED),
    ("C-2525", UNBOUND_COORDINATOR_PROGRAM),
    ("C-2526", UNBOUND_COORDINATOR_PROGRAM),
    ("C-2522", UNBOUND_COORDINATOR_PROGRAM),
    ("C-2523", UNBOUND_HANDLERS_UPCASTER),
    ("C-2524", UNBOUND_HANDLERS_UPCASTER),
    // wire_versioning.feature
    ("C-1807#3", PARKED),
    ("C-1194", PENDING_STORE_REASONS),
    ("C-1808", PENDING_STORE_REASONS),
    ("C-1809", PENDING_STORE_REASONS),
];

/// The coordinator-contract tier's tags, of the four kinds.
pub(crate) const TIER: Tier = Tier {
    name: "coordinator-contract",
    kinds: &["divergence_", "unsupported_", "unbound", "pending_", "run_"],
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
