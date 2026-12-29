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

/// What an operator measures of the events that wait (MANAGE-MEASURE-003).
const PENDING_OUTBOX_MEASURES: Tag = Tag {
    name: "pending_outbox_measures",
    why: "what waits for each handler is not counted, nor its age told, on the meter that the host hands in",
};

/// An operator's call past a stream that waits for something away (C-2482).
const PENDING_CATCH_UP_PAST_AWAY: Tag = Tag {
    name: "pending_catch_up_past_away",
    why: "a catch-up ends at the first stream whose target is away",
};

/// What an operator measures of the events that came twice (MANAGE-MEASURE-004).
const PENDING_DUPLICATES: Tag = Tag {
    name: "pending_duplicates",
    why: "events that came to a handler twice are not counted",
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
/// not built in angzarr-embedded yet: the distributed coordinator's own
/// conditions (C-1197, C-1198: no embedded component answers Describe
/// late, and no sidecar's reach is a runtime condition there).
const UNBUILT_RUNTIME_HEALTH: Tag = Tag {
    name: "unbound_runtime_health_unbuilt",
    why: "decision 14.164's coordinator conditions are not built in angzarr-embedded yet",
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

/// A reactor whose business logic runs in a child process.
const UNSUPPORTED_CHILD_REACTOR: Tag = Tag {
    name: "unsupported_child_reactor",
    why: "the component host starts no reactor: a component's kind is aggregate, policy, projector or upcaster (angzarr-embedded-host-config's ComponentKindConfig), so a reactor's logic runs in process alone",
};

/// Two copies of a handler, each with business logic of its own.
const UNBOUND_COPIES_OF_LOGIC: Tag = Tag {
    name: "unbound_copies_of_logic",
    why: "no App is fed by a broker, so no step gives two copies a child process each; held by angzarr-embedded's given_alone.test.rs, which feeds a handler as a broker does and hears what each message is answered",
};

/// What a handler is told of a refusal once its event's stream is deleted, or where the
/// stream's end led to the command.
const PENDING_REFUSAL_OF_DELETED: Tag = Tag {
    name: "pending_refusal_of_deleted",
    why: "not built: a refusal comes with its event as it was given, whether or not its stream was deleted meanwhile",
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

/// While no description of an upcaster sidecar is held, only an old payload is
/// to wait.
const PENDING_CURRENT_TYPES_GO_ON: Tag = Tag {
    name: "pending_current_types_go_on",
    why: "while no checked description of an aggregate's upcaster sidecar is held, every payload waits, those of its current types too",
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
    why: "no scenario here shows the traces of two programs; held by angzarr-embedded-host's forwarding.test.rs (gRPC, two Apps), angzarr-coordinator-grpc's arrival and subscribe tests and angzarr-bus-nats's tests/it/commands.rs",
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
    ("C-2362#3", UNSUPPORTED_CHILD_REACTOR),
    ("C-2362#4", PARKED),
    ("C-2362#5", PARKED),
    ("C-2362#6", PARKED),
    ("C-2378#3", UNSUPPORTED_CHILD_REACTOR),
    ("C-2378#4", PARKED),
    ("C-2363#2", PARKED),
    ("C-2382#2", PARKED),
    ("C-2364", PARKED),
    ("C-2439#3", UNSUPPORTED_CHILD_REACTOR),
    ("C-2439#4", PARKED),
    ("C-2440#3", UNSUPPORTED_CHILD_REACTOR),
    ("C-2440#4", PARKED),
    ("C-2441#3", PARKED),
    ("C-2441#4", PARKED),
    ("C-2442#2", PARKED),
    ("C-2443#3", PARKED),
    ("C-2443#4", PARKED),
    ("C-2444#3", PARKED),
    ("C-2444#4", PARKED),
    ("C-2445#1", UNBOUND_COPIES_OF_LOGIC),
    ("C-2445#2", UNBOUND_COPIES_OF_LOGIC),
    ("C-2445#3", UNBOUND_COPIES_OF_LOGIC),
    ("C-2445#4", PARKED),
    ("C-2445#5", PARKED),
    ("C-2445#6", PARKED),
    ("C-2446#2", PARKED),
    ("C-2447#2", PARKED),
    // catch_up.feature
    ("C-1215#2", UNBOUND_HANDLER_KIND),
    ("C-1215#3", UNBOUND_HANDLER_KIND),
    ("C-1217#2", UNBOUND_HANDLER_KIND),
    ("C-1217#3", UNBOUND_HANDLER_KIND),
    ("C-1476", PENDING_BROKER_FEED),
    ("C-1510", PENDING_BROKER_FEED),
    ("C-1511", PENDING_BROKER_FEED),
    ("C-1218#4", PARKED),
    ("C-1218#5", PARKED),
    ("C-1479#3", PARKED),
    ("C-1479#4", PARKED),
    ("C-1479#5", PARKED),
    ("C-1518", PENDING_REMOTE_FEED),
    ("C-1532", PENDING_BROKER_FEED),
    ("C-2482", PENDING_CATCH_UP_PAST_AWAY),
    ("C-2431", PARKED),
    ("C-2432", PARKED),
    ("C-2433", PARKED),
    ("C-2434", PARKED),
    ("C-2435", PARKED),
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
    ("C-0802#4", UNBOUND_HANDLER_KIND),
    ("C-1155#2", UNBOUND_HANDLER_KIND),
    ("C-1155#3", UNBOUND_HANDLER_KIND),
    ("C-2250", PENDING_DLQ_MEASURES),
    // delivery_configurations.feature
    ("C-2370", PARKED),
    ("C-2371", PARKED),
    ("C-2372", PARKED),
    ("C-2373", PARKED),
    ("C-2379", PARKED),
    ("C-2375", PARKED),
    ("C-2376", PARKED),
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
    ("C-2479", PARKED),
    ("C-1265#2", PENDING_BROKER_FEED),
    ("C-1265#3", PENDING_REMOTE_FEED),
    ("C-1265#4", PARKED),
    ("C-1265#5", PARKED),
    ("C-1265#6", PARKED),
    ("C-1266#1", PENDING_BROKER_FEED),
    ("C-1266#2", PENDING_BROKER_FEED),
    ("C-1266#3", PENDING_REMOTE_FEED),
    ("C-1266#4", PARKED),
    ("C-1266#5", PARKED),
    ("C-1475#2", PENDING_REMOTE_FEED),
    ("C-1475#3", PENDING_BROKER_FEED),
    ("C-1475#4", PARKED),
    ("C-1483", PENDING_BROKER_FEED),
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
    ("C-1519", PENDING_REMOTE_FEED),
    ("C-1485#3", PARKED),
    ("C-1485#4", PARKED),
    ("C-2256#3", UNBOUND_HANDLER_KIND),
    ("C-2256#4", UNBOUND_HANDLER_KIND),
    ("C-1717#5", PARKED),
    ("C-1717#6", PARKED),
    ("C-1717#7", PARKED),
    ("C-1717#8", PARKED),
    ("C-1166#5", PARKED),
    ("C-2455#1", PARKED),
    ("C-2455#2", PARKED),
    ("C-2457#5", PARKED),
    ("C-2457#6", PARKED),
    ("C-2457#7", PARKED),
    ("C-2457#8", PARKED),
    ("C-2457#9", PARKED),
    ("C-2459#1", PARKED),
    ("C-2459#2", PARKED),
    ("C-2466", PARKED),
    ("C-2474", PARKED),
    ("C-1165#4", UNBOUND_HANDLER_KIND),
    ("C-2288", UNBOUND_STORE_AWAY),
    ("C-1540", PENDING_HOLDS),
    ("C-1549", PENDING_HOLDS),
    ("C-1506", PENDING_PUBLISH_OUTBOX),
    ("C-2305", PENDING_CURRENT_TYPES_GO_ON),
    // handler_sources.feature
    ("C-1452", PENDING_REMOTE_FEED),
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
    ("C-1300", NO_INGESTER_LETTER),
    // per_call_delivery.feature
    ("C-1466#3", PARKED),
    // policy_addressing.feature
    ("C-0656#3", UNBOUND_ROOT_FIELD),
    ("C-1349", NOT_A_DELETE_BUILD_HERE),
    // policy_facts.feature
    // policy_refusal.feature
    ("C-2298", PENDING_REFUSAL_OF_DELETED),
    ("C-2448", PENDING_REFUSAL_OF_DELETED),
    ("C-2449", PARKED),
    ("C-2450", PENDING_REFUSAL_OF_DELETED),
    ("C-2451", PENDING_REFUSAL_OF_DELETED),
    ("C-2381", PARKED),
    // processed_state.feature
    ("C-2436", PARKED),
    ("C-1445", PENDING_DELETE_PREVIEW),
    ("C-1813", NOT_A_DELETE_BUILD_HERE),
    // projector_delivery.feature
    ("C-0841", NO_CLOUDEVENTS),
    ("C-2261", NO_CLOUDEVENTS),
    // reactor_delivery.feature
    ("C-2420", PARKED),
    ("C-2421", PARKED),
    ("C-2422", PARKED),
    ("C-2437", PARKED),
    ("C-2438", PARKED),
    ("C-2423", PARKED),
    ("C-2424", PARKED),
    ("C-2425", PARKED),
    ("C-2426", PARKED),
    ("C-2427", PARKED),
    ("C-2428", PARKED),
    ("C-2429", PARKED),
    // readiness.feature
    ("C-1184", PARKED),
    ("C-2483", PENDING_OUTBOX_MEASURES),
    ("C-2484", PENDING_OUTBOX_MEASURES),
    ("C-2485", PENDING_OUTBOX_MEASURES),
    ("C-2486", PENDING_OUTBOX_MEASURES),
    ("C-2487", PARKED),
    ("C-2488", PARKED),
    ("C-2489", PENDING_DUPLICATES),
    ("C-1523", PENDING_HOLDS),
    // readiness_admin.feature
    ("C-1149", UNBOUND_READINESS_ADMIN),
    ("C-1529", UNBOUND_READINESS_ADMIN),
    // rules_version.feature
    ("C-1435#1", STATE_ALWAYS_BYTES),
    // runtime_health.feature
    ("C-1186", PARKED),
    ("C-1195", PARKED),
    ("C-1197", UNBUILT_RUNTIME_HEALTH),
    ("C-1198", UNBUILT_RUNTIME_HEALTH),
    ("C-1541#4", PARKED),
    ("C-1541#5", PARKED),
    ("C-2469", PARKED),
    // scheduler.feature
    ("C-2467#4", PARKED),
    ("C-2467#5", PARKED),
    // store_failure.feature
    ("C-1187#2", PARKED),
    // store_keeping.feature
    ("C-1800#2", UNBOUND_POWER_LOSS),
    ("C-1800#3", UNBOUND_POWER_LOSS),
    ("C-1803#3", CONTRADICTED),
    ("C-1520", PENDING_REMOTE_FEED),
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
    ("C-1474#2", PENDING_BROKER_FEED),
    ("C-1522#1", UNBOUND_ONE_STREAM),
    ("C-1522#2", PARKED),
    ("C-1458#2", PARKED),
    ("C-2257", PENDING_DELETE_WAITS),
    // temporal_query.feature
    ("C-2121#6", PENDING_FROM_TIME),
    ("C-0402", NO_QUERY_SNAPSHOT),
    ("C-0404", NO_QUERY_SNAPSHOT),
    ("C-0405", NO_QUERY_SNAPSHOT),
    // tracing.feature
    ("C-2400#2", UNBOUND_TRACE_OF_TWO),
    ("C-2400#3", UNBOUND_TRACE_OF_TWO),
    ("C-2401#4", PENDING_REMOTE_FEED),
    ("C-2401#5", PENDING_BROKER_FEED),
    ("C-2402#2", UNBOUND_TRACE_OF_A_CHILD),
    ("C-2402#3", UNBOUND_TRACE_OF_A_CHILD),
    ("C-2403#2", UNBOUND_TRACE_OF_TWO),
    ("C-2403#3", UNBOUND_TRACE_OF_TWO),
    ("C-2403#4", UNBOUND_TRACE_OF_TWO),
    ("C-2406", PENDING_BROKER_FEED),
    ("C-2407#1", UNBOUND_TRACE_TIMES),
    ("C-2407#4", NO_SUCH_STEP),
    ("C-2407#5", UNBOUND_TRACE_TIMES),
    ("C-2407#6", NO_SUCH_STEP),
    ("C-2407#7", UNBOUND_TRACE_TIMES),
    ("C-2407#8", UNBOUND_TRACE_TIMES),
    ("C-2408", UNBOUND_TRACED_CONTENTS),
    ("C-2409", UNBOUND_TRACE_PLATFORMS),
    // upcasting.feature
    ("C-0586#4", PARKED),
    ("C-0586#5", PARKED),
    ("C-0586#6", PARKED),
    ("C-0681", PARKED),
    ("C-1114", PENDING_CURRENT_TYPES_GO_ON),
    // wire_versioning.feature
    ("C-1807#3", PARKED),
    ("C-1194", PENDING_STORE_REASONS),
    ("C-1808", PENDING_STORE_REASONS),
    ("C-1809", PENDING_STORE_REASONS),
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
