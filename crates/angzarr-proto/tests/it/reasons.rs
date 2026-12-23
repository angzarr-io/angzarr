//! Core's reason keys are one enum, `AngzarrReason` (decision 14.104):
//! keys are named by layer, never by role, so the router's, the component
//! host's and the coordinator's keys share the `ANGZARR_REASON_` prefix
//! (the transports' are `EmbeddedReason` and `DistributedReason`, beside
//! their packages). A key travels as its value's full name. The rewrite
//! holds no reservations (decision 14.100): the live keys are numbered
//! densely from 1, and a removed key is simply absent.

use std::collections::BTreeSet;
use std::path::Path;
use std::process::Command;

use angzarr_proto::v1::AngzarrReason;
use file_system::Fs;
use prost::Message;
use prost_types::FileDescriptorSet;

/// Every live key, in number order: the router's first, then the
/// component host's, then the coordinator's (reasons.proto), then the
/// misconfigurations' (decision 14.157).
const LIVE: &[&str] = &[
    "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR",
    "ANGZARR_REASON_HANDLER_PANICKED",
    "ANGZARR_REASON_FOLD_FAILED",
    "ANGZARR_REASON_FOLD_FAILED_EMITTED",
    "ANGZARR_REASON_PAYLOAD_UNDECODABLE",
    "ANGZARR_REASON_UNKNOWN_COMMAND_TYPE",
    "ANGZARR_REASON_NO_FACT_HANDLER",
    "ANGZARR_REASON_NO_REFUSAL_HANDLER",
    "ANGZARR_REASON_NO_COMPONENT_OF_KIND",
    "ANGZARR_REASON_NO_HANDLERS_REGISTERED",
    "ANGZARR_REASON_DUPLICATE_COMPONENT",
    "ANGZARR_REASON_UPCASTER_WITH_COMPONENT",
    "ANGZARR_REASON_NO_COMPONENTS_REGISTERED",
    "ANGZARR_REASON_UPCASTER_UNKNOWN_AGGREGATE",
    "ANGZARR_REASON_UPCASTER_OTHER_AGGREGATE",
    "ANGZARR_REASON_REMOTE_SOURCE",
    "ANGZARR_REASON_PM_NO_INSTANCE",
    "ANGZARR_REASON_POLICY_COMMAND_NO_ROOT",
    "ANGZARR_REASON_MISSING_RULES_VERSION",
    "ANGZARR_REASON_MISSING_STATE_TYPE",
    "ANGZARR_REASON_POLICY_NO_OUTPUT_AGGREGATE",
    "ANGZARR_REASON_RETRY_CAP_EXHAUSTED",
    "ANGZARR_REASON_POLICY_COMMAND_UNKNOWN_AGGREGATE",
    "ANGZARR_REASON_HANDLER_UNAVAILABLE",
    "ANGZARR_REASON_STORE_UNAVAILABLE",
    "ANGZARR_REASON_UPCASTER_UNAVAILABLE",
    "ANGZARR_REASON_RULES_VERSION_MISMATCH",
    "ANGZARR_REASON_EDITION_NOT_FORKED",
    "ANGZARR_REASON_POLICY_TARGETS_ITS_TRIGGER",
    "ANGZARR_REASON_NO_INPUT_AGGREGATE",
    "ANGZARR_REASON_DESCRIPTOR_NO_KIND",
    "ANGZARR_REASON_DESCRIPTOR_NO_AGGREGATE",
    "ANGZARR_REASON_STATE_TYPE_MISMATCH",
    "ANGZARR_REASON_SYNC_PROJECTION_FAILED",
    "ANGZARR_REASON_SYNC_NO_PROJECTORS",
    "ANGZARR_REASON_SYNC_PROJECTOR_NOT_SUBSCRIBED",
    "ANGZARR_REASON_UNDECLARED_REFUSAL",
    "ANGZARR_REASON_UNDECLARED_OUTPUT",
    "ANGZARR_REASON_SPLIT_INCOMPLETE",
    "ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH",
    "ANGZARR_REASON_CONFLICT_NOT_COMMUTATIVE",
    "ANGZARR_REASON_DEAD_LETTER_STORE_UNAVAILABLE",
    "ANGZARR_REASON_DEAD_LETTER_NOT_FOUND",
    "ANGZARR_REASON_DEAD_LETTER_QUERY_INVALID",
    "ANGZARR_REASON_EDITION_ENDED",
    "ANGZARR_REASON_CAUSE_NOT_IN_BOOK",
    "ANGZARR_REASON_UNDECLARED_EVENT",
    "ANGZARR_REASON_NOT_ITS_STREAM",
    "ANGZARR_REASON_UPCASTER_NOT_ITS_COMPONENT",
    "ANGZARR_REASON_UPCAST_FROM_CURRENT_TYPE",
    "ANGZARR_REASON_UPCAST_RULE_DUPLICATE",
    "ANGZARR_REASON_UPCAST_CHAIN_NOT_CURRENT",
    "ANGZARR_REASON_COMPONENT_BUSY",
    "ANGZARR_REASON_COMPONENT_STOPPED",
    "ANGZARR_REASON_DEADLINE_PASSED",
    "ANGZARR_REASON_UNDO_TARGETS_COMMAND",
    "ANGZARR_REASON_COMPONENT_NOT_DECLARED",
    "ANGZARR_REASON_DESCRIPTOR_UNDECODABLE",
    "ANGZARR_REASON_DESCRIPTOR_NOT_ITS_COMPONENT",
    "ANGZARR_REASON_POSITIONS_NOT_ATOMIC",
    "ANGZARR_REASON_STORE_NO_OUTBOX",
    "ANGZARR_REASON_AGGREGATE_NOT_REGISTERED",
    "ANGZARR_REASON_NO_EXECUTOR",
    "ANGZARR_REASON_CONFIG_INVALID",
    "ANGZARR_REASON_CONFIGURED_NOT_REGISTERED",
    "ANGZARR_REASON_REGISTERED_NOT_CONFIGURED",
    "ANGZARR_REASON_EXPOSED_NOT_AGGREGATE",
    "ANGZARR_REASON_LISTENER_NOT_LOOPBACK",
    "ANGZARR_REASON_LISTENER_TLS_ON_UNIX_SOCKET",
    "ANGZARR_REASON_LISTENER_TLS_INVALID",
    "ANGZARR_REASON_LISTENER_AGE_GRACE_ZERO",
    "ANGZARR_REASON_LISTENER_SOCKET_NO_DIRECTORY",
    "ANGZARR_REASON_BEARER_NOT_TEXT",
    "ANGZARR_REASON_INPUT_AGGREGATE_ABSENT",
    "ANGZARR_REASON_OUTPUT_AGGREGATE_ABSENT",
    "ANGZARR_REASON_TYPE_REFERENCE_UNRESOLVED",
    "ANGZARR_REASON_ROOT_FIELD_UNUSABLE",
    "ANGZARR_REASON_COMPONENT_NAME_INVALID",
    "ANGZARR_REASON_EVENT_HANDLER_NO_EVENT",
    "ANGZARR_REASON_OVERRIDE_ON_OWNED_EVENT",
    "ANGZARR_REASON_EVENT_FOLDED_TWICE",
    "ANGZARR_REASON_EVENT_SOURCE_UNKNOWN",
    "ANGZARR_REASON_STARTING_TYPE_NOT_HANDLED",
    "ANGZARR_REASON_INPUT_FOR_PROCESS_MANAGER",
    "ANGZARR_REASON_COMMAND_AND_FACT",
    "ANGZARR_REASON_OUTSIDE_AGGREGATE_PACKAGE",
    "ANGZARR_REASON_SENDS_NOT_INPUT",
    "ANGZARR_REASON_COMMUTING_NOT_OWN_EVENT",
    "ANGZARR_REASON_COMMUTING_ONE_SIDED",
    "ANGZARR_REASON_COMMUTING_ON_PROCESS_MANAGER",
    "ANGZARR_REASON_GENERATED_NAME_TAKEN",
    "ANGZARR_REASON_NAME_RESERVED",
    "ANGZARR_REASON_FLATTEN_FIELD_UNUSABLE",
    "ANGZARR_REASON_WELL_KNOWN_TYPE_UNMAPPED",
    "ANGZARR_REASON_ENUM_ZERO_NOT_UNSPECIFIED",
    "ANGZARR_REASON_STATE_NAME_WITHOUT_SUFFIX",
    "ANGZARR_REASON_HANDLER_KIND_MISMATCH",
    "ANGZARR_REASON_DEAD_LETTER_RECEIVER_UNKNOWN",
    "ANGZARR_REASON_COMPONENT_NOT_FOUND",
    "ANGZARR_REASON_READINESS_PAGE_TOKEN_INVALID",
    "ANGZARR_REASON_SUSPENSION_NOT_FOUND",
    "ANGZARR_REASON_SUSPENSION_SCOPE_UNREAD",
    "ANGZARR_REASON_STORE_LOST",
    "ANGZARR_REASON_STORE_DAMAGED",
    "ANGZARR_REASON_COMPONENT_NOT_EVENT_HANDLER",
    "ANGZARR_REASON_CATCH_UP_SCOPE_UNREAD",
    "ANGZARR_REASON_CATCH_UP_REQUEST_INVALID",
    "ANGZARR_REASON_SUSPENSION_REQUEST_INVALID",
    "ANGZARR_REASON_REPUBLISH_REQUEST_INVALID",
    "ANGZARR_REASON_REPUBLISH_AGGREGATE_NOT_OWNED",
    "ANGZARR_REASON_REPLAY_NOT_RESEQUENCEABLE",
    "ANGZARR_REASON_PROJECTOR_POSITION_UNANSWERED",
    // Decision 14.172 as amended: a self-positioned projector's sequencing
    // faults, under the coordinator's own kinds.
    "ANGZARR_REASON_POSITION_MOVED",
    "ANGZARR_REASON_POSITION_DISCONTINUOUS",
    "ANGZARR_REASON_POSITION_CONFLICT",
    // Decision 14.173: a reactor's verdict neither DELIVER nor SKIP, or a
    // DELIVER carrying outputs.
    "ANGZARR_REASON_REACTOR_VERDICT_INVALID",
    "ANGZARR_REASON_TERMINAL_EVENT_NOT_LAST",
    "ANGZARR_REASON_STREAM_PURGED",
    "ANGZARR_REASON_PURGE_NOT_ENABLED",
    "ANGZARR_REASON_REACTOR_STATE_UNSET",
    "ANGZARR_REASON_REACTOR_STATE_UNREADABLE",
    "ANGZARR_REASON_PURGE_EDITIONS_EXIST",
    "ANGZARR_REASON_WRITE_TOO_LARGE",
    "ANGZARR_REASON_PURGE_REACH_REQUEST_INVALID",
];

fn live() -> Vec<&'static str> {
    (1..)
        .map_while(|n| AngzarrReason::try_from(n).ok())
        .map(|r| r.as_str_name())
        .collect()
}

#[test]
fn a_key_travels_as_its_full_name() {
    assert_eq!(
        AngzarrReason::DuplicateComponent.as_str_name(),
        "ANGZARR_REASON_DUPLICATE_COMPONENT"
    );
    assert_eq!(
        AngzarrReason::from_str_name("ANGZARR_REASON_UNKNOWN_COMMAND_TYPE"),
        Some(AngzarrReason::UnknownCommandType)
    );
    // The keys of the old role-named enums are gone (decision 14.104).
    assert_eq!(
        AngzarrReason::from_str_name("ROUTER_REASON_COMMAND_REFUSED"),
        None
    );
}

#[test]
fn the_live_keys_are_these_numbered_densely_from_one() {
    assert_eq!(live(), LIVE);
    // Dense: nothing past the last.
    let next = i32::try_from(LIVE.len()).unwrap() + 1;
    assert!(AngzarrReason::try_from(next).is_err());
    for key in LIVE {
        let rest = key.strip_prefix("ANGZARR_REASON_");
        assert!(rest.is_some_and(|r| !r.is_empty()), "{key}");
        assert!(
            key.chars()
                .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_'),
            "{key} is not SCREAMING_SNAKE"
        );
    }
    let distinct: BTreeSet<_> = LIVE.iter().collect();
    assert_eq!(distinct.len(), LIVE.len());
}

/// reasons.proto compiled by protoc into a FileDescriptorSet.
fn descriptor() -> FileDescriptorSet {
    // The proto root build.rs generated the library from (exported by it).
    let root = Path::new(env!("ANGZARR_PROTO_ROOT"));
    let out = Path::new(env!("CARGO_TARGET_TMPDIR")).join("reasons.binpb");
    let protoc = std::env::var("PROTOC").unwrap_or_else(|_| "protoc".into());
    let status = Command::new(protoc)
        .arg(format!("-I{}", root.display()))
        .arg(format!("--descriptor_set_out={}", out.display()))
        .arg("io/angzarr/v1/reasons.proto")
        .status()
        .expect("run protoc");
    assert!(status.success(), "protoc failed on reasons.proto");
    FileDescriptorSet::decode(&*crate::real().read(&out).expect("read descriptor set"))
        .expect("a descriptor set")
}

#[test]
fn reasons_proto_declares_one_key_enum_and_reserves_nothing() {
    let set = descriptor();
    let file = &set.file[0];
    let enums: Vec<&str> = file.enum_type.iter().map(|e| e.name()).collect();
    // No status enum of its own: a key's status is google.rpc.Code
    // (decision 14.104).
    assert_eq!(enums, ["AngzarrReason"]);
    let e = &file.enum_type[0];
    assert!(e.reserved_name.is_empty() && e.reserved_range.is_empty());
}
