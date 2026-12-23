//! Each reason key's args and surface, and the spec's en-US catalog of the
//! keys, come from the spec (decisions 14.60 and 14.104): `args()` and
//! `surface()` are generated from each value's `(io.angzarr.v1.reason)`
//! option, `reason_args` holds one constant per name, and `REASONS_EN_US`
//! is the spec's `reasons.en-US.ftl`: core's keys and catalog (decision
//! 14.64; each transport's are its crate's).

use std::collections::BTreeSet;
use std::path::PathBuf;

use angzarr_proto::google::rpc::Code;
use angzarr_proto::v1::{reason_args, AngzarrReason};
use angzarr_proto::{reason_key_args, ReasonSurface, FILE_DESCRIPTOR_SET, REASONS_EN_US};
use file_system::{Fs, Perms};
use os::Mode;
use prost::Message;
use prost_types::{EnumDescriptorProto, EnumValueDescriptorProto, FileDescriptorProto};
use test_dir::TestDir;

#[path = "../../build_reasons.rs"]
mod build_reasons;
/// The generator itself, as build.rs runs it, with the descriptor reader it
/// reads through (`super::descriptor`).
#[path = "../../build_descriptor.rs"]
mod descriptor;

/// Core's reasons.proto and its key enum, as build.rs names them.
const CORE: &str = "io/angzarr/v1/reasons.proto";
const ENUMS: &[&str] = &["AngzarrReason"];

/// Every live key, from 1 up to the first number with none.
fn every_key() -> Vec<AngzarrReason> {
    (1..)
        .map_while(|n| AngzarrReason::try_from(n).ok())
        .collect()
}

#[test]
fn a_keys_args_are_its_options() {
    assert_eq!(
        AngzarrReason::PayloadUndecodable.args(),
        &[
            reason_args::KIND,
            reason_args::TYPE_URL,
            reason_args::MESSAGE_TYPE,
            reason_args::EXT_ERR_TXT
        ]
    );
    assert_eq!(
        AngzarrReason::DuplicateComponent.args(),
        &["registered", "refused"]
    );
    assert_eq!(AngzarrReason::NoComponentsRegistered.args(), &[] as &[&str]);
    assert_eq!(
        AngzarrReason::RulesVersionMismatch.args(),
        &["stream", "component", "registered", "reported"]
    );
    // Decision 14.124: a refusal is an OK answer, so the only refusal key
    // is the bug of one its command does not declare.
    assert_eq!(
        AngzarrReason::UndeclaredRefusal.args(),
        &[reason_args::COMMAND_TYPE, reason_args::REFUSAL_TYPE]
    );
    // Decision 14.122's three ABORTED keys name what was stale.
    assert_eq!(
        AngzarrReason::ExpectedSequenceMismatch.args(),
        &[reason_args::EXPECTED, reason_args::ACTUAL]
    );
    assert_eq!(
        AngzarrReason::ConflictNotCommutative.args(),
        &[
            reason_args::WINDOW_EVENT_TYPES,
            reason_args::COMMAND_EVENT_TYPES
        ]
    );
    // Decision 14.156: a busy or stopped component names it, and a passed
    // deadline names the instant it fell, whichever runtime answers.
    assert_eq!(
        AngzarrReason::ComponentBusy.args(),
        &[reason_args::COMPONENT]
    );
    assert_eq!(
        AngzarrReason::ComponentStopped.args(),
        &[reason_args::COMPONENT]
    );
    assert_eq!(
        AngzarrReason::DeadlinePassed.args(),
        &[reason_args::DEADLINE]
    );
}

/// Decision 14.157: every misconfiguration is refused under a key, each
/// INTERNAL (a bug the operator or the author fixes, never a retry), and
/// its args are what the decision names, in its order, so a host, a build
/// tool and an alert read one refusal alike whichever runtime raised it.
/// A key that lost or reordered an arg would break every runtime's
/// refusal under it.
#[test]
fn the_misconfiguration_keys_are_internal_with_the_decisions_args() {
    use reason_args::*;
    use AngzarrReason as R;
    let pinned: &[(AngzarrReason, &[&str])] = &[
        (R::UndoTargetsCommand, &[STEP, COMMAND_TYPE]),
        (R::ComponentNotDeclared, &[COMPONENT]),
        (R::DescriptorUndecodable, &[COMPONENT, EXT_ERR_TXT]),
        (R::DescriptorNotItsComponent, &[COMPONENT, COMPONENT_KIND]),
        (R::PositionsNotAtomic, &[COMPONENT]),
        (R::StoreNoOutbox, &[COMPONENT]),
        (R::AggregateNotRegistered, &[AGGREGATE]),
        (R::NoExecutor, &[]),
        (R::ConfigInvalid, &[PATH, CAUSE]),
        (R::ConfiguredNotRegistered, &[COMPONENT, COMPONENT_KIND]),
        (R::RegisteredNotConfigured, &[COMPONENT, COMPONENT_KIND]),
        (R::ExposedNotAggregate, &[COMPONENT, COMPONENT_KIND]),
        (R::ListenerNotLoopback, &[ADDRESS]),
        (R::ListenerTlsOnUnixSocket, &[PATH]),
        (R::ListenerTlsInvalid, &[EXT_ERR_TXT]),
        (R::ListenerAgeGraceZero, &[]),
        (R::ListenerSocketNoDirectory, &[PATH]),
        (R::BearerNotText, &[]),
        (R::InputAggregateAbsent, &[COMPONENT, AGGREGATE]),
        (R::OutputAggregateAbsent, &[COMPONENT, AGGREGATE]),
        (R::TypeReferenceUnresolved, &[MESSAGE, TYPE_NAME]),
        (R::RootFieldUnusable, &[MESSAGE, FIELD]),
        (R::ComponentNameInvalid, &[MESSAGE, COMPONENT_NAME]),
        (R::EventHandlerNoEvent, &[COMPONENT, COMPONENT_KIND]),
        (R::OverrideOnOwnedEvent, &[EVENT_TYPE, COMPONENT, AGGREGATE]),
        (R::EventFoldedTwice, &[EVENT_TYPE, FIRST, SECOND]),
        (R::EventSourceUnknown, &[COMPONENT, EVENT_TYPE]),
        (R::StartingTypeNotHandled, &[COMPONENT, STARTING_TYPE]),
        (R::InputForProcessManager, &[MESSAGE, COMPONENT, INPUT_KIND]),
        (R::CommandAndFact, &[MESSAGE]),
        (
            R::OutsideAggregatePackage,
            &[MESSAGE, PACKAGE, AGGREGATE_PACKAGE],
        ),
        (R::SendsNotInput, &[COMPONENT, OUTPUT_TYPE]),
        (R::CommutingNotOwnEvent, &[EVENT_TYPE, OTHER_TYPE]),
        (R::CommutingOneSided, &[EVENT_TYPE, OTHER_TYPE, DECLARATION]),
        (R::CommutingOnProcessManager, &[EVENT_TYPE, COMPONENT]),
        (R::GeneratedNameTaken, &[NAME, FIRST, SECOND]),
        (R::NameReserved, &[MESSAGE, NAME]),
        (R::FlattenFieldUnusable, &[MESSAGE, FIELD]),
        (R::WellKnownTypeUnmapped, &[MESSAGE, FIELD, TYPE_NAME]),
        (R::EnumZeroNotUnspecified, &[ENUM_NAME, VALUE]),
        (R::StateNameWithoutSuffix, &[MESSAGE, SUGGESTED_NAME]),
        (R::HandlerKindMismatch, &[MESSAGE, INPUT_KIND, HANDLER_KIND]),
    ];
    assert_eq!(pinned.len(), 42, "the decision's forty-two core keys");
    for (n, (key, args)) in pinned.iter().enumerate() {
        assert_eq!(*key as i32, 56 + i32::try_from(n).unwrap(), "{key:?}");
        assert_eq!(key.args(), *args, "{key:?}");
        assert_eq!(
            key.surface(),
            Some(ReasonSurface::GrpcStatus(Code::Internal)),
            "{key:?}"
        );
    }
}

#[test]
fn a_key_with_no_args_and_unspecified_have_none() {
    assert!(AngzarrReason::HandlerPanicked.args().is_empty());
    assert!(AngzarrReason::SyncNoProjectors.args().is_empty());
    assert!(AngzarrReason::Unspecified.args().is_empty());
}

#[test]
fn a_keys_args_are_found_by_its_name() {
    for key in every_key() {
        assert_eq!(
            reason_key_args(key.as_str_name()),
            Some(key.args()),
            "{key:?}"
        );
    }
    for unknown in [
        "ANGZARR_REASON_UNSPECIFIED",
        "ROUTER_REASON_UNKNOWN_COMMAND_TYPE",
        // A transport's key is its own crate's (decision 14.64).
        "EMBEDDED_REASON_CHILD_NOT_SERVING",
        "DISTRIBUTED_REASON_PAYLOAD_UNAVAILABLE",
        "ALREADY_BET",
        "",
    ] {
        assert_eq!(reason_key_args(unknown), None, "{unknown}");
    }
}

#[test]
fn every_declared_name_has_its_constant() {
    let names: BTreeSet<&str> = every_key()
        .into_iter()
        .flat_map(|key| key.args().iter().copied())
        .collect();
    let constants = [
        reason_args::ACTUAL,
        reason_args::ATTEMPTS,
        reason_args::CAP,
        reason_args::CAUSE,
        reason_args::COMMAND_EVENT_TYPES,
        reason_args::COMMAND_TYPE,
        reason_args::COMPONENT,
        reason_args::COMPONENT_KIND,
        reason_args::AGGREGATE,
        reason_args::DEADLINE,
        reason_args::DESCRIBED_AGGREGATE,
        reason_args::DESCRIBED_COMPONENT,
        reason_args::EDITION,
        reason_args::EVENT_TYPE,
        reason_args::EXPECTED,
        reason_args::EXT_ERR_TXT,
        reason_args::FIELD,
        reason_args::FIRST_SEQUENCE,
        reason_args::FROM_TYPE,
        reason_args::EVENT_TYPE,
        reason_args::ID,
        reason_args::INPUT_TYPE,
        reason_args::KEY,
        reason_args::LAST_SEQUENCE,
        reason_args::MESSAGE_TYPE,
        reason_args::OUTPUT_TYPE,
        reason_args::PROJECTOR,
        reason_args::REFUSAL_TYPE,
        reason_args::REFUSED,
        reason_args::REGISTERED,
        reason_args::REPORTED,
        reason_args::SEQUENCE,
        reason_args::STATE_TYPE,
        reason_args::STATE_TYPE_URL,
        reason_args::STREAM,
        reason_args::SUB_COUNT,
        reason_args::TO_TYPE,
        reason_args::TYPE_URL,
        reason_args::UPCAST_TYPE_URL,
        reason_args::UPCASTER,
        reason_args::WINDOW_EVENT_TYPES,
        // Decision 14.157's misconfigurations.
        reason_args::ADDRESS,
        reason_args::AGGREGATE_PACKAGE,
        reason_args::COMPONENT_NAME,
        reason_args::DECLARATION,
        reason_args::ENUM_NAME,
        reason_args::FIRST,
        reason_args::HANDLER_KIND,
        reason_args::INPUT_KIND,
        reason_args::MESSAGE,
        reason_args::NAME,
        reason_args::OTHER_TYPE,
        reason_args::PACKAGE,
        reason_args::PATH,
        reason_args::SECOND,
        reason_args::STARTING_TYPE,
        reason_args::STEP,
        reason_args::SUGGESTED_NAME,
        reason_args::TYPE_NAME,
        reason_args::VALUE,
        // Decision 14.160's payload kind.
        reason_args::KIND,
        // Decision 14.168's resequencing check.
        reason_args::CHECK,
        // Decision 14.172 as amended: what a discontinuous position found.
        reason_args::FOUND,
        // Decision 14.173: the verdict an invalid one answered.
        reason_args::VERDICT,
        // The editions that keep a main stream from its purge.
        reason_args::EDITIONS,
    ];
    assert_eq!(names, constants.into_iter().collect::<BTreeSet<_>>());
}

#[test]
fn the_catalog_is_the_specs_file() {
    let path = PathBuf::from(env!("ANGZARR_PROTO_ROOT")).join("io/angzarr/v1/reasons.en-US.ftl");
    let file = crate::real()
        .read_to_string(&path)
        .expect("read the spec's catalog");
    assert_eq!(REASONS_EN_US, ("angzarr-reasons", file.as_str()));
}

#[test]
fn the_catalog_has_a_message_for_every_key_and_no_other() {
    let ids: BTreeSet<&str> = REASONS_EN_US
        .1
        .lines()
        .filter(|l| !l.starts_with('#') && !l.starts_with(' '))
        .filter_map(|l| l.split_once(" = ").map(|(id, _)| id))
        .collect();
    let keys: BTreeSet<&str> = every_key().into_iter().map(|r| r.as_str_name()).collect();
    assert_eq!(ids, keys);
}

#[test]
fn the_generator_reproduces_the_generated_code() {
    let generated = build_reasons::generate(FILE_DESCRIPTOR_SET, CORE, ENUMS);
    assert!(generated.contains(
        "Self::PayloadUndecodable => &[\"kind\", \"type_url\", \"message_type\", \"ext_err_txt\"],"
    ));
    assert!(generated.contains("    pub const EXT_ERR_TXT: &str = \"ext_err_txt\";"));
    assert_eq!(generated.matches("pub const fn args").count(), 1);
    assert_eq!(
        generated
            .matches("pub const fn surface(self) -> Option<crate::ReasonSurface>")
            .count(),
        1
    );
    assert!(generated.contains(
        "Self::PayloadUndecodable => Some(crate::ReasonSurface::GrpcStatus(crate::google::rpc::Code::DataLoss)),"
    ));
    assert!(
        generated.contains("Self::MissingRulesVersion => Some(crate::ReasonSurface::Readiness),")
    );
}

// Decisions 14.91 and 14.104: a key surfaces as its google.rpc.Code, or as
// a readiness refusal, which never travels as a status.
#[test]
fn a_keys_surface_is_its_options() {
    let status = |code| Some(ReasonSurface::GrpcStatus(code));
    let pinned = [
        (AngzarrReason::PayloadUndecodable, status(Code::DataLoss)),
        (
            AngzarrReason::NoComponentOfKind,
            status(Code::Unimplemented),
        ),
        (AngzarrReason::UndeclaredRefusal, status(Code::Internal)),
        (AngzarrReason::UnhandledHandlerError, status(Code::Internal)),
        (
            AngzarrReason::NoComponentsRegistered,
            status(Code::Internal),
        ),
        (AngzarrReason::HandlerUnavailable, status(Code::Unavailable)),
        (AngzarrReason::RetryCapExhausted, status(Code::Aborted)),
        (
            AngzarrReason::ExpectedSequenceMismatch,
            status(Code::Aborted),
        ),
        (AngzarrReason::ConflictNotCommutative, status(Code::Aborted)),
        (
            AngzarrReason::EditionEnded,
            status(Code::FailedPrecondition),
        ),
        (
            AngzarrReason::DeadLetterStoreUnavailable,
            status(Code::Unavailable),
        ),
        (
            AngzarrReason::EditionNotForked,
            status(Code::FailedPrecondition),
        ),
        (
            AngzarrReason::SyncProjectionFailed,
            status(Code::Unavailable),
        ),
        (
            AngzarrReason::SyncNoProjectors,
            status(Code::InvalidArgument),
        ),
        (
            AngzarrReason::MissingRulesVersion,
            Some(ReasonSurface::Readiness),
        ),
        (
            AngzarrReason::DescriptorNoKind,
            Some(ReasonSurface::Readiness),
        ),
        // Decision 14.156: a shed or refused call is retryable, UNAVAILABLE;
        // a caller's passed deadline is DEADLINE_EXCEEDED, never bare.
        (AngzarrReason::ComponentBusy, status(Code::Unavailable)),
        (AngzarrReason::ComponentStopped, status(Code::Unavailable)),
        (
            AngzarrReason::DeadlinePassed,
            status(Code::DeadlineExceeded),
        ),
        (AngzarrReason::Unspecified, None),
    ];
    for (key, expected) in pinned {
        assert_eq!(key.surface(), expected, "{key:?}");
    }
    assert_eq!(Code::Internal as i32, 13, "google.rpc.Code's own numbers");
}

#[test]
fn every_live_key_declares_a_surface_and_none_is_ok() {
    for key in every_key() {
        let surface = key.surface();
        assert!(surface.is_some(), "{key:?}");
        assert_ne!(
            surface,
            Some(ReasonSurface::GrpcStatus(Code::Ok)),
            "{key:?}"
        );
    }
}

// Decision 14.65: the coordinator's keys that concern one stream name it
// first.
#[test]
fn a_key_of_one_stream_names_it_first() {
    for key in [
        AngzarrReason::PmNoInstance,
        AngzarrReason::RetryCapExhausted,
        AngzarrReason::EditionEnded,
        AngzarrReason::SplitIncomplete,
        AngzarrReason::HandlerUnavailable,
        AngzarrReason::RulesVersionMismatch,
        AngzarrReason::EditionNotForked,
        AngzarrReason::PolicyTargetsItsTrigger,
        AngzarrReason::StateTypeMismatch,
        AngzarrReason::SyncProjectionFailed,
    ] {
        assert_eq!(key.args().first(), Some(&reason_args::STREAM), "{key:?}");
    }
    assert_eq!(
        AngzarrReason::EditionNotForked.args(),
        &[reason_args::STREAM, reason_args::EDITION]
    );
}

/// The vendored `google/rpc/code.proto`, as the real set holds it: every
/// crate's set includes it, for the generator to name a key's status.
fn google_rpc_code() -> FileDescriptorProto {
    prost_types::FileDescriptorSet::decode(FILE_DESCRIPTOR_SET)
        .unwrap()
        .file
        .into_iter()
        .find(|f| f.name() == "google/rpc/code.proto")
        .expect("google/rpc/code.proto in the set")
}

/// A descriptor set holding `reasons.proto` with `enums` (and
/// google/rpc/code.proto), encoded.
fn set_of(enums: Vec<EnumDescriptorProto>) -> Vec<u8> {
    prost_types::FileDescriptorSet {
        file: vec![
            FileDescriptorProto {
                name: Some("other.proto".into()),
                ..Default::default()
            },
            google_rpc_code(),
            FileDescriptorProto {
                name: Some("io/angzarr/v1/reasons.proto".into()),
                enum_type: enums,
                ..Default::default()
            },
        ],
    }
    .encode_to_vec()
}

fn enum_of(name: &str, values: &[(&str, i32)]) -> EnumDescriptorProto {
    EnumDescriptorProto {
        name: Some(name.into()),
        value: values
            .iter()
            .map(|(value, number)| EnumValueDescriptorProto {
                name: Some((*value).into()),
                number: Some(*number),
                options: None,
            })
            .collect(),
        ..Default::default()
    }
}

#[test]
fn unspecified_needs_no_option() {
    let set = set_of(vec![
        enum_of("AngzarrReason", &[("ANGZARR_REASON_UNSPECIFIED", 0)]),
        enum_of("OtherEnum", &[("OTHER_X", 1)]),
    ]);
    let generated = build_reasons::generate(&set, CORE, ENUMS);
    assert_eq!(generated.matches("Self::Unspecified => &[],").count(), 1);
    assert_eq!(generated.matches("Self::Unspecified => None,").count(), 1);
    assert!(!generated.contains("OtherEnum"));
}

#[test]
#[should_panic(expected = "ANGZARR_REASON_EXTRA declares no args")]
fn a_live_key_without_its_option_fails_the_build() {
    let set = set_of(vec![enum_of(
        "AngzarrReason",
        &[
            ("ANGZARR_REASON_UNSPECIFIED", 0),
            ("ANGZARR_REASON_EXTRA", 1),
        ],
    )]);
    build_reasons::generate(&set, CORE, ENUMS);
}

#[test]
#[should_panic(expected = "io/angzarr/v1/reasons.proto's key enums")]
fn a_missing_enum_fails_the_build() {
    build_reasons::generate(
        &set_of(vec![enum_of("OtherEnum", &[("OTHER_X", 0)])]),
        CORE,
        ENUMS,
    );
}

#[test]
fn a_transports_enum_is_generated_from_its_own_file() {
    // Each transport's reasons.proto is generated alone (decision 14.64):
    // the one enum it declares, from its own path, naming core's types
    // through its angzarr-proto dependency.
    let set = prost_types::FileDescriptorSet {
        file: vec![
            google_rpc_code(),
            FileDescriptorProto {
                name: Some("io/angzarr/transport/embedded/v1/reasons.proto".into()),
                enum_type: vec![enum_of(
                    "EmbeddedReason",
                    &[("EMBEDDED_REASON_UNSPECIFIED", 0)],
                )],
                ..Default::default()
            },
        ],
    }
    .encode_to_vec();
    let generated = build_reasons::generate(
        &set,
        "io/angzarr/transport/embedded/v1/reasons.proto",
        &["EmbeddedReason"],
    );
    assert_eq!(generated.matches("pub const fn args").count(), 1);
    assert!(generated.contains("impl EmbeddedReason {"));
    assert!(generated.contains("Option<::angzarr_proto::ReasonSurface>"));
}

#[test]
#[should_panic(expected = "is not in the descriptor set")]
fn a_set_without_reasons_proto_fails_the_build() {
    build_reasons::generate(
        &prost_types::FileDescriptorSet {
            file: vec![FileDescriptorProto {
                name: Some("other.proto".into()),
                ..Default::default()
            }],
        }
        .encode_to_vec(),
        CORE,
        ENUMS,
    );
}

#[test]
fn a_packages_reason_keys_are_its_args_and_its_catalog_copied() {
    // What build.rs runs for a package with keys: its reasons.proto's args
    // to reason_args.rs, and the catalog beside it copied out unchanged.
    let scratch = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-reason-keys"));
    let fs = crate::real();
    let package = "io/angzarr/v1";
    let (root, out) = (scratch.join("proto"), scratch.join("out"));
    fs.create_dir_all(&root.join(package), Mode::DIR).unwrap();
    fs.create_dir_all(&out, Mode::DIR).unwrap();
    let catalog = root.join(package).join("reasons.en-US.ftl");
    fs.write_atomic(&catalog, b"KEY = text\n", Perms::Exact(Mode::FILE))
        .unwrap();
    build_reasons::reason_keys(&root, &out, FILE_DESCRIPTOR_SET, package, ENUMS);
    assert_eq!(
        fs.read_to_string(&out.join("reason_args.rs")).unwrap(),
        build_reasons::generate(FILE_DESCRIPTOR_SET, CORE, ENUMS)
    );
    assert_eq!(
        fs.read_to_string(&out.join("reasons.en-US.ftl")).unwrap(),
        "KEY = text\n"
    );
}

#[test]
#[should_panic(expected = "before decision 14.64?")]
fn a_package_without_its_catalog_fails_the_build() {
    let scratch = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-reason-keys-missing"));
    build_reasons::reason_keys(
        &scratch,
        &scratch,
        FILE_DESCRIPTOR_SET,
        "io/angzarr/v1",
        ENUMS,
    );
}

/// `bytes` as the length-delimited field `field`, on the wire.
fn delimited(field: u32, bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    prost::encoding::encode_key(field, prost::encoding::WireType::LengthDelimited, &mut out);
    prost::encoding::encode_varint(bytes.len() as u64, &mut out);
    out.extend_from_slice(bytes);
    out
}

/// The real descriptor set, with a core reasons.proto holding one live key,
/// `ANGZARR_REASON_EXTRA`, whose `(reason)` option (`ReasonOptions` on the
/// wire, extension 50105) is `reason`: google/rpc/code.proto stays in the
/// set, for the generator to name the status.
fn set_with_option(reason: &[u8]) -> Vec<u8> {
    let value = |name: &str, number: u8, options: Option<&[u8]>| {
        let mut v = delimited(1, name.as_bytes());
        v.extend([0x10, number]);
        if let Some(options) = options {
            v.extend(delimited(3, &delimited(50105, options)));
        }
        v
    };
    let mut key_enum = delimited(1, b"AngzarrReason");
    for v in [
        value("ANGZARR_REASON_UNSPECIFIED", 0, None),
        value("ANGZARR_REASON_EXTRA", 1, Some(reason)),
    ] {
        key_enum.extend(delimited(2, &v));
    }
    let mut file = delimited(1, CORE.as_bytes());
    file.extend(delimited(5, &key_enum));
    let mut set = prost_types::FileDescriptorSet {
        file: vec![google_rpc_code()],
    }
    .encode_to_vec();
    set.extend(delimited(1, &file));
    set
}

#[test]
fn a_live_keys_declared_status_is_generated() {
    // args ["line"], grpc_status 13 (INTERNAL).
    let mut reason = delimited(1, b"line");
    reason.extend([0x10, 13]);
    let generated = build_reasons::generate(&set_with_option(&reason), CORE, ENUMS);
    assert!(generated.contains("Self::Extra => &[\"line\"],"));
    assert!(generated.contains(
        "Self::Extra => Some(crate::ReasonSurface::GrpcStatus(crate::google::rpc::Code::Internal)),"
    ));
}

#[test]
fn a_readiness_key_is_generated() {
    // args [], readiness {} (field 3, empty).
    let generated = build_reasons::generate(&set_with_option(&[0x1a, 0]), CORE, ENUMS);
    assert!(generated.contains("Self::Extra => Some(crate::ReasonSurface::Readiness),"));
}

#[test]
#[should_panic(expected = "ANGZARR_REASON_EXTRA declares no surface")]
fn a_live_key_without_its_surface_fails_the_build() {
    build_reasons::generate(&set_with_option(&delimited(1, b"line")), CORE, ENUMS);
}

#[test]
#[should_panic(expected = "ANGZARR_REASON_EXTRA declares grpc_status OK")]
fn a_live_key_whose_status_is_ok_fails_the_build() {
    build_reasons::generate(&set_with_option(&[0x10, 0]), CORE, ENUMS);
}
