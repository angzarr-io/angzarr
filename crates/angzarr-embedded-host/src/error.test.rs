//! The host's refusals by their keys (decision 14.157): what a host or its
//! config declares wrong answers under its spec key, its args exactly the
//! key's in the key's order; the machine around the host keeps this crate's
//! code.

use coded_diagnostic::{Arg, Diagnostic, Report};

use super::HostError;

/// Why: a `main` that returns the error prints it with `Debug`, and it is the first thing
/// that an author reads of an application that does not start: a sentence, for every
/// error, and never its key.
#[test]
fn a_main_that_returns_the_error_prints_its_english() {
    for error in super::diagnostic_samples() {
        let told = format!("{error:?}");
        assert!(!told.contains(error.code()), "{told}");
    }
    let store = HostError::Store {
        store: "shop.db".to_string(),
        cause: Report::new("why"),
    };
    let told = format!("{store:?}");
    assert_eq!(told, "the store shop.db could not be opened: why");
}

/// Why: whoever looks after an application reads who gave no answer, and goes to it.
/// The sentence has the name whichever of the two it is of.
#[test]
fn the_english_of_an_answer_names_the_aggregate_or_the_component_it_is_about() {
    use angzarr_proto::unreachable::{Logic, NOT_RUNNING};
    for (whose, name) in [
        (Logic::Aggregate("inventory"), "inventory"),
        (Logic::Component("ShippingToOrder"), "ShippingToOrder"),
    ] {
        let failed = angzarr_proto_status::call::unavailable(whose, NOT_RUNNING);
        let store = HostError::Store {
            store: "shop.db".to_string(),
            cause: Report::of(&angzarr_embedded::KernelError::Router(failed)),
        };
        let why = format!("the business logic of \"{name}\" gave no answer: run it again");
        let told = format!("the store shop.db could not be opened: {why}");
        assert_eq!(format!("{store:?}"), told);
    }
}

/// `error`'s args, each value as text, a wrapped cause by its code.
fn texts(error: &HostError) -> Vec<(&str, String)> {
    (error.args().into_iter())
        .map(|(name, arg)| {
            let value = match arg {
                Arg::Str(text) => text,
                Arg::Int(n) => n.to_string(),
                Arg::Uint(n) => n.to_string(),
                Arg::Nested(cause) => cause.code().to_string(),
                Arg::List(errors) => format!("[{}]", errors.len()),
            };
            (name, value)
        })
        .collect()
}

/// The declared args of `key`, core's or the child protocol's.
fn declared(key: &str) -> &'static [&'static str] {
    use angzarr_proto_transport_embedded::v1::EmbeddedReason;
    angzarr_proto::reason_key_args(key)
        .or_else(|| EmbeddedReason::from_str_name(key).map(EmbeddedReason::args))
        .unwrap_or_else(|| panic!("{key}: no spec key"))
}

/// Why: decision 14.157 refuses every misconfiguration a host or its config
/// declares under its spec key, never a code of this crate's: an operator,
/// `angzarr lint app` and a test read why a host did not start by the key
/// every runtime answers. Each variant once, held to its key and to the
/// key's declared args, in order: a name listed twice, a language with no
/// launch or not loaded, an empty launch, a socket directory too long, a
/// child of another kind, an upcaster naming no aggregate or an aggregate
/// not here, an exposed non-aggregate, a config that does not load, a
/// listed component not registered or a registered one not listed, and a
/// host with no executor.
#[test]
fn each_misconfiguration_is_refused_under_its_spec_key_and_args() {
    for (error, key, values) in misconfigurations() {
        assert_eq!(error.code(), key, "{error:?}");
        let args = texts(&error);
        let names: Vec<&str> = args.iter().map(|(name, _)| *name).collect();
        assert_eq!(names, declared(key), "{error:?}");
        let given: Vec<&str> = args.iter().map(|(_, value)| value.as_str()).collect();
        assert_eq!(given, values, "{error:?}");
    }
}

/// Each misconfiguration once, with its key and its args' values in the
/// key's order.
fn misconfigurations() -> Vec<(HostError, &'static str, Vec<&'static str>)> {
    let s = |text: &str| text.to_string();
    vec![
        (
            HostError::DuplicateAggregate {
                aggregate: s("player"),
            },
            "ANGZARR_REASON_DUPLICATE_COMPONENT",
            vec!["player", "player"],
        ),
        (
            HostError::NoLaunch {
                aggregate: s("player"),
                language: s("go"),
            },
            "EMBEDDED_REASON_NO_LAUNCH",
            vec!["player", "go"],
        ),
        (
            HostError::EmptyLaunch {
                aggregate: s("player"),
            },
            "EMBEDDED_REASON_LAUNCH_EMPTY",
            vec!["player"],
        ),
        (
            HostError::UnknownLanguage {
                component: s("player"),
                language: s("go"),
                loaded: s("python,rust"),
            },
            "EMBEDDED_REASON_LANGUAGE_NOT_LOADED",
            vec!["player", "go", "python,rust"],
        ),
        (
            HostError::SocketDirTooLong {
                dir: s("/very/deep"),
                max_bytes: 65,
            },
            "EMBEDDED_REASON_SOCKET_DIR_TOO_LONG",
            vec!["/very/deep", "65"],
        ),
        (
            HostError::KindMismatch {
                aggregate: s("player"),
                configured: s("aggregate"),
                described: s("POLICY"),
            },
            "ANGZARR_REASON_DESCRIPTOR_NO_KIND",
            vec!["player"],
        ),
        (
            HostError::UpcasterNoAggregate {
                aggregate: s("player-upcaster"),
            },
            "ANGZARR_REASON_DESCRIPTOR_NO_AGGREGATE",
            vec!["player-upcaster", "COMPONENT_KIND_UPCASTER"],
        ),
        (
            HostError::UpcastsUnregistered {
                component: s("player-upcaster"),
                aggregate: s("nowhere"),
            },
            "ANGZARR_REASON_UPCASTER_UNKNOWN_AGGREGATE",
            vec!["nowhere"],
        ),
        (
            HostError::NotExposable {
                aggregate: s("player"),
                kind: s("COMPONENT_KIND_POLICY"),
            },
            "ANGZARR_REASON_EXPOSED_NOT_AGGREGATE",
            vec!["player", "COMPONENT_KIND_POLICY"],
        ),
        (
            HostError::ConfigInvalid {
                path: s("angzarr.yaml"),
                cause: Report::new("angzarr-yaml-unknown-key"),
            },
            "ANGZARR_REASON_CONFIG_INVALID",
            vec!["angzarr.yaml", "angzarr-yaml-unknown-key"],
        ),
        (
            HostError::NotRegistered {
                aggregate: s("player"),
                kind: s("COMPONENT_KIND_AGGREGATE"),
            },
            "ANGZARR_REASON_CONFIGURED_NOT_REGISTERED",
            vec!["player", "COMPONENT_KIND_AGGREGATE"],
        ),
        (
            HostError::NotListed {
                aggregate: s("player"),
                kind: s("COMPONENT_KIND_POLICY"),
            },
            "ANGZARR_REASON_REGISTERED_NOT_CONFIGURED",
            vec!["player", "COMPONENT_KIND_POLICY"],
        ),
        (HostError::NoRuntime, "ANGZARR_REASON_NO_EXECUTOR", vec![]),
    ]
}

/// Why: a restarted child is held to its first child's description
/// (decision 14.157, C-1128): one described as another kind is refused as a
/// descriptor of no kind the host takes, naming the component; one of its
/// kind describing another component, naming the component and its kind.
#[test]
fn a_changed_description_is_keyed_by_whether_its_kind_changed() {
    let changed = |described: &str| HostError::DescriptorChanged {
        aggregate: "order".to_string(),
        registered: "COMPONENT_KIND_AGGREGATE".to_string(),
        described: described.to_string(),
    };
    let other = changed("COMPONENT_KIND_AGGREGATE");
    assert_eq!(other.code(), "ANGZARR_REASON_DESCRIPTOR_NOT_ITS_COMPONENT");
    assert_eq!(
        texts(&other),
        [
            ("component", "order".to_string()),
            ("component_kind", "COMPONENT_KIND_AGGREGATE".to_string())
        ]
    );
    let rerouted = HostError::Rerouted {
        component: "order".to_string(),
        kind: "COMPONENT_KIND_POLICY".to_string(),
    };
    assert_eq!(rerouted.code(), "angzarr-embedded-host-rerouted");
    assert_eq!(
        texts(&rerouted),
        [
            ("component", "order".to_string()),
            ("component_kind", "COMPONENT_KIND_POLICY".to_string())
        ]
    );
    let kind = changed("COMPONENT_KIND_POLICY");
    assert_eq!(kind.code(), "ANGZARR_REASON_DESCRIPTOR_NO_KIND");
    assert_eq!(texts(&kind), [("component", "order".to_string())]);
}

/// Why: a refusal that wraps the kernel's is answered under the key it
/// wraps, with its args, never a code of the wrapper's own (decision
/// 14.157): a child's descriptor the kernel's validation refuses, and a
/// registration the registry refuses.
#[test]
fn a_wrapped_refusal_answers_the_key_it_wraps() {
    let cause = angzarr_embedded::Misconfigured::MissingProgramVersion {
        component: "table-wallet".to_string(),
    };
    let descriptor = HostError::Descriptor {
        aggregate: "table-wallet".to_string(),
        cause: cause.clone(),
    };
    let register = HostError::Register {
        cause: Report::of(&cause),
    };
    for error in [descriptor, register] {
        assert_eq!(error.code(), "ANGZARR_REASON_MISSING_PROGRAM_VERSION");
        assert_eq!(texts(&error), [("component", "table-wallet".to_string())]);
    }
}

/// Why: the machine around the host is no misconfiguration (decision
/// 14.157): a program that cannot start, a `Describe` that failed or never
/// reached its child, a config
/// file that cannot be read, a store that cannot be opened and a runtime
/// gone keep this crate's codes, and their own args.
#[test]
fn the_machine_around_the_host_keeps_its_own_codes() {
    let s = |text: &str| text.to_string();
    let cases = [
        (
            HostError::Spawn {
                aggregate: s("player"),
                program: s("uv"),
                kind: s("NotFound"),
                ext_err_txt: s("not found"),
            },
            vec![
                ("aggregate", "player"),
                ("program", "uv"),
                ("kind", "NotFound"),
                ("ext_err_txt", "not found"),
            ],
        ),
        (
            HostError::Describe {
                aggregate: s("player"),
                grpc_code: 14,
                cause: Report::new("TABLE_CLOSED"),
            },
            vec![
                ("aggregate", "player"),
                ("grpc_code", "14"),
                ("cause", "TABLE_CLOSED"),
            ],
        ),
        (
            HostError::DescribeUnreached {
                aggregate: s("player"),
                ext_err_txt: s("connection refused"),
            },
            vec![
                ("aggregate", "player"),
                ("ext_err_txt", "connection refused"),
            ],
        ),
        (
            HostError::ConfigUnreadable {
                path: s("angzarr.yaml"),
                kind: s("NotFound"),
                ext_err_txt: s("not found"),
            },
            vec![
                ("path", "angzarr.yaml"),
                ("kind", "NotFound"),
                ("ext_err_txt", "not found"),
            ],
        ),
        (
            HostError::Store {
                store: s("shop.db"),
                cause: Report::new("angzarr-ports-unavailable"),
            },
            vec![("store", "shop.db"), ("cause", "angzarr-ports-unavailable")],
        ),
        (HostError::RuntimeGone, vec![]),
    ];
    for (error, args) in cases {
        assert!(
            error.code().starts_with("angzarr-embedded-host-"),
            "{error:?}"
        );
        let given = texts(&error);
        let given: Vec<(&str, &str)> = given.iter().map(|(n, v)| (*n, v.as_str())).collect();
        assert_eq!(given, args, "{error:?}");
    }
}
