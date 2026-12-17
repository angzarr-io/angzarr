use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::path::PathBuf;

use angzarr_yaml::versioned::LoadProblem;
use coded_diagnostic::Diagnostic;

use super::*;

fn aggregate(name: &str, language: &str) -> ComponentConfig {
    ComponentConfig {
        name: name.to_string(),
        language: language.to_string(),
        kind: ComponentKindConfig::Aggregate,
        upcasts: None,
        launch: None,
        entry: Vec::new(),
        dir: None,
        env: BTreeMap::new(),
        inherit_env: true,
        expose: Expose::None,
        on_handler_failure: None,
        park_bound: None,
    }
}

fn strings(words: &[&str]) -> Vec<String> {
    words.iter().map(|w| w.to_string()).collect()
}

/// `body` stamped at the current version, read.
fn read(body: &str) -> Result<HostConfig, LoadError> {
    HostConfig::from_yaml(&stamped(body), FILE_NAME)
}

/// Why `text` is refused: its problem.
fn refused(text: &str) -> LoadProblem {
    match HostConfig::from_yaml(text, FILE_NAME) {
        Err(error) => {
            assert_eq!(error.kind, KIND);
            assert_eq!(error.source.as_deref(), Some(FILE_NAME));
            error.problem
        }
        Ok(config) => panic!("read, not refused: {config:?}"),
    }
}

/// The code and the key path of `body`'s refusal, stamped at the current
/// version: a decode's, under the loader's.
fn refused_at(body: &str) -> (String, String) {
    match refused(&stamped(body)) {
        LoadProblem::Decode(report) => {
            let key_path = report
                .args()
                .into_iter()
                .find_map(|(name, arg)| match (name, arg) {
                    ("key_path", coded_diagnostic::Arg::Str(path)) => Some(path),
                    _ => None,
                })
                .expect("a decode's refusal names its key path");
            (report.code().to_string(), key_path)
        }
        other => panic!("not a decode's refusal: {other:?}"),
    }
}

/// The file is `angzarr.yaml`, of kind `angzarr-host-config`, stamped
/// `schema_version`, at version 7 (owner rulings, 2026-10-31: one reader,
/// `schema_version` an unsigned integer; 2026-11-01: supervision's health
/// keys, then its reset window; then the store's snapshots; then the handlers' failure setting, decision
/// 14.163, then each event handler's own), reading every older version
/// down to 0, a file with no stamp.
#[test]
fn the_file_is_angzarr_yaml_stamped_schema_version_at_version_7() {
    assert_eq!(FILE_NAME, "angzarr.yaml");
    let loader = loader();
    assert_eq!(loader.kind(), "angzarr-host-config");
    assert_eq!(loader.key(), "schema_version");
    assert_eq!((loader.oldest(), loader.current()), (0, 7));
    assert_eq!(CURRENT, 7);
    assert_eq!(loader.legacy_key(), None);
}

/// The fixture named `name`.
fn fixture(name: &str) -> &'static Fixture<'static> {
    FIXTURES
        .iter()
        .find(|f| f.name == name)
        .unwrap_or_else(|| panic!("no fixture {name}"))
}

/// Every fixture loads to what it must: the current ones to themselves,
/// an older one to its expected current text. There is one of every
/// version the loader reads.
#[test]
fn the_fixtures_load() {
    loader().assert_fixtures(FIXTURES);
    let versions: std::collections::BTreeSet<u32> = FIXTURES
        .iter()
        .map(|f| {
            let doc = angzarr_yaml::parse(f.input).unwrap();
            loader().version_of(&doc).unwrap()
        })
        .collect();
    assert_eq!(versions, [0, 1, 2, 3, 4, 5, 6, 7].into());
}

/// A current file loads, every key read as its comment says.
#[test]
fn a_current_file_loads() {
    let documented = fixture("fixtures/v7-documented.yaml");
    let config = HostConfig::from_yaml(documented.input, documented.name).unwrap();
    let mut table = aggregate("table", "rust");
    table.expose = Expose::Loopback;
    let mut policy = aggregate("policy-table-player", "rust");
    policy.kind = ComponentKindConfig::Policy;
    policy.on_handler_failure = Some(OnFailure::Halt);
    policy.park_bound = NonZeroU32::new(10);
    let mut player = aggregate("player", "python");
    player.entry = strings(&["-m", "player.serve"]);
    player.dir = Some(PathBuf::from("aggregates/player"));
    player.env = BTreeMap::from([("PLAYER_SEATS".to_string(), "6".to_string())]);
    player.inherit_env = false;
    let mut table_player = aggregate("table-player", "python");
    table_player.kind = ComponentKindConfig::Policy;
    table_player.entry = strings(&["-m", "table_player.serve"]);
    let mut upcaster = aggregate("table-upcaster", "python");
    upcaster.kind = ComponentKindConfig::Upcaster;
    upcaster.upcasts = Some("table".to_string());
    upcaster.entry = strings(&["-m", "table_upcaster.serve"]);
    let mut dealer = aggregate("dealer", "go");
    dealer.launch = Some(strings(&["./bin/dealer"]));
    assert_eq!(
        config,
        HostConfig {
            components: vec![table, policy, player, table_player, upcaster, dealer],
            supervision: Supervision {
                handshake_timeout_ms: 10_000,
                health_check_interval_ms: ms(1_000),
                health_check_deadline_ms: ms(500),
                unhealthy_grace_ms: 10_000,
                unhealthy_restart_limit: 5,
                unhealthy_reset_ms: 300_000,
                socket_dir: Some(PathBuf::from("/run/user/1000")),
                start_poll_ms: ms(50),
                initial_backoff_ms: ms(500),
                max_backoff_ms: ms(60_000),
                restart_backoff_multiplier: Multiplier::new(1.5).unwrap(),
                restart_backoff_jitter: Fraction::new(0.1).unwrap(),
                liveness_failure_threshold: NonZeroU32::new(2).unwrap(),
                ..Supervision::default()
            },
            store: StoreConfig {
                snapshots: SnapshotsConfig {
                    every: NonZeroU64::MIN,
                    aggregate: BTreeMap::from([(
                        "table".to_string(),
                        AggregateSnapshots {
                            every: NonZeroU64::new(10).unwrap()
                        }
                    )]),
                },
                wedged_write_factor: 4,
                ..StoreConfig::default()
            },
            handlers: HandlersConfig {
                on_handler_failure: OnFailure::Park,
                park_bound: NonZeroU32::new(100).unwrap(),
            },
            retry: RetryConfig::default(),
        }
    );
}

/// The least a file holds is its stamp: every mapping has its defaults.
#[test]
fn a_file_of_only_its_stamp_is_every_default() {
    let minimal = fixture("fixtures/v7-minimal.yaml");
    assert_eq!(
        HostConfig::from_yaml(minimal.input, minimal.name),
        Ok(HostConfig::default())
    );
    assert_eq!(stamped(""), "schema_version: 7\n");
    assert_eq!(read(""), Ok(HostConfig::default()));
}

/// The defaults: those of the kernel's retry, an event handler's failure
/// parking its stream with a park bound of 100, `angzarr.db` on disk, and the host's supervision times.
#[test]
fn the_defaults_are_the_kernels_and_the_hosts() {
    assert_eq!(
        RetryConfig::default(),
        RetryConfig {
            max_retries: 3,
            max_race_runs: 10,
            initial_backoff_ms: 100,
            multiplier: 2.0,
            max_backoff_ms: 5_000,
            jitter: 0.2,
        }
    );
    assert_eq!(
        HandlersConfig::default(),
        HandlersConfig {
            on_handler_failure: OnFailure::Park,
            park_bound: NonZeroU32::new(100).unwrap(),
        }
    );
    assert_eq!(
        StoreConfig::default(),
        StoreConfig {
            path: PathBuf::from("angzarr.db"),
            in_memory: false,
            snapshots: SnapshotsConfig {
                every: NonZeroU64::MIN,
                aggregate: BTreeMap::new(),
            },
            wedged_write_factor: 3,
        }
    );
    assert_eq!(
        Supervision::default(),
        Supervision {
            handshake_timeout_ms: 30_000,
            initial_backoff_ms: ms(1_000),
            max_backoff_ms: ms(120_000),
            shutdown_grace_ms: 5_000,
            terminate_grace_ms: 2_000,
            call_timeout_ms: 30_000,
            health_check_interval_ms: ms(5_000),
            health_check_deadline_ms: ms(2_000),
            unhealthy_grace_ms: 15_000,
            unhealthy_restart_limit: 3,
            unhealthy_reset_ms: 600_000,
            socket_dir: None,
            start_poll_ms: ms(20),
            restart_backoff_multiplier: Multiplier::new(1.6).unwrap(),
            restart_backoff_jitter: Fraction::new(0.2).unwrap(),
            liveness_failure_threshold: NonZeroU32::new(3).unwrap(),
        }
    );
}

/// The owner's ruling of 2026-12-16 (decision 14.164, C-1202 and C-1205;
/// `health.md` §8): a child is restarted only past its liveness failure
/// threshold, 3 by default, and its restarts wait on gRPC's connection
/// backoff, 1 s first, 1.6 times the last, jittered by a fifth, at most
/// 120 s. Those are only defaults: the host sets every one, the
/// multiplier and the jitter as decimals.
#[test]
fn the_restart_backoff_and_the_failure_threshold_are_the_hosts_to_set() {
    let config = read(
        "supervision:\n  initial_backoff_ms: 250\n  max_backoff_ms: 30000\n  \
         restart_backoff_multiplier: 2.5\n  restart_backoff_jitter: 0.35\n  \
         liveness_failure_threshold: 5\n",
    )
    .unwrap();
    let supervision = config.supervision;
    assert_eq!(supervision.initial_backoff_ms, ms(250));
    assert_eq!(supervision.max_backoff_ms, ms(30_000));
    assert_eq!(supervision.restart_backoff_multiplier.get(), 2.5);
    assert_eq!(supervision.restart_backoff_jitter.get(), 0.35);
    assert_eq!(supervision.liveness_failure_threshold.get(), 5);
    let whole = read("supervision:\n  restart_backoff_multiplier: 2\n").unwrap();
    assert_eq!(whole.supervision.restart_backoff_multiplier.get(), 2.0);
}

/// A multiplier below 1 would shrink each restart's wait towards a hot
/// loop, and one not finite has no wait at all; a jitter is a fraction of
/// the wait, 0 to 1; a failure threshold of 0 would restart a child that
/// never failed. Each is refused at its key, never run.
#[test]
fn a_restart_backoff_or_threshold_out_of_range_is_refused_at_its_key() {
    for (key, value) in [
        ("restart_backoff_multiplier", "0.5"),
        ("restart_backoff_multiplier", ".nan"),
        ("restart_backoff_multiplier", ".inf"),
        ("restart_backoff_jitter", "-0.1"),
        ("restart_backoff_jitter", "1.5"),
        ("restart_backoff_jitter", ".nan"),
        ("liveness_failure_threshold", "0"),
    ] {
        let (_, path) = refused_at(&format!("supervision:\n  {key}: {value}\n"));
        assert!(
            path.starts_with(&format!("supervision.{key}")),
            "{key}: {value} refused at {path}"
        );
    }
    for (key, value) in [
        ("restart_backoff_multiplier", "1"),
        ("restart_backoff_jitter", "0"),
        ("restart_backoff_jitter", "1"),
        ("liveness_failure_threshold", "1"),
    ] {
        let read = read(&format!("supervision:\n  {key}: {value}\n"));
        assert!(read.is_ok(), "{key}: {value} is in range: {read:?}");
    }
}

/// Why (review r4 F7): a supervision value of 0 where 0 has no sense
/// would spin: no wait between failed restarts (`initial_backoff_ms`,
/// `max_backoff_ms`, a `restart_backoff_multiplier` taking the wait to
/// nothing), no pause between checks (`health_check_interval_ms`) or
/// socket tries (`start_poll_ms`), or no time for any check to pass
/// (`health_check_deadline_ms`). Each is refused at its key, as a value
/// outside its range, never run.
#[test]
fn a_supervision_value_that_would_spin_is_refused_at_its_key() {
    for key in [
        "initial_backoff_ms",
        "max_backoff_ms",
        "restart_backoff_multiplier",
        "health_check_interval_ms",
        "health_check_deadline_ms",
        "start_poll_ms",
    ] {
        let (_, path) = refused_at(&format!("supervision:\n  {key}: 0\n"));
        assert!(
            path.starts_with(&format!("supervision.{key}")),
            "{key}: refused at {path}"
        );
        let one = read(&format!("supervision:\n  {key}: 1\n"));
        assert!(one.is_ok(), "{key}: 1 is in range: {one:?}");
    }
}

/// A file written by a newer build is refused, not half-read, with the
/// reader's code.
#[test]
fn a_newer_file_is_refused_with_the_readers_code() {
    let problem = refused("schema_version: 8\ncomponent: []\n");
    assert_eq!(
        problem,
        LoadProblem::TooNew {
            found: 8,
            current: 7
        }
    );
    assert_eq!(problem.code(), "angzarr-yaml-too-new");
}

/// A file with no stamp is the oldest generation, version 0 (the
/// config-versioning rule), which has version 1's shape: it loads through
/// every step, as the same file stamped does, every key it leaves out its
/// default, the supervision's health keys among them. An empty or
/// comment-only file is this case: every default.
#[test]
fn a_file_with_no_stamp_loads_through_every_step() {
    let body = "component:\n  - name: table\n    kind: aggregate\n    language: rust\n";
    let doc = angzarr_yaml::parse(body).unwrap();
    assert_eq!(loader().version_of(&doc), Ok(0));
    let stamped_config = read(body).unwrap();
    assert_eq!(stamped_config.components, [aggregate("table", "rust")]);
    assert_eq!(HostConfig::from_yaml(body, FILE_NAME), Ok(stamped_config));
    for text in ["", "# nothing yet\n"] {
        assert_eq!(
            HostConfig::from_yaml(text, FILE_NAME),
            Ok(HostConfig::default()),
            "{text:?}"
        );
    }
}

/// A stamp that is not an unsigned integer is refused as such.
#[test]
fn a_stamp_that_is_not_an_unsigned_integer_is_refused() {
    for text in [
        "schema_version: one\n",
        "schema_version: -1\n",
        "schema_version: 1.0\n",
    ] {
        assert_eq!(
            refused(text).code(),
            "angzarr-yaml-version-not-an-integer",
            "{text:?}"
        );
    }
}

/// YAML this reader does not take is refused as the reader's own error.
#[test]
fn malformed_yaml_is_refused() {
    assert!(matches!(
        refused("schema_version: 1\ncomponent: [a, b\n"),
        LoadProblem::Yaml(_)
    ));
}

/// A misspelt key is refused at its key path, not ignored: `lanuch` would
/// otherwise run the default launch silently. So is one in a mapping, and
/// one at the root.
#[test]
fn an_unknown_key_is_refused_with_its_key_path() {
    let player = "component:\n  - name: player\n    kind: aggregate\n    language: python\n";
    let unknown = "angzarr-yaml-decode-unknown-key".to_string();
    assert_eq!(
        refused_at(&format!("{player}    lanuch: [x]\n")),
        (unknown.clone(), "component[0].lanuch".to_string())
    );
    assert_eq!(
        refused_at("retry:\n  retries: 5\n"),
        (unknown.clone(), "retry.retries".to_string())
    );
    assert_eq!(
        refused_at("aggregate:\n  - name: x\n"),
        (unknown.clone(), "aggregate".to_string()),
        "the old [[aggregate]] tables are refused, not read as none"
    );
    assert_eq!(
        refused_at("handlers:\n  on_failure: park\n"),
        (unknown, "handlers.on_failure".to_string())
    );
}

/// A component with no `kind` (or `name`, or `language`) is refused at
/// the key it lacks.
#[test]
fn a_missing_required_key_is_refused_at_its_path() {
    let missing = "angzarr-yaml-decode-missing-key".to_string();
    assert_eq!(
        refused_at(
            "component:\n  - name: player\n    kind: aggregate\n    language: python\n  \
             - name: table\n    language: rust\n"
        ),
        (missing.clone(), "component[1].kind".to_string())
    );
    assert_eq!(
        refused_at("component:\n  - kind: aggregate\n    language: rust\n"),
        (missing.clone(), "component[0].name".to_string())
    );
    assert_eq!(
        refused_at("component:\n  - name: table\n    kind: aggregate\n"),
        (missing, "component[0].language".to_string())
    );
}

/// A value of the wrong type is refused at its key.
#[test]
fn a_value_of_the_wrong_type_is_refused_at_its_key() {
    assert_eq!(
        refused_at("supervision:\n  call_timeout_ms: soon\n"),
        (
            "angzarr-yaml-decode-scalar".to_string(),
            "supervision.call_timeout_ms".to_string()
        )
    );
    assert_eq!(
        refused_at("retry:\n  max_retries: -1\n").1,
        "retry.max_retries".to_string()
    );
    assert_eq!(
        refused_at("store:\n  in_memory: yes\n").1,
        "store.in_memory".to_string()
    );
}

/// A component's `kind` names what it is: `aggregate`, `policy`, `projector`
/// or `upcaster`, with no default; anything else is refused at its key.
#[test]
fn a_components_kind_is_aggregate_policy_projector_or_upcaster() {
    let kind = |kind: &str| {
        read(&format!(
            "component:\n  - name: x\n    language: python\n    kind: {kind}\n"
        ))
        .map(|c| c.components[0].kind)
    };
    assert_eq!(kind("aggregate"), Ok(ComponentKindConfig::Aggregate));
    assert_eq!(kind("policy"), Ok(ComponentKindConfig::Policy));
    assert_eq!(kind("projector"), Ok(ComponentKindConfig::Projector));
    assert_eq!(kind("upcaster"), Ok(ComponentKindConfig::Upcaster));
    for bad in ["saga", "Policy"] {
        assert_eq!(
            refused_at(&format!(
                "component:\n  - name: x\n    language: python\n    kind: {bad}\n"
            )),
            (
                "angzarr-yaml-decode-unknown-variant".to_string(),
                "component[0].kind".to_string()
            ),
            "{bad}"
        );
    }
    let names: Vec<_> = [
        ComponentKindConfig::Aggregate,
        ComponentKindConfig::Policy,
        ComponentKindConfig::Projector,
        ComponentKindConfig::Upcaster,
    ]
    .iter()
    .map(|k| k.as_str())
    .collect();
    assert_eq!(names, ["aggregate", "policy", "projector", "upcaster"]);
}

/// A component's `expose`: `none` when left out, `loopback` or `ip` when
/// given; anything else is refused at its key.
#[test]
fn a_components_expose_is_none_by_default_else_loopback_or_ip() {
    let component = "component:\n  - name: x\n    kind: aggregate\n    language: rust\n";
    let expose = |line: &str| read(&format!("{component}{line}")).map(|c| c.components[0].expose);
    assert_eq!(expose(""), Ok(Expose::None));
    assert_eq!(expose("    expose: none\n"), Ok(Expose::None));
    assert_eq!(expose("    expose: loopback\n"), Ok(Expose::Loopback));
    assert_eq!(expose("    expose: ip\n"), Ok(Expose::Ip));
    for bad in ["Loopback", "public", "true"] {
        assert_eq!(
            refused_at(&format!("{component}    expose: {bad}\n")).1,
            "component[0].expose".to_string(),
            "{bad}"
        );
    }
    let names: Vec<_> = [Expose::None, Expose::Loopback, Expose::Ip]
        .iter()
        .map(|e| e.as_str())
        .collect();
    assert_eq!(names, ["none", "loopback", "ip"]);
}

/// An exposure admits every arrival a narrower one does: none, then
/// loopback, then ip.
#[test]
fn exposures_widen_from_none_to_loopback_to_ip() {
    assert!(Expose::None < Expose::Loopback);
    assert!(Expose::Loopback < Expose::Ip);
}

/// `handlers.on_handler_failure` is `skip`, `park` (the default, when the
/// key or the mapping is left out) or `halt`, every event handler's
/// failure setting (decision 14.163); anything else is refused at its key.
#[test]
fn the_handlers_mapping_sets_what_a_handlers_failure_does() {
    let mode = |body: &str| read(body).map(|c| c.handlers.on_handler_failure);
    for (text, want) in [
        ("skip", OnFailure::Skip),
        ("park", OnFailure::Park),
        ("halt", OnFailure::Halt),
    ] {
        let body = format!("handlers:\n  on_handler_failure: {text}\n");
        assert_eq!(mode(&body), Ok(want), "{text}");
    }
    assert_eq!(mode("handlers: {}\n"), Ok(OnFailure::Park));
    assert_eq!(mode(""), Ok(OnFailure::Park));
    for bad in ["sometimes", "Park", "move_past"] {
        assert_eq!(
            refused_at(&format!("handlers:\n  on_handler_failure: {bad}\n")).1,
            "handlers.on_handler_failure".to_string(),
            "{bad}"
        );
    }
}

/// A park bound of 0 would halt a handler at every failure, which is
/// HALT's to say (decision 14.163, C-1164): it is refused when the config
/// is loaded, at its key, so no handler starts under it. One is the least.
#[test]
fn a_park_bound_of_zero_is_refused_at_its_key() {
    let bound = |body: &str| read(body).map(|c| c.handlers.park_bound.get());
    assert_eq!(bound("handlers:\n  park_bound: 1\n"), Ok(1));
    assert_eq!(bound(""), Ok(100));
    assert_eq!(
        refused_at("handlers:\n  park_bound: 0\n").1,
        "handlers.park_bound".to_string()
    );
}

/// The race re-run cap counts runs, the first included, and is at least
/// one (decision 14.84): there is no mode that hands a lost race back
/// unrun. So `max_race_runs: 0` is refused when the config is loaded, at
/// its key, under a code of its own, never taken as 1 behind the
/// operator's back (the owner's ruling). Guards a 0 meant as "never run
/// again" silently run once and given up.
#[test]
fn a_max_race_runs_of_zero_is_refused_at_its_key() {
    let runs = |body: &str| read(body).map(|c| c.retry.max_race_runs);
    assert_eq!(runs("retry:\n  max_race_runs: 1\n"), Ok(1));
    assert_eq!(runs(""), Ok(10));
    assert_eq!(
        refused_at("retry:\n  max_race_runs: 0\n"),
        (
            "angzarr-embedded-host-config-race-runs-zero".to_string(),
            "retry.max_race_runs".to_string()
        )
    );
}

/// Every event handler has its own failure setting (decision 14.163): a
/// `component` entry's `on_handler_failure` and `park_bound`, each unset
/// unless given (the `handlers` mapping's then), a mode outside the
/// closed set and a bound of 0 refused at the entry's key, as C-1164 has
/// it for one handler's. Guards a handler's own setting dropped, or its
/// bound of 0 let through to halt it at every failure.
#[test]
fn a_component_entry_sets_its_handlers_own_failure_setting() {
    let entry = |keys: &str| {
        format!("component:\n  - name: summary\n    kind: projector\n    language: rust\n{keys}")
    };
    let own = |keys: &str| {
        read(&entry(keys)).map(|c| {
            (
                c.components[0].on_handler_failure,
                c.components[0].park_bound,
            )
        })
    };
    assert_eq!(own(""), Ok((None, None)));
    assert_eq!(
        own("    on_handler_failure: halt\n    park_bound: 2\n"),
        Ok((Some(OnFailure::Halt), NonZeroU32::new(2)))
    );
    assert_eq!(
        refused_at(&entry("    park_bound: 0\n")).1,
        "component[0].park_bound".to_string()
    );
    assert_eq!(
        refused_at(&entry("    on_handler_failure: stay\n")).1,
        "component[0].on_handler_failure".to_string()
    );
}

/// A version-6 file loads as version 7 with no handler given its own
/// failure setting: every one follows `handlers`, as a version-6 file's
/// did. Guards the 6-to-7 step inventing a setting.
#[test]
fn a_version_6_file_loads_with_no_handler_given_its_own_setting() {
    let v6 = fixture("fixtures/v6-documented.yaml");
    let old = HostConfig::from_yaml(v6.input, v6.name).unwrap();
    assert!(old
        .components
        .iter()
        .all(|c| c.on_handler_failure.is_none() && c.park_bound.is_none()));
    assert_eq!(old.handlers, HandlersConfig::default());
}

/// A version-5 file's `policy.on_bug` loads as version 6's
/// `handlers.on_handler_failure`: the policy's bug setting became every
/// event handler's failure setting (decision 14.163), `move_past` as
/// `skip` and `stay` as `park`, so a file written before keeps its
/// meaning rather than being refused for a key it could not have known.
#[test]
fn a_version_5_files_policy_bug_setting_loads_as_the_failure_setting() {
    let v5 = |on_bug: &str| {
        let text = format!("schema_version: 5\npolicy:\n  on_bug: {on_bug}\n");
        HostConfig::from_yaml(&text, FILE_NAME).map(|c| c.handlers.on_handler_failure)
    };
    assert_eq!(v5("move_past"), Ok(OnFailure::Skip));
    assert_eq!(v5("stay"), Ok(OnFailure::Park));
    let none = HostConfig::from_yaml("schema_version: 5\n", FILE_NAME);
    assert_eq!(none.map(|c| c.handlers), Ok(HandlersConfig::default()));
}

/// `retry` sets the cap, the backoff and the jitter, each with the
/// kernel's default when left out.
#[test]
fn the_retry_mapping_sets_the_cap_the_backoff_and_the_jitter() {
    let retry = |body: &str| read(body).map(|c| c.retry);
    assert_eq!(
        retry(
            "retry:\n  max_retries: 5\n  max_race_runs: 4\n  initial_backoff_ms: 50\n  \
             multiplier: 3.0\n  max_backoff_ms: 1000\n  jitter: 0.5\n"
        ),
        Ok(RetryConfig {
            max_retries: 5,
            max_race_runs: 4,
            initial_backoff_ms: 50,
            multiplier: 3.0,
            max_backoff_ms: 1_000,
            jitter: 0.5,
        })
    );
    assert_eq!(
        retry("retry:\n  max_retries: 0\n"),
        Ok(RetryConfig {
            max_retries: 0,
            ..RetryConfig::default()
        })
    );
    assert_eq!(retry(""), Ok(RetryConfig::default()));
}

/// `store` names the SQLite file, or none on disk.
#[test]
fn the_store_mapping_names_the_file_or_memory() {
    assert_eq!(
        read("store:\n  in_memory: true\n").map(|c| c.store),
        Ok(StoreConfig {
            path: PathBuf::from("angzarr.db"),
            in_memory: true,
            snapshots: SnapshotsConfig::default(),
            wedged_write_factor: 3,
        })
    );
    assert_eq!(
        read("store:\n  path: data/app.db\n").map(|c| c.store.path),
        Ok(PathBuf::from("data/app.db"))
    );
}

/// A version-1 file loads as version 2: the health keys version 2 adds
/// are left out, so each is its default, and every other key reads as it
/// did.
#[test]
fn a_version_1_file_loads_with_the_health_keys_defaulted() {
    let v1 = fixture("fixtures/v1-documented.yaml");
    let v2 = fixture("fixtures/v2-documented.yaml");
    let old = HostConfig::from_yaml(v1.input, v1.name).unwrap();
    let new = HostConfig::from_yaml(v2.input, v2.name).unwrap();
    assert_eq!(new.supervision.unhealthy_reset_ms, 600_000);
    assert_eq!(
        old.supervision,
        Supervision {
            health_check_interval_ms: ms(5_000),
            health_check_deadline_ms: ms(2_000),
            unhealthy_grace_ms: 15_000,
            unhealthy_restart_limit: 3,
            ..new.supervision.clone()
        }
    );
    assert_eq!(
        (old.components, old.store, old.handlers, old.retry),
        (new.components, new.store, new.handlers, new.retry)
    );
}

/// A version-2 file loads as version 3: the reset window version 3 adds is
/// left out, so it is its default (decision 14.67), and every other key
/// reads as it did.
#[test]
fn a_version_2_file_loads_with_the_reset_window_defaulted() {
    let v2 = fixture("fixtures/v2-documented.yaml");
    let v3 = fixture("fixtures/v3-documented.yaml");
    let old = HostConfig::from_yaml(v2.input, v2.name).unwrap();
    let new = HostConfig::from_yaml(v3.input, v3.name).unwrap();
    assert_eq!(
        old.supervision,
        Supervision {
            unhealthy_reset_ms: 600_000,
            ..new.supervision.clone()
        }
    );
    assert_eq!(
        (old.components, old.store, old.handlers, old.retry),
        (new.components, new.store, new.handlers, new.retry)
    );
    assert_eq!(
        HostConfig::from_yaml("schema_version: 2\n", "v2.yaml")
            .map(|c| c.supervision.unhealthy_reset_ms),
        Ok(600_000)
    );
}

/// `store.snapshots` is the snapshot role's storage policy: a snapshot at
/// every write by default, every N events for every aggregate, or an aggregate's
/// own N; N is at least 1, and a key it does not know is refused.
#[test]
fn the_store_snapshots_mapping_sets_each_aggregates_frequency() {
    assert_eq!(
        read("").map(|c| c.store.snapshots),
        Ok(SnapshotsConfig {
            every: NonZeroU64::MIN,
            aggregate: BTreeMap::new(),
        })
    );
    let config = read(
        "store:\n  snapshots:\n    every: 5\n    aggregate:\n      table:\n        every: 2\n",
    )
    .unwrap();
    assert_eq!(config.store.snapshots.every.get(), 5);
    assert_eq!(
        config
            .store
            .snapshots
            .aggregate
            .get("table")
            .map(|d| d.every.get()),
        Some(2)
    );
    for (body, at) in [
        (
            "store:\n  snapshots:\n    every: 0\n",
            "store.snapshots.every",
        ),
        (
            "store:\n  snapshots:\n    aggregate:\n      table:\n        every: 0\n",
            "store.snapshots.aggregate.table.every",
        ),
        (
            "store:\n  snapshots:\n    aggregate:\n      table: {}\n",
            "store.snapshots.aggregate.table",
        ),
        ("store:\n  snapshots:\n    keep: 2\n", "store.snapshots"),
    ] {
        let (_, path) = refused_at(body);
        assert!(path.starts_with(at), "{body}: refused at {path}, not {at}");
    }
}

/// Whether a component is snapshotted is its proto's declared state
/// (decision 14.170), never the host config's: a component entry naming
/// `scaffold` is refused at it, an unknown key, not read and ignored.
#[test]
fn a_component_entry_has_no_scaffold() {
    let entry = "component:\n  - name: table\n    kind: aggregate\n    language: rust\n";
    assert!(read(entry).is_ok());
    let (_, path) = refused_at(&format!("{entry}    scaffold:\n      snapshots: true\n"));
    assert!(path.starts_with("component[0]"), "{path}");
}

/// A version-3 file loads as version 4: the snapshots version 4 adds are
/// left out, so they are their default, and every other key reads as it
/// did.
#[test]
fn a_version_3_file_loads_with_the_snapshots_defaulted() {
    let v3 = fixture("fixtures/v3-documented.yaml");
    let v4 = fixture("fixtures/v4-documented.yaml");
    let old = HostConfig::from_yaml(v3.input, v3.name).unwrap();
    let new = HostConfig::from_yaml(v4.input, v4.name).unwrap();
    assert_eq!(old.store.snapshots, SnapshotsConfig::default());
    assert_eq!(old.components, new.components);
    assert_eq!(
        (old.supervision, old.handlers, old.retry, old.store.path),
        (new.supervision, new.handlers, new.retry, new.store.path)
    );
}

/// A version-4 file loads as version 5 with its children inheriting the
/// host's environment, as version 4's did, and the start's polling and
/// backoff at their defaults: the step writes no key, and every other key
/// reads as it did.
#[test]
fn a_version_4_file_loads_with_its_children_inheriting_the_hosts_environment() {
    let v4 = fixture("fixtures/v4-documented.yaml");
    let v5 = fixture("fixtures/v5-documented.yaml");
    let old = HostConfig::from_yaml(v4.input, v4.name).unwrap();
    let new = HostConfig::from_yaml(v5.input, v5.name).unwrap();
    assert!(old.components.iter().all(|c| c.inherit_env));
    let mut components = new.components.clone();
    components.iter_mut().for_each(|c| c.inherit_env = true);
    assert_eq!(old.components, components);
    assert_eq!(
        old.supervision,
        Supervision {
            start_poll_ms: ms(20),
            restart_backoff_multiplier: Multiplier::default(),
            ..new.supervision.clone()
        }
    );
    assert_eq!(
        (old.handlers, old.retry, old.store),
        (new.handlers, new.retry, new.store)
    );
}

/// The refusal of a version-4 `body`: the 4-to-5 step's own error.
fn refused_at_step_4(body: &str) -> angzarr_yaml::versioned::MigrationError {
    match refused(&format!("schema_version: 4\n{body}")) {
        LoadProblem::Step { from: 4, error } => *error,
        other => panic!("not the 4-to-5 step's refusal: {other:?}"),
    }
}

/// An aggregate was `domain` before version 5, as a component's `kind`
/// and as `store.snapshots`' key. angzarr is pre-release, so nothing
/// translates the old word (no migration, no alias): a version-4 file
/// still naming it is refused, and the refusal names where it is, the old
/// word and the one to write, so the file's owner knows the edit to make.
/// A generic unknown-key or unknown-variant refusal would say neither.
#[test]
fn a_version_4_file_naming_domain_is_refused_naming_aggregate() {
    use angzarr_yaml::versioned::MigrationError;
    let retired = |at: &str| MigrationError::Retired {
        at: at.to_string(),
        was: "domain".to_string(),
        now: "aggregate".to_string(),
    };
    let kind = "component:\n  - name: player\n    kind: aggregate\n    language: python\n  - name: table\n    kind: domain\n    language: python\n";
    let error = refused_at_step_4(kind);
    assert_eq!(error, retired("component[1].kind"));
    assert_eq!(error.code(), "angzarr-yaml-retired");
    assert_eq!(
        refused_at_step_4("store:\n  snapshots:\n    domain:\n      player:\n        every: 10\n"),
        retired("store.snapshots.domain")
    );
    assert!(
        HostConfig::from_yaml(
            &format!("schema_version: 4\n{}", kind.replace("domain", "aggregate")),
            FILE_NAME
        )
        .is_ok(),
        "the same file saying aggregate loads"
    );
}

/// A component's `inherit_env` is a boolean, true when left out (owner
/// ruling: children inherit the host's environment); a value of another
/// type is refused at its key path.
#[test]
fn a_components_inherit_env_is_true_unless_set() {
    let entry = "component:\n  - name: player\n    kind: aggregate\n    language: python\n";
    assert_eq!(read(entry).map(|c| c.components[0].inherit_env), Ok(true));
    assert_eq!(
        read(&format!("{entry}    inherit_env: false\n")).map(|c| c.components[0].inherit_env),
        Ok(false)
    );
    let (_, path) = refused_at(&format!("{entry}    inherit_env: everything\n"));
    assert!(path.starts_with("component[0].inherit_env"), "{path}");
}
