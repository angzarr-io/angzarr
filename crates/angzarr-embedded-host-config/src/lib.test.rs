use std::collections::BTreeMap;
use std::num::{NonZeroU16, NonZeroU32};
use std::path::PathBuf;

use angzarr_yaml::versioned::LoadProblem;
use coded_diagnostic::Diagnostic;

use super::*;

fn entry(name: &str, entry: ComponentConfig) -> (String, ComponentConfig) {
    (name.to_string(), entry)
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
/// `schema_version`, at version 7, the one version it reads.
#[test]
fn the_file_is_angzarr_yaml_stamped_schema_version_at_version_7() {
    assert_eq!(FILE_NAME, "angzarr.yaml");
    let loader = loader();
    assert_eq!(loader.kind(), "angzarr-host-config");
    assert_eq!(loader.key(), "schema_version");
    assert_eq!((loader.oldest(), loader.current()), (7, 7));
    assert_eq!(CURRENT, 7);
    assert_eq!(loader.legacy_key(), None);
}

/// A current file loads, every key read as its comment says.
#[test]
fn a_current_file_loads() {
    let documented = include_str!("../fixtures/v7-documented.yaml");
    let config = HostConfig::from_yaml(documented, FILE_NAME).unwrap();
    let table = ComponentConfig {
        expose: Some(Expose::Loopback),
        ..ComponentConfig::default()
    };
    let python = |part: &str| strings(&["uv", "run", "--locked", "python", "-m", "player", part]);
    let player = ComponentConfig {
        launch: Some(python("agg-player")),
        dir: Some(PathBuf::from("aggregates/player")),
        env: BTreeMap::from([("PLAYER_SEATS".to_string(), "6".to_string())]),
        inherit_env: Some(false),
        upcaster: Some(Launch {
            command: python("agg-player-upcaster"),
            dir: Some(PathBuf::from("aggregates/player")),
            env: BTreeMap::new(),
            inherit_env: true,
        }),
        ..ComponentConfig::default()
    };
    let policy = ComponentConfig {
        streams_at_once: NonZeroU16::new(20),
        handle_from: Some("2027-01-01T00:00:00Z".parse().unwrap()),
        ..ComponentConfig::default()
    };
    let dealer = ComponentConfig {
        launch: Some(strings(&["./bin/dealer"])),
        ..ComponentConfig::default()
    };
    assert_eq!(
        config,
        HostConfig {
            listen: Some("127.0.0.1:50051".parse().unwrap()),
            management_listen: Some("[::1]:50052".parse().unwrap()),
            components: vec![
                entry("agg-table", table),
                entry("policy-table-player", ComponentConfig::default()),
                entry("agg-player", player),
                entry("policy-table-dealer", policy),
                entry("agg-dealer", dealer),
            ],
            supervision: Supervision {
                handshake_timeout_ms: ms::<10_000>(),
                health_check_interval_ms: ms::<1_000>(),
                health_check_deadline_ms: ms::<500>(),
                unhealthy_grace_ms: 10_000,
                unhealthy_restart_limit: 5,
                unhealthy_reset_ms: 300_000,
                socket_dir: Some(PathBuf::from("/run/user/1000")),
                start_poll_ms: ms::<50>(),
                initial_backoff_ms: ms::<500>(),
                max_backoff_ms: ms::<60_000>(),
                restart_backoff_multiplier: Multiplier::new(1.5).unwrap(),
                restart_backoff_jitter: Fraction::new(0.1).unwrap(),
                liveness_failure_threshold: NonZeroU32::new(2).unwrap(),
                ..Supervision::default()
            },
            store: StoreConfig {
                snapshots: SnapshotsConfig {
                    every: NonZeroU64::new(50).unwrap(),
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
            retry: RetryConfig::default(),
        }
    );
}

/// The least a file holds is its stamp: every mapping has its defaults.
#[test]
fn a_file_of_only_its_stamp_is_every_default() {
    let minimal = include_str!("../fixtures/v7-minimal.yaml");
    assert_eq!(
        HostConfig::from_yaml(minimal, FILE_NAME),
        Ok(HostConfig::default())
    );
    assert_eq!(stamped(""), "schema_version: 7\n");
    assert_eq!(read(""), Ok(HostConfig::default()));
}

/// The defaults: those of the kernel's retry, `angzarr.db` on disk, and the host's supervision times.
#[test]
fn the_defaults_are_the_kernels_and_the_hosts() {
    assert_eq!(
        RetryConfig::default(),
        RetryConfig {
            max_retries: 2,
            max_race_runs: NonZeroU32::new(10).unwrap(),
            initial_backoff_ms: 100,
            multiplier: 2.0,
            max_backoff_ms: 5_000,
            jitter: Fraction::default(),
            suspend_after: NonZeroU32::new(128).unwrap(),
            dead_letter_after_crashes: 16,
        }
    );
    assert_eq!(
        StoreConfig::default(),
        StoreConfig {
            path: PathBuf::from("angzarr.db"),
            in_memory: false,
            snapshots: SnapshotsConfig {
                every: NonZeroU64::new(100).unwrap(),
                aggregate: BTreeMap::new(),
            },
            wedged_write_factor: 3,
        }
    );
    assert_eq!(
        Supervision::default(),
        Supervision {
            handshake_timeout_ms: ms::<30_000>(),
            initial_backoff_ms: ms::<1_000>(),
            max_backoff_ms: ms::<120_000>(),
            shutdown_grace_ms: 5_000,
            terminate_grace_ms: 2_000,
            call_timeout_ms: ms::<30_000>(),
            health_check_interval_ms: ms::<5_000>(),
            health_check_deadline_ms: ms::<2_000>(),
            unhealthy_grace_ms: 15_000,
            unhealthy_restart_limit: 3,
            unhealthy_reset_ms: 600_000,
            socket_dir: None,
            start_poll_ms: ms::<20>(),
            restart_backoff_multiplier: Multiplier::new(1.6).unwrap(),
            restart_backoff_jitter: Fraction::new(0.2).unwrap(),
            liveness_failure_threshold: NonZeroU32::new(3).unwrap(),
        }
    );
}

/// The owner's ruling (decision 14.164, C-1202 and C-1205;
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
    assert_eq!(supervision.initial_backoff_ms, ms::<250>());
    assert_eq!(supervision.max_backoff_ms, ms::<30_000>());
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
    let problem = refused("schema_version: 8\ncomponents: {}\n");
    assert_eq!(
        problem,
        LoadProblem::TooNew {
            found: 8,
            current: 7
        }
    );
    assert_eq!(problem.code(), "angzarr-yaml-too-new");
}

/// A file of an older version is refused, naming its version and the one
/// this build reads, and nothing of it is read: guards an old key taken for
/// another meaning, or left out without a word.
#[test]
fn an_older_file_is_refused_naming_the_version_it_has() {
    for found in 0..CURRENT {
        let problem = refused(&format!("schema_version: {found}\ncomponents: {{}}\n"));
        assert_eq!(problem, LoadProblem::TooOld { found, oldest: 7 });
        assert_eq!(problem.code(), "angzarr-yaml-too-old");
    }
}

/// A file with no stamp is read as the current version, an empty or
/// comment-only one as every default.
#[test]
fn a_file_with_no_stamp_is_read_as_the_current_version() {
    let body = "components:\n  agg-table: {}\n";
    let stamped_config = read(body).unwrap();
    let table = entry("agg-table", ComponentConfig::default());
    assert_eq!(stamped_config.components, [table]);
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
        refused("schema_version: 7\ncomponents: [a, b\n"),
        LoadProblem::Yaml(_)
    ));
}

/// A misspelt key is refused at its key path, not ignored: with `lanuch` the component
/// would otherwise be looked for inside the program. So is one in a mapping, and
/// one at the root.
#[test]
fn an_unknown_key_is_refused_with_its_key_path() {
    let unknown = "angzarr-yaml-decode-unknown-key".to_string();
    assert_eq!(
        refused_at("components:\n  agg-player:\n    lanuch: [x]\n"),
        (unknown.clone(), "components.agg-player.lanuch".to_string())
    );
    assert_eq!(
        refused_at("retry:\n  retries: 5\n"),
        (unknown.clone(), "retry.retries".to_string())
    );
    assert_eq!(
        refused_at("component:\n  - name: x\n"),
        (unknown, "component".to_string()),
        "a list of components is refused, not read as none"
    );
}

/// Why: an upcaster is always a program of its own, so an entry that does not say how it is
/// launched is one that nothing can start, and is found with every other empty `launch`,
/// whoever set the rest of it.
#[test]
fn an_upcaster_without_a_launch_is_a_program_of_no_command() {
    let config = read("components:\n  agg-player:\n    upcaster: {dir: x}\n").unwrap();
    let [upcaster] = &config.programs()[..] else {
        panic!("one program: {config:?}");
    };
    assert_eq!(upcaster.name, "agg-player-upcaster");
    assert_eq!(upcaster.launch.command, [""; 0]);
}

/// Why: `upcaster:` with nothing after it is somebody who has not finished, or a list below
/// it that is indented wrongly. Read as none, it would leave old events without what brings
/// them to their present form, and `launch:` would have the component looked for in the
/// program, in silence.
#[test]
fn a_key_with_nothing_after_it_is_refused_by_its_name() {
    for key in [
        "launch",
        "dir",
        "upcaster",
        "expose",
        "streams_at_once",
        "handle_from",
    ] {
        let body = format!("components:\n  agg-player:\n    {key}:\n");
        let (_, path) = refused_at(&body);
        assert_eq!(path, format!("components.agg-player.{key}"));
    }
    for key in ["launch", "dir", "env", "inherit_env"] {
        let body = format!("components: {{agg-player: {{upcaster: {{{key}: }}}}}}\n");
        let (_, path) = refused_at(&body);
        assert_eq!(path, format!("components.agg-player.upcaster.{key}"));
    }
}

/// Why: `dir`, `env` and `inherit_env` say how a program is started, so beside no `launch`
/// they do nothing: whoever wrote them has forgotten it, or means the upcaster's.
#[test]
fn what_goes_with_a_launch_is_found_where_there_is_none() {
    for (says, key) in [
        ("dir: x", Some("dir")),
        ("env: {A: b}", Some("env")),
        ("inherit_env: true", Some("inherit_env")),
        ("inherit_env: false", Some("inherit_env")),
        ("dir: x, launch: [p]", None),
        ("upcaster: {launch: [p], dir: x}", None),
        ("expose: ip", None),
    ] {
        let config = read(&format!("components:\n  a: {{}}\n  b: {{{says}}}\n")).unwrap();
        assert_eq!(
            config.without_launch().next(),
            key.map(|key| ("b", key)),
            "{says}"
        );
    }
}

/// Why: a source's policies run in the order that they are listed in, so an entry must not
/// be moved by its name.
#[test]
fn the_components_keep_the_files_order() {
    let config = read("components: {b: {}, c: {}, a: {}}\n").unwrap();
    let names: Vec<_> = config.components.iter().map(|(name, _)| &**name).collect();
    assert_eq!(names, ["b", "c", "a"]);
}

/// Why: whoever reads a log, or probes a part, knows an upcaster by its component's name
/// alone, and it is launched as its own entry says, not as its component's.
#[test]
fn every_program_of_its_own_is_launched_under_its_name() {
    let config = read(
        "components:\n  agg-a: {}\n  agg-b:\n    launch: [b, x]\n    dir: d\n    \
         upcaster: {launch: [u], inherit_env: false}\n  agg-c: {upcaster: {launch: [v]}}\n",
    )
    .unwrap();
    let launch = |command: &[&str], dir: Option<&str>, inherit_env| Launch {
        command: strings(command),
        dir: dir.map(PathBuf::from),
        env: BTreeMap::new(),
        inherit_env,
    };
    let launched = |name: &str, upcasts: Option<&str>, launch| Program {
        name: name.to_string(),
        upcasts: upcasts.map(str::to_string),
        launch,
    };
    assert_eq!(
        config.programs(),
        [
            launched("agg-b", None, launch(&["b", "x"], Some("d"), true)),
            launched("agg-b-upcaster", Some("agg-b"), launch(&["u"], None, false)),
            launched("agg-c-upcaster", Some("agg-c"), launch(&["v"], None, true)),
        ]
    );
    assert_eq!(config.component("agg-c"), Some(&config.components[2].1));
    assert_eq!(config.component("agg-c-upcaster"), None);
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

/// Why (ruling 538): a limit of zero gives every call, or every child as it starts,
/// up almost at once, so it can only be a mistake: refused at its key.
#[test]
fn a_limit_of_zero_is_refused_at_its_key() {
    for limit in ["call_timeout_ms", "handshake_timeout_ms"] {
        let key = format!("supervision.{limit}");
        assert_eq!(refused_at(&format!("supervision:\n  {limit}: 0\n")).1, key);
    }
}

/// A component's `expose`: unsaid when left out, `none`, `loopback` or `ip` when
/// given; anything else is refused at its key.
#[test]
fn a_components_expose_is_unsaid_or_none_loopback_or_ip() {
    let component = "components:\n  x:\n    inherit_env: true\n";
    let expose = |line: &str| read(&format!("{component}{line}")).map(|c| c.components[0].1.expose);
    assert_eq!(expose(""), Ok(None));
    assert_eq!(expose("    expose: none\n"), Ok(Some(Expose::None)));
    assert_eq!(expose("    expose: loopback\n"), Ok(Some(Expose::Loopback)));
    assert_eq!(expose("    expose: ip\n"), Ok(Some(Expose::Ip)));
    for bad in ["Loopback", "public", "true"] {
        assert_eq!(
            refused_at(&format!("{component}    expose: {bad}\n")).1,
            "components.x.expose".to_string(),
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

/// `retry` sets the cap, the backoff, the jitter and how many stopped streams
/// suspend a handler, each with the kernel's default when left out; a handler
/// suspended at none would never run.
#[test]
fn the_retry_mapping_sets_the_cap_the_backoff_and_the_jitter() {
    let retry = |body: &str| read(body).map(|c| c.retry);
    assert_eq!(
        retry(
            "retry:\n  max_retries: 5\n  max_race_runs: 4\n  initial_backoff_ms: 50\n  \
             multiplier: 3.0\n  max_backoff_ms: 1000\n  jitter: 0.5\n  suspend_after: 3\n  \
             dead_letter_after_crashes: 0\n"
        ),
        Ok(RetryConfig {
            max_retries: 5,
            max_race_runs: NonZeroU32::new(4).unwrap(),
            initial_backoff_ms: 50,
            multiplier: 3.0,
            max_backoff_ms: 1_000,
            jitter: Fraction::new(0.5).unwrap(),
            suspend_after: NonZeroU32::new(3).unwrap(),
            dead_letter_after_crashes: 0,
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
    let (_, none) = refused_at("retry:\n  suspend_after: 0\n");
    assert!(none.starts_with("retry.suspend_after"), "{none}");
    for wrong in ["-1", "many", "1.5"] {
        let (_, told) = refused_at(&format!("retry:\n  dead_letter_after_crashes: {wrong}\n"));
        assert!(
            told.starts_with("retry.dead_letter_after_crashes"),
            "{told}"
        );
    }
}

/// Why (BUS-FEED-008): a handler that worked on no stream would stand still without a
/// word, and one that is to work on more than any program can would take the program down
/// as it starts. The file is refused where it says that.
#[test]
fn a_number_of_streams_at_once_that_cannot_be_is_refused_at_its_key() {
    for wrong in ["0", "many", "18446744073709551615"] {
        let body = format!("components: {{a: {{streams_at_once: {wrong}}}}}\n");
        let (_, at) = refused_at(&body);
        assert!(at.starts_with("components.a.streams_at_once"), "{at}");
    }
}

/// Why: a start time without its zone is another instant on each machine, and one that is
/// read as none would hand a new reactor the whole history. Its author is told what is
/// taken, where he wrote it.
#[test]
fn a_start_time_that_is_no_instant_is_refused_at_its_key() {
    for wrong in ["2027-01-01T00:00:00", "2027-01-01", "soon", "7"] {
        let body = format!("components: {{a: {{handle_from: {wrong}}}}}\n");
        let (_, at) = refused_at(&body);
        assert_eq!(at, "components.a.handle_from");
        let told = read(&body).unwrap_err().to_string();
        assert!(told.contains("date-and-time"), "{told}");
    }
    for zoned in ["2027-01-01T01:00:00+01:00", "'2027-01-01T00:00:00Z'"] {
        let config = read(&format!("components: {{a: {{handle_from: {zoned}}}}}\n")).unwrap();
        let from = config.components[0].1.handle_from;
        assert_eq!(from, Some("2027-01-01T00:00:00Z".parse().unwrap()));
    }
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

/// `store.snapshots` is the snapshot role's storage policy: a snapshot at
/// every 100 events by default, every N events for every aggregate, or an aggregate's
/// own N; N is at least 1, and a key it does not know is refused.
#[test]
fn the_store_snapshots_mapping_sets_each_aggregates_frequency() {
    assert_eq!(
        read("").map(|c| c.store.snapshots),
        Ok(SnapshotsConfig {
            every: NonZeroU64::new(100).unwrap(),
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
    let entry = "components:\n  table:\n    inherit_env: true\n";
    assert!(read(entry).is_ok());
    let (_, path) = refused_at(&format!("{entry}    scaffold:\n      snapshots: true\n"));
    assert!(path.starts_with("components.table"), "{path}");
}

/// A component's `inherit_env` is a boolean, true when left out (owner
/// ruling: children inherit the host's environment); a value of another
/// type is refused at its key path.
#[test]
fn a_components_inherit_env_is_true_unless_set() {
    let entry = "components:\n  player:\n    launch: [p]\n";
    assert_eq!(
        read(entry).map(|c| c.programs()[0].launch.inherit_env),
        Ok(true)
    );
    assert_eq!(
        read(&format!("{entry}    inherit_env: false\n"))
            .map(|c| c.programs()[0].launch.inherit_env),
        Ok(false)
    );
    let (_, path) = refused_at(&format!("{entry}    inherit_env: everything\n"));
    assert!(path.starts_with("components.player.inherit_env"), "{path}");
}

/// Why: a jitter outside 0 to 1 is a slip (a percentage, say), and one that ran as the
/// nearest that it could mean would hide it. It is refused at its key, which tells the
/// range.
#[test]
fn a_retry_jitter_outside_its_range_is_refused_and_told_the_range() {
    for jitter in ["77.5", "-0.1", ".nan"] {
        let body = format!("retry:\n  jitter: {jitter}\n");
        let refused = read(&body).expect_err(jitter).to_string();
        for part in ["retry.jitter", "number-from-0-to-1"] {
            assert!(refused.contains(part), "{jitter}: {refused}");
        }
    }
    let whole = read("retry:\n  jitter: 1\n").unwrap();
    assert_eq!(whole.retry.jitter.get(), 1.0);
}

/// Why: a port is a hole in the application's wall, so none is there unless its owner says
/// so; and an address that is none is told where it stands, not found by a client who
/// reaches nothing.
#[test]
fn a_port_is_opened_only_where_an_address_is_said() {
    let quiet = HostConfig::from_yaml("", FILE_NAME).unwrap();
    assert_eq!((quiet.listen, quiet.management_listen), (None, None));
    for key in ["listen", "management_listen"] {
        for no_address in ["50051", "localhost:50051", "127.0.0.1"] {
            let (refused, path) = refused_at(&format!("{key}: \"{no_address}\"\n"));
            assert_eq!(path, key);
            assert_eq!(refused, "angzarr-yaml-decode-scalar");
        }
    }
}
