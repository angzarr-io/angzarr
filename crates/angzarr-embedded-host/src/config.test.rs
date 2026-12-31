use angzarr_proto::time::SignedDuration;
use std::collections::BTreeMap;

use coded_diagnostic::Report;

use std::path::Path;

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
        expose: Default::default(),
        streams_at_once: None,
    }
}

/// `language` is a closed set, the languages loaded: the built-in ones and
/// those the application loads before it starts (owner ruling).
/// One outside it is refused with its key path and the languages loaded,
/// in name order; loading it admits it.
#[test]
fn a_language_not_loaded_is_refused_naming_its_component_and_the_loaded_languages() {
    let text = stamped(
        "component:\n  - name: table\n    kind: aggregate\n    language: rust\n  \
         - name: dealer\n    kind: aggregate\n    language: go\n    launch: [./bin/dealer]\n",
    );
    let config = parse(&text, "angzarr.yaml").unwrap();
    assert_eq!(
        languages_known(&Languages::builtin(), &config),
        Err(HostError::UnknownLanguage {
            component: "dealer".to_string(),
            language: "go".to_string(),
            loaded: "python,rust".to_string(),
        })
    );
    let loaded = Languages::builtin().with(Language::child("go"));
    assert_eq!(languages_known(&loaded, &config), Ok(()));
}

/// A component the table cannot place is refused by name, with what it
/// lacks: a launch its language has no default for, or a launch's words.
#[test]
fn a_component_with_no_placement_is_refused_by_name() {
    let go = Languages::builtin().with(Language::child("go"));
    assert_eq!(
        placement(&go, &aggregate("dealer", "go")),
        Err(HostError::NoLaunch {
            aggregate: "dealer".to_string(),
            language: "go".to_string(),
        })
    );
    let mut player = aggregate("player", "python");
    player.launch = Some(Vec::new());
    assert_eq!(
        placement(&Languages::builtin(), &player),
        Err(HostError::EmptyLaunch {
            aggregate: "player".to_string(),
        })
    );
}

/// Only an aggregate is served through the host's listener: a policy, a
/// projector or an upcaster given an `expose` is refused at start, before
/// any child starts, whatever its language. An aggregate's is accepted.
#[test]
fn exposing_anything_but_an_aggregate_is_refused_at_start() {
    for kind in [
        ComponentKindConfig::Policy,
        ComponentKindConfig::Projector,
        ComponentKindConfig::Upcaster,
    ] {
        for expose in [Expose::Loopback, Expose::Ip] {
            let mut component = aggregate("table-player", "rust");
            component.kind = kind;
            component.upcasts = Some("table".to_string());
            component.expose = Some(expose);
            let config = HostConfig {
                components: vec![component],
                ..HostConfig::default()
            };
            assert_eq!(
                crate::Host::start_blocking(config).err(),
                Some(HostError::NotExposable {
                    aggregate: "table-player".to_string(),
                    kind: crate::error::component_kind(kind).to_string(),
                }),
                "{kind:?} exposed {expose:?}"
            );
        }
    }
    let mut table = aggregate("table", "rust");
    table.expose = Some(Expose::Ip);
    let host = crate::Host::start_blocking(HostConfig {
        components: vec![table],
        ..HostConfig::default()
    });
    assert!(host.is_ok(), "{:?}", host.err());
}

/// A config is read through the schema's loader, strictly: one that does
/// not load is refused as invalid, naming the file and, as its cause, the
/// reader's error with the key path where it goes wrong.
mod strict {
    use coded_diagnostic::{Arg, Diagnostic};

    use super::*;

    /// The cause of `text`'s refusal.
    fn refused(text: &str) -> Report {
        match parse(text, "angzarr.yaml") {
            Err(HostError::ConfigInvalid { path, cause }) => {
                assert_eq!(path, "angzarr.yaml");
                cause
            }
            other => panic!("not refused as invalid: {other:?}"),
        }
    }

    /// Decision 14.164 (`health.md` §4): the wedge bound is at least two
    /// lock waits, so a `store.wedged_write_factor` below 2 is refused when
    /// the config is loaded, under the config's invalid key with a coded
    /// cause naming the key and the factor; 2 loads, and the default is 3.
    #[test]
    fn a_wedged_write_factor_below_two_is_refused_at_load() {
        let cause = refused(&stamped("store:\n  wedged_write_factor: 1\n"));
        assert_eq!(
            cause.code(),
            "angzarr-embedded-host-wedged-write-factor-too-small"
        );
        let args = cause.args();
        assert!(
            args.iter()
                .any(|(name, arg)| *name == "factor" && matches!(arg, Arg::Uint(1))),
            "{args:?}"
        );
        let two = parse(
            &stamped("store:\n  wedged_write_factor: 2\n"),
            "angzarr.yaml",
        );
        assert_eq!(two.unwrap().store.wedged_write_factor, 2);
        let default = parse(&stamped(""), "angzarr.yaml").unwrap();
        assert_eq!(default.store.wedged_write_factor, 3);
    }

    /// The race re-run cap counts runs, the first included, and is at
    /// least one (decision 14.84): there is no mode that hands a lost race
    /// back unrun. So `retry.max_race_runs: 0` is refused when the config
    /// is loaded, as the reader refuses any value its type cannot hold: its
    /// problem names the key path, never taken as 1 behind the operator's
    /// back (the owner's ruling); 1 loads, and the default is 10. Guards a
    /// 0 meant as "never run again" silently run once and given up.
    #[test]
    fn a_max_race_runs_of_zero_is_refused_at_its_key() {
        let cause = refused(&stamped("retry:\n  max_race_runs: 0\n"));
        assert_eq!(cause.code(), "angzarr-yaml-load-failed-at");
        assert_eq!(
            problem(&cause).1.as_deref(),
            Some("retry.max_race_runs"),
            "{cause}"
        );
        let one = parse(&stamped("retry:\n  max_race_runs: 1\n"), "angzarr.yaml");
        assert_eq!(one.unwrap().retry.max_race_runs.get(), 1);
        let default = parse(&stamped(""), "angzarr.yaml").unwrap();
        assert_eq!(default.retry.max_race_runs.get(), 10);
    }

    /// The code of `cause`'s problem, and its key path if it has one.
    fn problem(cause: &Report) -> (String, Option<String>) {
        let args = cause.args();
        let Some(Arg::Nested(problem)) = args
            .iter()
            .find(|(name, _)| *name == "problem")
            .map(|(_, arg)| arg)
        else {
            panic!("no problem in {cause}");
        };
        let key_path = problem
            .args()
            .into_iter()
            .find_map(|(name, arg)| match (name, arg) {
                ("key_path", Arg::Str(path)) => Some(path),
                _ => None,
            });
        (problem.code().to_string(), key_path)
    }

    #[test]
    fn a_valid_config_reads() {
        let text =
            stamped("component:\n  - name: player\n    kind: aggregate\n    language: python\n");
        let config = parse(&text, "angzarr.yaml").unwrap();
        assert_eq!(config.components, [aggregate("player", "python")]);
    }

    /// An unknown key, at its path, under the reader's code, naming the
    /// file it was read from.
    #[test]
    fn an_unknown_key_is_refused_at_its_path() {
        let cause = refused(&stamped("store:\n  in_memory: true\n  lanuch: 1\n"));
        assert_eq!(cause.code(), "angzarr-yaml-load-failed-at");
        assert!(cause.to_string().contains("source=angzarr.yaml"), "{cause}");
        assert_eq!(
            problem(&cause),
            (
                "angzarr-yaml-decode-unknown-key".to_string(),
                Some("store.lanuch".to_string())
            )
        );
    }

    /// A newer file is refused with the reader's code; a file with no
    /// stamp reads, through every step.
    #[test]
    fn a_newer_file_is_refused_and_an_unstamped_one_reads() {
        assert_eq!(
            problem(&refused("schema_version: 8\n")).0,
            "angzarr-yaml-too-new"
        );
        assert_eq!(
            parse("store:\n  in_memory: true\n", "angzarr.yaml").map(|c| c.store.in_memory),
            Ok(true)
        );
    }

    /// The old TOML is not YAML this reader takes.
    #[test]
    fn the_old_toml_is_refused() {
        let cause = refused("[[component]]\nname = \"table\"\n");
        assert_eq!(cause.code(), "angzarr-yaml-load-failed-at");
    }
}

/// The config's retry settings are the kernel's: its defaults
/// are the kernel's own, and each key carries over.
#[test]
fn the_retry_settings_are_the_kernels() {
    use angzarr_embedded::OnRetryable;
    assert_eq!(
        on_retryable(&RetryConfig::default()),
        OnRetryable::default()
    );
    assert_eq!(
        on_retryable(&RetryConfig {
            max_retries: 5,
            max_race_runs: std::num::NonZeroU32::new(4).unwrap(),
            initial_backoff_ms: 50,
            multiplier: 3.0,
            max_backoff_ms: 1_000,
            jitter: Fraction::new(0.5).unwrap(),
            ..RetryConfig::default()
        }),
        OnRetryable {
            max_retries: 5,
            max_race_runs: std::num::NonZeroU32::new(4).unwrap(),
            backoff: angzarr_embedded::Backoff {
                initial: SignedDuration::from_millis(50),
                multiplier: 3.0,
                max: SignedDuration::from_millis(1_000),
                jitter: 0.5,
            },
        }
    );
}

/// The config's `store.snapshots` is the kernel's snapshot policy: the
/// kernel's default when it is left out, its `every` for every aggregate, and an aggregate's own
/// in its place.
#[test]
fn the_store_snapshots_setting_is_the_kernels_snapshot_policy() {
    use angzarr_embedded::SnapshotPolicy;
    use std::num::NonZeroU64;
    let n = |events: u64| NonZeroU64::new(events).unwrap();
    assert_eq!(
        snapshot_policy(&SnapshotsConfig::default()),
        SnapshotPolicy::default()
    );
    let config = SnapshotsConfig {
        every: n(4),
        aggregate: BTreeMap::from([
            ("table".to_string(), AggregateSnapshots { every: n(2) }),
            ("seat".to_string(), AggregateSnapshots { every: n(9) }),
        ]),
    };
    assert_eq!(
        snapshot_policy(&config),
        SnapshotPolicy::every(n(4))
            .aggregate("table", n(2))
            .aggregate("seat", n(9))
    );
}

/// Where a child is, and what starts it, is said of the project the config
/// describes: a config read from another directory (a tool's, a service
/// manager's) names the same child. A bare program is `PATH`'s to find.
#[test]
fn a_relative_dir_and_program_are_taken_from_the_configs_folder() {
    let fs = file_system::Rooted::temp().unwrap();
    let mode = os::Mode::DIR;
    let folder = std::path::Path::new("/shop");
    fs.create_dir_all(folder, mode).unwrap();
    let text = stamped(
        "component:\n  \
         - {name: a, kind: aggregate, language: python, dir: children/a}\n  \
         - {name: b, kind: aggregate, language: python, launch: [./b.sh, ./arg], dir: /else}\n  \
         - {name: c, kind: aggregate, language: python, launch: [uv, run]}\n  \
         - {name: d, kind: aggregate, language: python, launch: [/bin/d]}\n",
    );
    let path = folder.join("angzarr.yaml");
    let perms = file_system::Perms::Exact(os::Mode::FILE);
    fs.write_atomic(&path, text.as_bytes(), perms).unwrap();
    let config = read(&fs, &path).unwrap();
    let on_disk = fs.real_path(folder).unwrap();
    let placed = |rest: &str| on_disk.join(rest);
    let dirs: Vec<_> = config.components.iter().map(|c| c.dir.clone()).collect();
    assert_eq!(
        dirs,
        [Some(placed("children/a")), Some("/else".into()), None, None]
    );
    let programs: Vec<_> = (config.components.iter())
        .filter_map(|c| c.launch.as_ref())
        .map(|launch| (std::path::PathBuf::from(&launch[0]), launch.get(1).cloned()))
        .collect();
    assert_eq!(
        programs,
        [
            (placed("./b.sh"), Some("./arg".to_string())),
            ("uv".into(), Some("run".to_string())),
            ("/bin/d".into(), None),
        ]
    );
}

/// One rule for every path in the file (ruling 632): the store's, named or
/// left out, and the sockets' directory count from its folder too, so an
/// application started from another directory finds its events. They are paths
/// of the host's filesystem, which places them itself: placed on the disk
/// here, they would be placed twice.
#[test]
fn a_relative_store_and_socket_dir_are_taken_from_the_configs_folder() {
    let fs = file_system::Rooted::temp().unwrap();
    let folder = std::path::Path::new("/shop");
    fs.create_dir_all(folder, os::Mode::DIR).unwrap();
    let path = folder.join("angzarr.yaml");
    let cases = [
        ("", "/shop/angzarr.db", None),
        (
            "store: {path: data/app.db}\nsupervision: {socket_dir: run}\n",
            "/shop/data/app.db",
            Some("/shop/run"),
        ),
        (
            "store: {path: /data/app.db}\nsupervision: {socket_dir: /run}\n",
            "/data/app.db",
            Some("/run"),
        ),
    ];
    for (body, store, sockets) in cases {
        let perms = file_system::Perms::Exact(os::Mode::FILE);
        fs.write_atomic(&path, stamped(body).as_bytes(), perms)
            .unwrap();
        let config = read(&fs, &path).unwrap();
        assert_eq!(config.store.path, std::path::Path::new(store), "{body}");
        let named = config.supervision.socket_dir.as_deref();
        assert_eq!(named, sockets.map(std::path::Path::new), "{body}");
    }
}

/// The folder is the one the file was named in, for every path alike: each
/// file of a mounted Kubernetes ConfigMap is a link through a dated directory
/// that is replaced, and a store counted from there would be lost with it.
#[test]
fn a_linked_configs_paths_are_taken_from_the_links_folder() {
    let fs = file_system::Rooted::temp().unwrap();
    let (folder, dated) = (Path::new("/shop"), Path::new("/shop/..2026_12_27"));
    fs.create_dir_all(dated, os::Mode::DIR).unwrap();
    let text = stamped(
        "store: {path: app.db}\nsupervision: {socket_dir: run}\ncomponent:\n  \
         - {name: a, kind: aggregate, language: python, dir: a, launch: [./a.sh]}\n",
    );
    let perms = file_system::Perms::Exact(os::Mode::FILE);
    let target = dated.join("angzarr.yaml");
    fs.write_atomic(&target, text.as_bytes(), perms).unwrap();
    let link = folder.join("angzarr.yaml");
    let at = fs.real_path(&link).unwrap();
    std::os::unix::fs::symlink("..2026_12_27/angzarr.yaml", at).unwrap();
    let config = read(&fs, &link).unwrap();
    assert_eq!(config.store.path, folder.join("app.db"));
    assert_eq!(config.supervision.socket_dir, Some(folder.join("run")));
    let on_disk = fs.real_path(folder).unwrap();
    let child = &config.components[0];
    assert_eq!(child.dir, Some(on_disk.join("a")));
    let program = on_disk.join("./a.sh").display().to_string();
    assert_eq!(child.launch, Some(vec![program]));
}

/// A config named by its file name alone is in the filesystem's working
/// directory: its children, which the system starts, are placed there.
#[test]
fn a_config_named_without_a_folder_is_in_the_working_directory() {
    let dir = test_dir::TestDir::new("angzarr-config-bare");
    let fs = file_system::Os::new(os::host(), &dir).unwrap();
    let body = "component:\n  \
                - {name: a, kind: aggregate, language: python, dir: a, launch: [./a.sh]}\n";
    let path = Path::new("angzarr.yaml");
    let perms = file_system::Perms::Exact(os::Mode::FILE);
    fs.write_atomic(path, stamped(body).as_bytes(), perms)
        .unwrap();
    let config = read(&fs, path).unwrap();
    let store = fs.real_path(&config.store.path).unwrap();
    assert_eq!(store, dir.join("angzarr.db"));
    let child = &config.components[0];
    assert_eq!(child.dir, Some(dir.join("a")));
    let program = dir.join("./a.sh").display().to_string();
    assert_eq!(child.launch, Some(vec![program]));
}

/// The spec's message for a config that does not load names its path alone, so
/// the reader's error goes beside it: what a user mends.
#[test]
fn a_config_that_does_not_load_carries_the_readers_error_beside_it() {
    use coded_diagnostic::Diagnostic;
    let refused = parse("schema_version: 7\nbogus: 1\n", "angzarr.yaml").unwrap_err();
    let related = refused.related();
    assert_eq!(related.len(), 1, "{refused}");
    assert!(related[0].to_string().contains("bogus"), "{}", related[0]);
}

/// A config read with variables before it.
mod with_variables {
    use super::*;
    use coded_diagnostic::Diagnostic as _;

    const CHILD: &str = "component:\n  - {name: a, kind: aggregate, language: python}\n";

    /// `file`, if there is one, at /shop/angzarr.yaml, and `variables` before it.
    fn read(
        fs: &file_system::Rooted,
        file: Option<&str>,
        variables: &[(&str, &str)],
    ) -> Result<WithVariables, HostError> {
        let path = Path::new("/shop/angzarr.yaml");
        fs.create_dir_all(Path::new("/shop"), os::Mode::DIR)
            .unwrap();
        if let Some(body) = file {
            let perms = file_system::Perms::Exact(os::Mode::FILE);
            fs.write_atomic(path, body.as_bytes(), perms).unwrap();
        }
        over(fs, Some(path), variables)
    }

    fn over(
        fs: &dyn Fs,
        path: Option<&Path>,
        variables: &[(&str, &str)],
    ) -> Result<WithVariables, HostError> {
        let variables = variables
            .iter()
            .map(|(name, held)| (name.into(), held.into()));
        let here = InProgram::default();
        File::at(fs, path)?.read(fs, &variables.collect(), &here, &Languages::builtin())
    }

    /// Why: an operator who moves a line from the file to a variable must get the same
    /// store and the same child, and removing the file must not move the store: an empty
    /// one would be begun elsewhere.
    #[test]
    fn a_variables_relative_path_counts_from_the_files_folder_with_or_without_the_file() {
        let fs = file_system::Rooted::temp().unwrap();
        let bare = over(&fs, Some(Path::new("/shop/angzarr.yaml")), &[]).unwrap();
        assert_eq!(bare.config.store.path, Path::new("/shop/angzarr.db"));
        let given = [
            ("ANGZARR_STORE_PATH", "data/a.db"),
            ("ANGZARR_COMPONENT_A_DIR", "child"),
        ];
        let read = read(&fs, Some(CHILD), &given).unwrap();
        assert_eq!(read.config.store.path, Path::new("/shop/data/a.db"));
        let on_disk = fs.real_path(Path::new("/shop/child")).unwrap();
        assert_eq!(read.config.components[0].dir, Some(on_disk));
        let variables: Vec<_> = read.origins.variables().collect();
        assert_eq!(variables, ["ANGZARR_COMPONENT_A_DIR", "ANGZARR_STORE_PATH"]);
        assert_eq!(read.strange, [""; 0]);
    }

    /// Why: an application in memory names no file; a variable may still put it on disk.
    #[test]
    fn without_a_path_the_store_is_in_memory_until_a_variable_says_otherwise() {
        let dir = test_dir::TestDir::new("angzarr-config-memory");
        let fs = file_system::Os::new(os::host(), &dir).unwrap();
        assert!(over(&fs, None, &[]).unwrap().config.store.in_memory);
        let given = ("ANGZARR_STORE_IN_MEMORY", "false");
        let store = over(&fs, None, &[given]).unwrap().config.store;
        assert!(!store.in_memory);
        assert_eq!(fs.real_path(&store.path).unwrap(), dir.join("angzarr.db"));
    }

    /// Why: whoever set the variable reads its name, also where the schema takes the value
    /// and the host does not; and a fault of the file is still the file's.
    #[test]
    fn what_is_wrong_is_told_by_the_variable_or_by_the_file() {
        let fs = file_system::Rooted::temp().unwrap();
        let small = "store: {wedged_write_factor: 1}\n";
        let told = |file, given: &[(&str, &str)]| match read(&fs, Some(file), given) {
            Err(HostError::ConfigInvalid { path, cause }) => (path, cause.code().to_string()),
            Err(other) => panic!("{other:?}"),
            Ok(read) => panic!("{:?}", read.config),
        };
        for (variable, held) in [
            ("ANGZARR_RETRY_MAX_RETRIES", "often"),
            ("ANGZARR_STORE_WEDGED_WRITE_FACTOR", "1"),
            ("ANGZARR_COMPONENT_A_LANGUAGE", "cobol"),
        ] {
            let refused = "angzarr-yaml-variable-refused".to_string();
            assert_eq!(
                told(CHILD, &[(variable, held)]),
                (variable.to_string(), refused)
            );
        }
        let file = "/shop/angzarr.yaml".to_string();
        let code = "angzarr-embedded-host-wedged-write-factor-too-small".to_string();
        assert_eq!(told(small, &[]), (file.clone(), code));
        assert_eq!(told("retries: 1\n", &[]).0, file);
        let mended = ("ANGZARR_STORE_WEDGED_WRITE_FACTOR", "4");
        assert!(read(&fs, Some(small), &[mended]).is_ok());
        let cobol = CHILD.replace("python", "cobol");
        assert!(read(&fs, Some(&cobol), &[]).is_ok(), "the host's to refuse");
    }

    /// Why: only an absent file is none. One that is there and cannot be read holds
    /// settings that somebody relies on.
    #[test]
    fn a_file_that_cannot_be_read_is_not_taken_for_none() {
        let fs = file_system::Rooted::temp().unwrap();
        let path = Path::new("/shop/angzarr.yaml");
        fs.create_dir_all(path, os::Mode::DIR).unwrap();
        let refused = over(&fs, Some(path), &[]).err();
        assert!(
            matches!(refused, Some(HostError::ConfigUnreadable { .. })),
            "{refused:?}"
        );
    }
}
