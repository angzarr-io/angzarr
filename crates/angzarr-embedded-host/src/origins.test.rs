use super::*;

use angzarr_embedded::angzarr_ports::{store_error_samples, Arg as PortArg, Cause};
use angzarr_embedded::{KernelError, StoreError};

/// Those of `settings`: of each its key and its variable, and what that held, which
/// nothing here is told.
fn given(settings: &[(&str, &str, &str)]) -> Origins {
    let given = settings.iter().map(|(key, variable, _)| Given {
        key: key.to_string(),
        variable: variable.to_string(),
    });
    Origins {
        given: given.collect(),
        ..Origins::default()
    }
}

/// The variables that `error` is told by, and the cause as a log has it.
fn told(origins: &Origins, error: &HostError) -> Option<(String, String)> {
    match origins.told(error.clone()) {
        HostError::ByVariable { variables, cause } => Some((variables, cause.to_string())),
        same => {
            assert_eq!(&same, error, "as it was");
            None
        }
    }
}

fn player() -> String {
    "player".to_string()
}

/// Why: an operator who set no variable must not be sent to one, nor one who set another
/// component's.
#[test]
fn an_error_that_no_variable_is_about_stays_as_it_is() {
    let error = HostError::EmptyLaunch {
        aggregate: player(),
    };
    for (key, about) in [
        ("component.player.launch", true),
        ("component.player.expose", false),
        ("component.player-two.launch", false),
        ("component.play.launch", false),
        ("store.path", false),
    ] {
        let found = told(&given(&[(key, "V", "x")]), &error);
        assert_eq!(found.is_some(), about, "{key}");
    }
    assert_eq!(told(&Origins::default(), &error), None);
}

/// Why: an operator needs the system's own reason most of all, and a setting as short as
/// `1`, `3` or a component's name is part of many texts that it has nothing to do with.
#[test]
fn a_short_value_leaves_whatever_else_the_error_says_as_it_is() {
    let origins = given(&[
        ("component.player.env.DEBUG", "V_DEBUG", "1"),
        ("component.player.env.LEVEL", "V_LEVEL", "3"),
        ("component.player.env.USER", "V_USER", "player"),
        ("supervision.handshake_timeout_ms", "V_TIMEOUT", "3"),
    ]);
    let spawn = HostError::Spawn {
        aggregate: player(),
        program: "player-1".to_string(),
        kind: "PermissionDenied".to_string(),
        ext_err_txt: "Permission denied (os error 13)".to_string(),
    };
    let (variables, cause) = told(&origins, &spawn).expect("told");
    assert_eq!(variables, "V_DEBUG, V_LEVEL, V_USER");
    assert_eq!(cause, spawn.to_string());

    let exited = HostError::ExitedEarly {
        component: player(),
        status: "3".to_string(),
    };
    let (_, cause) = told(&origins, &exited).expect("told");
    assert_eq!(cause, exited.to_string());

    let not_serving = |timeout_ms| HostError::NotServing {
        component: player(),
        status: "none".to_string(),
        timeout_ms,
        exited: Some(Report::of(&exited)),
    };
    let HostError::ByVariable { cause, .. } = origins.told(not_serving(3)) else {
        panic!("told");
    };
    let shown = HostError::ByVariable {
        variables: String::new(),
        cause,
    };
    let shown = format!("{shown:?}");
    assert!(shown.contains("$V_TIMEOUT"), "the setting's own: {shown}");
    assert!(shown.contains("status 3"), "the child's: {shown}");
}

/// Why: a path or a program may be a secret in the wrong place, and no log may have it.
/// Whichever argument is made of a setting is told by the variable, also in a cause, and
/// also where it was placed or is a part of it, which no comparison would find.
#[test]
fn an_argument_that_is_made_of_a_variables_value_has_the_variables_name() {
    let of = |setting: &str| format!("component.player.{setting}");
    let text = |text: &str| text.to_string();
    let store = |cause: Report| HostError::Store {
        store: text("/s3cret/x.db"),
        cause: Report::new("outer").arg("cause", Arg::nested(&cause)),
    };
    let rows = [
        (
            of("launch"),
            HostError::Spawn {
                aggregate: player(),
                program: text("s3cret"),
                kind: text("NotFound"),
                ext_err_txt: text("No such file"),
            },
            vec!["NotFound", "No such file"],
        ),
        (
            of("language"),
            HostError::NoLaunch {
                aggregate: player(),
                language: text("s3cret"),
            },
            vec!["player"],
        ),
        (
            of("language"),
            HostError::UnknownLanguage {
                component: player(),
                language: text("s3cret"),
                loaded: text("rust"),
            },
            vec!["rust"],
        ),
        (
            of("kind"),
            HostError::NotExposable {
                aggregate: player(),
                kind: text("s3cret"),
            },
            vec!["player"],
        ),
        (
            of("kind"),
            HostError::NotRegistered {
                aggregate: player(),
                kind: text("s3cret"),
            },
            vec!["player"],
        ),
        (
            of("upcasts"),
            HostError::UpcastsUnregistered {
                component: player(),
                aggregate: text("s3cret"),
            },
            vec![],
        ),
        (
            text("supervision.socket_dir"),
            HostError::SocketDirTooLong {
                dir: text("/s3cret"),
                max_bytes: 71,
            },
            vec!["71"],
        ),
        (
            text("store.path"),
            store(Report::new("x").arg("path", "/s3cret").arg("errno", 13_u64)),
            vec!["13"],
        ),
        (
            text("store.path"),
            store(Report::new("x").arg("backup", "/s3cret/x.db.old")),
            vec![],
        ),
    ];
    for (key, error, kept) in rows {
        let (variables, cause) = told(&given(&[(&key, "V", "s3cret")]), &error).expect(&key);
        assert_eq!(variables, "V", "{key}");
        assert!(cause.contains("$V") && !cause.contains("s3cret"), "{cause}");
        for kept in kept {
            assert!(cause.contains(kept), "{kept}: {cause}");
        }
        let other = given(&[
            ("component.player.env.A", "V", "x"),
            ("store.in_memory", "W", "x"),
        ]);
        if let Some((_, cause)) = told(&other, &error) {
            assert_eq!(cause, error.to_string(), "the file gave it");
        }
    }
}

/// Why: another program's text is told word for word, since it is the reason that the
/// operator needs. Only where it names the very path that is hidden beside it does it go,
/// and then the whole of it.
#[test]
fn a_text_from_outside_goes_whole_where_it_names_the_hidden_path_and_stays_whole_else() {
    let origins = given(&[("store.path", "V", "x")]);
    let store = |said: &str| HostError::Store {
        store: "/s3cret/x.db".to_string(),
        cause: Report::new("x")
            .arg("path", "/s3cret/x.db-wal")
            .arg("ext_err_txt", said),
    };
    let (_, cause) = told(&origins, &store("cannot open /s3cret/x.db-wal: 14")).expect("told");
    assert!(
        !cause.contains("s3cret") && !cause.contains("14"),
        "{cause}"
    );
    let (_, cause) = told(&origins, &store("disk full (13)")).expect("told");
    assert!(cause.contains("disk full (13)"), "{cause}");
    // `/` is in every path, and `1` in many a text.
    for program in ["/", "1"] {
        let spawn = HostError::Spawn {
            aggregate: player(),
            program: program.to_string(),
            kind: "Other".to_string(),
            ext_err_txt: "in /etc (os error 13)".to_string(),
        };
        let origins = given(&[("component.player.launch", "V", program)]);
        let (_, cause) = told(&origins, &spawn).expect("told");
        assert!(cause.contains("in /etc (os error 13)"), "{cause}");
    }
}

/// Every text that `error` carries made `text`; none, where it carries none. A variant
/// that is added must say here what it carries.
fn saying(error: StoreError, text: &str) -> Option<StoreError> {
    use StoreError as E;
    let said = || text.to_string();
    let cause = || {
        let args = [
            ("anything", PortArg::Str(said())),
            ("errno", PortArg::Uint(5)),
        ];
        Cause::new("x", args)
    };
    Some(match error {
        E::TooLarge { .. } => E::TooLarge { cause: cause() },
        E::Unavailable { class, .. } => E::Unavailable {
            class,
            cause: cause(),
        },
        E::Damaged { .. } => E::Damaged { cause: cause() },
        E::Lost { .. } => E::Lost { cause: cause() },
        E::BackupUncreatable { .. } => E::BackupUncreatable {
            target: said(),
            cause: cause(),
        },
        E::BackupExists { .. } => E::BackupExists { target: said() },
        E::Unreadable {
            stream, sequence, ..
        } => E::Unreadable {
            stream,
            sequence,
            reason: cause(),
        },
        E::DeadLetterUnreadable { stream, .. } => E::DeadLetterUnreadable {
            stream,
            reason: cause(),
        },
        E::ZeroSetting { .. } => E::ZeroSetting { setting: said() },
        E::MigrationChanged { version, .. } => E::MigrationChanged {
            version,
            name: said(),
        },
        E::PositionMoved {
            stream,
            expected,
            actual,
            ..
        } => E::PositionMoved {
            handler: said(),
            stream,
            expected,
            actual,
        },
        E::ImportDuplicateRow { stream, .. } => E::ImportDuplicateRow {
            stream,
            kind: said(),
            place: said(),
        },
        E::ImportEventMissing {
            stream, sequence, ..
        } => E::ImportEventMissing {
            stream,
            sequence,
            hearer: said(),
        },
        E::Cascade { errors } => {
            let errors = errors.into_iter().filter_map(|one| saying(one, text));
            errors.reduce(StoreError::then)?
        }
        E::Conflict { .. }
        | E::Discontinuous { .. }
        | E::MalformedStream { .. }
        | E::FormatChanged
        | E::MigrationsPending { .. }
        | E::NewerThanBuild { .. }
        | E::MigrationFailed { .. }
        | E::MigrationMissing { .. }
        | E::MigrationUnknown { .. }
        | E::MigrationIrreversible { .. }
        | E::ImportTargetNotEmpty
        | E::ImportSnapshotPastHead { .. }
        | E::ImportPastEnd { .. }
        | E::WireNewerThanBuild { .. }
        | E::WireUnrecognised
        | E::WireUnknownVersion { .. }
        | E::DeleteNotEnabled
        | E::SuspensionNotFound { .. } => return None,
        new => panic!("say here what this carries: {new:?}"),
    })
}

/// Why: whoever adds an error of the store thinks of its reader, and not of a variable that
/// may hold a secret. The path must stay out whichever argument has it, as the store's own
/// name, as that of a copy beside it, or in the midst of a text.
#[test]
fn no_error_of_the_store_shows_the_path_whichever_argument_has_it() {
    let origins = Origins {
        paths: BTreeMap::from([(
            "store.path".to_string(),
            vec![
                "/srv/s3cret/x.db".to_string(),
                "/mnt/s3cret/x.db".to_string(),
            ],
        )]),
        ..given(&[("store.path", "V", "x")])
    };
    let mut carrying = 0;
    for sample in store_error_samples() {
        for text in [
            "/srv/s3cret/x.db",
            "/mnt/s3cret/x.db.pre-3-20261031T000000Z",
            "unable to open: /srv/s3cret/x.db: 14",
        ] {
            let Some(error) = saying(sample.clone(), text) else {
                continue;
            };
            let error = HostError::Store {
                store: "/srv/s3cret/x.db".to_string(),
                cause: Report::of(&KernelError::Store(error)),
            };
            // Not each of them shows all that it carries.
            carrying += usize::from(error.to_string().matches("s3cret").count() > 1);
            let shown = format!("{0:?} {0}", origins.told(error));
            assert!(shown.contains("$V") && !shown.contains("s3cret"), "{shown}");
        }
    }
    assert!(carrying > 30, "{carrying}");
}

/// Why: a path is found as the store and the system name it, not as the variable has it: a
/// name in the folder of the file, which itself may be named from the working directory.
/// Only what is absolute by then is searched for; a program that is looked for by its name
/// is not.
#[test]
fn a_path_is_known_as_it_was_resolved() {
    let folder = test_dir::TestDir::new("angzarr-origins");
    let fs = file_system::Os::new(os::host(), &folder).expect("a working directory");
    let text = "component:\n  - {name: one, kind: aggregate, language: python}\n  \
                - {name: two, kind: aggregate, language: python}\n";
    crate::disk::write(folder.join("angzarr.yaml"), text).expect("the file");
    let given = [
        ("ANGZARR_STORE_PATH", "./x.db"),
        ("ANGZARR_SUPERVISION_SOCKET_DIR", "s"),
        ("ANGZARR_COMPONENT_ONE_DIR", "d"),
        ("ANGZARR_COMPONENT_ONE_LAUNCH", "[./run, a]"),
        ("ANGZARR_COMPONENT_TWO_LAUNCH", "[python, a]"),
        ("ANGZARR_COMPONENT_TWO_EXPOSE", "none"),
    ];
    let given = given.map(|(name, held)| (name.into(), held.into()));
    let file = crate::config::File::at(&fs, Some(Path::new("angzarr.yaml")));
    let read = file.expect("read").read(
        &fs,
        &given.into(),
        &InProgram::default(),
        &crate::Languages::builtin(),
    );
    let paths = read.expect("a config").origins.paths;
    let of = |key: &str| paths.get(key).cloned().unwrap_or_default();
    for (key, path) in [
        ("store.path", "x.db"),
        ("supervision.socket_dir", "s"),
        ("component.one.dir", "d"),
        ("component.one.launch", "run"),
    ] {
        let at = folder.join(path).display().to_string();
        assert!(of(key).contains(&at), "{key}: {:?}", of(key));
        assert!(of(key).iter().all(|path| path.starts_with('/')), "{key}");
    }
    assert_eq!(of("component.two.launch"), [""; 0]);
    assert_eq!(of("component.two.expose"), [""; 0]);
}

/// Why: a store in memory has no path, and its name is no variable's.
#[test]
fn a_store_in_memory_is_not_told_by_a_path() {
    let origins = Origins {
        in_memory: true,
        ..given(&[("store.path", "V", "x"), ("store.in_memory", "W", "true")])
    };
    let error = HostError::Store {
        store: "memory".to_string(),
        cause: Report::new("x"),
    };
    let (variables, cause) = told(&origins, &error).expect("told");
    assert_eq!(variables, "W");
    assert_eq!(cause, error.to_string());
}

/// Why: the registry refuses an upcaster by the name that it upcasts for, not by its entry;
/// and a refusal of something else that has that name is not the upcaster's.
#[test]
fn a_refusal_of_the_registry_is_told_by_the_variable_of_the_upcaster_it_is_about() {
    use angzarr_embedded::Misconfigured as M;
    let table = || "table".to_string();
    let unknown = M::UpcasterUnknownAggregate { aggregate: table() };
    let another = M::UpcasterForAnotherAggregate {
        aggregate: table(),
        upcaster: "wallet".to_string(),
    };
    let twice = M::DuplicateComponent { component: table() };
    for (upcasts, cause, about) in [
        ("table", &unknown, true),
        ("wallet", &unknown, false),
        ("table", &another, true),
        ("wallet", &another, false),
        ("table", &twice, false),
    ] {
        let refused = HostError::Register {
            cause: Report::of(cause),
        };
        let origins = Origins {
            upcasts: BTreeMap::from([("up".to_string(), upcasts.to_string())]),
            ..given(&[("component.up.upcasts", "UPCASTS", upcasts)])
        };
        let told = told(&origins, &refused);
        assert_eq!(told.is_some(), about, "{upcasts}: {told:?}");
        if let Some((_, cause)) = told {
            assert!(
                cause.contains("$UPCASTS") && !cause.contains("table"),
                "{cause}"
            );
        }
    }
}

/// Why: told once, an error passes through every caller that has the same variables.
#[test]
fn an_error_that_is_told_is_not_told_again() {
    let origins = given(&[("store.path", "V", "x.db")]);
    let error = HostError::Store {
        store: "x.db".to_string(),
        cause: Report::new("x"),
    };
    let once = origins.told(error);
    assert_eq!(origins.told(once.clone()), once);
}
