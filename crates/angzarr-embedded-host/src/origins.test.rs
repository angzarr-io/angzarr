use super::*;

fn given(settings: &[(&str, &str, &str)]) -> Origins {
    let given = settings.iter().map(|(key, variable, held)| Given {
        key: key.to_string(),
        variable: variable.to_string(),
        held: vec![held.to_string()],
    });
    Origins {
        given: given.collect(),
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

/// Why: a value reaches an error as text, within another text, as a number, in a cause of
/// a cause, or beside it; from none of them may it reach a log.
#[test]
fn what_a_variable_held_is_shown_nowhere_in_the_error() {
    let origins = given(&[
        ("component.player.launch", "LAUNCH", "s3cret"),
        ("supervision.handshake_timeout_ms", "TIMEOUT", "73519"),
        ("supervision.call_timeout_ms", "CALL", "8"),
    ]);
    let exited = HostError::ExitedEarly {
        component: player(),
        status: "3".to_string(),
    };
    let beside = Report::of(&exited).arg("said", "a s3cret, twice s3cret");
    let not_serving = HostError::NotServing {
        component: player(),
        status: "none".to_string(),
        timeout_ms: 73519,
        exited: Some(beside),
    };
    let (variables, _) = told(&origins, &not_serving).expect("told");
    assert_eq!(variables, "LAUNCH, TIMEOUT");
    let shown = format!("{0:?} {0}", origins.told(not_serving));
    assert!(shown.contains("$TIMEOUT"), "{shown}");
    assert!(shown.contains("status 3"), "the rest is told: {shown}");
    assert!(
        !shown.contains("s3cret") && !shown.contains("73519"),
        "{shown}"
    );

    let cause = Report::new("x").arg("cause", Arg::nested(&Report::new("y").arg("at", "s3cret")));
    let cause = cause.arg("all", Arg::list(&[Report::new("z").arg("n", 8_u64)]));
    let describe = HostError::Describe {
        aggregate: player(),
        grpc_code: 13,
        cause,
    };
    let (_, cause) = told(&origins, &describe).expect("told");
    assert!(
        cause.contains("$LAUNCH") && cause.contains("$CALL"),
        "{cause}"
    );
    assert!(cause.contains("13") && !cause.contains("s3cret"), "{cause}");
}

/// Why: a path is shown where it was placed, or the folder of it alone.
#[test]
fn a_part_of_a_path_that_a_variable_held_is_hidden_too() {
    assert!(shows("/a/b.db-wal", "/a/b.db"));
    assert!(shows("/a", "/a/b.db"));
    assert!(!shows("/", "/a/b.db"), "of every path");
    assert!(!shows("a", "/a/b.db"), "a word");
    assert!(!shows("anything", ""));
}

/// Why: the registry refuses an upcaster by the aggregate that it named, not by its entry.
#[test]
fn a_refusal_of_the_registry_is_told_by_the_variable_whose_value_it_shows() {
    let cause = angzarr_embedded::Misconfigured::UpcasterUnknownAggregate {
        aggregate: "tabel".to_string(),
    };
    let refused = HostError::Register {
        cause: Report::of(&cause),
    };
    for (held, about) in [("tabel", true), ("table", false)] {
        let origins = given(&[("component.up.upcasts", "UPCASTS", held)]);
        assert_eq!(told(&origins, &refused).is_some(), about, "{held}");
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
