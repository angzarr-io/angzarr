use super::*;

/// One value of every error of this crate's own.
fn samples() -> Vec<Box<dyn Diagnostic>> {
    let asked = [
        Asked::Place,
        Asked::Socket,
        Asked::Postgres,
        Asked::PostgresParameter,
        Asked::PostgresPlain,
        Asked::Broker,
        Asked::Pattern,
        Asked::Address,
        Asked::Listener,
        Asked::Time,
        Asked::Instant,
        Asked::Count,
        Asked::CountOrNone,
        Asked::Schema,
        Asked::OneSchema,
        Asked::LogLevel,
        Asked::Name,
    ];
    let wrong = asked.map(|asked| Box::new(Wrong::new("X", None, asked)) as Box<dyn Diagnostic>);
    let own = [
        AppError::usage("help"),
        AppError::OperatorsCall { call: "EndStream" },
        AppError::MigrationsPending {
            pending: 2,
            program: "angzarr-coordinator".to_string(),
        },
        AppError::BusNotConnected,
        AppError::NothingInside,
        AppError::migration_stopped(),
        AppError::MigrationDenied {
            login: "me".to_string(),
            database: "shop".to_string(),
            ext_err_txt: "permission denied".to_string(),
        },
        AppError::ProjectorHandlesAll {
            component: "shelf".to_string(),
        },
        AppError::AggregateHandlesNone {
            component: "order".to_string(),
        },
        AppError::IngesterHandlesNone {
            component: "payments".to_string(),
        },
        AppError::NoHandler {
            component: "order".to_string(),
        },
        AppError::NothingGivenUp {
            component: "order".to_string(),
        },
        AppError::bus(&fmt::Error),
        AppError::system(&fmt::Error),
        AppError::NotTold {
            process: 1,
            ext_err_txt: "no such process".to_string(),
        },
    ];
    let own = own.map(|error| Box::new(error) as Box<dyn Diagnostic>);
    wrong.into_iter().chain(own).collect()
}

/// Why: an error without a message would be told to an operator as a code, and a
/// message whose variable no error gives as a hole.
#[test]
fn every_error_has_its_message() {
    let (krate, messages) = EN_US;
    let problems = coded_diagnostic::catalog::check(krate, messages, &samples());
    assert!(problems.is_empty(), "{problems:?}");
}

/// Why: what an operator reads is a sentence that says what to do, of a library's
/// errors too, and never a password.
#[test]
fn an_error_is_told_in_words() {
    let pending = Report::of(&AppError::MigrationsPending {
        pending: 2,
        program: "angzarr-coordinator".to_string(),
    });
    assert!(
        Told(&pending)
            .to_string()
            .contains("angzarr-coordinator migrate")
    );
    let newer = angzarr_embedded::StoreError::NewerThanBuild {
        applied: 9,
        build: 6,
    };
    let newer = Told(&Report::of(&newer)).to_string();
    assert!(
        newer.starts_with("the store was migrated by a newer build"),
        "{newer}"
    );
    let secret = Wrong::new("X", Some("mysql://me:secret@db"), Asked::Postgres);
    assert!(!format!("{secret} {}", Told(&Report::of(&secret))).contains("secret"));
}
