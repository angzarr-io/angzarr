//! The crate's errors: a code and args, never English, classed by the
//! server's SQLSTATE, and each with a message in the en-US catalog.

use angzarr_ports::coded_diagnostic::{code, Diagnostic};
use angzarr_ports::{Arg, StoreError, Unavailability};
use coded_diagnostic::catalog;

use super::{
    bad_root, causes, class, errors, migrations_pending, unavailable, Class, Driven, PgError,
};

/// An error's `Display` is its code, then its args, never English
/// (decision 14.37); the server's text travels verbatim as `ext_err_txt`.
#[test]
fn an_error_displays_its_code_and_args_never_english() {
    let failed = PgError::Unavailable {
        sqlstate: Some("40P01".to_string()),
        detail: "deadlock detected".to_string(),
    };
    assert_eq!(
        failed.to_string(),
        concat!(
            code!("unavailable"),
            " sqlstate=40P01 ext_err_txt=\"deadlock detected\""
        )
    );
    let driver = PgError::Unavailable {
        sqlstate: None,
        detail: "pool timed out".to_string(),
    };
    assert_eq!(
        driver.to_string(),
        concat!(code!("driver-failed"), " ext_err_txt=\"pool timed out\"")
    );
}

/// Every error the crate gives has a code of its own, each once, so an
/// operator's catalog tells them apart.
#[test]
fn every_cause_has_this_crates_code_once() {
    let codes: Vec<&str> = causes().iter().map(|c| c.code).collect();
    assert_eq!(
        codes,
        [
            code!("unavailable"),
            code!("driver-failed"),
            code!("undecodable"),
            code!("bad-root"),
            code!("bad-dead-letter-place"),
            code!("bad-replay-outcome"),
        ]
    );
}

/// The en-US catalog holds a message for every code, with exactly its
/// args: an error added without one, or with an arg the message does not
/// name, fails here.
#[test]
fn the_catalog_has_a_message_for_every_error_with_its_args() {
    let samples: Vec<Box<dyn Diagnostic>> = errors()
        .into_iter()
        .map(|error| Box::new(error) as Box<dyn Diagnostic>)
        .collect();
    let (krate, ftl) = crate::EN_US;
    assert_eq!(catalog::check(krate, ftl, &samples), Vec::new());
}

/// The class of a failure is read from the server's SQLSTATE (decision
/// 14.164): contention and a lost connection pass, so the call is
/// retried; the medium refusing is unwritable; corruption is damage.
#[test]
fn a_failure_is_classed_by_the_servers_sqlstate() {
    for (sqlstate, expected) in [
        ("40P01", Class::Transient),
        ("40001", Class::Transient),
        ("55P03", Class::Transient),
        ("57014", Class::Transient),
        ("08006", Class::Transient),
        ("23505", Class::Transient),
        ("53100", Class::Unwritable),
        ("25006", Class::Unwritable),
        ("58030", Class::Unwritable),
        ("XX001", Class::Damaged),
        ("XX002", Class::Damaged),
    ] {
        assert_eq!(class(sqlstate), expected, "SQLSTATE {sqlstate}");
    }
}

/// A server's error, as the port's: in its class, its cause carrying the
/// SQLSTATE and the text.
struct Server(&'static str, &'static str);

impl std::fmt::Display for Server {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.1)
    }
}

impl Driven for Server {
    fn sqlstate(&self) -> Option<String> {
        Some(self.0.to_string())
    }
}

#[test]
fn a_failure_reaches_the_ports_in_its_class_with_the_sqlstate_and_text() {
    let StoreError::Unavailable { class, cause } = unavailable(Server("40P01", "deadlock")) else {
        panic!("a deadlock is unavailable");
    };
    assert_eq!(class, Unavailability::Transient);
    assert_eq!(cause.code, code!("unavailable"));
    assert_eq!(
        cause.args,
        [
            ("sqlstate", Arg::Str("40P01".to_string())),
            ("ext_err_txt", Arg::Str("deadlock".to_string())),
        ]
    );
    assert!(matches!(
        unavailable(Server("53100", "disk full")),
        StoreError::Unavailable {
            class: Unavailability::Unwritable,
            ..
        }
    ));
    assert!(matches!(
        unavailable(Server("XX001", "corrupt")),
        StoreError::Damaged { .. }
    ));
    let StoreError::Unavailable { class, cause } = unavailable(sqlx::Error::PoolTimedOut) else {
        panic!("a pool timing out is unavailable");
    };
    assert_eq!(class, Unavailability::Transient, "no SQLSTATE: transient");
    assert_eq!(cause.code, code!("driver-failed"));
}

/// A stored root of the wrong length is damage naming its length.
#[test]
fn a_root_of_the_wrong_length_is_damage_naming_its_length() {
    let StoreError::Damaged { cause } = bad_root(3) else {
        panic!("damage");
    };
    assert_eq!(cause.code, code!("bad-root"));
    assert_eq!(cause.args, [("length", Arg::Uint(3))]);
}

/// A database opened with migrations pending is refused (Postgres never
/// migrates on open: the owner, 2026-12-16) with the ports' own variant,
/// naming how many are pending.
#[test]
fn migrations_pending_is_refused_naming_how_many() {
    assert_eq!(
        migrations_pending(0, 1),
        StoreError::MigrationsPending { pending: 1 }
    );
}
