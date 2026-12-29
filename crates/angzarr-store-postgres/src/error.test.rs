//! The crate's errors: a code and args, never English, classed by the
//! server's SQLSTATE, and each with a message in the en-US catalog.

use angzarr_ports::coded_diagnostic::{code, Diagnostic};
use angzarr_ports::{Arg, StoreError, Unavailability};
use coded_diagnostic::catalog;

use super::{
    bad_column, bad_identity, bad_root, causes, class, errors, unavailable, unconnected, Class,
    Driven, PgError,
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
        detail: "broken pipe".to_string(),
    };
    assert_eq!(
        driver.to_string(),
        concat!(code!("driver-failed"), " ext_err_txt=\"broken pipe\"")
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
            code!("unanswered"),
            code!("connect-refused"),
            code!("pool-timed-out"),
            code!("undecodable"),
            code!("bad-root"),
            code!("bad-identity"),
            code!("bad-column"),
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
/// 14.164). Only what passes by itself is transient, since its call is retried for
/// it; anything not known to is unwritable, which an operator is shown and a test
/// write ends. What no try would ever store is refused for good.
#[test]
fn a_failure_is_classed_by_the_servers_sqlstate() {
    for (sqlstate, expected) in [
        ("40P01", Class::Transient),
        ("40001", Class::Transient),
        ("55P03", Class::Transient),
        ("57014", Class::Transient),
        ("25P03", Class::Transient),
        ("25P04", Class::Transient),
        ("53300", Class::Transient),
        ("42501", Class::Unwritable),
        ("3F000", Class::Unwritable),
        ("0A000", Class::Unwritable),
        ("XX000", Class::Unwritable),
        ("42P01", Class::FormatChanged),
        ("42703", Class::FormatChanged),
        ("23514", Class::Refused),
        ("08006", Class::Unwritable),
        ("28P01", Class::Unwritable),
        ("3D000", Class::Unwritable),
        ("57P01", Class::Unwritable),
        ("57P03", Class::Unwritable),
        ("22021", Class::Refused),
        ("54000", Class::Refused),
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

    fn unanswered(&self) -> Class {
        unreachable!("the server answered")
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
    assert_eq!(cause.code, code!("pool-timed-out"));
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

/// An identity of the wrong length, or gone, is damage too, and a value of the
/// wrong type names its column, for an operator to repair.
#[test]
fn a_bad_identity_and_a_bad_column_name_what_is_wrong() {
    for (found, length) in [(Some(2), 2), (None, 0)] {
        let StoreError::Damaged { cause } = bad_identity(found) else {
            panic!("damage");
        };
        assert_eq!(cause.code, code!("bad-identity"));
        assert_eq!(cause.args, [("length", Arg::Uint(length))]);
    }
    let cause = bad_column("event");
    assert_eq!(cause.args, [("column", Arg::Str("event".to_string()))]);
}

/// Why (C-2495): a silent server, one that is not there and a pool too small are three
/// repairs, and the first thing that an operator asks of a failed call is which. Only
/// what is none of them is a failure of the driver's.
// @spec MANAGE-MEASURE-006
#[test]
fn a_failure_without_an_answer_says_which_of_the_three_it_was() {
    let io = |kind: std::io::ErrorKind| sqlx::Error::Io(kind.into());
    let pool = || sqlx::Error::PoolTimedOut;
    let refused = || io(std::io::ErrorKind::ConnectionRefused);
    let applying = sqlx::migrate::MigrateError::Execute(refused());
    let table = [
        (
            unavailable(io(std::io::ErrorKind::TimedOut)),
            code!("unanswered"),
        ),
        (unavailable(refused()), code!("connect-refused")),
        (unavailable(applying), code!("connect-refused")),
        (unconnected(refused(), false), code!("connect-refused")),
        // It could have opened another, and could not in all that time.
        (unconnected(pool(), true), code!("connect-refused")),
        (unconnected(pool(), false), code!("pool-timed-out")),
        (
            unavailable(io(std::io::ErrorKind::BrokenPipe)),
            code!("driver-failed"),
        ),
    ];
    for (error, expected) in table {
        let StoreError::Unavailable { cause, .. } = error else {
            panic!("unavailable: {error:?}");
        };
        assert_eq!(cause.code, expected);
    }
}

/// Without an answer from the server: a connection broken is a server away, a pool
/// that timed out is contention unless it could have opened another connection,
/// and one that the host closed never answers again.
#[test]
fn a_failure_without_an_answer_is_classed_by_what_failed() {
    let unwritable = |error: &StoreError| {
        let StoreError::Unavailable { class, .. } = error else {
            return false;
        };
        *class == Unavailability::Unwritable
    };
    let broken = || sqlx::Error::Io(std::io::ErrorKind::BrokenPipe.into());
    assert!(unwritable(&unavailable(broken())));
    let applying = sqlx::migrate::MigrateError::Execute(broken());
    assert!(unwritable(&unavailable(applying)));
    let timed_out = |more| unconnected(sqlx::Error::PoolTimedOut, more);
    assert!(unwritable(&timed_out(true)));
    assert!(!unwritable(&timed_out(false)));
    let closed = unconnected(sqlx::Error::PoolClosed, true);
    assert!(matches!(closed, StoreError::Lost { .. }));
    let decode = sqlx::Error::Decode("not a number".into());
    assert!(matches!(unavailable(decode), StoreError::Damaged { .. }));
    let encode = sqlx::Error::Encode("no such type".into());
    assert!(matches!(unavailable(encode), StoreError::TooLarge { .. }));
}
