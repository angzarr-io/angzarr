//! One error, stable codes (RULED(14) in contract.rs). The codes, args,
//! recovery, its display (the code and args, never English: decision
//! 14.37), and its size.

use std::collections::BTreeSet;

use angzarr_ports::angzarr_proto::v1::{self, Cover};
use angzarr_ports::{
    Arg, Cause, Recovery, StoreError, StreamRef, Suspension, Unavailability, Uuid,
};
use coded_diagnostic::code;

fn stream() -> Cover {
    Cover {
        aggregate: "account".to_string(),
        root: Some(v1::Uuid::from_bytes([7; 16])),
        edition: None,
    }
}

fn other() -> Cover {
    Cover {
        root: Some(v1::Uuid::from_bytes([8; 16])),
        ..stream()
    }
}

fn stream_in(edition: &str) -> Cover {
    Cover {
        edition: Some(edition.to_string()),
        ..stream()
    }
}

/// An adapter's cause: its own code and its driver's errno as an arg.
fn io() -> Cause {
    Cause::new("annals-store-sql-io", [("errno", Arg::Uint(10))])
}

/// What a log shows for `code` and `args`, by the rule (decision 14.37):
/// the code, then ` name=value` per arg in order; a nested cause as
/// ` name=<its code>`, then its args as ` name.<arg>=value`; a list as
/// ` name=[...]`, its errors in order with `, ` between, each its code then
/// its args. A text value
/// that would not parse back (empty, or holding whitespace, `=`, `"` or
/// `\`) is double-quoted, its `"` and `\` escaped with a backslash.
fn rendered(code: &str, args: &[(&'static str, Arg)]) -> String {
    fn text(s: &str) -> String {
        let ambiguous = s.is_empty()
            || s.chars()
                .any(|c| c.is_whitespace() || matches!(c, '=' | '"' | '\\'));
        if !ambiguous {
            return s.to_string();
        }
        let escaped: String = s
            .chars()
            .flat_map(|c| match c {
                '"' | '\\' => vec!['\\', c],
                c => vec![c],
            })
            .collect();
        format!("\"{escaped}\"")
    }
    fn push(out: &mut String, prefix: &str, args: &[(&'static str, Arg)]) {
        for (name, arg) in args {
            let name = format!("{prefix}{name}");
            match arg {
                Arg::Uint(n) => out.push_str(&format!(" {name}={n}")),
                Arg::Str(s) => out.push_str(&format!(" {name}={}", text(s))),
                Arg::Cause(cause) => {
                    out.push_str(&format!(" {name}={}", cause.code));
                    push(out, &format!("{name}."), &cause.args);
                }
                Arg::List(errors) => {
                    out.push_str(&format!(" {name}=["));
                    for (i, error) in errors.iter().enumerate() {
                        if i > 0 {
                            out.push_str(", ");
                        }
                        out.push_str(error.code());
                        push(out, "", &error.args());
                    }
                    out.push(']');
                }
            }
        }
    }
    let mut out = code.to_string();
    push(&mut out, "", args);
    out
}

/// One of every variant, with its pinned code and recovery.
fn every() -> Vec<(StoreError, &'static str, Recovery)> {
    [
        stream_errors(),
        edition_errors(),
        migration_errors(),
        purge_errors(),
        runtime_errors(),
        cascades(),
    ]
    .concat()
}

/// A failure and the failures in its wake: recovered as its first is (a
/// conflict whose rollback then failed is still re-read and run again).
fn cascades() -> Vec<(StoreError, &'static str, Recovery)> {
    vec![(
        StoreError::conflict(stream(), 1, 2).then(StoreError::transient(io())),
        code!("store-cascade"),
        Recovery::Retry,
    )]
}

/// The runtime store's refusals: a lift of a suspension not in place is
/// the caller's to fix (NOT_FOUND), and so is an import of state a store
/// cannot keep.
fn runtime_errors() -> Vec<(StoreError, &'static str, Recovery)> {
    vec![
        (
            Suspension::of_aggregate("order", "summary").not_found(),
            code!("store-suspension-not-found"),
            Recovery::Invalid,
        ),
        (
            StoreError::ImportUnkeptRow {
                kind: "suspension".to_string(),
            },
            code!("store-import-unkept-row"),
            Recovery::Invalid,
        ),
    ]
}

/// The errors of a stream's reads and writes, and the store's own.
fn stream_errors() -> Vec<(StoreError, &'static str, Recovery)> {
    use Recovery::*;
    vec![
        (
            StoreError::conflict(stream(), 1, 2),
            code!("store-conflict"),
            Retry,
        ),
        (
            StoreError::position_moved("ledger-projector", stream(), 1, 3),
            code!("store-position-moved"),
            Retry,
        ),
        (
            StoreError::reactor_state_moved("order-mailer", stream(), 1, 3),
            code!("store-reactor-state-moved"),
            Retry,
        ),
        (
            StoreError::NotPending {
                owner: "order-ledger".into(),
                id: Uuid::from_bytes([3; 16]),
            },
            code!("store-not-pending"),
            Retry,
        ),
        (
            StoreError::foreign_row("order-ledger", "outbox", "order-wallet"),
            code!("store-foreign-row"),
            Bug,
        ),
        (
            StoreError::discontinuous(stream(), 2, 3),
            code!("store-discontinuous"),
            Bug,
        ),
        (
            StoreError::malformed_stream(stream()),
            code!("store-malformed-stream"),
            Invalid,
        ),
        (
            StoreError::transient(io()),
            code!("store-unavailable"),
            Retry,
        ),
        (
            StoreError::Damaged { cause: io() },
            code!("store-damaged"),
            Bug,
        ),
        (StoreError::Lost { cause: io() }, code!("store-lost"), Retry),
        (
            StoreError::MigrationsPending { pending: 2 },
            code!("store-migrations-pending"),
            Invalid,
        ),
        (
            StoreError::BackupUncreatable {
                target: "state.db.pre-3".to_string(),
                cause: io(),
            },
            code!("store-backup-uncreatable"),
            Invalid,
        ),
        (
            StoreError::unreadable(stream(), 4, io()),
            code!("store-unreadable"),
            Bug,
        ),
        (
            StoreError::dead_letter_unreadable(stream(), io()),
            code!("store-dead-letter-unreadable"),
            Bug,
        ),
    ]
}

/// The errors of editions: their names and forks.
fn edition_errors() -> Vec<(StoreError, &'static str, Recovery)> {
    use Recovery::*;
    let name = || "what-if".to_string();
    vec![
        (
            StoreError::unknown_edition(stream()),
            code!("store-unknown-edition"),
            Invalid,
        ),
        (
            StoreError::EditionNameRequired,
            code!("edition-name-required"),
            Invalid,
        ),
        (
            StoreError::EditionNotFound { name: name() },
            code!("edition-not-found"),
            Invalid,
        ),
        (
            StoreError::edition_not_forked(stream_in("what-if")),
            code!("store-edition-not-forked"),
            Invalid,
        ),
        (
            StoreError::edition_already_forked(stream_in("what-if")),
            code!("store-edition-already-forked"),
            Invalid,
        ),
        (
            StoreError::edition_ended(stream_in("what-if")),
            code!("store-edition-ended"),
            Invalid,
        ),
    ]
}

/// A purge's refusal in a build without the `purge` feature: the port is
/// visible there and refuses, so a caller learns the build cannot purge
/// rather than meeting a missing method. Not a retry: no attempt of this
/// build ever purges.
fn purge_errors() -> Vec<(StoreError, &'static str, Recovery)> {
    vec![(
        StoreError::PurgeNotEnabled,
        code!("store-purge-not-enabled"),
        Recovery::Invalid,
    )]
}

/// The errors of opening a store: its migrations and backups.
fn migration_errors() -> Vec<(StoreError, &'static str, Recovery)> {
    use Recovery::*;
    vec![
        (
            StoreError::NewerThanBuild {
                applied: 6,
                build: 5,
            },
            code!("store-newer-than-build"),
            Invalid,
        ),
        (
            StoreError::MigrationFailed { version: 3 },
            code!("store-migration-failed"),
            Bug,
        ),
        (
            StoreError::MigrationChanged {
                version: 2,
                name: "editions".to_string(),
            },
            code!("store-migration-changed"),
            Bug,
        ),
        (
            StoreError::MigrationMissing { version: 2 },
            code!("store-migration-missing"),
            Bug,
        ),
        (
            StoreError::MigrationUnknown { version: 7 },
            code!("store-migration-unknown"),
            Invalid,
        ),
        (
            StoreError::MigrationIrreversible { version: 4 },
            code!("store-migration-irreversible"),
            Invalid,
        ),
        (
            StoreError::BackupExists {
                target: "/p/state.db.backup".to_string(),
            },
            code!("store-backup-exists"),
            Invalid,
        ),
        (
            StoreError::ImportTargetNotEmpty,
            code!("store-import-target-not-empty"),
            Invalid,
        ),
        (
            StoreError::import_duplicate_row(stream(), "position", "h"),
            code!("store-import-duplicate-row"),
            Invalid,
        ),
        (
            StoreError::ImportSnapshotPastHead {
                stream: Box::new(stream()),
                sequence: 2,
                head: 2,
            },
            code!("store-import-snapshot-past-head"),
            Invalid,
        ),
        (
            StoreError::WireNewerThanBuild {
                stamped: 2,
                build: 1,
            },
            code!("store-wire-newer-than-build"),
            Invalid,
        ),
        (
            StoreError::WireUnrecognised {
                table: "events".to_string(),
                stream: Box::new(stream()),
                sequence: 4,
            },
            code!("store-wire-unrecognised"),
            Bug,
        ),
        (
            StoreError::WireUnknownVersion { wire: 9 },
            code!("store-wire-unknown-version"),
            Bug,
        ),
        (
            StoreError::WireLegacyTransient {
                outbox: 2,
                dead_letters: 1,
            },
            code!("store-wire-legacy-transient"),
            Invalid,
        ),
    ]
}

/// A code is stable: these exact suffixes, kebab-case, under the crate's
/// package name, each used once. A code whose meaning changes gets a new one.
#[test]
fn every_error_has_its_stable_code() {
    let mut seen = BTreeSet::new();
    for (error, code, _) in every() {
        assert_eq!(error.code(), code, "{error:?}");
        assert!(
            code.starts_with(concat!(env!("CARGO_PKG_NAME"), "-")),
            "{code}"
        );
        assert!(
            code.chars().all(|c| c.is_ascii_lowercase() || c == '-'),
            "{code} is kebab-case"
        );
        assert!(seen.insert(code), "{code} used twice");
    }
}

/// A conflict and an outage are retried; a gap and an unreadable event
/// are bugs; a bad name or stream is the caller's to fix.
#[test]
fn every_error_says_how_to_recover() {
    for (error, _, recovery) in every() {
        assert_eq!(error.recovery(), recovery, "{error:?}");
    }
}

/// No store error is the business's to refuse.
#[test]
fn no_store_error_is_business() {
    for (error, _, _) in every() {
        assert_ne!(error.recovery(), Recovery::Business, "{error:?}");
    }
}

/// Args carry data, never English: the numbers as numbers, the stream as
/// its text form, a cause nested whole.
#[test]
fn args_carry_the_data_by_name() {
    let conflict = StoreError::conflict(stream(), 1, 2);
    assert_eq!(
        conflict.args(),
        vec![
            (
                "stream",
                Arg::Str("account/07070707-0707-0707-0707-070707070707".to_string())
            ),
            ("expected", Arg::Uint(1)),
            ("actual", Arg::Uint(2)),
        ]
    );
    assert_eq!(
        StoreError::transient(io()).args(),
        vec![
            ("class", Arg::Str("transient".to_string())),
            ("cause", Arg::Cause(io()))
        ]
    );
    assert_eq!(StoreError::EditionNameRequired.args(), vec![]);
    assert_eq!(StoreError::PurgeNotEnabled.args(), vec![]);
    assert_eq!(
        StoreError::NewerThanBuild {
            applied: 6,
            build: 5
        }
        .to_string(),
        concat!(code!("store-newer-than-build"), " applied=6 build=5")
    );
    assert_eq!(
        StoreError::MigrationFailed { version: 3 }.to_string(),
        concat!(code!("store-migration-failed"), " version=3")
    );
    assert_eq!(
        StoreError::BackupExists {
            target: "/p/state.db.backup".to_string()
        }
        .args(),
        vec![("target", Arg::Str("/p/state.db.backup".to_string()))]
    );
}

/// The spec's NOT_FOUND `ANGZARR_REASON_SUSPENSION_NOT_FOUND` names the
/// suspension by `component`, `aggregate` and `stream`, the stream empty
/// for the whole aggregate: a runtime forwards these args as the reason's.
#[test]
fn a_suspension_not_found_names_its_component_aggregate_and_stream() {
    let root = Uuid::from_bytes([7; 16]);
    let named = Suspension::of_stream(StreamRef::in_edition("order", "what-if", root), "summary");
    assert_eq!(
        named.not_found().args(),
        vec![
            ("component", Arg::Str("summary".to_string())),
            ("aggregate", Arg::Str("order".to_string())),
            ("stream", Arg::Str(format!("order/{root}@what-if"))),
        ]
    );
    assert_eq!(
        Suspension::of_aggregate("order", "summary")
            .not_found()
            .args(),
        vec![
            ("component", Arg::Str("summary".to_string())),
            ("aggregate", Arg::Str("order".to_string())),
            ("stream", Arg::Str(String::new())),
        ],
        "the whole aggregate"
    );
    assert_eq!(
        StoreError::ImportUnkeptRow {
            kind: "suspension".to_string()
        }
        .args(),
        vec![("kind", Arg::Str("suspension".to_string()))]
    );
}

/// 14.37: a store error's display is its code, then its args, never
/// English: what a log shows is the key and the map, and text is rendered
/// only where it is displayed, from a catalog keyed by the code.
#[test]
fn the_display_is_the_code_then_its_args() {
    assert_eq!(
        StoreError::conflict(stream(), 1, 2).to_string(),
        concat!(
            code!("store-conflict"),
            " stream=account/07070707-0707-0707-0707-070707070707 expected=1 actual=2"
        )
    );
    assert_eq!(
        StoreError::EditionNameRequired.to_string(),
        code!("edition-name-required")
    );
}

/// 14.37: no store error carries rendered text: every variant displays
/// exactly its code and args, so nothing but the key and the map reaches a
/// log or crosses a boundary.
#[test]
fn no_store_error_carries_rendered_text() {
    for (error, code, _) in every() {
        assert_eq!(
            error.to_string(),
            rendered(code, &error.args()),
            "{error:?}"
        );
    }
}

/// 14.37: a cause is a code and args, never its driver's text, and a
/// wrapped one is displayed flattened under its arg's name.
#[test]
fn a_cause_is_a_code_and_args_and_displays_flattened() {
    let cause = io();
    assert_eq!(cause.code, "annals-store-sql-io");
    assert_eq!(cause.args, vec![("errno", Arg::Uint(10))]);
    assert_eq!(
        StoreError::transient(io()).to_string(),
        concat!(
            code!("store-unavailable"),
            " class=transient cause=annals-store-sql-io cause.errno=10"
        )
    );
    assert_eq!(
        StoreError::unreadable(stream(), 4, io()).to_string(),
        concat!(code!("store-unreadable"), " stream=account/07070707-0707-0707-0707-070707070707 sequence=4 cause=annals-store-sql-io cause.errno=10")
    );
}

/// A text value that would not parse back is quoted (decision 14.37's
/// display rule): one empty, or holding whitespace, `=`, `"` or `\`, is
/// written double-quoted, its `"` and `\` escaped with a backslash; any
/// other value stays bare.
#[test]
fn a_value_that_would_not_parse_back_is_quoted() {
    let text = |s: &str| Arg::Str(s.to_string());
    let cause = Cause::new(
        "annals-store-sql-io",
        [
            ("ext_err_txt", text("database is locked")),
            ("empty", text("")),
            ("pair", text("k=v")),
            ("said", text("say \"hi\"")),
            ("path", text("C:\\dir")),
            ("tab", text("a\tb")),
            ("bare", text("account/7-x_y.z")),
        ],
    );
    assert_eq!(
        StoreError::transient(cause).to_string(),
        concat!(
            code!("store-unavailable"),
            " class=transient cause=annals-store-sql-io \
         cause.ext_err_txt=\"database is locked\" cause.empty=\"\" cause.pair=\"k=v\" \
         cause.said=\"say \\\"hi\\\"\" cause.path=\"C:\\\\dir\" cause.tab=\"a\tb\" \
         cause.bare=account/7-x_y.z"
        )
    );
}

/// The editions' refusals carry their streams, as args and so in the
/// display.
#[test]
fn the_new_refusals_name_their_streams() {
    let root = |n: u8| format!("{n:02x}").repeat(4);
    let text = |n: u8| {
        let r = root(n);
        format!(
            "{}-{}-{}-{}-{}",
            r,
            &r[..4],
            &r[..4],
            &r[..4],
            r.clone() + &r[..4]
        )
    };
    let s = format!("account/{}", text(7));
    let e = format!("{s}@what-if");
    for refusal in [
        StoreError::edition_not_forked(stream_in("what-if")),
        StoreError::edition_already_forked(stream_in("what-if")),
        StoreError::edition_ended(stream_in("what-if")),
    ] {
        assert_eq!(refusal.args(), vec![("stream", Arg::Str(e.clone()))]);
        assert!(refusal.to_string().contains(&e), "{refusal}");
    }
}

/// The streams are boxed (owner ruling, 2026-10-28) so the error stays
/// small: every `Result<_, StoreError>` carries it. The bound is the boxed
/// layout's: the largest variant is `Unreadable` (a box, a sequence and a
/// `Cause` of a `&'static str` and a `Vec` of args: 8 + 8 + 16 + 24 = 56
/// bytes),
/// whose niche holds the discriminant, so 56; 64 leaves a word to spare and
/// stops it silently growing back.
#[test]
fn the_error_stays_small() {
    assert!(
        std::mem::size_of::<StoreError>() <= 64,
        "StoreError is {} bytes",
        std::mem::size_of::<StoreError>()
    );
}

/// The constructors and the accessor hide the box.
#[test]
fn the_stream_is_read_without_the_box() {
    assert_eq!(
        StoreError::conflict(stream(), 1, 2).stream(),
        Some(&stream())
    );
    assert_eq!(
        StoreError::edition_already_forked(other()).stream(),
        Some(&other())
    );
    assert_eq!(StoreError::EditionNameRequired.stream(), None);
    assert_eq!(StoreError::PurgeNotEnabled.stream(), None);
}

/// The error is an `coded_diagnostic::Diagnostic`, with the same code and
/// args as its own methods give, a cause nested whole as a diagnostic of its
/// own: what a runtime forwards, and what a catalog renders.
#[test]
fn every_error_is_a_diagnostic_with_its_own_code_and_args() {
    use angzarr_ports::coded_diagnostic::{self as diagnostic, Diagnostic};
    fn same(theirs: &diagnostic::Arg, ours: &Arg) -> bool {
        match (theirs, ours) {
            (diagnostic::Arg::Uint(a), Arg::Uint(b)) => a == b,
            (diagnostic::Arg::Str(a), Arg::Str(b)) => a == b,
            (diagnostic::Arg::Nested(d), Arg::Cause(c)) => {
                d.code() == c.code
                    && d.args().len() == c.args.len()
                    && d.args()
                        .iter()
                        .zip(&c.args)
                        .all(|((dn, da), (cn, ca))| dn == cn && same(da, ca))
            }
            (diagnostic::Arg::List(theirs), Arg::List(ours)) => {
                theirs.len() == ours.len()
                    && theirs.iter().zip(ours).all(|(d, e)| {
                        d.code() == e.code()
                            && d.args().len() == e.args().len()
                            && (d.args().iter().zip(e.args()))
                                .all(|((dn, da), (en, ea))| *dn == en && same(da, &ea))
                    })
            }
            _ => false,
        }
    }
    for (error, code, _) in every() {
        let d: &dyn Diagnostic = &error;
        assert_eq!(d.code(), code);
        let (theirs, ours) = (d.args(), error.args());
        assert_eq!(theirs.len(), ours.len(), "{error:?}");
        for ((tn, ta), (on, oa)) in theirs.iter().zip(&ours) {
            assert_eq!(tn, on, "{error:?}");
            assert!(same(ta, oa), "{error:?}: {tn} is {ta:?}, not {oa:?}");
        }
        // Its display is the one every diagnostic has.
        struct Shown<'a>(&'a dyn Diagnostic);
        impl std::fmt::Display for Shown<'_> {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                diagnostic::display(self.0, f)
            }
        }
        assert_eq!(error.to_string(), Shown(d).to_string());
    }
    let cause: &dyn Diagnostic = &io();
    assert_eq!(cause.to_string(), "annals-store-sql-io errno=10");
}

/// The crate offers its catalogs by locale under the same name, built from
/// `locales/` with no list of its own: en-US alone, the same text as
/// `EN_US`.
#[test]
fn its_locales_are_every_catalog_under_locales_en_us_alone() {
    let (name, table) = angzarr_ports::LOCALES;
    assert_eq!(name, angzarr_ports::EN_US.0);
    assert_eq!(table, &[("en-US", angzarr_ports::EN_US.1)]);
}

/// The crate ships its own en-US catalog, exported as `EN_US` under the
/// crate's package name: a message for every code, using exactly its args,
/// and no message without an error. The samples are one of every variant,
/// a store's and a codec's.
#[test]
fn the_catalog_has_a_message_for_every_code_with_exactly_its_args() {
    let (name, text) = angzarr_ports::EN_US;
    assert_eq!(name, env!("CARGO_PKG_NAME"));
    let samples = angzarr_ports::diagnostic_samples();
    let sampled: BTreeSet<String> = samples.iter().map(|d| d.code().to_string()).collect();
    let codecs = [
        code!("codec-unknown-type"),
        code!("codec-undecodable"),
        code!("codec-invalid"),
        code!("codec-unencodable"),
    ];
    let every: BTreeSet<String> = (every().iter().map(|(_, c, _)| c.to_string()))
        .chain(codecs.iter().map(ToString::to_string))
        .collect();
    assert_eq!(sampled, every);
    assert_eq!(
        angzarr_ports::coded_diagnostic::catalog::check(name, text, &samples),
        []
    );
}

/// A mark refused because another instance moved the position to its next
/// or past is covered: that instance wrote it, so the writer owes nothing
/// and must not fail. One moved short of its next (the other instance has
/// not settled this event) is not, and neither is any other error: those
/// would lose an owed event if taken as written.
#[test]
fn a_position_moved_to_a_marks_next_or_past_covers_it_and_nothing_else_does() {
    let moved = |actual| StoreError::position_moved("bookkeeping", stream(), 2, actual);
    assert!(moved(3).covers_mark(3), "moved to its next");
    assert!(moved(4).covers_mark(3), "moved past its next");
    assert!(!moved(2).covers_mark(3), "moved short of its next");
    assert!(
        !StoreError::conflict(stream(), 2, 4).covers_mark(3),
        "another error"
    );
}

/// Decision 14.164 splits a store's failure to answer by what mends it, so
/// that a runtime's conditions and a coordinator's key follow from the
/// class whatever the adapter: contention (transient) and the medium
/// refusing (unwritable) are one code told apart by its `class` arg, and
/// a damaged store, a lost connection and the refusals at open each have
/// their own code and args. Without the class arg a runtime could not
/// tell a full disk, which drains it, from a busy lock, which must not.
#[test]
fn a_failure_to_answer_names_its_class_and_each_other_class_has_its_own_args() {
    assert_eq!(
        StoreError::unwritable(io()).args(),
        vec![
            ("class", Arg::Str("unwritable".to_string())),
            ("cause", Arg::Cause(io()))
        ]
    );
    assert_eq!(
        StoreError::Damaged { cause: io() }.args(),
        vec![("cause", Arg::Cause(io()))]
    );
    assert_eq!(
        StoreError::Lost { cause: io() }.args(),
        vec![("cause", Arg::Cause(io()))]
    );
    assert_eq!(
        StoreError::MigrationsPending { pending: 3 }.args(),
        vec![("pending", Arg::Uint(3))]
    );
    assert_eq!(
        StoreError::BackupUncreatable {
            target: "state.db.pre-3".to_string(),
            cause: io()
        }
        .args(),
        vec![
            ("target", Arg::Str("state.db.pre-3".to_string())),
            ("cause", Arg::Cause(io()))
        ]
    );
    assert_eq!(StoreError::unwritable(io()).recovery(), Recovery::Retry);
    assert_eq!(Unavailability::Transient.as_str(), "transient");
    assert_eq!(Unavailability::Unwritable.as_str(), "unwritable");
}

/// Why (audit finding F10): a failure whose cleanup then fails has two
/// errors, and the first is the cause. A cascade keeps every one, in order,
/// and spreads a cascade on either side into it, so the list is flat and
/// the first is always the error that started it.
#[test]
fn a_cascade_keeps_every_error_in_order_the_first_first() {
    let conflict = StoreError::conflict(stream(), 1, 2);
    let rollback = StoreError::transient(io());
    let lost = StoreError::Lost { cause: io() };
    let cascade = conflict.clone().then(rollback.clone()).then(lost.clone());
    assert_eq!(
        cascade,
        StoreError::Cascade {
            errors: vec![conflict.clone(), rollback.clone(), lost.clone()]
        }
    );
    assert_eq!(
        conflict.clone().then(rollback.clone().then(lost.clone())),
        cascade,
        "a cascade after is spread, never nested"
    );
    assert_eq!(cascade.first(), &conflict);
    assert_eq!(
        conflict.first(),
        &conflict,
        "an error alone is its own first"
    );
    assert_eq!(
        cascade.errors(),
        [conflict.clone(), rollback.clone(), lost.clone()],
        "every error, for a judge of each (a runtime's conditions)"
    );
    assert_eq!(
        conflict.errors(),
        std::slice::from_ref(&conflict),
        "an error alone is its own one"
    );
    assert_eq!(
        cascade.args(),
        vec![("errors", Arg::List(vec![conflict, rollback, lost]))]
    );
}

/// Why: whatever classifies a store error reads its first, so a conflict
/// that then failed to roll back is still a conflict: its recovery
/// (re-read and run again), its stream, a mark it covers.
#[test]
fn a_cascade_is_classified_as_its_first_error() {
    let rollback = || StoreError::transient(io());
    let conflict = StoreError::conflict(stream(), 1, 2).then(rollback());
    assert_eq!(conflict.recovery(), Recovery::Retry);
    assert_eq!(conflict.stream(), Some(&stream()));
    let moved = StoreError::position_moved("h", stream(), 1, 3).then(rollback());
    assert!(moved.covers_mark(3));
    assert!(!moved.covers_mark(4));
    let damaged = StoreError::Damaged { cause: io() }.then(rollback());
    assert_eq!(damaged.recovery(), Recovery::Bug);
    assert_eq!(damaged.stream(), None);
}

/// Why: a cascade's log line must carry every error that happened, in
/// order, each with its own code and args, so an operator reads the
/// conflict and the failed rollback after it from one line. It displays
/// as every diagnostic does: its list in brackets, `, ` between errors.
#[test]
fn a_cascade_displays_each_error_in_brackets_in_order() {
    let cascade = StoreError::conflict(stream(), 1, 2).then(StoreError::transient(io()));
    assert_eq!(
        cascade.to_string(),
        format!(
            "{} errors=[{} stream=account/{} expected=1 actual=2, \
             {} class=transient cause=annals-store-sql-io cause.errno=10]",
            code!("store-cascade"),
            code!("store-conflict"),
            v1::Uuid::from_bytes([7; 16]),
            code!("store-unavailable"),
        )
    );
}
