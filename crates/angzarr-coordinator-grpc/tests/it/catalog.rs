//! The catalog and its errors agree: a message for every code, using
//! exactly its args, and no message without an error; a spec-keyed error's
//! message the spec's, under exactly its key's args.

use std::collections::BTreeSet;

use angzarr_coordinator_grpc::coded_diagnostic::catalog;

#[test]
fn its_locales_are_every_catalog_under_locales_en_us_alone() {
    let (name, table) = angzarr_coordinator_grpc::LOCALES;
    assert_eq!(name, angzarr_coordinator_grpc::EN_US.0);
    assert_eq!(table, &[("en-US", angzarr_coordinator_grpc::EN_US.1)]);
}

#[test]
fn grpc_errors_have_catalog_messages() {
    let (name, text) = angzarr_coordinator_grpc::EN_US;
    assert_eq!(name, env!("CARGO_PKG_NAME"));
    let (keyed, samples): (Vec<_>, Vec<_>) = angzarr_coordinator_grpc::diagnostic_samples()
        .into_iter()
        .partition(|d| angzarr_proto::reason_key_args(d.code()).is_some());
    let sampled: BTreeSet<String> = samples.iter().map(|d| d.code().to_string()).collect();
    let expected: BTreeSet<String> = [
        "authorization-repeated",
        "authorization-not-text",
        "authorization-not-bearer",
        "authorization-empty",
        "listen-socket-in-use",
        "listen-not-a-socket",
        "listen-directory-not-private",
        "listen-io",
        "listen-zero-limit",
        "temporal-query-no-point",
        "temporal-query-not-a-time",
    ]
    .into_iter()
    .map(|suffix| format!("angzarr-coordinator-grpc-{suffix}"))
    .collect();
    assert_eq!(sampled, expected, "one sample per error variant");
    assert_eq!(catalog::check(name, text, &samples), []);
    let keys: BTreeSet<&str> = keyed.iter().map(|d| d.code()).collect();
    assert_eq!(keys.len(), keyed.len(), "one sample per spec-keyed variant");
}

/// Why: decision 14.157 refuses a listener its host misdeclared under the
/// spec's key, never a code of this crate's, its args exactly the key's,
/// in the key's order, and its English the spec's: a host reads why its
/// server did not bind by the key every runtime answers. Each such variant
/// once: loopback bound wide, TLS on a Unix socket, TLS the layer refused,
/// a zero connection age's grace and a socket path with no directory.
#[test]
fn a_misdeclared_listener_is_refused_under_its_spec_key_and_args() {
    let keyed: Vec<_> = angzarr_coordinator_grpc::diagnostic_samples()
        .into_iter()
        .filter_map(|d| angzarr_proto::reason_key_args(d.code()).map(|args| (d, args)))
        .collect();
    let keys: Vec<String> = keyed.iter().map(|(d, _)| d.code().to_string()).collect();
    assert_eq!(
        keys,
        [
            "ANGZARR_REASON_LISTENER_NOT_LOOPBACK",
            "ANGZARR_REASON_LISTENER_SOCKET_NO_DIRECTORY",
            "ANGZARR_REASON_LISTENER_TLS_ON_UNIX_SOCKET",
            "ANGZARR_REASON_LISTENER_TLS_INVALID",
            "ANGZARR_REASON_LISTENER_AGE_GRACE_ZERO",
        ]
    );
    let (_, spec) = angzarr_proto::REASONS_EN_US;
    for (d, declared) in &keyed {
        let given: Vec<&str> = d.args().iter().map(|(name, _)| *name).collect();
        assert_eq!(given, *declared, "{}", d.code());
        assert!(
            spec.lines()
                .any(|line| line.starts_with(&format!("{} =", d.code()))),
            "{}: no message in the spec's catalog",
            d.code()
        );
    }
}
