//! The bearer a client presents, and the secrets it refuses.

use angzarr_proto::v1::AngzarrReason;
use coded_diagnostic::Diagnostic;
use tonic::service::Interceptor;
use tonic::Request;

use super::{BearerInterceptor, BearerNotText};

/// The `authorization` values `request` carries.
fn authorization(request: &Request<()>) -> Vec<String> {
    (request.metadata().get_all("authorization").iter())
        .map(|value| value.to_str().unwrap().to_string())
        .collect()
}

/// WHY: the server's gate identifies a caller by its `authorization`
/// header; the interceptor must put the secret there under the `Bearer`
/// scheme, on every request it sees.
#[test]
fn every_request_carries_the_bearer() {
    let mut interceptor = BearerInterceptor::new("hunter 2!~").unwrap();
    for _ in 0..2 {
        let request = interceptor.call(Request::new(())).unwrap();
        assert_eq!(authorization(&request), ["Bearer hunter 2!~"]);
    }
}

/// WHY: a request reaches the gate with one credential, the host's: an
/// `authorization` the request already carried is replaced, never sent
/// beside it (the server refuses a repeated header).
#[test]
fn the_bearer_replaces_a_credential_the_request_carried() {
    let mut interceptor = BearerInterceptor::new("hunter2").unwrap();
    let mut request = Request::new(());
    (request.metadata_mut()).insert("authorization", "Bearer stale".parse().unwrap());
    let request = interceptor.call(request).unwrap();
    assert_eq!(authorization(&request), ["Bearer hunter2"]);
}

/// WHY: an `authorization` header carries visible ASCII only. A secret it
/// cannot carry is a misconfiguration refused when the interceptor is
/// built, under the spec's key (decision 14.157), never a client that
/// calls without a credential and is answered UNAUTHENTICATED.
#[test]
fn a_secret_a_header_cannot_carry_is_refused_when_built() {
    for secret in ["line\nbreak", "tab\tbed", "caf\u{e9}", "nul\u{0}"] {
        assert_eq!(
            BearerInterceptor::new(secret).err(),
            Some(BearerNotText),
            "{secret:?}"
        );
    }
    assert_eq!(
        BearerNotText.code(),
        AngzarrReason::BearerNotText.as_str_name()
    );
    assert_eq!(
        BearerNotText.args().len(),
        AngzarrReason::BearerNotText.args().len()
    );
    assert_eq!(BearerNotText.to_string(), "ANGZARR_REASON_BEARER_NOT_TEXT");
}

/// WHY: a secret must never reach a log: the interceptor's `Debug` names
/// the type and nothing else, and its header is marked sensitive.
#[test]
fn the_secret_is_never_rendered() {
    let mut interceptor = BearerInterceptor::new("hunter2").unwrap();
    assert_eq!(format!("{interceptor:?}"), "BearerInterceptor(<redacted>)");
    let request = interceptor.call(Request::new(())).unwrap();
    let header = request.metadata().get("authorization").unwrap();
    assert!(header.is_sensitive());
}
