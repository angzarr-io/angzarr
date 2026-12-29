//! What a stored dead letter says under an old key, read.

use angzarr_proto::v1::diagnostic_arg::Value;
use angzarr_proto::v1::{Diagnostic, DiagnosticArg, DiagnosticList};

use crate::Why;

fn of(key: &str) -> Diagnostic {
    let stream = ("stream".to_string(), "order/1".to_string());
    Diagnostic::with_text_args(key, [stream])
}

/// Why: a dead letter outlives the build that wrote it, and a store's bytes are never
/// rewritten for a name. Read as it was spelled, its reason has no message in any
/// catalog, and an operator sees two names for one thing. An error within another, or
/// in its list, is spelled as old.
#[test]
fn an_old_key_is_read_as_the_one_it_is_now_at_every_depth() {
    let told = |deleted: &str, not_enabled: &str| {
        let listed = Value::List(DiagnosticList {
            items: vec![of(not_enabled), of("shop-refused")],
        });
        let mut outer = of(deleted);
        outer.typed_args.extend([
            DiagnosticArg::nested("cause", of(not_enabled)),
            DiagnosticArg {
                name: "errors".to_string(),
                value: Some(listed),
            },
        ]);
        DiagnosticList {
            items: vec![of("ANGZARR_REASON_STREAM_ENDED"), outer],
        }
    };
    let old = told(
        "ANGZARR_REASON_STREAM_PURGED",
        "ANGZARR_REASON_PURGE_NOT_ENABLED",
    );
    let now = told(
        "ANGZARR_REASON_STREAM_DELETED",
        "ANGZARR_REASON_DELETE_NOT_ENABLED",
    );
    assert_eq!(Why::stored(old), Why::Reasons(now.clone()));
    assert_eq!(Why::stored(now.clone()), Why::Reasons(now));
}
