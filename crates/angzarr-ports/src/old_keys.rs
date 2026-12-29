//! The keys that a stored dead letter may name its reason by, and that no build
//! answers any more. What is stored is never rewritten for it: a store hands it on
//! under the key of today ([`Why::stored`]).

use angzarr_proto::v1::diagnostic_arg::Value;
use angzarr_proto::v1::{AngzarrReason, Diagnostic, DiagnosticList};

use crate::Why;

/// Each old key, and the reason that it names. The args are the same.
const OLD: [(&str, AngzarrReason); 2] = [
    ("ANGZARR_REASON_STREAM_PURGED", AngzarrReason::StreamDeleted),
    (
        "ANGZARR_REASON_PURGE_NOT_ENABLED",
        AngzarrReason::DeleteNotEnabled,
    ),
];

impl Why {
    /// `reasons` as a store or a store's file holds them, each old key read as the one
    /// it is now, in an error's causes too.
    pub fn stored(mut reasons: DiagnosticList) -> Why {
        reasons.items.iter_mut().for_each(renamed);
        Why::Reasons(reasons)
    }
}

/// `reason`, and every error in its args, under the key of today.
fn renamed(reason: &mut Diagnostic) {
    if let Some((_, now)) = OLD.iter().find(|(old, _)| *old == reason.code) {
        reason.code = now.as_str_name().to_string();
    }
    for arg in &mut reason.typed_args {
        match &mut arg.value {
            Some(Value::Nested(cause)) => renamed(cause),
            Some(Value::List(errors)) => errors.items.iter_mut().for_each(renamed),
            _ => {}
        }
    }
}

#[cfg(test)]
#[path = "old_keys.test.rs"]
mod tests;
