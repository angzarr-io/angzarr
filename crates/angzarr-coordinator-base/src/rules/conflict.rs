//! Conflict modes (decision 14.122; pipeline.md §5): a client's expected
//! sequence against its stream's head, and a stale COMMUTATIVE command's
//! answer against its window.

use angzarr_proto::v1::reason_args as args;
use angzarr_proto::v1::{AngzarrReason, ConflictMode};

use crate::rules::{Declarations, Verdict};

/// A client's `expected` sequence against the stream's `head`, under its
/// command's `conflict` mode: the mismatch when it is ahead, when its
/// window is longer than `window_cap`, or, STRICT, when it is not the
/// head. The mismatch is ABORTED `ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH`
/// naming both (decision 14.122), whether behind, ahead or past the cap.
pub fn judge(
    expected: u64,
    head: u64,
    conflict: ConflictMode,
    window_cap: u64,
) -> Result<(), Verdict> {
    let stale = match conflict {
        ConflictMode::Unspecified => expected != head,
        ConflictMode::AggregateHandles | ConflictMode::Commutative => {
            expected > head || head - expected > window_cap
        }
    };
    match stale {
        true => Err(mismatch(expected, head)),
        false => Ok(()),
    }
}

/// A command's expected sequence `expected` that is not the stream's
/// `actual` head: ABORTED `ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH`
/// naming both (decision 14.122), [`judge`]'s verdict.
pub fn mismatch(expected: u64, actual: u64) -> Verdict {
    Verdict::of(
        AngzarrReason::ExpectedSequenceMismatch,
        [
            (args::EXPECTED, expected.to_string()),
            (args::ACTUAL, actual.to_string()),
        ],
    )
}

/// A stale command's answered event types `answered` against its window's
/// `window` (pipeline.md §5), both [`distinct`], on `aggregate`'s
/// declarations: under any mode but COMMUTATIVE, and for an empty window,
/// there is nothing to check (`Ok(None)`); otherwise it is accepted when
/// every pair of a window type and an answered type is declared commuting
/// (`Ok(Some(pairs))`, the pairs checked, for the runtime to log), else
/// ABORTED
/// `ANGZARR_REASON_CONFLICT_NOT_COMMUTATIVE` naming the window's types and
/// the answered ones, in order. An acceptance is never recorded on its
/// events.
pub fn commuting<D: Declarations + ?Sized>(
    declarations: &D,
    aggregate: &str,
    conflict: ConflictMode,
    window: &[String],
    answered: &[String],
) -> Result<Option<Vec<(String, String)>>, Verdict> {
    if conflict != ConflictMode::Commutative || window.is_empty() {
        return Ok(None);
    }
    let pairs: Vec<(String, String)> = (window.iter())
        .flat_map(|w| answered.iter().map(move |a| (w.clone(), a.clone())))
        .collect();
    if (pairs.iter()).all(|(w, a)| declarations.commute(aggregate, w, a)) {
        return Ok(Some(pairs));
    }
    Err(Verdict::of(
        AngzarrReason::ConflictNotCommutative,
        [
            (args::WINDOW_EVENT_TYPES, window.join(", ")),
            (args::COMMAND_EVENT_TYPES, answered.join(", ")),
        ],
    ))
}

/// `names`, each once, in order.
pub fn distinct<'a>(names: impl IntoIterator<Item = &'a str>) -> Vec<String> {
    let mut distinct: Vec<String> = Vec::new();
    for name in names {
        if !distinct.iter().any(|n| n == name) {
            distinct.push(name.to_string());
        }
    }
    distinct
}

#[cfg(test)]
#[path = "conflict.test.rs"]
mod tests;
