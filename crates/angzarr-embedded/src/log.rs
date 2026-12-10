//! The kernel's log seam: what it accepts, or fails without a dead letter,
//! as a `tracing` event, for whatever subscriber the application installs
//! (none, no output). A dead letter is its own record (the dead letter
//! log); these are the outcomes nothing else records:
//!
//! - a stale COMMUTATIVE command accepted at the head (conflict-modes
//!   review f5): recorded in traces and logs only, never on its events,
//!   under [`CONFLICT`], naming the mode, the expected sequence, the head
//!   and the pairs matched;
//! - a fact not recorded (decision 14.120; one is parked only at its retry
//!   cap, for its destination's own bug, decision 14.147),
//!   under [`FACT`], at each failure, naming its stream, its type, its
//!   `fact_id` and the reason: a client's fact its sender retries, a
//!   policy's fact held and sent again, and one refused because its
//!   edition ended, skipped (the owner's ruling Q4).
//!
//! Each event's fields are named by the constants here, so a subscriber
//! reads them by name.

use angzarr_proto::v1::Cover;
use coded_diagnostic::Diagnostic;

use super::check::Identified;
use super::error::cover_text;
use super::payload::type_name;

/// The target of a conflict mode's acceptance.
pub const CONFLICT: &str = "angzarr_embedded::conflict";
/// The target of a fact not recorded.
pub const FACT: &str = "angzarr_embedded::fact";

/// The field naming a stream: `aggregate/root`, `@edition` after it in an
/// edition.
pub const STREAM: &str = "stream";
/// The field naming a command's conflict mode.
pub const MODE: &str = "mode";
/// The field naming a stale command's expected sequence.
pub const EXPECTED: &str = "expected";
/// The field naming the stream's head the command was accepted at.
pub const HEAD: &str = "head";
/// The field naming the commuting pairs matched: `window~answered`, each
/// pair once, `, ` between them.
pub const PAIRS: &str = "pairs";
/// The field naming a fact's full type name.
pub const FACT_TYPE: &str = "fact_type";
/// The field naming a fact's id.
pub const FACT_ID: &str = "fact_id";
/// The field naming why: the failure's code.
pub const REASON: &str = "reason";

/// A stale COMMUTATIVE command on `stream`, expecting `expected`, accepted
/// at `head` because each of `pairs` (a window event's type and an
/// answered event's) is declared commuting.
pub(crate) fn commutative_accepted(
    stream: &Cover,
    expected: u64,
    head: u64,
    pairs: &[(String, String)],
) {
    let pairs: Vec<String> = pairs.iter().map(|(w, a)| format!("{w}~{a}")).collect();
    tracing::info!(
        target: CONFLICT,
        stream = %cover_text(stream),
        mode = "COMMUTATIVE",
        expected,
        head,
        pairs = %pairs.join(", "),
        "a stale command accepted at the head",
    );
}

/// `fact` not recorded, failing with `failure`.
pub(crate) fn fact_not_recorded(fact: &Identified, failure: &dyn Diagnostic) {
    tracing::warn!(
        target: FACT,
        stream = %cover_text(fact.cover()),
        fact_type = %type_name(&fact.payload().type_url),
        fact_id = %fact.command_id(),
        reason = %failure.code(),
        "a fact not recorded",
    );
}
