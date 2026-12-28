//! The values of `ANGZARR_REASON_HANDLER_UNAVAILABLE`'s `cause`: why business
//! logic in another process gave no answer. A coordinator reads them, whoever
//! made the call.
//!
//! In [`is_away`]'s the logic could not be reached and nothing was given to
//! it, so it handled nothing. Under the others the call was sent, and nobody can
//! say how far the logic came (handler-contract.md section 9).

/// Its process is not running: it is being started again.
pub const NOT_RUNNING: &str = "not-running";
/// Its process is running, but its gRPC health does not report SERVING: it is
/// not ready, or no longer.
pub const NOT_SERVING: &str = "not-serving";
/// It could not be connected to, or its server said that it never processed the
/// call: it was closing.
pub const TRANSPORT: &str = "transport";
/// The call ended without the logic's close: its process ended, or the
/// connection broke.
pub const BROKEN_OFF: &str = "broken-off";
/// The call was not answered within the platform's limit.
pub const TIMEOUT: &str = "timeout";

/// Whether `cause` says that the logic was given nothing.
pub fn is_away(cause: &str) -> bool {
    [NOT_RUNNING, NOT_SERVING, TRANSPORT].contains(&cause)
}
