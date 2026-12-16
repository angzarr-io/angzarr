//! [`end_edition`]: `EndEdition` at the coordinator, all-or-retry over the
//! store's [`Editions::end_edition`] (the owner's ruling Q5, 2026-12-09;
//! edition-meta-events.md §4 and §5).
//!
//! The store ends every not-yet-ended stream of the edition in one
//! transaction where it allows, idempotently per stream. What a retry could
//! change (the store down for now, a race lost to another write) is retried
//! inside the call, waiting out a doubling [`Backoff`]; at its cap the call
//! is UNAVAILABLE `ANGZARR_REASON_STORE_UNAVAILABLE` and the caller calls
//! again, the streams already ended being no-ops. What no retry changes (no
//! edition name, an edition never forked) is answered at once under its own
//! status.

use std::time::Duration;

use angzarr_ports::{Editions, Recovery, StoreError};
use angzarr_proto::v1::{AngzarrReason, EventMeta};

use crate::{flat_args, Coded, Wait};

/// How a retry inside one call waits: `attempts` calls at most (the first
/// included; at least one is always made), the `n`th retry waiting `first`
/// doubled `n - 1` times, moved up to `jitter` (0 to 1) of it either side at
/// random ([`Wait::jittered`]).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Backoff {
    pub attempts: u32,
    pub first: Duration,
    pub jitter: f64,
}

impl Backoff {
    /// The wait before retry `retry` (1 the first), before jitter.
    fn before(&self, retry: u32) -> Duration {
        self.first
            .saturating_mul(2u32.saturating_pow(retry.saturating_sub(1)))
    }
}

/// Edition `name` ended: an `EditionEnded` stamped `meta` (the caller's:
/// correlation, recorded_at and rules_version are the frontend's) on each
/// of its forked streams not yet ended. Returns how many streams the last
/// call ended. A store failure a retry could change is retried, waiting by
/// `wait`, up to `backoff.attempts` calls, then answered UNAVAILABLE
/// `ANGZARR_REASON_STORE_UNAVAILABLE` with the last failure as its cause;
/// any other is answered at once as the store's error converts.
pub async fn end_edition<E: Editions>(
    store: &E,
    name: &str,
    meta: &EventMeta,
    wait: &dyn Wait,
    backoff: Backoff,
) -> Result<u64, Coded> {
    let mut call = 1;
    loop {
        let error = match store.end_edition(name, meta).await {
            Ok(ended) => return Ok(ended),
            Err(error) => error,
        };
        if error.recovery() != Recovery::Retry {
            return Err(Coded::from(&error));
        }
        if call >= backoff.attempts {
            return Err(unavailable(&error));
        }
        wait.pause(backoff.before(call), backoff.jitter).await;
        call += 1;
    }
}

/// `error`, the store's last failure, as the call's UNAVAILABLE answer.
fn unavailable(error: &StoreError) -> Coded {
    match error {
        StoreError::Unavailable { .. } | StoreError::Lost { .. } => Coded::from(error),
        other => Coded::spec(
            AngzarrReason::StoreUnavailable,
            [(
                "cause".to_string(),
                coded_diagnostic::Diagnostic::code(other).to_string(),
            )]
            .into_iter()
            .chain(
                flat_args(other)
                    .into_iter()
                    .map(|(name, value)| (format!("cause.{name}"), value)),
            ),
        ),
    }
}

#[cfg(test)]
#[path = "editions.test.rs"]
mod tests;
