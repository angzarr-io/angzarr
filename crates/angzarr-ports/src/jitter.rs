//! Jitter: a backoff's delay moved at random either side of itself, so the
//! retries of many failures do not land together, as gRPC's connection
//! backoff moves its wait (`connection-backoff.md`: the wait plus or minus
//! up to its jitter's fraction of it). Every backoff of angzarr's jitters
//! through [`jittered`] (C-1205): the bus's retry policy, the embedded
//! kernel's retries, a host's restart backoff and the coordinators' alike.
//! It is here, in the one crate every one of them already depends on, so
//! that none takes a dependency for it.
//!
//! The randomness is the host's: each backoff is handed a draw uniform in
//! `[0, 1)` from the source its host gives, [`hasher_draw`] where it gives
//! none.

use std::time::Duration;

use crate::time::{SignedDuration, TimeLimit};

/// `base` moved by up to `jitter` (0 to 1) of itself either side, by
/// `draw` (uniform in `[0, 1)`): `base * (1 + jitter * (2 * draw - 1))`,
/// so a draw of 0 is the least (`1 - jitter` of it), one of 0.5 leaves it
/// as it is, and one near 1 is the most (`1 + jitter` of it). A `jitter`
/// or `draw` outside `[0, 1]` is the nearer end; a NaN `jitter` is none
/// and a NaN `draw` moves nothing; a delay past what a `SignedDuration` holds
/// is [`SignedDuration::MAX`].
pub fn jittered(base: impl Into<TimeLimit>, jitter: f64, draw: f64) -> SignedDuration {
    let base = Duration::from(base.into());
    let draw = match draw.is_nan() {
        true => 0.5,
        false => draw.clamp(0.0, 1.0),
    };
    let spread = 1.0 + fraction(jitter) * (2.0 * draw - 1.0);
    let moved = Duration::try_from_secs_f64(base.as_secs_f64() * spread);
    TimeLimit::from(moved.unwrap_or(Duration::MAX)).into()
}

/// A draw uniform in `[0, 1)` from the standard library's randomly keyed
/// hasher: the jitter's randomness where the host gives none. Its keys
/// come from the system's entropy where it has one; on
/// `wasm32-unknown-unknown`, which has none, std keys it from memory
/// addresses, so there a host draws its own.
pub fn hasher_draw() -> f64 {
    use std::hash::{BuildHasher, Hasher};
    let bits = std::collections::hash_map::RandomState::new()
        .build_hasher()
        .finish();
    // The top 53 bits, as a fraction: uniform in [0, 1).
    (bits >> 11) as f64 / (1u64 << 53) as f64
}

/// `x` as a fraction, 0 to 1 (outside it, the nearer end): NaN is none.
pub fn fraction(x: f64) -> f64 {
    match x.is_nan() {
        true => 0.0,
        false => x.clamp(0.0, 1.0),
    }
}

#[cfg(test)]
#[path = "jitter.test.rs"]
mod tests;
