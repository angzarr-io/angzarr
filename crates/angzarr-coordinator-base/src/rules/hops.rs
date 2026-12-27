//! How far a chain of reactions may go: a message's hop count is its causation
//! depth, 0 for a client's command and an outside fact, and one more than its
//! cause's for what a handler sends (identity-and-streams.md section 6.3).

use std::num::NonZeroU32;

use angzarr_proto::v1::{reason_args as args, AngzarrReason, Produced};

use super::Verdict;

/// How many hops a message may be from what began its chain, unless the platform
/// says otherwise: what RFC 5321, section 6.3, has mail servers count to at least.
pub const DEFAULT_MAX_HOPS: NonZeroU32 = match NonZeroU32::new(100) {
    Some(hops) => hops,
    None => unreachable!(),
};

/// A message of type `output_type` that a handler sends, stamped `produced`: at most
/// `limit` hops from what began its chain, or its handler's bug,
/// `ANGZARR_REASON_HOP_COUNT_EXCEEDED` naming the handler, the type and the limit.
pub fn hops(produced: &Produced, output_type: &str, limit: NonZeroU32) -> Result<(), Verdict> {
    if produced.depth <= limit.get() {
        return Ok(());
    }
    Err(Verdict::of(
        AngzarrReason::HopCountExceeded,
        [
            (args::COMPONENT, produced.component.clone()),
            (args::OUTPUT_TYPE, output_type.to_string()),
            (args::LIMIT, limit.to_string()),
        ],
    ))
}

#[cfg(test)]
#[path = "hops.test.rs"]
mod tests;
