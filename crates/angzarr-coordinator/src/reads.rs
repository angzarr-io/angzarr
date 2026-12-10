//! The read half's typed absence.

use crate::{Reach, Served};

/// A coordinator with no read half: what the edge is generic over where a
/// frontend serves commands alone. The reads engine's trait is implemented
/// for it where that engine is linked.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NoReads;

/// A coordinator with no read half serves no aggregate.
impl Served for NoReads {
    fn reach(&self, aggregate: &str) -> Reach {
        let _ = aggregate;
        Reach::None
    }
}

#[cfg(test)]
#[path = "reads.test.rs"]
mod tests;
