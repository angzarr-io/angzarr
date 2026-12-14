//! The caps a runtime judges by unless told otherwise.

use std::num::NonZeroU32;

/// The longest window a stale command is judged on, in events, unless the
/// runtime is told otherwise (pipeline.md §5; [`judge`](crate::rules::judge)).
pub const DEFAULT_WINDOW_CAP: u64 = 1000;

/// The race re-run cap by default (decision 14.84): ten runs, the first
/// included. A re-run happens only when another write lands between a load
/// and its append, so ten losses in a row mean a stream too hot for more
/// runs to win.
pub const DEFAULT_RACE_RUNS: NonZeroU32 = match NonZeroU32::new(10) {
    Some(runs) => runs,
    None => unreachable!(),
};

#[cfg(test)]
#[path = "caps.test.rs"]
mod tests;
