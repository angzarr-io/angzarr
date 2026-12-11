//! A rule's failure: the spec's reason key and its args.

use angzarr_proto::v1::AngzarrReason;

/// What a rule found wrong: the spec's reason key `reason` and its named
/// `args`, in the order the spec lists them. The runtime answers it as its
/// own error under that key, at the status the key's option declares
/// (decision 14.65).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Verdict {
    /// The spec's reason key.
    pub reason: AngzarrReason,
    /// The key's args, by name.
    pub args: Vec<(String, String)>,
}

impl Verdict {
    /// The key `reason` with `args`, each a name and its value.
    pub fn of<const N: usize>(reason: AngzarrReason, args: [(&str, String); N]) -> Self {
        Verdict {
            reason,
            args: (args.into_iter())
                .map(|(name, value)| (name.to_string(), value))
                .collect(),
        }
    }
}

#[cfg(test)]
#[path = "verdict.test.rs"]
mod tests;
