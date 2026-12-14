//! Declarations written as data, for the rules' tests: what one aggregate,
//! `agg`, declares.

use crate::rules::Declarations;

/// `agg`'s declarations: each command's refusals, each input's emits and
/// the commuting pairs.
#[derive(Default)]
pub(crate) struct Declared {
    pub(crate) refuses: Vec<(&'static str, &'static str)>,
    pub(crate) emits: Vec<(&'static str, &'static str)>,
    pub(crate) commuting: Vec<(&'static str, &'static str)>,
}

impl Declarations for Declared {
    fn declares_refusal(&self, aggregate: &str, command: &str, refusal: &str) -> bool {
        aggregate == "agg" && self.refuses.contains(&(command, refusal))
    }

    fn undeclared_event<'e>(
        &self,
        aggregate: &str,
        input: &str,
        _fact: bool,
        events: impl IntoIterator<Item = &'e str>,
    ) -> Option<(String, String)> {
        let mut events = events.into_iter();
        if aggregate != "agg" {
            return events.next().map(|e| ("none".to_string(), e.to_string()));
        }
        (events.find(|event| !self.emits.contains(&(input, *event))))
            .map(|e| ("agg".to_string(), e.to_string()))
    }

    fn commute(&self, aggregate: &str, a: &str, b: &str) -> bool {
        aggregate == "agg" && self.commuting.contains(&(a, b))
    }
}

/// `names` as owned strings.
pub(crate) fn names(names: &[&str]) -> Vec<String> {
    names.iter().map(|n| n.to_string()).collect()
}

/// The pair `(a, b)`, owned.
pub(crate) fn pair(a: &str, b: &str) -> (String, String) {
    (a.to_string(), b.to_string())
}
