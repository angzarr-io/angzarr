//! Upcast splits (decision 14.123; docs/design/upcasting.md §5 to §7): an
//! upcaster's answer to a stream's pages put in the place of the pages it
//! answers, held to the contract. Every requested event is answered once,
//! whole or split into parts `0..count` with the count on part 0 alone, and
//! nothing else is answered; the parts take the stored event's place,
//! consecutive and in part order, each keeping its stored meta. Every
//! runtime that upcasts splices here: the coordinators and the in-process
//! kernel alike.

use std::collections::BTreeMap;

use prost_types::Any;

use crate::v1::event_page::Body;
use crate::v1::{EventPage, Sequence};

/// How an upcaster's answer breaks the contract (upcasting.md §5, §6).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RuleProblem {
    /// A requested event (or the lone payload) has no answer.
    Unanswered,
    /// An answer for something not requested.
    Unrequested,
    /// The same part answered twice.
    Repeated,
    /// A split's parts are not 0, 1, ... with none missing.
    PartsNotContiguous,
    /// The part count is not on part 0 alone, or not the number of parts
    /// (an unsplit event carries none).
    CountMismatch,
}

impl RuleProblem {
    /// As an arg.
    pub fn as_str(&self) -> &'static str {
        match self {
            RuleProblem::Unanswered => "unanswered",
            RuleProblem::Unrequested => "unrequested",
            RuleProblem::Repeated => "repeated",
            RuleProblem::PartsNotContiguous => "parts-not-contiguous",
            RuleProblem::CountMismatch => "count-mismatch",
        }
    }
}

/// An answer that breaks the contract: the answer or the stored event it
/// is about (`at`), and how.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Unspliced {
    pub at: Sequence,
    pub problem: RuleProblem,
}

fn unspliced(at: Sequence, problem: RuleProblem) -> Unspliced {
    Unspliced { at, problem }
}

/// One stored event's answer: its parts by part number, the count part 0
/// carries, and whether a part other than 0 carries one.
#[derive(Default)]
struct Parts {
    by_sub: BTreeMap<u32, Any>,
    count: Option<u32>,
    stray_count: bool,
}

/// `answers`, each a payload keyed by the identity of the page it is or is
/// a part of, put in the place of the event pages of `pages`. A framework
/// meta-event or an empty page stays as it was, and an answer under its
/// sequence is passed over.
pub fn splice(
    pages: &[EventPage],
    answers: impl IntoIterator<Item = (Sequence, Any)>,
) -> Result<Vec<EventPage>, Unspliced> {
    let events: BTreeMap<u64, &EventPage> = pages
        .iter()
        .filter(|page| matches!(page.body, Some(Body::Event(_))))
        .map(|page| (page.plain_sequence(), page))
        .collect();
    let mut answered: BTreeMap<u64, Parts> = BTreeMap::new();
    for (at, payload) in answers {
        if !events.contains_key(&at.sequence) {
            if pages
                .iter()
                .any(|page| page.plain_sequence() == at.sequence)
            {
                continue;
            }
            return Err(unspliced(at, RuleProblem::Unrequested));
        }
        add_part(answered.entry(at.sequence).or_default(), at, payload)?;
    }
    let mut out = Vec::with_capacity(pages.len());
    for page in pages {
        match events.get(&page.plain_sequence()) {
            Some(_) => out.extend(parts_of(page, answered.remove(&page.plain_sequence()))?),
            None => out.push(page.clone()),
        }
    }
    Ok(out)
}

/// `payload`, part `at` of its stored event, added to `parts`.
fn add_part(parts: &mut Parts, at: Sequence, payload: Any) -> Result<(), Unspliced> {
    if parts.by_sub.insert(at.sub, payload).is_some() {
        return Err(unspliced(at, RuleProblem::Repeated));
    }
    match (at.sub, at.sub_count) {
        (0, count) => parts.count = count,
        (_, Some(_)) => parts.stray_count = true,
        (_, None) => {}
    }
    Ok(())
}

/// `page` as its answered parts: one page per part, in part order, each
/// with the page's meta.
fn parts_of(page: &EventPage, parts: Option<Parts>) -> Result<Vec<EventPage>, Unspliced> {
    let sequence = page.plain_sequence();
    let at = Sequence::at(sequence);
    let parts = parts.ok_or(unspliced(at, RuleProblem::Unanswered))?;
    let len = parts.by_sub.len() as u32;
    if parts.by_sub.keys().copied().ne(0..len) {
        return Err(unspliced(at, RuleProblem::PartsNotContiguous));
    }
    let count_agrees = match parts.count {
        None => len == 1,
        Some(count) => count == len && len > 1,
    };
    if !count_agrees || parts.stray_count {
        return Err(unspliced(at, RuleProblem::CountMismatch));
    }
    Ok(parts
        .by_sub
        .into_iter()
        .map(|(sub, payload)| EventPage {
            sequence: Some(Sequence {
                sequence,
                sub,
                sub_count: (sub == 0).then_some(parts.count).flatten(),
            }),
            body: Some(Body::Event(payload)),
            ..page.clone()
        })
        .collect())
}

#[cfg(test)]
#[path = "split.test.rs"]
mod tests;
