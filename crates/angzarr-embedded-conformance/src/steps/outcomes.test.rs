//! Thens about what came of the inputs: each caller's answer (its status,
//! reason key and args, or its outcome), the events persisted, and what was
//! dead-lettered and alerted.

use std::collections::BTreeMap;

use angzarr_embedded::v1::angzarr_dead_letter::{Payload, Why};
use angzarr_embedded::v1::AngzarrDeadLetter;
use angzarr_embedded::{type_name, Answer, Handled};

use crate::tests::answer::status;
use crate::tests::bind::{done, then, Binding, Captures as _};
use crate::tests::world::Coordinator;

/// The `name "value"` args a step lists, and a `refusal_type X` (or
/// `refusal_type naming X`) it names, unquoted.
pub(crate) fn named(text: &str) -> BTreeMap<String, String> {
    // `..., its cause ANGZARR_REASON_X with attempts "3"`: the cause's key,
    // and the args after it its own (`cause.attempts`).
    if let Some((before, after)) = text.split_once("cause ANGZARR_REASON_") {
        let (key, rest) = after.split_once(' ').unwrap_or((after, ""));
        let mut args = named(before);
        args.insert("cause".to_string(), format!("ANGZARR_REASON_{key}"));
        for (name, value) in named(&format!(" {rest}")) {
            args.insert(format!("cause.{name}"), value);
        }
        return args;
    }
    let mut args = BTreeMap::new();
    for arg in ["refusal_type", "input_type", "event_type"] {
        let Some(after) = text.split(&format!("{arg} ")).nth(1) else {
            continue;
        };
        let name = after.trim_start_matches("naming ");
        let name = name
            .split([' ', ','])
            .next()
            .unwrap_or_default()
            .trim_matches('"');
        if !name.is_empty() {
            args.insert(arg.to_string(), name.to_string());
        }
    }
    let mut rest = text;
    while let Some(open) = rest.find(" \"") {
        let name = rest[..open].rsplit([' ', ',']).next().unwrap_or_default();
        let after = &rest[open + 2..];
        let close = after.find('"').expect("a closing quote");
        args.insert(name.to_string(), after[..close].to_string());
        rest = &after[close + 1..];
    }
    args
}

/// The args a step lists, as [`named`] reads them, but its `stream`
/// named as a scenario names one (`stream the stream of order "order-1"`,
/// `stream "table" "t-1"`, `stream wallet "p-1"`, `stream "order-1"` for an
/// order), as the reason's arg spells it (decision 14.65): in the
/// scenario's edition, or apart from it where the step lists the
/// `edition` arg.
pub(crate) fn args_of(w: &Coordinator, text: &str) -> BTreeMap<String, String> {
    let Some((before, after)) = text.split_once("stream ") else {
        return named(text);
    };
    let quoted: Vec<&str> = after.split('"').collect();
    // After the stream phrase: what follows its last quoted word.
    let (aggregate, root, rest) = if let Some(order) = after.strip_prefix("the stream of order \"")
    {
        let (root, rest) = order.split_once('"').expect("a closing quote");
        ("order".to_string(), root.to_string(), rest)
    } else if after.starts_with('"') && quoted.get(2).is_some_and(|gap| *gap == " ") {
        let rest = after.splitn(5, '"').nth(4).unwrap_or_default();
        (quoted[1].to_string(), quoted[3].to_string(), rest)
    } else if after.starts_with('"') {
        let rest = after.splitn(3, '"').nth(2).unwrap_or_default();
        ("order".to_string(), quoted[1].to_string(), rest)
    } else if let Some((aggregate, quote)) = after.split_once(" \"") {
        if aggregate.contains(' ') {
            return named(text);
        }
        let (root, rest) = quote.split_once('"').expect("a closing quote");
        (aggregate.to_string(), root.to_string(), rest)
    } else {
        return named(text);
    };
    let edition = match edition_named(rest) {
        true => None,
        false => w.edition.clone(),
    };
    let cover = angzarr_embedded::v1::Cover {
        edition,
        ..w.cover(&aggregate, &root)
    };
    let mut args = named(&format!("{before}{rest}"));
    args.insert("stream".to_string(), crate::tests::streams::text(&cover));
    args
}

/// Whether a step's text lists the arg `edition "E"`.
fn edition_named(text: &str) -> bool {
    text.contains("edition \"")
}

/// Whether a step says the input persisted nothing.
fn says_nothing_persisted(text: &str) -> bool {
    text.contains("nothing is persisted") || text.contains("persists nothing")
}

/// The last answer is a refusal under `status_name` with `reason` and at
/// least `args`.
fn assert_refused(
    w: &Coordinator,
    status_name: &str,
    reason: &str,
    args: &BTreeMap<String, String>,
) {
    let answer = w.answer();
    assert_eq!(answer.status(), Some(status(status_name)), "{answer:?}");
    assert_eq!(answer.reason(), Some(reason), "{answer:?}");
    for (name, value) in args {
        let given = answer.arg(name).unwrap_or_default();
        assert!(names(given, value), "{name} of {answer:?}");
    }
}

/// Whether `given` is `value`: a type named by its full or its bare
/// name, and a list of types (`ItemAdded, OrderNoteAdded`) item by item.
fn names(given: &str, value: &str) -> bool {
    let one = |g: &str, v: &str| g == v || g.ends_with(&format!(".{v}"));
    let (given, value): (Vec<&str>, Vec<&str>) =
        (given.split(", ").collect(), value.split(", ").collect());
    given.len() == value.len() && given.iter().zip(&value).all(|(g, v)| one(g, v))
}

pub(crate) fn assert_nothing_persisted(w: &Coordinator) {
    let cover = w.order();
    assert!(w.persisted(&cover).is_empty(), "{:?}", w.persisted(&cover));
}

/// The types of the order stream's events persisted since the first when.
fn persisted_types(w: &Coordinator) -> Vec<(u64, String)> {
    w.persisted(&w.order())
        .into_iter()
        .map(|page| {
            let url = angzarr_embedded::angzarr_router::page_event(&page)
                .map(|event| event.type_url.clone())
                .unwrap_or_default();
            let name = type_name(&url)
                .rsplit('.')
                .next()
                .unwrap_or_default()
                .to_string();
            (page.plain_sequence(), name)
        })
        .collect()
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    then(
        r"^no events are persisted and no snapshot is stored$",
        |w, _| {
            nothing_persisted_no_snapshot(w);
            done()
        },
    ),
    then(
        r"^(?:no events are persisted|nothing is persisted|the (?:\w+ )?(?:command|fact|step|input|reaction) persists nothing)$",
        |w, _| {
            nothing_persisted(w);
            done()
        },
    ),
    then(
        r"^(?:the command succeeds and )?an? (\w+) event is persisted at sequence (\d+)$",
        |w, c| {
            persisted_at(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(r"^exactly one (\w+) event is persisted$", |w, c| {
        exactly_one(w, c.arg(0));
        done()
    }),
    then(
        r"^the command fails (\w+) and nothing is persisted$",
        |w, c| {
            fails_persisting_nothing(w, c.arg(0));
            done()
        },
    ),
    then(
        r"^the (command|reaction) fails (\w+) with reason (\w+)(.*)$",
        |w, c| {
            fails_with_reason(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    then(
        r"^the (?:caller|client|sender) is answered (\w+) with reason (\w+)(.*)$",
        |w, c| {
            answered_with_reason(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r"^the caller is answered (?:with delivery )?DUPLICATE (?:with|and) the (\w+) event at sequence (\d+)$",
        |w, c| {
            duplicate(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r"^the second delivery (?:returns|answers delivery DUPLICATE with) the events of the first$",
        |w, _| {
            second_returns_first(w);
            done()
        },
    ),
    then(
        r"^nothing is dead-lettered(?: and no alert is raised)?$",
        |w, _| {
            nothing_dead_lettered(w);
            done()
        },
    ),
    then(
        r"^the (?:command|fact|reaction) is dead-lettered(.*?)(?:, and an alert is raised| and alerted)$",
        |w, c| {
            dead_lettered(w, c.arg(0));
            done()
        },
    ),
];

fn nothing_persisted_no_snapshot(w: &mut Coordinator) {
    assert_nothing_persisted(w);
    let cover = w.order();
    assert!(
        w.stored_snapshot(&cover).is_none(),
        "{:?}",
        w.stored_snapshot(&cover)
    );
}

fn nothing_persisted(w: &mut Coordinator) {
    assert_nothing_persisted(w);
}

fn persisted_at(w: &mut Coordinator, name: String, sequence: u64) {
    assert!(
        persisted_types(w).contains(&(sequence, name)),
        "{:?}",
        persisted_types(w)
    );
}

fn exactly_one(w: &mut Coordinator, name: String) {
    let types = persisted_types(w);
    assert_eq!(
        types.iter().filter(|(_, n)| *n == name).count(),
        1,
        "{types:?}"
    );
}

/// The answer's status is `status_name`.
fn fails_with_status(w: &mut Coordinator, status_name: String) {
    assert_eq!(
        w.answer().status(),
        Some(status(&status_name)),
        "{:?}",
        w.answer()
    );
}

fn fails_persisting_nothing(w: &mut Coordinator, status_name: String) {
    fails_with_status(w, status_name);
    assert_nothing_persisted(w);
}

fn fails_with_reason(
    w: &mut Coordinator,
    input: String,
    status_name: String,
    reason: String,
    rest: String,
) {
    let _ = input;
    assert_refused(w, &status_name, &reason, &args_of(w, &rest));
    if says_nothing_persisted(&rest) {
        assert_nothing_persisted(w);
    }
}

pub(crate) fn answered_with_reason(
    w: &mut Coordinator,
    status_name: String,
    reason: String,
    rest: String,
) {
    let mut args = args_of(w, &rest);
    if rest.contains("its stream and sequence empty") {
        args.extend(["stream", "sequence"].map(|name| (name.to_string(), String::new())));
    }
    assert_refused(w, &status_name, &reason, &args);
    if rest.contains("with no wait before it") {
        assert!(w.waits.waited().is_empty(), "{:?}", w.waits.waited());
    }
}

fn duplicate(w: &mut Coordinator, name: String, sequence: u64) {
    let (_, result) = w.handled.last().expect("an input was handled");
    let Ok(Answer::Accepted(Handled::Duplicate(book, _))) = result else {
        panic!("a duplicate, not {result:?}");
    };
    let pages: Vec<_> = book
        .pages
        .iter()
        .map(|p| {
            (
                p.plain_sequence(),
                angzarr_embedded::angzarr_router::page_event(p)
                    .map(|a| a.type_url.clone())
                    .unwrap_or_default(),
            )
        })
        .collect();
    assert_eq!(pages.len(), 1, "{pages:?}");
    assert_eq!(pages[0].0, sequence);
    assert!(pages[0].1.ends_with(&format!(".{name}")), "{pages:?}");
}

fn second_returns_first(w: &mut Coordinator) {
    let [(_, first), (_, second)] = &w.handled[..] else {
        panic!("two deliveries, not {}", w.handled.len());
    };
    let Ok(Answer::Accepted(first)) = first else {
        panic!("the first applied, not {first:?}");
    };
    let first = first.books();
    let Ok(Answer::Accepted(Handled::Duplicate(book, _))) = second else {
        panic!("the second a duplicate");
    };
    let first_pages: Vec<_> = first.iter().flat_map(|b| b.pages.clone()).collect();
    assert_eq!(first_pages, book.pages);
}

/// The dead letters the log was given.
fn letters(w: &Coordinator) -> Vec<AngzarrDeadLetter> {
    w.log.letters()
}

fn nothing_dead_lettered(w: &mut Coordinator) {
    assert!(letters(w).is_empty(), "{:?}", letters(w));
    assert!(w.alerts().is_empty());
}

/// `the fact is dead-lettered with reason R, its args, and an alert is
/// raised`; `... as rejected_command`; `..., its reason the handler
/// failure's key` (the failure business code answered,
/// `TIMEOUT_HANDLER_FAILED` in the process manager's script).
fn dead_lettered(w: &mut Coordinator, text: String) {
    let letters = letters(w);
    let reason = text
        .split("with reason ")
        .nth(1)
        .and_then(|r| r.split([' ', ',']).next())
        .map(str::to_string);
    let letter = match &reason {
        Some(reason) => letters
            .iter()
            .find(|l| reason_of(l).is_some_and(|r| r.code == *reason))
            .unwrap_or_else(|| panic!("no dead letter of {reason}: {letters:?}")),
        None => letters.last().unwrap_or_else(|| panic!("a dead letter")),
    };
    if text.contains("as rejected_events") {
        assert!(
            matches!(letter.payload, Some(Payload::RejectedEvents(_))),
            "{letter:?}"
        );
    }
    if text.contains("as rejected_command") {
        assert!(
            matches!(letter.payload, Some(Payload::RejectedCommand(_))),
            "{letter:?}"
        );
    }
    let why = reason_of(letter).expect("a reason");
    if text.contains("its reason the handler failure's key") {
        assert!(why.code.ends_with("TIMEOUT_HANDLER_FAILED"), "{letter:?}");
    }
    let rest = match &reason {
        Some(reason) => text
            .split(reason.as_str())
            .nth(1)
            .unwrap_or_default()
            .to_string(),
        None => text.clone(),
    };
    let flat: std::collections::BTreeMap<String, String> = why.flat_args().into_iter().collect();
    for (name, value) in named(&rest) {
        let arg = flat
            .get(&name)
            .unwrap_or_else(|| panic!("no {name} in {letter:?}"));
        // A type is named by its bare name: `AddItem` for orders.v1.AddItem.
        assert!(
            arg == &value || arg.ends_with(&format!(".{value}")),
            "{name} of {letter:?}"
        );
    }
    assert!(!w.alerts().is_empty(), "an alert");
}

/// A dead letter's why, if it is a reason (decision 14.101).
pub(crate) fn reason_of(letter: &AngzarrDeadLetter) -> Option<&angzarr_embedded::v1::Diagnostic> {
    match &letter.why {
        Some(Why::Reason(reason)) => Some(reason),
        _ => None,
    }
}
