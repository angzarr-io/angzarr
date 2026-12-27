//! A policy's failure on an event it reacts to, dead-lettered: what the
//! dead letter carries (the trigger, its one why, its retries, the
//! component), never rendered text. A dead letter is kept by the store;
//! "published to angzarr.dlq.{aggregate}" is its stream's aggregate.

use angzarr_embedded::Letter;

use crate::tests::answer::status;
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::outcomes::reason_of;
use crate::tests::policy::{internal, locked};
use crate::tests::projecting::run_inline;
use crate::tests::world::Coordinator;

/// The dead letter of the policy the scenario declared last.
fn the_letter(w: &Coordinator) -> Letter {
    let policy = &w.policies.last().expect("a policy").name;
    let letters = w.letters();
    let mut of_it = letters.iter().filter(|letter| letter.handler == *policy);
    let letter = of_it.next().expect("a dead letter").clone();
    assert_eq!(of_it.next(), None, "one: {letters:?}");
    letter
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r"^a runtime whose DLQ holds these dead letters:$",
        |w, c| {
            let table = c.step.table.as_ref().expect("a table of dead letters");
            let rows = table.rows[1..].to_vec();
            Box::pin(async move {
                for row in rows {
                    holds(w, &row).await;
                }
            })
        },
    ),
    // What it logs is its own: no error it answers carries it.
    given(
        r#"^a policy "(\w+)" that fails on every OrderCreated event with its own code (\w+) and arg (\w+) "([^"]+)", and logs "[^"]+" for itself$"#,
        |w, c| {
            let script = w.policy(c.text(0), "order", "inventory");
            let mut error = internal(c.text(1));
            error.args = [(c.arg(2), c.arg(3))].into();
            locked(&script).fails = Some(error);
            done()
        },
    ),
    when(r#"^order "([\w-]+)" records an (\w+) event$"#, |w, c| {
        Box::pin(async move {
            let cover = w.cover("order", c.text(0));
            w.record(&cover, c.text(1), None).await;
        })
    }),
    then(
        r"^the reason of the dead letter is (\w+) with (arg .*)$",
        |w, c| {
            has(reason_of(&the_letter(w)), c.text(0), c.text(1));
            done()
        },
    ),
    then(
        r"^nothing is dead-lettered for the chain's depth$",
        |w, _| {
            none_published(w);
            done()
        },
    ),
    then(
        r#"^no field of the dead letter carries the text "([^"]+)"$"#,
        |w, c| {
            no_text(w, c.arg(0));
            done()
        },
    ),
];

/// The dead letters a scenario starts with: each handler cannot answer now, and
/// a projector goes on so, on that order alone.
async fn holds(w: &mut Coordinator, row: &[String]) {
    let words = |text: &str| crate::tests::policies::quoted(text);
    let mut why = internal(&row[3]);
    why.code = status("UNAVAILABLE");
    let handler = &words(&row[1])[0];
    let order = &words(&row[2])[0];
    let cover = w.cover("order", order);
    let policy = row[1].starts_with("the policy");
    if policy {
        let script = w.policy(handler, "order", "inventory");
        locked(&script).fails = Some(why);
    } else {
        run_inline(w, handler, "order").sticks_on(&cover, Some(why));
    }
    w.record(&cover, "OrderPlaced", None).await;
    if policy {
        locked(&w.policy(handler, "order", "inventory")).fails = None;
    }
    let id = row[0].parse().expect("an id");
    crate::tests::dead_letter_queue::numbered(w, id, (handler, &cover));
}

fn none_published(w: &mut Coordinator) {
    assert_eq!(w.letters(), []);
}

/// The args a step lists after a code: `arg name "value"` (quoted, checked
/// equal), `arg name VALUE` (bare, checked equal) and `arg name` (present).
fn listed_args(text: &str) -> Vec<(String, Option<String>)> {
    let mut args = Vec::new();
    for part in text.split("arg ").skip(1) {
        let part = part
            .trim()
            .trim_end_matches(',')
            .trim_end_matches(" and")
            .trim();
        let mut words = part.splitn(2, ' ');
        let name = words.next().unwrap_or_default().trim_end_matches(',');
        let value = words
            .next()
            .map(|v| v.trim().trim_end_matches(',').trim_end_matches(" and"))
            .map(|v| v.trim().trim_matches('"').to_string())
            .filter(|v| !v.is_empty());
        args.push((name.to_string(), value));
    }
    args
}

/// `diagnostic` has `code` and the args `rest` lists.
pub(crate) fn has(diagnostic: Option<&angzarr_embedded::v1::Diagnostic>, code: &str, rest: &str) {
    let diagnostic = diagnostic.expect("a reason");
    assert_eq!(diagnostic.code, code, "{diagnostic:?}");
    let flat: std::collections::BTreeMap<String, String> =
        diagnostic.flat_args().into_iter().collect();
    for (name, value) in listed_args(rest) {
        let given = flat
            .get(&name)
            .unwrap_or_else(|| panic!("no {name} in {diagnostic:?}"));
        if let Some(value) = value {
            assert_eq!(given, &value, "{name} of {diagnostic:?}");
        }
    }
}

fn no_text(w: &mut Coordinator, text: String) {
    let letter = format!("{:?}", the_letter(w));
    assert!(!letter.contains(&text), "{letter}");
}
