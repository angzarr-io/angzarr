//! What a handler meets whatever its kind: a crash before its work was saved
//! (event_receiver.feature), a failure that may pass (handler_failure.feature),
//! and the facts of several handlers for one stream (handler_sources.feature).

use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;

use angzarr_embedded::angzarr_router::page_event;
use angzarr_embedded::v1::{Cover, EventPage};
use angzarr_embedded::SnapshotPolicy;

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::Delivered;
use crate::tests::business_process;
use crate::tests::handler_failure::handed_to;
use crate::tests::hosted::until;
use crate::tests::policies::reaction;
use crate::tests::policy::{bare, locked, Arm, Root};
use crate::tests::processed::Midway;
use crate::tests::projecting::inline_named;
use crate::tests::world::{sref, Coordinator};

/// The aggregate that several handlers tell of what happened.
const TOLD: &str = "fulfillment";

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // C-0838
    given(
        r#"^an "([\w-]+)" aggregate whose (\w+) lists the refusal (\w+)$"#,
        |w, c| {
            w.business(c.text(0)).declare_refusal(c.text(1), c.text(2));
            done()
        },
    ),
    given(
        r#"^a policy "(\w+)" translating from "([\w-]+)" to "([\w-]+)" that sends (\w+) on (\w+)$"#,
        |w, c| {
            let to = Root::Named("inv-7".to_string());
            let sent = reaction(c.text(4), c.text(2), c.text(3), to);
            let script = w.policy(c.text(0), c.text(1), c.text(2));
            locked(&script).reactions.push(sent);
            done()
        },
    ),
    given(
        r#"^order "([\w-]+)" holds events at sequences 0 to (\d+), and "(\w+)" has processed it to next_sequence (\d+)$"#,
        |w, c| {
            let order = w.cover("order", c.text(0));
            w.speak_of(c.text(0));
            let events = vec!["Happened"; c.arg::<usize>(1) + 1];
            w.write_untold(&order, &events, &[c.text(2)]);
            let (name, at) = (c.text(2), c.arg(3));
            let marked = w
                .hosted()
                .outside(|store| angzarr_embedded::testing::mark(store, name, sref(&order), at));
            marked.expect("the position is written");
            done()
        },
    ),
    given(
        r#"^"(\w+)" wrote its read model for the event at sequence (\d+), and the coordinator crashed before recording that$"#,
        |w, c| {
            crashed_in_the_middle(w, c.text(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^"(\w+)" is handed the events at sequences (\d+) to (\d+), each carrying its stream and sequence$"#,
        |w, c| {
            let books = locked(&w.projectors[c.text(0)].books).clone();
            let order = w.order();
            assert!(books.iter().all(|book| book.cover.as_ref() == Some(&order)));
            let pages = books.iter().flat_map(|book| &book.pages);
            let handed: Vec<u64> = pages.map(EventPage::plain_sequence).collect();
            assert_eq!(handed, (c.arg(1)..=c.arg(2)).collect::<Vec<u64>>());
            done()
        },
    ),
    then(
        r"^its record then holds the order at next_sequence (\d+)$",
        |w, c| {
            let names: Vec<String> = w.projectors.keys().cloned().collect();
            let [name] = &names[..] else {
                panic!("one projector: {names:?}");
            };
            assert_eq!(w.position(name, &w.order()), c.arg::<u64>(0));
            done()
        },
    ),
    when(
        r#"^order "([\w-]+)" and order "([\w-]+)" each record (\w+)$"#,
        |w, c| {
            if w.children.is_some() {
                business_process::each_places(w, [c.text(0), c.text(1)]);
                return done();
            }
            Box::pin(async move {
                w.begin();
                for order in [c.text(0), c.text(1)] {
                    let order = w.cover("order", order);
                    w.record(&order, c.text(2), None).await;
                }
            })
        },
    ),
    then(
        r#"^meanwhile the (?:projector|policy|reactor) "(\w+)" handles the (\w+) event of order "([\w-]+)"$"#,
        |w, c| {
            let order = w.cover("order", c.text(2));
            assert_eq!(w.position(c.text(0), &order), 1);
            assert_eq!(of_stream(w, c.text(0), &order), [c.text(1)]);
            done()
        },
    ),
    // C-1727
    given(
        r#"^an aggregate "fulfillment", its stream "([\w-]+)" awaiting stock and payment$"#,
        |w, c| {
            let stream = w.cover(TOLD, c.text(0));
            w.write(&stream, &AWAITED);
            w.written = vec![stream];
            done()
        },
    ),
    given(
        r#"^a policy "(\w+)" that answers (\w+) of "([\w-]+)" with an? (\w+) fact for (?:that stream|it)$"#,
        |w, c| {
            tells(w, (c.text(0), c.text(2)), c.text(1), c.text(3));
            done()
        },
    ),
    when(
        r#"^order "([\w-]+)" records (\w+) and payment "([\w-]+)" records (\w+), and both facts arrive at once$"#,
        |w, c| {
            Box::pin(async move {
                let order = w.cover("order", c.text(0));
                let payment = w.cover("payment", c.text(2));
                let both = [(order, c.arg(1)), (payment, c.arg(3))];
                both_at_once(w, both).await;
            })
        },
    ),
    then(
        r#"^the "fulfillment" business logic decides one of them knowing only that both were awaited, and the other knowing what the first recorded$"#,
        |w, _| {
            let [first, second] = &decided(w)[..] else {
                panic!("two decisions, one for each");
            };
            assert_eq!(known(first), AWAITED);
            let recorded = names(&w.pages(&w.written[0]));
            assert_eq!(known(second), recorded[..3]);
            assert_ne!(first.payload(), second.payload());
            done()
        },
    ),
    then(
        r"^the stream holds the events of both decisions, once each$",
        |w, _| {
            let decided = decided(w);
            let facts = decided.iter().filter_map(Delivered::payload);
            let of_both = facts.map(|fact| {
                let fact = bare(&fact);
                crate::tests::business::recorded(&fact).to_string()
            });
            let awaited = AWAITED.map(str::to_string);
            let all: Vec<String> = awaited.into_iter().chain(of_both).collect();
            assert_eq!(names(&w.pages(&w.written[0])), all);
            assert_eq!(w.letters(), []);
            done()
        },
    ),
    // C-1729
    given(
        r#"^an aggregate "fulfillment", whose stream "([\w-]+)" has no events, and which answers an? (\w+) fact with (?:an? (\w+) event|nothing)$"#,
        |w, c| {
            let stream = w.cover(TOLD, c.text(0));
            assert_eq!(w.pages(&stream), []);
            w.written = vec![stream];
            let business = w.business(TOLD);
            business.declare_fact(c.text(1));
            let events = Some(c.text(2)).filter(|event| !event.is_empty());
            let events = events.map(str::to_string).into_iter().collect();
            business.every(|answer| answer.events = Some(events));
            done()
        },
    ),
    when(
        r#"^the policy "(\w+)" sends that stream an? (\w+) fact first$"#,
        |w, c| {
            Box::pin(async move {
                let (source, event) = tells_of(c.text(0));
                tells(w, (c.text(0), source), event, c.text(1));
                w.begin();
                let source = w.cover(source, "source-1");
                w.record(&source, event, None).await;
            })
        },
    ),
    then(
        r#"^the "fulfillment" business logic is given the fact with an empty state$"#,
        |w, _| {
            given_an_empty_state(w, 1);
            done()
        },
    ),
    then(r"^that stream holds (\w+), its first event$", |w, c| {
        assert_eq!(names(&w.pages(&w.written[0])), [c.text(0)]);
        done()
    }),
    then(
        r"^that stream holds nothing, and the next fact is given with an empty state too$",
        |w, _| {
            Box::pin(async move {
                assert_eq!(w.pages(&w.written[0]), []);
                let def = w.policies.last().expect("a policy");
                let (source, event) = tells_of(&def.name);
                let source = w.cover(source, "source-1");
                w.record(&source, event, None).await;
                given_an_empty_state(w, 2);
            })
        },
    ),
    then(
        r#"^nothing is dead-lettered, and the position of the policy "(\w+)" passes the event that it answered$"#,
        |w, c| {
            assert_eq!(w.letters(), []);
            let source = w.cover(tells_of(c.text(0)).0, "source-1");
            let end = w.pages(&source).len() as u64;
            assert_eq!(w.position(c.text(0), &source), end);
            done()
        },
    ),
];

/// What the stream that awaits both holds.
const AWAITED: [&str; 2] = ["StockAwaited", "PaymentAwaited"];

// ------------------------------------------------------------------- a crash

/// The projector `name` is at the event at `at` that an operator had it handed,
/// its read model written, when the process ends.
fn crashed_in_the_middle(w: &mut Coordinator, name: &str, at: u64) {
    let order = w.order();
    w.business("order").sent("RecordHappened");
    w.caught.inline = true;
    let midway = Arc::<Midway>::default();
    *locked(&w.projectors[name].pauses) = Some(Arc::clone(&midway));
    let books = Arc::clone(&w.projectors[name].books);
    let running = w.started();
    running.block_on("the projector is at it", midway.reached.notified());
    w.hosted().crash();
    let handed = std::mem::take(&mut *locked(&books));
    let handed: Vec<u64> = (handed.iter().flat_map(|book| &book.pages))
        .map(EventPage::plain_sequence)
        .collect();
    assert_eq!(handed, [at], "its read model has it");
    assert_eq!(w.position(name, &order), at, "its record does not");
}

/// The events of `stream` that `name` was handed.
fn of_stream(w: &Coordinator, name: &str, stream: &Cover) -> Vec<String> {
    let _registered = inline_named(w, name);
    let handed = handed_to(w, name).into_iter();
    let of_it = handed.filter(|(of, _)| of == stream);
    of_it.map(|(_, event)| event).collect()
}

// ----------------------------------------------- facts of several handlers

/// The policy `name` of `source` tells the stream that awaits it of each
/// `event`, by a `fact`.
fn tells(w: &mut Coordinator, (name, source): (&str, &str), event: &str, fact: &str) {
    let to = w.written[0].root.clone().expect("a root").to_string();
    w.business(TOLD).declare_fact(fact);
    let mut told = reaction(event, TOLD, fact, Root::Named(to));
    told.arm = Arm::Fact;
    let script = w.policy(name, source, TOLD);
    locked(&script).reactions.push(told);
}

/// Of which aggregate's event a policy tells, by its name.
fn tells_of(policy: &str) -> (&'static str, &'static str) {
    match policy {
        "OrderToFulfillment" => ("order", "OrderPlaced"),
        "PaymentToFulfillment" => ("payment", "PaymentCaptured"),
        other => panic!("no such policy: {other}"),
    }
}

/// Each source records its event, and business logic is still at the first
/// policy's fact when the second policy has answered with its own.
async fn both_at_once(w: &mut Coordinator, both: [(Cover, String); 2]) {
    let books: Vec<_> = (both.iter())
        .map(|(source, event)| w.command(source, &format!("Record{event}")))
        .collect();
    let to = w.written[0].root.clone().expect("a root");
    let hold = w.business(TOLD).hangs_on(vec![to]);
    // Its history is handed whole, not as a snapshot.
    w.snapshots = Some(SnapshotPolicy::every(NonZeroU64::MAX));
    w.hosted().room = NonZeroUsize::new(8);
    w.started();
    w.hosted().settles = false;
    let scripts = [0, 1].map(|n| Arc::clone(&w.policies[n].script));
    for (n, book) in books.into_iter().enumerate() {
        w.handle(book).await;
        assert_eq!(w.answer().delivery(), Some("APPLIED"), "{:?}", w.answer());
        until("its policy answers", || {
            locked(&scripts[n]).sources.len() == 1
        });
        until("a fact is at the logic", || hold.blocked() > 0);
    }
    hold.let_go();
    w.hosted().settles = true;
    w.settled();
}

/// The decisions that were recorded, in order: business logic is asked again of
/// a fact whose stream took another event meanwhile, and its last word counts.
/// Who has it asked again is no matter of the scenario's: the call that lost the
/// race, or, if that call failed, the handler, which sends its policy's answer
/// again. Either way the first decision counts for nothing.
fn decided(w: &mut Coordinator) -> Vec<Delivered> {
    let mut kept: Vec<Delivered> = Vec::new();
    for one in w.business(TOLD).delivered() {
        kept.retain(|other| other.payload() != one.payload());
        kept.push(one);
    }
    kept
}

/// The names of `pages`' events.
fn names(pages: &[EventPage]) -> Vec<String> {
    pages.iter().filter_map(page_event).map(bare).collect()
}

/// The events that business logic decided `delivered` on.
fn known(delivered: &Delivered) -> Vec<String> {
    delivered.history().map_or(Vec::new(), |h| names(&h.pages))
}

/// Business logic was handed a fact `times`, each with no event and no
/// snapshot.
fn given_an_empty_state(w: &mut Coordinator, times: usize) {
    let stream = w.written[0].clone();
    let delivered = w.business(TOLD).delivered();
    assert_eq!(delivered.len(), times);
    for fact in delivered {
        assert!(fact.is_fact() && fact.cover() == Some(stream.clone()));
        let history = fact.history().cloned().unwrap_or_default();
        assert_eq!(history.pages, []);
        assert_eq!(history.snapshot, None);
        let Delivered::Record(request) = &fact else {
            panic!("a fact: {fact:?}");
        };
        assert_eq!(Some(&request.history), fact.history());
    }
    assert_eq!(
        w.stored_snapshot(&stream).is_some(),
        !w.pages(&stream).is_empty()
    );
}
