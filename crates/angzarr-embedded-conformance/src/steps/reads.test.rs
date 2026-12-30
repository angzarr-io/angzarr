//! What a reader of one stream is given (temporal_query.feature): a client's
//! query, in all its selections, and the platform's own load. Nothing that a
//! reader does changes what is read, and no handler hears of it.

use angzarr_embedded::angzarr_ports::tombstone;
use angzarr_embedded::angzarr_router::page_event;
use angzarr_embedded::v1::{EventPage, Sequence, Snapshot};
use angzarr_proto_status::from_status;
use angzarr_proto_transport_distributed::v1::temporal_query::PointInTime;
use angzarr_proto_transport_distributed::v1::{query, SequenceRange};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::deletes::deletes;
use crate::tests::policy::{bare, locked};
use crate::tests::projecting::run_inline;
use crate::tests::queries::{aggregate_snapshot, app_of, as_of, pages, query_of, runtime};
use crate::tests::upcasting::Keying;
use crate::tests::world::Coordinator;

/// The handler of the orders that no read may call.
const HANDLER: &str = "OrderSummary";

/// What a stream holds, its snapshot, and where its handler stands.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Before {
    pages: Vec<EventPage>,
    snapshot: Option<Snapshot>,
    position: u64,
}

/// The order's stream as it is now.
fn now(w: &Coordinator) -> Before {
    let order = w.order();
    Before {
        pages: w.pages(&order),
        snapshot: w.stored_snapshot(&order),
        position: w.position(HANDLER, &order),
    }
}

/// The scenario's order from here on: a handler follows it, and what it is is
/// kept.
fn followed(w: &mut Coordinator) {
    run_inline(w, HANDLER, "order");
    w.apps.before = Some(now(w));
}

/// The stream is as it was, and its handler was given nothing.
fn unchanged(w: &Coordinator) {
    assert_eq!(Some(now(w)), w.apps.before);
    assert_eq!(*locked(&w.projecting[0].handed), []);
}

/// What `part` words, as a client asks for it.
fn selection(part: &str) -> Option<query::Selection> {
    let mut numbers = part.split(' ').filter_map(|word| word.parse::<u64>().ok());
    let mut next = || numbers.next().map(Sequence::at);
    if let Some((_, time)) = part.split_once("up to time ") {
        let time = time.trim_matches('"').parse();
        return as_of(PointInTime::AsOfTime(time.expect("an RFC 3339 instant")));
    }
    let range = match part {
        "all of it" => return None,
        up_to if up_to.starts_with("up to") => {
            return as_of(PointInTime::AsOfSequence(next().expect("a sequence")));
        }
        _ => SequenceRange {
            lower: next(),
            // The first that is not asked for.
            upper: next().map(|last| Sequence::at(last.sequence + 1)),
        },
    };
    Some(query::Selection::Range(range))
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^another "order" stream has events of its own$"#,
        |w, _| {
            let other = w.cover("order", "another");
            w.write(&other, &["ItemAdded", "OrderClosed"]);
            // One that a reader could be answered from in place of its events.
            aggregate_snapshot(w, 9);
            followed(w);
            done()
        },
    ),
    when(
        r"^a client reads (the aggregate's stream|a stream that has no event), (.+)$",
        |w, c| {
            let stream = match c.text(0) {
                "the aggregate's stream" => w.order(),
                _ => w.cover("order", "without an event"),
            };
            query_of(w, stream, selection(c.text(1)));
            done()
        },
    ),
    then(
        r"^it is given (?:the events at sequences (\d+) to (\d+)|no event), of that stream only, in order, each as it was recorded$",
        |w, c| {
            let given = pages(w);
            let expected = match c.text(0) {
                "" => Vec::new(),
                _ => w.pages(&w.order())[c.arg(0)..=c.arg(1)].to_vec(),
            };
            assert_eq!(given, expected);
            done()
        },
    ),
    then(
        r"^the stream, its snapshots and the positions of its handlers are as they were, and no handler is given anything$",
        |w, _| {
            unchanged(w);
            done()
        },
    ),
    // C-0402
    then(
        r"^it is given the events at sequences 0 to (\d+), and no snapshot$",
        |w, c| {
            assert!(w.stored_snapshot(&w.order()).is_some());
            assert_eq!(pages(w), w.pages(&w.order())[..=c.arg(0)]);
            done()
        },
    ),
    // C-2570
    given(
        r"^the aggregate's stream(?:, since deleted, its delete kept at sequence (\d+))?$",
        |w, c| {
            let order = w.order();
            Box::pin(async move {
                if c.text(0).is_empty() {
                    return;
                }
                deletes(w, &order).await;
                assert_eq!(w.pages(&order)[0].plain_sequence(), c.arg::<u64>(0));
            })
        },
    ),
    when(r"^a client reads that stream, (.+)$", |w, c| {
        let stream = w.order();
        query_of(w, stream, selection(c.text(0)));
        done()
    }),
    then(r"^it is given no event$", |w, _| {
        assert_eq!(pages(w), []);
        done()
    }),
    then(
        r"^it is given its delete, at sequence (\d+), alone$",
        |w, c| {
            let given = pages(w);
            assert!(tombstone::is(&given[0]), "{given:?}");
            assert_eq!(given[0].plain_sequence(), c.arg::<u64>(0));
            assert_eq!(given.len(), 1);
            done()
        },
    ),
    // C-2254
    given(
        r"^the event at sequence (\d+) cannot be brought into the form that it has now$",
        |w, c| {
            let mut sidecar = w.sidecar("order");
            // Its upcaster gives nothing for that one.
            let rule = ("ItemAdded".to_string(), "ItemPlaced".to_string());
            sidecar.rules.extend([rule]);
            sidecar.keying = Keying::Without(c.arg(0));
            drop(sidecar);
            followed(w);
            done()
        },
    ),
    then(
        r"^it is given the events at sequences 0 to (\d+) at most, and the read ends with an error that names the event at sequence (\d+)$",
        |w, c| {
            let given = w.queried.given.iter().flat_map(|book| &book.pages);
            let given: Vec<u64> = given.map(EventPage::plain_sequence).collect();
            let most: Vec<u64> = (0..=c.arg(0)).collect();
            assert!(most.starts_with(&given), "{given:?}");
            let refused = w.queried.answered.as_ref().expect("a read");
            let refused = refused.as_ref().expect_err("it ends with an error");
            let info = from_status(refused);
            assert_eq!(info.args.get("sequence"), Some(&c.arg(1)), "{info:?}");
            done()
        },
    ),
    then(r"^the stream is as it was$", |w, _| {
        unchanged(w);
        done()
    }),
    // C-2273
    when(
        r#"^the platform loads order "([\w-]+)" from the application that it runs$"#,
        |w, c| {
            w.speak_of(c.text(0));
            followed(w);
            let runtime = runtime();
            let app = app_of(&runtime, &w.store, w.registry());
            let order = w.order();
            let loaded = runtime.block_on(async {
                let loaded = app.events(&order).await;
                app.quiet().await;
                loaded
            });
            w.queried.loaded = loaded.expect("loaded");
            done()
        },
    ),
    then(
        r"^it is given an (\w+) event at sequence 0 and the (\w+) event at sequence 1$",
        |w, c| {
            let events = w.queried.loaded.iter().filter_map(|page| {
                page_event(page).map(|event| (page.plain_sequence(), bare(event)))
            });
            let events: Vec<(u64, String)> = events.collect();
            assert_eq!(events, [(0, c.arg(0)), (1, c.arg(1))]);
            done()
        },
    ),
    then(
        r"^nothing is recorded, and no handler is called$",
        |w, _| {
            unchanged(w);
            assert_eq!(w.business("order").delivered().len(), 0);
            done()
        },
    ),
];
