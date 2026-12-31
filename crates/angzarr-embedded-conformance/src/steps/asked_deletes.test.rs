//! A person's request that a stream is deleted (`Kernel::delete_stream`): what
//! it answers and leaves (C-1722, C-2281, C-2575, C-2576), what its mark carries (C-2280, each an
//! end's too), and what a caller who waits for a handler is told of one (C-1550); and that of a handler in another process (C-2313).

use std::sync::Arc;

use angzarr_embedded::angzarr_proto_transport_distributed::v1::{
    delete_stream_response::Outcome, EndStreamRequest,
};
use angzarr_embedded::angzarr_router::error::Code;
use angzarr_embedded::angzarr_router::page_event;
use angzarr_embedded::v1::{
    command_cause, event_meta, handler_result, Cover, DeleteStreamRequest, EventMeta, EventRef,
    Produced, Sequence,
};
use angzarr_embedded::{Answer, Input};

use crate::tests::answer::Answered;
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::deletes::{deletes, goes, is_gone};
use crate::tests::ended_streams::{self, ends};
use crate::tests::policies::reaction;
use crate::tests::policy::{bare, depth, locked, Arm, Reaction, Root};
use crate::tests::processed::Midway;
use crate::tests::world::{cause_of, root, Coordinator, Remote};

/// The fact that `OrderClosure` answers a delete with, and its stream.
const CLOSED: &str = "RecordOrderClosed";
const STOCK: &str = "inv-1";

/// The request of a person who states none.
pub(crate) const REQUEST: &str = "0192f3a4-5b6c-7d8e-9f01-0000000000d1";

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // Every scenario here is one: the crate's tests build with `delete`.
    given(r"^the application is a delete build$", |_, _| done()),
    // C-1722
    given(
        r#"^"player" "([\w-]+)" (holds events to sequence 4|was ended|was deleted before|was deleted when its next event was to be 5|never existed), and "player" "([\w-]+)" holds events$"#,
        |w, c| {
            Box::pin(async move {
                let (asked, other) = (w.cover("player", c.text(0)), w.cover("player", c.text(2)));
                w.write(&other, &["Played"]);
                // The Background has it hold five.
                if c.text(1) == "never existed" {
                    w.store = angzarr_embedded::testing::MemoryStore::default();
                    w.write(&other, &["Played"]);
                    return;
                }
                if c.text(1) == "was ended" {
                    ends(w, &asked).await;
                }
                if c.text(1).starts_with("was deleted") {
                    deletes(w, &asked).await;
                }
            })
        },
    ),
    when(
        r#"^a person asks for "player" "([\w-]+)" to be deleted, (?:stating no sequence|expecting the next one at sequence (\d+))$"#,
        |w, c| {
            let request = DeleteStreamRequest {
                stream: Some(w.cover("player", c.text(0))),
                request_id: Some(root(REQUEST)),
                expected_sequence: c.text(1).parse().ok().map(Sequence::at),
                ..DeleteStreamRequest::default()
            };
            Box::pin(async move { asks(w, &request).await })
        },
    ),
    then(
        r"^the answer says (that it is deleted|that it has moved on|that there is no such stream)$",
        |w, c| {
            let answered = w.deleted.clone().expect("asked").expect("answered");
            let says = match answered.outcome.expect("an outcome") {
                Outcome::Deleted(_) => "that it is deleted",
                Outcome::MovedOn(_) => "that it has moved on",
                Outcome::NoSuchStream(_) => "that there is no such stream",
            };
            assert_eq!(says, c.text(0));
            done()
        },
    ),
    then(
        r#"^(?:"player" "([\w-]+)" holds (no event|its events)|(nothing) is kept for "player" "([\w-]+)"), and "player" "([\w-]+)" is as it was, and business logic is not asked$"#,
        |w, c| {
            let asked = w.cover("player", &format!("{}{}", c.text(0), c.text(3)));
            match format!("{}{}", c.text(1), c.text(2)).as_str() {
                "no event" => assert!(is_gone(w, &asked)),
                "its events" => assert_eq!(w.pages(&asked).len(), 5),
                _ => assert_eq!(w.pages(&asked), []),
            }
            let other = w.pages(&w.cover("player", c.text(4)));
            assert_eq!(other.iter().filter_map(page_event).count(), 1);
            assert!(!is_gone(w, &w.cover("player", c.text(4))));
            // Since the When began.
            assert_eq!(w.business("player").delivered(), []);
            done()
        },
    ),
    // C-2575
    given(
        r#"^the application is a delete build, and has given up its aggregate "(\w+)", which a projector "(\w+)" still follows$"#,
        |w, c| {
            w.aggregates.remove(c.text(0)).expect("it had it");
            let projected = crate::tests::processed::Projected {
                aggregates: vec![c.arg(0)],
                ..Default::default()
            };
            w.projectors.insert(c.arg(1), projected);
            w.caught.inline = true;
            done()
        },
    ),
    given(
        r#"^"table" "([\w-]+)" (holds events|was deleted, and "(\w+)" was told)$"#,
        |w, c| {
            Box::pin(async move {
                let table = w.cover("table", c.text(0));
                assert_eq!(w.pages(&table).len(), 3, "the Background's");
                if c.text(1) != "holds events" {
                    asks(w, &by_a_person(table)).await;
                    let books = std::mem::take(&mut *locked(&w.projectors[c.text(2)].books));
                    assert_eq!(books.len(), 1, "told");
                }
            })
        },
    ),
    when(
        r#"^a person asks for "(\w+)" "([\w-]+)" to be deleted$"#,
        |w, c| {
            let request = by_a_person(w.cover(c.text(0), c.text(1)));
            Box::pin(async move { asks(w, &request).await })
        },
    ),
    then(r"^the call answers that it is deleted$", |w, _| {
        let answered = w.deleted.clone().expect("asked").expect("answered");
        assert!(matches!(answered.outcome, Some(Outcome::Deleted(_))));
        done()
    }),
    then(
        r#"^the call fails INVALID_ARGUMENT, naming the aggregate "(\w+)" as unknown$"#,
        |w, c| {
            let refused = ended_streams::refused(w);
            assert_eq!(refused.code, Code::InvalidArgument);
            assert_eq!(refused.key, "angzarr-embedded-malformed-unknown-aggregate");
            let names = |value: &String| value == c.text(0);
            assert!(refused.args.values().any(names), "{refused:?}");
            done()
        },
    ),
    then(
        r#"^"table" "([\w-]+)" holds no event, and "(\w+)" is handed the delete, and that alone$"#,
        |w, c| {
            let table = w.cover("table", c.text(0));
            assert!(is_gone(w, &table));
            let books = locked(&w.projectors[c.text(1)].books).clone();
            let [book] = &books[..] else {
                panic!("the delete alone: {books:?}");
            };
            assert_eq!(book.cover.as_ref(), Some(&table));
            let handed: Vec<_> = book.pages.iter().filter_map(page_event).map(bare).collect();
            assert_eq!(handed, ["StreamDeleted"]);
            done()
        },
    ),
    then(
        r#"^nothing is written, and "(\w+)" is handed nothing$"#,
        |w, c| {
            // The Background's three events, or the mark that was put after them.
            let table = w.cover("table", "t-1");
            let held: Vec<u64> = w.pages(&table).iter().map(|p| p.plain_sequence()).collect();
            match is_gone(w, &table) {
                true => assert_eq!(held, [3]),
                false => assert_eq!(held, [0, 1, 2]),
            }
            assert_eq!(*locked(&w.projectors[c.text(0)].books), []);
            done()
        },
    ),
    // C-2576
    given(
        r#"^the application is a delete build, and its aggregate "(\w+)" has moved to another process, which leaves "\w+" "([\w-]+)" in the store here$"#,
        |w, c| {
            w.aggregates.remove(c.text(0)).expect("it had it");
            w.remotes.insert(c.arg(0), Remote::default());
            let left = w.cover(c.text(0), c.text(1));
            assert_eq!(w.pages(&left).len(), 3, "the Background's");
            done()
        },
    ),
    then(r#"^"table" "([\w-]+)" holds its events$"#, |w, c| {
        let table = w.cover("table", c.text(0));
        assert_eq!(w.pages(&table).len(), 3);
        assert!(!is_gone(w, &table));
        done()
    }),
    // C-2280
    given(
        r#"^the application is a delete build, and a policy "(\w+)" follows "order"$"#,
        |w, c| {
            w.business("inventory").declare_fact(CLOSED);
            let script = w.policy(c.text(0), "order", "inventory");
            for over in ["StreamEnded", "StreamDeleted"] {
                let stock = Root::Named(STOCK.to_string());
                locked(&script).reactions.push(Reaction {
                    arm: Arm::Fact,
                    ..reaction(over, "inventory", CLOSED, stock)
                });
            }
            let order = w.order();
            w.write(&order, &["OrderPlaced"]);
            done()
        },
    ),
    when(
        r#"^a person asks for order "([\w-]+)" to be (ended|deleted), by a request (?:with id "([^"]+)" and (?:correlation "([^"]+)"|no correlation)|without an id)$"#,
        |w, c| {
            let id = |text: &str| text.parse().ok();
            let (request_id, correlation_id) = (id(c.text(2)), id(c.text(3)));
            let stream = Some(w.cover("order", c.text(0)));
            if c.text(1) == "ended" {
                let request = EndStreamRequest {
                    stream,
                    request_id,
                    correlation_id,
                    ..EndStreamRequest::default()
                };
                return Box::pin(async move { ended_streams::asks(w, &request).await });
            }
            let request = DeleteStreamRequest {
                stream,
                request_id,
                correlation_id,
                ..DeleteStreamRequest::default()
            };
            Box::pin(async move { asks(w, &request).await })
        },
    ),
    // C-2313
    when(
        r#"^a handler in another process has order "([\w-]+)" deleted, by a message at causation depth (\d+)$"#,
        |w, c| {
            let request = DeleteStreamRequest {
                stream: Some(w.cover("order", c.text(0))),
                request_id: Some(root(REQUEST)),
                produced: Some(from_elsewhere(c.arg(1))),
                ..DeleteStreamRequest::default()
            };
            Box::pin(async move { asks(w, &request).await })
        },
    ),
    then(
        r"^the delete names the event that led to it as its cause, and that handler$",
        |w, _| {
            let Some(event_meta::Causation::Command(cause)) = the_marks(w).causation else {
                panic!("a handler's: {:?}", the_marks(w));
            };
            let named = command_cause::Provenance::Produced(from_elsewhere(4));
            assert_eq!(cause.provenance, Some(named));
            done()
        },
    ),
    then(
        r#"^what "\w+" sends because of it is at causation depth (\d+)$"#,
        |w, c| {
            let sent = w.pages(&w.cover("inventory", STOCK));
            let depths: Vec<u32> = sent.iter().map(depth).collect();
            assert_eq!(depths, [c.arg::<u32>(0)]);
            done()
        },
    ),
    then(
        r"^the (?:end|delete) names that request as its cause, and no version of the business logic$",
        |w, _| {
            let meta = the_marks(w);
            let request = "0192f3a4-5b6c-7d8e-9f01-23456789ab03";
            assert_eq!(cause_of(&meta).0, Some(root(request)));
            assert_eq!(meta.program_version, "");
            done()
        },
    ),
    then(
        r#"^it carries the correlation "([^"]+)", as does what "\w+" sends because of it$"#,
        |w, c| {
            let carried = Some(root(c.text(0)));
            assert_eq!(the_marks(w).correlation_id, carried);
            let sent = w.pages(&w.cover("inventory", STOCK));
            let [one] = &sent[..] else {
                panic!("one fact: {sent:?}");
            };
            assert_eq!(one.meta.clone().and_then(|m| m.correlation_id), carried);
            done()
        },
    ),
    // C-2281
    given(
        r#"^the application is a delete build, and order "([\w-]+)" holds 3 events$"#,
        |w, c| {
            let order = w.cover("order", c.text(0));
            w.write(&order, &["OrderPlaced"; 3]);
            done()
        },
    ),
    then(
        r"^the call fails INVALID_ARGUMENT, naming the request_id field$",
        |w, _| {
            let refused = ended_streams::refused(w);
            assert_eq!(refused.code, Code::InvalidArgument);
            let names = |value: &String| value == "request_id";
            assert!(refused.args.values().any(names), "{refused:?}");
            done()
        },
    ),
    then(
        r#"^order "([\w-]+)" holds the same 3 events, and takes the next command$"#,
        |w, c| {
            Box::pin(async move {
                let order = w.cover("order", c.text(0));
                let held = |w: &Coordinator| {
                    let pages = w.pages(&order);
                    let events = pages.iter().filter_map(page_event).map(bare);
                    events.collect::<Vec<_>>()
                };
                assert_eq!(held(w), ["OrderPlaced"; 3]);
                w.record(&order, "OrderConfirmed", None).await;
                assert_eq!(held(w).last().map(String::as_str), Some("OrderConfirmed"));
            })
        },
    ),
    // C-1550
    given(
        r#"^a (\w+) command for order "([\w-]+)" was sent through HandleSync naming "(\w+)", and its events are recorded$"#,
        |w, c| {
            // Sent as the When begins, which is while the caller waits.
            let projected = crate::tests::processed::Projected {
                aggregates: vec!["order".to_string()],
                pauses: Arc::new(std::sync::Mutex::new(Some(Arc::default()))),
                ..Default::default()
            };
            w.projectors.insert(c.arg(2), projected);
            w.caught.inline = true;
            let order = w.cover("order", c.text(1));
            let sent = w.command(&order, c.text(0));
            w.pending.push(sent.into());
            done()
        },
    ),
    when(
        r#"^order "([\w-]+)" is deleted, and "(\w+)"'s coordinator hears of that before it hands them over$"#,
        |w, c| Box::pin(async move { deleted_while_awaited(w, c.arg(1)).await }),
    ),
    then(
        r#"^the answer is accepted, and for "(\w+)" it holds the error with reason (\w+), naming order "([\w-]+)"$"#,
        |w, c| {
            assert!(matches!(w.answer(), Answered::Ok(_)), "{:?}", w.answer());
            let [one] = &w.results[..] else {
                panic!("one result: {:?}", w.results);
            };
            assert_eq!(one.handler, c.text(0));
            let Some(handler_result::Outcome::Failed(error)) = &one.outcome else {
                panic!("a failure: {one:?}");
            };
            let args = error.flat_args();
            let order = root(c.text(2)).to_string();
            assert_eq!(error.code, c.text(1));
            let names = args.iter().any(|(_, value)| value.contains(&order));
            assert!(names, "{error:?}");
            done()
        },
    ),
];

/// What the coordinator of a handler in another process says of the event that led to
/// its message, `depth` hops from the beginning.
fn from_elsewhere(depth: u32) -> Produced {
    Produced {
        causation: Some(EventRef {
            stream: Some(Cover {
                aggregate: "customer".to_string(),
                root: Some(root("cust-1")),
                edition: None,
            }),
            sequence: Some(Sequence::at(2)),
        }),
        component: "CustomerClosure".to_string(),
        depth,
    }
}

/// The request of a person that `stream` is deleted.
fn by_a_person(stream: Cover) -> DeleteStreamRequest {
    DeleteStreamRequest {
        stream: Some(stream),
        request_id: Some(root(REQUEST)),
        ..DeleteStreamRequest::default()
    }
}

/// `request` asked of the application, its handlers told of what it leads to.
pub(crate) async fn asks(w: &mut Coordinator, request: &DeleteStreamRequest) {
    w.begin();
    let registry = Arc::new(w.registry());
    let (kernel, store) = (w.kernel(&registry), w.store.clone());
    let call = kernel.kernel().delete_stream(&store, request);
    let answered = w.logged.during(kernel.during(&store, call)).await;
    w.deleted = Some(answered);
}

/// The meta of the order's end, or of the mark that its delete left.
fn the_marks(w: &Coordinator) -> EventMeta {
    let order = w.order();
    let mark = w.pages(&order).pop().expect("a mark");
    let over = page_event(&mark).map(bare);
    assert!(is_gone(w, &order) || over.as_deref() == Some("StreamEnded"));
    mark.meta.expect("a meta")
}

/// The command given, sent by a caller who waits for `projector`, which is at
/// an earlier event of the stream; the stream deleted once the command's events
/// are recorded, and `projector` let go on after that.
async fn deleted_while_awaited(w: &mut Coordinator, projector: String) {
    let Some(Input::Command(sent)) = w.pending.pop() else {
        panic!("the command given");
    };
    let order = sent.cover.clone().expect("a stream");
    w.write(&order, &["OrderNoteAdded"]);
    w.begin();
    let midway: Arc<Midway> = {
        let pauses = &w.projectors[&projector].pauses;
        pauses.lock().unwrap().clone().expect("it waits")
    };
    let registry = Arc::new(w.registry());
    let (sent_at, _) = w.next_sample();
    let request = goes(w, &order);
    let (kernel, store) = (w.kernel(&registry), w.store.clone());
    let call = async {
        let asked = [projector];
        let waits = (kernel.kernel()).handle_sync(&store, sent.clone(), &asked, sent_at);
        let deleted = async {
            midway.reached.notified().await;
            let deleted = kernel.kernel().delete_stream(&store, &request).await;
            deleted.expect("deleted");
            midway.goes_on.notify_one();
        };
        tokio::join!(waits, deleted).0
    };
    let answered = w.logged.during(kernel.during(&store, call)).await;
    let answered = answered.expect("answered");
    let Answer::Accepted(synced) = answered else {
        panic!("accepted: {answered:?}");
    };
    w.results = synced.results;
    let handled = Answer::Accepted(synced.handled);
    w.handled.push((sent.into(), Ok(handled)));
}

/// The stream `order` deleted by the application's own call, which is not there
/// to tell any handler of it.
pub(crate) async fn deleted_untold(w: &mut Coordinator, order: &Cover) {
    let registry = Arc::new(w.registry());
    let request = goes(w, order);
    let (kernel, store) = (w.kernel(&registry), w.store.clone());
    let deleted = kernel.kernel().delete_stream(&store, &request).await;
    deleted.expect("the stream is deleted");
}
