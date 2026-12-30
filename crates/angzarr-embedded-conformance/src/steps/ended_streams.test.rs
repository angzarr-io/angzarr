//! Streams that are ended (`Kernel::end_stream`, or by their aggregate's own
//! answer): what a person who asks for one is answered (C-1064, C-1333), what
//! an ended stream refuses (C-1066), an aggregate that ends its own (C-1334),
//! what each handler is handed (C-1053) and what a caller who waits for them is
//! told (C-1537).

use std::num::NonZeroU64;
use std::sync::Arc;

use angzarr_embedded::angzarr_proto_transport_distributed::v1::{
    end_stream_response::Outcome, EndStreamRequest, EndStreamResponse, Ended,
};
use angzarr_embedded::angzarr_router::error::{Code, CodedError};
use angzarr_embedded::angzarr_router::page_event;
use angzarr_embedded::testing::{block_on_ready, mark, FaultyStore};
use angzarr_embedded::v1::handler_result::Outcome as Heard;
use angzarr_embedded::v1::{AlreadyHandled, Cover, EventRef, Sequence};
use angzarr_embedded::{CommandBookExt as _, Input, SnapshotPolicy};

use crate::tests::asked_deletes::REQUEST;
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::catch_up::catches_up_behind;
use crate::tests::deletes::{deletes, follows, handed};
use crate::tests::messages::{fails, sends};
use crate::tests::named_handlers::{follows as follows_named, script_of};
use crate::tests::policy::{bare, internal, locked};
use crate::tests::sync_modes::{answered, result_of};
use crate::tests::world::{root, sref, Coordinator};

/// The end, as an aggregate's answer names it, and the event before it.
const END: &str = "io.angzarr.v1.StreamEnded";
const RETIRED: &str = "PlayerRetired";

/// What the background's player holds.
const PLAYED: [&str; 5] = ["Played", "Played", "Played", "Played", "Play"];

/// What the last request to end a stream was answered.
pub(crate) type Answered = Option<Result<EndStreamResponse, CodedError>>;

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // C-1066
    given(r#"^"(player|table)" "([\w-]+)" was ended$"#, |w, c| {
        Box::pin(async move {
            let stream = w.cover(c.text(0), c.text(1));
            ends(w, &stream).await;
        })
    }),
    when(
        r#"^a client sends (a command|a fact|a command that states an outdated sequence) to "table" "([\w-]+)"$"#,
        |w, c| {
            Box::pin(async move {
                let table = w.cover("table", c.text(1));
                let input: Input = match c.text(0) {
                    "a fact" => w.fact(&table, "MatchPlayed", "match-1").into(),
                    "a command" => w.command(&table, "Play").into(),
                    _ => w.command(&table, "Play").at(1).into(),
                };
                sends(w, input).await;
            })
        },
    ),
    then(
        r"^the call fails (\w+) with reason (\w+), naming the stream$",
        |w, c| {
            fails(w, c.text(0), c.text(1), "naming the stream");
            done()
        },
    ),
    then(
        r"^business logic is not asked, and nothing is written$",
        |w, _| {
            assert_eq!(w.business("table").delivered(), []);
            let held = names(w, &w.cover("table", "t-1"));
            assert_eq!(held, ["Played", "Played", "Play", "StreamEnded"]);
            done()
        },
    ),
    // C-1333
    // A build that deletes ends a stream by the same code, which asks the store
    // for no delete; `just plain-delete` ends one in a build that deletes none.
    given(r"^the application is not a delete build$", |_, _| done()),
    when(r#"^a person ends "player" "([\w-]+)"$"#, |w, c| {
        Box::pin(async move {
            let player = w.cover("player", c.text(0));
            asks(w, &request(player)).await;
        })
    }),
    then(
        r#"^"player" "([\w-]+)" holds every event it held, and then its end$"#,
        |w, c| {
            let held = names(w, &w.cover("player", c.text(0)));
            assert_eq!(held[..5], PLAYED);
            assert_eq!(held[5..], ["StreamEnded"]);
            done()
        },
    ),
    then(
        r#"^(?:a command to it|the next command to "player" "([\w-]+)") is refused with reason (\w+)$"#,
        |w, c| {
            Box::pin(async move {
                let player = w.cover("player", "p-1");
                let before = names(w, &player);
                plays(w, &player).await;
                let refused = w.answer();
                assert_eq!(refused.reason(), Some(c.text(1)), "{refused:?}");
                assert_eq!(names(w, &player), before);
            })
        },
    ),
    then(
        r#"^(?:a command to|the next command to) "(player|table)" "([\w-]+)" is accepted$"#,
        |w, c| {
            Box::pin(async move {
                let stream = w.cover(c.text(0), c.text(1));
                takes_a_command(w, &stream).await;
            })
        },
    ),
    // C-1334
    given(
        r#"^the "player" business logic answers a player's retiring with (.+)$"#,
        |w, c| {
            let (events, due) = match c.text(0) {
                "PlayerRetired and then the end" => ([RETIRED, END], NonZeroU64::MAX),
                "PlayerRetired and then the end, a snapshot being due with them" => {
                    ([RETIRED, END], NonZeroU64::MIN)
                }
                "the end and then PlayerRetired" => ([END, RETIRED], NonZeroU64::MAX),
                other => panic!("no such answer: {other}"),
            };
            w.snapshots = Some(SnapshotPolicy::every(due));
            let player = w.business("player");
            // The end is of angzarr's, and is declared by no aggregate.
            player.declare_emits("Retire", &[RETIRED]);
            // After the one that the background sent it.
            player.nth(2, |answer| {
                answer.events = Some(events.map(str::to_string).to_vec())
            });
            done()
        },
    ),
    when(
        r#"^a client's command makes "player" "([\w-]+)" retire$"#,
        |w, c| {
            Box::pin(async move {
                let player = w.cover("player", c.text(0));
                let retire = w.command(&player, "Retire");
                w.handle(retire).await;
            })
        },
    ),
    then(
        r#"^the command is accepted, and "player" "([\w-]+)" holds PlayerRetired and then the end as its last events$"#,
        |w, c| {
            assert_eq!(w.answer().delivery(), Some("APPLIED"), "{:?}", w.answer());
            let player = w.cover("player", c.text(0));
            assert_eq!(names(w, &player)[5..], [RETIRED, "StreamEnded"]);
            // Whoever reads it from its snapshot on is to meet the end.
            let kept = w.stored_snapshot(&player);
            assert!(kept.is_none_or(|kept| kept.plain_sequence() < 6));
            done()
        },
    ),
    // C-1064
    given(
        r#"^the store fails the first write to "player" "[\w-]+"$"#,
        |w, _| {
            w.faults = vec![angzarr_embedded::testing::Fault::Unavailable];
            done()
        },
    ),
    given(
        r#"^"player" "([\w-]+)" (is ended already|was deleted|never existed|takes commands)$"#,
        |w, c| {
            Box::pin(async move {
                let player = w.cover("player", c.text(0));
                match c.text(1) {
                    "is ended already" => ends(w, &player).await,
                    "was deleted" => deletes(w, &player).await,
                    "never existed" => assert_eq!(w.pages(&player), []),
                    _ => takes_a_command(w, &player).await,
                }
            })
        },
    ),
    when(r"^a person ends a stream that names no root$", |w, _| {
        Box::pin(async move {
            let nobody = Cover {
                root: None,
                ..w.cover("player", "p-1")
            };
            asks(w, &request(nobody)).await;
        })
    }),
    then(r"^the call fails INVALID_ARGUMENT$", |w, _| {
        assert_eq!(refused(w).code, Code::InvalidArgument);
        done()
    }),
    then(r"^the call succeeds, naming the end it has$", |w, _| {
        assert_eq!(the_end(w).sequence, Some(Sequence::at(5)));
        done()
    }),
    then(r"^the call says that there is no such stream$", |w, _| {
        let said = w.apps.ended.clone().expect("asked").expect("answered");
        assert!(matches!(said.outcome, Some(Outcome::NoSuchStream(_))));
        done()
    }),
    then(
        r"^it is not ended; asked again, the call succeeds, and the stream holds one end$",
        |w, _| {
            Box::pin(async move {
                let player = w.cover("player", "p-1");
                assert_eq!(names(w, &player), PLAYED);
                asks(w, &request(player)).await;
                assert_eq!(the_end(w).sequence, Some(Sequence::at(5)));
                holds_one_end(w);
            })
        },
    ),
    then(r"^the stream holds one end$", |w, _| {
        holds_one_end(w);
        done()
    }),
    then(
        r#"^nothing is written, and "player" "([\w-]+)" takes its first command$"#,
        |w, c| {
            Box::pin(async move {
                let player = w.cover("player", c.text(0));
                assert_eq!(w.pages(&player), []);
                takes_a_command(w, &player).await;
                assert_eq!(names(w, &player), ["Play"]);
            })
        },
    ),
    then(r"^no stream is ended$", |w, _| {
        for stream in [w.cover("player", "p-1"), w.cover("table", "t-1")] {
            assert!(!names(w, &stream).contains(&"StreamEnded".to_string()));
        }
        done()
    }),
    // C-1053
    given(
        r#"^order "([\w-]+)" recorded OrderPlaced, OrderAmended and OrderShipped$"#,
        |w, c| {
            w.speak_of(c.text(0));
            let order = w.order();
            w.write(&order, &["OrderPlaced", "OrderAmended", "OrderShipped"]);
            done()
        },
    ),
    given(
        r#"^the (policy|projector|reactor) "(\w+)" following "order" events, which has nothing to do at an end, has handled the first of them$"#,
        |w, c| {
            follows(w, c.text(0), c.text(1));
            let order = w.order();
            block_on_ready(mark(&w.store, c.text(1), sref(&order), 1)).expect("marked");
            done()
        },
    ),
    when(r#"^an operator ends order "([\w-]+)"$"#, |w, c| {
        Box::pin(async move {
            let order = w.cover("order", c.text(0));
            ends(w, &order).await;
        })
    }),
    then(
        r#"^the (?:policy|projector|reactor) "\w+" is handed OrderAmended and OrderShipped, and then the StreamEnded, and answers nothing to that$"#,
        |w, _| {
            let told = [("OrderAmended", 1), ("OrderShipped", 2), ("StreamEnded", 3)];
            assert_eq!(handed(w), told.map(|(name, at)| (name.to_string(), at)));
            assert_eq!(w.business("inventory").delivered(), []);
            assert_eq!(w.letters(), []);
            done()
        },
    ),
    then(
        r#"^the (?:policy|projector|reactor) "(\w+)" is past it, and nothing kept for the \w+ "\w+" about the stream is cleared$"#,
        |w, c| {
            assert_eq!(w.position(c.text(0), &w.order()), 4);
            done()
        },
    ),
    then(r"^no aggregate is handed the StreamEnded$", |w, _| {
        for aggregate in ["order", "inventory"] {
            assert_eq!(w.business(aggregate).delivered(), []);
        }
        done()
    }),
    // C-1537
    given(
        r#"^"(\w+)" and "(\w+)" have handled every event of order "([\w-]+)"$"#,
        |w, c| {
            w.caught.inline = true;
            follows_named(w, c.text(1), true, "inventory");
            let order = w.cover("order", c.text(2));
            w.speak_of(c.text(2));
            w.write(&order, &["OrderCreated"]);
            Box::pin(async move {
                w.hears_of(std::slice::from_ref(&order)).await;
                for name in [c.text(0), c.text(1)] {
                    assert_eq!(w.position(name, &order), 1, "{name}");
                }
            })
        },
    ),
    given(
        r#"^"(\w+)" now answers UNAVAILABLE to all that it is handed$"#,
        |w, c| {
            let away = CodedError {
                code: Code::Unavailable,
                ..internal("BOOKINGS_AWAY")
            };
            locked(&script_of(w, c.text(0))).fails = Some(away);
            done()
        },
    ),
    when(
        r#"^the end of order "([\w-]+)" is asked for, naming "(\w+)" and "(\w+)"$"#,
        |w, c| {
            let naming = EndStreamRequest {
                handlers: vec![c.arg(1), c.arg(2)],
                ..request(w.cover("order", c.text(0)))
            };
            Box::pin(async move { asks(w, &naming).await })
        },
    ),
    then(
        r#"^it is done, and the answer holds a result for "(\w+)" and an error for "(\w+)"$"#,
        |w, c| {
            w.results = the_answer(w).results;
            assert_eq!(w.results.len(), 2);
            assert_eq!(names(w, &w.order()), ["OrderCreated", "StreamEnded"]);
            assert_eq!(result_of(w, c.text(0)), &answered());
            let error = result_of(w, c.text(1));
            assert!(matches!(error, Heard::Failed(_)), "{error:?}");
            done()
        },
    ),
    then(
        r#"^once "(\w+)" can answer and has handled the end, the same request again is answered that both had already handled it$"#,
        |w, c| {
            Box::pin(async move {
                locked(&script_of(w, c.text(0))).fails = None;
                catches_up_behind(w, c.text(0)).await;
                assert_eq!(w.position(c.text(0), &w.order()), 2);
                let again = EndStreamRequest {
                    handlers: w.results.iter().map(|one| one.handler.clone()).collect(),
                    ..request(w.order())
                };
                asks(w, &again).await;
                let had = Some(Heard::AlreadyHandled(AlreadyHandled {}));
                let results = the_answer(w).results;
                let outcomes: Vec<_> = results.into_iter().map(|one| one.outcome).collect();
                assert_eq!(outcomes, [had.clone(), had]);
            })
        },
    ),
];

/// A person's request that `stream` is ended.
fn request(stream: Cover) -> EndStreamRequest {
    EndStreamRequest {
        stream: Some(stream),
        request_id: Some(root(REQUEST)),
        ..EndStreamRequest::default()
    }
}

/// `request` asked of the application, its handlers told of what it leads to.
pub(crate) async fn asks(w: &mut Coordinator, request: &EndStreamRequest) {
    w.begin();
    if w.hosted.is_some() {
        let running = w.started();
        let ended = running.app.end_stream(request);
        let ended = running.block_on("the end", ended);
        w.apps.ended = Some(ended);
        return w.settled();
    }
    let registry = Arc::new(w.registry());
    let store = FaultyStore::new(w.store.clone());
    store.fail(std::mem::take(&mut w.faults));
    let kernel = w.kernel(&registry);
    let call = kernel.kernel().end_stream(&store, request);
    let answered = w.logged.during(kernel.during(&store, call)).await;
    w.apps.ended = Some(answered);
}

/// `stream` ended, by a person.
pub(crate) async fn ends(w: &mut Coordinator, stream: &Cover) {
    asks(w, &request(stream.clone())).await;
    assert_eq!(the_end(w).stream.as_ref(), Some(stream));
}

/// `stream` ended by the application's own call, which is not there to tell any
/// handler of it.
pub(crate) async fn ended_untold(w: &mut Coordinator, stream: &Cover) {
    let registry = Arc::new(w.registry());
    let (kernel, store) = (w.kernel(&registry), w.store.clone());
    let asked = request(stream.clone());
    let ended = kernel.kernel().end_stream(&store, &asked).await;
    ended.expect("ended");
}

/// The last request's answer, the stream ended.
fn the_answer(w: &Coordinator) -> Ended {
    let answered = w.apps.ended.clone().expect("asked").expect("answered");
    match answered.outcome {
        Some(Outcome::Ended(ended)) => ended,
        other => panic!("ended: {other:?}"),
    }
}

fn the_end(w: &Coordinator) -> EventRef {
    the_answer(w).end.expect("it names the end")
}

/// The last request to end or to delete a stream, refused.
pub(crate) fn refused(w: &Coordinator) -> CodedError {
    if let Some(refused) = w.apps.ingesting.refused() {
        return refused.clone();
    }
    match (&w.apps.ended, &w.deleted) {
        (Some(ended), _) => ended.clone().expect_err("refused"),
        (None, deleted) => (deleted.clone().expect("asked")).expect_err("refused"),
    }
}

/// That the player's answer left nothing of its own (C-1334).
pub(crate) fn holds_neither(w: &Coordinator) {
    assert_eq!(names(w, &w.cover("player", "p-1")), PLAYED);
}

fn holds_one_end(w: &Coordinator) {
    let held = names(w, &w.cover("player", "p-1"));
    assert_eq!(held.iter().filter(|name| *name == "StreamEnded").count(), 1);
}

/// The bare types of `stream`'s events, its end's among them.
fn names(w: &Coordinator, stream: &Cover) -> Vec<String> {
    let pages = w.pages(stream);
    pages.iter().filter_map(page_event).map(bare).collect()
}

async fn plays(w: &mut Coordinator, stream: &Cover) {
    let play = w.command(stream, "Play");
    w.handle(play).await;
}

async fn takes_a_command(w: &mut Coordinator, stream: &Cover) {
    plays(w, stream).await;
    assert_eq!(w.answer().delivery(), Some("APPLIED"), "{:?}", w.answer());
}
