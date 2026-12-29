//! Streams that are deleted, by the store's own purge (`Kernel::purge`): the
//! mark it leaves handed to a policy as each event is (C-1317), and what a
//! client (C-1316) and a policy (C-1487) send to one after that.

use std::sync::{Arc, Mutex};

use angzarr_embedded::angzarr_ports::tombstone;
use angzarr_embedded::angzarr_router::page_event;
use angzarr_embedded::testing::{FaultyStore, LoggedEvent};
use angzarr_embedded::v1::{CommandBook, Cover, EventBook};
use angzarr_embedded::{log, type_name, CommandBookExt as _, Input};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::{all_have_a_turn, Delivered};
use crate::tests::catch_up::started;
use crate::tests::ended_streams::ends;
use crate::tests::handler_deletes::delete_on;
use crate::tests::policies::{arm_of, last_policy, of_its_rows_kind, reaction};
use crate::tests::policy::{bare, locked, Reaction, Root, Script};
use crate::tests::processed::Projected;
use crate::tests::projecting::event_names;
use crate::tests::world::{root, sref, Coordinator};

/// The event that a policy is at while its order is deleted.
const REACTED: &str = "OrderPlaced";

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^the (policy|projector|reactor) "(\w+)", which (?:has nothing to do then|deletes the order's row|deletes an order's outside record), follows "order" events and has processed order "([\w-]+)" to sequence (\d+), its last event$"#,
        |w, c| {
            Box::pin(async move {
                follows(w, c.text(0), c.text(1));
                let order = w.cover("order", c.text(2));
                w.speak_of(c.text(2));
                let last: usize = c.arg(3);
                w.write(&order, &vec!["OrderNoteAdded"; last + 1]);
                w.hears_of(std::slice::from_ref(&order)).await;
                assert_eq!(handed(w).len(), last + 1);
            })
        },
    ),
    when(r#"^order "([\w-]+)" is deleted$"#, |w, c| {
        Box::pin(async move {
            let order = w.cover("order", c.text(0));
            deletes(w, &order).await;
        })
    }),
    then(
        r"^the handler is handed the order's delete at sequence (\d+), once, and (answers nothing|deletes the row|is asked for its verdict first, answers DELIVER, and deletes the order's outside record)$",
        |w, c| {
            let handed = handed(w);
            let deletes = handed.iter().filter(|(event, _)| event == "StreamDeleted");
            let deletes: Vec<u64> = deletes.map(|(_, at)| *at).collect();
            assert_eq!(deletes, [c.arg::<u64>(0)]);
            match c.text(1) {
                "answers nothing" => assert_eq!(w.letters(), []),
                "deletes the row" => assert_eq!(kept(w), Vec::<String>::new()),
                _ => {
                    // Asked of the delete once, when it had been handed all
                    // that came before.
                    let asked = locked(&w.policies[0].script).asked.clone();
                    let of_it = asked.iter().filter(|(on, _)| of_a_delete(on));
                    let of_it: Vec<usize> = of_it.map(|(_, handed)| *handed).collect();
                    assert_eq!(of_it, [handed.len() - 1]);
                    assert_eq!(kept(w), Vec::<String>::new());
                }
            }
            assert!(w.business("inventory").delivered().is_empty());
            done()
        },
    ),
    then(
        r"^its position on the stream is past it, nothing else of the stream is in its record, and nothing is dead-lettered$",
        |w, _| {
            let name = the_handler(w);
            let (_, at) = handed(w).pop().expect("the delete");
            assert_eq!(w.position(&name, &w.order()), at + 1);
            assert_eq!(w.letters(), []);
            done()
        },
    ),
    then(
        r"^a late copy of an event of the stream delivered to it afterwards is not handed to it$",
        |w, _| {
            Box::pin(async move {
                let before = handed(w);
                let order = w.order();
                w.hears_of(&[order]).await;
                assert_eq!(handed(w), before);
            })
        },
    ),
    // C-1316
    given(
        r#"^a "(player|table)" aggregate "([\w-]+)" with (\d+) events$"#,
        |w, c| {
            Box::pin(async move {
                let stream = w.cover(c.text(0), c.text(1));
                w.write(&stream, &vec!["Played"; c.arg::<usize>(2) - 1]);
                let last = w.command(&stream, "Play");
                w.handle(last).await;
            })
        },
    ),
    given(
        r#"^"player" "([\w-]+)" applied a client's command "c-1", at sequence (\d+), and was then deleted$"#,
        |w, c| {
            Box::pin(async move {
                let player = w.cover("player", c.text(0));
                let last = w.pages(&player).pop().expect("the command's event");
                assert_eq!(last.plain_sequence(), c.arg::<u64>(1));
                deletes(w, &player).await;
            })
        },
    ),
    when(
        r#"^a client sends (the command "c-1" again|a new command that states .+|a fact) to "player" "([\w-]+)"$"#,
        |w, c| {
            Box::pin(async move {
                let player = w.cover("player", c.text(1));
                let input = says(w, &player, c.text(0));
                w.handle(input).await;
            })
        },
    ),
    then(r"^business logic is not asked$", |w, _| {
        let asked = w.business("player").delivered().len();
        assert_eq!(asked, 1, "before the delete alone");
        done()
    }),
    then(
        r#"^"player" "([\w-]+)" still holds no event, only the mark that it was deleted$"#,
        |w, c| {
            assert!(is_gone(w, &w.cover("player", c.text(0))));
            done()
        },
    ),
    // C-1487
    given(
        r#"^the "inventory" stream "([\w-]+)" is over: it was (ended|deleted)$"#,
        |w, c| {
            Box::pin(async move {
                let stock = w.cover("inventory", c.text(0));
                w.write(&stock, &["StockAdded"]);
                match c.text(1) {
                    "ended" => ends(w, &stock).await,
                    _ => deletes(w, &stock).await,
                }
            })
        },
    ),
    given(
        r#"^order "([\w-]+)" records (\w+) and then (\w+), and "(\w+)" answers \w+ with a (\w+) (command|fact) for "([\w-]+)"$"#,
        |w, c| {
            let sent = Reaction {
                arm: arm_of(c.text(5)),
                ..reaction(c.text(1), "inventory", c.text(4), Root::Named(c.arg(6)))
            };
            let script = w.policy(c.text(3), "order", "inventory");
            locked(&script).reactions.push(sent);
            let order = w.cover("order", c.text(0));
            w.write(&order, &[c.text(1), c.text(2)]);
            done()
        },
    ),
    then(
        r#"^an alert is raised that names (\w+) and "([\w-]+)", with reason (\w+), and nothing is dead-lettered$"#,
        |w, c| {
            let raised = over(w, log::COMMAND, c.text(2));
            let named = raised.field(log::COMMAND_TYPE).map(type_name);
            let sent = w.type_url("inventory", c.text(0));
            assert_eq!(named, Some(type_name(&sent)));
            let stream = raised.field(log::STREAM).expect("a stream");
            assert!(stream.contains(&root(c.text(1)).to_string()), "{stream}");
            done()
        },
    ),
    then(
        r"^the fact is only logged, and nothing is dead-lettered$",
        |w, _| {
            let reason = match w.apps.ended {
                Some(_) => "ANGZARR_REASON_STREAM_ENDED",
                None => "ANGZARR_REASON_STREAM_PURGED",
            };
            over(w, log::FACT, reason);
            assert_eq!(w.alerts(), [] as [&str; 0]);
            done()
        },
    ),
    then(
        r#"^"(\w+)" is not told that "[\w-]+" is over: nothing comes back to it as a refusal$"#,
        |w, c| {
            let script = w.policy(c.text(0), "order", "inventory");
            assert_eq!(locked(&script).refusals, []);
            done()
        },
    ),
    // C-1464
    given(
        r#"^the (?:policy|reactor) "(\w+)" of aggregate "order" is reacting to an event of order "([\w-]+)" it was handed$"#,
        |w, c| {
            assert_eq!(w.pages(&w.cover("order", c.text(1))), []);
            w.policy(c.text(0), "order", "inventory");
            of_its_rows_kind(w);
            done()
        },
    ),
    when(
        r#"^order "([\w-]+)" is deleted before the (?:policy|reactor) "(\w+)" answers, and it then answers with "(\w+)"(?: and a delete of order "([\w-]+)")?$"#,
        |w, c| {
            let sent = reaction(REACTED, "inventory", c.text(2), Root::Named("inv-7".into()));
            let script = w.policy(c.text(1), "order", "inventory");
            locked(&script).reactions.push(sent);
            if !c.text(3).is_empty() {
                let other = w.cover("order", c.text(3));
                w.write(&other, &[REACTED]);
                let delete = delete_on(REACTED, &other);
                locked(&script).reactions.push(delete);
            }
            let order = w.cover("order", c.text(0));
            answers_a_deleted(w, &script, &order);
            done()
        },
    ),
    then(
        r#"^"(\w+)" is sent, and nothing else of that answer is saved(?: or sent, and "([\w-]+)" is not deleted)?$"#,
        |w, c| {
            if !c.text(1).is_empty() {
                let other = w.pages(&w.cover("order", c.text(1)));
                let names = other.iter().filter_map(page_event).map(bare);
                assert_eq!(names.collect::<Vec<_>>(), [REACTED]);
            }
            let sent = w.business("inventory").delivered();
            let sent: Vec<String> = (sent.iter().filter_map(Delivered::payload))
                .map(|any| bare(&any))
                .collect();
            assert_eq!(sent, [c.text(0)]);
            // The one position saved is past the delete, of which the policy was
            // told next.
            let saved = w.writes.iter().flat_map(|write| &write.positions);
            let saved: Vec<u64> = saved.map(|(_, _, next)| *next).collect();
            assert_eq!(saved, [2]);
            done()
        },
    ),
    then(
        r#"^the (?:policy|reactor) "(\w+)" is handed the delete of order "([\w-]+)"$"#,
        |w, c| {
            let events = [(REACTED.to_string(), 0), ("StreamDeleted".to_string(), 1)];
            assert_eq!(handed(w), events);
            assert_eq!(w.position(c.text(0), &w.cover("order", c.text(1))), 2);
            assert_eq!(w.letters(), []);
            done()
        },
    ),
    then(r#"^"(\w+)" is handed the (\w+) event$"#, |w, c| {
        let (event, _) = handed(w).pop().expect("an event");
        assert_eq!(event, c.text(1));
        assert_eq!(w.position(c.text(0), &w.order()), 2);
        done()
    }),
];

/// Whether only the mark that it was deleted is left of `stream`.
pub(crate) fn is_gone(w: &Coordinator, stream: &Cover) -> bool {
    matches!(&w.pages(stream)[..], [mark] if tombstone::is(mark))
}

/// `stream` deleted, by the application's own call.
pub(crate) async fn deletes(w: &mut Coordinator, stream: &Cover) {
    let last = w.pages(stream).pop();
    let head = last.map_or(0, |last| last.plain_sequence() + 1);
    if w.hosted.is_some() {
        let (_, request) = w.next_sample();
        let running = w.started();
        let purged = running.app.purge(stream, head, &request);
        let purged = running.block_on("the delete", purged);
        purged.expect("the stream is deleted");
        return w.settled();
    }
    let registry = std::sync::Arc::new(w.registry());
    let (now, request) = w.next_sample();
    let (kernel, store) = (w.kernel(&registry), w.store.clone());
    let purged = kernel
        .purge(&store, sref(stream), head, &request, now)
        .await;
    purged.expect("the stream is deleted");
}

/// `order` records what the policy of `script` is to answer, and is deleted before it
/// does. The handlers run as an application's do: one hears of a commit while it is at
/// work.
fn answers_a_deleted(w: &mut Coordinator, script: &Mutex<Script>, order: &Cover) {
    let book = w.command(order, &format!("Record{REACTED}"));
    let (now, _) = w.next_sample();
    let kernel = w.kernel(&Arc::new(w.registry()));
    let store = Arc::new(FaultyStore::new(w.store.clone()));
    let (deletes, held_by, order) = (kernel.kernel().clone(), store.clone(), order.clone());
    let (at, request) = w.next_sample();
    locked(script).meanwhile = Some(Box::pin(async move {
        let purged = deletes.purge(&*held_by, sref(&order), 1, &request, at);
        assert_eq!(purged.await.expect("the order is deleted"), 1);
        all_have_a_turn().await;
    }));
    let runtime = tokio::runtime::Builder::new_current_thread().build();
    runtime.expect("a runtime").block_on(async {
        let handlers = started(kernel.kernel(), &store);
        let recorded = kernel.kernel().handle_any(&*store, book, now).await;
        recorded.expect("recorded");
        handlers.quiet().await;
        handlers.shutdown(std::time::Duration::ZERO).await;
    });
    w.writes = store.writes();
}

/// The client's message to `player` that `words` say.
fn says(w: &mut Coordinator, player: &Cover, words: &str) -> Input {
    let states = |book: CommandBook, sequence| book.at(sequence).into();
    match words {
        "the command \"c-1\" again" => {
            let sent = w.handled.iter().map(|(sent, _)| sent.clone());
            let mut to = sent.filter(|sent| sent.cover() == Some(player));
            to.next().expect("the command c-1")
        }
        "a fact" => w.fact(player, "MatchPlayed", "match-1").into(),
        "a new command that states sequence 5" => states(w.command(player, "Play"), 5),
        "a new command that states sequence 0, as to a new root" => {
            states(w.command(player, "Play"), 0)
        }
        "a new command that states no sequence" => w.command(player, "Play").into(),
        other => panic!("no such message: {other}"),
    }
}

/// The one line that `target` had, for a message that a stream that is over
/// did not take, for `reason`; and nothing is dead-lettered.
pub(crate) fn over(w: &Coordinator, target: &str, reason: &str) -> LoggedEvent {
    let mut logged = w.logged.of(target);
    assert_eq!(logged.len(), 1, "{logged:?}");
    assert_eq!(w.letters(), []);
    let line = logged.remove(0);
    assert_eq!(line.field(log::REASON), Some(reason));
    line
}

/// The handler `name` of a `kind`, of "order".
pub(crate) fn follows(w: &mut Coordinator, kind: &str, name: &str) {
    if kind == "projector" {
        w.aggregate("order");
        let projector = Projected {
            aggregates: vec!["order".to_string()],
            ..Projected::default()
        };
        w.projectors.insert(name.to_string(), projector);
        w.caught.inline = true;
        return;
    }
    w.policy(name, "order", "inventory");
    of_its_rows_kind(w);
}

/// The scenario's one handler, by name.
fn the_handler(w: &Coordinator) -> String {
    match w.projectors.keys().next() {
        Some(name) => name.clone(),
        None => last_policy(w).name,
    }
}

/// Whether `book` holds a delete, as its stream's handlers are told of it.
fn of_a_delete(book: &EventBook) -> bool {
    event_names(book)
        .iter()
        .any(|event| event == "StreamDeleted")
}

/// What the handler's row, or its outside record, holds of the order: the events
/// that it wrote there since it last deleted it.
fn kept(w: &Coordinator) -> Vec<String> {
    let mut kept = Vec::new();
    for (event, _) in handed(w) {
        match event.as_str() {
            "StreamDeleted" => kept.clear(),
            _ => kept.push(event),
        }
    }
    kept
}

/// The events the handler was handed, by bare type and sequence, in order.
pub(crate) fn handed(w: &Coordinator) -> Vec<(String, u64)> {
    let sources = match w.projectors.values().next() {
        Some(projected) => locked(&projected.books).clone(),
        None => locked(&w.policies.last().expect("a policy").script)
            .sources
            .clone(),
    };
    let pages = sources.into_iter().flat_map(|book| book.pages);
    pages
        .map(|page| {
            let event = page_event(&page).map(bare).unwrap_or_default();
            (event, page.plain_sequence())
        })
        .collect()
}
