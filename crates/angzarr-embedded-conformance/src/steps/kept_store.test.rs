//! What a store keeps through a crash, another process and a move
//! (store_keeping.feature), and what a delete leaves of a stream in its files
//! (processed_state.feature, C-1812). A client reads as an embedded application
//! serves it, over a connection ([`Reader`]); a second process of the application
//! that it reads through is an App of its own on the same file, and one that
//! writes alone is a set of connections of its own.

use std::fs;
use std::sync::Arc;

use angzarr_embedded::angzarr_ports::{faulty::At, tombstone, EventStore as _};
use angzarr_embedded::angzarr_router::page_event;
use angzarr_embedded::testing::mark;
use angzarr_embedded::v1::{event_page, EventMeta, EventPage, Sequence};
use angzarr_embedded::{Any, Input, Letter, SnapshotPolicy};
use std::num::NonZeroU64;

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::deletes::{deletes, goes, is_gone};
use crate::tests::handler_failure::handed_to;
use crate::tests::hold::Hold;
use crate::tests::hosted::{until, Beside, UnderWay};
use crate::tests::moved_store::{exported, moved, noted};
use crate::tests::policy::{bare, internal, locked};
use crate::tests::processes::{Reader, Reading};
use crate::tests::projecting::{inline_named, run_inline, Broken, Pace};
use crate::tests::world::{sref, Coordinator};

/// The projector of these scenarios.
const SUMMARY: &str = "OrderSummary";

/// What the one event of C-1812 alone holds.
const NAME: &str = "Ada Lovelace";

/// What a scenario here holds between its steps.
#[derive(Default)]
pub(crate) struct Kept {
    /// The command that a crash cut off, sent again after it.
    sent: Option<Input>,
    /// A call that business logic hangs on, and where it hangs.
    deciding: Option<(UnderWay, Arc<Hold>)>,
    /// Where the projector hangs on an event.
    handling: Option<Arc<Hold>>,
    /// The dead letters before a delete that a crash cut off, or that a crash left.
    letters: Vec<Letter>,
    /// The client's read, begun, and who reads.
    reading: Option<(Reader, Reading)>,
    /// What a client's read gave.
    read: Vec<EventPage>,
    /// The event as it was recorded.
    recorded: Option<EventPage>,
    /// The export, and the backup copy of the file.
    copies: Option<(Vec<u8>, std::path::PathBuf)>,
}

/// The sequences of `pages`.
fn sequences(pages: &[EventPage]) -> Vec<u64> {
    pages.iter().map(EventPage::plain_sequence).collect()
}

/// The types of the events of `pages`.
fn types(pages: &[EventPage]) -> Vec<String> {
    pages.iter().filter_map(page_event).map(bare).collect()
}

/// The App knows its registry from its start: every command that these
/// scenarios send.
fn sends(w: &mut Coordinator) {
    let order = w.business("order");
    let events = ["OrderPlaced", "ItemAdded", "OrderNoted"];
    for command in events.map(|event| format!("Record{event}")) {
        order.sent(&command);
    }
    order.sent("AddItem");
}

/// What a step was, of which a crash cuts the saving off (C-1802).
async fn cut_off(w: &mut Coordinator, step: &str) {
    sends(w);
    let order = w.order();
    w.write(&order, &["OrderPlaced", "ItemAdded", "ItemAdded"]);
    run_inline(w, SUMMARY, "order");
    if step.starts_with("business logic accepted") {
        let two = vec!["ItemAdded".to_string(), "ItemAdded".to_string()];
        w.business("order")
            .every(|answer| answer.events = Some(two));
        let (state, version) = {
            let order = w.aggregate("order");
            (order.state_type.clone(), order.program_version.clone())
        };
        w.snapshot(&order, 1, &format!("/{state}"), &version);
        w.snapshots = Some(SnapshotPolicy::every(NonZeroU64::MIN.saturating_add(1)));
        let command: Input = w.command(&order, "AddItem").into();
        w.apps.kept.sent = Some(command);
        // With the first event in it, and neither the second nor the snapshot.
        w.hosted().fails_at_sequence(4);
        return;
    }
    w.started().caught_up(SUMMARY);
    assert_eq!(w.position(SUMMARY, &order), 3);
    let projector = inline_named(w, SUMMARY).expect("the projector");
    let fails = Broken::Fails(internal("LEDGER_BROKEN"));
    *locked(&projector.broken) = Some(("OrderNoted".to_string(), fails));
    // With the letter in it, and not what goes with that.
    w.hosted().fails_midway("AFTER INSERT ON dead_letters");
}

/// The step, its saving cut off by the process's end, and the next process.
async fn crashes_saving(w: &mut Coordinator) {
    let order = w.order();
    w.started();
    w.hosted().settles = false;
    match w.apps.kept.sent.clone() {
        Some(command) => {
            w.handle(command).await;
            assert!(w.answer().delivery().is_none(), "{:?}", w.answer());
        }
        None => {
            w.record(&order, "OrderNoted", None).await;
            let store = Arc::clone(&w.hosted().running().store);
            until("the letter is being saved", || {
                let writes = store.writes();
                writes.iter().any(|write| write.failure.is_some())
            });
        }
    }
    w.hosted().crash();
    w.hosted().fails_no_more();
    // Read here: the next process hands the event out at its start, and where that
    // fails again, its dead letter is a new one.
    w.apps.kept.letters = w.letters();
    for projector in &w.projecting {
        locked(&projector.handed).clear();
    }
    w.started();
}

/// A client's AddItem command being decided by the App, on three events.
fn is_deciding(w: &mut Coordinator) {
    sends(w);
    let order = w.order();
    w.write(&order, &["OrderPlaced", "ItemAdded", "ItemAdded"]);
    let hold = w.business("order").hangs_on(Vec::new());
    let command = w.command(&order, "AddItem");
    let call = w.begun(command.into());
    hold.blocks(1);
    w.apps.kept.deciding = Some((call, hold));
}

/// It is decided, and answered.
fn decided(w: &mut Coordinator) {
    let (call, hold) = w.apps.kept.deciding.take().expect("a call under way");
    hold.let_go();
    let answer = w.hosted().running().block_on("the call", call);
    assert!(answer.expect("the call ends").is_ok());
    w.settled();
}

/// The App's projector handling the event at sequence 3 of the order.
async fn is_handling(w: &mut Coordinator) {
    sends(w);
    let order = w.order();
    w.write(&order, &["OrderPlaced", "ItemAdded", "ItemAdded"]);
    run_inline(w, SUMMARY, "order");
    w.started().caught_up(SUMMARY);
    let hold = Arc::<Hold>::default();
    let projector = inline_named(w, SUMMARY).expect("the projector");
    projector.paced(None, Pace::Blocks(Arc::clone(&hold)));
    w.hosted().settles = false;
    w.record(&order, "OrderNoted", None).await;
    hold.blocks(1);
    w.apps.kept.handling = Some(hold);
}

/// Another process saves that the projector has handled the order up to `next`,
/// and then the projector answers.
fn handled_elsewhere(w: &mut Coordinator, next: u64) {
    let order = w.order();
    let marked = (w.hosted()).outside(|store| mark(store, SUMMARY, sref(&order), next));
    marked.expect("saved");
    let hold = w.apps.kept.handling.take().expect("a projector at work");
    hold.let_go();
    w.hosted().settles = true;
    w.settled();
    let projector = inline_named(w, SUMMARY).expect("the projector");
    locked(&projector.handed).clear();
}

/// The order holds events, a snapshot, and a dead letter of the projector for the
/// last of them.
async fn holds_each(w: &mut Coordinator, order: &str) {
    sends(w);
    w.speak_of(order);
    let order = w.order();
    w.write(&order, &["OrderPlaced", "ItemAdded", "ItemAdded"]);
    let (state, version) = {
        let order = w.aggregate("order");
        (order.state_type.clone(), order.program_version.clone())
    };
    w.snapshot(&order, 1, &format!("/{state}"), &version);
    let fails = Broken::Fails(internal("LEDGER_BROKEN"));
    let projector = run_inline(w, SUMMARY, "order");
    *locked(&projector.broken) = Some(("OrderNoted".to_string(), fails));
    w.record(&order, "OrderNoted", None).await;
    w.apps.kept.letters = w.letters();
    assert_eq!(w.apps.kept.letters.len(), 1);
}

/// The order's delete, cut off with all but its last removal made, and the next
/// process.
fn crashes_deleting(w: &mut Coordinator) {
    let order = w.order();
    w.hosted().fails_midway("AFTER DELETE ON dead_letters");
    let request = goes(w, &order);
    // The process ends in the delete: once it is told that nobody knows whether the
    // delete landed, a handler would look, and try the event of its dead letter again.
    w.hosted().halts_at(At::Delete);
    let running = w.started();
    let deleted = running.app.delete_stream(&request);
    let deleted = running.block_on("the delete", deleted);
    assert!(deleted.is_err(), "it was cut off");
    w.hosted().crash();
    w.hosted().fails_no_more();
    let projector = inline_named(w, SUMMARY).expect("the projector");
    locked(&projector.handed).clear();
    w.started();
}

/// Events of the order at sequences 0 to `last`, and a client's read of them that
/// has begun: each is so large that it is answered in a message of its own, of
/// which the client has the first.
fn begins_to_read(w: &mut Coordinator, last: u64) {
    let order = w.order();
    let large = Any {
        type_url: w.type_url("order", "ItemAdded"),
        value: vec![7; 2 << 20].into(),
    };
    let pages = (0..=last).map(|at| EventPage {
        sequence: Some(Sequence::at(at)),
        body: Some(event_page::Body::Event(large.clone())),
        meta: Some(EventMeta {
            correlation_id: order.root.clone(),
            ..EventMeta::default()
        }),
        serialization: None,
    });
    w.append_pages(&order, &pages.collect::<Vec<_>>());
    let mut reader = w.reader();
    let reading = w.hosted().block_outside(reader.begins(&order));
    assert_eq!(reading.given(), 1, "and there is more to come");
    w.apps.kept.reading = Some((reader, reading));
}

/// `write` made while the client reads, and what its read gives then.
async fn read_beside(w: &mut Coordinator, write: &str) {
    let order = w.order();
    match write {
        "a command records events at sequences 5 and 6 on order \"order-1\"" => {
            let two = vec!["ItemAdded".to_string(), "ItemAdded".to_string()];
            w.business("order")
                .every(|answer| answer.events = Some(two));
            let command = w.command(&order, "AddItem");
            w.handle(command).await;
            assert_eq!(w.answer().delivery(), Some("APPLIED"));
        }
        "order \"order-1\" is deleted" => deletes(w, &order).await,
        other => panic!("no such write: {other}"),
    }
    let (reader, reading) = w.apps.kept.reading.take().expect("a read begun");
    w.apps.kept.read = w.hosted().block_outside(reading.finished());
    drop(reader);
}

/// Whether `bytes` hold `these`.
fn contains(bytes: &[u8], these: &str) -> bool {
    let these = these.as_bytes();
    bytes.windows(these.len()).any(|part| part == these)
}

/// Which files of the application's store hold [`NAME`] on the disk: the
/// database's, its log's, and any other beside them that begin as it does.
fn files_naming(w: &mut Coordinator) -> Vec<String> {
    let store = w.hosted().file().to_path_buf();
    let of = store
        .file_name()
        .expect("a file")
        .to_string_lossy()
        .into_owned();
    let beside = fs::read_dir(store.parent().expect("a directory")).expect("listed");
    let files = beside.map(|entry| entry.expect("an entry"));
    files
        .filter(|entry| entry.file_name().to_string_lossy().starts_with(&of))
        .filter(|entry| match fs::read(entry.path()) {
            Ok(bytes) => contains(&bytes, NAME),
            // The last connection to close takes the log with it.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
            Err(error) => panic!("{error}"),
        })
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .collect()
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // C-1800
    given(
        r#"^a client was told that its AddItem command was accepted, its event at sequence (\d+) of order "([\w-]+)"$"#,
        |w, c| {
            Box::pin(async move {
                let order = w.cover("order", c.text(1));
                w.write(&order, &["OrderPlaced", "ItemAdded", "ItemAdded"]);
                w.business("order").sent("AddItem");
                w.started();
                // The process does nothing more than answer.
                w.hosted().halts_once_recorded();
                let command = w.command(&order, "AddItem");
                w.handle(command).await;
                assert_eq!(w.answer().delivery(), Some("APPLIED"));
                assert_eq!(w.pages(&order).len() as u64, c.arg::<u64>(0) + 1);
            })
        },
    ),
    when(
        r"^the application's process is killed right after that answer, and the application starts again$",
        |w, _| {
            w.hosted().crash();
            w.started();
            done()
        },
    ),
    then(
        r#"^order "([\w-]+)" holds that event at sequence (\d+)$"#,
        |w, c| {
            let pages = w.pages(&w.cover("order", c.text(0)));
            assert_eq!(sequences(&pages), (0..=c.arg(1)).collect::<Vec<_>>());
            assert_eq!(types(&pages).pop().as_deref(), Some("ItemAdded"));
            done()
        },
    ),
    // C-1801
    given(
        r#"^order "([\w-]+)" recorded OrderPlaced at sequence 0$"#,
        |w, c| {
            Box::pin(async move {
                sends(w);
                let order = w.cover("order", c.text(0));
                let command = noted(w.command(&order, "RecordOrderPlaced"), "the first");
                w.handle(command).await;
                w.apps.kept.recorded = w.pages(&order).pop();
            })
        },
    ),
    when(
        r#"^order "([\w-]+)" records many further events, and a snapshot of it is saved$"#,
        |w, c| {
            Box::pin(async move {
                let order = w.cover("order", c.text(0));
                for _ in 0..40 {
                    w.record(&order, "ItemAdded", None).await;
                }
                let snapshot = w.stored_snapshot(&order).expect("saved");
                assert_eq!(snapshot.plain_sequence(), 40);
            })
        },
    ),
    when(r#"^an operator deletes order "([\w-]+)"$"#, |w, c| {
        Box::pin(async move {
            let other = w.cover("order", c.text(0));
            w.record(&other, "OrderPlaced", None).await;
            deletes(w, &other).await;
            assert!(is_gone(w, &other));
        })
    }),
    then(
        r#"^order "([\w-]+)" still holds OrderPlaced at sequence 0, with the content, time, cause and version it was recorded with$"#,
        |w, c| {
            let recorded = w.apps.kept.recorded.clone();
            let meta = recorded.as_ref().and_then(|page| page.meta.as_ref());
            let meta = meta.expect("its meta");
            assert!(meta.recorded_at.is_some() && meta.causation.is_some());
            assert!(!meta.program_version.is_empty());
            let first = w.pages(&w.cover("order", c.text(0))).into_iter().next();
            assert_eq!(first, recorded);
            done()
        },
    ),
    // C-1802
    given(
        r#"^(business logic accepted a client's AddItem command for order "order-1" with two events, a snapshot being due with them|the projector "OrderSummary" failed for good on the event at sequence 3 of order "order-1")$"#,
        |w, c| Box::pin(async move { cut_off(w, c.text(0)).await }),
    ),
    when(
        r"^the application crashes while that is being saved, and starts again$",
        |w, _| Box::pin(async move { crashes_saving(w).await }),
    ),
    then(
        r#"^order "([\w-]+)" holds neither event, no handler is handed one of them at the start, and its snapshot is the one from before$"#,
        |w, c| {
            let order = w.cover("order", c.text(0));
            assert_eq!(sequences(&w.pages(&order)), [0, 1, 2]);
            w.settled();
            assert_eq!(handed_to(w, SUMMARY), []);
            let snapshot = w.stored_snapshot(&order).expect("the one from before");
            assert_eq!(snapshot.plain_sequence(), 1);
            done()
        },
    ),
    then(
        r#"^when the client sends the command again, order "([\w-]+)" holds both events and the new snapshot$"#,
        |w, c| {
            Box::pin(async move {
                let command = w.apps.kept.sent.take().expect("the command");
                w.handle(command).await;
                let order = w.cover("order", c.text(0));
                assert_eq!(sequences(&w.pages(&order)), [0, 1, 2, 3, 4]);
                let snapshot = w.stored_snapshot(&order).expect("the new one");
                assert_eq!(snapshot.plain_sequence(), 4);
            })
        },
    ),
    then(r#"^no dead letter of "(\w+)" is listed$"#, |w, _| {
        assert_eq!(w.apps.kept.letters, []);
        done()
    }),
    then(
        r#"^with no further event of the order, "(\w+)" is handed the event at sequence (\d+) again, and when it fails again there is one dead letter, and its position is still before that event$"#,
        |w, c| {
            w.settled();
            let order = w.order();
            assert_eq!(
                handed_to(w, c.text(0)),
                [(order.clone(), "OrderNoted".to_string())]
            );
            let [letter] = &w.letters()[..] else {
                panic!("one: {:?}", w.letters());
            };
            assert_eq!(letter.event.plain_sequence(), c.arg::<u64>(1));
            assert_eq!(w.position(c.text(0), &order), c.arg::<u64>(1));
            done()
        },
    ),
    // C-1803
    given(
        r#"^two processes of one application share a store, SQLite, and in the first business logic is deciding an AddItem command on the 3 events of order "order-1"$"#,
        |w, _| {
            is_deciding(w);
            done()
        },
    ),
    given(
        r#"^two processes of one application share a store, SQLite, and in the first the projector "OrderSummary" is handling the event at sequence 3 of order "order-1"$"#,
        |w, _| Box::pin(async move { is_handling(w).await }),
    ),
    when(
        r#"^the second saves that "OrderSummary" has handled that event, and the first then answers$"#,
        |w, _| {
            handled_elsewhere(w, 4);
            done()
        },
    ),
    when(
        r#"^the second records a fourth event on order "([\w-]+)", and the first then answers$"#,
        |w, c| {
            // Over connections of its own, so the App hears nothing of it.
            w.write(&w.cover("order", c.text(0)), &["OrderNoted"]);
            decided(w);
            done()
        },
    ),
    then(r"^nothing of that answer is saved or sent$", |w, _| {
        let pages = w.pages(&w.order());
        if inline_named(w, SUMMARY).is_some() {
            // The projector's: its position is the other's, and no letter says
            // that it failed.
            assert_eq!(w.position(SUMMARY, &w.order()), pages.len() as u64);
            assert_eq!(w.letters(), []);
            return done();
        }
        // What was decided on three events would be the fourth.
        assert_eq!(types(&pages)[3..], ["OrderNoted", "ItemAdded"]);
        done()
    }),
    then(
        r#"^"(\w+)" is handed the event at sequence (\d+) as the next one$"#,
        |w, c| {
            Box::pin(async move {
                let order = w.order();
                w.record(&order, "ItemAdded", None).await;
                assert_eq!(w.pages(&order).len(), c.arg::<usize>(1) + 1);
                let next = (order, "ItemAdded".to_string());
                assert_eq!(handed_to(w, c.text(0)), [next]);
            })
        },
    ),
    then(
        r"^the command is decided again, on all (\d+) events$",
        |w, c| {
            let delivered = w.business("order").delivered();
            let on = delivered
                .iter()
                .map(|one| one.history().map(|book| book.pages.len()));
            assert_eq!(on.collect::<Vec<_>>(), [Some(3), Some(c.arg(0))]);
            done()
        },
    ),
    // C-1811
    given(
        r#"^order "([\w-]+)" holds events and a snapshot, and the store holds a dead letter for it$"#,
        |w, c| Box::pin(async move { holds_each(w, c.text(0)).await }),
    ),
    when(
        r#"^the application crashes while the delete of order "[\w-]+" is being saved, and starts again$"#,
        |w, _| {
            crashes_deleting(w);
            done()
        },
    ),
    then(
        r"^the events, the snapshot and the dead letter are all there$",
        |w, _| {
            let order = w.order();
            assert_eq!(sequences(&w.pages(&order)), [0, 1, 2, 3]);
            assert!(w.stored_snapshot(&order).is_some());
            assert_eq!(w.letters(), w.apps.kept.letters);
            done()
        },
    ),
    then(
        r#"^no handler is told of a delete, and order "([\w-]+)" takes the next command$"#,
        |w, c| {
            Box::pin(async move {
                let order = w.cover("order", c.text(0));
                w.record(&order, "ItemAdded", None).await;
                assert_eq!(w.answer().delivery(), Some("APPLIED"));
                let handed = handed_to(w, SUMMARY);
                let told = handed.iter().any(|(_, event)| event == "StreamDeleted");
                assert!(!told, "{handed:?}");
            })
        },
    ),
    // C-1804
    given(
        r#"^order "([\w-]+)" holds events at sequences 0 to (\d+), and a client has begun to read them$"#,
        |w, c| {
            sends(w);
            w.speak_of(c.text(0));
            begins_to_read(w, c.arg(1));
            done()
        },
    ),
    when(r"^(.+) before that read is finished$", |w, c| {
        Box::pin(async move { read_beside(w, c.text(0)).await })
    }),
    then(
        r"^the read gives the events at sequences 0 to (\d+), and nothing else$",
        |w, c| {
            let read = &w.apps.kept.read;
            assert_eq!(sequences(read), (0..=c.arg(0)).collect::<Vec<_>>());
            assert!(types(read).iter().all(|event| event == "ItemAdded"));
            done()
        },
    ),
    then(
        r#"^a read that begins afterwards gives (?:the events at sequences 0 to (\d+)|no event, and says that order "[\w-]+" was deleted)$"#,
        |w, c| {
            let order = w.order();
            let mut reader = w.reader();
            let read = w.hosted().block_outside(reader.reads(&order));
            match c.text(0) {
                "" => assert!(matches!(&read[..], [mark] if tombstone::is(mark))),
                _ => assert_eq!(sequences(&read), (0..=c.arg(0)).collect::<Vec<_>>()),
            }
            done()
        },
    ),
    // C-1805
    given(
        r"^two processes of one application share a store, SQLite$",
        |w, _| {
            sends(w);
            w.started();
            done()
        },
    ),
    when(
        r#"^a client is told by the first that its command recorded an event on order "([\w-]+)", and then reads order "[\w-]+" through the second$"#,
        |w, c| {
            Box::pin(async move {
                w.speak_of(c.text(0));
                let order = w.order();
                let second = w.copy();
                let mut reader = w.reader_at(&second);
                // It has read the order before, and could answer from that.
                let before = w.hosted().block_outside(reader.reads(&order));
                assert_eq!(before, []);
                w.record(&order, "ItemAdded", None).await;
                assert_eq!(w.answer().delivery(), Some("APPLIED"));
                w.apps.kept.read = w.hosted().block_outside(reader.reads(&order));
                drop(reader);
                second.stops();
            })
        },
    ),
    then(r"^it is given that event$", |w, _| {
        assert_eq!(types(&w.apps.kept.read), ["ItemAdded"]);
        done()
    }),
    // C-1806
    given(
        r#"^an application whose store is SQLite, and whose order "([\w-]+)" holds events at sequences 0 to (\d+), all handled by the projector "(\w+)"$"#,
        |w, c| {
            Box::pin(async move {
                sends(w);
                run_inline(w, c.text(2), "order");
                w.snapshots = Some(SnapshotPolicy::every(NonZeroU64::MAX));
                w.speak_of(c.text(0));
                let order = w.order();
                let last: u64 = c.arg(1);
                for _ in 0..=last {
                    w.record(&order, "ItemAdded", None).await;
                }
                assert_eq!(w.position(c.text(2), &order), last + 1);
            })
        },
    ),
    when(
        r"^its store is exported and imported into an empty store, <new store>, and its platform starts the same business logic on that$",
        |w, _| {
            w.holds_for("new store", "SQLite");
            moved(w);
            done()
        },
    ),
    then(
        r#"^the next command to order "([\w-]+)" is decided on those (\d+) events, and records its event at sequence (\d+)$"#,
        |w, c| {
            Box::pin(async move {
                let order = w.cover("order", c.text(0));
                w.record(&order, "OrderNoted", None).await;
                let delivered = w.business("order").delivered().pop().expect("asked");
                let history = delivered.history().expect("a history").pages.len();
                assert_eq!(history, c.arg::<usize>(1));
                let last = w.pages(&order).pop().expect("its event");
                assert_eq!(last.plain_sequence(), c.arg::<u64>(2));
                assert_eq!(types(&[last]), ["OrderNoted"]);
            })
        },
    ),
    then(
        r#"^"(\w+)" is handed that event, and none of the \d+ before it$"#,
        |w, c| {
            let noted = (w.order(), "OrderNoted".to_string());
            assert_eq!(handed_to(w, c.text(0)), [noted]);
            done()
        },
    ),
    // C-1812
    given(
        r#"^a store, SQLite, kept in a file, in which order "([\w-]+)" recorded an OrderPlaced event for "Ada Lovelace", an export of that store, and a backup copy of its file$"#,
        |w, c| {
            Box::pin(async move {
                sends(w);
                w.snapshots = Some(SnapshotPolicy::every(NonZeroU64::MAX));
                w.speak_of(c.text(0));
                let command = noted(w.command(&w.order(), "RecordOrderPlaced"), NAME);
                w.handle(command).await;
                assert_eq!(w.answer().delivery(), Some("APPLIED"));
                assert_ne!(files_naming(w), Vec::<String>::new(), "it was written");
                w.apps.kept.copies = Some((exported(w.hosted()), w.hosted().backed_up()));
            })
        },
    ),
    given(
        r"^(nobody else is reading the store|another reader is in the middle of a read of the store)$",
        |w, c| {
            if c.text(0).starts_with("another") {
                w.hosted().is_read_beside();
            }
            done()
        },
    ),
    then(
        r#"^whoever begins to read order "([\w-]+)" after that is given no event of it$"#,
        |w, c| {
            assert!(is_gone(w, &w.cover("order", c.text(0))));
            done()
        },
    ),
    then(
        r#"^"Ada Lovelace" is in none of the bytes that the store keeps on the disk, (as soon as the delete is answered|at the latest once the last connection to the store is closed)$"#,
        |w, c| {
            if c.text(0).starts_with("at the latest") {
                w.hosted().closes();
                until("no file names her", || files_naming(w).is_empty());
            }
            assert_eq!(files_naming(w), Vec::<String>::new());
            done()
        },
    ),
    then(
        r"^the export and the backup copy still hold the OrderPlaced event$",
        |w, _| {
            let (export, backup) = w.apps.kept.copies.take().expect("both");
            assert!(contains(&export, NAME));
            assert!(contains(&export, "OrderPlaced"));
            let order = w.order();
            let backup = Beside::on(&backup);
            let read = backup.block_on(backup.store.read(sref(&order), 0, None));
            let read = read.expect("read").pages;
            assert_eq!(types(&read), ["OrderPlaced"]);
            let event = page_event(&read[0]).expect("the event");
            assert!(contains(&event.value, NAME));
            done()
        },
    ),
];
