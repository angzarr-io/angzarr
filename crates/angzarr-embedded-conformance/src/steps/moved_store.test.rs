//! What an imported store keeps (store_transfer.feature, C-1210): the
//! application's file is exported (angzarr-store-transfer), imported into
//! another, empty one, and the application is started on that.

use angzarr_embedded::angzarr_ports::{RuntimeStore as _, Suspension};
use angzarr_embedded::v1::{
    command_cause, event_meta, event_page, ClientCause, CommandBook, CommandCause, EventMeta,
    EventPage, Sequence, Snapshot,
};
use angzarr_embedded::{Any, Letter, SnapshotPolicy, Timestamp, WireTime};
use angzarr_store_transfer::{descriptor_pool, export, import};
use prost::Message as _;
use prost_types::field_descriptor_proto::{Label, Type};
use prost_types::{DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet};
use std::num::{NonZeroU32, NonZeroU64};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::built_here::OrderState;
use crate::tests::deletes::deletes;
use crate::tests::handler_failure::handed_to;
use crate::tests::hosted::Hosted;
use crate::tests::policy::{internal, locked};
use crate::tests::projecting::{inline_named, run_inline, Broken};
use crate::tests::world::{root, Coordinator};

/// The projector of these rows.
const SUMMARY: &str = "OrderSummary";

/// What a store holds that owes nobody anything, and a projector that the
/// application has since it was moved.
const HANDLED: &str = "an event of order \"order-1\" that every handler had handled";
const NEW: &str = "OrderBoard";

/// The messages that these rows' stores hold, each with one text.
const MESSAGES: &[&str] = &["OrderPlacedV1", "OrderPlaced", "ItemAdded", "OrderNoted"];

/// What the first store held.
#[derive(Default)]
pub(crate) struct Moved {
    letters: Vec<Letter>,
}

/// The descriptors of what the stores hold, as an application gives its own.
fn descriptors() -> Vec<u8> {
    let message = |name: &str, field: &str, kind: Type| DescriptorProto {
        name: Some(name.to_string()),
        field: vec![FieldDescriptorProto {
            name: Some(field.to_string()),
            number: Some(1),
            label: Some(Label::Optional.into()),
            r#type: Some(kind.into()),
            ..FieldDescriptorProto::default()
        }],
        ..DescriptorProto::default()
    };
    let events = MESSAGES
        .iter()
        .map(|name| message(name, "note", Type::String));
    let state = message("OrderState", "events", Type::Uint64);
    let file = FileDescriptorProto {
        name: Some("orders/v1/orders.proto".to_string()),
        package: Some("orders.v1".to_string()),
        message_type: events.chain([state]).collect(),
        syntax: Some("proto3".to_string()),
        ..FileDescriptorProto::default()
    };
    FileDescriptorSet { file: vec![file] }.encode_to_vec()
}

/// What a message holds whose one text is `note`.
fn content(note: &str) -> Vec<u8> {
    let length = u8::try_from(note.len()).expect("short");
    [&[0x0a, length], note.as_bytes()].concat()
}

/// `book`, its message holding `note`.
pub(crate) fn noted(mut book: CommandBook, note: &str) -> CommandBook {
    let page = book.page.as_mut().expect("a page");
    page.payload.as_mut().expect("a payload").value = content(note).into();
    book
}

/// The event `name` at `sequence`, with a content, a cause and a time of its own.
fn told(sequence: u64, name: &str) -> EventPage {
    let note = format!("note {sequence}");
    let cause = CommandCause {
        command_id: Some(root(&note)),
        provenance: Some(command_cause::Provenance::Client(ClientCause {})),
    };
    EventPage {
        sequence: Some(Sequence::at(sequence)),
        body: Some(event_page::Body::Event(Any {
            type_url: format!("/orders.v1.{name}"),
            value: content(&note).into(),
        })),
        meta: Some(EventMeta {
            correlation_id: Some(root("order-1")),
            causation: Some(event_meta::Causation::Command(cause)),
            recorded_at: Some(WireTime::of(Timestamp::constant(
                1_600_000_000 + i64::try_from(sequence).expect("small"),
                7,
            ))),
            program_version: "1.0.0".to_string(),
        }),
        serialization: None,
    }
}

/// The store of the scenario's application holds what the row says.
async fn holds(w: &mut Coordinator, held: &str) {
    // A state is written where a row says so alone.
    w.snapshots = Some(SnapshotPolicy::every(NonZeroU64::MAX));
    if held.contains(SUMMARY) {
        run_inline(w, SUMMARY, "order");
    }
    let business = w.business("order");
    for command in ["RecordOrderPlaced", "RecordItemAdded", "RecordOrderNoted"] {
        business.sent(command);
    }
    let order = w.order();
    match held {
        "three events of order \"order-1\", the first in the format of an earlier release" => {
            let names = (0..).zip(["OrderPlacedV1", "ItemAdded", "OrderNoted"]);
            let pages: Vec<EventPage> = names.map(|(at, name)| told(at, name)).collect();
            w.append_pages(&order, &pages);
        }
        "a snapshot of order \"order-1\" at sequence 2, its last event" => snapshotted(w),
        "a dead letter of the projector \"OrderSummary\"" => {
            let projector = inline_named(w, SUMMARY).expect("the projector");
            let fails = Broken::Fails(internal("LEDGER_BROKEN"));
            *locked(&projector.broken) = Some(("OrderPlaced".to_string(), fails));
            w.record(&order, "OrderPlaced", None).await;
            assert_eq!(w.letters().len(), 1);
        }
        "the position of the projector \"OrderSummary\" past sequence 3 of order \"order-1\"" => {
            for event in ["OrderPlaced", "ItemAdded", "ItemAdded", "OrderNoted"] {
                w.record(&order, event, None).await;
            }
            assert_eq!(w.position(SUMMARY, &order), 4);
        }
        "an event of order \"order-1\" that the projector \"OrderSummary\" had still to handle" => {
            w.record(&order, "OrderPlaced", None).await;
            // By another process, so that nothing here hears of it.
            w.write_untold(&order, &["ItemAdded"], &[SUMMARY]);
            assert_eq!(w.position(SUMMARY, &order), 1);
        }
        HANDLED => {
            run_inline(w, SUMMARY, "order");
            w.record(&order, "OrderPlaced", None).await;
            assert_eq!(w.position(SUMMARY, &order), 1);
        }
        "angzarr's suspension of the projector \"OrderSummary\", and an event of order \"order-1\" recorded since" => {
            // By the App, at the first stream that its projector stops at.
            w.suspend_after = Some(NonZeroU32::MIN);
            let projector = inline_named(w, SUMMARY).expect("the projector");
            let fails = Broken::Fails(internal("LEDGER_BROKEN"));
            *locked(&projector.broken) = Some(("OrderPlaced".to_string(), fails));
            let other = w.cover("order", "order-2");
            w.record(&other, "OrderPlaced", None).await;
            assert_eq!(suspended(w, SUMMARY), [Suspension::of_handler(SUMMARY)]);
            forgets(w);
            w.record(&order, "OrderPlaced", None).await;
            assert_eq!(handed_to(w, SUMMARY), []);
        }
        "the mark that order \"order-2\" was deleted" => {
            let other = w.cover("order", "order-2");
            w.record(&other, "OrderPlaced", None).await;
            deletes(w, &other).await;
        }
        other => panic!("no such store: {other}"),
    }
}

/// Three events, and what the state is after them.
fn snapshotted(w: &mut Coordinator) {
    let order = w.order();
    w.write(&order, &["OrderPlaced", "ItemAdded", "OrderNoted"]);
    let aggregate = w.aggregate("order");
    aggregate.state_type = "orders.v1.OrderState".to_string();
    let state = OrderState {
        events: 3,
        ..OrderState::default()
    };
    let snapshot = Snapshot {
        sequence: Some(Sequence::at(2)),
        state: Some(Any {
            type_url: format!("/{}", aggregate.state_type),
            value: state.encode_to_vec().into(),
        }),
        program_version: aggregate.program_version.clone(),
        serialization: None,
    };
    w.keep_snapshot(&order, &snapshot);
}

/// The export of the store of `hosted`.
pub(crate) fn exported(hosted: &Hosted) -> Vec<u8> {
    let pool = descriptor_pool(&[&descriptors()]).expect("the application's descriptors");
    let mut file = Vec::new();
    let exported = hosted.outside(|store| export(store, &pool, &mut file));
    exported.expect("exported");
    file
}

/// Every projector handles what it is handed from here on, and what it was handed
/// is forgotten.
fn forgets(w: &Coordinator) {
    for projector in &w.projecting {
        locked(&projector.handed).clear();
        *locked(&projector.broken) = None;
    }
}

/// How the store holds the handler `name` suspended.
fn suspended(w: &mut Coordinator, name: &str) -> Vec<Suspension> {
    let held = (w.hosted()).outside(|store| store.suspensions(name));
    let held = held.expect("read").into_iter();
    held.map(|held| held.suspension).collect()
}

/// The store exported, and imported into the empty one that the application
/// then runs on.
pub(crate) fn moved(w: &mut Coordinator) {
    w.apps.moved = Moved {
        letters: w.letters(),
    };
    forgets(w);
    let mut first = std::mem::replace(w.hosted(), Hosted::new());
    first.crash();
    let file = exported(&first);
    // Nothing is left of the first.
    drop(first);
    imported(w.hosted(), &file);
    if w.row.get("held").is_some_and(|held| held == HANDLED) {
        run_inline(w, NEW, "order");
    }
    w.started();
}

/// `file`, an export, imported into the empty store of `hosted`.
pub(crate) fn imported(hosted: &Hosted, file: &[u8]) {
    let pool = descriptor_pool(&[&descriptors()]).expect("the application's descriptors");
    let imported = hosted.outside(|store| import(store, &pool, file));
    imported.expect("imported");
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(r"^a store, SQLite, that holds (.+)$", |w, c| {
        Box::pin(async move { holds(w, c.text(0)).await })
    }),
    when(
        r"^it is exported and imported into an empty one, <new store>, and the application is started on that$",
        |w, _| {
            w.holds_for("new store", "SQLite");
            moved(w);
            done()
        },
    ),
    then(
        r#"^order "order-1" holds the same three, each at its sequence, with its content, cause and time, and in the format it was written in$"#,
        |w, _| {
            let names = (0..).zip(["OrderPlacedV1", "ItemAdded", "OrderNoted"]);
            let written: Vec<EventPage> = names.map(|(at, name)| told(at, name)).collect();
            assert_eq!(w.pages(&w.order()), written);
            done()
        },
    ),
    then(
        r#"^the next command to order "order-1" is decided on that snapshot, and no event is read$"#,
        |w, _| {
            Box::pin(async move {
                w.record(&w.order(), "OrderPlaced", None).await;
                assert_eq!(w.answer().delivery(), Some("APPLIED"));
                let delivered = w.business("order").delivered();
                let history = delivered[0].history().expect("a history");
                let snapshot = history.snapshot.as_ref().expect("the snapshot");
                assert_eq!(snapshot.plain_sequence(), 2);
                assert_eq!(history.pages, []);
            })
        },
    ),
    then(
        r"^the dead letter is listed under the same id, with the same event, reason and time of the failure$",
        |w, _| {
            let before = std::mem::take(&mut w.apps.moved.letters);
            assert_eq!(before.len(), 1);
            assert_eq!(w.letters(), before);
            done()
        },
    ),
    then(
        r#"^"(\w+)" is handed it at this start, with no further event of the order$"#,
        |w, c| {
            w.settled();
            let left = (w.order(), "ItemAdded".to_string());
            assert_eq!(handed_to(w, c.text(0)), [left]);
            done()
        },
    ),
    then(
        r"^a projector that is new in the application is not handed it at this start$",
        |w, _| {
            w.settled();
            assert_eq!(handed_to(w, NEW), []);
            assert_eq!(w.position(NEW, &w.order()), 0);
            done()
        },
    ),
    then(
        r#"^"(\w+)" is still suspended, and is not handed that event$"#,
        |w, c| {
            Box::pin(async move {
                // Not even once another tells it of its stream.
                w.record(&w.order(), "OrderNoted", None).await;
                assert_eq!(handed_to(w, c.text(0)), []);
                let kept = suspended(w, c.text(0));
                assert_eq!(kept, [Suspension::of_handler(c.text(0))]);
            })
        },
    ),
    then(
        r#"^a command to order "([\w-]+)" is refused with reason (\w+)$"#,
        |w, c| {
            Box::pin(async move {
                let other = w.cover("order", c.text(0));
                w.record(&other, "OrderPlaced", None).await;
                assert_eq!(w.answer().reason(), Some(c.text(1)), "{:?}", w.answer());
            })
        },
    ),
];
