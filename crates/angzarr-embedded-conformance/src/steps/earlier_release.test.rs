//! What a store notes of its format, and a store of an earlier release: a file
//! at the schema of that release, made by the migrations that it had, its rows
//! written as it wrote them, and opened by this one.

use std::path::{Path, PathBuf};

use angzarr_embedded::angzarr_ports::angzarr_proto::wire::{v0, WireVersion};
use angzarr_embedded::angzarr_ports::{Letter, StoreError, Why, WireStamp};
use angzarr_embedded::v1::event_meta::Causation;
use angzarr_embedded::v1::{
    event_page, fact_cause, CommandCause, ComponentKind, Diagnostic, EventMeta, EventPage,
    FactCause, FactOrigin, Sequence, Uuid,
};
use angzarr_embedded::{Any, Input, Timestamp, WireTime};
use angzarr_store_sqlite::{connect, SqliteStore};
use file_system::Fs as _;
use prost::Message as _;
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection};
use sqlx::{ConnectOptions as _, Connection as _, Row as _};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::fs;
use crate::tests::world::Coordinator;

/// The migrations that the store ships, which are never edited.
const MIGRATIONS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../angzarr-store-sqlite/migrations/sqlite"
);

/// The last of them that the earlier release had: the dead letters are kept as
/// this release keeps them, and this one has more to apply.
const EARLIER: i64 = 23;

/// The events of the order that the earlier release recorded, and how many of
/// them its projector handled before one failed.
const RECORDED: u64 = 3;
const HANDLED: u64 = 2;

/// What these scenarios hold between their steps.
#[derive(Default)]
pub(crate) struct Earlier {
    file: PathBuf,
    /// The file's bytes before anything of this release touched it.
    before: Vec<u8>,
    stamp: Option<WireStamp>,
    /// What the program's last start came to.
    started: Option<Result<(), StoreError>>,
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r"^a store, SQLite, that the build opens for the first time$",
        |w, _| {
            let file = w.hosted().beside("store-of-none.db");
            w.apps.earlier.file = file;
            assert_eq!(stamp_at(w), None, "there is none yet");
            done()
        },
    ),
    given(
        r#"^a store, SQLite, written by "io\.angzarr\.v1"$"#,
        |w, _| {
            left_by_an_earlier_release(w, WireVersion::V1, true);
            done()
        },
    ),
    given(
        r#"^a store, SQLite, written by an earlier release, noting its format(?:, that holds (?:events of )?order "order-1"(, the position of the projector "OrderSummary" on it, and a dead letter of "OrderSummary")?)?$"#,
        |w, c| {
            let handled = !c.text(0).is_empty();
            left_by_an_earlier_release(w, WireVersion::V0, handled);
            done()
        },
    ),
    when(r"^the store is opened$", |w, _| {
        opens(w);
        w.apps.earlier.stamp = stamp_at(w);
        done()
    }),
    when(
        r"^the stamp is read at its path before any open$",
        |w, _| {
            w.apps.earlier.stamp = stamp_at(w);
            done()
        },
    ),
    then(
        r#"^the (?:store's )?stamp is oldest "([\w.]+)" and newest "([\w.]+)"$"#,
        |w, c| {
            let stamp = w.apps.earlier.stamp.expect("a stamp");
            assert_eq!(stamp.oldest.package(), Some(c.text(0)));
            assert_eq!(stamp.newest.package(), Some(c.text(1)));
            done()
        },
    ),
    then(r"^the store is as it was$", |w, _| {
        as_it_was(w);
        done()
    }),
    when(
        r"^this release opens it(, and a command records another event on order .+)?$",
        |w, c| {
            Box::pin(async move {
                opens(w);
                if !c.text(0).is_empty() {
                    records_another(w).await;
                }
            })
        },
    ),
    then(
        r#"^each event of order "order-1" reads in the present format, with the sequence, content, cause, correlation, time and version it was recorded with$"#,
        |w, _| {
            let order = w.order();
            let expected: Vec<EventPage> = (0..RECORDED).map(|at| present(w, at)).collect();
            assert_eq!(w.pages(&order), expected);
            done()
        },
    ),
    then(
        r#"^"OrderSummary" is handed no event that it had handled, and its dead letter is listed as before$"#,
        |w, _| {
            letter_as_before(w);
            crate::tests::deletes::follows(w, "projector", "OrderSummary");
            w.started().caught_up("OrderSummary");
            let books = crate::tests::processed::handed(w, "OrderSummary", &w.order());
            let handed: Vec<u64> = (books.iter().flat_map(|book| &book.pages))
                .map(EventPage::plain_sequence)
                .collect();
            assert_eq!(handed, [HANDLED], "the one that failed alone");
            done()
        },
    ),
    then(
        r"^the events of the earlier release are stored byte for byte as they were$",
        |w, _| {
            let expected: Vec<(u8, Vec<u8>)> = (0..RECORDED)
                .map(|at| (WireVersion::V0.0, old(w, at).encode_to_vec()))
                .collect();
            let stored = stored(w);
            assert_eq!(stored.len() as u64, RECORDED + 1, "theirs and the new one");
            assert_eq!(stored[..expected.len()], expected);
            done()
        },
    ),
    then(
        r"^the new event is stored in the present format$",
        |w, _| {
            let (wire, bytes) = stored(w).pop().expect("the new event");
            assert_eq!(wire, WireVersion::CURRENT.0);
            let read = w.pages(&w.order()).pop();
            assert_eq!(EventPage::decode(&bytes[..]).ok(), read);
            done()
        },
    ),
    // C-1807
    when(
        r"^a program that embeds angzarr, its platform (saying nothing about updates|keeping updates for a step of its own), is started on it$",
        |w, c| {
            // What the program takes, before it starts.
            w.business("order").sent("AddItem");
            w.hosted().updates = match c.text(0) {
                "saying nothing about updates" => connect::Settings::default().migrate,
                _ => connect::Migrate::Refuse,
            };
            starts(w);
            done()
        },
    ),
    then(
        r"^the store is brought up to date, and the application runs$",
        |w, _| Box::pin(up_to_date_and_running(w)),
    ),
    then(
        r"^it does not start, for reason (\w+), the store is as it was, and after that step the application runs$",
        |w, c| {
            Box::pin(async move {
                let started = w.apps.earlier.started.take().expect("it was started");
                let refused = started.expect_err("it does not start");
                assert_eq!(refused.code(), c.text(0));
                as_it_was(w);
                // The step of its own: the platform opens the store to update it,
                // and closes it.
                let file = w.apps.earlier.file.clone();
                w.hosted().block_outside(async {
                    let updated = connect::to_write(&file, &connect::Settings::default()).await;
                    let updated = SqliteStore::over(updated.expect("the update"));
                    updated.close().await.expect("closed");
                });
                starts(w);
                up_to_date_and_running(w).await;
            })
        },
    ),
];

/// The program is started on the file, which nothing else of this release has
/// opened.
fn starts(w: &mut Coordinator) {
    let file = w.apps.earlier.file.clone();
    let started = w.started_on(file);
    w.apps.earlier.started = Some(started);
}

/// The scenario's App is on the file from here on, which this release opens.
fn opens(w: &mut Coordinator) {
    let file = w.apps.earlier.file.clone();
    w.hosted().moves_to(file);
}

/// The stamp of the scenario's file, read without an open.
fn stamp_at(w: &mut Coordinator) -> Option<WireStamp> {
    let file = w.apps.earlier.file.clone();
    let (fs, settings) = (fs(), connect::Settings::default());
    let read = connect::wire_stamp_at(&fs, &file, &settings);
    let stamp = w.hosted().block_outside(read);
    stamp.expect("the stamp reads")
}

/// How many migrations the store at `file` has had.
fn updates(w: &mut Coordinator, file: &Path) -> usize {
    let (fs, settings) = (fs(), connect::Settings::default());
    let read = connect::ledger_at(&fs, file, &settings);
    let ledger = w.hosted().block_outside(read);
    let ledger = ledger.expect("the ledger reads");
    ledger.expect("a store").len()
}

fn as_it_was(w: &mut Coordinator) {
    let earlier = &w.apps.earlier;
    let now = fs().read(&earlier.file).expect("the file");
    assert!(now == earlier.before, "the file's bytes are the same");
    let file = earlier.file.clone();
    assert_eq!(updates(w, &file) as i64, EARLIER);
}

/// The store has had every update of this release, as a new one has, and the App
/// on it records what it is sent.
async fn up_to_date_and_running(w: &mut Coordinator) {
    let started = w.apps.earlier.started.take();
    assert_eq!(started, Some(Ok(())), "it runs");
    let file = w.apps.earlier.file.clone();
    let new = w.hosted().beside("new.db");
    let settings = connect::Settings::default();
    let opened = w.hosted().block_outside(connect::to_write(&new, &settings));
    let _new = SqliteStore::over(opened.expect("a new store"));
    let all = updates(w, &new);
    assert!(all as i64 > EARLIER, "there is something to update");
    assert_eq!(updates(w, &file), all);
    records_another(w).await;
    let recorded = w.pages(&w.order()).len() as u64;
    assert_eq!(recorded, RECORDED + 1, "on the events that it held");
}

/// A command of a client, which records an event on the order.
async fn records_another(w: &mut Coordinator) {
    let order = w.order();
    let command = w.command(&order, "AddItem");
    w.handle(Input::from(command)).await;
    assert_eq!(w.answer().delivery(), Some("APPLIED"), "{:?}", w.answer());
}

/// When the event at `at` was recorded.
fn recorded_at(at: u64) -> Timestamp {
    Timestamp::constant(
        1_600_000_000 + i64::try_from(at).expect("a small number"),
        5,
    )
}

/// The id of the message that recorded the event at `at`, of 16 bytes.
fn message_id(at: u64) -> Vec<u8> {
    vec![u8::try_from(0xa0 + at).expect("a small number"); 16]
}

/// The event at `at` of the order as the earlier release wrote it: of a fact, if
/// it is the last, and of a command before.
fn old(w: &mut Coordinator, at: u64) -> v0::EventPage {
    let correlation = w.order().root.expect("a root").value;
    let last = at + 1 == RECORDED;
    v0::EventPage {
        payload: Some(content(w, at)),
        meta: Some(v0::EventMeta {
            command_id: Some(v0::Uuid {
                value: message_id(at).into(),
            }),
            fact: last.then(|| v0::FactOrigin {
                external_id: "delivery-1".to_string(),
                description: "a webhook".to_string(),
            }),
            correlation_id: Some(v0::Uuid { value: correlation }),
            recorded_at: Some(WireTime::of(recorded_at(at))),
            rules_version: "0.9.0".to_string(),
        }),
        sequence: at,
    }
}

/// The same event, as this release has it.
fn present(w: &mut Coordinator, at: u64) -> EventPage {
    let id = Some(Uuid {
        value: message_id(at).into(),
    });
    let causation = match at + 1 == RECORDED {
        true => Causation::Fact(FactCause {
            fact_id: id,
            provenance: Some(fact_cause::Provenance::External(FactOrigin {
                external_id: "delivery-1".to_string(),
                description: "a webhook".to_string(),
            })),
        }),
        false => Causation::Command(CommandCause {
            command_id: id,
            provenance: None,
        }),
    };
    EventPage {
        body: Some(event_page::Body::Event(content(w, at))),
        meta: Some(EventMeta {
            causation: Some(causation),
            correlation_id: w.order().root,
            recorded_at: Some(WireTime::of(recorded_at(at))),
            rules_version: "0.9.0".to_string(),
        }),
        sequence: Some(Sequence::at(at)),
        serialization: None,
    }
}

fn content(w: &mut Coordinator, at: u64) -> Any {
    Any {
        type_url: w.type_url("order", "ItemAdded"),
        value: format!("item {at}").into_bytes().into(),
    }
}

/// Why the projector failed on the event that its dead letter holds.
fn why() -> Diagnostic {
    Diagnostic {
        code: "order-summary-down".to_string(),
        ..Diagnostic::default()
    }
}

/// The one dead letter is what the earlier release wrote.
fn letter_as_before(w: &mut Coordinator) {
    let letters = w.letters();
    let [letter] = &letters[..] else {
        panic!("one letter: {letters:?}");
    };
    let Letter {
        handler,
        handler_kind,
        stream,
        event,
        failures,
        first,
        latest,
        ..
    } = letter;
    assert_eq!(handler, "OrderSummary");
    assert_eq!(*handler_kind, ComponentKind::Projector);
    assert_eq!(*stream, w.order());
    assert_eq!(*event, present(w, HANDLED));
    assert_eq!(*failures, 4);
    assert_eq!((first.at, latest.at), (recorded_at(10), recorded_at(11)));
    assert_eq!(first.why, Why::Reason(why()));
    assert_eq!(latest.why, Why::Reason(why()));
}

/// A new file beside the App's, as the earlier release left it: at its schema,
/// noting that it was written in the format `wire`, and holding the order's
/// events, and, if one `handled` them, what it kept of its projector.
fn left_by_an_earlier_release(w: &mut Coordinator, wire: WireVersion, handled: bool) {
    w.speak_of("order-1");
    let file = w.hosted().beside("earlier.db");
    let pages: Vec<Vec<u8>> = (0..RECORDED)
        .map(|at| match wire {
            WireVersion::V0 => old(w, at).encode_to_vec(),
            _ => present(w, at).encode_to_vec(),
        })
        .collect();
    let letter = present(w, HANDLED).encode_to_vec();
    let root = w.order().root.expect("a root").value.to_vec();
    let options = SqliteConnectOptions::new()
        .filename(&file)
        .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
        .create_if_missing(true);
    w.hosted().block_outside(async {
        let mut conn = options.connect().await.expect("a new file");
        let shipped = sqlx::migrate::Migrator::new(Path::new(MIGRATIONS)).await;
        let shipped = shipped.expect("the migrations read");
        let made = shipped.run_to(EARLIER, &mut conn).await;
        made.expect("the earlier release's schema");
        notes(&mut conn, wire).await;
        for (at, page) in (0..).zip(&pages) {
            records(&mut conn, wire, (&root, at), page).await;
        }
        if handled {
            keeps_of_the_projector(&mut conn, &root, &letter).await;
        }
        conn.close().await.expect("closed");
    });
    let before = fs().read(&file).expect("the file");
    w.apps.earlier = Earlier {
        file,
        before,
        ..Earlier::default()
    };
}

/// The store notes `wire`, as its release did when it made it.
async fn notes(conn: &mut SqliteConnection, wire: WireVersion) {
    let stamp = "INSERT INTO wire_stamp (id, oldest, newest) VALUES (1, ?1, ?1)";
    let noted = sqlx::query(stamp).bind(wire.0).execute(&mut *conn).await;
    noted.expect("the format is noted");
    let ran = "UPDATE backfills SET done = 1";
    let ran = sqlx::query(ran).execute(conn).await;
    ran.expect("and is noted once");
}

/// The event at `at` of the order at `root`, `page` in the format `wire`.
async fn records(
    conn: &mut SqliteConnection,
    wire: WireVersion,
    (root, at): (&[u8], u64),
    page: &[u8],
) {
    let insert = "INSERT INTO events (domain, edition, root, sequence, command_id, page, \
                  correlation_id, recorded_at, wire) \
                  VALUES ('order', '', ?1, ?2, ?3, ?4, ?1, ?5, ?6)";
    let recorded = sqlx::query(insert)
        .bind(root)
        .bind(i64::try_from(at).expect("a small number"))
        .bind(message_id(at))
        .bind(page)
        .bind(i64::try_from(recorded_at(at).as_nanosecond()).expect("before 2262"))
        .bind(wire.0)
        .execute(conn)
        .await;
    recorded.expect("the event is recorded");
}

/// What the earlier release kept of "OrderSummary" on the order at `root`: that
/// it handled [`HANDLED`] of its events, and that it failed on `event`, the next.
async fn keeps_of_the_projector(conn: &mut SqliteConnection, root: &[u8], event: &[u8]) {
    let position = "INSERT INTO positions (handler, domain, edition, root, next) \
                    VALUES ('OrderSummary', 'order', '', ?, ?)";
    let next = i64::try_from(HANDLED).expect("a small number");
    let kept = sqlx::query(position).bind(root).bind(next);
    kept.execute(&mut *conn).await.expect("the position");
    let letter = "INSERT INTO dead_letters (handler, handler_kind, domain, edition, root, event, \
                  failures, first_at, first_why_kind, first_why, latest_at, latest_why_kind, \
                  latest_why) \
                  VALUES ('OrderSummary', ?, 'order', '', ?, ?, 4, ?, 'reason', ?, ?, 'reason', ?)";
    let kept = sqlx::query(letter)
        .bind(i32::from(ComponentKind::Projector))
        .bind(root)
        .bind(event)
        .bind(prost_types::Timestamp::of(recorded_at(10)).encode_to_vec())
        .bind(why().encode_to_vec())
        .bind(prost_types::Timestamp::of(recorded_at(11)).encode_to_vec())
        .bind(why().encode_to_vec());
    kept.execute(conn).await.expect("the dead letter");
}

/// The order's events as the file holds them: each one's format, and its bytes.
fn stored(w: &mut Coordinator) -> Vec<(u8, Vec<u8>)> {
    let options = SqliteConnectOptions::new().filename(&w.apps.earlier.file);
    w.hosted().block_outside(async {
        let mut conn = options.connect().await.expect("the file opens");
        let all = "SELECT wire, page FROM events ORDER BY sequence";
        let rows = sqlx::query(all).fetch_all(&mut conn).await;
        let rows = rows.expect("the events read");
        conn.close().await.expect("closed");
        (rows.iter().map(|row| (row.get(0), row.get(1)))).collect()
    })
}
