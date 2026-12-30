//! The import half: a file read, held to its end, decoded and landed into
//! an empty store, or refused with nothing landed; `check` as a dry run.

use angzarr_ports::SignedDuration;
use std::io::Write as _;

use angzarr_ports::angzarr_proto::v1::event_page::Body;
use angzarr_ports::angzarr_proto::v1::{
    meta_event, Cover, EventMeta, EventPage, FactOrigin, MetaEvent, Sequence, Snapshot, StreamEnded,
};
use angzarr_ports::angzarr_proto::Any;
use angzarr_ports::buffer::FactKey;
use angzarr_ports::contract::{every_letter, fails, put_failure, put_snapshot, Fails};
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{
    AppliedMigration, EventStore, Export, ExportRow, Import, ImportRow, Imported, Mark, Migration,
    Migrations, RuntimeStore, SeenFact, StoreError, StreamRef, Suspended, Suspension, Timestamp,
    Uuid, Why, WireTime, Write,
};
use angzarr_store_transfer::{
    check, descriptor_pool, export, import, DescriptorPool, ImportError, SCHEMA_VERSION,
};
use prost::Message;
use prost_types::field_descriptor_proto::{Label, Type};
use prost_types::{DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet};
use serde_json::{json, Value};

fn uuid(n: u8) -> Uuid {
    Uuid::from_bytes([n; 16])
}

fn stream() -> StreamRef<'static> {
    StreamRef::main("tasks", uuid(1))
}

/// The pool of an application that has angzarr's own types and Protobuf's
/// `Duration`, which none of those uses.
fn pool() -> DescriptorPool {
    let field = |name: &str, number, kind: Type| FieldDescriptorProto {
        name: Some(name.to_string()),
        number: Some(number),
        label: Some(Label::Optional.into()),
        r#type: Some(kind.into()),
        ..Default::default()
    };
    let duration = DescriptorProto {
        name: Some("Duration".to_string()),
        field: vec![
            field("seconds", 1, Type::Int64),
            field("nanos", 2, Type::Int32),
        ],
        ..Default::default()
    };
    let file = FileDescriptorProto {
        name: Some("google/protobuf/duration.proto".to_string()),
        package: Some("google.protobuf".to_string()),
        message_type: vec![duration],
        syntax: Some("proto3".to_string()),
        ..Default::default()
    };
    let set = FileDescriptorSet { file: vec![file] };
    descriptor_pool(&[&set.encode_to_vec()]).unwrap()
}

/// A payload the pool resolves: angzarr's own `FactOrigin`, standing in
/// for an app's event.
fn origin(id: &str) -> Any {
    Any {
        type_url: "/io.angzarr.v1.FactOrigin".to_string(),
        value: FactOrigin {
            external_id: id.to_string(),
            description: "test".to_string(),
        }
        .encode_to_vec()
        .into(),
    }
}

fn page(sequence: u64) -> EventPage {
    EventPage {
        body: Some(Body::Event(origin(&format!("event-{sequence}")))),
        meta: Some(EventMeta {
            causation: None,
            correlation_id: Some(uuid(0xCC).into()),
            recorded_at: Some(WireTime::of(Timestamp::constant(
                1_761_930_950 + sequence as i64,
                139_429_316,
            ))),
            rules_version: "markup-1".to_string(),
        }),
        sequence: Some(Sequence::at(sequence)),
        serialization: None,
    }
}

/// A store of every kind of row a file holds: pages, a snapshot, a
/// position, a dead letter.
async fn source() -> MemoryStore {
    let store = MemoryStore::new();
    let pages = [page(0), page(1), page(2)];
    let positions = [Mark {
        stream: stream(),
        expected: 0,
        next: 2,
    }];
    let failure = letter_on(stream(), 2);
    store
        .write(Write {
            marks: &positions,
            failure: Some(failure.failed()),
            ..Write::append("projector", stream(), 0, &pages)
        })
        .await
        .unwrap();
    let snapshot = Snapshot {
        sequence: Some(Sequence::at(1)),
        state: Some(origin("state")),
        rules_version: "markup-1".to_string(),
        serialization: None,
    };
    put_snapshot(&store, stream(), &snapshot).await.unwrap();
    store
}

async fn exported<S: Export + Migrations>(store: &S) -> Vec<u8> {
    let mut out = Vec::new();
    export(store, &pool(), &mut out).await.unwrap();
    out.flush().unwrap();
    out
}

fn lines(file: &[u8]) -> Vec<Value> {
    (std::str::from_utf8(file).unwrap().lines())
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn file(lines: &[Value]) -> Vec<u8> {
    let mut out = String::new();
    for line in lines {
        out.push_str(&serde_json::to_string(line).unwrap());
        out.push('\n');
    }
    out.into_bytes()
}

/// Whether `store` holds no row at all.
async fn empty(store: &MemoryStore) -> bool {
    store.export().await.unwrap().is_empty()
}

/// WHY: the crossing itself, at the current version: a file imports into
/// an empty store with every row where it was, and the store exports back
/// to the same bytes; nothing was lost or reshaped.
#[tokio::test]
async fn an_export_imports_and_exports_back_to_its_own_bytes() {
    let original = exported(&source().await).await;
    let target = MemoryStore::new();
    let imported = import(&target, &pool(), original.as_slice()).await.unwrap();
    assert_eq!(
        imported,
        Imported {
            streams: 1,
            pages: 3,
            snapshots: 1,
            positions: 1,
            dead_letters: 1,
            outbox: 0,
            feeds: 0,
            facts: 0,
            seen_facts: 0,
            suspensions: 0,
        }
    );
    assert_eq!(
        target.read(stream(), 0, None).await.unwrap().pages,
        [page(0), page(1), page(2)]
    );
    assert_eq!(exported(&target).await, original);
}

/// WHY (STORE-MOVE-001, C-1210): what a handler had still to hear of is handled at the
/// first start on the new store, and old history is given to nobody: the file has the
/// outbox's entry with its hearer, and none for an event that has none.
#[tokio::test]
async fn a_moved_store_has_the_outbox_entries_that_the_old_one_had() {
    let at = |sequence| ImportRow::Outbox {
        stream: stream().to_cover(),
        hearer: "h".to_string(),
        sequence,
    };
    let paged = |sequence| ImportRow::Page {
        stream: stream().to_cover(),
        page: Box::new(page(sequence)),
    };
    let old = MemoryStore::new();
    old.import(&[paged(0), paged(1), at(1)]).await.unwrap();
    let new = MemoryStore::new();
    let file = exported(&old).await;
    import(&new, &pool(), file.as_slice()).await.unwrap();
    let rows = new.export().await.unwrap().into_iter();
    let rows: Vec<_> = rows
        .filter(|row| matches!(row, ExportRow::Outbox { .. }))
        .collect();
    let row = ExportRow::Outbox {
        stream: stream().to_cover(),
        hearer: "h".to_string(),
        sequence: 1,
    };
    assert_eq!(rows, [row]);
}

/// WHY: a feed that goes on in the new store at another place would lose facts or send some
/// twice, and a fact that waited would never be sent: the file has each line's place and
/// next number, a place that is empty apart from none, every fact that waits, and what each ingester knows.
#[tokio::test]
async fn a_moved_store_has_its_ingesters_places_and_the_facts_that_wait() {
    let line = |place: Option<&[u8]>, root, next| ImportRow::Feed {
        stream: line_of(root),
        next,
        place: place.map(<[u8]>::to_vec),
    };
    let fact = ImportRow::Fact {
        stream: line_of(1),
        page: Box::new(page(4)),
    };
    let rows = [
        line(Some(&[0, 159, 255]), 1, 5),
        fact,
        line(Some(&[]), 2, 7),
        line(None, 3, 1),
        ImportRow::SeenFact(SeenFact {
            ingester: "feeder".to_string(),
            fact: FactKey {
                type_name: "bank.v1.RecordDebited".to_string(),
                id: uuid(7),
            },
            at: Timestamp::constant(5, 6),
        }),
    ];
    let old = MemoryStore::new();
    old.import(&rows).await.unwrap();
    let file = exported(&old).await;
    let new = MemoryStore::new();
    let landed = import(&new, &pool(), file.as_slice()).await.unwrap();
    assert_eq!((landed.feeds, landed.facts, landed.seen_facts), (3, 1, 1));
    let (old, new) = (old.export().await.unwrap(), new.export().await.unwrap());
    assert_eq!((new.len(), new), (5, old));
}

/// The line of the ingester `feeder` with `root`.
fn line_of(root: u8) -> Cover {
    StreamRef::main("feeder", uuid(root)).to_cover()
}

/// WHY (ruling 578): a stream that was ended takes nothing more in the store it
/// is moved to either. Its end is of the arm of angzarr's own events, not of an
/// aggregate's, and lands in that arm, the last event.
#[tokio::test]
async fn an_ended_stream_is_still_ended_where_it_is_imported() {
    let ended = MetaEvent {
        kind: Some(meta_event::Kind::Ended(StreamEnded {})),
    };
    let end = EventPage {
        body: Some(Body::MetaEvent(ended)),
        ..page(3)
    };
    let source = source().await;
    let pages = std::slice::from_ref(&end);
    let write = Write::append("tasks", stream(), 3, pages);
    source.write(write).await.unwrap();
    let original = exported(&source).await;
    let target = MemoryStore::new();
    import(&target, &pool(), original.as_slice()).await.unwrap();
    let read = target.read(stream(), 0, None).await.unwrap();
    assert_eq!(read.pages.last(), Some(&end));
    assert_eq!(exported(&target).await, original);
}

/// WHY (ruling 561): angzarr keeps no state for a handler, so a store has nowhere
/// to land one. A file that holds one is refused at its line and lands nothing:
/// passed over, whoever moves the store would not learn that the row is gone.
#[tokio::test]
async fn a_file_that_holds_a_reactors_state_is_refused() {
    let mut whole = lines(&exported(&source().await).await);
    let cover = whole[1]["page"]["cover"].clone();
    let state = whole[4]["snapshot"]["snapshot"].clone();
    let kept = json!({"reactorState": {"cover": cover, "reactor": "r", "state": state}});
    whole.insert(6, kept);
    let target = MemoryStore::new();
    let refused = import(&target, &pool(), file(&whole).as_slice()).await;
    assert!(
        matches!(&refused, Err(ImportError::Unparsable { line: 7, .. })),
        "{refused:?}"
    );
    assert!(empty(&target).await);
}

/// WHY: no build carries a file across versions (ruling 415). One written
/// at another version, older or newer, or by a build that wrote none, is
/// refused naming both versions before any record is parsed, and lands
/// nothing.
#[tokio::test]
async fn a_file_of_another_version_is_refused_naming_both() {
    let at = |version: u32| (format!("\"schema_version\":{version}"), version.to_string());
    for (said, found) in [
        at(SCHEMA_VERSION - 1),
        at(SCHEMA_VERSION + 1),
        (r#""generation":"20261019""#.to_string(), "null".to_string()),
    ] {
        let other = format!(
            "{{\"header\":{{\"format\":\"angzarr-store-jsonl\",{said}}}}}\n{{\"garbage\":1}}\n"
        );
        let target = MemoryStore::new();
        let refused = import(&target, &pool(), other.as_bytes()).await;
        assert_eq!(
            refused,
            Err(ImportError::OtherVersion {
                found,
                current: SCHEMA_VERSION
            })
        );
        assert!(empty(&target).await, "nothing landed");
    }
}

/// WHY: a partial file must never become a partial store: without its
/// end, or short of a record, it is refused and nothing lands.
#[tokio::test]
async fn a_truncated_file_is_refused_and_lands_nothing() {
    let whole = lines(&exported(&source().await).await);
    let no_end = &whole[..whole.len() - 1];
    let mut short_of_a_page = whole.clone();
    short_of_a_page.remove(2);
    for cut in [no_end.to_vec(), short_of_a_page] {
        let target = MemoryStore::new();
        let refused = import(&target, &pool(), file(&cut).as_slice()).await;
        assert!(
            matches!(refused, Err(ImportError::Truncated { .. })),
            "{refused:?}"
        );
        assert!(empty(&target).await, "nothing landed");
    }
}

/// WHY: a file whose records are not what its end counts of a stream was
/// changed or joined: refused naming the stream.
#[tokio::test]
async fn a_stream_whose_records_differ_from_its_end_is_refused() {
    let mut whole = lines(&exported(&source().await).await);
    let end = whole.last_mut().unwrap();
    end["end"]["streams"][0]["head"] = json!("9");
    let refused = check(file(&whole).as_slice(), &pool());
    assert!(
        matches!(refused, Err(ImportError::CountsDiffer { .. })),
        "{refused:?}"
    );
}

/// WHY: a payload the descriptors cannot name would be lost; it is
/// refused by its URL and line.
#[tokio::test]
async fn an_unresolved_payload_is_refused_naming_its_type_and_line() {
    let mut whole = lines(&exported(&source().await).await);
    whole[1]["page"]["page"]["event"]["@type"] = json!("/nowhere.v1.Unknown");
    assert_eq!(
        check(file(&whole).as_slice(), &pool()),
        Err(ImportError::UnresolvedType {
            line: 2,
            type_url: "/nowhere.v1.Unknown".to_string()
        })
    );
}

/// WHY: the check is the store's judgement, made before anything lands: a
/// hole in a stream refuses the file as a dry run would.
#[tokio::test]
async fn a_stream_with_a_hole_is_refused_by_the_dry_run() {
    let mut whole = lines(&exported(&source().await).await);
    whole[3]["page"]["page"]["sequence"]["sequence"] = json!("5");
    let end = whole.last_mut().unwrap();
    end["end"]["streams"][0]["head"] = json!("6");
    let refused = check(file(&whole).as_slice(), &pool());
    assert!(
        matches!(
            refused,
            Err(ImportError::Store(StoreError::Discontinuous { .. }))
        ),
        "{refused:?}"
    );
}

/// A store whose build and ledger a test chooses.
struct Ledgered {
    inner: MemoryStore,
    build: Vec<u64>,
    ledger: Vec<u64>,
}

fn migration(version: u64) -> Migration {
    Migration {
        version,
        description: format!("m{version}"),
        checksum: vec![version as u8],
        reversible: false,
    }
}

impl Import for Ledgered {
    async fn import(&self, rows: &[ImportRow]) -> Result<Imported, StoreError> {
        self.inner.import(rows).await
    }
}

impl Migrations for Ledgered {
    fn migrations(&self) -> Vec<Migration> {
        self.build.iter().copied().map(migration).collect()
    }

    async fn applied(&self) -> Result<Vec<AppliedMigration>, StoreError> {
        Ok((self.ledger.iter().copied())
            .map(|version| AppliedMigration {
                version,
                description: format!("m{version}"),
                checksum: vec![version as u8],
                success: true,
                installed_on: Timestamp::default(),
                execution_time: SignedDuration::ZERO,
            })
            .collect())
    }

    async fn run_to(&self, _target: u64) -> Result<Vec<AppliedMigration>, StoreError> {
        Ok(Vec::new())
    }

    async fn undo_to(&self, _target: u64) -> Result<Vec<AppliedMigration>, StoreError> {
        Ok(Vec::new())
    }
}

/// WHY: an import lands into a store this build made; one at another
/// ledger is not this build's shape, and nothing lands in it.
#[tokio::test]
async fn an_import_refuses_a_target_whose_ledger_is_not_the_builds() {
    let target = Ledgered {
        inner: MemoryStore::new(),
        build: vec![1, 2],
        ledger: vec![1],
    };
    let original = exported(&source().await).await;
    assert_eq!(
        import(&target, &pool(), original.as_slice()).await,
        Err(ImportError::LedgerNotTheBuilds {
            applied: "1".to_string(),
            build: "1,2".to_string()
        })
    );
    assert!(empty(&target.inner).await);
}

/// An input that cannot be read, as a dropped mount answers.
struct Unreadable;

/// What [`Unreadable`] answers.
const UNREADABLE: &str = "stale file handle";

impl std::io::Read for Unreadable {
    fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
        Err(std::io::Error::other(UNREADABLE))
    }
}

impl std::io::BufRead for Unreadable {
    fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
        Err(std::io::Error::other(UNREADABLE))
    }

    fn consume(&mut self, _: usize) {}
}

/// Why: a refusal carries the third party's error text verbatim
/// (`ext_err_txt`, CLAUDE.md): a file that cannot be read says why, not
/// only the I/O error's kind.
#[test]
fn a_file_that_cannot_be_read_carries_the_io_errors_text() {
    use coded_diagnostic::{Arg, Diagnostic as _};
    let refused = check(Unreadable, &pool()).err();
    let Some(refused) = refused else {
        panic!("an unreadable file is refused");
    };
    assert_eq!(refused.code(), "angzarr-store-transfer-import-read");
    let text = |name: &str| {
        (refused.args().into_iter()).find_map(|(arg, value)| match value {
            Arg::Str(text) if arg == name => Some(text),
            _ => None,
        })
    };
    assert_eq!(text("kind").as_deref(), Some("Other"));
    assert_eq!(text("ext_err_txt").as_deref(), Some(UNREADABLE));
}

/// `projector`'s suspensions, in their order: the whole handler, a whole
/// aggregate, and one stream; each since its own instant.
fn suspensions() -> [Suspended; 3] {
    let mut seconds = 0;
    [
        Suspension::of_handler("projector"),
        Suspension::of_aggregate("payments", "projector"),
        Suspension::of_stream(StreamRef::main("tasks", uuid(1)), "projector"),
    ]
    .map(|suspension| {
        seconds += 1;
        let since = Timestamp::constant(seconds, 0);
        Suspended { suspension, since }
    })
}

/// `source()`'s rows, and [`suspensions`].
async fn suspended_source() -> MemoryStore {
    let store = source().await;
    for suspended in suspensions() {
        store.suspend(&suspended).await.unwrap();
    }
    store
}

/// WHY: decision 14.165: an export carries the suspensions and an import
/// restores them, so a store moved keeps what suspended its handlers; the
/// file says each by its aggregate, its stream's root (a UUID in proto3
/// JSON), each absent where the suspension names none, its component and since
/// when it is in place; and the store exports back to the same bytes.
#[tokio::test]
async fn a_suspension_crosses_with_the_store_and_exports_back_to_its_own_bytes() {
    let original = exported(&suspended_source().await).await;
    let records = lines(&original);
    let kinds: Vec<&str> = (records.iter())
        .map(|r| r.as_object().unwrap().keys().next().unwrap().as_str())
        .collect();
    assert_eq!(
        kinds,
        [
            "header",
            "page",
            "page",
            "page",
            "snapshot",
            "position",
            "deadLetter",
            "suspension",
            "suspension",
            "suspension",
            "end"
        ],
        "after the streams, before the end"
    );
    assert_eq!(
        records[7],
        json!({"suspension": {"aggregate": "", "component": "projector",
            "since": "1970-01-01T00:00:01Z"}}),
        "the whole handler: no aggregate named; in their order"
    );
    assert_eq!(
        records[8],
        json!({"suspension": {"aggregate": "payments", "component": "projector",
            "since": "1970-01-01T00:00:02Z"}}),
        "every root: none named"
    );
    let named = &records[9]["suspension"];
    assert_eq!(named["aggregate"], json!("tasks"));
    assert_eq!(named["component"], json!("projector"));
    assert_eq!(named["root"], records[1]["page"]["cover"]["root"]);
    assert_eq!(named.get("edition"), None, "main is no edition");
    assert_eq!(
        records[10]["end"]["records"],
        json!("9"),
        "counted as records"
    );
    let target = MemoryStore::new();
    let imported = import(&target, &pool(), original.as_slice()).await.unwrap();
    assert_eq!(imported.suspensions, 3);
    assert_eq!(imported.streams, 1, "a suspension is no stream");
    let landed = target.suspensions("projector").await;
    assert_eq!(landed, Ok(suspensions().to_vec()));
    assert_eq!(exported(&target).await, original);
}

/// A whole file of one row, `record`, its end counting it: of `kind`, of the
/// stream at `cover`, or of none.
fn alone(header: &Value, record: &Value, (kind, cover): (&str, Option<&Value>)) -> Vec<u8> {
    let one = |counted: &str| json!(if counted == kind { "1" } else { "0" });
    let streams: Vec<Value> = (cover.into_iter())
        .map(|cover| {
            let mut counted = json!({
                "cover": cover,
                "pages": one("page"),
                "head": one("page"),
                "positions": one("position"),
                "deadLetters": one("deadLetter"),
            });
            if kind == "snapshot" {
                counted["snapshot"] = json!("1");
            }
            counted
        })
        .collect();
    let end = json!({"end": {"records": "1", "streams": streams}});
    file(&[header.clone(), record.clone(), end])
}

/// WHY (Editions, "Built now"): no edition is known, so a row of one, whatever
/// it keeps, landed as it is written would be a history that nothing can read,
/// and landed without its edition a trial taken for the real thing. The file is
/// refused, the empty name as any other, and nothing of it lands.
#[tokio::test]
async fn a_file_that_names_an_edition_is_refused() {
    let whole = lines(&exported(&suspended_source().await).await);
    for kind in ["page", "snapshot", "position", "deadLetter", "suspension"] {
        // Of the pages the first, and of the suspensions a stream's.
        let mut rows = whole.iter().filter(|record| record.get(kind).is_some());
        let row = match kind {
            "suspension" => rows.next_back(),
            _ => rows.next(),
        };
        for edition in ["what-if", ""] {
            let mut trial = row.expect("a row").clone();
            let cover = match trial[kind].get("cover").is_some() {
                true => &mut trial[kind]["cover"],
                false => &mut trial[kind],
            };
            cover["edition"] = json!(edition);
            let cover = trial[kind].get("cover").cloned();
            let alone = alone(&whole[0], &trial, (kind, cover.as_ref()));
            let target = MemoryStore::new();
            let refused = import(&target, &pool(), alone.as_slice()).await;
            let expected = ImportError::UnknownEdition {
                line: 2,
                edition: edition.to_string(),
            };
            assert_eq!(refused, Err(expected), "{kind}");
            assert!(empty(&target).await);
            assert_eq!(target.suspensions("projector").await, Ok(Vec::new()));
        }
    }
}

/// A failure on the event at `sequence` of `stream`, first for a reason, then
/// for a transport's.
fn letter_on(stream: StreamRef<'static>, sequence: u64) -> Fails {
    let mut failure = fails(stream, sequence, 3, 1);
    failure.event = page(sequence);
    failure.latest.why = Why::Transport(origin("cut off"));
    failure
}

/// A store of two letters kept in the order other than the file's (the
/// `wallet` letter first, so its id is the lower, though the file lists
/// the `tasks` stream first).
async fn two_letters() -> MemoryStore {
    let store = MemoryStore::new();
    for (handler, s) in [
        ("summary", StreamRef::main("wallet", uuid(2))),
        ("projector", stream()),
    ] {
        put_failure(&store, handler, &letter_on(s, 0))
            .await
            .unwrap();
    }
    store
}

/// WHY: a letter is named by its store-assigned id (decision 14.162): a
/// store moved must keep it, or an operator's id names another letter (or
/// none) after the move. The file says each letter's id; the import keeps
/// the ids as they were, never
/// renumbered in file order, and the store exports back to its bytes.
#[tokio::test]
async fn a_letters_id_crosses_with_the_store() {
    let source = two_letters().await;
    let original = exported(&source).await;
    let records = lines(&original);
    let letters: Vec<&Value> = (records.iter())
        .filter_map(|r| r.get("deadLetter"))
        .collect();
    let before = every_letter(&source).await;
    assert_eq!(letters[0]["cover"]["aggregate"], json!("tasks"));
    assert_eq!(letters[0]["id"], json!(before[1].id.0.to_string()));
    assert_eq!(letters[1]["id"], json!(before[0].id.0.to_string()));
    let target = MemoryStore::new();
    let imported = import(&target, &pool(), original.as_slice()).await.unwrap();
    assert_eq!(imported.dead_letters, 2);
    assert_eq!(every_letter(&target).await, before, "each as it was");
    assert_eq!(exported(&target).await, original);
}

/// WHY: a kind this build has no name for would be told an operator wrongly:
/// the line is refused, and nothing of the file lands.
#[tokio::test]
async fn a_letter_of_an_unnamed_kind_is_refused_and_lands_nothing() {
    let mut whole = lines(&exported(&two_letters().await).await);
    whole[1]["deadLetter"]["handlerKind"] = json!("COMPONENT_KIND_GHOST");
    let target = MemoryStore::new();
    let refused = import(&target, &pool(), file(&whole).as_slice()).await;
    assert!(
        matches!(&refused, Err(ImportError::Unparsable { line: 2, .. })),
        "{refused:?}"
    );
    assert!(empty(&target).await);
}

/// WHY: `COMPONENT_KIND_UNSPECIFIED` is a name of the enum and no kind of a
/// handler. The store writes it and cannot read it back: every list of the
/// target's dead letters would fail on it.
#[tokio::test]
async fn a_letter_of_the_unspecified_kind_is_refused_naming_the_field() {
    let mut whole = lines(&exported(&two_letters().await).await);
    whole[1]["deadLetter"]["handlerKind"] = json!("COMPONENT_KIND_UNSPECIFIED");
    let target = MemoryStore::new();
    let refused = import(&target, &pool(), file(&whole).as_slice()).await;
    let Err(ImportError::Unparsable {
        line: 2,
        ext_err_txt,
    }) = &refused
    else {
        panic!("{refused:?}");
    };
    assert!(ext_err_txt.contains("handlerKind"), "{ext_err_txt}");
    assert!(empty(&target).await);
}

/// WHY: a letter's id names one letter: a file whose letters repeat an id
/// is a bad file, refused by the store's judgement before anything lands,
/// never two letters under one id.
#[tokio::test]
async fn a_file_whose_letters_repeat_an_id_is_refused_and_lands_nothing() {
    let mut whole = lines(&exported(&two_letters().await).await);
    for line in &mut whole {
        if let Some(letter) = line.get_mut("deadLetter") {
            letter["id"] = json!("7");
        }
    }
    let target = MemoryStore::new();
    let refused = import(&target, &pool(), file(&whole).as_slice()).await;
    assert!(
        matches!(
            &refused,
            Err(ImportError::Store(StoreError::ImportDuplicateRow { kind, place, .. }))
                if kind == "dead-letter-id" && place == "7"
        ),
        "{refused:?}"
    );
    assert!(empty(&target).await);
}

/// A payload of a type the pool names whose bytes do not decode as it:
/// what a store keeps after a proto change it was never migrated across.
fn garbled() -> Any {
    Any {
        type_url: "/io.angzarr.v1.FactOrigin".to_string(),
        value: vec![0xff, 0x01].into(),
    }
}

/// WHY: an undecodable payload is exactly what a store being carried
/// away from a broken proto generation holds, and the one row an operator
/// cannot rebuild: the owner ruled it is written raw (its `type_url`, its
/// bytes in base64, marked undecodable), never failing the export nor
/// dropped, and an import lands it byte for byte. Here on a page's event
/// and in a letter's.
#[tokio::test]
async fn an_undecodable_payload_crosses_raw_byte_for_byte() {
    let source = MemoryStore::new();
    let pages = [page(0), page_with(1, garbled())];
    source
        .write(Write::append("projector", stream(), 0, &pages))
        .await
        .unwrap();
    let mut failure = letter_on(stream(), 0);
    failure.event = page_with(0, garbled());
    put_failure(&source, "projector", &failure).await.unwrap();
    let original = exported(&source).await;
    let records = lines(&original);
    let raw = json!({"@type": "/io.angzarr.v1.FactOrigin", "@undecodable": "/wE="});
    let events: Vec<&Value> = (records.iter())
        .filter_map(|r| r.get("page").map(|p| &p["page"]["event"]))
        .collect();
    assert_eq!(events[1], &raw, "the page's event");
    let kept_letter = (records.iter())
        .find_map(|r| r.get("deadLetter"))
        .expect("the letter");
    assert_eq!(kept_letter["event"]["event"], raw);
    let target = MemoryStore::new();
    import(&target, &pool(), original.as_slice()).await.unwrap();
    let read = target.read(stream(), 0, None).await.unwrap().pages;
    assert_eq!(read, pages, "the page's event, its type and bytes");
    assert_eq!(
        every_letter(&target).await,
        [failure.letter("projector", 1)],
        "the letter's payload, its type and bytes"
    );
    assert_eq!(exported(&target).await, original);
}

/// Page `sequence` of the stream, its event `event`.
fn page_with(sequence: u64, event: Any) -> EventPage {
    EventPage {
        body: Some(Body::Event(event)),
        ..page(sequence)
    }
}

/// WHY: an undecodable payload may sit deeper than a row's own fields: in
/// a list (a packed book's later page) or inside a payload that does
/// decode (an event packing a message that packs it). Each is written raw
/// where it sits, the rest expanded as ever, and lands byte for byte.
#[tokio::test]
async fn an_undecodable_payload_in_a_list_or_a_packed_message_crosses_raw() {
    let packing = Any {
        type_url: "/io.angzarr.v1.EventPage".to_string(),
        value: page_with(7, garbled()).encode_to_vec().into(),
    };
    let book = angzarr_ports::angzarr_proto::v1::EventBook {
        cover: Some(stream().to_cover()),
        pages: vec![page(0), page_with(1, garbled())],
        ..Default::default()
    };
    let listing = Any {
        type_url: "/io.angzarr.v1.EventBook".to_string(),
        value: book.encode_to_vec().into(),
    };
    let source = MemoryStore::new();
    let pages = [page_with(0, packing), page_with(1, listing)];
    source
        .write(Write::append("projector", stream(), 0, &pages))
        .await
        .unwrap();
    let original = exported(&source).await;
    let records = lines(&original);
    let raw = json!({"@type": "/io.angzarr.v1.FactOrigin", "@undecodable": "/wE="});
    let event = &records[1]["page"]["page"]["event"];
    assert_eq!(event["@type"], json!("/io.angzarr.v1.EventPage"));
    assert_eq!(event["event"], raw, "raw inside the packed page");
    let book = &records[2]["page"]["page"]["event"]["pages"];
    assert_eq!(book[1]["event"], raw, "raw at its place in the list");
    assert_ne!(book[0]["event"], raw, "the decodable page expanded");
    let target = MemoryStore::new();
    import(&target, &pool(), original.as_slice()).await.unwrap();
    let read = target.read(stream(), 0, None).await.unwrap().pages;
    assert_eq!(read, pages);
    assert_eq!(exported(&target).await, original);
}

/// `message` packed as `name`'s.
fn packed(name: &str, message: &impl Message) -> Any {
    Any {
        type_url: format!("/{name}"),
        value: message.encode_to_vec().into(),
    }
}

/// WHY: jiff holds instants before the year 0001 and durations past 10,000
/// years, and business logic writes `Timestamp::MIN` for "never" and
/// `SignedDuration::MAX` for "no limit". Protobuf's JSON has no form for either,
/// and one such event would keep the whole store from being exported: it is
/// written raw, as one that does not decode is, and lands byte for byte. The
/// innermost payload that holds the time is the raw one; what packs it, and its
/// neighbours, are written as JSON as ever.
#[tokio::test]
async fn a_time_that_json_has_no_form_for_crosses_raw_byte_for_byte() {
    let never = prost_types::Timestamp::of(Timestamp::MIN);
    let unlimited = prost_types::Duration::of(SignedDuration::MAX);
    let instant = packed("google.protobuf.Timestamp", &never);
    let duration = packed("google.protobuf.Duration", &unlimited);
    // The instant is a field of what the event packs, not a payload itself.
    let mut held = page(7);
    held.meta.as_mut().expect("a meta").recorded_at = Some(never);
    let field = packed("io.angzarr.v1.EventPage", &held);
    let packing = packed("io.angzarr.v1.EventPage", &page_with(8, instant.clone()));
    let sound = packed(
        "google.protobuf.Timestamp",
        &prost_types::Timestamp::of(Timestamp::constant(1, 0)),
    );
    let events = [instant.clone(), duration, field, packing, sound];
    let pages: Vec<EventPage> = (0..).zip(events).map(|(n, e)| page_with(n, e)).collect();
    let source = MemoryStore::new();
    let write = Write::append("projector", stream(), 0, &pages);
    source.write(write).await.unwrap();

    let original = exported(&source).await;
    let records = lines(&original);
    let written: Vec<&Value> = (records.iter())
        .filter_map(|r| r.get("page").map(|p| &p["page"]["event"]))
        .collect();
    for (n, event) in written.iter().take(3).enumerate() {
        assert!(event["@undecodable"].is_string(), "{n}: {event}");
    }
    assert_eq!(written[3]["sequence"], json!({"sequence": "8"}));
    assert_eq!(&written[3]["event"], written[0], "raw where it sits");
    assert_eq!(written[4]["value"], json!("1970-01-01T00:00:01Z"));

    let target = MemoryStore::new();
    import(&target, &pool(), original.as_slice()).await.unwrap();
    let read = target.read(stream(), 0, None).await.unwrap().pages;
    assert_eq!(read, pages, "each event, its type and bytes");
    assert_eq!(exported(&target).await, original);
}

/// WHY: the raw form is read back only as what export writes: bytes that
/// are not base64 are a bad file, refused before anything lands, never a
/// payload landed as other bytes.
#[tokio::test]
async fn a_raw_payload_whose_bytes_are_not_base64_is_refused_and_lands_nothing() {
    let source = MemoryStore::new();
    let pages = [page_with(0, garbled())];
    source
        .write(Write::append("projector", stream(), 0, &pages))
        .await
        .unwrap();
    let mut whole = lines(&exported(&source).await);
    for line in &mut whole {
        if let Some(page) = line.get_mut("page") {
            page["page"]["event"]["@undecodable"] = json!("not base64!");
        }
    }
    let target = MemoryStore::new();
    let refused = import(&target, &pool(), file(&whole).as_slice()).await;
    assert!(
        matches!(&refused, Err(ImportError::Undecodable { line: 2, .. })),
        "{refused:?}"
    );
    assert!(empty(&target).await);
}
