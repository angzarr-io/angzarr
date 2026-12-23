//! The import half: a file read, stepped to the current version, held to
//! its end, decoded and landed into an empty store, or refused with
//! nothing landed; `check` as a dry run, `upgrade` as the one write-back.

use std::io::Write as _;

use angzarr_ports::angzarr_proto::v1::angzarr_dead_letter::Payload;
use angzarr_ports::angzarr_proto::v1::angzarr_dead_letter::Why;
use angzarr_ports::angzarr_proto::v1::event_meta::Causation;
use angzarr_ports::angzarr_proto::v1::event_page::Body;
use angzarr_ports::angzarr_proto::v1::{
    AngzarrDeadLetter, Diagnostic, EventMeta, EventPage, EventRef, FactOrigin, Sequence, Snapshot,
    UndecodablePayload,
};
use angzarr_ports::angzarr_proto::Any;
use angzarr_ports::contract::put_snapshot;
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{
    AppliedMigration, DeadLetter, DeadLetterAt, DeadLetterStore, EventStore, Export, ExportRow,
    Import, ImportRow, Imported, KeptLetter, LetterId, Mark, Migration, Migrations, Park, Position,
    PositionKey, PositionStore, Replay, ReplayOutcome, ReplayWarning, SnapshotStore, StoreError,
    StreamRef, Suspension, Uuid, Waiting, Write, NO_ORIGIN,
};
use angzarr_store_transfer::generations::{LeftOut, Omission};
use angzarr_store_transfer::{
    check, descriptor_pool, export, import, upgrade, DescriptorPool, ImportError, SCHEMA_VERSION,
};
use prost::Message;
use prost_types::Timestamp;
use serde_json::{json, Value};
use tidemark::MigrateError;

fn uuid(n: u8) -> Uuid {
    Uuid::from_bytes([n; 16])
}

fn stream() -> StreamRef<'static> {
    StreamRef::main("tasks", uuid(1))
}

fn pool() -> DescriptorPool {
    descriptor_pool(&[]).unwrap()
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
            recorded_at: Some(Timestamp {
                seconds: 1_761_930_950 + sequence as i64,
                nanos: 139_429_316,
            }),
            rules_version: "markup-1".to_string(),
        }),
        sequence: Some(Sequence::at(sequence)),
    }
}

/// The state the source's `projector` keeps on [`stream`].
fn reactor_state() -> Snapshot {
    Snapshot {
        sequence: Some(Sequence::at(1)),
        state: Some(origin("reactor")),
        rules_version: "markup-2".to_string(),
    }
}

/// A store of every kind of row a file holds: pages, a snapshot, a
/// position, a reactor's state, a dead letter.
async fn source() -> MemoryStore {
    let store = MemoryStore::new();
    let pages = [page(0), page(1), page(2)];
    let positions = [Mark {
        stream: stream(),
        expected: 0,
        next: 2,
        waiting: None,
    }];
    let letters = [DeadLetter {
        stream: stream().to_cover(),
        at: DeadLetterAt::Sequence(1),
        letter: AngzarrDeadLetter {
            why: Some(Why::Reason(Diagnostic::with_text_args(
                "ROUTER_REASON_UNHANDLED_HANDLER_ERROR",
                [("why".to_string(), "test".to_string())],
            ))),
            source_component: "projector".to_string(),
            ..AngzarrDeadLetter::default()
        },
    }];
    store
        .write(Write {
            marks: &positions,
            reactor_state: Some(angzarr_ports::StateWrite {
                stream: stream(),
                expected: 0,
                state: &reactor_state(),
            }),
            dead_letters: &letters,
            ..Write::append("projector", stream(), 0, &pages)
        })
        .await
        .unwrap();
    let snapshot = Snapshot {
        sequence: Some(Sequence::at(1)),
        state: Some(origin("state")),
        rules_version: "markup-1".to_string(),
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
    let report = import(&target, &pool(), original.as_slice()).await.unwrap();
    assert_eq!(
        (report.from, report.to, report.applied.as_slice()),
        (SCHEMA_VERSION, SCHEMA_VERSION, &[][..])
    );
    assert_eq!(
        report.imported,
        Imported {
            streams: 1,
            pages: 3,
            snapshots: 1,
            positions: 1,
            reactor_states: 1,
            dead_letters: 1,
            suspensions: 0,
        }
    );
    assert_eq!(report.left_out, []);
    assert_eq!(
        target.read(stream(), 0, None).await.unwrap().pages,
        [page(0), page(1), page(2)]
    );
    let reactor = PositionKey {
        handler: "projector",
        stream: stream(),
    };
    assert_eq!(
        target.read_reactor_state(reactor).await.unwrap().state,
        Some(reactor_state())
    );
    assert_eq!(exported(&target).await, original);
}

/// WHY: a reactor's state lost from a file leaves the reactor going on from
/// nothing in the store it lands in: the end counts each stream's, so a
/// file whose states are not what it counts is refused naming the stream.
#[tokio::test]
async fn a_file_whose_reactors_states_differ_from_its_end_is_refused() {
    let mut whole = lines(&exported(&source().await).await);
    let end = whole.last_mut().unwrap();
    assert_eq!(end["end"]["streams"][0]["reactorStates"], json!("1"));
    end["end"]["streams"][0]["reactorStates"] = json!("2");
    let refused = check(file(&whole).as_slice(), &pool());
    assert!(
        matches!(refused, Err(ImportError::CountsDiffer { .. })),
        "{refused:?}"
    );
}

/// WHY: a file already exported at version 6 is somebody's store: it holds
/// no reactor's state, and must still land, whole, in this build.
#[tokio::test]
async fn a_version_6_file_imports_with_no_reactors_state() {
    let whole = before_reactors_states(6, lines(&exported(&source().await).await));
    let target = MemoryStore::new();
    let report = import(&target, &pool(), file(&whole).as_slice())
        .await
        .unwrap();
    assert_eq!((report.from, report.applied.as_slice()), (6, &[6, 7][..]));
    let landed = report.imported;
    assert_eq!(
        (landed.pages, landed.snapshots, landed.positions),
        (3, 1, 1)
    );
    assert_eq!((landed.reactor_states, landed.dead_letters), (0, 1));
}

/// `lines`, a current file, as a file of `version` (6 or below) spells it:
/// its header's version, and no reactor's state, held or counted.
fn before_reactors_states(version: u32, mut lines: Vec<Value>) -> Vec<Value> {
    lines[0]["header"]["schema_version"] = json!(version);
    lines.retain(|line| line.get("reactorState").is_none());
    let records = lines.len() - 2;
    let end = &mut lines.last_mut().unwrap()["end"];
    end["records"] = json!(records.to_string());
    for stream in end["streams"].as_array_mut().unwrap() {
        stream.as_object_mut().unwrap().remove("reactorStates");
    }
    lines
}

/// The version 1 file of a store at angzarr `82f01b8`: a page at 0 (no
/// `sequence`), a fact-caused page, and a failed edition removal, which
/// version 2 has no counterpart for.
fn version_1() -> Vec<Value> {
    let root = json!({"value": "AQEBAQEBAQEBAQEBAQEBAQ=="});
    let cover = json!({"domain": "tasks", "root": root});
    let event = |id: &str| json!({"@type": "/io.angzarr.v1.FactOrigin", "externalId": id});
    vec![
        json!({"header": {"format": "angzarr-store-jsonl", "formatVersion": 1,
            "generation": "20261019", "store": "angzarr-store-sqlite", "ledger": [1, 2]}}),
        json!({"page": {"cover": cover, "page": {"event": event("e0"),
            "meta": {"rulesVersion": "r1"}}}}),
        json!({"page": {"cover": cover, "page": {"event": event("e1"), "sequence": "1",
            "meta": {"fact": {"commandId": {"value": "8PDw8PDw8PDw8PDw8PDw8A=="},
                "origin": {"externalId": "pi_1"}}, "rulesVersion": "r1"}}}}),
        json!({"deadLetter": {"cover": cover, "at": {"sequence": "1"},
            "letter": {"failedEditionRemoval": cover, "sourceComponent": "c"}}}),
        json!({"end": {"records": "3", "streams": [{"cover": cover, "pages": "2", "head": "2",
            "positions": "0", "deadLetters": "1"}]}}),
    ]
}

/// WHY: a store written at `82f01b8` must cross to this build with every
/// row where it was; a letter with no counterpart is left out and named
/// by its line, never a refusal (ruling of 2026-12-11).
#[tokio::test]
async fn a_version_1_file_imports_stepped_with_what_has_no_counterpart_left_out() {
    let target = MemoryStore::new();
    let report = import(&target, &pool(), file(&version_1()).as_slice())
        .await
        .unwrap();
    assert_eq!(
        (report.from, report.to, report.applied.as_slice()),
        (1, SCHEMA_VERSION, &[1, 2, 3, 4, 5, 6, 7][..])
    );
    assert_eq!(
        report.left_out,
        [LeftOut {
            line: 4,
            why: Omission::EditionRemoval
        }]
    );
    assert_eq!(report.imported.pages, 2);
    assert_eq!(report.imported.dead_letters, 0);
    let pages = target.read(stream(), 0, None).await.unwrap().pages;
    assert_eq!(
        pages[0].sequence,
        Some(Sequence::at(0)),
        "the omitted 0, made present"
    );
    let Some(Causation::Fact(cause)) = pages[1].meta.as_ref().and_then(|m| m.causation.clone())
    else {
        panic!("a fact cause: {:?}", pages[1].meta);
    };
    assert_eq!(
        cause.fact_id,
        Some(uuid(0xF0).into()),
        "commandId became factId"
    );
}

/// WHY: a header with no version is of the oldest version (the
/// persisted-format rule): a version 1 file without its `generation`
/// imports through every step.
#[tokio::test]
async fn a_file_whose_header_names_no_version_imports_as_version_1() {
    let mut lines = version_1();
    let header = lines[0]["header"].as_object_mut().unwrap();
    header.remove("generation");
    header.remove("formatVersion");
    let report = check(file(&lines).as_slice(), &pool()).unwrap();
    assert_eq!(
        (report.from, report.applied.as_slice()),
        (1, &[1, 2, 3, 4, 5, 6, 7][..])
    );
}

/// WHY: read as version 1, a file that is no version 1 file is the
/// version 1 decoder's to refuse, naming its line, never guessed at.
#[tokio::test]
async fn a_current_file_whose_header_names_no_version_is_refused_by_the_version_1_decoder() {
    let mut lines = lines(&exported(&source().await).await);
    lines[0]["header"]
        .as_object_mut()
        .unwrap()
        .remove("schema_version");
    let refused = check(file(&lines).as_slice(), &pool());
    assert!(
        matches!(refused, Err(ImportError::Unparsable { line: 2, .. })),
        "{refused:?}"
    );
}

/// WHY: a newer file is refused naming both versions before any record
/// is parsed, never as a record this build cannot read.
#[tokio::test]
async fn a_newer_file_is_refused_naming_both_versions_before_any_record() {
    let newer = b"{\"header\":{\"format\":\"angzarr-store-jsonl\",\"schema_version\":9}}\n{\"garbage\":1}\n";
    assert_eq!(
        check(&newer[..], &pool()),
        Err(ImportError::Migrate {
            line: 1,
            cause: MigrateError::TooNew {
                found: 9,
                current: SCHEMA_VERSION
            }
        })
    );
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

/// WHY: an upgrade is the one write-back: the older file written at the
/// current version, which then imports with no step to run; reading it
/// changed nothing.
#[tokio::test]
async fn an_upgraded_file_is_current_and_reimports_with_no_step() {
    let old = file(&version_1());
    let before = old.clone();
    let mut out = Vec::new();
    let upgraded = upgrade(old.as_slice(), &pool(), &mut out).unwrap();
    assert_eq!(
        (upgraded.from, upgraded.applied.as_slice()),
        (1, &[1, 2, 3, 4, 5, 6, 7][..])
    );
    assert_eq!(old, before, "the input is read, never written");
    let header = &lines(&out)[0]["header"];
    assert_eq!(header["schema_version"], json!(SCHEMA_VERSION));
    assert_eq!(
        header["store"],
        json!("angzarr-store-sqlite"),
        "the source, as it was"
    );
    let reloaded = check(out.as_slice(), &pool()).unwrap();
    assert!(reloaded.applied.is_empty(), "{:?}", reloaded.applied);
    let mut again = Vec::new();
    upgrade(out.as_slice(), &pool(), &mut again).unwrap();
    assert_eq!(again, out, "a current file upgrades to itself");
}

/// WHY: a version 3 file written before the spec held the tombstone
/// names angzarr-ports' type; it is read as the spec's, so a purged
/// stream exported then still crosses.
#[tokio::test]
async fn a_tombstone_of_the_ports_type_in_a_version_3_file_is_read_as_the_specs() {
    let target = MemoryStore::new();
    target
        .import(&[ImportRow::Page {
            stream: stream().to_cover(),
            page: Box::new(angzarr_ports::tombstone::page(4)),
        }])
        .await
        .unwrap();
    let mut whole = lines(&exported(&target).await);
    assert_eq!(
        whole[1]["page"]["page"]["event"]["@type"],
        json!("/io.angzarr.v1.StreamClosed")
    );
    whole = before_reactors_states(3, whole);
    whole[1]["page"]["page"]["event"]["@type"] = json!("/angzarr.ports.v1.StreamClosed");
    let loaded = check(file(&whole).as_slice(), &pool()).unwrap();
    let ImportRow::Page { page, .. } = &loaded.rows[0] else {
        panic!("a page: {:?}", loaded.rows);
    };
    assert!(angzarr_ports::tombstone::is(page), "{page:?}");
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
                execution_time: std::time::Duration::ZERO,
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

/// A store keeping suspensions beside `MemoryStore`'s rows, as a store
/// keeping the runtime's operational state exports and imports them:
/// after the streams' rows, in their order.
#[derive(Default)]
struct Suspended {
    inner: MemoryStore,
    suspensions: std::sync::Mutex<Vec<Suspension>>,
}

impl Export for Suspended {
    fn backend(&self) -> &str {
        "suspended"
    }

    async fn export(&self) -> Result<Vec<ExportRow>, StoreError> {
        let mut rows = self.inner.export().await?;
        let mut held = self.suspensions.lock().unwrap().clone();
        held.sort();
        rows.extend(held.into_iter().map(ExportRow::Suspension));
        Ok(rows)
    }
}

impl Import for Suspended {
    async fn import(&self, rows: &[ImportRow]) -> Result<Imported, StoreError> {
        let (held, rest): (Vec<ImportRow>, Vec<ImportRow>) =
            (rows.iter().cloned()).partition(|row| matches!(row, ImportRow::Suspension(_)));
        let mut imported = self.inner.import(&rest).await?;
        for row in held {
            if let ImportRow::Suspension(suspension) = row {
                self.suspensions.lock().unwrap().push(suspension);
                imported.suspensions += 1;
            }
        }
        Ok(imported)
    }
}

impl Migrations for Suspended {
    fn migrations(&self) -> Vec<Migration> {
        Vec::new()
    }
    async fn applied(&self) -> Result<Vec<AppliedMigration>, StoreError> {
        Ok(Vec::new())
    }
    async fn run_to(&self, _target: u64) -> Result<Vec<AppliedMigration>, StoreError> {
        Ok(Vec::new())
    }
    async fn undo_to(&self, _target: u64) -> Result<Vec<AppliedMigration>, StoreError> {
        Ok(Vec::new())
    }
}

/// `source()`'s rows, and a suspension of one stream for one handler, one
/// of its root in an edition, and one of a whole aggregate for every
/// handler.
async fn suspended_source() -> Suspended {
    let store = Suspended {
        inner: source().await,
        ..Suspended::default()
    };
    store.suspensions.lock().unwrap().extend([
        Suspension::of_stream(StreamRef::main("tasks", uuid(1))).for_component("projector"),
        Suspension::of_stream(StreamRef::in_edition("tasks", "what-if", uuid(1))),
        Suspension::of_aggregate("payments"),
    ]);
    store
}

/// WHY: decision 14.165: an export carries the suspensions and an import
/// restores them, so a store moved keeps what suspended its handlers; the
/// file says each by its aggregate, its stream's root (a UUID in proto3
/// JSON) and edition, and its component, each absent where the suspension
/// names none, and the
/// store exports back to the same bytes.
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
            "reactorState",
            "deadLetter",
            "suspension",
            "suspension",
            "suspension",
            "end"
        ],
        "after the streams, before the end"
    );
    assert_eq!(
        records[8],
        json!({"suspension": {"aggregate": "payments"}}),
        "every root, every handler: neither named; in their order"
    );
    let named = &records[9]["suspension"];
    assert_eq!(named["aggregate"], json!("tasks"));
    assert_eq!(named["component"], json!("projector"));
    assert_eq!(named["root"], records[1]["page"]["cover"]["root"]);
    assert_eq!(named.get("edition"), None, "main is no edition");
    assert_eq!(
        records[10],
        json!({"suspension": {"aggregate": "tasks", "root": named["root"], "edition": "what-if"}})
    );
    assert_eq!(
        records[11]["end"]["records"],
        json!("10"),
        "counted as records"
    );
    let target = Suspended::default();
    let report = import(&target, &pool(), original.as_slice()).await.unwrap();
    assert_eq!(report.imported.suspensions, 3);
    assert_eq!(report.imported.streams, 1, "a suspension is no stream");
    assert_eq!(
        *target.suspensions.lock().unwrap(),
        [
            Suspension::of_aggregate("payments"),
            Suspension::of_stream(StreamRef::main("tasks", uuid(1))).for_component("projector"),
            Suspension::of_stream(StreamRef::in_edition("tasks", "what-if", uuid(1))),
        ]
    );
    assert_eq!(exported(&target).await, original);
}

/// WHY: a suspension holds a whole aggregate, or one stream in its edition:
/// an edition of no root, or an edition named by nothing, is neither, and
/// taken for the nearest thing it would hold streams nobody named. It is
/// refused as a malformed stream, and nothing of the file lands.
#[tokio::test]
async fn a_suspension_naming_an_edition_of_nothing_is_refused() {
    let whole = lines(&exported(&suspended_source().await).await);
    for (key, value) in [("root", None), ("edition", Some(json!("")))] {
        let mut bad = whole.clone();
        let named = bad[10]["suspension"].as_object_mut().unwrap();
        named.remove(key);
        named.extend(value.map(|value| (key.to_string(), value)));
        let target = Suspended::default();
        let refused = import(&target, &pool(), file(&bad).as_slice()).await;
        assert!(
            matches!(
                refused,
                Err(ImportError::Store(StoreError::MalformedStream { .. }))
            ),
            "{key}: {refused:?}"
        );
        assert!(target.suspensions.lock().unwrap().is_empty());
    }
}

/// WHY: a store keeping no runtime state must not take a file holding a
/// suspension and drop it: the import is refused, by the store's key, and
/// nothing of the file lands.
#[tokio::test]
async fn a_suspension_into_a_store_keeping_none_is_refused_and_lands_nothing() {
    let original = exported(&suspended_source().await).await;
    let target = MemoryStore::new();
    assert_eq!(
        import(&target, &pool(), original.as_slice()).await,
        Err(ImportError::Store(StoreError::ImportUnkeptRow {
            kind: "suspension".to_string()
        }))
    );
    assert!(empty(&target).await);
}

/// WHY: a version 3 file holds no suspension and no letter id, and steps
/// to the current version, so a store exported before suspensions and ids
/// were carried still crosses whole.
#[tokio::test]
async fn a_version_3_file_imports_through_its_steps() {
    let whole = written_at(3, lines(&exported(&source().await).await));
    let target = MemoryStore::new();
    let report = import(&target, &pool(), file(&whole).as_slice())
        .await
        .unwrap();
    assert_eq!(
        (report.from, report.to, report.applied.as_slice()),
        (3, SCHEMA_VERSION, &[3, 4, 5, 6, 7][..])
    );
    assert_eq!(report.imported.pages, 3);
    assert_eq!(report.imported.dead_letters, 1);
}

/// `lines`, a current file, as a file of `version` (4 or below) spells
/// what this test holds: its header's version, and no letter's id or
/// replays.
fn written_at(version: u32, mut lines: Vec<Value>) -> Vec<Value> {
    lines = before_reactors_states(version, lines);
    for line in &mut lines {
        if let Some(letter) = line.get_mut("deadLetter").and_then(Value::as_object_mut) {
            letter.remove("id");
            letter.remove("replays");
        }
    }
    lines
}

fn at(seconds: i64) -> Timestamp {
    Timestamp { seconds, nanos: 0 }
}

/// A letter of `component` about `stream` at `sequence`, its why a reason.
fn letter_on(stream: StreamRef<'_>, sequence: u64, component: &str) -> DeadLetter {
    DeadLetter {
        stream: stream.to_cover(),
        at: DeadLetterAt::Sequence(sequence),
        letter: AngzarrDeadLetter {
            why: Some(Why::Reason(Diagnostic::with_text_args(
                "ROUTER_REASON_UNHANDLED_HANDLER_ERROR",
                [("why".to_string(), "test".to_string())],
            ))),
            source_component: component.to_string(),
            ..AngzarrDeadLetter::default()
        },
    }
}

/// `letters` kept in `store`, one write each, in their order.
async fn keep(store: &MemoryStore, letters: &[DeadLetter]) {
    for letter in letters {
        store
            .write(Write {
                dead_letters: std::slice::from_ref(letter),
                ..Write::by(&letter.letter.source_component)
            })
            .await
            .unwrap();
    }
}

/// Every letter `store` keeps, in id order.
async fn kept(store: &MemoryStore) -> Vec<KeptLetter> {
    store.kept_letters(None, usize::MAX).await.unwrap()
}

/// A store of two letters kept in the order other than the file's (the
/// `wallet` letter first, so its id is the lower, though the file lists
/// the `tasks` stream first), the `tasks` letter replayed once to each
/// outcome and with each why: failed with a reason, applied with none,
/// duplicate with a transport's why, and pending, its outcome undecided,
/// with a refusal.
async fn replayed_source() -> MemoryStore {
    let store = MemoryStore::new();
    keep(
        &store,
        &[
            letter_on(StreamRef::main("wallet", uuid(2)), 4, "summary"),
            letter_on(stream(), 1, "projector"),
        ],
    )
    .await;
    let tasks = kept(&store).await[1].id;
    let failed = Replay {
        replayed_at: at(100),
        outcome: ReplayOutcome::Failed,
        outcome_at: Some(at(101)),
        why: Some(Why::Reason(Diagnostic::with_text_args(
            "ROUTER_REASON_UNHANDLED_HANDLER_ERROR",
            [("why".to_string(), "again".to_string())],
        ))),
        held_by: None,
        preview: None,
        warnings: Vec::new(),
    };
    let applied = Replay {
        replayed_at: at(200),
        outcome: ReplayOutcome::Applied,
        outcome_at: Some(at(201)),
        why: None,
        held_by: None,
        preview: None,
        warnings: Vec::new(),
    };
    let duplicate = Replay {
        replayed_at: at(300),
        outcome: ReplayOutcome::Duplicate,
        outcome_at: Some(at(301)),
        why: Some(Why::Transport(origin("transport"))),
        held_by: None,
        preview: None,
        warnings: Vec::new(),
    };
    let pending = Replay {
        replayed_at: at(400),
        outcome: ReplayOutcome::Pending,
        outcome_at: None,
        why: Some(Why::Refusal(origin("refusal"))),
        held_by: None,
        preview: None,
        warnings: Vec::new(),
    };
    for replay in [&failed, &applied, &duplicate, &pending] {
        assert!(store.record_replay(tasks, replay).await.unwrap());
    }
    store
}

/// WHY: the DLQ admin addresses a letter by its store-assigned id and
/// keeps its replays beside it (decision 14.162): a store moved must keep
/// both, or an operator's id names another letter (or none) after the
/// move, and a replayed letter's history, and whether it still counts
/// against its component, is lost. The file says each letter's id and
/// its replays (times in RFC 3339, the outcome by name, the why through
/// the descriptors); the import keeps the ids as they were, never
/// renumbered in file order, and the store exports back to its bytes.
#[tokio::test]
async fn a_letters_id_and_replays_cross_with_the_store() {
    let source = replayed_source().await;
    let original = exported(&source).await;
    let records = lines(&original);
    let letters: Vec<&Value> = (records.iter())
        .filter_map(|r| r.get("deadLetter"))
        .collect();
    let before = kept(&source).await;
    assert_eq!(letters[0]["cover"]["aggregate"], json!("tasks"));
    assert_eq!(letters[0]["id"], json!(before[1].id.0.to_string()));
    assert_eq!(letters[1]["id"], json!(before[0].id.0.to_string()));
    assert_eq!(
        letters[0]["replays"],
        json!([
            {"replayedAt": "1970-01-01T00:01:40Z", "outcome": "REPLAY_OUTCOME_FAILED",
             "outcomeAt": "1970-01-01T00:01:41Z",
             "reason": {"code": "ROUTER_REASON_UNHANDLED_HANDLER_ERROR",
                 "typedArgs": [{"name": "why", "text": "again"}]}},
            {"replayedAt": "1970-01-01T00:03:20Z", "outcome": "REPLAY_OUTCOME_APPLIED",
             "outcomeAt": "1970-01-01T00:03:21Z"},
            {"replayedAt": "1970-01-01T00:05:00Z", "outcome": "REPLAY_OUTCOME_DUPLICATE",
             "outcomeAt": "1970-01-01T00:05:01Z",
             "transport": {"@type": "/io.angzarr.v1.FactOrigin", "description": "test",
                 "externalId": "transport"}},
            {"replayedAt": "1970-01-01T00:06:40Z", "outcome": "REPLAY_OUTCOME_PENDING",
             "refusal": {"@type": "/io.angzarr.v1.FactOrigin", "description": "test",
                 "externalId": "refusal"}},
        ])
    );
    assert!(letters[1].get("replays").is_none(), "none: absent");
    let target = MemoryStore::new();
    let report = import(&target, &pool(), original.as_slice()).await.unwrap();
    assert_eq!(report.imported.dead_letters, 2);
    for letter in &before {
        assert_eq!(
            target.kept_letter(letter.id).await,
            Ok(Some(letter.clone())),
            "the letter, its id and its replays, as they were"
        );
    }
    assert_eq!(exported(&target).await, original);
}

/// WHY: a parked stream stays parked across a store's move (decision
/// 14.168: the park mark is the position store's state, which the halt is
/// read from, decision 14.176), and a replay keeps what it warned the
/// operator of, a projector's preview and the letter holding it: the file
/// says the stream each letter parks and each replay's warnings by name,
/// preview through the descriptors and hold by id, and the import keeps
/// them as they were, the store exporting back to its bytes.
#[tokio::test]
async fn a_park_mark_and_a_replays_warnings_preview_and_hold_cross_with_the_store() {
    let source = MemoryStore::new();
    let parker = letter_on(stream(), 1, "projector");
    let parks = [Park {
        stream: stream(),
        letter: 0,
    }];
    let parking = Write {
        dead_letters: std::slice::from_ref(&parker),
        parks: &parks,
        ..Write::by("projector")
    };
    source.write(parking).await.unwrap();
    keep(
        &source,
        &[
            letter_on(stream(), 2, "projector"),
            letter_on(stream(), 0, "projector"),
        ],
    )
    .await;
    let ids: Vec<LetterId> = kept(&source).await.iter().map(|k| k.id).collect();
    let held = Replay {
        warnings: vec![ReplayWarning::Resequenced],
        held_by: Some(ids[0]),
        ..Replay::decided(at(500), ReplayOutcome::Pending)
    };
    let previewed = Replay {
        warnings: vec![ReplayWarning::Resequenced],
        preview: Some(origin("preview")),
        ..Replay::decided(at(600), ReplayOutcome::Applied)
    };
    assert!(source.record_replay(ids[1], &held).await.unwrap());
    assert!(source.record_replay(ids[2], &previewed).await.unwrap());
    let original = exported(&source).await;
    let records = lines(&original);
    let letters: Vec<&Value> = (records.iter())
        .filter_map(|r| r.get("deadLetter"))
        .collect();
    let by_id = |id: LetterId| {
        (letters.iter())
            .find(|l| l["id"] == json!(id.0.to_string()))
            .unwrap()
    };
    assert_eq!(
        by_id(ids[0])["parks"],
        json!({"aggregate": "tasks", "root": {"value": "AQEBAQEBAQEBAQEBAQEBAQ=="}})
    );
    assert!(by_id(ids[1]).get("parks").is_none(), "parks none: absent");
    assert_eq!(
        by_id(ids[1])["replays"],
        json!([{"replayedAt": "1970-01-01T00:08:20Z", "outcome": "REPLAY_OUTCOME_PENDING",
            "warnings": ["REPLAY_WARNING_RESEQUENCED"], "heldBy": ids[0].0.to_string()}])
    );
    assert_eq!(
        by_id(ids[2])["replays"][0]["preview"],
        json!({"@type": "/io.angzarr.v1.FactOrigin", "description": "test",
            "externalId": "preview"})
    );
    let target = MemoryStore::new();
    import(&target, &pool(), original.as_slice()).await.unwrap();
    assert_eq!(kept(&target).await, kept(&source).await, "as they were");
    assert_eq!(
        target.park_mark("projector", stream()).await,
        Ok(vec![ids[0]])
    );
    assert_eq!(exported(&target).await, original);
}

/// WHY: a store moved must keep which streams its handlers wait on, or no
/// start of the store it became carries on with them: each position says
/// what stopped its handler, by the failure's code, `""` for work owed with
/// nothing wrong, and a handler that waits on nothing says nothing. One
/// stopped at its first event crosses at 0, and one that waits for another
/// aggregate names it (ruling 89).
#[tokio::test]
async fn what_a_handler_waits_on_crosses_with_its_position() {
    let source = MemoryStore::new();
    let refused = Waiting::Failed("shop-refused".to_string());
    let (second, third) = (
        StreamRef::main("tasks", uuid(2)),
        StreamRef::main("tasks", uuid(3)),
    );
    let mark = |stream, next, waiting| Mark {
        stream,
        expected: 0,
        next,
        waiting,
    };
    let marks = [
        mark(stream(), 0, Some(refused)),
        mark(second, 2, Some(Waiting::Unfinished)),
        mark(third, 3, None),
        mark(
            StreamRef::main("tasks", uuid(4)),
            1,
            Some(Waiting::of("shop-away", Some("shop"))),
        ),
    ];
    source
        .write(Write::marks("projector", &marks))
        .await
        .unwrap();
    let original = exported(&source).await;
    let said: Vec<_> = (lines(&original).iter())
        .filter_map(|r| r.get("position"))
        .map(|p| json!([p["next"], p.get("waiting"), p.get("target")]))
        .collect();
    assert_eq!(
        said,
        [
            json!(["0", "shop-refused", null]),
            json!(["2", "", null]),
            json!(["3", null, null]),
            json!(["1", "shop-away", "shop"]),
        ]
    );
    let target = MemoryStore::new();
    import(&target, &pool(), original.as_slice()).await.unwrap();
    let waiting = target.waiting("projector").await;
    assert_eq!(waiting, source.waiting("projector").await);
    assert_eq!(waiting.unwrap().len(), 3, "all that wait");
    assert_eq!(exported(&target).await, original);
}

/// WHY: a file written before positions said what their handlers wait on
/// says a stream is parked by its letters alone. Landed as it is, the
/// stream would be lost when the last of them went; the step marks each, as
/// an upgraded store's migration does, once however many letters park it,
/// its handler's position at 0 where the file holds none, and the file
/// written again is the export of the store it lands as.
#[tokio::test]
async fn a_version_7_file_marks_the_streams_its_letters_park() {
    let source = source().await;
    let elsewhere = StreamRef::main("wallet", uuid(2));
    for (owner, parked, n) in [
        ("projector", stream(), 1),
        ("projector", stream(), 2),
        ("auditor", elsewhere, 0),
    ] {
        let letter = letter_on(stream(), n, owner);
        let parks = [Park {
            stream: parked,
            letter: 0,
        }];
        let parking = Write {
            dead_letters: std::slice::from_ref(&letter),
            parks: &parks,
            ..Write::by(owner)
        };
        source.write(parking).await.unwrap();
    }
    let mut whole = lines(&exported(&source).await);
    whole[0]["header"]["schema_version"] = json!(7);
    let target = MemoryStore::new();
    let report = import(&target, &pool(), file(&whole).as_slice())
        .await
        .unwrap();
    assert_eq!((report.from, report.applied.as_slice()), (7, &[7][..]));
    assert_eq!(report.imported.positions, 2, "one there, one new");
    let parked = |next| Position {
        next,
        waiting: Some(Waiting::Failed("dead-lettered".to_string())),
    };
    let ids: Vec<LetterId> = kept(&target).await.iter().map(|k| k.id).collect();
    assert_eq!(
        target.waiting("projector").await,
        Ok(vec![(stream().to_cover(), parked(2), ids[..2].to_vec())])
    );
    assert_eq!(
        target.waiting("auditor").await,
        Ok(vec![(elsewhere.to_cover(), parked(0), ids[2..].to_vec())])
    );
    let mut upgraded = Vec::new();
    upgrade(file(&whole).as_slice(), &pool(), &mut upgraded).unwrap();
    assert_eq!(
        lines(&upgraded)[1..],
        lines(&exported(&target).await)[1..],
        "every record, in the order a store exports it"
    );
}

/// WHY: version 7 never wrote what a position waits on: a file that says it
/// is version 7 and holds one is refused, as a key that version did not
/// write, never taken as version 8's on a guess.
#[tokio::test]
async fn a_wait_in_a_version_7_file_is_refused() {
    let mut whole = lines(&exported(&source().await).await);
    whole[0]["header"]["schema_version"] = json!(7);
    let at = whole.iter().position(|r| r.get("position").is_some());
    let line = at.unwrap();
    whole[line]["position"]["waiting"] = json!("");
    let refused = check(file(&whole).as_slice(), &pool()).unwrap_err();
    let named = u64::try_from(line).unwrap() + 1;
    assert!(
        matches!(&refused, ImportError::Unparsable { line, .. } if *line == named),
        "{refused:?}"
    );
}

/// WHY: a target is whose failure stopped the handler. A file that names one
/// beside no failure says nothing a store can keep: it is refused, the line
/// named, never landed with the name dropped.
#[tokio::test]
async fn a_target_beside_no_failure_is_refused() {
    let whole = lines(&exported(&source().await).await);
    let at = whole.iter().position(|r| r.get("position").is_some());
    let line = at.unwrap();
    for waiting in [json!(null), json!("")] {
        let mut whole = whole.clone();
        whole[line]["position"]["waiting"] = waiting;
        check(file(&whole).as_slice(), &pool()).unwrap();
        whole[line]["position"]["target"] = json!("shop");
        let refused = check(file(&whole).as_slice(), &pool()).unwrap_err();
        let named = u64::try_from(line).unwrap() + 1;
        assert!(
            matches!(&refused, ImportError::Unparsable { line, .. } if *line == named),
            "{refused:?}"
        );
    }
}

/// The letter of an outbox entry whose bytes do not decode, written with
/// no trigger on record: kept at the no-origin place, at the entry's id.
fn no_origin_letter() -> DeadLetter {
    DeadLetter {
        stream: NO_ORIGIN.to_cover(),
        at: DeadLetterAt::Command(uuid(9)),
        letter: AngzarrDeadLetter {
            payload: Some(Payload::Undecodable(UndecodablePayload {
                payload: Some(origin("as-held")),
                origin: Some(EventRef::default()),
                component: "policy".to_string(),
            })),
            why: Some(Why::Reason(Diagnostic::with_text_args(
                "ROUTER_REASON_UNHANDLED_HANDLER_ERROR",
                [("why".to_string(), "undecodable".to_string())],
            ))),
            source_component: "policy".to_string(),
            ..AngzarrDeadLetter::default()
        },
    }
}

/// WHY: a letter about no stream (decision 14.160) is kept at
/// angzarr-ports' `NO_ORIGIN`, the cover with no aggregate and the nil
/// root, and its letter holds the `undecodable` payload: a file that
/// could not say either would refuse, or drop, the one letter that says
/// an outbox entry was lost. It is written under that cover, counted by
/// the end under it, and lands at its place with its id, the store
/// exporting back to its bytes.
#[tokio::test]
async fn a_letter_about_no_stream_crosses_with_the_store() {
    let source = MemoryStore::new();
    keep(&source, &[no_origin_letter()]).await;
    let original = exported(&source).await;
    let records = lines(&original);
    let letter = &records[1]["deadLetter"];
    assert!(letter["cover"].get("aggregate").is_none(), "no aggregate");
    assert_eq!(
        letter["cover"]["root"],
        json!({"value": "AAAAAAAAAAAAAAAAAAAAAA=="}),
        "the nil root"
    );
    assert_eq!(
        letter["letter"]["undecodable"]["component"],
        json!("policy")
    );
    let target = MemoryStore::new();
    let report = import(&target, &pool(), original.as_slice()).await.unwrap();
    assert_eq!(report.imported.dead_letters, 1);
    assert_eq!(
        report.imported.streams, 0,
        "the no-origin place is no stream"
    );
    let before = kept(&source).await;
    assert_eq!(kept(&target).await, before);
    assert_eq!(
        target.dead_letters(NO_ORIGIN).await,
        Ok(vec![no_origin_letter()])
    );
    assert_eq!(exported(&target).await, original);
}

/// WHY: a version 4 file holds no letter ids: its letters are given ids in
/// the order the file lists them, 1, 2, ..., and no replay (the v4 to v5
/// step), so a store exported before ids were carried still crosses, its
/// letters addressable, and a letter kept after the import is given an id
/// above theirs.
#[tokio::test]
async fn a_version_4_files_letters_import_with_ids_in_file_order() {
    let whole = written_at(4, lines(&exported(&replayed_source().await).await));
    let in_file: Vec<Value> = (whole.iter())
        .filter_map(|r| r.get("deadLetter").map(|d| d["cover"].clone()))
        .collect();
    let target = MemoryStore::new();
    let report = import(&target, &pool(), file(&whole).as_slice())
        .await
        .unwrap();
    assert_eq!(
        (report.from, report.applied.as_slice()),
        (4, &[4, 5, 6, 7][..])
    );
    let landed = kept(&target).await;
    assert_eq!(
        landed.iter().map(|k| k.id).collect::<Vec<_>>(),
        [LetterId(1), LetterId(2)]
    );
    assert_eq!(landed[0].letter.stream.aggregate, "tasks");
    assert_eq!(landed[1].letter.stream.aggregate, "wallet");
    assert_eq!(in_file.len(), 2);
    assert!(landed.iter().all(|k| k.replays.is_empty()), "no replay");
    keep(&target, &[letter_on(stream(), 2, "projector")]).await;
    assert_eq!(kept(&target).await[2].id, LetterId(3), "above the imported");
}

/// WHY: a letter's id names one letter: a file whose letters repeat an id
/// is a bad file, refused by the store's judgement before anything lands,
/// never two letters under one id.
#[tokio::test]
async fn a_file_whose_letters_repeat_an_id_is_refused_and_lands_nothing() {
    let mut whole = lines(&exported(&replayed_source().await).await);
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
/// and in an undecodable outbox entry's letter.
#[tokio::test]
async fn an_undecodable_payload_crosses_raw_byte_for_byte() {
    let source = MemoryStore::new();
    let pages = [page(0), page_with(1, garbled())];
    source
        .write(Write::append("projector", stream(), 0, &pages))
        .await
        .unwrap();
    let mut letter = no_origin_letter();
    let Some(Payload::Undecodable(entry)) = &mut letter.letter.payload else {
        panic!("an undecodable entry");
    };
    entry.payload = Some(garbled());
    keep(&source, std::slice::from_ref(&letter)).await;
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
    assert_eq!(kept_letter["letter"]["undecodable"]["payload"], raw);
    let target = MemoryStore::new();
    import(&target, &pool(), original.as_slice()).await.unwrap();
    let read = target.read(stream(), 0, None).await.unwrap().pages;
    assert_eq!(read, pages, "the page's event, its type and bytes");
    assert_eq!(
        target.dead_letters(NO_ORIGIN).await,
        Ok(vec![letter]),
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
/// a list (a rejected book's later page) or inside a payload that does
/// decode (an event packing a message that packs it). Each is written raw
/// where it sits, the rest expanded as ever, and lands byte for byte.
#[tokio::test]
async fn an_undecodable_payload_in_a_list_or_a_packed_message_crosses_raw() {
    let packing = Any {
        type_url: "/io.angzarr.v1.EventPage".to_string(),
        value: page_with(7, garbled()).encode_to_vec().into(),
    };
    let source = MemoryStore::new();
    let pages = [page_with(0, packing)];
    source
        .write(Write::append("projector", stream(), 0, &pages))
        .await
        .unwrap();
    let book = angzarr_ports::angzarr_proto::v1::EventBook {
        cover: Some(stream().to_cover()),
        pages: vec![page(0), page_with(1, garbled())],
        ..Default::default()
    };
    let mut letter = letter_on(stream(), 0, "projector");
    letter.letter.payload = Some(Payload::RejectedEvents(book));
    keep(&source, std::slice::from_ref(&letter)).await;
    let original = exported(&source).await;
    let records = lines(&original);
    let raw = json!({"@type": "/io.angzarr.v1.FactOrigin", "@undecodable": "/wE="});
    let event = (records.iter())
        .find_map(|r| r.get("page").map(|p| &p["page"]["event"]))
        .expect("the page");
    assert_eq!(event["@type"], json!("/io.angzarr.v1.EventPage"));
    assert_eq!(event["event"], raw, "raw inside the packed page");
    let kept_letter = (records.iter())
        .find_map(|r| r.get("deadLetter"))
        .expect("the letter");
    let book = &kept_letter["letter"]["rejectedEvents"]["pages"];
    assert_eq!(book[1]["event"], raw, "raw at its place in the list");
    assert_ne!(book[0]["event"], raw, "the decodable page expanded");
    let target = MemoryStore::new();
    import(&target, &pool(), original.as_slice()).await.unwrap();
    let read = target.read(stream(), 0, None).await.unwrap().pages;
    assert_eq!(read, pages);
    assert_eq!(
        target.dead_letters(stream()).await,
        Ok(vec![letter]),
        "the book's pages, each as it was"
    );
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
