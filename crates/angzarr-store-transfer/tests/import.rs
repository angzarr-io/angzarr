//! The import half: a file read, stepped to the current version, held to
//! its end, decoded and landed into an empty store, or refused with
//! nothing landed; `check` as a dry run, `upgrade` as the one write-back.

use std::io::Write as _;

use angzarr_ports::angzarr_proto::v1::angzarr_dead_letter::Why;
use angzarr_ports::angzarr_proto::v1::event_meta::Causation;
use angzarr_ports::angzarr_proto::v1::event_page::Body;
use angzarr_ports::angzarr_proto::v1::{
    AngzarrDeadLetter, Diagnostic, EventMeta, EventPage, FactOrigin, Sequence, Snapshot,
};
use angzarr_ports::angzarr_proto::Any;
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{
    AppliedMigration, DeadLetter, DeadLetterAt, EventStore, Export, ExportRow, Import, ImportRow,
    Imported, Mark, Migration, Migrations, SnapshotStore, StoreError, StreamRef, Suspension, Uuid,
    Write,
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
    store.write_snapshot(stream(), &snapshot).await.unwrap();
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
            dead_letters: 1,
            suspensions: 0,
        }
    );
    assert_eq!(report.left_out, []);
    assert_eq!(
        target.read(stream(), 0, None).await.unwrap().pages,
        [page(0), page(1), page(2)]
    );
    assert_eq!(exported(&target).await, original);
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
        (1, SCHEMA_VERSION, &[1, 2, 3][..])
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
        (1, &[1, 2, 3][..])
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
    let newer = b"{\"header\":{\"format\":\"angzarr-store-jsonl\",\"schema_version\":5}}\n{\"garbage\":1}\n";
    assert_eq!(
        check(&newer[..], &pool()),
        Err(ImportError::Migrate {
            line: 1,
            cause: MigrateError::TooNew {
                found: 5,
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
        (1, &[1, 2, 3][..])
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
            page: angzarr_ports::tombstone::page(4),
        }])
        .await
        .unwrap();
    let mut whole = lines(&exported(&target).await);
    assert_eq!(
        whole[1]["page"]["page"]["event"]["@type"],
        json!("/io.angzarr.v1.StreamClosed")
    );
    whole[0]["header"]["schema_version"] = json!(3);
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

/// `source()`'s rows, and a suspension of one root for one handler and
/// one of a whole aggregate for every handler.
async fn suspended_source() -> Suspended {
    let store = Suspended {
        inner: source().await,
        ..Suspended::default()
    };
    store.suspensions.lock().unwrap().extend([
        Suspension::of_stream("tasks", uuid(1)).for_component("projector"),
        Suspension::of_aggregate("payments"),
    ]);
    store
}

/// WHY: decision 14.165: an export carries the suspensions and an import
/// restores them, so a store moved keeps what suspended its handlers; the
/// file says each by its aggregate, its root (a UUID in proto3 JSON) and
/// its component, either absent where the suspension names none, and the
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
            "deadLetter",
            "suspension",
            "suspension",
            "end"
        ],
        "after the streams, before the end"
    );
    assert_eq!(
        records[7],
        json!({"suspension": {"aggregate": "payments"}}),
        "every root, every handler: neither named; in their order"
    );
    let named = &records[8]["suspension"];
    assert_eq!(named["aggregate"], json!("tasks"));
    assert_eq!(named["component"], json!("projector"));
    assert_eq!(named["root"], records[1]["page"]["cover"]["root"]);
    assert_eq!(
        records[9]["end"]["records"],
        json!("8"),
        "counted as records"
    );
    let target = Suspended::default();
    let report = import(&target, &pool(), original.as_slice()).await.unwrap();
    assert_eq!(report.imported.suspensions, 2);
    assert_eq!(report.imported.streams, 1, "a suspension is no stream");
    assert_eq!(
        *target.suspensions.lock().unwrap(),
        [
            Suspension::of_aggregate("payments"),
            Suspension::of_stream("tasks", uuid(1)).for_component("projector"),
        ]
    );
    assert_eq!(exported(&target).await, original);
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

/// WHY: a version 3 file holds no suspension and steps to the current
/// version unchanged, so a store exported before suspensions were carried
/// still crosses whole.
#[tokio::test]
async fn a_version_3_file_imports_through_its_one_step() {
    let mut whole = lines(&exported(&source().await).await);
    whole[0]["header"]["schema_version"] = json!(3);
    let target = MemoryStore::new();
    let report = import(&target, &pool(), file(&whole).as_slice())
        .await
        .unwrap();
    assert_eq!(
        (report.from, report.to, report.applied.as_slice()),
        (3, SCHEMA_VERSION, &[3][..])
    );
    assert_eq!(report.imported.pages, 3);
}
