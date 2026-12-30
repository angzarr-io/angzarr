//! The export: a store's [`Export`] rows, checked and written as JSONL.

use std::io::Write;

use angzarr_ports::angzarr_proto::v1::{Cover, DiagnosticList, EventPage, Snapshot, Uuid};
use angzarr_ports::{
    AppliedMigration, Export, ExportRow, LetterFailure, Migration, Migrations, StreamRef,
    Suspended, Why, WireTime,
};
use prost::{Message, Name};
use prost_reflect::{DescriptorPool, DynamicMessage, MessageDescriptor, ReflectMessage, Value};

use crate::error::{ExportError, RowAt};
use crate::raw::bytes_json;
use crate::record::{
    Count, DeadLetterRecord, DigestHeader, DigestLine, DigestRecord, End, FactRecord,
    FailureRecord, FeedRecord, Header, OutboxRecord, PageRecord, PositionRecord, Record,
    SeenFactRecord, SnapshotRecord, StreamCount, SuspensionRecord, WhyRecord,
};
use crate::{DIGEST_FORMAT, FORMAT, SCHEMA_VERSION};

/// A pool of angzarr's descriptors (`angzarr_proto::FILE_DESCRIPTOR_SET`)
/// and the app's `FileDescriptorSet`s, encoded: what an export expands
/// payloads through. A file in two sets is taken once. Refused
/// ([`ExportError::DescriptorSet`]): a set that does not decode or does
/// not join the pool, by its index (0 is angzarr's own; the app's from 1).
pub fn descriptor_pool(app_sets: &[&[u8]]) -> Result<DescriptorPool, ExportError> {
    let mut pool = DescriptorPool::new();
    let sets = std::iter::once(angzarr_ports::angzarr_proto::FILE_DESCRIPTOR_SET)
        .chain(app_sets.iter().copied());
    for (index, set) in (0u64..).zip(sets) {
        pool.decode_file_descriptor_set(set)
            .map_err(|e| ExportError::DescriptorSet {
                index,
                ext_err_txt: e.to_string(),
            })?;
    }
    Ok(pool)
}

/// Versions, as a refusal names them: `1,2,3`.
fn listed(versions: impl Iterator<Item = u64>) -> String {
    versions
        .map(|v| v.to_string())
        .collect::<Vec<_>>()
        .join(",")
}

/// That `ledger` is exactly `build`'s migration set: every version of it,
/// each a success with the build's checksum, and nothing more. Answers
/// its versions, in order; refuses ([`ExportError::LedgerNotTheBuilds`])
/// a store older or newer than the build, dirty, or changed. For a caller
/// that judges a store's ledger before opening it (an open migrates).
pub fn check_ledger(
    build: &[Migration],
    ledger: &[AppliedMigration],
) -> Result<Vec<u64>, ExportError> {
    if let Some((applied, build)) = differing(build, ledger) {
        return Err(ExportError::LedgerNotTheBuilds { applied, build });
    }
    Ok(ledger.iter().map(|r| r.version).collect())
}

/// The versions of `ledger` and of `build`, as a refusal lists them, unless
/// the ledger is exactly the build's ([`check_ledger`]).
pub(crate) fn differing(
    build: &[Migration],
    ledger: &[AppliedMigration],
) -> Option<(String, String)> {
    let same = build.len() == ledger.len()
        && build
            .iter()
            .zip(ledger)
            .all(|(m, row)| m.version == row.version && m.checksum == row.checksum && row.success);
    (!same).then(|| {
        (
            listed(ledger.iter().map(|r| r.version)),
            listed(build.iter().map(|m| m.version)),
        )
    })
}

/// Export `store` to `out`: the header, every row of its [`Export`] as a
/// record, then the end. Every row is checked first, and nothing is
/// written unless all pass ([`ExportError`]). Answers the end record
/// written.
pub async fn export<S, W>(store: &S, pool: &DescriptorPool, out: &mut W) -> Result<End, ExportError>
where
    S: Export + Migrations,
    W: Write,
{
    let ledger = check_ledger(&store.migrations(), &store.applied().await?)?;
    let rows = store.export().await?;
    let writer = Writer::new(pool)?;
    let header = Record::Header(Header {
        format: FORMAT.to_string(),
        schema_version: SCHEMA_VERSION,
        store: store.backend().to_string(),
        ledger,
    });
    let mut records = vec![header];
    let mut counts = Counts::default();
    for row in &rows {
        records.push(writer.record(row)?);
        counts.add(row, &writer)?;
    }
    let end = End {
        records: Count(rows.len() as u64),
        streams: counts.streams,
    };
    records.push(Record::End(end.clone()));
    write_lines(out, &records)?;
    Ok(end)
}

/// `records`, one per line, then a flush.
fn write_lines<W: Write, R: serde::Serialize>(
    out: &mut W,
    records: &[R],
) -> Result<(), ExportError> {
    let failed = |e: std::io::Error| ExportError::Write {
        kind: format!("{:?}", e.kind()),
        ext_err_txt: e.to_string(),
    };
    for record in records {
        let line = serde_json::to_string(record).map_err(|e| ExportError::Write {
            kind: format!("{:?}", e.classify()),
            ext_err_txt: e.to_string(),
        })?;
        out.write_all(line.as_bytes()).map_err(failed)?;
        out.write_all(b"\n").map_err(failed)?;
    }
    out.flush().map_err(failed)
}

/// `aggregate:edition:root`, the edition empty for main: how a refusal names
/// a stream.
fn stream_text(cover: &Cover) -> String {
    match StreamRef::try_from(cover) {
        Ok(s) => format!("{}:{}:{}", s.aggregate, s.edition.unwrap_or(""), s.root),
        Err(_) => format!(
            "{}:{}:",
            cover.aggregate,
            cover.edition.as_deref().unwrap_or("")
        ),
    }
}

/// Which row `row` is, for a refusal.
fn row_at(row: &ExportRow) -> RowAt {
    let (kind, stream, place) = match row {
        ExportRow::Page {
            stream, sequence, ..
        } => ("page", stream, sequence.to_string()),
        ExportRow::Snapshot { stream, .. } => ("snapshot", stream, String::new()),
        ExportRow::Position {
            stream, handler, ..
        } => ("position", stream, handler.clone()),
        ExportRow::DeadLetter { letter, .. } => {
            ("dead-letter", &letter.stream, letter.handler.clone())
        }
        ExportRow::Outbox {
            stream,
            hearer,
            sequence,
        } => ("outbox", stream, format!("{hearer} {sequence}")),
        ExportRow::Feed { stream, .. } => ("feed", stream, String::new()),
        ExportRow::Fact {
            stream, sequence, ..
        } => ("fact", stream, sequence.to_string()),
        ExportRow::SeenFact(seen) => {
            return RowAt {
                kind: "seen-fact",
                stream: seen.ingester.clone(),
                place: format!("{} {}", seen.fact.type_name, seen.fact.id),
            }
        }
        ExportRow::Suspension(Suspended { suspension, .. }) => {
            return RowAt {
                kind: "suspension",
                stream: stream_text(&suspension.scope()),
                place: suspension.component.clone(),
            }
        }
    };
    RowAt {
        kind,
        stream: stream_text(stream),
        place,
    }
}

/// A place that the JSON mapping could not write, `ext_err_txt` why.
fn unwritable(at: &dyn Fn() -> RowAt, ext_err_txt: String) -> ExportError {
    ExportError::Unwritable {
        row: at(),
        message: "google.protobuf.BytesValue".to_string(),
        ext_err_txt,
    }
}

/// The type URL of `google.protobuf.Any`'s message, and its fields.
const ANY: &str = "google.protobuf.Any";

/// The well-known `Timestamp`'s message: proto3 JSON writes it as RFC 3339.
pub(crate) const TIMESTAMP: &str = "google.protobuf.Timestamp";

/// Writes rows as records through one pool: the framework messages'
/// descriptors, looked up once.
struct Writer<'p> {
    pool: &'p DescriptorPool,
    cover: MessageDescriptor,
    page: MessageDescriptor,
    snapshot: MessageDescriptor,
    reasons: MessageDescriptor,
    timestamp: MessageDescriptor,
    uuid: MessageDescriptor,
    any: MessageDescriptor,
}

impl<'p> Writer<'p> {
    fn new(pool: &'p DescriptorPool) -> Result<Writer<'p>, ExportError> {
        let get = |name: String| {
            pool.get_message_by_name(&name)
                .ok_or(ExportError::MissingDescriptor { message: name })
        };
        Ok(Writer {
            pool,
            cover: get(Cover::full_name())?,
            page: get(EventPage::full_name())?,
            snapshot: get(Snapshot::full_name())?,
            reasons: get(DiagnosticList::full_name())?,
            timestamp: get(TIMESTAMP.to_string())?,
            uuid: get(Uuid::full_name())?,
            any: get(ANY.to_string())?,
        })
    }

    /// `row` as its record, checked.
    fn record(&self, row: &ExportRow) -> Result<Record, ExportError> {
        let at = || row_at(row);
        Ok(match row {
            ExportRow::Page { stream, stored, .. } => Record::Page(PageRecord {
                cover: self.cover(stream, &at)?,
                page: self.stored::<EventPage>(&self.page, stored, &at)?,
            }),
            ExportRow::Snapshot { stream, stored } => Record::Snapshot(SnapshotRecord {
                cover: self.cover(stream, &at)?,
                snapshot: self.stored::<Snapshot>(&self.snapshot, stored, &at)?,
            }),
            ExportRow::Position {
                stream,
                handler,
                next,
            } => Record::Position(PositionRecord {
                cover: self.cover(stream, &at)?,
                handler: handler.clone(),
                next: Count(*next),
            }),
            ExportRow::DeadLetter { letter, stored } => Record::DeadLetter(DeadLetterRecord {
                cover: self.cover(&letter.stream, &at)?,
                id: Count(letter.id.0),
                handler: letter.handler.clone(),
                handler_kind: letter.handler_kind.as_str_name().to_string(),
                event: self.stored::<EventPage>(&self.page, stored, &at)?,
                failures: letter.failures,
                first: self.failure(&letter.first, &at)?,
                latest: self.failure(&letter.latest, &at)?,
                counts: letter.counts,
                passes: letter.passes,
                behind: letter.behind,
            }),
            ExportRow::Outbox {
                stream,
                hearer,
                sequence,
            } => Record::Outbox(OutboxRecord {
                cover: self.cover(stream, &at)?,
                hearer: hearer.clone(),
                sequence: Count(*sequence),
            }),
            ExportRow::Feed {
                stream,
                next,
                place,
            } => Record::Feed(FeedRecord {
                cover: self.cover(stream, &at)?,
                next: Count(*next),
                place: (place.clone())
                    .map(|place| bytes_json(place).map_err(|text| unwritable(&at, text)))
                    .transpose()?,
            }),
            ExportRow::Fact { stream, stored, .. } => Record::Fact(FactRecord {
                cover: self.cover(stream, &at)?,
                fact: self.stored::<EventPage>(&self.page, stored, &at)?,
            }),
            ExportRow::SeenFact(seen) => Record::SeenFact(SeenFactRecord {
                ingester: seen.ingester.clone(),
                type_name: seen.fact.type_name.clone(),
                id: self.json(&self.uuid, &Uuid::from(seen.fact.id).encode_to_vec(), &at)?,
                at: self.json(
                    &self.timestamp,
                    &prost_types::Timestamp::of(seen.at).encode_to_vec(),
                    &at,
                )?,
            }),
            ExportRow::Suspension(Suspended { suspension, since }) => {
                Record::Suspension(SuspensionRecord {
                    aggregate: suspension.aggregate.clone(),
                    root: match suspension.stream() {
                        Some(stream) => {
                            let root: Uuid = stream.root.into();
                            Some(self.json(&self.uuid, &root.encode_to_vec(), &at)?)
                        }
                        None => None,
                    },
                    edition: suspension.scope().edition,
                    component: suspension.component.clone(),
                    since: self.json(
                        &self.timestamp,
                        &prost_types::Timestamp::of(*since).encode_to_vec(),
                        &at,
                    )?,
                })
            }
        })
    }

    /// Why a dead letter's try failed, and when.
    fn failure(
        &self,
        failure: &LetterFailure,
        at: &dyn Fn() -> RowAt,
    ) -> Result<FailureRecord, ExportError> {
        Ok(FailureRecord {
            at: self.json(
                &self.timestamp,
                &prost_types::Timestamp::of(failure.at).encode_to_vec(),
                at,
            )?,
            why: match &failure.why {
                Why::Reasons(why) => {
                    WhyRecord::Reasons(self.json(&self.reasons, &why.encode_to_vec(), at)?)
                }
                Why::Transport(why) => {
                    WhyRecord::Transport(self.json(&self.any, &why.encode_to_vec(), at)?)
                }
            },
        })
    }

    /// A cover, as proto3 JSON.
    fn cover(
        &self,
        cover: &Cover,
        at: &dyn Fn() -> RowAt,
    ) -> Result<serde_json::Value, ExportError> {
        self.json(&self.cover, &cover.encode_to_vec(), at)
    }

    /// A stored row of message `M`: decoded by the build's own type, it
    /// must re-encode to its bytes; then decoded through the pool, every
    /// field known at every depth, written as proto3 JSON.
    fn stored<M: Message + Default>(
        &self,
        descriptor: &MessageDescriptor,
        stored: &[u8],
        at: &dyn Fn() -> RowAt,
    ) -> Result<serde_json::Value, ExportError> {
        let message = descriptor.full_name().to_string();
        let decoded = M::decode(stored).map_err(|e| ExportError::Undecodable {
            row: at(),
            message: message.clone(),
            ext_err_txt: e.to_string(),
        })?;
        if decoded.encode_to_vec() != stored {
            return Err(ExportError::ReencodingDiffers { row: at(), message });
        }
        self.json(descriptor, stored, at)
    }

    /// `bytes`, a message of `descriptor`, as proto3 JSON, refused if any
    /// field at any depth is unknown or any `Any` unresolved; an `Any`
    /// whose bytes do not decode as its type, or that JSON does not give
    /// back, is written raw ([`crate::raw`]).
    fn json(
        &self,
        descriptor: &MessageDescriptor,
        bytes: &[u8],
        at: &dyn Fn() -> RowAt,
    ) -> Result<serde_json::Value, ExportError> {
        let mut dynamic = DynamicMessage::decode(descriptor.clone(), bytes).map_err(|e| {
            ExportError::Undecodable {
                row: at(),
                message: descriptor.full_name().to_string(),
                ext_err_txt: e.to_string(),
            }
        })?;
        self.known(&dynamic, &mut Vec::new(), at)?;
        let mut placed = dynamic.clone();
        let raw = crate::raw::placed(self.pool, &mut placed);
        let mut value = serde_json::to_value(&placed).map_err(|e| ExportError::Unwritable {
            row: at(),
            message: descriptor.full_name().to_string(),
            ext_err_txt: e.to_string(),
        })?;
        if raw {
            crate::raw::marked(self.pool, &mut dynamic, &mut value).map_err(|ext_err_txt| {
                ExportError::Unwritable {
                    row: at(),
                    message: descriptor.full_name().to_string(),
                    ext_err_txt,
                }
            })?;
        }
        Ok(sorted(value))
    }

    /// A folded state, as proto3 JSON. A digest is compared and not imported: the
    /// order that its encoder gave a map says nothing of the state, and is left out.
    fn state(
        &self,
        state: &angzarr_ports::angzarr_proto::Any,
        at: &dyn Fn() -> RowAt,
    ) -> Result<serde_json::Value, ExportError> {
        let mut any = DynamicMessage::new(self.any.clone());
        crate::raw::set_any(&mut any, state.type_url.clone(), state.value.to_vec());
        self.known(&any, &mut Vec::new(), at)?;
        crate::raw::ordered(self.pool, &mut any).map_err(|ext_err_txt| {
            ExportError::Unwritable {
                row: at(),
                message: ANY.to_string(),
                ext_err_txt,
            }
        })?;
        self.json(&self.any, &any.encode_to_vec(), at)
    }

    /// That `message` and everything in it is known: no unknown field, and
    /// every `Any` of a type the pool names, its value known in turn.
    /// `path` is the field names from the row's message down.
    fn known(
        &self,
        message: &DynamicMessage,
        path: &mut Vec<String>,
        at: &dyn Fn() -> RowAt,
    ) -> Result<(), ExportError> {
        if message.unknown_fields().next().is_some() {
            return Err(ExportError::UnknownFields {
                row: at(),
                message: message.descriptor().full_name().to_string(),
                path: path.join("."),
            });
        }
        if message.descriptor().full_name() == ANY {
            return self.known_any(message, path, at);
        }
        for (field, value) in message.fields() {
            path.push(field.name().to_string());
            self.known_value(value, path, at)?;
            path.pop();
        }
        Ok(())
    }

    /// A field's value: a message, a list of them or a map of them is
    /// known as [`Writer::known`] knows one.
    fn known_value(
        &self,
        value: &Value,
        path: &mut Vec<String>,
        at: &dyn Fn() -> RowAt,
    ) -> Result<(), ExportError> {
        match value {
            Value::Message(m) => self.known(m, path, at),
            Value::List(items) => items
                .iter()
                .try_for_each(|item| self.known_value(item, path, at)),
            Value::Map(entries) => entries
                .values()
                .try_for_each(|item| self.known_value(item, path, at)),
            _ => Ok(()),
        }
    }

    /// An `Any`: its type named by the pool, its value decoded and known;
    /// one whose value does not decode is written raw ([`crate::raw`]),
    /// nothing in it to know.
    fn known_any(
        &self,
        any: &DynamicMessage,
        path: &mut Vec<String>,
        at: &dyn Fn() -> RowAt,
    ) -> Result<(), ExportError> {
        let type_url = any
            .get_field_by_name("type_url")
            .and_then(|v| v.as_str().map(str::to_string))
            .unwrap_or_default();
        let value = any
            .get_field_by_name("value")
            .and_then(|v| v.as_bytes().cloned())
            .unwrap_or_default();
        let name = type_url.rsplit('/').next().unwrap_or_default();
        let unresolved = || ExportError::UnresolvedType {
            row: at(),
            type_url: type_url.clone(),
        };
        let descriptor = self.pool.get_message_by_name(name).ok_or_else(unresolved)?;
        match DynamicMessage::decode(descriptor, value.as_ref()) {
            Ok(inner) => self.known(&inner, path, at),
            Err(_) => Ok(()),
        }
    }
}

/// `value` with every object's keys in sorted order, whatever map
/// serde_json was built with: one store, one file.
fn sorted(value: serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Object(object) => {
            let mut entries: Vec<(String, serde_json::Value)> = object.into_iter().collect();
            entries.sort_by(|a, b| a.0.cmp(&b.0));
            serde_json::Value::Object(entries.into_iter().map(|(k, v)| (k, sorted(v))).collect())
        }
        serde_json::Value::Array(items) => {
            serde_json::Value::Array(items.into_iter().map(sorted).collect())
        }
        other => other,
    }
}

/// Each stream's counts, built as its rows go by: rows come one stream at
/// a time, so a stream's counts are the last ones while its rows last. A
/// suspension is no stream's, nor is what an ingester knows: they are counted in the end's
/// `records` alone.
#[derive(Default)]
struct Counts {
    streams: Vec<StreamCount>,
    last: Option<Cover>,
}

impl Counts {
    fn add(&mut self, row: &ExportRow, writer: &Writer<'_>) -> Result<(), ExportError> {
        let stream = match row {
            ExportRow::Page { stream, .. }
            | ExportRow::Snapshot { stream, .. }
            | ExportRow::Position { stream, .. }
            | ExportRow::Outbox { stream, .. }
            | ExportRow::Feed { stream, .. }
            | ExportRow::Fact { stream, .. } => stream,
            ExportRow::DeadLetter { letter, .. } => &letter.stream,
            ExportRow::SeenFact(_) | ExportRow::Suspension(_) => return Ok(()),
        };
        if self.last.as_ref() != Some(stream) {
            self.streams.push(StreamCount {
                cover: writer.cover(stream, &|| row_at(row))?,
                pages: Count(0),
                head: Count(0),
                snapshot: None,
                positions: Count(0),
                dead_letters: Count(0),
            });
            self.last = Some(stream.clone());
        }
        let count = self.streams.last_mut().expect("pushed above");
        match row {
            ExportRow::Page { sequence, .. } => {
                count.pages.0 += 1;
                count.head = Count(sequence + 1);
            }
            ExportRow::Snapshot { stored, .. } => {
                let sequence = Snapshot::decode(stored.as_slice())
                    .map_or(0, |s| s.sequence.map_or(0, |at| at.sequence));
                count.snapshot = Some(Count(sequence));
            }
            ExportRow::Position { .. } => count.positions.0 += 1,
            ExportRow::DeadLetter { .. } => count.dead_letters.0 += 1,
            ExportRow::Outbox { .. }
            | ExportRow::Feed { .. }
            | ExportRow::Fact { .. }
            | ExportRow::SeenFact(_)
            | ExportRow::Suspension(_) => {}
        }
        Ok(())
    }
}

/// One stream folded by an app's build: its cover, its head and its state
/// (its snapshot form, packed), what a re-fold digest writes (the store
/// export/import plan, section 5.3). `None`: the aggregate takes no snapshot,
/// so its runtime has no form of the state to show.
#[derive(Clone, Debug, PartialEq)]
pub struct Digested {
    pub cover: Cover,
    pub head: u64,
    pub state: Option<angzarr_ports::angzarr_proto::Any>,
}

/// Write the re-fold digest of `streams`: its header (`{"header":
/// {"format": "angzarr-fold-digest", "schema_version": N}}`), then one
/// line per stream in the order given: `{"cover": Cover, "head": "h",
/// "state": Any}`, the state
/// expanded through `pool`, every object's keys sorted. Two builds whose
/// folds agree write the same bytes. Refused, as an export refuses a row:
/// a state whose type the pool does not name, or holding an unknown field.
pub fn write_digest<W: Write>(
    streams: &[Digested],
    pool: &DescriptorPool,
    out: &mut W,
) -> Result<(), ExportError> {
    let writer = Writer::new(pool)?;
    let header = DigestRecord::Header(DigestHeader {
        format: DIGEST_FORMAT.to_string(),
        schema_version: SCHEMA_VERSION,
    });
    let mut lines = Vec::new();
    for stream in streams {
        let at = || RowAt {
            kind: "state",
            stream: stream_text(&stream.cover),
            place: String::new(),
        };
        lines.push(DigestLine {
            cover: writer.cover(&stream.cover, &at)?,
            head: Count(stream.head),
            state: match &stream.state {
                Some(state) => Some(writer.state(state, &at)?),
                None => None,
            },
        });
    }
    write_lines(out, &[header])?;
    write_lines(out, &lines)
}
