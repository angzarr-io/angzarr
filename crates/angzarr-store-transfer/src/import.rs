//! The import half: a file read whole, its version told by its header
//! before any record is parsed, its records parsed by that version's own
//! frozen code and stepped to the current version in memory
//! ([`generations`](crate::generations)), held to its `end` record,
//! decoded through the descriptors into the ports' typed rows, and judged
//! as a store judges an import ([`angzarr_ports::import::plan`]) before
//! anything lands. Reading never writes: [`upgrade`] is the one act that
//! writes an older file again, at the current version.

use std::collections::BTreeMap;
use std::io::{BufRead, Write};

use angzarr_ports::angzarr_proto::v1::angzarr_dead_letter::Why;
use angzarr_ports::angzarr_proto::v1::{
    AngzarrDeadLetter, Cover, Diagnostic, EventPage, Snapshot, Uuid,
};
use angzarr_ports::{
    DeadLetter, DeadLetterAt, ExportRow, Import, ImportRow, Imported, KeptLetter, LetterId,
    Migrations, Position, Replay, ReplayOutcome, ReplayWarning, StreamRef, Suspension, Waiting,
};
use prost::{Message, Name};
use prost_reflect::{DescriptorPool, DynamicMessage, MessageDescriptor};
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};
use tidemark::{Migrated, Version};

use crate::error::ImportError;
use crate::export::{check_ledger, write_file, TIMESTAMP};
use crate::generations::{self, v1, v2, v3, v4, v5, v6, v7, v8, At, Count, LeftOut, Lined};
use crate::{ExportError, FORMAT};

/// A file read and checked, landing nothing: its version and the steps
/// that brought it to the current one, what it says of its source, its
/// rows as the ports type them, and the records the steps left out.
#[derive(Clone, Debug, PartialEq)]
pub struct Loaded {
    /// The version the file was written at.
    pub from: Version,
    /// The version its rows are at now: [`SCHEMA_VERSION`](crate::SCHEMA_VERSION).
    pub to: Version,
    /// The version each step that ran started from, in order.
    pub applied: Vec<Version>,
    /// The backend the source store was, as the header names it.
    pub store: String,
    /// The source store's ledger, as the header gives it.
    pub ledger: Vec<u64>,
    /// Every row, in the file's order.
    pub rows: Vec<ImportRow>,
    /// The older records that have no counterpart now, by line.
    pub left_out: Vec<LeftOut>,
}

/// What an import did: the file's version and its steps, what landed,
/// and what the steps left out (never a refusal: decision of 2026-12-11).
#[derive(Clone, Debug, PartialEq)]
pub struct ImportReport {
    pub from: Version,
    pub to: Version,
    pub applied: Vec<Version>,
    pub imported: Imported,
    pub left_out: Vec<LeftOut>,
}

/// What an upgrade wrote: the file's version and its steps, and what the
/// steps left out of the file written.
#[derive(Clone, Debug, PartialEq)]
pub struct Upgraded {
    pub from: Version,
    pub to: Version,
    pub applied: Vec<Version>,
    pub left_out: Vec<LeftOut>,
}

/// Read `input` and check it whole, landing nothing (a dry run): its
/// version, refused ([`ImportError::Migrate`]) when newer than this build,
/// not an integer, or older than the oldest it reads, before any record
/// is parsed; each record parsed by its version's own code
/// ([`ImportError::Unparsable`]: a key that version did not write among
/// them); stepped to the current version; held to its `end`
/// ([`ImportError::Truncated`], [`ImportError::CountsDiffer`]); every
/// message decoded through `pool` ([`ImportError::UnresolvedType`],
/// [`ImportError::Undecodable`]); and its streams judged as a store judges
/// an import ([`ImportError::Store`]).
pub fn check<R: BufRead>(input: R, pool: &DescriptorPool) -> Result<Loaded, ImportError> {
    let (header, lines) = read(input)?;
    let migrated = stepped(&header.object, &lines)?;
    let current = migrated.object;
    held_to_end(&current.records)?;
    let decoder = Decoder::new(pool)?;
    let mut rows = Vec::with_capacity(current.records.len());
    for lined in &current.records {
        if let Some(row) = decoder.row(lined)? {
            rows.push(row);
        }
    }
    angzarr_ports::import::plan(&rows)?;
    Ok(Loaded {
        from: migrated.from,
        to: migrated.to,
        applied: migrated.applied,
        store: header.store,
        ledger: header.ledger,
        rows,
        left_out: current.left_out,
    })
}

/// [`check`] `input`, then land its rows into `store` at once
/// ([`Import`]), which must be empty and at this build's ledger
/// ([`ImportError::LedgerNotTheBuilds`]): a store this build made.
pub async fn import<S, R>(
    store: &S,
    pool: &DescriptorPool,
    input: R,
) -> Result<ImportReport, ImportError>
where
    S: Import + Migrations,
    R: BufRead,
{
    check_ledger(&store.migrations(), &store.applied().await?).map_err(|e| match e {
        ExportError::LedgerNotTheBuilds { applied, build } => {
            ImportError::LedgerNotTheBuilds { applied, build }
        }
        ExportError::Store(e) => ImportError::Store(e),
        other => ImportError::Rewrite(other),
    })?;
    let loaded = check(input, pool)?;
    let imported = store.import(&loaded.rows).await?;
    Ok(ImportReport {
        from: loaded.from,
        to: loaded.to,
        applied: loaded.applied,
        imported,
        left_out: loaded.left_out,
    })
}

/// The rule's one explicit write-back: [`check`] `input`, then write it
/// to `out` at the current version, as an export of its source store
/// would be written by this build (its header's store and ledger kept).
/// The host names both files; the older one is its backup.
pub fn upgrade<R: BufRead, W: Write>(
    input: R,
    pool: &DescriptorPool,
    out: &mut W,
) -> Result<Upgraded, ImportError> {
    let loaded = check(input, pool)?;
    let rows: Vec<ExportRow> = loaded.rows.iter().map(export_row).collect();
    write_file(&rows, &loaded.store, loaded.ledger, pool, out).map_err(ImportError::Rewrite)?;
    Ok(Upgraded {
        from: loaded.from,
        to: loaded.to,
        applied: loaded.applied,
        left_out: loaded.left_out,
    })
}

/// `row` as an export gives it: what a store holding it would.
fn export_row(row: &ImportRow) -> ExportRow {
    match row {
        ImportRow::Page { stream, page } => ExportRow::Page {
            stream: stream.clone(),
            sequence: page.plain_sequence(),
            stored: page.encode_to_vec(),
        },
        ImportRow::Snapshot { stream, snapshot } => ExportRow::Snapshot {
            stream: stream.clone(),
            stored: snapshot.encode_to_vec(),
        },
        ImportRow::Position {
            stream,
            handler,
            position,
        } => ExportRow::Position {
            stream: stream.clone(),
            handler: handler.clone(),
            position: position.clone(),
        },
        ImportRow::ReactorState {
            stream,
            reactor,
            state,
        } => ExportRow::ReactorState {
            stream: stream.clone(),
            reactor: reactor.clone(),
            stored: state.encode_to_vec(),
        },
        ImportRow::DeadLetter(kept) => ExportRow::DeadLetter {
            stream: kept.letter.stream.clone(),
            at: kept.letter.at,
            component: kept.letter.letter.source_component.clone(),
            stored: kept.letter.letter.encode_to_vec(),
            id: kept.id,
            replays: kept.replays.clone(),
            parks: kept.parks.clone(),
        },
        ImportRow::Suspension(suspension) => ExportRow::Suspension(suspension.clone()),
    }
}

// ------------------------------------------------------------- reading

/// The header: its object, as the version is told from it, and what it
/// says of the source store.
struct Header {
    object: Map<String, Value>,
    store: String,
    ledger: Vec<u64>,
}

/// `input`'s header and its other lines, each with its line number (the
/// header is line 1). Refused: an unreadable input, a first line that is
/// no header of this format, a line that is no JSON.
fn read<R: BufRead>(input: R) -> Result<(Header, Vec<(u64, Value)>), ImportError> {
    let mut lines = Vec::new();
    for (number, line) in (1u64..).zip(input.lines()) {
        let line = line.map_err(|e| ImportError::Read {
            kind: format!("{:?}", e.kind()),
            ext_err_txt: e.to_string(),
        })?;
        let value = serde_json::from_str(&line).map_err(|e| ImportError::Unparsable {
            line: number,
            ext_err_txt: e.to_string(),
        })?;
        lines.push((number, value));
    }
    let mut lines = lines.into_iter();
    let Some((_, Value::Object(mut first))) = lines.next() else {
        return Err(ImportError::NotAnExport { line: 1 });
    };
    let object = match first.remove("header") {
        Some(Value::Object(object)) if first.is_empty() => object,
        _ => return Err(ImportError::NotAnExport { line: 1 }),
    };
    if object.get("format").and_then(Value::as_str) != Some(FORMAT) {
        return Err(ImportError::NotAnExport { line: 1 });
    }
    let store = object
        .get("store")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let ledger = (object.get("ledger").and_then(Value::as_array))
        .map(|versions| versions.iter().filter_map(Value::as_u64).collect())
        .unwrap_or_default();
    let header = Header {
        store: store.to_string(),
        ledger,
        object,
    };
    Ok((header, lines.collect()))
}

/// The file's records, parsed by the code of the version its header
/// says, stepped to the current version. The version is judged before any
/// record is parsed: a newer file is refused naming both versions, never
/// as a record this build cannot read.
fn stepped(
    header: &Map<String, Value>,
    lines: &[(u64, Value)],
) -> Result<Migrated<v8::Export>, ImportError> {
    let at_header = |cause| ImportError::Migrate { line: 1, cause };
    let version = generations::version_of(header).map_err(at_header)?;
    let registry = generations::registry();
    registry.readable(version).map_err(at_header)?;
    let migrated = match version {
        1 => registry.migrate_from(
            v1::Export {
                records: parsed(lines)?,
            },
            1,
        ),
        2 => registry.migrate_from(
            v2::Export {
                records: parsed(lines)?,
                ..v2::Export::default()
            },
            2,
        ),
        3 => {
            let mut third = v3::Export {
                records: parsed(lines)?,
                ..v3::Export::default()
            };
            v3::tombstones_named_by_the_spec(&mut third);
            registry.migrate_from(third, 3)
        }
        4 => registry.migrate_from(
            v4::Export {
                records: parsed(lines)?,
                ..v4::Export::default()
            },
            4,
        ),
        5 => registry.migrate_from(
            v5::Export {
                records: parsed(lines)?,
                ..v5::Export::default()
            },
            5,
        ),
        6 => registry.migrate_from(
            v6::Export {
                records: parsed(lines)?,
                ..v6::Export::default()
            },
            6,
        ),
        7 => registry.migrate_from(
            v7::Export {
                records: parsed(lines)?,
                ..v7::Export::default()
            },
            7,
        ),
        _ => registry.migrate_from(
            v8::Export {
                records: parsed(lines)?,
                ..v8::Export::default()
            },
            version,
        ),
    };
    migrated.map_err(|cause| ImportError::Migrate { line: 0, cause })
}

/// Each line parsed as a record of one version, its line kept.
fn parsed<R: DeserializeOwned>(lines: &[(u64, Value)]) -> Result<Vec<Lined<R>>, ImportError> {
    (lines.iter())
        .map(|(line, value)| {
            let record =
                serde_json::from_value(value.clone()).map_err(|e| ImportError::Unparsable {
                    line: *line,
                    ext_err_txt: e.to_string(),
                })?;
            Ok(Lined {
                line: *line,
                record,
            })
        })
        .collect()
}

// ------------------------------------------------------------ the end

/// One stream's counts as its records give them.
#[derive(Default, PartialEq, Debug)]
struct Tally {
    pages: u64,
    head: u64,
    snapshot: Option<u64>,
    positions: u64,
    reactor_states: u64,
    dead_letters: u64,
}

/// That the records end with their `end`, which counts them: the records
/// between the header and it, and each stream's ([`ImportError::Truncated`]
/// when the end is missing, not last, or counts other records;
/// [`ImportError::CountsDiffer`] when a stream's counts differ). A stream
/// the end counts nothing of (its records all left out) is no stream, and
/// a suspension is no stream's: the end counts it among the records alone.
fn held_to_end(records: &[Lined<v8::Record>]) -> Result<(), ImportError> {
    let body = records.len().saturating_sub(1) as u64;
    let Some(Lined {
        record: v8::Record::End(end),
        ..
    }) = records.last()
    else {
        return Err(ImportError::Truncated {
            expected: 0,
            found: records.len() as u64,
        });
    };
    if end.records.0 != body {
        return Err(ImportError::Truncated {
            expected: end.records.0,
            found: body,
        });
    }
    let mut tallied: BTreeMap<String, Tally> = BTreeMap::new();
    for lined in &records[..records.len() - 1] {
        tally(&lined.record, &mut tallied)?;
    }
    for count in &end.streams {
        let said = Tally {
            pages: count.pages.0,
            head: count.head.0,
            snapshot: count.snapshot.map(|Count(s)| s),
            positions: count.positions.0,
            reactor_states: count.reactor_states.0,
            dead_letters: count.dead_letters.0,
        };
        let key = cover_key(&count.cover);
        let found = tallied.remove(&key).unwrap_or_default();
        if found != said {
            return Err(ImportError::CountsDiffer { stream: key });
        }
    }
    match tallied.into_keys().next() {
        Some(stream) => Err(ImportError::CountsDiffer { stream }),
        None => Ok(()),
    }
}

/// `record` counted under its stream; an `end` before the last line is
/// a file cut and joined.
fn tally(record: &v8::Record, tallied: &mut BTreeMap<String, Tally>) -> Result<(), ImportError> {
    let (cover, add): (&v8::Cover, &dyn Fn(&mut Tally)) = match record {
        v8::Record::Page(p) => {
            let sequence = (p.page.sequence.as_ref())
                .and_then(|s| s.sequence)
                .map_or(0, |Count(n)| n);
            (&p.cover, &move |t: &mut Tally| {
                t.pages += 1;
                t.head = sequence + 1;
            })
        }
        v8::Record::Snapshot(s) => {
            let sequence = (s.snapshot.sequence.as_ref())
                .and_then(|s| s.sequence)
                .map_or(0, |Count(n)| n);
            (&s.cover, &move |t: &mut Tally| t.snapshot = Some(sequence))
        }
        v8::Record::Position(p) => (&p.cover, &|t: &mut Tally| t.positions += 1),
        v8::Record::ReactorState(r) => (&r.cover, &|t: &mut Tally| t.reactor_states += 1),
        v8::Record::DeadLetter(d) => (&d.cover, &|t: &mut Tally| t.dead_letters += 1),
        v8::Record::Suspension(_) => return Ok(()),
        v8::Record::End(end) => {
            return Err(ImportError::Truncated {
                expected: end.records.0,
                found: 0,
            })
        }
    };
    add(tallied.entry(cover_key(cover)).or_default());
    Ok(())
}

/// A cover as a refusal names it, and as streams are told apart: its JSON.
fn cover_key(cover: &v8::Cover) -> String {
    serde_json::to_string(cover).unwrap_or_default()
}

// ------------------------------------------------------------ decoding

/// Decodes the current version's records into the ports' rows through one
/// pool: the export's path reversed, proto3 JSON to the build's types.
pub(crate) struct Decoder<'p> {
    pool: &'p DescriptorPool,
    any: MessageDescriptor,
    cover: MessageDescriptor,
    page: MessageDescriptor,
    snapshot: MessageDescriptor,
    letter: MessageDescriptor,
    uuid: MessageDescriptor,
    timestamp: MessageDescriptor,
    diagnostic: MessageDescriptor,
}

impl<'p> Decoder<'p> {
    pub(crate) fn new(pool: &'p DescriptorPool) -> Result<Decoder<'p>, ImportError> {
        let get = |name: String| {
            pool.get_message_by_name(&name)
                .ok_or(ImportError::MissingDescriptor { message: name })
        };
        Ok(Decoder {
            pool,
            any: get(angzarr_ports::angzarr_proto::Any::full_name())?,
            cover: get(Cover::full_name())?,
            page: get(EventPage::full_name())?,
            snapshot: get(Snapshot::full_name())?,
            letter: get(AngzarrDeadLetter::full_name())?,
            uuid: get(Uuid::full_name())?,
            timestamp: get(TIMESTAMP.to_string())?,
            diagnostic: get(Diagnostic::full_name())?,
        })
    }

    /// A cover of the current version, as the build's.
    pub(crate) fn cover(&self, cover: &v8::Cover, line: u64) -> Result<Cover, ImportError> {
        self.message(&self.cover, cover, line)
    }

    /// An expanded `Any`, packed again through the pool: two of one
    /// message compare by their canonical bytes.
    pub(crate) fn any(
        &self,
        any: &Value,
        line: u64,
    ) -> Result<angzarr_ports::angzarr_proto::Any, ImportError> {
        self.message(&self.any, any, line)
    }

    /// `lined`'s row; none for the end.
    fn row(&self, lined: &Lined<v8::Record>) -> Result<Option<ImportRow>, ImportError> {
        let line = lined.line;
        Ok(Some(match &lined.record {
            v8::Record::Page(p) => ImportRow::Page {
                stream: self.message(&self.cover, &p.cover, line)?,
                page: Box::new(self.message(&self.page, &p.page, line)?),
            },
            v8::Record::Snapshot(s) => ImportRow::Snapshot {
                stream: self.message(&self.cover, &s.cover, line)?,
                snapshot: self.message(&self.snapshot, &s.snapshot, line)?,
            },
            v8::Record::Position(p) => ImportRow::Position {
                stream: self.message(&self.cover, &p.cover, line)?,
                handler: p.handler.clone(),
                position: Position {
                    next: p.next.0,
                    waiting: waiting(p, line)?,
                },
            },
            v8::Record::ReactorState(r) => ImportRow::ReactorState {
                stream: self.message(&self.cover, &r.cover, line)?,
                reactor: r.reactor.clone(),
                state: self.message(&self.snapshot, &r.state, line)?,
            },
            v8::Record::DeadLetter(d) => ImportRow::DeadLetter(Box::new(KeptLetter {
                id: LetterId(d.id.0),
                letter: DeadLetter {
                    stream: self.message(&self.cover, &d.cover, line)?,
                    at: match &d.at {
                        At::Sequence(Count(n)) => DeadLetterAt::Sequence(*n),
                        At::CommandId(id) => DeadLetterAt::Command(self.uuid(id, line)?),
                    },
                    letter: self.message(&self.letter, &d.letter, line)?,
                },
                replays: (d.replays.iter())
                    .map(|replay| self.replay(replay, line))
                    .collect::<Result<_, _>>()?,
                parks: match &d.parks {
                    Some(cover) => Some(self.cover(cover, line)?),
                    None => None,
                },
            })),
            v8::Record::Suspension(s) => ImportRow::Suspension(self.suspension(s, line)?),
            v8::Record::End(_) => return Ok(None),
        }))
    }

    /// A suspension of a whole aggregate where the record names neither a
    /// root nor an edition, else of the stream it names, which must be one.
    fn suspension(&self, s: &v8::SuspensionRecord, line: u64) -> Result<Suspension, ImportError> {
        let held = if s.root.is_none() && s.edition.is_none() {
            Suspension::of_aggregate(&s.aggregate)
        } else {
            let cover = Cover {
                aggregate: s.aggregate.clone(),
                root: (s.root.as_ref())
                    .map(|root| self.message(&self.uuid, root, line))
                    .transpose()?,
                edition: s.edition.clone(),
            };
            Suspension::of_stream(StreamRef::try_from(&cover)?)
        };
        Ok(Suspension {
            component: s.component.clone(),
            ..held
        })
    }

    /// A letter's replay, its times and its why through the pool.
    fn replay(&self, replay: &v8::Replay, line: u64) -> Result<Replay, ImportError> {
        let time = |t: &Value| self.message(&self.timestamp, t, line);
        Ok(Replay {
            replayed_at: time(&replay.replayed_at)?,
            outcome: match replay.outcome {
                v8::Outcome::Pending => ReplayOutcome::Pending,
                v8::Outcome::Applied => ReplayOutcome::Applied,
                v8::Outcome::Duplicate => ReplayOutcome::Duplicate,
                v8::Outcome::Failed => ReplayOutcome::Failed,
            },
            outcome_at: replay.outcome_at.as_ref().map(time).transpose()?,
            why: match &replay.why {
                Some(v8::Why::Reason(r)) => {
                    Some(Why::Reason(self.message(&self.diagnostic, r, line)?))
                }
                Some(v8::Why::Refusal(a)) => Some(Why::Refusal(self.any(a, line)?)),
                Some(v8::Why::Transport(a)) => Some(Why::Transport(self.any(a, line)?)),
                None => None,
            },
            warnings: (replay.warnings.iter())
                .map(|warning| match warning {
                    v8::Warning::Resequenced => ReplayWarning::Resequenced,
                })
                .collect(),
            preview: replay
                .preview
                .as_ref()
                .map(|a| self.any(a, line))
                .transpose()?,
            held_by: replay.held_by.map(|Count(id)| LetterId(id)),
        })
    }

    /// A `UUID` in proto3 JSON, as the build's 16 bytes.
    fn uuid(&self, json: &Value, line: u64) -> Result<angzarr_ports::Uuid, ImportError> {
        let id: Uuid = self.message(&self.uuid, json, line)?;
        (&id).try_into().map_err(|_| ImportError::Undecodable {
            line,
            message: Uuid::full_name(),
            ext_err_txt: "not 16 bytes".to_string(),
        })
    }

    /// `json`, a message of `descriptor` in proto3 JSON, as the build's
    /// `M`: every `Any` in it of a type the pool names, every field one
    /// its descriptor knows; an `Any` written raw lands as its type URL
    /// and bytes ([`crate::raw`]).
    fn message<M: Message + Default, J: serde::Serialize>(
        &self,
        descriptor: &MessageDescriptor,
        json: &J,
        line: u64,
    ) -> Result<M, ImportError> {
        let value = serde_json::to_value(json).map_err(|e| ImportError::Unparsable {
            line,
            ext_err_txt: e.to_string(),
        })?;
        self.resolved(&value, line)?;
        let undecodable = |ext_err_txt: String| ImportError::Undecodable {
            line,
            message: descriptor.full_name().to_string(),
            ext_err_txt,
        };
        let mut raw = value.clone();
        let holds_raw = crate::raw::holds_raw(&value);
        if holds_raw {
            crate::raw::unmarked(&mut raw);
        }
        let mut dynamic = DynamicMessage::deserialize(descriptor.clone(), raw)
            .map_err(|e| undecodable(e.to_string()))?;
        if holds_raw {
            let mut value = value;
            crate::raw::restored(self.pool, &mut dynamic, &mut value).map_err(undecodable)?;
        }
        M::decode(dynamic.encode_to_vec().as_slice()).map_err(|e| undecodable(e.to_string()))
    }

    /// That every `Any` in `value` (an object with `@type`) is of a type
    /// the pool names: an unresolved one named by its URL, not as a
    /// decoding failure. One written raw is landed as its bytes, whatever
    /// its type ([`crate::raw`]).
    fn resolved(&self, value: &Value, line: u64) -> Result<(), ImportError> {
        match value {
            Value::Object(object) if object.contains_key(crate::raw::UNDECODABLE) => Ok(()),
            Value::Object(object) => {
                if let Some(Value::String(type_url)) = object.get("@type") {
                    let name = type_url.rsplit('/').next().unwrap_or_default();
                    if self.pool.get_message_by_name(name).is_none() {
                        return Err(ImportError::UnresolvedType {
                            line,
                            type_url: type_url.clone(),
                        });
                    }
                }
                object.values().try_for_each(|v| self.resolved(v, line))
            }
            Value::Array(items) => items.iter().try_for_each(|v| self.resolved(v, line)),
            _ => Ok(()),
        }
    }
}

/// What `position`, read at `line`, says of the wait: a target it names is
/// a failure's, or the line is refused.
fn waiting(position: &v8::PositionRecord, line: u64) -> Result<Option<Waiting>, ImportError> {
    let target = position.target.as_deref();
    let waiting = (position.waiting.as_deref()).map(|code| Waiting::of(code, target));
    match waiting.as_ref().and_then(Waiting::target) == target {
        true => Ok(waiting),
        false => Err(ImportError::Unparsable {
            line,
            ext_err_txt: "`target` beside no failure".to_string(),
        }),
    }
}

#[cfg(test)]
#[path = "import.test.rs"]
mod tests;
