//! The import half: a file read whole, refused unless its header says this
//! build's own version, its records held to its `end` record, decoded
//! through the descriptors into the ports' typed rows, and judged as a store
//! judges an import ([`angzarr_ports::import::plan`]) before anything lands.

use std::collections::BTreeMap;
use std::io::BufRead;

use angzarr_ports::angzarr_proto::v1::{
    ComponentKind, Cover, Diagnostic, EventPage, Snapshot, Uuid,
};
use angzarr_ports::{
    Import, ImportRow, Imported, Letter, LetterFailure, LetterId, Migrations, StoredInstant,
    StreamRef, Suspended, Suspension, Timestamp, Why,
};
use prost::{Message, Name};
use prost_reflect::{DescriptorPool, DynamicMessage, MessageDescriptor};
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};

use crate::error::ImportError;
use crate::export::{differing, TIMESTAMP};
use crate::record::{Count, DeadLetterRecord, FailureRecord, Record, SuspensionRecord, WhyRecord};
use crate::{FORMAT, SCHEMA_VERSION};

/// A file read and checked, landing nothing: what it says of its source,
/// and its rows as the ports type them.
#[derive(Clone, Debug, PartialEq)]
pub struct Loaded {
    /// The backend the source store was, as the header names it.
    pub store: String,
    /// The source store's ledger, as the header gives it.
    pub ledger: Vec<u64>,
    /// Every row, in the file's order.
    pub rows: Vec<ImportRow>,
}

/// Read `input` and check it whole, landing nothing (a dry run): its
/// version, refused ([`ImportError::OtherVersion`]) unless it is
/// [`SCHEMA_VERSION`], before any record is parsed; each record parsed
/// ([`ImportError::Unparsable`]); held to its `end`
/// ([`ImportError::Truncated`], [`ImportError::CountsDiffer`]); every
/// message decoded through `pool` ([`ImportError::UnresolvedType`],
/// [`ImportError::Undecodable`]), none of an edition
/// ([`ImportError::UnknownEdition`]); and its streams judged as a store judges
/// an import ([`ImportError::Store`]).
pub fn check<R: BufRead>(input: R, pool: &DescriptorPool) -> Result<Loaded, ImportError> {
    let (header, lines) = read(input, FORMAT)?;
    let records = parsed(lines)?;
    held_to_end(&records)?;
    let decoder = Decoder::new(pool)?;
    let mut rows = Vec::with_capacity(records.len());
    for (line, record) in &records {
        if let Some(row) = decoder.row(record, *line)? {
            rows.push(row);
        }
    }
    angzarr_ports::import::plan(&rows)?;
    let store = header.get("store").and_then(Value::as_str);
    Ok(Loaded {
        store: store.unwrap_or_default().to_string(),
        ledger: (header.get("ledger").and_then(Value::as_array))
            .map(|versions| versions.iter().filter_map(Value::as_u64).collect())
            .unwrap_or_default(),
        rows,
    })
}

/// [`check`] `input`, then land its rows into `store` at once
/// ([`Import`]), which must be empty and at this build's ledger
/// ([`ImportError::LedgerNotTheBuilds`]): a store this build made.
pub async fn import<S, R>(
    store: &S,
    pool: &DescriptorPool,
    input: R,
) -> Result<Imported, ImportError>
where
    S: Import + Migrations,
    R: BufRead,
{
    if let Some((applied, build)) = differing(&store.migrations(), &store.applied().await?) {
        return Err(ImportError::LedgerNotTheBuilds { applied, build });
    }
    let loaded = check(input, pool)?;
    Ok(store.import(&loaded.rows).await?)
}

// ------------------------------------------------------------- reading

/// A file's lines after its header, each with its line number.
pub(crate) type Lines = Vec<(u64, Value)>;

/// `input`'s header, one of `format` at this build's version, and its other
/// lines, each with its line number (the header is line 1). Refused: an
/// unreadable input, a line that is no JSON, a last line that breaks off
/// ([`ImportError::Truncated`]), a first line that is no header of `format`,
/// another version ([`ImportError::OtherVersion`]).
pub(crate) fn read<R: BufRead>(
    input: R,
    format: &str,
) -> Result<(Map<String, Value>, Lines), ImportError> {
    let mut lines = Vec::new();
    let mut input = (1u64..).zip(input.lines()).peekable();
    while let Some((number, line)) = input.next() {
        let line = line.map_err(|e| ImportError::Read {
            kind: format!("{:?}", e.kind()),
            ext_err_txt: e.to_string(),
        })?;
        let last = input.peek().is_none();
        let value = serde_json::from_str(&line).map_err(|e| match e.is_eof() && last {
            true => ImportError::Truncated {
                expected: 0,
                found: number - 1,
            },
            false => unparsable(number, e.to_string()),
        })?;
        lines.push((number, value));
    }
    let mut lines = lines.into_iter();
    let Some((_, Value::Object(mut first))) = lines.next() else {
        return Err(ImportError::NotAnExport { line: 1 });
    };
    let header = match first.remove("header") {
        Some(Value::Object(header)) if first.is_empty() => header,
        _ => return Err(ImportError::NotAnExport { line: 1 }),
    };
    if header.get("format").and_then(Value::as_str) != Some(format) {
        return Err(ImportError::NotAnExport { line: 1 });
    }
    let version = header.get("schema_version").unwrap_or(&Value::Null);
    if version.as_u64() != Some(u64::from(SCHEMA_VERSION)) {
        return Err(ImportError::OtherVersion {
            found: version.to_string(),
            current: SCHEMA_VERSION,
        });
    }
    Ok((header, lines.collect()))
}

/// Each line parsed as a record, its line number kept.
pub(crate) fn parsed<R: DeserializeOwned>(lines: Lines) -> Result<Vec<(u64, R)>, ImportError> {
    (lines.into_iter())
        .map(|(line, value)| match serde_json::from_value(value) {
            Ok(record) => Ok((line, record)),
            Err(e) => Err(unparsable(line, e.to_string())),
        })
        .collect()
}

/// `line` refused as no record, `ext_err_txt` why.
fn unparsable(line: u64, ext_err_txt: String) -> ImportError {
    ImportError::Unparsable { line, ext_err_txt }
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
/// [`ImportError::CountsDiffer`] when a stream's counts differ). A
/// suspension is no stream's: the end counts it among the records alone.
fn held_to_end(records: &[(u64, Record)]) -> Result<(), ImportError> {
    let body = records.len().saturating_sub(1) as u64;
    let Some((_, Record::End(end))) = records.last() else {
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
    for (line, record) in &records[..records.len() - 1] {
        tally(record, *line, &mut tallied)?;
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
        let key = count.cover.to_string();
        if tallied.remove(&key) != Some(said) {
            return Err(ImportError::CountsDiffer { stream: key });
        }
    }
    match tallied.into_keys().next() {
        Some(stream) => Err(ImportError::CountsDiffer { stream }),
        None => Ok(()),
    }
}

/// `record`, read at `line`, counted under its stream; a header or an `end`
/// before the last line is a file cut and joined.
fn tally(
    record: &Record,
    line: u64,
    tallied: &mut BTreeMap<String, Tally>,
) -> Result<(), ImportError> {
    let (cover, add): (&Value, &dyn Fn(&mut Tally)) = match record {
        Record::Page(p) => (&p.cover, &|t: &mut Tally| {
            t.pages += 1;
            t.head = sequence_of(&p.page) + 1;
        }),
        Record::Snapshot(s) => (&s.cover, &|t: &mut Tally| {
            t.snapshot = Some(sequence_of(&s.snapshot));
        }),
        Record::Position(p) => (&p.cover, &|t: &mut Tally| t.positions += 1),
        Record::ReactorState(r) => (&r.cover, &|t: &mut Tally| t.reactor_states += 1),
        Record::DeadLetter(d) => (&d.cover, &|t: &mut Tally| t.dead_letters += 1),
        Record::Suspension(_) => return Ok(()),
        Record::Header(_) => return Err(unparsable(line, "a second `header`".to_string())),
        Record::End(end) => {
            return Err(ImportError::Truncated {
                expected: end.records.0,
                found: 0,
            })
        }
    };
    add(tallied.entry(cover.to_string()).or_default());
    Ok(())
}

/// The sequence `row`, a page or a snapshot as proto3 JSON, is at: 0, its
/// default, is not written.
fn sequence_of(row: &Value) -> u64 {
    (row["sequence"]["sequence"].as_str())
        .and_then(|sequence| sequence.parse().ok())
        .unwrap_or_default()
}

// ------------------------------------------------------------ decoding

/// `cover`, read at `line`, unless it names an edition.
fn known(cover: Cover, line: u64) -> Result<Cover, ImportError> {
    match cover.unknown_edition() {
        Some(edition) => Err(ImportError::UnknownEdition {
            line,
            edition: edition.to_string(),
        }),
        None => Ok(cover),
    }
}

/// Decodes records into the ports' rows through one
/// pool: the export's path reversed, proto3 JSON to the build's types.
pub(crate) struct Decoder<'p> {
    pool: &'p DescriptorPool,
    any: MessageDescriptor,
    cover: MessageDescriptor,
    page: MessageDescriptor,
    snapshot: MessageDescriptor,
    reason: MessageDescriptor,
    timestamp: MessageDescriptor,
    uuid: MessageDescriptor,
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
            reason: get(Diagnostic::full_name())?,
            timestamp: get(TIMESTAMP.to_string())?,
            uuid: get(Uuid::full_name())?,
        })
    }

    /// A cover in proto3 JSON, as the build's.
    pub(crate) fn cover(&self, cover: &Value, line: u64) -> Result<Cover, ImportError> {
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

    /// The stream of a row read at `line`, refused if it names an edition
    /// ([`Cover::unknown_edition`]).
    fn stream(&self, cover: &Value, line: u64) -> Result<Cover, ImportError> {
        known(self.cover(cover, line)?, line)
    }

    /// The row of `record`, read at `line`; none for the header and the end.
    fn row(&self, record: &Record, line: u64) -> Result<Option<ImportRow>, ImportError> {
        Ok(Some(match record {
            Record::Page(p) => ImportRow::Page {
                stream: self.stream(&p.cover, line)?,
                page: Box::new(self.message(&self.page, &p.page, line)?),
            },
            Record::Snapshot(s) => ImportRow::Snapshot {
                stream: self.stream(&s.cover, line)?,
                snapshot: self.message(&self.snapshot, &s.snapshot, line)?,
            },
            Record::Position(p) => ImportRow::Position {
                stream: self.stream(&p.cover, line)?,
                handler: p.handler.clone(),
                next: p.next.0,
            },
            Record::ReactorState(r) => ImportRow::ReactorState {
                stream: self.stream(&r.cover, line)?,
                reactor: r.reactor.clone(),
                state: self.message(&self.snapshot, &r.state, line)?,
            },
            Record::DeadLetter(d) => ImportRow::DeadLetter(Box::new(self.letter(d, line)?)),
            Record::Suspension(s) => ImportRow::Suspension(Suspended {
                suspension: self.suspension(s, line)?,
                since: self.instant(&s.since, line)?,
            }),
            Record::Header(_) | Record::End(_) => return Ok(None),
        }))
    }

    /// The dead letter of `d`, refused if its `handlerKind` names no kind of
    /// component, the unspecified one among them: no store reads that back.
    fn letter(&self, d: &DeadLetterRecord, line: u64) -> Result<Letter, ImportError> {
        let kind = ComponentKind::from_str_name(&d.handler_kind)
            .filter(|kind| *kind != ComponentKind::Unspecified)
            .ok_or_else(|| {
                let named = &d.handler_kind;
                unparsable(
                    line,
                    format!("handlerKind names no component's kind: {named}"),
                )
            })?;
        Ok(Letter {
            id: LetterId(d.id.0),
            handler: d.handler.clone(),
            handler_kind: kind,
            stream: self.stream(&d.cover, line)?,
            event: self.message(&self.page, &d.event, line)?,
            failures: d.failures,
            first: self.failure(&d.first, line)?,
            latest: self.failure(&d.latest, line)?,
            counts: d.counts,
            passes: d.passes,
        })
    }

    /// The instant that `text`, a `Timestamp`'s JSON, says.
    fn instant(&self, text: &serde_json::Value, line: u64) -> Result<Timestamp, ImportError> {
        let at: prost_types::Timestamp = self.message(&self.timestamp, text, line)?;
        Ok(at.nearest())
    }

    fn failure(&self, f: &FailureRecord, line: u64) -> Result<LetterFailure, ImportError> {
        Ok(LetterFailure {
            at: self.instant(&f.at, line)?,
            why: match &f.why {
                WhyRecord::Reason(why) => Why::Reason(self.message(&self.reason, why, line)?),
                WhyRecord::Transport(why) => Why::Transport(self.any(why, line)?),
            },
        })
    }

    /// A suspension of a whole aggregate, or of the whole handler where that is
    /// empty, where the record names no root, else of the stream it names, which
    /// must be one.
    fn suspension(&self, s: &SuspensionRecord, line: u64) -> Result<Suspension, ImportError> {
        let root = (s.root.as_ref())
            .map(|root| self.message(&self.uuid, root, line))
            .transpose()?;
        let named = Cover {
            aggregate: s.aggregate.clone(),
            root,
            edition: s.edition.clone(),
        };
        let cover = known(named, line)?;
        if cover.root.is_none() {
            return Ok(Suspension::of_aggregate(&s.aggregate, &s.component));
        }
        let stream = StreamRef::try_from(&cover)?;
        Ok(Suspension::of_stream(stream, &s.component))
    }

    /// `json`, a message of `descriptor` in proto3 JSON, as the build's
    /// `M`: every `Any` in it of a type the pool names, every field one
    /// its descriptor knows; an `Any` written raw lands as its type URL
    /// and bytes ([`crate::raw`]).
    fn message<M: Message + Default>(
        &self,
        descriptor: &MessageDescriptor,
        json: &Value,
        line: u64,
    ) -> Result<M, ImportError> {
        self.resolved(json, line)?;
        let undecodable = |ext_err_txt: String| ImportError::Undecodable {
            line,
            message: descriptor.full_name().to_string(),
            ext_err_txt,
        };
        let mut raw = json.clone();
        let holds_raw = crate::raw::holds_raw(json);
        if holds_raw {
            crate::raw::unmarked(&mut raw);
        }
        let mut dynamic = DynamicMessage::deserialize(descriptor.clone(), raw)
            .map_err(|e| undecodable(e.to_string()))?;
        if holds_raw {
            crate::raw::restored(self.pool, &mut dynamic, &mut json.clone())
                .map_err(undecodable)?;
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

#[cfg(test)]
#[path = "import.test.rs"]
mod tests;
