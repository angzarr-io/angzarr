//! A store carried across a proto generation: every row a store keeps,
//! written as JSONL in proto3's JSON mapping, so a build whose protos are
//! renumbered can read it back by name (decision 14.130, ruling A17). A
//! file of an older version is brought to the current one in memory, by
//! tidemark's version steps ([`generations`]).
//!
//! # The format (a Rust contract, D7: not yet a spec document)
//!
//! One UTF-8 JSON object per line, each with exactly one key, its kind
//! ([`record::Record`]). The proto messages inside are proto3 JSON:
//! fields keyed by their lowerCamelCase names, enums by name, `uint64` as
//! a decimal string, `bytes` as base64, a `Timestamp` as RFC 3339, an
//! `Any` expanded (`{"@type": url, ...its fields}`), fields at their
//! defaults omitted (a page at sequence 0 has no `sequence`), and every
//! object's keys in sorted order, so one store always exports to the same
//! bytes.
//!
//! | Record | Shape | One per |
//! |---|---|---|
//! | `header` | `{"header": {"format": "angzarr-store-jsonl", "schema_version": 8, "store": "<backend>", "ledger": [1, ...]}}` | file, first line |
//! | `page` | `{"page": {"cover": Cover, "page": EventPage}}` | a stream's own page |
//! | `snapshot` | `{"snapshot": {"cover": Cover, "snapshot": Snapshot}}` | stream with a snapshot |
//! | `position` | `{"position": {"cover": Cover, "handler": "...", "next": "N", "waiting": "...", "target": "..."}}`, `waiting` absent while it waits on nothing, `target` where no aggregate's failure is named | position above 0 or waiting |
//! | `reactorState` | `{"reactorState": {"cover": Cover, "reactor": "...", "state": Snapshot}}` | reactor's state on a stream |
//! | `deadLetter` | `{"deadLetter": {"cover": Cover, "at": {"sequence": "N"} or {"commandId": UUID}, "letter": AngzarrDeadLetter, "id": "N", "replays": [Replay], "parks": Cover}}`, `replays` absent with none, `parks` absent while it parks none | dead letter |
//! | `suspension` | `{"suspension": {"aggregate": "...", "root": UUID, "edition": "...", "component": "..."}}`, `root` absent for the whole aggregate, `edition` for main, `component` for every event handler | suspension in place |
//! | `end` | `{"end": {"records": "N", "streams": [{"cover": Cover, "pages": "n", "head": "h", "snapshot": "s", "positions": "n", "reactorStates": "n", "deadLetters": "n"}]}}` | file, last line |
//!
//! - **The rows are in the store's [`Export`](angzarr_ports::Export) order**: one stream at a
//!   time, in `StreamRef`'s order (main before its editions), each its
//!   pages by sequence, its snapshot, its positions by handler, its
//!   reactors' states by reactor, its dead letters in key order; then the suspensions, in their order. The order
//!   across streams orders nothing.
//! - **A dead letter keeps its id and its replays** (decision 14.162):
//!   its `id` is the one its store gave it, what the DLQ admin addresses
//!   it by; a store landing the file keeps it and gives a letter kept
//!   later an id above it, and a file whose letters repeat an id is
//!   refused. Each replay is `{"replayedAt": Timestamp, "outcome":
//!   "REPLAY_OUTCOME_...", "outcomeAt": Timestamp, "reason": Diagnostic}`
//!   (`DeadLetterReplay`), `outcomeAt` absent while pending, and its why,
//!   absent with none, one of `reason`, `refusal` (an `Any`) or
//!   `transport` (an `Any`), with its `warnings` by name
//!   (`REPLAY_WARNING_RESEQUENCED`), a projector's `preview` (an `Any`)
//!   and `heldBy`, the id of the letter holding it while pending, each
//!   absent with none. A letter about no stream (an undecodable outbox
//!   entry with no trigger on record) is at angzarr-ports' `NO_ORIGIN`,
//!   the cover with no aggregate and the nil root, and the `end` counts it
//!   under that cover.
//! - **A reactor's state crosses with its position** (spec 14.181): what
//!   the reactor keeps on a stream it reacts to, which no other row gives
//!   again. It is no snapshot of the stream, and its record says whose it
//!   is.
//! - **What a handler waits on crosses with its position**: `waiting` is the
//!   stable code of the failure that stopped it on the stream, or `""` for
//!   work it has not finished, and holds nothing of an event or a message;
//!   `target` is the aggregate whose failure it is, where it is not the
//!   handler's own, and beside no failure it is refused.
//!   A handler stopped at a stream's first event is a position at `"0"`.
//! - **A park mark crosses with its letters** (decision 14.168): a letter
//!   in its receiver's park mark says the stream it parks (`parks`), and
//!   a store landing the file puts it back in that mark.
//! - **A payload that does not decode is written raw** (the owner's
//!   ruling): an `Any` of a type the pool names whose bytes do not decode
//!   as it, wherever it sits, is `{"@type": type_url, "@undecodable":
//!   base64}`, its type URL and its stored bytes in base64 (as proto3
//!   JSON writes `bytes`), never refusing the export nor dropping the
//!   row; an import lands it byte for byte. Raw bytes that are not base64
//!   refuse the import.
//! - **A suspension is the runtime's operational state** (decision
//!   14.165), never an event: carried so a store moved keeps what
//!   suspended its handlers. It is no stream's, so the `end` counts it
//!   among its `records` alone. An import of one into a store that keeps
//!   no runtime state is refused, never dropped.
//! - **`schema_version`** is the file's one version, [`SCHEMA_VERSION`]
//!   for a file this build writes: an integer that grows with every change
//!   of the records' JSON, each change a step in [`generations`]. A file
//!   written before it carried one says its version by its `generation`
//!   (the table in [`generations`]); a header with neither is of the
//!   oldest version, 1.
//! - **`end`** holds the counts as the store reported them, so a
//!   truncated file is told from a whole one; `records` counts the lines
//!   between the header and it.
//! - **Not exported:** a store's own bookkeeping (its migration ledger's
//!   rows beyond their versions, the columns it copies out of a page). A
//!   pending outbox entry refuses the export (D5 (a)): deliver first.
//!
//! # The re-fold digest
//!
//! [`write_digest`] writes the other half of the crossing's check (the
//! plan's section 5.3.2): each build folds every stream of its own store
//! (the runtime's to do: angzarr-embedded-host's `App::fold_digest`), and
//! writes a header, `{"header": {"format": "angzarr-fold-digest",
//! "schema_version": N}}`, then one line per stream, `{"cover": Cover,
//! "head": "h", "state": Any}` ([`record::DigestLine`]), in the same JSON
//! mapping, keys sorted. The two digests are not the same bytes across a
//! crossing (a version 1 cover says `domain`, the current one
//! `aggregate`): [`compare_digests`] steps the old one as its export is
//! stepped, decodes both through the descriptors, and compares them
//! stream by stream ([`DigestVerdict`]). A digest written before digests
//! had a header is read at its export's version. An aggregate that takes
//! no snapshot (a marked-up aggregate with no `snapshot = ..`) has no form
//! of its state to show: its lines hold its cover and head alone, so its
//! fold is not compared, and never counted as equal.
//!
//! # Import, check and upgrade
//!
//! [`check`] reads a file whole and lands nothing: its version told from
//! its header before any record is parsed, each record parsed by the
//! frozen code of its version ([`generations`]), stepped to
//! [`SCHEMA_VERSION`], held to its `end`, decoded through the descriptors,
//! and judged as a store judges an import. [`import`] checks, then lands
//! the rows into an empty store of this build's ledger at once
//! (angzarr-ports' `Import`). [`upgrade`] is the one write-back: an older
//! file written again at the current version; the host names both files.
//! What an older version holds with no counterpart now (dead letters of
//! kinds the spec dropped) is left out and named by its line
//! ([`generations::LeftOut`]), never a refusal.
//!
//! # Refused, nothing written
//!
//! An export refuses ([`ExportError`]) a store whose ledger is not the
//! build's migration set, a pending outbox, a stored row that does not
//! re-encode to its own bytes (prost drops a field it does not know: the
//! row would lose it), an `Any` whose type no descriptor names, and a
//! message holding a field its descriptor does not know, at any depth.
//! An `Any` whose bytes do not decode as its type is no refusal: it is
//! written raw.
//! Business payloads are expanded through the descriptors the app gives
//! ([`descriptor_pool`]), so the app's `FileDescriptorSet` is part of an
//! export (D3 (a)).

mod digest;
mod error;
mod export;
pub mod generations;
mod import;
mod raw;
pub mod record;

pub use digest::{compare_digests, DigestVerdict, DIGEST_FORMAT};
pub use error::{ExportError, ImportError, RowAt};
pub use export::{check_ledger, descriptor_pool, export, write_digest, Digested};
pub use import::{check, import, upgrade, ImportReport, Loaded, Upgraded};

/// The ports and their wire types, as this crate uses them.
pub use angzarr_ports;
/// The descriptor pool type [`descriptor_pool`] answers.
pub use prost_reflect::DescriptorPool;

/// What the file is: a header's `format`.
pub const FORMAT: &str = "angzarr-store-jsonl";

/// The version of the records' JSON this build writes, and every older
/// one it reads is stepped to: a header's `schema_version`. Version 8:
/// version 3's records (the 2026-12-10 spec draft's messages, whose events
/// are identified by a `Sequence` and whose streams name their aggregate,
/// `Cover.aggregate`), the runtime's suspensions, each dead letter's id
/// and replays, the park marks, each reactor's state, what each
/// handler waits on, and the edition of the stream a suspension holds.
pub const SCHEMA_VERSION: tidemark::Version = 8;

/// This crate's en-US Fluent catalog, its name first (its ids under the
/// crate's package name: `coded_diagnostic::build`).
pub const EN_US: (&str, &str) = (
    env!("CARGO_PKG_NAME"),
    include_str!(concat!(env!("OUT_DIR"), "/en-US.ftl")),
);

/// This crate's catalogs by locale, under the same name.
pub const LOCALES: (&str, &[(&str, &str)]) = (
    env!("CARGO_PKG_NAME"),
    include!(concat!(env!("OUT_DIR"), "/locales.rs")),
);

/// One value of every error variant and every left-out reason, each
/// once, for the catalog parity test.
pub fn diagnostic_samples() -> Vec<Box<dyn coded_diagnostic::Diagnostic>> {
    let errors = (error::samples().into_iter())
        .map(|e| Box::new(e) as Box<dyn coded_diagnostic::Diagnostic>)
        .chain(
            (error::import_samples().into_iter())
                .map(|e| Box::new(e) as Box<dyn coded_diagnostic::Diagnostic>),
        );
    let left_out = [
        generations::Omission::RejectedFact,
        generations::Omission::ReactionFact,
        generations::Omission::EditionRemoval,
        generations::Omission::PresenceNotices,
    ]
    .into_iter()
    .map(|why| {
        Box::new(generations::LeftOut { line: 2, why }) as Box<dyn coded_diagnostic::Diagnostic>
    });
    errors.chain(left_out).collect()
}

#[cfg(test)]
#[path = "lib.test.rs"]
mod tests;
