//! A store carried across a proto generation: every row a store keeps,
//! written as JSONL in proto3's JSON mapping, so a build whose protos are
//! renumbered can read it back by name (decision 14.130, ruling A17). A
//! file of any version but this build's is refused.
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
//! | `header` | `{"header": {"format": "angzarr-store-jsonl", "schema_version": 15, "store": "<backend>", "ledger": [1, ...]}}` | file, first line |
//! | `page` | `{"page": {"cover": Cover, "page": EventPage}}` | a stream's own page |
//! | `snapshot` | `{"snapshot": {"cover": Cover, "snapshot": Snapshot}}` | stream with a snapshot |
//! | `position` | `{"position": {"cover": Cover, "handler": "...", "next": "N"}}` | position above 0 |
//! | `deadLetter` | `{"deadLetter": {"cover": Cover, "id": "N", "handler": "...", "handlerKind": ComponentKind, "event": EventPage, "failures": n, "first": Failure, "latest": Failure, "counts": b, "passes": b, "behind": b}}`, a `Failure` being `{"at": Timestamp, "why": {"reasons": DiagnosticList} or {"transport": Any}}` | dead letter |
//! | `outbox` | `{"outbox": {"cover": Cover, "hearer": "...", "sequence": "N"}}` | event that a hearer has yet to have |
//! | `feed` | `{"feed": {"cover": Cover, "next": "N", "place": bytes}}`, `place` absent for a line that has none | line of an ingester |
//! | `fact` | `{"fact": {"cover": Cover, "fact": EventPage}}` | fact that an ingester has yet to send |
//! | `seenFact` | `{"seenFact": {"ingester": "...", "type": "...", "id": UUID, "at": Timestamp}}` | fact that an ingester knows, by its type and its id |
//! | `suspension` | `{"suspension": {"aggregate": "...", "root": UUID, "edition": "...", "component": "...", "since": Timestamp}}`, `root` absent for the whole aggregate, `edition` for main, and `aggregate` empty for the whole handler | suspension in place |
//! | `end` | `{"end": {"records": "N", "streams": [{"cover": Cover, "pages": "n", "head": "h", "snapshot": "s", "positions": "n", "deadLetters": "n"}]}}` | file, last line |
//!
//! - **The rows are in the store's [`Export`](angzarr_ports::Export) order**: one stream at a
//!   time, in `StreamRef`'s order (main before its editions), each its
//!   pages by sequence, its snapshot, its positions by handler, its dead letters by handler and id, its entries in the outbox by hearer and sequence, its row as an ingester's line and its facts by number; then what the ingesters know, by ingester, type and id, and the suspensions, in their order. The order
//!   across streams orders nothing.
//! - **A dead letter keeps its id** (decision 14.162): its `id` is the
//!   one its store gave it; a store landing the file keeps it and gives a dead letter kept
//!   later an id above it, and a file whose dead letters repeat an id is
//!   refused. One that counts towards suspending its handler goes on counting
//!   where it lands, and one whose failure can pass can pass there. One
//!   `behind` holds its handler up no more there than it did.
//! - **A payload that has no JSON is written raw** (the owner's
//!   ruling): an `Any` of a type the pool names whose bytes do not decode
//!   as it, that holds a value proto3's JSON has no form for (an instant
//!   before the year 0001, a duration past 10,000 years), or whose JSON would be
//!   read back as other bytes (a field written twice, a `Value` with no kind, a map
//!   not in the order of its keys), wherever it sits, is `{"@type": type_url, "@undecodable":
//!   base64}`, its type URL and its stored bytes in base64 (as proto3
//!   JSON writes `bytes`), never refusing the export nor dropping the
//!   row; an import lands it byte for byte. Raw bytes that are not base64
//!   refuse the import. What is raw is carried as it is: a build whose fields are
//!   renumbered reads it as its own bytes, not by name.
//! - **A suspension is the runtime's operational state** (decision
//!   14.165), never an event: carried so a store moved keeps what
//!   suspended its handlers. It is no stream's, so the `end` counts it
//!   among its `records` alone.
//! - **What an ingester knows** of the facts that came in is no stream's either, and is
//!   counted as a suspension is. It names a fact by its type and its id, 16 bytes.
//! - **No edition is known** (ruling 417): an export writes the name of a row
//!   that has one, and an import refuses its file.
//! - **`schema_version`** is the file's one version, [`SCHEMA_VERSION`]: an
//!   integer that grows with every change of the records' JSON. A file whose
//!   header says another, or none, is refused before any record is parsed.
//! - **`end`** holds the counts as the store reported them, so a
//!   truncated file is told from a whole one; `records` counts the lines
//!   between the header and it.
//! - **Not exported:** a store's own bookkeeping (its migration ledger's
//!   rows beyond their versions, the columns it copies out of a page).
//!
//! # The re-fold digest
//!
//! [`write_digest`] writes the other half of the crossing's check (the
//! plan's section 5.3.2): each build folds every stream of its own store
//! (the runtime's to do: angzarr-embedded-host's `App::fold_digest`), and
//! writes a header, `{"header": {"format": "angzarr-fold-digest",
//! "schema_version": N}}`, then one line per stream, `{"cover": Cover,
//! "head": "h", "state": Any}` ([`record::DigestLine`]), in the same JSON
//! mapping, keys sorted, whatever order the state's encoder gave a map. [`compare_digests`] decodes both through the
//! descriptors and compares them stream by stream ([`DigestVerdict`]); it
//! refuses a digest of another version. An aggregate that takes
//! no snapshot (a marked-up aggregate with no `snapshot = ..`) has no form
//! of its state to show: its lines hold its cover and head alone, so its
//! fold is not compared, and never counted as equal.
//!
//! # Import and check
//!
//! [`check`] reads a file whole and lands nothing: its version judged from
//! its header before any record is parsed, each record parsed, held to its
//! `end`, decoded through the descriptors, and judged as a store judges an
//! import. [`import`] checks, then lands the rows into an empty store of
//! this build's ledger at once (angzarr-ports' `Import`).
//!
//! # Refused, nothing written
//!
//! An export refuses ([`ExportError`]) a store whose ledger is not the
//! build's migration set, a stored row that does not
//! re-encode to its own bytes (prost drops a field it does not know: the
//! row would lose it), an `Any` whose type no descriptor names, and a
//! message holding a field its descriptor does not know, at any depth.
//! An `Any` whose bytes do not decode as its type, or that JSON does not give
//! back, is no refusal: it is written raw.
//! Business payloads are expanded through the descriptors the app gives
//! ([`descriptor_pool`]), so the app's `FileDescriptorSet` is part of an
//! export (D3 (a)).

mod digest;
mod error;
mod export;
mod import;
mod raw;
pub mod record;

pub use digest::{compare_digests, DigestVerdict, DIGEST_FORMAT};
pub use error::{ExportError, ImportError, RowAt};
pub use export::{check_ledger, descriptor_pool, export, write_digest, Digested};
pub use import::{check, import, Loaded};

/// The ports and their wire types, as this crate uses them.
pub use angzarr_ports;
/// The descriptor pool type [`descriptor_pool`] answers.
pub use prost_reflect::DescriptorPool;

/// What the file is: a header's `format`.
pub const FORMAT: &str = "angzarr-store-jsonl";

/// The version of the records' JSON this build writes and reads: a header's
/// `schema_version`.
pub const SCHEMA_VERSION: u32 = 15;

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

/// One value of every error variant, each once, for the catalog parity
/// test.
pub fn diagnostic_samples() -> Vec<Box<dyn coded_diagnostic::Diagnostic>> {
    (error::samples().into_iter())
        .map(|e| Box::new(e) as Box<dyn coded_diagnostic::Diagnostic>)
        .chain(
            (error::import_samples().into_iter())
                .map(|e| Box::new(e) as Box<dyn coded_diagnostic::Diagnostic>),
        )
        .collect()
}

#[cfg(test)]
#[path = "lib.test.rs"]
mod tests;
