//! Why an export or an import refuses: a code and its args (angzarr
//! decision 14.37), each rendered from the crate's catalog.

use std::fmt;

use angzarr_ports::angzarr_proto::v1::AngzarrReason;
use angzarr_ports::StoreError;
use coded_diagnostic::{code, Arg, Diagnostic};

/// Which stored row a refusal is about: its kind, its stream and where on
/// the stream (a page's sequence, a position's handler, a dead letter's
/// place), each as data.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowAt {
    /// `page`, `snapshot`, `position` or `dead-letter`.
    pub kind: &'static str,
    /// The stream: `aggregate:edition:root`, the edition empty for main.
    pub stream: String,
    /// Where on the stream: a page's sequence, a position's or a dead letter's
    /// handler; empty for a snapshot.
    pub place: String,
}

/// Why an export refuses. Nothing is written when it does.
#[derive(Clone, Debug, PartialEq)]
pub enum ExportError {
    /// The store answered an error.
    Store(StoreError),
    /// The store's ledger is not exactly the build's migration set: a
    /// store older or newer than the build is not this build's shape.
    LedgerNotTheBuilds { applied: String, build: String },
    /// A stored row that does not decode as its message: the decoder's
    /// text.
    Undecodable {
        row: RowAt,
        message: String,
        ext_err_txt: String,
    },
    /// A stored row that decodes, but re-encodes to other bytes: it holds
    /// a field this build does not know, or a non-canonical encoding.
    ReencodingDiffers { row: RowAt, message: String },
    /// An `Any` whose type the descriptors cannot resolve.
    UnresolvedType { row: RowAt, type_url: String },
    /// A message holding fields its descriptor does not know, at `path`
    /// (field names from the row's message down, `.`-separated).
    UnknownFields {
        row: RowAt,
        message: String,
        path: String,
    },
    /// A message proto3's JSON mapping could not write: the writer's text.
    Unwritable {
        row: RowAt,
        message: String,
        ext_err_txt: String,
    },
    /// The descriptors lack a message the format writes.
    MissingDescriptor { message: String },
    /// A descriptor set that does not decode, or does not join the pool
    /// (its index among those given; 0 is angzarr's own): the decoder's
    /// text.
    DescriptorSet { index: u64, ext_err_txt: String },
    /// The file could not be written: the I/O error's kind and text (a
    /// record that cannot be serialised: the serialiser's).
    Write { kind: String, ext_err_txt: String },
}

impl fmt::Display for ExportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for ExportError {}

impl From<StoreError> for ExportError {
    fn from(e: StoreError) -> ExportError {
        ExportError::Store(e)
    }
}

/// A row's args, under the names every row-error uses.
fn row_args(row: &RowAt) -> [(&'static str, Arg); 3] {
    [
        ("kind", Arg::from(row.kind)),
        ("stream", Arg::from(row.stream.as_str())),
        ("place", Arg::from(row.place.as_str())),
    ]
}

impl Diagnostic for ExportError {
    fn code(&self) -> &str {
        match self {
            ExportError::Store(_) => code!("store"),
            ExportError::LedgerNotTheBuilds { .. } => code!("ledger-not-the-builds"),
            ExportError::Undecodable { .. } => code!("undecodable"),
            ExportError::ReencodingDiffers { .. } => code!("reencoding-differs"),
            ExportError::UnresolvedType { .. } => code!("unresolved-type"),
            ExportError::UnknownFields { .. } => code!("unknown-fields"),
            ExportError::Unwritable { .. } => code!("unwritable"),
            ExportError::MissingDescriptor { .. } => code!("missing-descriptor"),
            ExportError::DescriptorSet { .. } => code!("descriptor-set"),
            ExportError::Write { .. } => code!("write"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match self {
            ExportError::Store(e) => vec![("cause", Arg::nested(e))],
            ExportError::LedgerNotTheBuilds { applied, build } => vec![
                ("applied", Arg::from(applied.as_str())),
                ("build", Arg::from(build.as_str())),
            ],
            ExportError::ReencodingDiffers { row, message } => {
                let mut args = Vec::from(row_args(row));
                args.push(("message", Arg::from(message.as_str())));
                args
            }
            ExportError::Undecodable {
                row,
                message,
                ext_err_txt,
            }
            | ExportError::Unwritable {
                row,
                message,
                ext_err_txt,
            } => {
                let mut args = Vec::from(row_args(row));
                args.push(("message", Arg::from(message.as_str())));
                args.push(("ext_err_txt", Arg::from(ext_err_txt.as_str())));
                args
            }
            ExportError::UnresolvedType { row, type_url } => {
                let mut args = Vec::from(row_args(row));
                args.push(("type_url", Arg::from(type_url.as_str())));
                args
            }
            ExportError::UnknownFields { row, message, path } => {
                let mut args = Vec::from(row_args(row));
                args.push(("message", Arg::from(message.as_str())));
                args.push(("path", Arg::from(path.as_str())));
                args
            }
            ExportError::MissingDescriptor { message } => {
                vec![("message", Arg::from(message.as_str()))]
            }
            ExportError::DescriptorSet { index, ext_err_txt } => vec![
                ("index", Arg::from(*index)),
                ("ext_err_txt", Arg::from(ext_err_txt.as_str())),
            ],
            ExportError::Write { kind, ext_err_txt } => vec![
                ("kind", Arg::from(kind.as_str())),
                ("ext_err_txt", Arg::from(ext_err_txt.as_str())),
            ],
        }
    }
}

/// One value of every variant, each once, for the catalog parity test.
pub(crate) fn samples() -> Vec<ExportError> {
    let row = RowAt {
        kind: "page",
        stream: "tasks::00000000-0000-0000-0000-000000000000".to_string(),
        place: "3".to_string(),
    };
    vec![
        ExportError::Store(StoreError::DeleteNotEnabled),
        ExportError::LedgerNotTheBuilds {
            applied: "1,2".to_string(),
            build: "1,2,3".to_string(),
        },
        ExportError::Undecodable {
            row: row.clone(),
            message: "io.angzarr.v1.EventPage".to_string(),
            ext_err_txt: "failed to decode Protobuf message: invalid wire type".to_string(),
        },
        ExportError::ReencodingDiffers {
            row: row.clone(),
            message: "io.angzarr.v1.EventPage".to_string(),
        },
        ExportError::UnresolvedType {
            row: row.clone(),
            type_url: "/nowhere.v1.Unknown".to_string(),
        },
        ExportError::UnknownFields {
            row: row.clone(),
            message: "io.angzarr.v1.FactOrigin".to_string(),
            path: "payload".to_string(),
        },
        ExportError::Unwritable {
            row,
            message: "io.angzarr.v1.EventPage".to_string(),
            ext_err_txt: "map key must be a string".to_string(),
        },
        ExportError::MissingDescriptor {
            message: "io.angzarr.v1.Cover".to_string(),
        },
        ExportError::DescriptorSet {
            index: 1,
            ext_err_txt: "failed to decode Protobuf message: buffer underflow".to_string(),
        },
        ExportError::Write {
            kind: "BrokenPipe".to_string(),
            ext_err_txt: "Broken pipe (os error 32)".to_string(),
        },
    ]
}

/// Why an import or a check refuses. Nothing lands when one does. A line is
/// the file's, from 1 (the header). A file that is not whole, or in a format
/// this build does not read, and a store that is not empty are the
/// specification's `ANGZARR_REASON_IMPORT_REFUSED`, naming the check.
#[derive(Clone, Debug, PartialEq)]
pub enum ImportError {
    /// The input could not be read: the I/O error's kind and text.
    Read { kind: String, ext_err_txt: String },
    /// The first line is no header of this format.
    NotAnExport { line: u64 },
    /// The file's version, as its header writes it (`null` with none), is not
    /// `current`, the one this build reads: told before any record is parsed.
    OtherVersion { found: String, current: u32 },
    /// A line that is no JSON, or no record: the parser's
    /// text.
    Unparsable { line: u64, ext_err_txt: String },
    /// An `Any` whose type the descriptors cannot resolve.
    UnresolvedType { line: u64, type_url: String },
    /// A row that names an edition, which nobody knows: a trial must not land
    /// as the real history (ruling 417).
    UnknownEdition { line: u64, edition: String },
    /// A message the descriptors cannot decode as the build's type: a
    /// field it does not know, a value of the wrong kind.
    Undecodable {
        line: u64,
        message: String,
        ext_err_txt: String,
    },
    /// The file does not end with the `end` record counting its records:
    /// `expected` by its end (0 without one), `found` read.
    Truncated { expected: u64, found: u64 },
    /// A stream's records are not what the end counts of it (its cover,
    /// as JSON).
    CountsDiffer { stream: String },
    /// The target's ledger is not this build's migration set: an import
    /// lands only into a store this build made.
    LedgerNotTheBuilds { applied: String, build: String },
    /// The store refused, or the rows are not a store's shape.
    Store(StoreError),
    /// The descriptors lack a message the format holds.
    MissingDescriptor { message: String },
}

impl fmt::Display for ImportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for ImportError {}

impl From<StoreError> for ImportError {
    fn from(e: StoreError) -> ImportError {
        ImportError::Store(e)
    }
}

impl Diagnostic for ImportError {
    fn code(&self) -> &str {
        match self {
            ImportError::Read { .. } => code!("import-read"),
            ImportError::NotAnExport { .. }
            | ImportError::OtherVersion { .. }
            | ImportError::Truncated { .. }
            | ImportError::Store(StoreError::ImportTargetNotEmpty) => {
                AngzarrReason::ImportRefused.as_str_name()
            }
            ImportError::Unparsable { .. } => code!("import-unparsable"),
            ImportError::UnresolvedType { .. } => code!("import-unresolved-type"),
            ImportError::UnknownEdition { .. } => code!("import-unknown-edition"),
            ImportError::Undecodable { .. } => code!("import-undecodable"),
            ImportError::CountsDiffer { .. } => code!("import-counts-differ"),
            ImportError::LedgerNotTheBuilds { .. } => code!("import-ledger-not-the-builds"),
            ImportError::Store(_) => code!("import-store"),
            ImportError::MissingDescriptor { .. } => code!("import-missing-descriptor"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match self {
            ImportError::Read { kind, ext_err_txt } => vec![
                ("kind", Arg::from(kind.as_str())),
                ("ext_err_txt", Arg::from(ext_err_txt.as_str())),
            ],
            ImportError::NotAnExport { .. } | ImportError::OtherVersion { .. } => {
                vec![("check", Arg::from("export-format-unknown"))]
            }
            ImportError::Truncated { .. } => vec![("check", Arg::from("export-incomplete"))],
            ImportError::Store(e @ StoreError::ImportTargetNotEmpty) => Diagnostic::args(e),
            ImportError::Unparsable { line, ext_err_txt } => vec![
                ("line", Arg::from(*line)),
                ("ext_err_txt", Arg::from(ext_err_txt.as_str())),
            ],
            ImportError::UnresolvedType { line, type_url } => vec![
                ("line", Arg::from(*line)),
                ("type_url", Arg::from(type_url.as_str())),
            ],
            ImportError::UnknownEdition { line, edition } => vec![
                ("line", Arg::from(*line)),
                ("edition", Arg::from(edition.as_str())),
            ],
            ImportError::Undecodable {
                line,
                message,
                ext_err_txt,
            } => vec![
                ("line", Arg::from(*line)),
                ("message", Arg::from(message.as_str())),
                ("ext_err_txt", Arg::from(ext_err_txt.as_str())),
            ],
            ImportError::CountsDiffer { stream } => vec![("stream", Arg::from(stream.as_str()))],
            ImportError::LedgerNotTheBuilds { applied, build } => vec![
                ("applied", Arg::from(applied.as_str())),
                ("build", Arg::from(build.as_str())),
            ],
            ImportError::Store(e) => vec![("cause", Arg::nested(e))],
            ImportError::MissingDescriptor { message } => {
                vec![("message", Arg::from(message.as_str()))]
            }
        }
    }
}

/// One value of every import variant, each once, for the catalog parity
/// test.
pub(crate) fn import_samples() -> Vec<ImportError> {
    vec![
        ImportError::Read {
            kind: "UnexpectedEof".to_string(),
            ext_err_txt: "failed to fill whole buffer".to_string(),
        },
        ImportError::NotAnExport { line: 1 },
        ImportError::OtherVersion {
            found: "7".to_string(),
            current: 8,
        },
        ImportError::Unparsable {
            line: 2,
            ext_err_txt: "unknown field `domian`".to_string(),
        },
        ImportError::UnknownEdition {
            line: 2,
            edition: "what-if".to_string(),
        },
        ImportError::UnresolvedType {
            line: 2,
            type_url: "/nowhere.v1.Unknown".to_string(),
        },
        ImportError::Undecodable {
            line: 2,
            message: "io.angzarr.v1.EventPage".to_string(),
            ext_err_txt: "unknown field".to_string(),
        },
        ImportError::Truncated {
            expected: 4,
            found: 3,
        },
        ImportError::CountsDiffer {
            stream: "{\"aggregate\":\"tasks\"}".to_string(),
        },
        ImportError::LedgerNotTheBuilds {
            applied: "1".to_string(),
            build: "1,2".to_string(),
        },
        ImportError::Store(StoreError::DeleteNotEnabled),
        ImportError::Store(StoreError::ImportTargetNotEmpty),
        ImportError::MissingDescriptor {
            message: "io.angzarr.v1.Cover".to_string(),
        },
    ]
}
