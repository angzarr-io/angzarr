//! Why a queue call failed or refused, and why a stored entry could not be
//! read: a code and its args, each rendered from the crate's catalog. A
//! third party's text (the OS's, serde_json's, prost-reflect's) is the arg
//! `ext_err_txt`, verbatim.

use std::fmt;

use coded_diagnostic::{code, Arg, Diagnostic};
use file_lock::LockError;
use tidemark::MigrateError;

use crate::Swept;

/// Why a call on a queue failed or refused. A refused put writes nothing;
/// a failed claim or settle leaves the entry where it was. [`QueueError::Busy`]
/// is the one a host retries as it is: nothing was done.
#[derive(Clone, Debug, PartialEq)]
pub enum QueueError {
    /// The guarantee asked for is declared and not supported
    /// (`exactly-once`): refused, never another one given instead.
    Unsupported { guarantee: String },
    /// The queue at `queue` was created with the guarantee `stamped`; it
    /// is not opened with another (`asked`).
    GuaranteeMismatch {
        queue: String,
        stamped: String,
        asked: String,
    },
    /// The queue's metadata at `path` cannot be read: corrupt, or of a
    /// version this build does not read.
    Meta { path: String, cause: MigrateError },
    /// The queue's metadata at `path` is not JSON of its version's shape.
    MetaCorrupt { path: String, ext_err_txt: String },
    /// The queue's sequence file at `path` holds no sequence number.
    Sequence { path: String, found: String },
    /// An entry's key is empty: a receiver could not tell a resend by it.
    KeyEmpty,
    /// An ordering key is empty: an entry without one is given `None`.
    OrderingKeyEmpty,
    /// An ordering key whose escaped form is longer than a name holds
    /// ([`ORDERING_KEY_MAX`](crate::name::ORDERING_KEY_MAX)).
    OrderingKeyTooLong { length: u64, most: u64 },
    /// A body serde's JSON cannot write: serde_json's text.
    Unencodable { ext_err_txt: String },
    /// The descriptor pool lacks `google.protobuf.Any`, the form every
    /// `Any` body is written in.
    PoolLacksAny,
    /// An `Any` body (or an `Any` inside it) of a type the pool does not
    /// name.
    UnknownType { type_url: String },
    /// An `Any` body whose bytes do not decode as its type.
    Undecodable {
        type_url: String,
        ext_err_txt: String,
    },
    /// An `Any` body holding fields its descriptor does not know, in
    /// `message`, at any depth: proto3 JSON cannot name them.
    UnknownFields { type_url: String, message: String },
    /// An `Any` body proto3's JSON mapping cannot write.
    Unwritable {
        type_url: String,
        ext_err_txt: String,
    },
    /// A token names no entry this consumer holds claimed: settled
    /// already, or another consumer's.
    NotClaimed { token: String },
    /// The lock at `lock` (the queue's, or a consumer's) is held by
    /// another: tried once, never waited for, and nothing done. The host
    /// tries again on its own clock.
    Busy { lock: String },
    /// The queue's lock, or a consumer's, could not be taken.
    Lock { cause: LockError },
    /// One of the queue's directories could not be made.
    Dir { path: String, ext_err_txt: String },
    /// A directory could not be listed.
    List { path: String, ext_err_txt: String },
    /// A file could not be written, synced or moved into place.
    Write { path: String, ext_err_txt: String },
    /// An entry could not be moved: claimed, held, dead-lettered or set
    /// aside.
    Move {
        from: String,
        to: String,
        ext_err_txt: String,
    },
    /// A file could not be read.
    Read { path: String, ext_err_txt: String },
    /// A spent entry could not be removed.
    Remove { path: String, ext_err_txt: String },
}

impl fmt::Display for QueueError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for QueueError {}

impl Diagnostic for QueueError {
    fn code(&self) -> &str {
        match self {
            QueueError::Unsupported { .. } => code!("unsupported"),
            QueueError::GuaranteeMismatch { .. } => code!("guarantee-mismatch"),
            QueueError::Meta { .. } => code!("meta"),
            QueueError::MetaCorrupt { .. } => code!("meta-corrupt"),
            QueueError::Sequence { .. } => code!("sequence"),
            QueueError::KeyEmpty => code!("key-empty"),
            QueueError::OrderingKeyEmpty => code!("ordering-key-empty"),
            QueueError::OrderingKeyTooLong { .. } => code!("ordering-key-too-long"),
            QueueError::Unencodable { .. } => code!("unencodable"),
            QueueError::PoolLacksAny => code!("pool-lacks-any"),
            QueueError::UnknownType { .. } => code!("unknown-type"),
            QueueError::Undecodable { .. } => code!("undecodable"),
            QueueError::UnknownFields { .. } => code!("unknown-fields"),
            QueueError::Unwritable { .. } => code!("unwritable"),
            QueueError::NotClaimed { .. } => code!("not-claimed"),
            QueueError::Busy { .. } => code!("busy"),
            QueueError::Lock { .. } => code!("lock"),
            QueueError::Dir { .. } => code!("dir"),
            QueueError::List { .. } => code!("list"),
            QueueError::Write { .. } => code!("write"),
            QueueError::Move { .. } => code!("move"),
            QueueError::Read { .. } => code!("read"),
            QueueError::Remove { .. } => code!("remove"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        let text = |name, value: &String| (name, Arg::from(value.as_str()));
        match self {
            QueueError::Unsupported { guarantee } => vec![text("guarantee", guarantee)],
            QueueError::GuaranteeMismatch {
                queue,
                stamped,
                asked,
            } => vec![
                text("queue", queue),
                text("stamped", stamped),
                text("asked", asked),
            ],
            QueueError::Meta { path, cause } => {
                vec![text("path", path), ("cause", Arg::nested(cause))]
            }
            QueueError::Sequence { path, found } => vec![text("path", path), text("found", found)],
            QueueError::KeyEmpty | QueueError::OrderingKeyEmpty | QueueError::PoolLacksAny => {
                Vec::new()
            }
            QueueError::OrderingKeyTooLong { length, most } => {
                vec![("length", Arg::from(*length)), ("most", Arg::from(*most))]
            }
            QueueError::Unencodable { ext_err_txt } => vec![text("ext_err_txt", ext_err_txt)],
            QueueError::UnknownType { type_url } => vec![text("type_url", type_url)],
            QueueError::Undecodable {
                type_url,
                ext_err_txt,
            }
            | QueueError::Unwritable {
                type_url,
                ext_err_txt,
            } => vec![text("type_url", type_url), text("ext_err_txt", ext_err_txt)],
            QueueError::UnknownFields { type_url, message } => {
                vec![text("type_url", type_url), text("message", message)]
            }
            QueueError::NotClaimed { token } => vec![text("token", token)],
            QueueError::Busy { lock } => vec![text("lock", lock)],
            QueueError::Lock { cause } => vec![("cause", Arg::nested(cause))],
            QueueError::MetaCorrupt { path, ext_err_txt }
            | QueueError::Dir { path, ext_err_txt }
            | QueueError::List { path, ext_err_txt }
            | QueueError::Write { path, ext_err_txt }
            | QueueError::Read { path, ext_err_txt }
            | QueueError::Remove { path, ext_err_txt } => {
                vec![text("path", path), text("ext_err_txt", ext_err_txt)]
            }
            QueueError::Move {
                from,
                to,
                ext_err_txt,
            } => vec![
                text("from", from),
                text("to", to),
                text("ext_err_txt", ext_err_txt),
            ],
        }
    }
}

/// Why [`Maildir::sweep`](crate::Maildir::sweep) failed: `cause`, and
/// what it had removed before it (`swept`), gone though the sweep did not
/// finish. A sweep refused before it removed anything ([`QueueError::Busy`]
/// among them) carries an empty `swept`.
#[derive(Clone, Debug, PartialEq)]
pub struct SweepError {
    /// The files the sweep removed before it failed, names sorted.
    pub swept: Swept,
    /// Why it failed (boxed: the error stays small, as `result_large_err`
    /// holds it).
    pub cause: Box<QueueError>,
}

impl fmt::Display for SweepError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for SweepError {}

impl Diagnostic for SweepError {
    fn code(&self) -> &str {
        code!("sweep")
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        vec![
            ("tmp", Arg::from(self.swept.tmp.len())),
            ("consumers", Arg::from(self.swept.consumers.len())),
            ("cause", Arg::nested(&*self.cause)),
        ]
    }
}

/// Why a stored entry could not be read; it was moved aside (a Maildir's
/// `bad/`), never deleted: `file` is where it is now. The other entries
/// are delivered.
#[derive(Clone, Debug, PartialEq)]
pub enum Unreadable {
    /// The file's name is not an entry's.
    Name { file: String },
    /// The file is not one line ending in a newline.
    NotOneLine { file: String },
    /// The line is not JSON, or not the shape of its version: the parser's
    /// text.
    Corrupt { file: String, ext_err_txt: String },
    /// The line's version is not one this build reads: newer than it
    /// (both numbers named), none, or no integer.
    Version { file: String, cause: MigrateError },
    /// The body names a type the queue's codec does not know.
    UnknownType { file: String, type_url: String },
    /// The body does not decode through the queue's codec: its text.
    Undecodable { file: String, ext_err_txt: String },
}

impl Unreadable {
    /// Where it is now.
    pub fn file(&self) -> &str {
        match self {
            Unreadable::Name { file }
            | Unreadable::NotOneLine { file }
            | Unreadable::Corrupt { file, .. }
            | Unreadable::Version { file, .. }
            | Unreadable::UnknownType { file, .. }
            | Unreadable::Undecodable { file, .. } => file,
        }
    }
}

impl fmt::Display for Unreadable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for Unreadable {}

impl Diagnostic for Unreadable {
    fn code(&self) -> &str {
        match self {
            Unreadable::Name { .. } => code!("bad-name"),
            Unreadable::NotOneLine { .. } => code!("bad-not-one-line"),
            Unreadable::Corrupt { .. } => code!("bad-corrupt"),
            Unreadable::Version { .. } => code!("bad-version"),
            Unreadable::UnknownType { .. } => code!("bad-unknown-type"),
            Unreadable::Undecodable { .. } => code!("bad-undecodable"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        let file = ("file", Arg::from(self.file()));
        match self {
            Unreadable::Name { .. } | Unreadable::NotOneLine { .. } => vec![file],
            Unreadable::Corrupt { ext_err_txt, .. }
            | Unreadable::Undecodable { ext_err_txt, .. } => {
                vec![file, ("ext_err_txt", Arg::from(ext_err_txt.as_str()))]
            }
            Unreadable::Version { cause, .. } => vec![file, ("cause", Arg::nested(cause))],
            Unreadable::UnknownType { type_url, .. } => {
                vec![file, ("type_url", Arg::from(type_url.as_str()))]
            }
        }
    }
}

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

/// One value of every error variant, each once, for the catalog test (and
/// a host's catalog check).
pub fn diagnostic_samples() -> Vec<Box<dyn Diagnostic>> {
    let errors = queue_samples()
        .into_iter()
        .map(|e| Box::new(e) as Box<dyn Diagnostic>);
    let unreadable = unreadable_samples()
        .into_iter()
        .map(|e| Box::new(e) as Box<dyn Diagnostic>);
    let sweep = SweepError {
        swept: Swept {
            tmp: vec!["7.0123".to_string()],
            consumers: Vec::new(),
        },
        cause: Box::new(QueueError::Remove {
            path: "/home/u/.app/queue/consumers/c".to_string(),
            ext_err_txt: "Permission denied (os error 13)".to_string(),
        }),
    };
    let sweep = std::iter::once(Box::new(sweep) as Box<dyn Diagnostic>);
    errors.chain(unreadable).chain(sweep).collect()
}

fn url() -> String {
    "type.googleapis.com/app.v1.Noted".to_string()
}

fn file() -> String {
    "/home/u/.app/queue/bad/x".to_string()
}

/// One of every [`QueueError`].
fn queue_samples() -> Vec<QueueError> {
    let path = || "/home/u/.app/queue/new/x".to_string();
    let failed = || "Permission denied (os error 13)".to_string();
    vec![
        QueueError::Unsupported {
            guarantee: "exactly-once".to_string(),
        },
        QueueError::GuaranteeMismatch {
            queue: "/home/u/.app/queue".to_string(),
            stamped: "at-least-once".to_string(),
            asked: "at-most-once".to_string(),
        },
        QueueError::Meta {
            path: path(),
            cause: MigrateError::TooNew {
                found: 2,
                current: 1,
            },
        },
        QueueError::MetaCorrupt {
            path: path(),
            ext_err_txt: "expected value at line 1 column 1".to_string(),
        },
        QueueError::Sequence {
            path: path(),
            found: "x".to_string(),
        },
        QueueError::KeyEmpty,
        QueueError::OrderingKeyEmpty,
        QueueError::OrderingKeyTooLong {
            length: 120,
            most: 96,
        },
        QueueError::Unencodable {
            ext_err_txt: "key must be a string".to_string(),
        },
        QueueError::PoolLacksAny,
        QueueError::UnknownType { type_url: url() },
        QueueError::Undecodable {
            type_url: url(),
            ext_err_txt: "failed to decode Protobuf message: buffer underflow".to_string(),
        },
        QueueError::UnknownFields {
            type_url: url(),
            message: "app.v1.Noted".to_string(),
        },
        QueueError::Unwritable {
            type_url: url(),
            ext_err_txt: "timestamp out of range".to_string(),
        },
        QueueError::NotClaimed {
            token: "00000000000000000007..0.0".to_string(),
        },
        QueueError::Busy {
            lock: "/home/u/.app/queue/lock".to_string(),
        },
        QueueError::Lock {
            cause: LockError::NotRegular {
                path: "/home/u/.app/queue/lock".to_string(),
            },
        },
        QueueError::Dir {
            path: path(),
            ext_err_txt: failed(),
        },
        QueueError::List {
            path: path(),
            ext_err_txt: failed(),
        },
        QueueError::Write {
            path: path(),
            ext_err_txt: failed(),
        },
        QueueError::Move {
            from: path(),
            to: file(),
            ext_err_txt: failed(),
        },
        QueueError::Read {
            path: path(),
            ext_err_txt: failed(),
        },
        QueueError::Remove {
            path: path(),
            ext_err_txt: failed(),
        },
    ]
}

/// One of every [`Unreadable`].
fn unreadable_samples() -> Vec<Unreadable> {
    vec![
        Unreadable::Name { file: file() },
        Unreadable::NotOneLine { file: file() },
        Unreadable::Corrupt {
            file: file(),
            ext_err_txt: "expected value at line 1 column 1".to_string(),
        },
        Unreadable::Version {
            file: file(),
            cause: MigrateError::TooNew {
                found: 2,
                current: 1,
            },
        },
        Unreadable::UnknownType {
            file: file(),
            type_url: url(),
        },
        Unreadable::Undecodable {
            file: file(),
            ext_err_txt: "unrecognized field name 'note'".to_string(),
        },
    ]
}

#[cfg(test)]
#[path = "error.test.rs"]
mod tests;
