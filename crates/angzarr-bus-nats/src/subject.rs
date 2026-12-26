//! A stream's JetStream subject: `<prefix>.<aggregate>.<edition>.<root>`, one
//! subject per stream, so an aggregate's subjects are `<prefix>.<aggregate>.>` and JetStream
//! keeps a stream's messages in its order.
//!
//! On the command bus the call's name follows, `<prefix>.<aggregate>.<edition>.<root>.<call>`,
//! under a prefix of its own (`commands.rs`).
//!
//! Each token is reversible, so a delivery names its stream from its subject
//! alone:
//!
//! - a present value is `~` then its text, `A-Z`, `a-z`, `0-9` and `-` as
//!   they are and every other byte of its UTF-8 as `_` and two lowercase hex
//!   digits (a subject token may not hold `.`, `*`, `>` or whitespace);
//! - an absent edition or root is `_`, which no present value encodes to;
//! - a root is `~` then its bytes in lowercase hex.

use angzarr_proto::v1::{Cover, Uuid};

use crate::error::CallError;

/// `stream`'s subject under `prefix`.
pub(crate) fn of(prefix: &str, stream: &Cover) -> String {
    let edition = stream.edition.as_deref().map_or(ABSENT.to_string(), text);
    let root = stream.root.as_ref().map_or(ABSENT.to_string(), |root| {
        let hex: String = root
            .value
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        format!("{PRESENT}{hex}")
    });
    format!("{prefix}.{}.{edition}.{root}", text(&stream.aggregate))
}

/// Every subject of `aggregate`'s streams under `prefix`.
pub(crate) fn of_aggregate(prefix: &str, aggregate: &str) -> String {
    format!("{prefix}.{}.>", text(aggregate))
}

/// The subject of the call whose gRPC path is `path`, for `stream`, on the
/// command bus under `prefix`.
pub(crate) fn of_call(prefix: &str, stream: &Cover, path: &str) -> String {
    format!("{}.{}", of(prefix, stream), call(path))
}

/// The subject on which the commands and facts of `stream` are asked under `prefix`
/// (`angzarr-commands`, unless [`CommandReceiver::prefix`] and
/// [`CommandSender::prefix`] say another): `*` stands for the call, so it covers all
/// four. It is what [`CommandReceiver::stream`] listens on, and what a host writes
/// into its server's permissions.
///
/// These let the program `runner` receive the messages of one stream, and `daemon`
/// send them, and no more. Each has an inbox prefix of its own
/// (`ConnectOptions::custom_inbox_prefix`): the sender hears its answers there, so
/// the receiver may publish on the sender's, and on its own, where a stop hears that
/// nothing more can come.
///
/// ```
/// use angzarr_bus_nats::command_subject;
/// use angzarr_embedded::v1::{Cover, Uuid};
///
/// let run = Cover {
///     aggregate: "run".to_string(),
///     root: Some(Uuid::from_bytes([7; 16])),
///     edition: None,
/// };
/// let subject = command_subject("angzarr-commands", &run);
/// assert_eq!(subject, "angzarr-commands.~run._.~07070707070707070707070707070707.*");
/// let configuration = format!(
///     r#"authorization {{ users: [
///       {{ user: runner, password: $RUNNER, permissions: {{
///         subscribe: ["{subject} angzarr", "_INBOX_runner.>"]
///         publish: ["_INBOX_daemon.>", "_INBOX_runner.>"] }} }}
///       {{ user: daemon, password: $DAEMON, permissions: {{
///         publish: ["{subject}"]
///         subscribe: ["_INBOX_daemon.>"] }} }}
///     ] }}"#
/// );
/// # assert!(configuration.contains("_INBOX_daemon"));
/// ```
///
/// `angzarr` after the subject is the queue that receivers listen in. A receiver
/// whose senders' inboxes are not known has `allow_responses` in place of them; what
/// that opens, and the permissions for a whole aggregate, [the crate's docs
/// say](crate#the-command-bus).
///
/// [`CommandReceiver::prefix`]: crate::CommandReceiver::prefix
/// [`CommandReceiver::stream`]: crate::CommandReceiver::stream
/// [`CommandSender::prefix`]: crate::CommandSender::prefix
pub fn command_subject(prefix: &str, stream: &Cover) -> String {
    format!("{}.*", of(prefix, stream))
}

/// Whether `subject` is one of those under `prefix`.
pub(crate) fn is_under(prefix: &str, subject: &str) -> bool {
    let rest = subject.strip_prefix(prefix);
    rest.is_some_and(|rest| rest.starts_with('.'))
}

/// The name in its service of the call whose gRPC path is `path`.
pub(crate) fn call(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

/// The longest subject of the command bus, in bytes. A nats-server closes the
/// connection of a client whose protocol line is longer than its
/// `max_control_line`, 4096 unless its host sets it (NATS's documentation of the
/// server's configuration, "Limits"), and does not tell its clients how long
/// that is. 256 of them are kept for what is on a question's line beside its
/// subject: the reply subject, which is the connection's inbox prefix and two
/// ids of the client's, and the two sizes.
pub(crate) const LONGEST: usize = 4096 - 256;

/// `subject`, unless the server would not take it.
pub(crate) fn taken(subject: String) -> Result<String, CallError> {
    match subject.len() <= LONGEST {
        true => Ok(subject),
        false => Err(CallError::SubjectTooLong {
            size: subject.len(),
            limit: LONGEST,
        }),
    }
}

/// The stream `subject` names under `prefix`; `None` for a subject this
/// adapter does not write.
pub(crate) fn stream(prefix: &str, subject: &str) -> Option<Cover> {
    let rest = subject.strip_prefix(prefix)?.strip_prefix('.')?;
    let mut tokens = rest.split('.');
    let (aggregate, edition, root) = (tokens.next()?, tokens.next()?, tokens.next()?);
    if tokens.next().is_some() {
        return None;
    }
    let aggregate = untext(aggregate)??;
    let edition = untext(edition)?;
    let root = match root {
        ABSENT => None,
        _ => Some(Uuid {
            value: unhex(root.strip_prefix(PRESENT)?)?.into(),
        }),
    };
    Some(Cover {
        aggregate,
        root,
        edition,
    })
}

/// The id of the message that carries the event at `sequence` of the stream
/// `subject` is of (`Nats-Msg-Id`): the same however often it is published.
pub(crate) fn message_id(subject: &str, sequence: u64) -> String {
    format!("{subject}:{sequence}")
}

/// The sequence `id` names on the stream `subject` is of; `None` for an id
/// that is not [`message_id`]'s.
pub(crate) fn sequence(subject: &str, id: &str) -> Option<u64> {
    let sequence = id.strip_prefix(subject)?.strip_prefix(':')?;
    sequence.parse().ok()
}

const ABSENT: &str = "_";
const PRESENT: &str = "~";

/// A present value's token.
fn text(value: &str) -> String {
    let mut token = String::from(PRESENT);
    for byte in value.bytes() {
        match byte.is_ascii_alphanumeric() || byte == b'-' {
            true => token.push(char::from(byte)),
            false => token.push_str(&format!("_{byte:02x}")),
        }
    }
    token
}

/// A token's value: `Some(None)` for absent, `None` for no token of ours.
fn untext(token: &str) -> Option<Option<String>> {
    if token == ABSENT {
        return Some(None);
    }
    let body = token.strip_prefix(PRESENT)?.as_bytes();
    let mut bytes = Vec::with_capacity(body.len());
    let mut at = 0;
    while at < body.len() {
        match body[at] {
            b'_' => {
                let pair = std::str::from_utf8(body.get(at + 1..at + 3)?).ok()?;
                bytes.push(u8::from_str_radix(pair, 16).ok()?);
                at += 3;
            }
            byte => {
                bytes.push(byte);
                at += 1;
            }
        }
    }
    String::from_utf8(bytes).ok().map(Some)
}

/// Lowercase hex as bytes.
fn unhex(hex: &str) -> Option<Vec<u8>> {
    if !hex.len().is_multiple_of(2) {
        return None;
    }
    (0..hex.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(hex.get(at..at + 2)?, 16).ok())
        .collect()
}

#[cfg(test)]
#[path = "subject.test.rs"]
mod tests;
