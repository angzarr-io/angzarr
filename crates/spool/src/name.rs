//! The Maildir's file names: what a consumer orders and blocks by, read
//! without opening the file.
//!
//! ```text
//! <sequence>.<ordering key>.<attempt>.<not before>         in new/
//! <sequence>.<ordering key>.<attempt>.<not before>.<consumer>   in cur/
//! ```
//!
//! - `sequence`: the queue's counter at the put, 20 digits, zero-padded,
//!   so the names sort as the entries were put, whatever the clock did;
//! - `ordering key`: escaped (every byte outside `[A-Za-z0-9_-]` as `%XX`,
//!   upper-case hex), empty for none; at most [`ORDERING_KEY_MAX`] bytes
//!   escaped;
//! - `attempt`: how many times it was delivered before, in decimal;
//! - `not before`: nanoseconds since the Unix epoch before which it is not
//!   claimed (0: none), in decimal;
//! - `consumer`: the claimant's name, 32 lower-case hex digits.
//!
//! A name is read only if it is exactly as this module writes it: a name
//! that is not (another program's file) is no entry's.

use crate::QueueError;

/// The most bytes an escaped ordering key may take: a name then stays well
/// within the 255 bytes a filesystem takes.
pub const ORDERING_KEY_MAX: usize = 96;

/// The sequence's digits: a `u64`'s.
const SEQUENCE_DIGITS: usize = 20;

/// A consumer's name's digits: a UUID's, in hex.
const CONSUMER_DIGITS: usize = 32;

/// What an entry's name says.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Name {
    /// Its place in the queue.
    pub sequence: u64,
    /// Its ordering key, escaped: empty for none. Entries of one are one
    /// sequence.
    pub group: String,
    /// How many times it was delivered before.
    pub attempt: u32,
    /// Nanoseconds since the Unix epoch before which it is not claimed.
    pub not_before: u64,
}

impl Name {
    /// The name of an entry put as `sequence` in `group`, never delivered.
    pub fn new(sequence: u64, group: &str) -> Name {
        Name {
            sequence,
            group: group.to_string(),
            attempt: 0,
            not_before: 0,
        }
    }

    /// Its ordering key, unescaped: `None` for none.
    pub fn ordering_key(&self) -> Option<String> {
        let bytes = unescape(&self.group)?;
        String::from_utf8(bytes).ok().filter(|key| !key.is_empty())
    }

    /// It, as a file in `new/`.
    pub fn waiting(&self) -> String {
        format!(
            "{:0width$}.{}.{}.{}",
            self.sequence,
            self.group,
            self.attempt,
            self.not_before,
            width = SEQUENCE_DIGITS
        )
    }

    /// It, as a file in `cur/` claimed by `consumer`.
    pub fn claimed(&self, consumer: &str) -> String {
        format!("{}.{consumer}", self.waiting())
    }

    /// The name `raw` is in `new/`, if it is one.
    pub fn parse_waiting(raw: &str) -> Option<Name> {
        let fields: Vec<&str> = raw.split('.').collect();
        let [sequence, group, attempt, not_before] = fields[..] else {
            return None;
        };
        let name = Name {
            sequence: decimal(sequence)?,
            group: group.to_string(),
            attempt: decimal(attempt).and_then(|n| u32::try_from(n).ok())?,
            not_before: decimal(not_before)?,
        };
        (name
            .ordering_key()
            .map(|key| escape(&key))
            .unwrap_or_default()
            == name.group
            && name.waiting() == raw)
            .then_some(name)
    }

    /// The name `raw` is in `cur/`, and its claimant, if it is one.
    pub fn parse_claimed(raw: &str) -> Option<(Name, String)> {
        let (waiting, consumer) = raw.rsplit_once('.')?;
        let consumer_ok = consumer.len() == CONSUMER_DIGITS
            && (consumer.bytes()).all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
        let name = Name::parse_waiting(waiting).filter(|_| consumer_ok)?;
        Some((name, consumer.to_string()))
    }
}

/// The escaped field of `ordering_key`: empty for none. Refused: an empty
/// ordering key (give none), and one longer than [`ORDERING_KEY_MAX`]
/// escaped.
pub fn group_of(ordering_key: Option<&str>) -> Result<String, QueueError> {
    let Some(key) = ordering_key else {
        return Ok(String::new());
    };
    if key.is_empty() {
        return Err(QueueError::OrderingKeyEmpty);
    }
    let group = escape(key);
    if group.len() > ORDERING_KEY_MAX {
        return Err(QueueError::OrderingKeyTooLong {
            length: group.len() as u64,
            most: ORDERING_KEY_MAX as u64,
        });
    }
    Ok(group)
}

/// A non-negative decimal integer written as this module writes one: no
/// sign, no leading zero (but `0`, and the sequence's padding, which
/// [`Name::waiting`] checks by writing the name again).
fn decimal(field: &str) -> Option<u64> {
    if field.is_empty() || !field.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    field.parse().ok()
}

/// Whether `byte` stands for itself in an escaped field.
fn plain(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_'
}

/// `text`, every byte but a plain one as `%XX`.
fn escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        if plain(byte) {
            out.push(char::from(byte));
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

/// The bytes an escaped `field` stands for; none if it is not one.
fn unescape(field: &str) -> Option<Vec<u8>> {
    let bytes = field.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        let byte = bytes[at];
        if byte == b'%' {
            let hex = field.get(at + 1..at + 3)?;
            out.push(u8::from_str_radix(hex, 16).ok()?);
            at += 3;
        } else if plain(byte) {
            out.push(byte);
            at += 1;
        } else {
            return None;
        }
    }
    Some(out)
}

#[cfg(test)]
#[path = "name.test.rs"]
mod tests;
