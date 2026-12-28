//! What a message says beside its body, in its headers: the stream and the sequence of
//! the event it carries, so that a copy whose body does not decode still says which
//! event it is of; and when it is to be brought. Text, as the broker's tools show it.

use angzarr_bus::event_hub::StreamKey;
use angzarr_proto::time::Timestamp;
use angzarr_proto::v1::{Cover, EventPage, Uuid};
use lapin::types::{AMQPValue, FieldTable, ShortString};
use lapin::BasicProperties;
use prost::Message as _;

const AGGREGATE: &str = "angzarr-aggregate";
/// None where the stream names none.
const EDITION: &str = "angzarr-edition";
/// The root's bytes, in lowercase hex.
const ROOT: &str = "angzarr-root";
const SEQUENCE: &str = "angzarr-sequence";

/// When a quorum queue is to bring the message, in milliseconds since 1970 ([delayed
/// messages](https://www.rabbitmq.com/docs/quorum-queues#delayed-messages)).
const DELIVERY_TIME: &str = "x-opt-delivery-time";

/// What a quorum queue counts of a message's deliveries and writes beside it. A message
/// that is put back is a new one, of which nothing is counted yet.
const COUNTS: [&str; 2] = ["x-delivery-count", "x-acquired-count"];

/// The message is on the disk before it is confirmed, and survives a restart in the
/// dead letter queue too.
const PERSISTENT: u8 = 2;

/// Beside the message of the event at `sequence` of `stream`.
pub(crate) fn of(stream: &Cover, sequence: u64) -> BasicProperties {
    let mut headers = FieldTable::default();
    let mut say = |name: &str, value: &str| {
        headers.insert(name.into(), AMQPValue::LongString(value.into()));
    };
    say(AGGREGATE, &stream.aggregate);
    if let Some(edition) = &stream.edition {
        say(EDITION, edition);
    }
    if let Some(root) = &stream.root {
        let hex: String = root.value.iter().map(|b| format!("{b:02x}")).collect();
        say(ROOT, &hex);
    }
    say(SEQUENCE, &sequence.to_string());
    BasicProperties::default()
        .with_headers(headers)
        .with_delivery_mode(PERSISTENT)
}

/// `properties` of a message that is not to be brought before `at`.
pub(crate) fn not_before(properties: &BasicProperties, at: Timestamp) -> BasicProperties {
    let headers = properties.headers().as_ref().map(FieldTable::inner);
    let mut headers = headers.cloned().unwrap_or_default();
    headers.retain(|name, _| !COUNTS.contains(&name.as_str()));
    // The broker counts in whole ones: the next, or it would come too soon.
    let at = at.as_millisecond().saturating_add(1);
    headers.insert(ShortString::from(DELIVERY_TIME), AMQPValue::LongLongInt(at));
    properties
        .clone()
        .with_headers(headers.into())
        .with_delivery_mode(PERSISTENT)
}

/// The stream and the event that a message carries; or, where that cannot be read,
/// which event it is a copy of, if it says so. An edition is no stream that anybody
/// knows (ruling 417).
pub(crate) fn read(
    properties: &BasicProperties,
    body: &prost::bytes::Bytes,
) -> Result<(StreamKey, EventPage), Option<(StreamKey, u64)>> {
    let (stream, sequence) = named(properties).ok_or(None)?;
    let page = EventPage::decode(body.clone()).ok();
    // Bytes that are no event's can decode as a page with nothing in it.
    let page = page.filter(|page| page.sequence.is_some() && page.body.is_some());
    match page.filter(|page| page.plain_sequence() == sequence) {
        Some(page) => Ok((stream, page)),
        None => Err(Some((stream, sequence))),
    }
}

/// The event that the headers name.
fn named(properties: &BasicProperties) -> Option<(StreamKey, u64)> {
    let headers = properties.headers().as_ref()?.inner();
    let text = |name: &str| match headers.get(name)? {
        AMQPValue::LongString(text) => std::str::from_utf8(text.as_bytes()).ok(),
        _ => None,
    };
    if headers.contains_key(EDITION) {
        return None;
    }
    let stream = Cover {
        aggregate: text(AGGREGATE)?.to_string(),
        root: Some(Uuid {
            value: unhex(text(ROOT)?)?.into(),
        }),
        edition: None,
    };
    let stream = StreamKey::try_from(&stream).ok()?;
    Some((stream, text(SEQUENCE)?.parse().ok()?))
}

fn unhex(hex: &str) -> Option<Vec<u8>> {
    if !hex.len().is_multiple_of(2) {
        return None;
    }
    let pairs = (0..hex.len()).step_by(2);
    pairs
        .map(|at| u8::from_str_radix(hex.get(at..at + 2)?, 16).ok())
        .collect()
}

#[cfg(test)]
#[path = "message.test.rs"]
mod tests;
