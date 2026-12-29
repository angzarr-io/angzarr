//! What a message says beside its body, in its headers: the stream and the sequence of
//! the event it carries, so that a copy whose body does not decode still says which
//! event it is of; the format of the event's content; and the trace that it belongs to. Text, as the broker's tools show it.

use angzarr_bus::event_hub::StreamKey;
use angzarr_bus::format;
use angzarr_ports::trace::TraceContext;
use angzarr_proto::v1::{Cover, EventPage, Uuid};
use lapin::types::{AMQPValue, FieldTable};
use lapin::BasicProperties;
use prost::Message as _;

const AGGREGATE: &str = "angzarr-aggregate";
/// None where the stream names none.
const EDITION: &str = "angzarr-edition";
/// The root's bytes, in lowercase hex.
const ROOT: &str = "angzarr-root";
const SEQUENCE: &str = "angzarr-sequence";

/// The message is on the disk before it is confirmed, and survives a restart in the
/// dead letter queue too.
const PERSISTENT: u8 = 2;

/// Beside the message of `page`, an event of `stream`, which stands at `place` in a
/// trace, if in any.
pub(crate) fn of(
    stream: &Cover,
    page: &EventPage,
    place: Option<&TraceContext>,
) -> BasicProperties {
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
    say(SEQUENCE, &page.plain_sequence().to_string());
    say(format::HEADER, format::of(page));
    for (name, value) in place.into_iter().flat_map(TraceContext::headers) {
        say(name, value);
    }
    BasicProperties::default()
        .with_headers(headers)
        .with_delivery_mode(PERSISTENT)
}

/// The stream and the event that a message carries; or, where that cannot be read,
/// which event it is a copy of, if it says so. An edition is no stream that anybody
/// knows (ruling 417). One whose headers name another format than its event is damaged. One that
/// is announced ([`EventPage::announced`]) is read as that.
pub(crate) fn read(
    properties: &BasicProperties,
    body: &prost::bytes::Bytes,
) -> Result<(StreamKey, EventPage), Option<(StreamKey, u64)>> {
    let (stream, sequence) = named(properties).ok_or(None)?;
    let page = EventPage::decode(body.clone()).ok();
    // Bytes that are no event's can decode as a page with nothing in it.
    let page = page.filter(|page| page.sequence.is_some());
    let page = page.filter(|page| page.body.is_some() || *page == page.announced());
    let page = page.filter(|page| names_format(properties, page));
    match page.filter(|page| page.plain_sequence() == sequence) {
        Some(page) => Ok((stream, page)),
        None => Err(Some((stream, sequence))),
    }
}

/// Whether the headers name the format that `page` does; a name that is no text is none that
/// could.
fn names_format(properties: &BasicProperties, page: &EventPage) -> bool {
    let headers = properties.headers().as_ref();
    let is_there = headers.is_some_and(|headers| headers.inner().contains_key(format::HEADER));
    let said = header(properties, format::HEADER);
    is_there == said.is_some() && format::is_said(page, said)
}

/// The event that the headers name.
fn named(properties: &BasicProperties) -> Option<(StreamKey, u64)> {
    let text = |name| header(properties, name);
    let headers = properties.headers().as_ref()?.inner();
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

/// The place in a trace that the headers name ([W3C Trace Context], as over HTTP).
///
/// [W3C Trace Context]: https://github.com/angzarr-io/angzarr/blob/main/docs/prior-art.md#trace-context
pub(crate) fn trace_of(properties: &BasicProperties) -> Option<TraceContext> {
    TraceContext::of_headers(|name| header(properties, name))
}

fn header<'p>(properties: &'p BasicProperties, name: &str) -> Option<&'p str> {
    match properties.headers().as_ref()?.inner().get(name)? {
        AMQPValue::LongString(text) => std::str::from_utf8(text.as_bytes()).ok(),
        _ => None,
    }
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
