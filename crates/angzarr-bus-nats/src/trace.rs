//! The trace beside a message, in its headers.

use angzarr_ports::trace::TraceContext;
use async_nats::{HeaderMap, HeaderValue};

/// The headers that say `place`; none where there is none.
pub(crate) fn headers(place: Option<&TraceContext>) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for (name, value) in place.into_iter().flat_map(TraceContext::headers) {
        if let Ok(value) = value.parse::<HeaderValue>() {
            headers.insert(name, value);
        }
    }
    headers
}

/// The place that `message`'s headers say.
pub(crate) fn of(message: &async_nats::Message) -> Option<TraceContext> {
    let headers = message.headers.as_ref()?;
    TraceContext::of_headers(|name| headers.get(name).map(HeaderValue::as_str))
}
