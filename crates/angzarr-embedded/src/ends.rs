//! A stream's end: the last event that it takes. Its events stay, its handlers
//! are handed the end as any event, and every new message to it is refused
//! ([`not_ended`]). It is not reopened.
//!
//! - **A person's** ([`Kernel::end_stream`]), as `StreamAdminService` asks for
//!   one, at the stream's head.
//! - **The aggregate's own**, the last event of its answer ([`page`] is how it
//!   is recorded): in the one write with the others of that answer.
//!
//! No snapshot covers an end: the write that records one carries none. So
//! whoever reads a stream from a snapshot on is handed its end.

use angzarr_proto::unreachable::Logic;
use angzarr_proto::v1::{event_page, meta_event, MetaEvent, StreamEnded};
use angzarr_proto_transport_distributed::v1::{
    end_stream_response::Outcome, EndStreamRequest, EndStreamResponse, Ended as StreamIsEnded,
};

use super::deletes::{asked_by, last_of, named_in, recorded_after};
use super::*;
use crate::coordinator::{deleted, unknown_aggregate};
use crate::event_handler::coded;
use crate::sync;
use crate::DiagnosticToWire as _;
use crate::WireTime;
use angzarr_coordinator_base::Refusal as _;
use angzarr_ports::tombstone;
use angzarr_ports::trace::Untraced;
use angzarr_proto_transport_distributed::v1::NoSuchStream;
use angzarr_router::error::{Code, CodedError};
use coded_diagnostic::{code, Diagnostic};

impl Kernel {
    /// The one stream that `request` names ended
    /// (`StreamAdminService.EndStream`): now or before, the answer naming the
    /// event that ended it, or never there. An end recorded now names the
    /// request as its cause, and is recorded at the kernel's time. The handlers
    /// that the request names are waited for as [`Kernel::handle_sync`] waits,
    /// and each one's result is beside it. An operator's act, told in one line of
    /// the log (`crate::log::ACTS`).
    ///
    /// # Errors
    ///
    /// Nothing is recorded: a request that is wrong (INVALID_ARGUMENT, naming
    /// its field), a name of no handler of the aggregate's events, an aggregate
    /// that is not this process's, a deleted stream
    /// (`ANGZARR_REASON_STREAM_DELETED`), and the store's own failure: then it is
    /// asked again, and finds the end if it was recorded after all.
    pub async fn end_stream<S: Store>(
        &self,
        store: &S,
        request: &EndStreamRequest,
    ) -> Result<EndStreamResponse, CodedError> {
        let mut act = log::Act::asked(
            &**self.settings().traced_by(),
            log::END_STREAM,
            asked_for(request),
        );
        let answered = self.end_requested(store, request).instrument(act.step());
        let answered = answered.await;
        match &answered {
            Ok(outcome) => act.one(match outcome {
                Outcome::Ended(_) => "ended",
                Outcome::NoSuchStream(_) => "no_such_stream",
            }),
            Err(refused) => act.failed(&refused.key),
        }
        answered.map(|outcome| EndStreamResponse {
            outcome: Some(outcome),
        })
    }

    async fn end_requested<S: Store>(
        &self,
        store: &S,
        request: &EndStreamRequest,
    ) -> Result<Outcome, CodedError> {
        let correlation = request.correlation_id.as_ref();
        let asked = (
            request.stream.as_ref(),
            request.request_id.as_ref(),
            correlation,
        );
        let malformed = |field| {
            let malformed = MalformedEnd { field };
            CodedError::from_diagnostic(Code::InvalidArgument, &malformed.to_wire())
        };
        let (stream, id) = named_in(asked, malformed)?;
        if self.registry().handler(&stream.aggregate).is_none() {
            return Err(coded(&unknown_aggregate(&stream.aggregate)));
        }
        let waits = match request.handlers.is_empty() {
            true => None,
            false => {
                let names = sync::named(&request.handlers, &stream.aggregate, self.registry());
                // From before the write, as for a message ([`Kernel::handle_sync`]).
                let names = names.map_err(|error| coded(&error))?;
                let listening = Listening::to(&names, (stream, id));
                self.memory.listens(&listening);
                Some(listening)
            }
        };
        let cause = asked_by(id, correlation);
        let now = self.time().now();
        let mut port = self.port(store);
        let ended = self.ended(&mut port, stream, (cause, now)).await;
        let Some(end) = ended.map_err(|error| coded(&error))? else {
            return Ok(Outcome::NoSuchStream(NoSuchStream {}));
        };
        let at = EventRef {
            stream: Some(stream.clone()),
            sequence: end.sequence,
        };
        let results = match waits {
            None => Vec::new(),
            Some(listening) => {
                let mut waited = Waited::new(listening, self.sync_deadline(), self.time());
                let book = EventBook {
                    cover: Some(stream.clone()),
                    pages: vec![end],
                };
                let waits = Some(&mut waited);
                self.wait_for_handlers(store, Some(&book), waits).await;
                waited.finish()
            }
        };
        Ok(Outcome::Ended(StreamIsEnded {
            end: Some(at),
            results,
        }))
    }

    /// The event that ends `stream`: the one it has, or one recorded now that
    /// carries `cause`'s meta; none, where the stream has no event. One recorded
    /// meanwhile stays, and the end follows it: it is tried again on the new
    /// head, to the race re-run cap.
    ///
    /// # Errors
    ///
    /// Nothing is recorded: the stream was deleted, or the store failed.
    async fn ended<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        stream: &Cover,
        (cause, now): (EventMeta, Timestamp),
    ) -> Result<Option<EventPage>, KernelError> {
        let mut tries = Tries::default();
        loop {
            let (head, last) = last_of(port, stream).await.map_err(KernelError::Store)?;
            let Some(last) = last else {
                return Ok(None);
            };
            if tombstone::is(&last) {
                return Err(deleted(stream));
            }
            if is(&last) {
                return Ok(Some(last));
            }
            let end = page(
                head,
                EventMeta {
                    recorded_at: Some(WireTime::of(recorded_after(Some(&last), now))),
                    ..cause.clone()
                },
            );
            let no_state = self.snapshots().judged(&stream.aggregate, None, None);
            let pages = std::slice::from_ref(&end);
            match port.write(stream, head, (pages, no_state)).await {
                Ok(_) => return Ok(Some(end)),
                Err(refused) if matches!(refused.first(), StoreError::Conflict { .. }) => {
                    self.overtaken(stream, &refused, &mut tries).await?;
                }
                Err(failed) => {
                    return Err(on_write(
                        Logic::Aggregate(&stream.aggregate),
                        stream,
                        failed,
                    ))
                }
            }
        }
    }
}

/// The end that `request` asks for, refused before a kernel was asked, `cause`
/// the store's that could not be opened: logged as every act is.
pub fn end_unopened(request: &EndStreamRequest, cause: StoreError) -> CodedError {
    let refused = cause.coded();
    log::Act::asked(&Untraced, log::END_STREAM, asked_for(request)).failed(&refused.key);
    refused
}

/// `request` as the log says it: the stream it names.
fn asked_for(request: &EndStreamRequest) -> String {
    (request.stream.as_ref()).map_or_else(String::new, crate::error::cover_text)
}

/// A field of a request for an end is at fault.
#[derive(Debug)]
pub(crate) struct MalformedEnd {
    pub(crate) field: &'static str,
}

impl std::fmt::Display for MalformedEnd {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for MalformedEnd {
    fn code(&self) -> &str {
        code!("malformed-end")
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        vec![("field", self.field.into())]
    }
}

/// The event at `sequence` that ends its stream, as `meta` says.
pub(crate) fn page(sequence: u64, meta: EventMeta) -> EventPage {
    EventPage {
        sequence: Some(Sequence::at(sequence)),
        body: Some(event_page::Body::MetaEvent(MetaEvent {
            kind: Some(meta_event::Kind::Ended(StreamEnded {})),
        })),
        meta: Some(meta),
        serialization: None,
    }
}

/// Whether `page` ends its stream.
pub(crate) fn is(page: &EventPage) -> bool {
    matches!(
        &page.body,
        Some(event_page::Body::MetaEvent(MetaEvent {
            kind: Some(meta_event::Kind::Ended(_)),
        }))
    )
}

#[cfg(test)]
#[path = "ends.test.rs"]
mod tests;
