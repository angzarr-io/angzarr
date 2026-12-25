//! ProjectorDispatch — the events → projection table.
//!
//! `ProjectorService.Project` (decision 14.78): one projection instance
//! per delivery folds every declared event page of one stream's run in
//! order (the instance is reused across pages — spec C-0086), then an
//! optional Finish packs it into the answer's entry
//! (`ProjectResponse.state`): the coordinator marks the run only on
//! this affirmative answer (decision 14.97). Without a Finish the answer
//! carries none. Unlike the aggregate there is no prior-state
//! rebuild, no snapshot, and no refusal path: an event with no registered
//! handler is skipped with a warn; a run whose cover carries an undeclared
//! aggregate never folds, though Finish still runs. There is no wildcard
//! aggregate (decision 14.53): a projector lists every aggregate it reads.
//!
//! A TOMBSTONE ([`angzarr_ports::tombstone`], what a purge leaves of a
//! stream) puts the projection back to its default, as it does an
//! aggregate's state: what the run folded before it is gone and the events
//! after it are the projection's alone. It is then handed to the handler
//! registered for [`StreamDeleted`](pb::StreamDeleted)'s type name
//! ([`ProjectorDispatch::on_event`]), as the stream's end is to
//! [`StreamEnded`](pb::StreamEnded)'s. A projector with no handler for one
//! fails on it, UNIMPLEMENTED.

use std::collections::{HashMap, HashSet};

use angzarr_proto::Any;

use crate::cpb;
use crate::error::{
    call_handler, map_handler_error, Code, CodedError, HandlerError, RetryableStatus,
};
use crate::pb;
use crate::rebuild::{fold_cause, folded, is_tombstone, page_fold_error, PageOrigin};

pub use crate::PageContext;

/// Folds one delivered event page into the rebuilding projection. Generated
/// thunks unmarshal to the typed event and call the typed business method.
pub type EventFn<P> =
    Box<dyn for<'a> Fn(&mut P, &Any, &PageContext<'a>) -> Result<(), HandlerError> + Send + Sync>;

/// Packs the folded projection instance into the answer's entry. When
/// absent, the answer carries none.
pub type FinishFn<P> =
    Box<dyn Fn(&mut P, &pb::EventBook) -> Result<angzarr_proto::Any, HandlerError> + Send + Sync>;

/// The dispatch table for one projector component.
pub struct ProjectorDispatch<P> {
    name: String,
    factory: Box<dyn Fn() -> P + Send + Sync>,
    aggregates: Option<HashSet<String>>,
    handlers: HashMap<String, EventFn<P>>,
    finish: Option<FinishFn<P>>,
    /// The projection message's type URL ("" when undeclared).
    projection_type_url: String,
}

impl<P> ProjectorDispatch<P> {
    /// An empty projector table over a fresh-projection factory.
    pub fn new(name: impl Into<String>, factory: impl Fn() -> P + Send + Sync + 'static) -> Self {
        ProjectorDispatch {
            name: name.into(),
            factory: Box::new(factory),
            aggregates: None,
            handlers: HashMap::new(),
            finish: None,
            projection_type_url: String::new(),
        }
    }

    /// Declares the projection message's fully-qualified name, named by a
    /// failing fold's error (`state_type_url`). An empty name declares none.
    pub fn with_projection_type(mut self, full_name: &str) -> Self {
        self.projection_type_url = crate::rebuild::declared_type_url(full_name);
        self
    }

    /// Restricts folding to books whose cover carries one of these aggregates,
    /// each named (no wildcard, decision 14.53). Unset (the default)
    /// consumes every aggregate.
    pub fn for_aggregates(
        mut self,
        aggregates: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        self.aggregates = Some(aggregates.into_iter().map(Into::into).collect());
        self
    }

    /// Registers the fold thunk for a fully-qualified event type name.
    pub fn on_event(
        mut self,
        full_name: &str,
        thunk: impl for<'a> Fn(&mut P, &Any, &PageContext<'a>) -> Result<(), HandlerError>
            + Send
            + Sync
            + 'static,
    ) -> Self {
        self.handlers.insert(full_name.to_string(), Box::new(thunk));
        self
    }

    /// Registers the finisher that packs the folded instance into the
    /// answer's entry. Without it the answer carries none.
    pub fn finish(
        mut self,
        thunk: impl Fn(&mut P, &pb::EventBook) -> Result<angzarr_proto::Any, HandlerError>
            + Send
            + Sync
            + 'static,
    ) -> Self {
        self.finish = Some(Box::new(thunk));
        self
    }

    /// The component name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The registered fully-qualified event type names.
    pub fn event_types(&self) -> Vec<String> {
        self.handlers.keys().cloned().collect()
    }

    /// `ProjectorService.Project`: folds every page of the request's run
    /// into one projection instance, then runs the finisher, answering its
    /// payload (none without one). An undeclared aggregate folds nothing but
    /// still finishes; an event type with no thunk is skipped, but for the
    /// stream's delete and its end, which fail UNIMPLEMENTED. It guards no envelope
    /// (decision 14.42) but a named edition: a request with no
    /// run is an empty one, and a run with no cover is read as one with an
    /// empty cover.
    pub fn dispatch(&self, req: &cpb::ProjectRequest) -> Result<cpb::ProjectResponse, CodedError> {
        let unsent = pb::EventBook::default();
        let events = req.events.as_ref().unwrap_or(&unsent);
        let uncovered = pb::Cover::default();
        let cover = events.cover.as_ref().unwrap_or(&uncovered);
        crate::known_edition([Some(cover)])?;

        let mut projection = (self.factory)();
        let consumed = match self.aggregates.as_ref() {
            Some(set) => set.contains(&cover.aggregate),
            None => true,
        };

        if consumed {
            for page in &events.pages {
                let Some(event_any) = crate::page_event(page) else {
                    continue;
                };
                let closes = is_tombstone(page);
                if closes {
                    projection = (self.factory)();
                }
                let Some(thunk) = self
                    .handlers
                    .get(crate::type_name_from_url(&event_any.type_url))
                else {
                    if let Some(unwritten) = crate::unwritten(event_any) {
                        return Err(unwritten);
                    }
                    // Parity with the Go engine's projectorLogger.Warn.
                    tracing::warn!(
                        projector = %self.name,
                        type_url = %event_any.type_url,
                        "projector received event with no matching handler"
                    );
                    continue;
                };
                let ctx = PageContext::of(Some(cover), page);
                folded(
                    || thunk(&mut projection, event_any, &ctx),
                    |err| match err {
                        HandlerError::Coded(coded) if may_pass(&coded) => coded,
                        err => page_fold_error(
                            PageOrigin::Persisted,
                            page,
                            &self.projection_type_url,
                            handler_cause(err).as_ref(),
                        ),
                    },
                )?;
            }
        }

        let state = match self.finish.as_ref() {
            Some(finish) => Some(call_handler(|| finish(&mut projection, events))?),
            None => None,
        };
        Ok(cpb::ProjectResponse {
            state,
            ..cpb::ProjectResponse::default()
        })
    }
}

/// Whether `failure`, a projector's handler's own, is under a status that it
/// gives to say that it may pass ([`RetryableStatus`]): answered as it is, for
/// the event to be tried again (C-1485). Any other is a fold with a bug.
fn may_pass(failure: &CodedError) -> bool {
    use RetryableStatus::{DeadlineExceeded, ResourceExhausted, Unavailable};
    let passing = [Unavailable, DeadlineExceeded, ResourceExhausted];
    passing.map(Code::from).contains(&failure.code)
}

/// A projector's fold handler's failure as the fold's cause (decision 14.37): a
/// coded error's key and args, a refusal's key (a projector cannot refuse;
/// [`fold_cause`]), and none for an unclassified error, whose text stays in its
/// own log.
fn handler_cause(err: HandlerError) -> Option<pb::Diagnostic> {
    match err {
        HandlerError::Coded(coded) => fold_cause(&coded),
        HandlerError::Refused(refusal) => fold_cause(&refusal),
        other => {
            map_handler_error(other);
            None
        }
    }
}

#[cfg(test)]
#[path = "projector.test.rs"]
mod projector_tests;
