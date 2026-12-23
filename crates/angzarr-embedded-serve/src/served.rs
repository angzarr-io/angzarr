//! [`ServedApp`]: an embedded application as the edge's command half.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::Arc;

use angzarr_coordinator::angzarr_coordinator_base::{
    by_recovery, Answer, Answered, CodedError, DiagnosticToWire,
};
use angzarr_coordinator::{Commands, Reach, Served, Synced};
use angzarr_embedded::angzarr_ports::{BoxFuture, Editions};
use angzarr_embedded::v1::{CommandBook, Cover, EventBook, ReferenceBook};
use angzarr_embedded::{
    Answer as AppAnswer, Failure, Handled, HandledSync, KernelError, Malformed, Sampled,
};
use angzarr_embedded_host::{App, Expose, Stores};

/// What the edge samples each call at: the application's clock and its
/// minted UUIDv7.
type Sample = Arc<dyn Fn() -> Sampled + Send + Sync>;

/// An application of one store as the edge's command half: a command is
/// `App::handle` (`HandleSync`: `App::handle_sync`), a fact `App::record`
/// (`RecordSync`: `App::record_sync`), `EndEdition` `App::end_edition`,
/// each sampled afresh by the application's sampler and run under the
/// App's own retries and wait. Each aggregate is served at its exposure
/// ([`App::exposure`]), so the edge refuses one not exposed to where a
/// request arrived as it refuses one nobody serves. `HandleAsync` answers
/// UNIMPLEMENTED: the embedded runtime queues no command (its conformance
/// tag `divergence_in_process_chain`), so nothing can enqueue one.
pub struct ServedApp<R: Stores> {
    app: Arc<App<R>>,
    sample: Sample,
}

impl<R: Stores> ServedApp<R> {
    /// `app`, each call sampled by `sample`.
    pub fn new(app: Arc<App<R>>, sample: impl Fn() -> Sampled + Send + Sync + 'static) -> Self {
        ServedApp {
            app,
            sample: Arc::new(sample),
        }
    }
}

/// The reach an aggregate exposed `expose` is served at.
pub fn reach_of(expose: Expose) -> Reach {
    match expose {
        Expose::None => Reach::None,
        Expose::Loopback => Reach::Loopback,
        Expose::Ip => Reach::Ip,
    }
}

/// Every aggregate `app` exposes, at its reach: the read half's
/// ([`reads`](crate::reads)), so an aggregate is read where it is written.
pub fn exposed<R: Stores>(app: &App<R>) -> BTreeMap<String, Reach> {
    (app.exposure().iter())
        .map(|(aggregate, expose)| (aggregate.clone(), reach_of(*expose)))
        .collect()
}

impl<R: Stores> Served for ServedApp<R> {
    fn reach(&self, aggregate: &str) -> Reach {
        reach_of(
            self.app
                .exposure()
                .get(aggregate)
                .copied()
                .unwrap_or_default(),
        )
    }
}

/// A failed call as the edge answers it.
fn failed(failure: &Failure<Infallible>) -> CodedError {
    match failure {
        Failure::Rejected(never) => match *never {},
        Failure::Kernel(error) => crate::coded(error),
        other => CodedError::from_diagnostic(by_recovery(other.recovery()), &other.to_wire()),
    }
}

/// `synced`, as `HandleSync` and `RecordSync` answer it: as [`answered`],
/// with the named projectors' projections.
fn synced_of(synced: HandledSync, cover: Option<Cover>) -> Synced {
    Synced {
        answered: answered(&synced.handled, cover),
        projections: synced.projections,
    }
}

/// `handled`, as `Handle` and `Record` answer it: the events of the
/// stream `cover` names (none persisted: an empty book under its cover),
/// and the delivery's outcome.
fn answered(handled: &Handled, cover: Option<Cover>) -> Answered {
    let events = (handled.books().into_iter())
        .find(|book| book.cover == cover)
        .unwrap_or(EventBook {
            cover,
            ..EventBook::default()
        });
    Answered {
        events: Some(events),
        delivery: handled.delivery(),
    }
}

impl<R> Commands for ServedApp<R>
where
    R: Stores<Key = ()>,
    R::Store: std::ops::Deref<Target: Editions + Sized>,
{
    type Failure = CodedError;

    fn unknown_aggregate(&self, aggregate: &str) -> CodedError {
        crate::coded(&KernelError::Malformed(Malformed::UnknownAggregate {
            aggregate: aggregate.to_string(),
        }))
    }

    fn handle<'a>(&'a self, book: CommandBook) -> BoxFuture<'a, Result<Answer, CodedError>> {
        Box::pin(async move {
            let cover = book.cover.clone();
            let answer = self.app.handle(book, &(self.sample)()).await;
            match answer.map_err(|failure| failed(&failure))? {
                AppAnswer::Accepted(handled) => Ok(Answer::Accepted(answered(&handled, cover))),
                AppAnswer::Refused(rejected) => {
                    Ok(Answer::Refused(rejected.refusal_object().clone()))
                }
            }
        })
    }

    fn record<'a>(&'a self, book: ReferenceBook) -> BoxFuture<'a, Result<Answered, CodedError>> {
        Box::pin(async move {
            let cover = book.cover.clone();
            let handled = self.app.record(book, &(self.sample)()).await;
            let handled = handled.map_err(|failure| failed(&failure))?;
            Ok(answered(&handled, cover))
        })
    }

    fn handle_sync<'a>(
        &'a self,
        book: CommandBook,
        projectors: Vec<String>,
    ) -> BoxFuture<'a, Result<Answer<Synced>, CodedError>> {
        Box::pin(async move {
            let cover = book.cover.clone();
            let answer = (self.app)
                .handle_sync(book, &projectors, &(self.sample)())
                .await;
            match answer.map_err(|failure| failed(&failure))? {
                AppAnswer::Accepted(synced) => Ok(Answer::Accepted(synced_of(synced, cover))),
                AppAnswer::Refused(rejected) => {
                    Ok(Answer::Refused(rejected.refusal_object().clone()))
                }
            }
        })
    }

    fn record_sync<'a>(
        &'a self,
        book: ReferenceBook,
        projectors: Vec<String>,
    ) -> BoxFuture<'a, Result<Synced, CodedError>> {
        Box::pin(async move {
            let cover = book.cover.clone();
            let synced = (self.app)
                .record_sync(book, &projectors, &(self.sample)())
                .await;
            Ok(synced_of(
                synced.map_err(|failure| failed(&failure))?,
                cover,
            ))
        })
    }

    fn end_edition<'a>(&'a self, name: String) -> BoxFuture<'a, Result<(), CodedError>> {
        Box::pin(async move {
            let ended = self.app.end_edition(&name, &(self.sample)()).await;
            ended.map(|_| ()).map_err(|error| crate::coded(&error))
        })
    }
}

#[cfg(test)]
#[path = "served.test.rs"]
pub(crate) mod tests;
