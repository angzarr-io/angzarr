//! A projector the scenario's kernel runs beside a call.

use std::sync::{Arc, Mutex};

use angzarr_embedded::angzarr_router::cpb::ProjectorService;
use angzarr_embedded::angzarr_router::cpb::{ProjectRequest, ProjectResponse};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::v1::{component_descriptor, ComponentDescriptor, Cover, ProjectorDescriptor};

use crate::tests::policy::internal;
use crate::tests::world::Coordinator;

/// A projector in the kernel's registry: it handles every book, keeping the
/// events it projected, unless a Given makes it fail.
#[derive(Clone)]
pub(crate) struct Projecting {
    pub(crate) name: String,
    source: String,
    /// The events it projected, by stream and bare type name, in order.
    pub(crate) projected: Arc<Mutex<Vec<(Cover, String)>>>,
    /// The events it was handed, by stream and bare type name, in order.
    pub(crate) handed: Arc<Mutex<Vec<(Cover, String)>>>,
    /// The event it fails on, by stream and bare type name, with its bug.
    pub(crate) fails_on: Arc<Mutex<Option<(Cover, String)>>>,
    /// Its failure on every book, when a Given makes it fail so.
    pub(crate) every: Arc<Mutex<Option<CodedError>>>,
}

impl Projecting {
    fn new(name: &str, source: &str) -> Projecting {
        Projecting {
            name: name.to_string(),
            source: source.to_string(),
            projected: Arc::default(),
            handed: Arc::default(),
            fails_on: Arc::default(),
            every: Arc::default(),
        }
    }

    /// Its failure on `book`, if a Given made it fail there.
    fn failure(&self, book: &angzarr_embedded::v1::EventBook) -> Option<CodedError> {
        use angzarr_embedded::angzarr_router::error::PayloadKind;
        if let Some(every) = self.every.lock().unwrap().clone() {
            return Some(every);
        }
        let stream = book.cover.clone().unwrap_or_default();
        if let Some((at, event)) = &*self.fails_on.lock().unwrap() {
            if *at == stream && event_names(book).contains(event) {
                return Some(internal("ANGZARR_REASON_UNHANDLED_HANDLER_ERROR"));
            }
        }
        // A payload whose bytes are not its type's, as its router answers
        // one: a scenario's events otherwise carry none.
        let mut events =
            (book.pages.iter()).filter_map(angzarr_embedded::angzarr_router::page_event);
        let bad = events.find(|any| !any.value.is_empty())?;
        let full = bad.type_url.rsplit('/').next().unwrap_or_default();
        let text = "the bytes are not the type's";
        Some(CodedError::undecodable(
            PayloadKind::Event,
            &bad.type_url,
            full,
            text,
        ))
    }

    /// Itself registered in `registry`.
    pub(crate) fn register(&self, registry: &mut angzarr_embedded::Registry) {
        let descriptor = ComponentDescriptor {
            name: self.name.clone(),
            rules_version: "conformance".to_string(),
            kind: Some(component_descriptor::Kind::Projector(ProjectorDescriptor {
                input_aggregates: vec![self.source.clone()],
                accepts_resequenced: false,
                keeps_position: false,
                per_call: 0,
            })),
        };
        registry
            .described_projector(descriptor, self.clone())
            .unwrap_or_else(|e| panic!("{} registers: {e}", self.name));
    }
}

/// The bare type names of `book`'s events.
pub(crate) fn event_names(book: &angzarr_embedded::v1::EventBook) -> Vec<String> {
    (book.pages.iter())
        .filter_map(angzarr_embedded::angzarr_router::page_event)
        .map(crate::tests::policy::bare)
        .collect()
}

impl ProjectorService for Projecting {
    fn project<'a>(
        &'a self,
        request: &'a ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<ProjectResponse, CodedError>> {
        Box::pin(async move {
            let book = request.events.clone().unwrap_or_default();
            let stream = book.cover.clone().unwrap_or_default();
            let events = event_names(&book).into_iter();
            let events: Vec<_> = events.map(|event| (stream.clone(), event)).collect();
            self.handed.lock().unwrap().extend(events.clone());
            if let Some(failure) = self.failure(&book) {
                return Err(failure);
            }
            self.projected.lock().unwrap().extend(events);
            Ok(ProjectResponse::default())
        })
    }
}

/// The projector `name` of `source`: registered in the
/// kernel's registry.
pub(crate) fn run_inline<'w>(w: &'w mut Coordinator, name: &str, source: &str) -> &'w Projecting {
    w.aggregate(source);
    if !w.projecting.iter().any(|p| p.name == name) {
        w.projecting.push(Projecting::new(name, source));
    }
    inline_named(w, name).expect("just added")
}

/// The projector `name` registered, if the scenario has one.
pub(crate) fn inline_named<'w>(w: &'w Coordinator, name: &str) -> Option<&'w Projecting> {
    w.projecting.iter().find(|p| p.name == name)
}
