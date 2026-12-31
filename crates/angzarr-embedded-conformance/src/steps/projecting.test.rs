//! A projector the scenario's kernel runs beside a call.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_embedded::angzarr_router::cpb::ProjectorService;
use angzarr_embedded::angzarr_router::cpb::{EventCall, ProjectResponse};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::v1::{component_descriptor, ComponentDescriptor, Cover, ProjectorDescriptor};
use prost::Message as _;

use crate::tests::clock::ManualClock;
use crate::tests::hold::Hold;
use crate::tests::policy::internal;
use crate::tests::world::Coordinator;

/// A projector in the kernel's registry: it handles every book, keeping the
/// events it projected, unless a Given makes it fail.
#[derive(Clone)]
pub(crate) struct Projecting {
    pub(crate) name: String,
    pub(crate) sources: Vec<String>,
    /// The events it projected, by stream and bare type name, in order.
    pub(crate) projected: Arc<Mutex<Vec<(Cover, String)>>>,
    /// The events it was handed, by stream and bare type name, in order.
    pub(crate) handed: Arc<Mutex<Vec<(Cover, String)>>>,
    /// How many calls it is in, neither ended nor cut off.
    pub(crate) in_hand: Arc<AtomicUsize>,
    /// The event it fails on, by stream and bare type name, with its bug.
    pub(crate) fails_on: Arc<Mutex<Option<(Cover, String)>>>,
    /// Its failure on every book, when a Given makes it fail so.
    pub(crate) every: Arc<Mutex<Option<CodedError>>>,
    /// The streams it fails on, whatever they hold, and how.
    pub(crate) stuck: Arc<Mutex<Vec<(Cover, Broken)>>>,
    /// The type of event it breaks on, on whatever stream, and how.
    pub(crate) broken: Arc<Mutex<Option<(String, Broken)>>>,
    /// The streams whose events it takes time over, or every other one's
    /// (none), the first that fits.
    pub(crate) paces: Arc<Mutex<Paces>>,
}

/// A projector's pace on a stream, or on every other one (none).
pub(crate) type Paces = Vec<(Option<Cover>, Pace)>;

/// How long a projector is about each event of a stream.
#[derive(Clone)]
pub(crate) enum Pace {
    /// So long on the scenario's clock.
    Takes(Arc<ManualClock>, Duration),
    /// Until this is opened: for good, where no step does.
    Until(Arc<tokio::sync::watch::Sender<bool>>),
    /// As long as this blocks its thread.
    Blocks(Arc<Hold>),
}

impl Pace {
    /// One that hangs until a step opens it.
    pub(crate) fn hangs() -> Pace {
        Pace::Until(Arc::new(tokio::sync::watch::channel(false).0))
    }

    /// One that hung goes on, and hangs no more.
    pub(crate) fn open(&self) {
        if let Pace::Until(open) = self {
            open.send_replace(true);
        }
    }

    async fn passes(&self) {
        match self {
            Pace::Takes(clock, span) => angzarr_embedded::Time::sleep(&**clock, *span).await,
            Pace::Until(open) => {
                let mut opened = open.subscribe();
                let _open = opened.wait_for(|open| *open).await;
            }
            Pace::Blocks(hold) => hold.block(),
        }
    }
}

/// One call in a projector's hand ([`Projecting::in_hand`]), until it ends or
/// is dropped.
struct InHand(Arc<AtomicUsize>);

impl InHand {
    fn taken(count: &Arc<AtomicUsize>) -> InHand {
        count.fetch_add(1, Ordering::SeqCst);
        InHand(Arc::clone(count))
    }
}

impl Drop for InHand {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// How a projector breaks on an event.
#[derive(Clone)]
pub(crate) enum Broken {
    Fails(CodedError),
    /// It fails so once, and handles the event when it is given it again.
    FailsOnce(CodedError),
    Crashes,
}

impl Projecting {
    pub(crate) fn new(name: &str, sources: &[&str]) -> Projecting {
        Projecting {
            name: name.to_string(),
            sources: sources.iter().map(|source| source.to_string()).collect(),
            projected: Arc::default(),
            handed: Arc::default(),
            in_hand: Arc::default(),
            fails_on: Arc::default(),
            every: Arc::default(),
            stuck: Arc::default(),
            broken: Arc::default(),
            paces: Arc::default(),
        }
    }

    /// Its failure on `book`, if a Given made it fail there.
    fn failure(&self, book: &angzarr_embedded::v1::EventBook) -> Option<CodedError> {
        use angzarr_embedded::angzarr_router::error::PayloadKind;
        let stream = book.cover.clone().unwrap_or_default();
        let stuck = self.stuck.lock().unwrap().clone();
        match stuck.into_iter().find(|(at, _)| *at == stream) {
            Some((_, Broken::Fails(why))) => return Some(why),
            Some((_, Broken::FailsOnce(why))) => {
                self.sticks_on(&stream, None);
                return Some(why);
            }
            Some((_, Broken::Crashes)) => panic!("{} crashes", self.name),
            None => {}
        }
        if let Some(every) = self.every.lock().unwrap().clone() {
            return Some(every);
        }
        let broken = self.broken.lock().unwrap().clone();
        match broken.filter(|(event, _)| event_names(book).contains(event)) {
            Some((_, Broken::Fails(why) | Broken::FailsOnce(why))) => return Some(why),
            Some((event, Broken::Crashes)) => panic!("{} crashes on {event}", self.name),
            None => {}
        }
        if let Some((at, event)) = &*self.fails_on.lock().unwrap() {
            if *at == stream && event_names(book).contains(event) {
                return Some(internal("ANGZARR_REASON_UNHANDLED_HANDLER_ERROR"));
            }
        }
        // A payload whose bytes are not its type's, as its router answers
        // one: a scenario's events otherwise carry none, or a text.
        let mut events =
            (book.pages.iter()).filter_map(angzarr_embedded::angzarr_router::page_event);
        let bad = events.find(|any| String::decode(&any.value[..]).is_err())?;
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
    pub(crate) fn register(
        &self,
        registry: &mut angzarr_embedded::Registry,
    ) -> Result<(), angzarr_embedded::Misconfigured> {
        let descriptor = ComponentDescriptor {
            name: self.name.clone(),
            program_version: "conformance".to_string(),
            kind: Some(component_descriptor::Kind::Projector(ProjectorDescriptor {
                input_aggregates: self.sources.clone(),
            })),
        };
        registry
            .described_projector(descriptor, self.clone())
            .map(drop)
    }
}

impl Projecting {
    /// It is `pace` about each event of `stream`, or of every other one's.
    pub(crate) fn paced(&self, stream: Option<Cover>, pace: Pace) {
        self.paces.lock().unwrap().push((stream, pace));
    }

    /// Its pace on `stream`, if it takes any time over it.
    pub(crate) fn pace(&self, stream: &Cover) -> Option<Pace> {
        (self.paces.lock().unwrap().iter())
            .find(|(of, _)| of.as_ref().is_none_or(|of| of == stream))
            .map(|(_, pace)| pace.clone())
    }

    /// It fails on every event of `stream` with `why`, and on none with none.
    pub(crate) fn sticks_on(&self, stream: &Cover, why: Option<CodedError>) {
        let mut stuck = self.stuck.lock().unwrap();
        stuck.retain(|(at, _)| at != stream);
        stuck.extend(why.map(|why| (stream.clone(), Broken::Fails(why))));
    }

    /// It fails with `why` on the next event of `stream` that it is given, that once.
    pub(crate) fn fails_once_on(&self, stream: &Cover, why: CodedError) {
        self.sticks_on(stream, None);
        let fails = (stream.clone(), Broken::FailsOnce(why));
        self.stuck.lock().unwrap().push(fails);
    }

    /// It crashes on every event of `stream`, until it is made to stop
    /// ([`Projecting::sticks_on`]).
    pub(crate) fn crashes_on(&self, stream: &Cover) {
        self.sticks_on(stream, None);
        let crashes = (stream.clone(), Broken::Crashes);
        self.stuck.lock().unwrap().push(crashes);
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
        request: &'a EventCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<ProjectResponse, CodedError>> {
        Box::pin(async move {
            let _in_hand = InHand::taken(&self.in_hand);
            let book = crate::tests::business::handed(request);
            let stream = book.cover.clone().unwrap_or_default();
            let events = event_names(&book).into_iter();
            let events: Vec<_> = events.map(|event| (stream.clone(), event)).collect();
            self.handed.lock().unwrap().extend(events.clone());
            if let Some(pace) = self.pace(&stream) {
                pace.passes().await;
            }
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
    run_inline_of(w, name, &[source])
}

/// [`run_inline`] of each of `sources`.
pub(crate) fn run_inline_of<'w>(
    w: &'w mut Coordinator,
    name: &str,
    sources: &[&str],
) -> &'w Projecting {
    for source in sources {
        w.aggregate(source);
    }
    if !w.projecting.iter().any(|p| p.name == name) {
        w.projecting.push(Projecting::new(name, sources));
    }
    inline_named(w, name).expect("just added")
}

/// The projector `name` registered, if the scenario has one.
pub(crate) fn inline_named<'w>(w: &'w Coordinator, name: &str) -> Option<&'w Projecting> {
    w.projecting.iter().find(|p| p.name == name)
}
