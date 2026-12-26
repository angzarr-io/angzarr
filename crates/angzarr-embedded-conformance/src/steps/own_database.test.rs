//! projector_delivery.feature's projector with a database of its own
//! (C-1276): it saves what an event leads to and the sequence of the
//! stream's last event in one commit, so an event it is handed again it knows,
//! answers handled and does not apply twice.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use angzarr_embedded::angzarr_router::cpb::{ProjectRequest, ProjectResponse, ProjectorService};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::v1::{
    component_descriptor, ComponentDescriptor, Cover, EventBook, ProjectorDescriptor,
};
use angzarr_embedded::Registry;

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::hosted::{caught_up, until};
use crate::tests::policy::{internal, locked};
use crate::tests::world::Coordinator;

/// The Background's projector and its order.
const NAME: &str = "OrderSummary";
const ORDER: &str = "0192a6b0-0000-7000-8000-000000000070";

/// The event of the order that is interrupted.
const LAST: u64 = 4;

/// The projector, its database and what interrupts it.
#[derive(Clone)]
pub(crate) struct OwnDatabase {
    name: String,
    saved: Arc<Mutex<Saved>>,
    interrupted: Arc<Mutex<Option<Interruption>>>,
    /// The sequences it answered handled, in order.
    handled: Arc<Mutex<Vec<u64>>>,
}

/// Its database, which outlives the application.
#[derive(Default)]
struct Saved {
    /// Each stream's next sequence.
    next: BTreeMap<String, u64>,
    /// The read model: a row for each event applied.
    rows: Vec<u64>,
}

/// What happens to it at [`LAST`], once.
#[derive(Clone, Copy, PartialEq)]
enum Interruption {
    /// It commits, and is never heard of again.
    NeverAnswers,
    /// It fails with nothing committed.
    FailsFirst,
}

impl OwnDatabase {
    /// The projector `name` of "order", its database empty.
    pub(crate) fn of(name: &str) -> OwnDatabase {
        OwnDatabase {
            name: name.to_string(),
            saved: Arc::default(),
            interrupted: Arc::default(),
            handled: Arc::default(),
        }
    }

    pub(crate) fn register(&self, registry: &mut Registry) {
        let descriptor = ComponentDescriptor {
            name: self.name.clone(),
            rules_version: "conformance".to_string(),
            kind: Some(component_descriptor::Kind::Projector(ProjectorDescriptor {
                input_aggregates: vec!["order".to_string()],
                state: None,
            })),
        };
        let registered = registry.described_projector(descriptor, self.clone());
        registered.unwrap_or_else(|e| panic!("{} registers: {e}", self.name));
    }

    /// The event at `sequence` of `stream` and its place, in one commit;
    /// nothing if the database holds it.
    fn commit(&self, stream: &Cover, sequence: u64) {
        let mut saved = locked(&self.saved);
        let next = saved.next.entry(format!("{stream:?}")).or_default();
        if sequence < *next {
            return;
        }
        *next = sequence + 1;
        saved.rows.push(sequence);
    }

    async fn projects(&self, book: &EventBook) -> Result<(), CodedError> {
        let stream = book.cover.clone().unwrap_or_default();
        for sequence in book.pages.iter().map(|page| page.plain_sequence()) {
            let interrupted = match sequence {
                LAST => locked(&self.interrupted).take(),
                _ => None,
            };
            if interrupted == Some(Interruption::FailsFirst) {
                return Err(internal("ANGZARR_REASON_UNHANDLED_HANDLER_ERROR"));
            }
            self.commit(&stream, sequence);
            if interrupted == Some(Interruption::NeverAnswers) {
                std::future::pending::<()>().await;
            }
            locked(&self.handled).push(sequence);
        }
        Ok(())
    }

    pub(crate) fn rows(&self) -> Vec<u64> {
        locked(&self.saved).rows.clone()
    }
}

impl ProjectorService for OwnDatabase {
    fn project<'a>(
        &'a self,
        request: &'a ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<ProjectResponse, CodedError>> {
        Box::pin(async move {
            let book = request.events.clone().unwrap_or_default();
            self.projects(&book).await?;
            Ok(ProjectResponse::default())
        })
    }
}

/// The scenario's projector.
fn the_projector(w: &Coordinator) -> OwnDatabase {
    let projector = w.apps.own_database.clone();
    projector.expect("a projector with a database of its own")
}

/// It is handed the order's events up to [`LAST`], and `interruption` meets it
/// there.
fn interrupted(w: &mut Coordinator, interruption: Interruption) {
    let projector = the_projector(w);
    *locked(&projector.interrupted) = Some(interruption);
    let app = Arc::clone(&w.started().app);
    let logged = w.logged.clone();
    let asked = caught_up(app, NAME.to_string());
    let running = w.started();
    let asked = running.begin(async move { logged.during(asked).await });
    until("the event at sequence 4 is met", || {
        locked(&projector.interrupted).is_none()
    });
    match interruption {
        Interruption::NeverAnswers => {
            until("it is saved", || projector.rows().len() == 5);
            w.hosted().crash();
        }
        Interruption::FailsFirst => {
            let caught = w.started().block_on("the catch-up", asked);
            caught.expect("it ends");
        }
    }
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^"OrderSummary" keeps its read model in a database of its own, and with it, in one commit, the sequence of each order's last event$"#,
        |w, _| {
            w.apps.own_database = Some(OwnDatabase::of(NAME));
            done()
        },
    ),
    given(
        r#"^"OrderSummary" (committed the event at sequence 4, and the coordinator crashed before it learned of that|handled those before it, and failed before committing the event at sequence 4)$"#,
        |w, c| {
            let committed = c.text(0).starts_with("committed");
            let (interruption, rows) = match committed {
                true => (Interruption::NeverAnswers, 5),
                false => (Interruption::FailsFirst, 4),
            };
            interrupted(w, interruption);
            assert_eq!(the_projector(w).rows().len(), rows);
            let order = w.cover("order", ORDER);
            assert_eq!(w.position(NAME, &order), LAST, "it is not past the event");
            done()
        },
    ),
    when(
        r#"^the event at sequence 4 is handed to "OrderSummary" again$"#,
        |w, _| {
            locked(&the_projector(w).handled).clear();
            w.started().caught_up(NAME);
            done()
        },
    ),
    then(
        r#"^"OrderSummary" answers it handled, and its position on the order passes sequence 4$"#,
        |w, _| {
            assert_eq!(*locked(&the_projector(w).handled), [LAST]);
            let order = w.cover("order", ORDER);
            assert_eq!(w.position(NAME, &order), LAST + 1);
            done()
        },
    ),
    then(
        r"^its read model reflects each of sequences 0 to 4 once$",
        |w, _| {
            assert_eq!(the_projector(w).rows(), [0, 1, 2, 3, 4]);
            done()
        },
    ),
];
