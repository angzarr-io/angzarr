//! An operator lists, reads, replays and deletes an application's dead
//! letters through the App alone.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_embedded::angzarr_ports::LetterId;
use angzarr_embedded::angzarr_router::cpb::{self, ProjectorService};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::DlqAdminError;
use angzarr_ports::memory::MemoryStore;
use angzarr_proto_transport_distributed::v1::delete_dead_letter_response::Outcome;
use angzarr_proto_transport_distributed::v1::ReplayOutcome;

use crate::counted::current;
use crate::described::{Described as _, Named};
use crate::seating::{registry, sampled, send};
use crate::App;

const VIEW: &str = "projector-seating-mended";

/// A projector of the table that fails every book until it is mended,
/// keeping how many it then took.
#[derive(Clone, Default)]
struct Mended {
    working: Arc<AtomicBool>,
    taken: Arc<Mutex<usize>>,
}

impl ProjectorService for Mended {
    fn project<'a>(
        &'a self,
        _: &'a cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move {
            if !self.working.load(Ordering::SeqCst) {
                return Err(CodedError::bug("toy-seating-broken", []));
            }
            *self.taken.lock().unwrap() += 1;
            Ok(cpb::ProjectResponse::default())
        })
    }
}

impl Named for Mended {
    fn name(&self) -> &str {
        VIEW
    }
}

/// An App whose `view` parked the table's stream with the one letter
/// answered.
async fn parked(view: &Mended) -> (App<Arc<MemoryStore>>, LetterId) {
    let mut registry = registry();
    let registered = registry.handler_projector(&["table"], view.clone());
    registered.unwrap();
    let app = App::builder(Arc::new(MemoryStore::new()), registry)
        .spawn_on(current())
        .start()
        .await
        .expect("it starts");
    let seat = send("table", 1, "test.table.v1.Seat");
    app.handle(seat, &sampled(1)).await.expect("handled");
    app.quiet().await;
    let letters = app.list_dead_letters(None, 10).await.expect("listed");
    let ids: Vec<_> = letters.iter().map(|one| one.id).collect();
    let [id] = ids[..] else {
        panic!("one letter: {letters:?}");
    };
    (app, LetterId(id.try_into().expect("a row number")))
}

/// How many streams the view waits on.
async fn held(app: &App<Arc<MemoryStore>>) -> usize {
    let ready = app.readiness(VIEW).await.unwrap().expect("a component");
    ready.held.len()
}

/// WHY: a handler's bug, mended, leaves its stream parked until a person
/// asks for the event again. The App's own replay must hand it over and let
/// the stream go: with no kernel to reach for, nothing else can.
#[tokio::test(flavor = "multi_thread")]
async fn a_letter_replayed_once_its_handler_is_mended_releases_its_stream() {
    let view = Mended::default();
    let (app, id) = parked(&view).await;
    assert_eq!(held(&app).await, 1);

    view.working.store(true, Ordering::SeqCst);
    let replayed = app.replay_dead_letter(id, &sampled(2)).await;
    let replay = replayed.expect("replayed").replay.expect("its record");

    assert_eq!(replay.outcome(), ReplayOutcome::Applied);
    assert_eq!(*view.taken.lock().unwrap(), 1);
    assert_eq!(held(&app).await, 0);
    let kept = app.dead_letter(id).await.expect("the letter stays");
    assert_eq!(kept.replays, [replay], "with what came of it");
    app.shutdown(Duration::ZERO).await;
}

/// WHY: an operator who gives an event up must see its handler go on, and
/// asking twice must do no harm. The handler never takes the event.
#[tokio::test(flavor = "multi_thread")]
async fn a_letter_deleted_releases_its_stream_and_is_gone() {
    let view = Mended::default();
    let (app, id) = parked(&view).await;
    view.working.store(true, Ordering::SeqCst);

    let deleted = app.delete_dead_letter(id, &sampled(2)).await;
    let outcome = deleted.expect("deleted").outcome;
    assert!(matches!(outcome, Some(Outcome::Removed(_))), "{outcome:?}");
    app.quiet().await;

    assert_eq!(held(&app).await, 0);
    assert_eq!(*view.taken.lock().unwrap(), 0, "never handed over");
    let gone = app.dead_letter(id).await;
    assert_eq!(gone, Err(DlqAdminError::NotFound { id }));
    let again = app.delete_dead_letter(id, &sampled(3)).await;
    let outcome = again.expect("answered").outcome;
    assert!(matches!(outcome, Some(Outcome::NoEntry(_))), "{outcome:?}");
    app.shutdown(Duration::ZERO).await;
}
