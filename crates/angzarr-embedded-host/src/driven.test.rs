//! An App with no bus wired runs sync inline (decision 14.171): its
//! registry's receivers fed by the bus the caller's call drives, no task
//! serving it. Every reaction
//! has run when a call returns; a reaction's failure is not the caller's,
//! its work owed and its readiness degraded, naming the stream, until the
//! stream's next event or the next start hands it again.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use angzarr_embedded::angzarr_router::cpb;
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::router::ProjectorHandler;
use angzarr_embedded::v1::{
    component_descriptor, ComponentDescriptor, ProjectorDescriptor, ReadinessCondition,
};
use angzarr_embedded::Registry;
use angzarr_ports::memory::MemoryStore;

use crate::bus::tests::{
    cover, pages, registry, sampled, seating, seating_descriptor, send, SAT_DOWN, SEATED,
};
use crate::App;

const VIEW: &str = "projector-seating-view";

/// A projector of the table and the player keeping the type of each event
/// it is handed, failing every book while `failing` holds.
#[derive(Clone, Default)]
struct View {
    failing: Arc<AtomicBool>,
    seen: Arc<Mutex<Vec<String>>>,
}

impl View {
    fn seen(&self) -> Vec<String> {
        self.seen.lock().unwrap().clone()
    }
}

impl ProjectorHandler for View {
    fn name(&self) -> &str {
        VIEW
    }

    async fn dispatch(
        &self,
        request: &cpb::ProjectRequest,
    ) -> Result<cpb::ProjectResponse, CodedError> {
        let pages = request.events.clone().unwrap_or_default().pages;
        let types = pages.iter().filter_map(|page| {
            let event = angzarr_embedded::angzarr_router::page_event(page)?;
            Some(event.type_url.trim_start_matches('/').to_string())
        });
        self.seen.lock().unwrap().extend(types);
        match self.failing.load(Ordering::SeqCst) {
            true => Err(CodedError::bug("toy-view-down", [])),
            false => Ok(cpb::ProjectResponse::default()),
        }
    }
}

fn view_descriptor() -> ComponentDescriptor {
    ComponentDescriptor {
        name: VIEW.to_string(),
        rules_version: "1".to_string(),
        kind: Some(component_descriptor::Kind::Projector(ProjectorDescriptor {
            input_aggregates: vec!["table".to_string(), "player".to_string()],
            accepts_resequenced: false,
            keeps_position: false,
        })),
    }
}

/// The table and the player, the seating policy between them and the view
/// of both, each registered once, as any configuration registers them.
fn registered(view: &View) -> Registry {
    let mut registry = registry();
    (registry.described_policy(seating_descriptor(), seating())).unwrap();
    (registry.described_projector(view_descriptor(), view.clone())).unwrap();
    registry
}

/// The App given no bus: its receivers run sync inline.
async fn sync_inline(store: &MemoryStore, view: &View) -> App<Arc<MemoryStore>> {
    App::builder(Arc::new(store.clone()), registered(view))
        .spawn_on(crate::counted::current())
        .start()
        .await
        .expect("it starts")
}

/// C-1267: the call returns once every reaction, and every reaction to a
/// reaction, has run: the policy sat the player down and the view saw both
/// events, with no task serving a bus.
#[tokio::test]
async fn a_sync_inline_call_returns_after_every_reaction_ran() {
    let (store, view) = (MemoryStore::new(), View::default());
    let app = sync_inline(&store, &view).await;
    assert!(app.standing().is_none(), "no bus is served");
    let at = sampled(1);
    let answer = app.handle(send("table", 1, "test.table.v1.Seat"), &at);
    answer.await.expect("handled");
    assert_eq!(pages(&store, &cover("player")).len(), 1, "the policy ran");
    let mut seen = view.seen();
    seen.sort();
    assert_eq!(seen, [SAT_DOWN, SEATED], "the view saw both");
    drop(app.shutdown().await);
}

/// C-1269 and C-1270: a reaction's failure is not the caller's: the call
/// is answered its decision, its bug dead-lettered (14.171 Q1), the
/// view's readiness degraded and not halted, the table among its held
/// streams; the table's next event hands the owed event again, and once
/// it lands no stream is held.
#[tokio::test]
async fn a_reactions_failure_is_owed_degraded_and_handed_at_the_next_event() {
    let (store, view) = (MemoryStore::new(), View::default());
    let app = sync_inline(&store, &view).await;
    view.failing.store(true, Ordering::SeqCst);
    let at = sampled(1);
    let answer = app.handle(send("table", 1, "test.table.v1.Seat"), &at);
    answer.await.expect("the caller's answer is its decision");
    let ready = app.readiness(VIEW).await.unwrap().expect("a component");
    let conditions: Vec<_> = ready.conditions().collect();
    assert_eq!(conditions, [ReadinessCondition::Degraded], "{ready:?}");
    assert!(ready.held_streams.contains(&cover("table")), "{ready:?}");
    view.failing.store(false, Ordering::SeqCst);
    view.seen.lock().unwrap().clear();
    let at = sampled(2);
    let again = app.handle(send("table", 2, "test.table.v1.Seat"), &at);
    again.await.expect("handled");
    let seen = view.seen();
    let seated = seen.iter().filter(|t| *t == SEATED).count();
    assert_eq!(seated, 2, "the owed Seated, then the new one: {seen:?}");
    let ready = app.readiness(VIEW).await.unwrap().expect("a component");
    // The work done, no stream is held; its letters stay for a replay,
    // which the position answers once (14.171 Q1).
    assert!(ready.held_streams.is_empty(), "{ready:?}");
    assert!(ready.unreplayed_letters > 0, "{ready:?}");
    drop(app.shutdown().await);
}

/// Decision 14.171 with 14.166 as amended: a sync runtime's start drives
/// the restart read, so the work its last run left owed is handed at the
/// next start, though its stream has no other event.
#[tokio::test]
async fn owed_work_is_handed_at_the_next_start() {
    let (store, view) = (MemoryStore::new(), View::default());
    let app = sync_inline(&store, &view).await;
    view.failing.store(true, Ordering::SeqCst);
    let at = sampled(1);
    let answer = app.handle(send("table", 1, "test.table.v1.Seat"), &at);
    answer.await.expect("handled");
    drop(app.shutdown().await);
    view.failing.store(false, Ordering::SeqCst);
    view.seen.lock().unwrap().clear();
    let app = sync_inline(&store, &view).await;
    assert!(view.seen().iter().any(|t| t == SEATED), "{:?}", view.seen());
    let ready = app.readiness(VIEW).await.unwrap().expect("a component");
    // The work done, no stream is held; its letters stay for a replay,
    // which the position answers once (14.171 Q1).
    assert!(ready.held_streams.is_empty(), "{ready:?}");
    assert!(ready.unreplayed_letters > 0, "{ready:?}");
    drop(app.shutdown().await);
}

/// Decision 14.171, no retry in sync: a SIMPLE call hands each projector
/// it names its own events once, in the call. Its drive does not hand
/// them to it again, whether it answered or failed: a failed one fails the
/// call, its work owed, so a call waits at most one deadline; the table's
/// next event hands it the owed event. The view is named and fails: the
/// call's drive, which also hands the player's SatDown, never hands it
/// the table's Seated a second time.
#[tokio::test]
async fn a_simple_calls_drive_never_hands_a_named_projector_its_events_again() {
    let (store, view) = (MemoryStore::new(), View::default());
    let app = sync_inline(&store, &view).await;
    let named = [VIEW.to_string()];
    view.failing.store(true, Ordering::SeqCst);
    let at = sampled(1);
    let failed = app.handle_sync(send("table", 1, "test.table.v1.Seat"), &named, &at);
    assert!(
        failed.await.is_err(),
        "the named projector's failure is the call's"
    );
    let seated = |seen: &[String]| seen.iter().filter(|t| *t == SEATED).count();
    assert_eq!(seated(&view.seen()), 1, "handed once: {:?}", view.seen());

    view.failing.store(false, Ordering::SeqCst);
    view.seen.lock().unwrap().clear();
    let at = sampled(2);
    let answered = app.handle_sync(send("table", 2, "test.table.v1.Seat"), &named, &at);
    answered.await.expect("projected");
    let seen = view.seen();
    // The call hands the named view the table from its position: the owed
    // Seated, then the call's own; its drive hands neither again.
    assert_eq!(seated(&seen), 2, "the owed, then the call's: {seen:?}");
    drop(app.shutdown().await);
}
