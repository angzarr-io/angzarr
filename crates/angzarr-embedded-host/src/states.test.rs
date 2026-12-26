//! An application reads its aggregates' states, and decides from them,
//! through the App alone.

use std::sync::Arc;

use angzarr_embedded::testing::block_on_ready;
use angzarr_embedded::v1::Uuid;
use angzarr_embedded::{Answer, Kernel, Settings, State as _};
use angzarr_ports::memory::MemoryStore;

use crate::tally::{add, adding, registry, stream, Tally, TallyCommand, NOW};
use crate::App;

/// The command id `n`.
fn id(n: u128) -> Uuid {
    Uuid::from_bytes(n.to_be_bytes())
}

/// An App of the tally over a new store, `adds` made to it: each a root, a
/// command id and how many ones.
async fn counting(adds: &[(u128, u128, u32)]) -> App<Arc<MemoryStore>> {
    let app = App::builder(
        Arc::new(MemoryStore::new()),
        registry(),
        crate::TokioTime::new(),
    )
    .spawn_on(crate::counted::current())
    .start()
    .await
    .expect("it starts");
    for (root, id, times) in adds {
        let added = app.handle(add(*root, *id, *times)).await;
        added.expect("handled");
    }
    app
}

/// WHY: a caller that shows or checks a stream's state before it acts needs
/// the state as a command would find it, and the head it holds at. A stream
/// nobody wrote to is a fresh state, never a failure.
#[tokio::test]
async fn a_stream_is_loaded_as_it_stands_with_its_head() {
    let app = counting(&[(1, 1, 2), (1, 2, 1)]).await;
    let (loaded, head) = app.load::<Tally>(&stream(1)).await.expect("loaded");
    assert_eq!((loaded.state().n, head), (3, 3));
    let (fresh, head) = app.load::<Tally>(&stream(2)).await.expect("loaded");
    assert_eq!((fresh.state().n, head), (0, 0), "nobody wrote to it");
}

/// WHY: a command made from a state must be decided on that state. One the
/// stream moved past is shaped again from what it is now: sent as first
/// shaped, it would double a count that is no longer there.
#[tokio::test]
async fn a_command_is_shaped_again_from_a_stream_that_moved() {
    let app = counting(&[(1, 1, 2)]).await;
    let store = app.store().clone();
    let elsewhere = Kernel::new(Settings::new(registry()));
    let mut seen = Vec::new();
    let double = |state: &Tally| {
        seen.push(state.n);
        if seen.len() == 1 {
            let one = elsewhere.handle_any(&store, add(1, 9, 1), NOW);
            block_on_ready(one).expect("another writer's");
        }
        (Some(TallyCommand::Add(adding(1, state.n, 1))), state.n)
    };
    let (answer, shaped) = (app.handle_shaped::<Tally, _, _>(&stream(1), id(8), double))
        .await
        .expect("handled");
    assert!(matches!(answer, Some(Answer::Accepted(_))), "{answer:?}");
    assert_eq!((seen.as_slice(), shaped), ([2, 3].as_slice(), 3));
    let (loaded, _) = app.load::<Tally>(&stream(1)).await.unwrap();
    assert_eq!(loaded.state().n, 6);
}

/// WHY: a caller that finds nothing to do sends nothing, and still has what
/// it learnt from the state.
#[tokio::test]
async fn a_shape_that_makes_no_command_sends_none() {
    let app = counting(&[(1, 1, 2)]).await;
    let none = |state: &Tally| (None::<TallyCommand>, state.n);
    let (answer, seen) = (app.handle_shaped::<Tally, _, _>(&stream(1), id(8), none))
        .await
        .expect("nothing to refuse");
    assert!(answer.is_none(), "{answer:?}");
    assert_eq!(seen, 2);
    let events = app.events(&stream(1)).await.unwrap();
    assert_eq!(events.len(), 2, "nothing was sent");
}

/// WHY: a store that crossed a schema is held to what it folded to before,
/// stream by stream: one left out would hide the damage.
#[tokio::test]
async fn every_stream_is_folded_with_its_head_and_state() {
    let app = counting(&[(1, 1, 2), (2, 2, 1)]).await;
    let digest = app.fold_digest::<Tally>().await.expect("folded");
    let folded: Vec<_> = (digest.into_iter())
        .map(|one| (one.cover, one.head, one.state))
        .collect();
    let count = |n| {
        Tally { n }
            .snapshot()
            .map(|count| angzarr_embedded::pack(&count))
    };
    assert_eq!(folded, [(stream(1), 2, count(2)), (stream(2), 1, count(1))]);
}
