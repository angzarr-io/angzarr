//! What gives the event of a dead letter again though nobody asks: a start, and the look for
//! what a copy that is gone left. The clock is tokio's, stopped: it moves only when every
//! task waits.

use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::faulty::FaultyStore;

use super::EVERY;
use crate::event_handler::tests::{bug, Scripted, World, PROJECTOR};
use crate::DeadLetterStore as _;

/// A view that failed on the account's only event, whose dead letter was given again by a
/// program that ended then: nothing else says that anything waits.
async fn cut_off() -> (Scripted, World) {
    let view = Scripted::failing([bug()]);
    let world = World::projecting(&view);
    let handlers = world.running().await;
    world.commit(1).await;
    handlers.quiet().await;
    drop(handlers);
    world.was_without(PROJECTOR).await;
    gives_again(&view, &world).await;
    (view, world)
}

async fn gives_again(view: &Scripted, world: &World) {
    view.0.lock().unwrap().handed.clear();
    let letter = crate::toys::one_letter(&*world.store);
    let given = world.store.give_again(letter.id, letter.failure.at).await;
    assert_eq!(given, Ok(true));
}

/// Why (C-2633): the operator was told that the event is given again, and it is on no list
/// any more. Not given at the start, it is lost with nobody told; so a store that cannot be
/// read at that moment must not end it either.
#[tokio::test(start_paused = true)]
async fn a_start_gives_again_what_was_given_as_the_program_ended() {
    for fails in [0, 3] {
        let (view, world) = cut_off().await;
        let store = Arc::new(FaultyStore::new(Arc::clone(&world.store)));
        store.fail_given_again_reads(fails);
        let handlers = world.running_over(&store).await;
        handlers.quiet().await;
        assert_eq!((view.handed(), world.position(PROJECTOR)), (vec![0], 1));
        let left = world.store.letters_given_again(None, None, None, 9).await;
        assert_eq!((left, world.letters()), (Ok(vec![]), vec![]));
        // Nobody else uses the store: it is looked at once.
        let read = store.given_again_reads();
        tokio::time::sleep(EVERY * 9).await;
        assert_eq!(store.given_again_reads(), read);
    }
}

/// Why (C-2636): a copy put it back and is gone for good, and its stream is quiet. One look
/// alone may see what that copy is only now at work on, so the second takes it up.
#[tokio::test(start_paused = true)]
async fn what_a_copy_that_is_gone_gave_again_is_taken_up_at_the_second_look() {
    let view = Scripted::failing([bug()]);
    let world = World::projecting(&view);
    let store = Arc::new(FaultyStore::new(Arc::clone(&world.store)).shared());
    let handlers = world.running_over(&store).await;
    world.commit(1).await;
    handlers.quiet().await;
    world.was_without(PROJECTOR).await;
    gives_again(&view, &world).await;

    tokio::time::sleep(EVERY + Duration::from_secs(1)).await;
    assert_eq!(view.handed(), [0; 0], "seen once");
    tokio::time::sleep(EVERY).await;
    assert_eq!((view.handed(), world.position(PROJECTOR)), (vec![0], 1));
}
