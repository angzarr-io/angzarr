//! A command whose refusal was compensated is not sent again
//! (HANDLER-REFUSED-002): the stream of its event is the saga log, and is looked
//! in before the command is sent, but only for an event that may have been
//! handled before.
//!
//! Each crash here is put where it hurts, by a store or a target that answers no
//! more from a certain write on. The target would take the command afterwards.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use super::direct_tests::{does, noted, notes, Does, Rule, World, POLICY};
use crate::toys::cover;
use angzarr_ports::faulty::{At, Fault};
use angzarr_proto_transport_distributed::v1::replay_dead_letters_request::Which;
use angzarr_proto_transport_distributed::v1::CatchUpOutcome;

/// The policy, and the same as a reactor, that answers the event 10 with a
/// command to stock 7 and a note in stock 9, and a refusal with `compensation`;
/// and how often each was told of one.
fn both(compensation: fn() -> Option<crate::Any>) -> [(Rule, Arc<AtomicUsize>); 2] {
    [false, true].map(|reactor| {
        let told = Arc::new(AtomicUsize::new(0));
        let heard = Arc::clone(&told);
        let rule = Rule::new((POLICY, "order"), |value, _| match value {
            10 => vec![does("stock", 7, value), notes("stock", 9, value)],
            _ => Vec::new(),
        });
        let rule = rule.refused(move |_| {
            heard.fetch_add(1, Ordering::SeqCst);
            compensation()
        });
        match reactor {
            true => (rule.reactor(), told),
            false => (rule, told),
        }
    })
}

/// The command stood by its compensation: it reached stock 7 once, nobody was
/// told of a second refusal, and all else of the event is done.
fn stands_once(world: &World, told: &AtomicUsize, order: &[u64]) {
    assert_eq!(world.desk.reached(&cover("stock", 7)).len(), 1, "sent once");
    assert_eq!(told.load(Ordering::SeqCst), 1, "told once");
    assert_eq!(world.recorded("stock", 7), [0; 0]);
    assert_eq!(world.recorded("stock", 9), [10]);
    assert_eq!(world.recorded("order", 1), order);
    assert_eq!(world.stands_at(1), order.len() as u64);
    assert_eq!(world.letters(), []);
}

/// Why (C-2252, first row): the compensation is saved and the process dies before
/// the event counts as handled. The stock could take the command by now: then the
/// hold and its decline would both stand.
#[tokio::test(start_paused = true)]
async fn a_compensated_command_is_not_sent_again_after_a_crash() {
    for (rule, told) in both(|| noted(99)) {
        let world = World::of([rule]);
        world.desk.answers(&cover("stock", 7), [Does::Refuses]);
        world.records("order", 1, 10).await;
        let live = world.started().await;
        // The compensation and the note land, and no write after them: the
        // position's.
        let mut faults = vec![Fault::Sound; 2];
        faults.extend(std::iter::repeat_n(Fault::Unavailable, 9));
        world.store.fail(faults);
        (world.catches_up(1).await).expect_err("the store is away");
        assert_eq!(world.recorded("order", 1), [10, 99]);
        assert_eq!(world.stands_at(1), 0, "and nothing says so");
        live.crash().await;
        world.store.fail([]);

        let live = world.started().await;
        world.records("order", 1, 11).await;
        live.quiet().await;
        stands_once(&world, &told, &[10, 99, 11]);
    }
}

/// Why (C-2252, second row): the event's other message cannot be delivered, so the
/// event is a dead letter though its command was refused and compensated. An
/// operator who puts it back later must not have the command decided once more.
#[tokio::test(start_paused = true)]
async fn a_compensated_command_is_not_sent_again_with_its_dead_letter() {
    for (rule, told) in both(|| noted(99)) {
        let world = World::of([rule]);
        world.desk.answers(&cover("stock", 7), [Does::Refuses]);
        // For the event's own commit, and for its compensation's.
        world.desk.answers(&cover("stock", 9), [Does::Late; 2]);
        let live = world.started().await;
        world.records("order", 1, 10).await;
        live.quiet().await;
        assert_eq!(world.letter().0, 0);

        let which = Some(Which::Handler(POLICY.to_string()));
        let mut back = (world.kernel.put_back(&*world.store, which).await).expect("put back");
        while let Some(one) = back.next().await {
            one.expect("told of");
        }
        // The compensation's event waited behind it, and follows.
        live.quiet().await;
        stands_once(&world, &told, &[10, 99]);
    }
}

/// Why (ruling 528): the position could not be saved for a moment, and nothing
/// crashed. The hub gives the event again from memory, with no read that would
/// say that it is not new.
#[tokio::test(start_paused = true)]
async fn a_compensated_command_is_not_sent_again_by_the_next_try() {
    for (rule, told) in both(|| noted(99)) {
        let world = World::of([rule]);
        world.desk.answers(&cover("stock", 7), [Does::Refuses]);
        let live = world.started().await;
        world.records("order", 1, 10).await;
        world
            .store
            .fail([Fault::Sound, Fault::Sound, Fault::Unavailable]);
        live.quiet().await;
        assert_eq!(world.asked(POLICY), [10, 10, 99], "handed again");
        stands_once(&world, &told, &[10, 99]);
    }
}

/// Why (C-2299): nobody has acted on the refusal, so nothing contradicts an
/// acceptance, and the command is decided as things stand, under its own id. A
/// search that found something here would drop a command that nobody declined.
#[tokio::test(start_paused = true)]
async fn a_refused_command_that_nobody_compensated_is_decided_afresh() {
    /// Where the crash finds the refusal.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Before {
        NotAnswered,
        AnsweredNothing,
        NotRecorded,
    }
    use Before::{AnsweredNothing, NotAnswered, NotRecorded};
    for before in [NotAnswered, AnsweredNothing, NotRecorded] {
        let compensation = match before {
            AnsweredNothing => || None,
            NotAnswered | NotRecorded => || noted(99),
        };
        for (rule, _) in both(compensation) {
            let rule = match before {
                NotAnswered => rule.never_told(),
                AnsweredNothing | NotRecorded => rule,
            };
            let world = World::of([rule]);
            world.desk.answers(&cover("stock", 7), [Does::Refuses]);
            match before {
                NotRecorded => (world.desk).answers(&cover("order", 1), [Does::Takes, Does::Hangs]),
                AnsweredNothing => world.desk.answers(&cover("stock", 9), [Does::Hangs]),
                NotAnswered => {}
            }
            let live = world.started().await;
            world.records("order", 1, 10).await;
            live.stuck().await;
            assert_eq!(world.recorded("order", 1), [10], "{before:?}");
            live.crash().await;
            world.desk.answers(&cover("order", 1), []);

            let live = world.started().await;
            world.records("order", 1, 11).await;
            live.quiet().await;
            let sent = world.desk.reached(&cover("stock", 7));
            assert_eq!(sent.len(), 2, "{before:?}: decided again");
            assert_eq!(sent[0].id, sent[1].id, "{before:?}: under its id");
            assert_eq!(world.recorded("stock", 7), [10], "{before:?}: once");
            assert_eq!(world.recorded("order", 1), [10, 11], "{before:?}");
            assert_eq!(world.stands_at(1), 2, "{before:?}");
        }
    }
}

/// Why (rulings 442, 528): the store is not to be asked something for every
/// command of every event. The one lookup of an event that came with its commit
/// is its target's own, for a repeat; where the event was read, one more is made
/// for each of the two facts that the policy could have compensated with.
#[tokio::test(start_paused = true)]
async fn only_an_event_that_was_read_has_its_command_looked_up() {
    for (missed, lookups) in [(false, 1), (true, 1 + 2)] {
        let rule = Rule::new((POLICY, "order"), |value, _| vec![does("stock", 7, value)]);
        let world = World::of([rule]);
        let started = match missed {
            true => None,
            false => Some(world.started().await),
        };
        world.records("order", 1, 10).await;
        let looked = Arc::new(AtomicUsize::new(0));
        for nth in 1..=9 {
            let looked = Arc::clone(&looked);
            (world.store).before_nth(At::Lookup, nth, move |_| {
                looked.fetch_add(1, Ordering::SeqCst);
            });
        }
        let live = match started {
            Some(live) => live,
            None => world.started().await,
        };
        match missed {
            true => assert_eq!(world.caught_up(1).await, CatchUpOutcome::CaughtUp),
            false => live.quiet().await,
        }
        assert_eq!(world.recorded("stock", 7), [10]);
        assert_eq!(looked.load(Ordering::SeqCst), lookups, "missed: {missed}");
    }
}
