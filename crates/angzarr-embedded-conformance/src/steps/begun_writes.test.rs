//! concurrency.feature's call cut short once its write has begun (C-1125): the
//! App's call waits where it hands its write to the store, until the When
//! has cut it.

use std::sync::mpsc;
use std::sync::Arc;

use angzarr_embedded::angzarr_ports::faulty::At;
use angzarr_embedded::angzarr_router::page_event;
use angzarr_embedded::testing::Fault;
use angzarr_embedded::{Answer, Failure};
use tokio::task::{JoinError, JoinHandle};

use crate::tests::answer::Answered;
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::hosted::{called, SAFETY_NET};
use crate::tests::messages::{message, pages};
use crate::tests::policy::bare;
use crate::tests::world::Coordinator;

/// What the caller's call came to: its answer, or that it was dropped.
type Called = Result<Result<Answer, Failure<std::convert::Infallible>>, JoinError>;

/// The call in hand, and what lets its write go on.
pub(crate) struct Begun {
    call: JoinHandle<Result<Answer, Failure<std::convert::Infallible>>>,
    goes_on: mpsc::Sender<()>,
}

/// The caller's AddItem, sent, and held where the store is handed its write.
fn write_begun(w: &mut Coordinator) {
    let order = w.order();
    let input = message(w, "a client's AddItem command", &order, None);
    w.said.message = Some(input.clone());
    let sampled = w.sampled_now();
    let logged = w.logged.clone();
    let running = w.started();
    let (reached, begun) = mpsc::channel();
    let (goes_on, held) = mpsc::channel();
    running.store.before(At::Write, move |_| {
        reached.send(()).expect("the step waits");
        // Ended too if the step is gone.
        let _gone = held.recv_timeout(SAFETY_NET);
    });
    let call = called(Arc::clone(&running.app), input, sampled);
    let call = running.begin(async move { logged.during(call).await });
    (begun.recv_timeout(SAFETY_NET)).expect("the write begins");
    w.apps.begun = Some(Begun { call, goes_on });
}

/// The call cut as `cut` says, and what its caller was answered, if anything.
fn cut(w: &mut Coordinator, cut: &str) {
    let Begun { call, goes_on } = w.apps.begun.take().expect("a write begun");
    let tries = w.retry.max_retries;
    let running = w.started();
    match cut {
        "the caller drops the call" => call.abort(),
        // Broken for as long as the call tries: what it reads, to see what
        // became of the write, fails as well.
        _ => {
            running.store.fail([Fault::LandsThenFails]);
            for read in 1..=tries {
                running.store.fail_read(read);
            }
        }
    }
    goes_on.send(()).expect("the write is held");
    let ended: Called = running.block_on("the call", call);
    match ended {
        Ok(answer) => {
            let input = w.said.message.clone().expect("the command");
            w.handled.push((input, answer));
        }
        Err(dropped) => assert!(dropped.is_cancelled(), "{dropped}"),
    }
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^a caller's AddItem command for order "([\w-]+)", with its own command_id, whose write has begun$"#,
        |w, c| {
            w.speak_of(c.text(0));
            write_begun(w);
            done()
        },
    ),
    when(
        r"^(the caller drops the call|the store takes the write, and its connection breaks before it says so)$",
        |w, c| {
            cut(w, c.text(0));
            done()
        },
    ),
    then(
        r"^the AddItem command's ItemAdded event is persisted at sequence 3$",
        |w, _| {
            let pages = w.pages(&w.order());
            let new = pages[3..].iter().filter_map(page_event).map(bare);
            assert_eq!(new.collect::<Vec<_>>(), ["ItemAdded"], "{pages:?}");
            done()
        },
    ),
    then(
        r"^the caller is not answered the decision, nor told that nothing was recorded$",
        |w, _| {
            if let Some((_, result)) = w.handled.last() {
                let answer = Answered::of(result);
                let reason = Some("ANGZARR_REASON_STORE_UNAVAILABLE");
                assert_eq!(answer.reason(), reason, "{answer:?}");
            }
            done()
        },
    ),
    then(
        r"^a resend of it with the same command_id is answered accepted, holding the same ItemAdded event with delivery DUPLICATE$",
        |w, _| {
            Box::pin(async move {
                let message = w.said.message.clone().expect("the command");
                let stored = w.pages(&w.order());
                w.handle(message).await;
                let answer = w.answer();
                assert_eq!(answer.delivery(), Some("DUPLICATE"), "{answer:?}");
                let (_, answered) = w.handled.last().expect("an answer");
                assert_eq!(pages(answered), stored[3..]);
                assert_eq!(w.pages(&w.order()), stored, "nothing more is recorded");
            })
        },
    ),
];
