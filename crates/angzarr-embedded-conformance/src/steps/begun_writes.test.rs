//! concurrency.feature's call cut short once its write has begun (C-1125): the
//! App's call waits where it hands its write to the store, until the When
//! has cut it.

use std::sync::mpsc;
use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_ports::faulty::At;
use angzarr_embedded::angzarr_router::page_event;
use angzarr_embedded::testing::Fault;
use angzarr_embedded::Input;
use tokio::task::{JoinError, JoinHandle};

use crate::tests::answer::Answered;
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::hosted::{called, until, SAFETY_NET};
use crate::tests::messages::{message, pages};
use crate::tests::policy::bare;
use crate::tests::world::Coordinator;

/// The cut at the caller's deadline, which is [`WITHIN`] of its call: under the
/// time that the App gives a call.
const DEADLINE: &str = "the caller's deadline passes";
pub(crate) const WITHIN: Duration = Duration::from_secs(20);

/// What the caller's call came to: its answer, or that it was dropped.
type Called = Result<Answered, JoinError>;

/// The call in hand, and what lets its write go on.
pub(crate) struct Begun {
    call: JoinHandle<Answered>,
    goes_on: mpsc::Sender<()>,
}

/// The caller's AddItem, sent, and held where the store is handed its write.
fn write_begun(w: &mut Coordinator) {
    let order = w.order();
    let input = message(w, "a client's AddItem command", &order, None);
    w.said.message = Some(input.clone());
    // The one row whose caller has a deadline, which the server that he calls
    // keeps.
    let served = (w.row["cut"] == DEADLINE).then(|| w.client("order", "AddItem"));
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
    let call = match (served, input) {
        (Some(client), Input::Command(book)) => {
            let call = client.sends(running, book, WITHIN);
            running.begin(async move {
                let answered = call.await.expect("the call ends");
                drop(client);
                Answered::of_status(&answered.expect_err("it fails"))
            })
        }
        (_, input) => {
            let call = called(Arc::clone(&running.app), input, sampled);
            running.begin(async move { Answered::of(&logged.during(call).await) })
        }
    };
    (begun.recv_timeout(SAFETY_NET)).expect("the write begins");
    w.apps.begun = Some(Begun { call, goes_on });
}

/// The call cut as `cut` says, and what its caller was answered, if anything.
fn cut(w: &mut Coordinator, cut: &str) {
    let Begun { call, goes_on } = w.apps.begun.take().expect("a write begun");
    let tries = w.retry.max_retries;
    let clock = Arc::clone(&w.hosted().clock);
    let running = w.started();
    match cut {
        "the caller drops the call" => call.abort(),
        DEADLINE => clock.advance_ending(WITHIN),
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
        Ok(answer) => w.said.told = Some(answer),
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
        r"^(the caller's deadline passes|the caller drops the call|the store takes the write, and its connection breaks before it says so)$",
        |w, c| {
            cut(w, c.text(0));
            done()
        },
    ),
    then(
        r"^the AddItem command's ItemAdded event is persisted at sequence 3$",
        |w, _| {
            // Whoever completes the write of a caller who has left, he does not wait
            // for it.
            until("the write is completed", || w.pages(&w.order()).len() > 3);
            let pages = w.pages(&w.order());
            let new = pages[3..].iter().filter_map(page_event).map(bare);
            assert_eq!(new.collect::<Vec<_>>(), ["ItemAdded"], "{pages:?}");
            done()
        },
    ),
    then(
        r"^the caller is not answered the decision, nor told that nothing was recorded$",
        |w, _| {
            let reason = match w.row["cut"].as_str() {
                DEADLINE => Some("ANGZARR_REASON_DEADLINE_PASSED"),
                "the caller drops the call" => None,
                _ => Some("ANGZARR_REASON_STORE_UNAVAILABLE"),
            };
            let told = w.said.told.as_ref();
            assert_eq!(told.and_then(Answered::reason), reason, "{told:?}");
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
