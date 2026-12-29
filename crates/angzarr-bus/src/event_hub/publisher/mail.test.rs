//! What is kept of the streams that have something for the broker, and what is not.

use std::sync::Arc;

use angzarr_ports::Touched;
use angzarr_proto::v1::{event_page, EventPage};

use super::{Left, Mail, Sent, KEPT};
use crate::event_hub::fixture::{event, key, ledger};

/// The event at `sequence`, of `bytes`.
fn sized(sequence: u64, bytes: usize) -> EventPage {
    let mut page = event(sequence);
    if let Some(event_page::Body::Event(any)) = &mut page.body {
        any.value = vec![0; bytes].into();
    }
    page
}

fn taken(taken: &[u64]) -> Sent {
    Sent {
        taken: taken.to_vec(),
        ..Sent::default()
    }
}

/// Why: in an outage the events of every stream would gather in memory. Past a limit they are
/// not kept, and the store is asked for them; what is sent makes room again, or nothing would
/// come from memory for the rest of the process's life.
#[test]
fn what_is_kept_has_a_limit_and_what_is_past_it_is_asked_for() {
    let mut mail = Mail::default();
    let half = KEPT / 2;
    mail.told(&key(1), &Touched::wrote(ledger(1), &[sized(0, half)]));
    mail.told(&key(2), &Touched::wrote(ledger(2), &[sized(0, half)]));
    let page = mail.page(&key(1)).ok().expect("kept");
    assert_eq!(page.events, [0]);
    let ask = mail.page(&key(2)).expect_err("not kept");
    assert_eq!(ask.from, 0);

    mail.gone(&key(1), &[0]);
    assert_eq!(mail.end(&key(1), &page, taken(&[0])), Left::Nothing);
    assert!(!mail.has(&key(1)), "nothing is left of it");
    assert!(mail.keep(&key(2), &Arc::new(sized(0, half))));
}

/// Why: a stream on which nothing waits any more must cost nothing, or a process that has written
/// to a million streams would remember each. One that the store is yet to be asked about is not
/// at rest.
#[test]
fn a_stream_at_rest_leaves_nothing() {
    let mut mail = Mail::default();
    mail.told(&key(1), &Touched::at(ledger(1), 0));
    let ask = mail.page(&key(1)).expect_err("only the store knows");
    // Told of again meanwhile: this answer does not cover it.
    mail.told(&key(1), &Touched::at(ledger(1), 0));
    let page = mail.answered(&key(1), ask, vec![]);
    assert_eq!(mail.end(&key(1), &page, taken(&[])), Left::Nothing);
    assert!(mail.has(&key(1)), "it is to be asked again");
    let ask = mail.page(&key(1)).expect_err("only the store knows");
    let page = mail.answered(&key(1), ask, vec![]);
    assert_eq!(mail.end(&key(1), &page, taken(&[])), Left::Nothing);
    assert!(!mail.has(&key(1)));
}
