//! What is kept of the streams that have something for the broker, and what is not.

use std::sync::Arc;

use angzarr_ports::Touched;
use angzarr_proto::v1::{event_page, EventPage};

use super::{Left, Mail, Sent, KEPT};
use crate::component::fixture::unreachable_target;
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
        refused: None,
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

/// Why (ruling 727): in an outage the looks do nothing, or each copy would take up what every
/// other waits to send. One event that the broker never takes is no outage: a copy that took it
/// for one would look for nothing as long as that waits, which may be for ever.
#[test]
fn an_event_that_is_refused_while_others_go_through_is_no_outage() {
    let refused = |at: u64, taken: &[u64]| Sent {
        taken: taken.to_vec(),
        refused: Some((at, unreachable_target())),
    };
    let mut mail = Mail::default();
    let turn = |mail: &mut Mail, root: u8, sent: Sent| {
        mail.told(
            &key(root),
            &Touched::wrote(ledger(root), &[event(4), event(5)]),
        );
        let page = mail.page(&key(root)).ok().expect("kept");
        mail.gone(&key(root), &sent.taken);
        mail.end(&key(root), &page, sent);
        mail.is_away()
    };
    assert!(turn(&mut mail, 1, refused(5, &[])));
    assert!(turn(&mut mail, 1, refused(5, &[])), "nothing else is known");
    assert!(!turn(&mut mail, 2, taken(&[5])));
    assert!(!turn(&mut mail, 1, refused(5, &[])), "it alone is refused");
    assert!(turn(&mut mail, 3, refused(5, &[])), "another too");
    assert!(!turn(&mut mail, 3, refused(4, &[5])));
    assert!(!turn(&mut mail, 3, refused(4, &[])), "it alone is refused");
    // An outage that begins within a page.
    assert!(!turn(&mut mail, 4, refused(5, &[4])));
    assert!(turn(&mut mail, 4, refused(5, &[])));
}
