//! What a step left owed in the outbox, relayed: an entry that does not
//! decode, and a command whose target had moved past the sequence it
//! expected. What else a relay comes to is a served step's
//! (`served.test.rs`).

use std::sync::{Arc, Mutex};

use crate::angzarr_router::cpb::Output;
use crate::angzarr_router::error::Bug;
use crate::markup::{PolicyContext, Received, RefusedBy, TypeName};
use crate::testing::{Attended, Logged};
use crate::toys::prelude::*;
use crate::toys::{
    account, at, cover, ledger, ledger_root, opened, registry, Account, AccountFact,
};
use crate::v1::{CommandBook, Cover, EventRef, Sequence};
use crate::{EventStore as _, Kernel, OutboxEntry, Payload as _, Refused, Settings, Write};

/// The bytes of `owner`'s owed command that no build decodes, written past
/// `trigger`.
fn corrupt(owner: &str, trigger: EventRef) -> OutboxEntry {
    OutboxEntry {
        id: angzarr_ports::Uuid::from_bytes([7; 16]),
        origin: owner.to_string(),
        message: crate::Any {
            type_url: format!("/{}", <CommandBook as prost::Name>::full_name()),
            value: vec![0xff, 0xff, 0xff].into(),
        },
        edition: None,
        trigger,
    }
}

/// `owner`'s owed entries, relayed at a start, no bytes of which decode:
/// what was logged under the relay's target.
fn relayed_undecodable(trigger: EventRef) -> Vec<crate::testing::LoggedEvent> {
    let store = MemoryStore::new();
    let served = Arc::new(crate::toys::serving(crate::toys::Bookkeeping));
    opened(&store, &Arc::new(registry()), 1, 0);
    let entry = corrupt("bookkeeping", trigger);
    let owed = Write {
        outbox: std::slice::from_ref(&entry),
        ..Write::by("bookkeeping")
    };
    store.write(owed).ready().unwrap();
    let log = Arc::new(crate::MemoryDeadLetters::new());
    let kernel = Kernel::new(Settings::new(served.clone()).log_with(log.clone()));
    let owner = served.all_policies().next().expect("a policy");
    let logged = Logged::new();
    let relayed = logged.during(kernel.relay_served(&store, owner, at(9)));
    assert_eq!(relayed.ready(), Ok(()), "a start goes on");
    let pending = crate::Outbox::pending(&store, 10).ready().unwrap();
    assert!(pending.is_empty(), "cleared, or every start meets it again");
    let kept = crate::DeadLetterStore::kept_letters(&store, None, 10).ready();
    assert_eq!(kept.unwrap(), [], "no letter: there is nothing to replay");
    assert!(log.letters().is_empty(), "nor one alerted");
    logged.of(crate::log::RELAY)
}

/// An outbox entry whose bytes do not decode is lost work with no letter to
/// find it by, so its log line is all an operator has: at error, naming the
/// policy, the event it was written past, its id and why. Guards it dropped
/// with no trace, or kept owed and met again at every start.
#[test]
fn an_owed_entry_that_does_not_decode_is_logged_and_cleared() {
    let lines = relayed_undecodable(EventRef {
        stream: Some(cover("account", 1)),
        sequence: Some(Sequence::at(1)),
    });
    let [line] = lines.as_slice() else {
        panic!("one line: {lines:?}");
    };
    assert_eq!(line.level, tracing::Level::ERROR);
    assert_eq!(line.field("component"), Some("bookkeeping"));
    assert_eq!(
        line.field("stream"),
        Some(crate::error::cover_text(&cover("account", 1)).as_str())
    );
    assert_eq!(line.field("sequence"), Some("1"));
    assert_eq!(
        line.field("entry"),
        Some("07070707-0707-0707-0707-070707070707")
    );
    assert_eq!(
        line.field("reason"),
        Some("ANGZARR_REASON_PAYLOAD_UNDECODABLE")
    );
}

/// An entry kept with no trigger on record that does not decode is logged
/// and cleared all the same: a store that answered its empty trigger with
/// an error would retry, for ever, bytes that never decode.
#[test]
fn an_owed_entry_with_no_trigger_that_does_not_decode_is_logged_and_cleared() {
    assert_eq!(relayed_undecodable(EventRef::default()).len(), 1);
}

/// A policy of the account whose record expects the ledger at sequence 5,
/// which it is not at; told that it has moved, it pays the account 0 cents.
#[derive(Clone, Default)]
struct Expecting(Arc<Mutex<Vec<RefusedBy>>>);

impl crate::Policy for Expecting {
    type Sources = Account;

    fn on_event(
        &self,
        event: &Received<'_>,
        _: &PolicyContext,
    ) -> Result<Option<Vec<Output>>, Bug> {
        if crate::type_name(&event.any().type_url) != "toy.account.v1.Opened" {
            return Ok(None);
        }
        let record = crate::pack(&ledger::Record {
            source_sequence: 0,
            cents: 1,
        });
        Ok(Some(vec![Output {
            expected_sequence: Some(Sequence::at(5)),
            ..crate::angzarr_router::policy::command(Some(ledger_root()), record)
        }]))
    }

    fn on_refused(&self, refused: &Refused, by: &RefusedBy) -> Result<Vec<Output>, Bug> {
        self.0.lock().unwrap().push(by.clone());
        Ok(vec![crate::angzarr_router::policy::fact(
            Some(refused.source_root()),
            AccountFact::PaymentReceived(0).to_any(),
        )])
    }
}

impl crate::toys::DeclaredPolicy for Expecting {
    const NAME: &'static str = "expecting";
    const SENDS: &'static [TypeName] = &[
        TypeName::of::<ledger::Record>(),
        TypeName::of::<account::fact::PaymentReceived>(),
    ];
}

/// A command whose target is not at the sequence it stated decides nothing
/// and comes back to its policy's callback, once, saying what was expected
/// and what was found (decision 14.196); the callback's answer lands on the
/// stream that triggered it. Guards it dead-lettered as a refusal nobody
/// made, sent again for ever, or handed on as a refusal with no object.
#[test]
fn a_command_whose_target_moved_comes_back_to_the_policys_callback_once() {
    let store = MemoryStore::new();
    let expecting = Expecting::default();
    let served = Arc::new(crate::toys::serving(expecting.clone()));
    let log = Arc::new(crate::MemoryDeadLetters::new());
    let kernel = Kernel::new(Settings::new(served.clone()).log_with(log.clone()));
    opened(&store, &Arc::new(registry()), 1, 0);
    let account = cover("account", 1);
    let before = pages(&store, &account).len();
    let attended = Attended::new(kernel);
    let handed = attended.told_of(&store, std::slice::from_ref(&account));
    handed.ready().unwrap();
    let moved = RefusedBy::Moved {
        expected: Sequence::at(5),
        actual: Sequence::at(0),
    };
    assert_eq!(*expecting.0.lock().unwrap(), [moved]);
    let ledger = Cover {
        aggregate: "ledger".to_string(),
        root: Some(ledger_root()),
        edition: None,
    };
    assert_eq!(pages(&store, &ledger), [], "nothing decided");
    assert_eq!(pages(&store, &account).len(), before + 1, "answered once");
    assert!(log.letters().is_empty(), "{:?}", log.lines());
}
