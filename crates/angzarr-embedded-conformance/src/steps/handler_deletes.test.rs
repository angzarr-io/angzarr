//! Streams that a policy or a reactor deletes: what goes before the delete,
//! what holds it back, and what its handler hears of it
//! (policy_addressing.feature, policy_facts.feature).

use std::sync::Arc;

use angzarr_embedded::angzarr_ports::tombstone;
use angzarr_embedded::v1::{event_meta::Causation, Cover, DeleteStreamRequest, EventRef, Sequence};
use angzarr_proto_transport_distributed::v1::replay_dead_letters_request::Which;

use crate::tests::answer::Answered;
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::catch_up::Yielding;
use crate::tests::dead_letter_queue::puts_back;
use crate::tests::deletes::{deletes, is_gone};
use crate::tests::ended_streams::ends;
use crate::tests::failed_messages::{away, goes_on, waits};
use crate::tests::on_tasks::starts_again;
use crate::tests::over::names_each;
use crate::tests::policies::{also_sends, last_policy, reaction, reacts, Header};
use crate::tests::policy::{bare, locked, Reaction, Root, Script, Translation};
use crate::tests::policy_facts::{reached, the_events_letter};
use crate::tests::world::{root, Coordinator, Remote};

/// The event of a customer that its handler answers with a delete.
const EXPIRED: &str = "ContractExpired";

/// The command sent beside the delete, and the account it is for.
const CLOSE: &str = "CloseAccount";
const ACCOUNT: &str = "acct-1";

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // C-1437, C-1724, C-2292
    given(
        r#"^(?:a|the) (policy|reactor) "(\w+)", which declares that it sends deletes, answers a customer's "ContractExpired" with a delete of (?:(that same customer)|order "([\w-]+)") and a CloseAccount command for "billing"(?:, which (cannot be reached|refuses it))?$"#,
        |w, c| {
            let header = customers(c.arg(1), "billing");
            let target = match c.text(2) {
                "" => w.cover("order", c.text(3)),
                _ => customer(w),
            };
            // The delete named first: what goes last is no matter of order.
            reacts(w, &header, delete_on(EXPIRED, &target));
            let account = Root::Named(ACCOUNT.to_string());
            reacts(w, &header, reaction(EXPIRED, "billing", CLOSE, account));
            let def = w.policies.last_mut().expect("just added");
            def.reactor = c.text(0) == "reactor";
            locked(&def.script).sends_deletes = true;
            match c.text(4) {
                "cannot be reached" => reached(w, "billing", false),
                "refuses it" => {
                    w.business("billing").declare_refusal(CLOSE, "AccountBusy");
                    let busy = crate::tests::business::rejection("/billing.v1.", "AccountBusy");
                    w.business("billing")
                        .every(|answer| answer.refuse = Some(busy));
                }
                _ => {}
            }
            // What a delete that went astray would take.
            let bystanders = [w.cover("customer", "cust-2"), w.cover("order", "order-2")];
            for held in bystanders.iter().chain([&target]) {
                w.write(held, &["Noted"]);
            }
            done()
        },
    ),
    given(
        r#"^the policy "(\w+)", which declares that it sends deletes, answers a customer's "ContractExpired" with a delete of that same customer and a delete of order "([\w-]+)"$"#,
        |w, c| {
            let header = customers(c.arg(0), "order");
            // Its own named first: what goes last is no matter of order.
            for stream in [customer(w), w.cover("order", c.text(1))] {
                w.write(&stream, &["Noted"]);
                reacts(w, &header, delete_on(EXPIRED, &stream));
            }
            script(w).sends_deletes = true;
            done()
        },
    ),
    given(
        r"^its refusal callback compensates with a (\w+) fact$",
        |w, c| {
            let name = last_policy(w).name;
            also_sends(w, &name, "customer", c.text(0));
            script(w).translation = Some(Translation::Fact(c.arg(0)));
            done()
        },
    ),
    when(
        r#"^customer "cust-1" records "ContractExpired"$"#,
        |w, _| {
            Box::pin(async move {
                let crashes = w.row.get("outcome").is_some_and(|to| to.contains("crash"));
                match crashes {
                    true => crashed_before_the_delete(w).await,
                    false => expires(w, EXPIRED).await,
                }
            })
        },
    ),
    then(
        r#"^(?:"billing" handles CloseAccount|order "([\w-]+)" is deleted), and then customer "cust-1" is deleted, its delete naming that "ContractExpired" as its cause, and "(\w+)" is handed that delete$"#,
        |w, c| {
            let customer = customer(w);
            match c.text(0) {
                "" => closed_then_deleted(w, &customer),
                order => {
                    let order = w.cover("order", order);
                    assert!(is_gone(w, &order) && is_gone(w, &customer));
                    goes_before(w, &order, &customer);
                    assert_eq!(w.letters(), []);
                }
            }
            names_its_event(w, &customer);
            assert_eq!(w.position(c.text(1), &customer), 3, "past its delete");
            let handed = script(w).sources.pop().expect("handed");
            assert!(tombstone::is(&handed.pages[0]), "{handed:?}");
            done()
        },
    ),
    then(
        r#"^"billing" handles CloseAccount, and then order "([\w-]+)" is deleted, and no other stream is$"#,
        |w, c| {
            let order = w.cover("order", c.text(0));
            closed_then_deleted(w, &order);
            let others = [
                customer(w),
                w.cover("customer", "cust-2"),
                w.cover("order", "order-2"),
            ];
            for kept in others {
                assert!(!is_gone(w, &kept), "{kept:?}");
            }
            done()
        },
    ),
    then(
        r#"^"billing" handles CloseAccount, and the application crashes before the delete is sent; once it is started again, order "([\w-]+)" is deleted, and "billing" has handled CloseAccount once$"#,
        |w, c| {
            Box::pin(async move {
                let order = w.cover("order", c.text(0));
                assert_eq!((closed(w), is_gone(w, &order)), (1, false));
                starts_again(w);
                assert_eq!(w.letters(), []);
                assert_eq!((closed(w), is_gone(w, &order)), (1, true));
            })
        },
    ),
    // C-1724
    then(
        r#"^customer "cust-1" keeps its events, and no dead letter is written$"#,
        |w, _| {
            assert!(!is_gone(w, &customer(w)));
            assert_eq!(w.letters(), []);
            assert_eq!(closed(w), 0);
            done()
        },
    ),
    then(
        r#"^once "billing" can be reached, "billing" handles CloseAccount once, and then customer "cust-1" is deleted$"#,
        |w, _| {
            Box::pin(async move {
                reached(w, "billing", true);
                let customer = &customer(w);
                w.hears_of(std::slice::from_ref(customer)).await;
                assert_eq!((closed(w), is_gone(w, customer)), (1, true));
                assert_eq!(w.letters(), []);
            })
        },
    ),
    // C-2292
    then(
        r#"^"(\w+)" is handed the refusal, customer "cust-1" records the fact, and then customer "cust-1" is deleted$"#,
        |w, _| {
            assert_eq!(script(w).refusals.len(), 1);
            let customer = customer(w);
            fact_goes_before_the_delete(w, &customer);
            assert_eq!(closed(w), 0);
            done()
        },
    ),
    // C-2507
    given(
        r#"^the (policy|reactor) "(\w+)", which declares that it sends deletes, answers a customer's "ContractExpired" with a delete of order "([\w-]+)" and a CloseAccount command for "billing" "([\w-]+)", which was ended$"#,
        |w, c| {
            Box::pin(async move {
                let header = customers(c.arg(1), "billing");
                let order = w.cover("order", c.text(2));
                w.write(&order, &["Noted"]);
                reacts(w, &header, delete_on(EXPIRED, &order));
                let account = Root::Named(c.arg(3));
                reacts(w, &header, reaction(EXPIRED, "billing", CLOSE, account));
                let def = w.policies.last_mut().expect("just added");
                def.reactor = c.text(0) == "reactor";
                locked(&def.script).sends_deletes = true;
                let account = w.cover("billing", c.text(3));
                w.write(&account, &["AccountOpened"]);
                ends(w, &account).await;
            })
        },
    ),
    then(r#"^order "([\w-]+)" is deleted$"#, |w, c| {
        assert!(is_gone(w, &w.cover("order", c.text(0))));
        done()
    }),
    then(
        r#"^one dead letter holds the "(\w+)" event, with reason (\w+) naming "([\w-]+)" "([\w-]+)"$"#,
        |w, c| {
            the_events_letter(w, c.text(0), c.text(1));
            names_each(&w.letters()[0], &[(c.text(1), c.text(2), c.text(3))]);
            assert_eq!(w.position(&last_policy(w).name, &customer(w)), 1, "past it");
            done()
        },
    ),
    // C-1713
    given(
        r#"^a policy "(\w+)" answers a customer's "ContractExpired" with a delete of order "([\w-]+)", and (there is no such order|the order was deleted before|the order was ended|the process that holds the order cannot delete)$"#,
        |w, c| {
            Box::pin(async move {
                let order = w.cover("order", c.text(1));
                let header = customers(c.arg(0), "order");
                reacts(w, &header, delete_on(EXPIRED, &order));
                if c.text(2) == "there is no such order" {
                    return;
                }
                if c.text(2) == "the order was deleted before" {
                    w.write(&order, &["OrderPlaced"]);
                    return deletes(w, &order).await;
                }
                if c.text(2) == "the order was ended" {
                    w.write(&order, &["OrderPlaced"]);
                    return ends(w, &order).await;
                }
                let remote = Remote::holding(&order, &["OrderPlaced"]).of_a_plain_build();
                w.remotes.insert("order".to_string(), remote);
            })
        },
    ),
    then(
        r"^(the order is deleted, )?the event counts as handled, and nothing is dead-lettered$",
        |w, c| {
            assert!(c.text(0).is_empty() || is_gone(w, &w.order()));
            let name = last_policy(w).name;
            assert_eq!(w.position(&name, &customer(w)), 1);
            assert_eq!(w.letters(), []);
            done()
        },
    ),
    then(
        r#"^one dead letter holds the "ContractExpired" event, an alert is raised, and the order keeps its events$"#,
        |w, _| {
            the_events_letter(w, EXPIRED, "ANGZARR_REASON_DELETE_NOT_ENABLED");
            assert!(!w.alerts().is_empty(), "an alert");
            assert_eq!(w.position(&last_policy(w).name, &customer(w)), 0);
            let order = w.order();
            let theirs = &w.remotes["order"];
            assert_eq!(theirs.deletes().len(), 1, "asked of it, once");
            let kept = theirs.process().pages(&order);
            assert_eq!(kept.len(), 1);
            assert!(!tombstone::is(&kept[0]));
            done()
        },
    ),
    then(
        r#"^the business code of "(\w+)" is not called about the delete$"#,
        |w, _| {
            let script = script(w);
            assert_eq!(script.refusals, []);
            let handed = script.sources.iter().flat_map(|book| &book.pages);
            let handed: Vec<String> = handed
                .filter_map(angzarr_embedded::angzarr_router::page_event)
                .map(bare)
                .collect();
            assert_eq!(handed, [EXPIRED]);
            done()
        },
    ),
    // C-1726
    given(
        r#"^a policy "(\w+)" answers (\w+) with a delete of "inventory" "([\w-]+)", whose process cannot be reached$"#,
        |w, c| {
            let stock = w.cover("inventory", c.text(2));
            let header = Header {
                name: c.arg(0),
                input: "order".to_string(),
                output: "inventory".to_string(),
            };
            reacts(w, &header, delete_on(c.text(1), &stock));
            let remote = Remote::holding(&stock, &["StockAdded"]);
            let remote = remote.away(Some((root(c.text(2)), away())));
            w.remotes.insert("inventory".to_string(), remote);
            done()
        },
    ),
    when(
        r#"^order "([\w-]+)" records (\w+) and then (\w+)$"#,
        |w, c| {
            Box::pin(async move {
                let order = w.cover("order", c.text(0));
                for event in [c.text(1), c.text(2)] {
                    w.record(&order, event, None).await;
                }
            })
        },
    ),
    then(
        r#"^"inventory" "([\w-]+)" keeps its events, "\w+" is not handed (\w+), and no dead letter is written$"#,
        |w, c| {
            waits(w);
            let stock = w.cover("inventory", c.text(0));
            let kept = w.remotes["inventory"].process().pages(&stock);
            assert_eq!(kept.len(), 1);
            assert!(!tombstone::is(&kept[0]));
            assert!(!was_handed(w, c.text(1)));
            done()
        },
    ),
    then(
        r#"^once "inventory" can be reached, "inventory" "([\w-]+)" is deleted, and "\w+" is then handed (\w+)$"#,
        |w, c| {
            Box::pin(async move {
                let back = w.remotes.remove("inventory").expect("away").away(None);
                w.remotes.insert("inventory".to_string(), back.clone());
                goes_on(w).await;
                let stock = w.cover("inventory", c.text(0));
                let left = back.process().pages(&stock);
                assert!(
                    matches!(&left[..], [mark] if tombstone::is(mark)),
                    "{left:?}"
                );
                assert_eq!(w.letters(), []);
                assert!(was_handed(w, c.text(1)));
            })
        },
    ),
    // C-1443
    given(
        r#"^a dead letter of the policy "(\w+)" holds an event of (order|customer) "([\w-]+)", whose answer, a delete of (order|customer) "([\w-]+)", could not be done$"#,
        |w, c| {
            Box::pin(async move {
                let source = w.cover(c.text(1), c.text(2));
                let target = w.cover(c.text(3), c.text(4));
                let sources = ["order", "customer"];
                let script = w.policy_from(c.text(0), &sources, c.text(3));
                locked(&script).reactions = vec![delete_on(EXPIRED, &target)];
                for (held, event) in [(&source, EXPIRED), (&target, "Noted")] {
                    w.write(held, &[event]);
                }
                w.hears_of_in_a_plain_build(&[source]).await;
                w.dlq.before = w.letters();
                assert_eq!(w.dlq.before.len(), 1);
                assert!(!is_gone(w, &target));
            })
        },
    ),
    then(
        r#"^the dead letter (is gone, and customer "([\w-]+)" keeps its events|is as it was, and once it is put back the event counts as handled|is as it was)$"#,
        |w, c| {
            Box::pin(async move {
                if !c.text(1).is_empty() {
                    assert_eq!(w.letters(), []);
                    assert!(!is_gone(w, &w.cover("customer", c.text(1))));
                    return;
                }
                assert_eq!(w.letters(), w.dlq.before);
                if c.text(0).ends_with("counts as handled") {
                    let name = last_policy(w).name;
                    let source = w.dlq.before[0].stream.clone();
                    puts_back(w, Some(Which::Handler(name.clone()))).await;
                    assert_eq!(w.letters(), []);
                    assert_eq!(w.position(&name, &source), 1);
                }
            })
        },
    ),
];

/// A delete of `stream`, answered to `event`.
pub(crate) fn delete_on(event: &str, stream: &Cover) -> Reaction {
    let request = DeleteStreamRequest {
        stream: Some(stream.clone()),
        ..DeleteStreamRequest::default()
    };
    Reaction {
        covering: Some(stream.aggregate.clone()),
        deleting: Some(request),
        ..reaction(event, &stream.aggregate, "", rooted(stream))
    }
}

/// `stream`'s root, as a reaction has one.
fn rooted(stream: &Cover) -> Root {
    Root::Named(stream.root.as_ref().expect("rooted").to_string())
}

/// The handler `name` of the customers' events, which sends to `output`.
fn customers(name: String, output: &str) -> Header {
    Header {
        name,
        input: "customer".to_string(),
        output: output.to_string(),
    }
}

fn customer(w: &Coordinator) -> Cover {
    w.cover("customer", "cust-1")
}

fn script(w: &Coordinator) -> std::sync::MutexGuard<'_, Script> {
    locked(&w.policies.last().expect("a handler").script)
}

/// The customer records `event`; each write that comes of it is kept in
/// `w.written`.
async fn expires(w: &mut Coordinator, event: &str) {
    w.begin();
    let cover = customer(w);
    let book = w.command(&cover, &format!("Record{event}"));
    let store = Yielding::over(&w.store);
    w.handle_over(&store, book).await;
    assert!(matches!(w.answer(), Answered::Ok(_)), "{:?}", w.answer());
    w.written = locked(&store.written).clone();
}

/// The customer records what is to delete the order, and the application crashes
/// once `billing` has answered, the delete about to be made.
async fn crashed_before_the_delete(w: &mut Coordinator) {
    let cover = customer(w);
    let book = w.command(&cover, &format!("Record{EXPIRED}"));
    let ends = Arc::new(tokio::sync::Notify::new());
    let mut store = Yielding::over(&w.store);
    store.ends = Some(Arc::clone(&ends));
    tokio::select! {
        () = ends.notified() => {}
        () = w.handle_over(&store, book) => panic!("the process ended first"),
    }
    let position = w.position(&last_policy(w).name, &cover);
    assert_eq!(position, 0, "not saved");
    // What it remembered went with it.
    w.memory = Arc::default();
}

/// How many times billing closed the account.
fn closed(w: &Coordinator) -> usize {
    w.pages(&w.cover("billing", ACCOUNT)).len()
}

fn closed_then_deleted(w: &Coordinator, stream: &Cover) {
    assert_eq!(closed(w), 1);
    assert!(is_gone(w, stream), "{stream:?}");
    goes_before(w, &w.cover("billing", ACCOUNT), stream);
    assert_eq!(w.letters(), []);
}

/// The compensation is the event of `stream` after the one that its handler
/// answered with a delete, and the delete stands after it.
fn fact_goes_before_the_delete(w: &mut Coordinator, stream: &Cover) {
    let recorded = w.business("customer").delivered();
    let facts = recorded.iter().filter(|one| one.is_fact());
    assert_eq!(facts.count(), 1, "{recorded:?}");
    let mark = w.pages(stream).pop().expect("the mark");
    assert!(tombstone::is(&mark), "{mark:?}");
    // After the event the scenario's Given wrote, its own, and the fact.
    assert_eq!(mark.plain_sequence(), 3);
}

/// `first`'s one write came before the last of `then`, its delete.
fn goes_before(w: &Coordinator, first: &Cover, then: &Cover) {
    let at = |stream: &Cover| w.written.iter().rposition(|written| written == stream);
    assert!(
        at(first).is_some() && at(first) < at(then),
        "{:?}",
        w.written
    );
}

/// `stream`'s delete names the event it answers.
fn names_its_event(w: &Coordinator, stream: &Cover) {
    let mark = w.pages(stream).pop().expect("the mark");
    let Some(Causation::Command(cause)) = mark.meta.and_then(|meta| meta.causation) else {
        panic!("caused by a message");
    };
    use angzarr_embedded::v1::command_cause::Provenance;
    let Some(Provenance::Produced(produced)) = cause.provenance else {
        panic!("a component's: {cause:?}");
    };
    // After the event the scenario's Given wrote.
    let event = EventRef {
        stream: Some(stream.clone()),
        sequence: Some(Sequence::at(1)),
    };
    assert_eq!(produced.causation, Some(event));
}

/// Whether the policy was handed an `event`.
pub(crate) fn was_handed(w: &Coordinator, event: &str) -> bool {
    let script = script(w);
    let mut pages = script.sources.iter().flat_map(|book| &book.pages);
    pages.any(|page| {
        angzarr_embedded::angzarr_router::page_event(page).is_some_and(|any| bare(any) == event)
    })
}
