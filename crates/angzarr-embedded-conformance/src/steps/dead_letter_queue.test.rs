//! dead_letter_queue.feature, and what readiness.feature and
//! handler_failure.feature ask of the DLQ: an operator lists the dead letters
//! and puts them back (`list_dead_letters`, `Kernel::put_back`), in process, as
//! a host makes the calls.
//!
//! A store numbers its letters itself, so a scenario's number for one is what
//! the scenario calls it ([`Dlq::numbers`]).

use std::num::NonZeroU32;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use angzarr_embedded::v1::dead_letter_failure::Why;
use angzarr_embedded::v1::{AngzarrDeadLetter, Cover, DeadLetterFailure, EventPage};
use angzarr_embedded::{list_dead_letters, CodedError, Letter};
use angzarr_proto_transport_distributed::v1::replay_dead_letters_request::Which;
use angzarr_proto_transport_distributed::v1::replayed_dead_letter::Outcome;
use angzarr_proto_transport_distributed::v1::{
    DiscardDeadLetterRequest, ListDeadLettersRequest, ReplayedDeadLetter,
};
use tracing::instrument::WithSubscriber as _;

use crate::tests::answer::status;
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::catch_up::Yielding;
use crate::tests::deletes::deletes;
use crate::tests::handler_deletes::delete_on;
use crate::tests::policies::{of_its_rows_kind, quoted, reacts, Header};
use crate::tests::policy::{internal, locked};
use crate::tests::projecting::{inline_named, run_inline};
use crate::tests::world::{Coordinator, Remote};

/// What the operator asked of the dead letters, and was answered.
#[derive(Default)]
pub(crate) struct Dlq {
    /// The store's id of each letter that a scenario numbers.
    numbers: BTreeMap<i64, i64>,
    /// The store that keeps the letters cannot be reached.
    away: bool,
    /// The order that a scenario's dead letter is of, where it says "that order".
    of: Option<Cover>,
    /// The letters as the operator put one back.
    pub(crate) before: Vec<Letter>,
    /// The letters once that act had ended.
    after: Vec<Letter>,
    /// How many alerts there were then.
    alerted: usize,
    /// The pages of the last listing, or why it was refused.
    listed: Option<Result<Vec<Vec<AngzarrDeadLetter>>, CodedError>>,
    /// What each of many like listings answered.
    pub(crate) every: Vec<Vec<AngzarrDeadLetter>>,
    /// What was told of each letter put back last, or why it was refused.
    told: Option<Result<Vec<ReplayedDeadLetter>, CodedError>>,
    /// What he was answered as he threw one out.
    pub(crate) thrown_out: Option<Result<(), CodedError>>,
}

impl Dlq {
    /// Why the operator's last call here was refused; none, he made none here.
    pub(crate) fn refused(&self) -> Option<&CodedError> {
        let refused = [
            self.listed.as_ref().map(|listed| listed.as_ref().err()),
            self.told.as_ref().map(|told| told.as_ref().err()),
            self.thrown_out.as_ref().map(|gone| gone.as_ref().err()),
        ];
        let mut called = refused.into_iter().flatten();
        called.next().map(|refused| refused.expect("it is refused"))
    }

    /// A scenario numbers the letter `id` of the store `n`.
    pub(crate) fn numbered(&mut self, n: i64, id: i64) {
        self.numbers.insert(n, id);
    }

    /// The store's id of the letter that a scenario numbers `n`: `n`, if it
    /// numbers none so.
    pub(crate) fn id(&self, n: i64) -> i64 {
        self.numbers.get(&n).copied().unwrap_or(n)
    }

    fn listed(&self) -> Vec<&AngzarrDeadLetter> {
        let listed = self.listed.as_ref().expect("listed");
        listed
            .as_ref()
            .expect("answered")
            .iter()
            .flatten()
            .collect()
    }

    /// What was told of each letter put back.
    pub(crate) fn told(&self) -> &[ReplayedDeadLetter] {
        let told = self.told.as_ref().expect("put back");
        told.as_ref().expect("answered")
    }

    /// What was told of the letter that a scenario numbers `n`.
    fn told_of(&self, n: i64) -> &Outcome {
        let mut told = self.told().iter();
        let one = told.find(|one| one.id == self.id(n));
        let one = one.unwrap_or_else(|| panic!("{n}: {:?}", self.told));
        one.outcome.as_ref().expect("an outcome")
    }
}

/// The letter of `handler` on `stream` is the one the scenario numbers `n`.
pub(crate) fn numbered(w: &mut Coordinator, n: i64, (handler, stream): (&str, &Cover)) {
    let letters = w.letters();
    let mut its = letters.iter();
    let letter = its.find(|one| one.handler == handler && one.stream == *stream);
    let letter = letter.unwrap_or_else(|| panic!("{handler}'s: {letters:?}"));
    w.dlq.numbers.insert(n, id_of(letter));
}

pub(crate) fn id_of(letter: &Letter) -> i64 {
    i64::try_from(letter.id.0).expect("an id")
}

/// The letter that a scenario numbers `n`, as the store has it.
pub(crate) fn letter(w: &Coordinator, n: i64) -> Letter {
    let id = w.dlq.id(n);
    let mut letters = w.letters().into_iter();
    letters.find(|one| id_of(one) == id).expect("it is kept")
}

fn store(w: &Coordinator) -> Yielding {
    let mut store = Yielding::over(&w.store);
    store.away = w.dlq.away;
    store
}

/// The DLQ listed, page after page to the last, as `request` asks.
async fn lists(w: &mut Coordinator, mut request: ListDeadLettersRequest) {
    let store = store(w);
    let mut pages = Vec::new();
    let listed = loop {
        match list_dead_letters(&store, &request).await {
            Err(refused) => break Err(refused),
            Ok(page) => {
                pages.push(page.dead_letters);
                request.page_token = page.next_page_token;
            }
        }
        if request.page_token.is_empty() {
            break Ok(pages);
        }
    };
    w.dlq.listed = Some(listed);
}

/// The dead letters of `handler` listed, its answer kept beside those before.
pub(crate) async fn lists_of(w: &mut Coordinator, handler: &str) {
    let request = ListDeadLettersRequest {
        handler: handler.to_string(),
        ..ListDeadLettersRequest::default()
    };
    lists(w, request).await;
    let listed = w.dlq.listed().into_iter().cloned().collect();
    w.dlq.every.push(listed);
}

/// The letters `which` names, put back, and all that leads to.
pub(crate) async fn puts_back(w: &mut Coordinator, which: Option<Which>) {
    w.begin();
    w.dlq.before = w.letters();
    w.dlq.alerted = w.alerts().len();
    let store = store(w);
    let registry = Arc::new(w.registry());
    let kernel = w.kernel(&registry);
    let call = async {
        let mut asked = kernel.kernel().put_back(&store, which).await?;
        let mut told = Vec::new();
        while let Some(one) = asked.next().await {
            told.push(one?);
        }
        Ok(told)
    };
    let told = w.heard(kernel.during(&store, call)).await;
    w.dlq.told = Some(told);
    w.dlq.after = w.letters();
}

/// The letter that a scenario numbers `n`, thrown out.
pub(crate) async fn throws_out(w: &mut Coordinator, n: i64) {
    let request = DiscardDeadLetterRequest {
        id: w.dlq.id(n),
        ..Default::default()
    };
    asks_to_throw_out(w, request).await;
}

/// A dead letter thrown out, as `request` asks.
async fn asks_to_throw_out(w: &mut Coordinator, request: DiscardDeadLetterRequest) {
    w.begin();
    if w.hosted.is_some() {
        let logged = w.listener();
        let running = w.started();
        let call = running.app.discard_dead_letter(&request);
        let gone = running.block_on("the call", call.with_subscriber(logged));
        w.dlq.thrown_out = Some(gone);
        return;
    }
    let store = store(w);
    let kernel = w.kernel(&Arc::new(w.registry()));
    let call = kernel.kernel().discard_dead_letter(&store, &request);
    let gone = w.heard(kernel.during(&store, call)).await;
    w.dlq.thrown_out = Some(gone);
}

/// The events `handler`, a projector, was handed, by stream, in order.
fn handed(w: &Coordinator, handler: &str, stream: &Cover) -> Vec<String> {
    let projector = inline_named(w, handler).expect("a projector");
    let handed = projector.handed.lock().unwrap();
    let of_it = handed.iter().filter(|(at, _)| at == stream);
    of_it.map(|(_, event)| event.clone()).collect()
}

/// Every handler's events forgotten: what a Then speaks of came after.
fn forgets_what_was_handed(w: &Coordinator) {
    for projector in &w.projecting {
        projector.handed.lock().unwrap().clear();
    }
    for def in &w.policies {
        locked(&def.script).sources.clear();
    }
}

fn nothing_is_handed(w: &Coordinator) {
    for projector in &w.projecting {
        assert_eq!(*projector.handed.lock().unwrap(), [], "{}", projector.name);
    }
    for def in &w.policies {
        assert_eq!(locked(&def.script).sources, [], "{}", def.name);
    }
}

pub(crate) fn why(failure: &DeadLetterFailure) -> &angzarr_embedded::v1::Diagnostic {
    match &failure.why {
        Some(Why::Reasons(reasons)) if reasons.items.len() == 1 => &reasons.items[0],
        other => panic!("one reason: {other:?}"),
    }
}

/// `failure`'s reason, failed again as the operator was told of `n`.
fn failed_again(w: &Coordinator, n: i64) -> &angzarr_embedded::v1::Diagnostic {
    match w.dlq.told_of(n) {
        Outcome::FailedAgain(failure) => {
            assert!(failure.at.is_some(), "when");
            why(failure)
        }
        other => panic!("failed again: {other:?}"),
    }
}

#[track_caller]
fn was_handled(w: &Coordinator, n: i64) {
    let told = w.dlq.told_of(n);
    assert!(matches!(told, Outcome::Handled(_)), "{n}: {told:?}");
}

/// `projector` fails for good on `order`'s first event, which is recorded.
async fn fails_on(w: &mut Coordinator, (projector, order): (&str, &str), code: &str) {
    let cover = w.cover("order", order);
    run_inline(w, projector, "order").sticks_on(&cover, Some(internal(code)));
    w.record(&cover, "OrderPlaced", None).await;
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // ----------------------------------------------------------- givens
    given(
        // The port says so, as over any store: this one is in memory.
        r#"^the store, SQLite, that keeps the records of "(\w+)" cannot be reached$"#,
        |w, _| {
            w.dlq.away = true;
            done()
        },
    ),
    given(
        r#"^the (?:policy|reactor) "(\w+)" failed on the (\w+) event at sequence (\d+) of order "([\w-]+)"$"#,
        |w, c| {
            Box::pin(async move {
                let cover = w.cover("order", c.text(3));
                let script = w.policy(c.text(0), "order", "inventory");
                of_its_rows_kind(w);
                let before = c.arg::<usize>(2) - w.pages(&cover).len();
                for _ in 0..before {
                    w.record(&cover, "OrderChanged", None).await;
                }
                locked(&script).fails = Some(internal("STOCK_UNKNOWN"));
                w.record(&cover, c.text(1), None).await;
            })
        },
    ),
    given(
        r#"^the policy "(\w+)" sent, for the (\w+) event at sequence (\d+) of order "([\w-]+)", a delete of "inventory" "([\w-]+)", whose process cannot delete$"#,
        |w, c| {
            Box::pin(async move {
                let stock = w.cover("inventory", c.text(4));
                let header = Header {
                    name: c.arg(0),
                    input: "order".to_string(),
                    output: "inventory".to_string(),
                };
                reacts(w, &header, delete_on(c.text(1), &stock));
                let remote = Remote::holding(&stock, &["StockAdded"]).of_a_plain_build();
                w.remotes.insert("inventory".to_string(), remote);
                let order = w.cover("order", c.text(3));
                let before = c.arg::<usize>(2) - w.pages(&order).len();
                w.write(&order, &vec!["OrderNoteAdded"; before]);
                w.record(&order, c.text(1), None).await;
            })
        },
    ),
    given(
        r#"^the policy "(\w+)" failed on the delete of order "([\w-]+)", at sequence (\d+)$"#,
        |w, c| {
            Box::pin(async move {
                let cover = w.cover("order", c.text(1));
                let script = w.policy(c.text(0), "order", "inventory");
                locked(&script).fails = Some(internal("STOCK_UNKNOWN"));
                w.write(&cover, &vec!["OrderPlaced"; c.arg(2)]);
                deletes(w, &cover).await;
            })
        },
    ),
    given(
        r#"^dead letter (\d+) holds an event (?:on which )?the projector "(\w+)" failed (?:on|once, for good, with its own code (\w+))$"#,
        |w, c| {
            Box::pin(async move {
                let code = match c.text(2) {
                    "" => "LEDGER_MISMATCH",
                    code => code,
                };
                fails_on(w, (c.text(1), "order-11"), code).await;
                let cover = w.cover("order", "order-11");
                numbered(w, c.arg(0), (c.text(1), &cover));
            })
        },
    ),
    given(
        r#"^the projector "(\w+)" now fails on that event for good with its own code (\w+)$"#,
        |w, c| {
            let cover = w.cover("order", "order-11");
            let projector = inline_named(w, c.text(0)).expect("the projector");
            projector.sticks_on(&cover, Some(internal(c.text(1))));
            done()
        },
    ),
    given(
        r#"^no running component is the projector "(\w+)"$"#,
        |w, c| {
            w.projecting.retain(|projector| projector.name != c.text(0));
            done()
        },
    ),
    given(
        r"^these further dead letters, each for an OrderPlaced event that was followed by OrderConfirmed:$",
        |w, c| {
            let table = c.step.table.as_ref().expect("a table of dead letters");
            let rows = table.rows[1..].to_vec();
            Box::pin(async move { followed(w, &rows).await })
        },
    ),
    given(
        r#"^every one of these events can be handled now, but that of order "([\w-]+)"$"#,
        |w, c| {
            let still = w.cover("order", c.text(0));
            let old = w.cover("order", "order-1");
            for projector in &w.projecting {
                let stuck = projector.stuck.lock().unwrap().clone();
                let mends = stuck.iter().filter(|(at, _)| *at != still && *at != old);
                mends.for_each(|(at, _)| projector.sticks_on(at, None));
            }
            forgets_what_was_handed(w);
            done()
        },
    ),
    given(
        r#"^the projector "(\w+)" failed on the OrderPlaced event of order "([\w-]+)", which left dead letter (\d+)$"#,
        |w, c| {
            Box::pin(async move {
                fails_on(w, (c.text(0), c.text(1)), "LEDGER_MISMATCH").await;
                let cover = w.cover("order", c.text(1));
                numbered(w, c.arg(2), (c.text(0), &cover));
                w.dlq.of = Some(cover);
            })
        },
    ),
    given(
        r"^that order recorded (\w+) and then (\w+) after it$",
        |w, c| {
            Box::pin(async move {
                let order = w.dlq.of.clone().expect("the order");
                for event in [c.text(0), c.text(1)] {
                    w.record(&order, event, None).await;
                }
            })
        },
    ),
    given(
        r#"^"(\w+)" can handle OrderPlaced now, but fails for good on (\w+)$"#,
        |w, c| {
            let order = w.dlq.of.clone().expect("the order");
            let projector = inline_named(w, c.text(0)).expect("the projector");
            projector.sticks_on(&order, None);
            *projector.fails_on.lock().unwrap() = Some((order, c.arg(1)));
            forgets_what_was_handed(w);
            done()
        },
    ),
    given(r"^there never was a dead letter (\d+)$", |w, c| {
        assert!(w.letters().iter().all(|one| id_of(one) != c.arg::<i64>(0)));
        forgets_what_was_handed(w);
        done()
    }),
    given(r"^dead letter (\d+) was thrown out before$", |w, c| {
        Box::pin(async move {
            throws_out(w, c.arg(0)).await;
            assert_eq!(w.dlq.thrown_out.take(), Some(Ok(())));
            forgets_what_was_handed(w);
        })
    }),
    given(
        r#"^"(\w+)" has since handled the event of dead letter (\d+), which so left the DLQ$"#,
        |w, c| {
            Box::pin(async move {
                let held = letter(w, c.arg(1));
                let projector = inline_named(w, c.text(0)).expect("the projector");
                projector.sticks_on(&held.stream, None);
                w.hears_of(std::slice::from_ref(&held.stream)).await;
                assert!(w.letters().iter().all(|one| one.id != held.id));
                forgets_what_was_handed(w);
            })
        },
    ),
    given(
        r#"^the projector "(\w+)" has a dead letter for order "([\w-]+)" and one for order "([\w-]+)", and the policy "(\w+)" one for order "([\w-]+)"$"#,
        |w, c| {
            Box::pin(async move {
                let script = w.policy(c.text(3), "order", "inventory");
                let at = (w.cover("order", c.text(4)), "OrderPlaced".to_string());
                locked(&script).fails_on.push(at);
                for order in [c.text(1), c.text(2)] {
                    fails_on(w, (c.text(0), order), "LEDGER_MISMATCH").await;
                }
            })
        },
    ),
    given(
        r#"^a projector "(\w+)" with (\d+) dead letters, and a policy "(\w+)" with one$"#,
        |w, c| {
            Box::pin(async move {
                let script = w.policy(c.text(2), "order", "inventory");
                let at = (w.cover("order", "order-1"), "OrderPlaced".to_string());
                locked(&script).fails_on.push(at);
                // As many as the scenario says: more than suspend a handler
                // where its platform says nothing.
                let stopped = c.arg::<u32>(1);
                w.suspend_after = NonZeroU32::new(stopped + 1);
                for n in 1..=stopped {
                    let order = format!("order-{n}");
                    fails_on(w, (c.text(0), &order), "LEDGER_MISMATCH").await;
                }
            })
        },
    ),
    // ------------------------------------------------------------ whens
    when(
        r#"^(?:the|an) operator lists (?:the DLQ|the dead letters of "(\w+)")(?:, page after page to the last)?$"#,
        |w, c| {
            let request = ListDeadLettersRequest {
                handler: c.arg(0),
                ..ListDeadLettersRequest::default()
            };
            Box::pin(async move { lists(w, request).await })
        },
    ),
    when(
        r#"^the operator lists the DLQ with the page token "(\w+)"$"#,
        |w, c| {
            let request = ListDeadLettersRequest {
                page_token: c.arg(0),
                ..ListDeadLettersRequest::default()
            };
            Box::pin(async move { lists(w, request).await })
        },
    ),
    when(
        r#"^the operator lists the DLQ for (?:every handler and stream|"(\w+)"|order "([\w-]+)")$"#,
        |w, c| {
            let order = Some(c.text(1)).filter(|order| !order.is_empty());
            let request = ListDeadLettersRequest {
                handler: c.arg(0),
                stream: order.map(|order| w.cover("order", order)),
                ..ListDeadLettersRequest::default()
            };
            Box::pin(async move { lists(w, request).await })
        },
    ),
    when(
        r"^the operator puts back, naming no dead letter, no handler and no stream$",
        |w, _| Box::pin(async move { puts_back(w, None).await }),
    ),
    when(r"^the operator puts back dead letter (\d+)$", |w, c| {
        let which = Which::Id(w.dlq.id(c.arg(0)));
        Box::pin(async move { puts_back(w, Some(which)).await })
    }),
    when(
        r"^the operator throws out dead letter (\d+), saying that its only copy may be lost$",
        |w, c| {
            let n = c.arg(0);
            Box::pin(async move {
                let request = DiscardDeadLetterRequest {
                    id: w.dlq.id(n),
                    lose_only_copy: true,
                };
                asks_to_throw_out(w, request).await;
            })
        },
    ),
    when(r"^the operator throws out dead letter (\d+)$", |w, c| {
        Box::pin(async move { throws_out(w, c.arg(0)).await })
    }),
    when(
        r#"^the operator puts back all dead letters of (order )?"([\w-]+)"$"#,
        |w, c| {
            let which = match c.text(0) {
                "" => Which::Handler(c.arg(1)),
                _ => Which::Stream(w.cover("order", c.text(1))),
            };
            Box::pin(async move { puts_back(w, Some(which)).await })
        },
    ),
    when(
        r#"^the dead letter is put back(?:, and the projector "(\w+)" fails again)?$"#,
        |w, c| {
            Box::pin(async move {
                let [one] = &w.letters()[..] else {
                    panic!("one: {:?}", w.letters());
                };
                let which = Which::Id(id_of(one));
                match inline_named(w, c.text(0)) {
                    None => forgets_what_was_handed(w),
                    // For good, so in one try: each counts.
                    Some(projector) => {
                        projector.sticks_on(&one.stream, Some(internal("LEDGER_MISMATCH")));
                    }
                }
                puts_back(w, Some(which)).await;
            })
        },
    ),
    // ------------------------------------------------------------ thens
    then(
        r#"^the call fails (\w+) with reason (\w+) and arg (\w+) "([^"]*)"$"#,
        |w, c| {
            let stands = w.stands.last().and_then(|stands| stands.as_ref().err());
            let refused = stands.or(w.dlq.refused()).expect("a call");
            let code = status(c.text(0));
            assert_eq!((refused.code, &*refused.key), (code, c.text(1)));
            let value = match c.text(2) {
                "id" => w.dlq.id(c.arg(3)).to_string(),
                _ => c.arg(3),
            };
            assert_eq!(refused.args.get(c.text(2)), Some(&value));
            done()
        },
    ),
    then(r"^nothing is put back$", |w, _| {
        if w.dlq.told.is_some() {
            assert_eq!(w.letters(), w.dlq.before);
        }
        done()
    }),
    then(r"^nothing is handed to any handler$", |w, _| {
        nothing_is_handed(w);
        done()
    }),
    then(
        r#"^one dead letter of the (?:policy|reactor) "(\w+)" holds that (?:event as it was recorded|delete as it was recorded|\w+ event), with order "([\w-]+)" and sequence (\d+)$"#,
        |w, c| {
            let cover = w.cover("order", c.text(1));
            let of_it = |page: &EventPage| page.plain_sequence() == c.arg::<u64>(2);
            let recorded: Vec<EventPage> = w.pages(&cover).into_iter().filter(of_it).collect();
            assert_eq!(recorded.len(), 1);
            let held: Vec<_> = (w.dlq.listed().into_iter())
                .filter(|one| one.handler == c.text(0))
                .filter_map(|one| one.rejected_events.as_ref())
                .filter(|held| held.cover.as_ref() == Some(&cover))
                .map(|held| held.pages.clone())
                .collect();
            assert_eq!(held, [recorded]);
            done()
        },
    ),
    then(
        r"^the operator is told that it failed again, with reason (\w+), and an alert is raised$",
        |w, c| {
            assert_eq!(failed_again(w, 11).code, c.text(0));
            assert_eq!(w.alerts()[w.dlq.alerted..], [c.text(0)]);
            done()
        },
    ),
    then(
        r"^dead letter (\d+) says that it failed twice, first for (\w+) and latest for (\w+), and when each was$",
        |w, c| {
            let one = AngzarrDeadLetter::from(letter(w, c.arg(0)));
            assert_eq!(one.failures, 2);
            let [first, latest] = [one.first, one.latest].map(|one| one.expect("a failure"));
            assert!(first.at.is_some() && latest.at.is_some());
            let codes = [&first, &latest].map(|one| why(one).code.as_str());
            assert_eq!(codes, [c.text(1), c.text(2)]);
            done()
        },
    ),
    then(r"^no other dead letter holds that event$", |w, _| {
        let cover = w.cover("order", "order-11");
        let letters = w.letters();
        let on_it = letters.iter().filter(|one| one.stream == cover);
        assert_eq!(on_it.count(), 1, "{letters:?}");
        done()
    }),
    then(
        r"^the operator is told that (\d+) was handled, and that (\d+) (?:was handled|(failed again, and why))$",
        |w, c| {
            was_handled(w, c.arg(0));
            match c.text(2) {
                "" => was_handled(w, c.arg(1)),
                _ => assert_eq!(failed_again(w, c.arg(1)).code, "LEDGER_MISMATCH"),
            }
            done()
        },
    ),
    then(
        r"^each handler whose event was handled is then given OrderConfirmed of that order, once, though that order records nothing more$",
        |w, _| {
            let handled = left(w);
            assert!(!handled.is_empty(), "one at least");
            for one in handled {
                let given = handed(w, &one.handler, &one.stream);
                let both = ["OrderPlaced", "OrderConfirmed"];
                assert_eq!(given, both, "{}", one.handler);
            }
            done()
        },
    ),
    then(r"^the operator is told that (\d+) was handled$", |w, c| {
        was_handled(w, c.arg(0));
        done()
    }),
    then(
        r#"^one new dead letter of "(\w+)" holds the (\w+) event of that order, and (\w+) is not given to it$"#,
        |w, c| {
            let order = w.dlq.of.clone().expect("the order");
            let of_it = w.letters().into_iter().filter(|one| one.stream == order);
            let of_it: Vec<Letter> = of_it.collect();
            let [one] = &of_it[..] else {
                panic!("one: {of_it:?}");
            };
            assert_eq!((&*one.handler, one.event.plain_sequence()), (c.text(0), 1));
            assert!(w.dlq.before.iter().all(|before| before.id != one.id), "new");
            let given = handed(w, c.text(0), &order);
            assert_eq!(given, ["OrderPlaced", c.text(1)], "and not {}", c.text(2));
            done()
        },
    ),
    then(
        r"^no other dead letter is put back, and of these only those handled have left the DLQ$",
        |w, _| {
            let told = w.dlq.told.as_ref().expect("put back");
            let told = told.as_ref().expect("answered").iter();
            let handled =
                |one: &&ReplayedDeadLetter| matches!(one.outcome, Some(Outcome::Handled(_)));
            let handled: BTreeSet<i64> = told.filter(handled).map(|one| one.id).collect();
            let gone: BTreeSet<i64> = left(w).iter().map(id_of).collect();
            assert_eq!(gone, handled);
            let asked = w.dlq.told.iter().flatten().flatten().count();
            assert_eq!(asked, 2, "none beside those asked for");
            done()
        },
    ),
    then(
        r#"^the operator is told that it failed, with reason (\w+) with arg component "(\w+)" and arg component_kind "(\w+)"$"#,
        |w, c| {
            let reason = failed_again(w, 10);
            assert_eq!(reason.code, c.text(0));
            let args: BTreeMap<String, String> = reason.flat_args().into_iter().collect();
            let expected = [("component", c.arg(1)), ("component_kind", c.arg(2))];
            assert_eq!(
                args,
                expected
                    .map(|(name, value)| (name.to_string(), value))
                    .into()
            );
            done()
        },
    ),
    then(
        r"^nothing is delivered, and dead letter (\d+) is as it was$",
        |w, c| {
            let id = w.dlq.id(c.arg(0));
            let before = (w.dlq.before.iter()).find(|one| id_of(one) == id);
            assert_eq!(Some(&letter(w, c.arg(0))), before);
            done()
        },
    ),
    then(
        r#"^the answer holds exactly (?:(all three)|the two (?:of "(\w+)"|for order "([\w-]+)"))$"#,
        |w, c| {
            let order = w.cover("order", c.text(2));
            let expected: Vec<AngzarrDeadLetter> = (w.letters().into_iter())
                .filter(|one| c.text(1).is_empty() || one.handler == c.text(1))
                .filter(|one| c.text(2).is_empty() || one.stream == order)
                .map(AngzarrDeadLetter::from)
                .collect();
            let count = if c.text(0).is_empty() { 2 } else { 3 };
            assert_eq!(expected.len(), count);
            assert_eq!(w.dlq.listed(), expected.iter().collect::<Vec<_>>());
            done()
        },
    ),
    then(
        r"^each of the (\d+) dead letters is answered once, with its handler$",
        |w, c| {
            let expected: Vec<(i64, String)> = (w.letters().iter())
                .map(|one| (id_of(one), one.handler.clone()))
                .collect();
            assert_eq!(expected.len(), c.arg::<usize>(0));
            let listed: Vec<(i64, String)> = (w.dlq.listed().iter())
                .map(|one| (one.id, one.handler.clone()))
                .collect();
            assert_eq!(listed, expected);
            done()
        },
    ),
    then(
        r"^the dead letter stays, counting one failure more, and an alert is raised$",
        |w, _| {
            let ([before], [after]) = (&w.dlq.before[..], &w.letters()[..]) else {
                panic!("one: {:?}", w.letters());
            };
            assert_eq!((after.id, after.failures), (before.id, before.failures + 1));
            assert_eq!(w.alerts().len(), w.dlq.alerted + 1);
            done()
        },
    ),
    then(
        r#"^OrderConfirmed is not handed to the projector "(\w+)"$"#,
        |w, c| {
            let handed = handed(w, c.text(0), &w.cover("order", "order-1"));
            assert!(
                !handed.contains(&"OrderConfirmed".to_string()),
                "{handed:?}"
            );
            done()
        },
    ),
];

/// The letters that were on the DLQ as the operator put some back, and were not
/// once that had ended.
fn left(w: &Coordinator) -> Vec<Letter> {
    let now: BTreeSet<_> = w.dlq.after.iter().map(|one| one.id).collect();
    let before = w.dlq.before.iter();
    before
        .filter(|one| !now.contains(&one.id))
        .cloned()
        .collect()
}

/// A letter for each of `rows`: its projector fails on its order's OrderPlaced,
/// and the order goes on to OrderConfirmed.
async fn followed(w: &mut Coordinator, rows: &[Vec<String>]) {
    let rows: Vec<(i64, String, Cover)> = (rows.iter())
        .map(|row| {
            let id = row[0].parse().expect("an id");
            let cover = w.cover("order", &quoted(&row[2])[0]);
            (id, quoted(&row[1])[0].clone(), cover)
        })
        .collect();
    for (_, projector, cover) in &rows {
        run_inline(w, projector, "order").sticks_on(cover, Some(internal("LEDGER_MISMATCH")));
    }
    let orders: Vec<&Cover> = rows.iter().map(|(_, _, cover)| cover).collect();
    let orders: Vec<&Cover> = (orders.iter().enumerate())
        .filter(|(at, cover)| !orders[..*at].contains(cover))
        .map(|(_, cover)| *cover)
        .collect();
    for cover in orders {
        if w.pages(cover).is_empty() {
            w.record(cover, "OrderPlaced", None).await;
        }
        w.record(cover, "OrderConfirmed", None).await;
    }
    for (id, projector, cover) in &rows {
        numbered(w, *id, (projector, cover));
    }
}
