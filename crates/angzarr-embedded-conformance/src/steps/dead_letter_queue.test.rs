//! dead_letter_queue.feature, and what readiness.feature and
//! handler_failure.feature ask of the DLQ: an operator lists the dead letters
//! and puts them back (`list_dead_letters`, `Kernel::put_back`), in process, as
//! a host makes the calls.
//!
//! A store numbers its letters itself, so a scenario's number for one is what
//! the scenario calls it ([`Dlq::numbers`]).

use std::num::NonZeroU32;

use std::collections::BTreeMap;
use std::sync::Arc;

use angzarr_embedded::v1::angzarr_dead_letter::What;
use angzarr_embedded::v1::{AngzarrDeadLetter, Cover, EventPage};
use angzarr_embedded::{list_dead_letters, CodedError, Letter, LetterId};
use angzarr_proto_transport_distributed::v1::replay_dead_letters_request::Which;
use angzarr_proto_transport_distributed::v1::{
    DiscardDeadLetterRequest, ListDeadLettersRequest, ListDeadLettersResponse,
    ReplayDeadLettersResponse,
};
use tracing::instrument::WithSubscriber as _;

use crate::tests::answer::status;
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::catch_up::Yielding;
use crate::tests::deletes::deletes;
use crate::tests::handler_deletes::delete_on;
use crate::tests::ingesting;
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
    /// What was answered as letters were put back last.
    told: Option<Result<ReplayDeadLettersResponse, CodedError>>,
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

    pub(crate) fn listed(&self) -> Vec<&AngzarrDeadLetter> {
        let listed = self.listed.as_ref().expect("listed");
        listed
            .as_ref()
            .expect("answered")
            .iter()
            .flatten()
            .collect()
    }

    /// The whole DLQ was listed so, in one page.
    pub(crate) fn is_listed(&mut self, answered: Result<ListDeadLettersResponse, CodedError>) {
        self.listed = Some(answered.map(|listed| vec![listed.dead_letters]));
    }

    /// What was told of the letters put back.
    pub(crate) fn told(&self) -> &ReplayDeadLettersResponse {
        let told = self.told.as_ref().expect("put back");
        told.as_ref().expect("answered")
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
    let call = kernel.kernel().put_back(&store, which);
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

pub(crate) fn why(letter: &AngzarrDeadLetter) -> &angzarr_embedded::v1::Diagnostic {
    let reasons = letter.reasons.as_ref().map(|reasons| &reasons.items[..]);
    match reasons {
        Some([one]) => one,
        other => panic!("one reason: {other:?}"),
    }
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
        r#"^dead letter (\d+) holds an event (?:on which )?the projector "(\w+)" failed (?:on|for good with its own code (\w+))$"#,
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
                // Each has the first tried again, which fails again.
                let numbered = *w.dlq.numbers.keys().last().expect("a dead letter");
                let left = w.letters().into_iter().find(|one| one.stream == order);
                w.dlq
                    .numbers
                    .insert(numbered, id_of(&left.expect("it fails still")));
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
    // C-2633
    given(
        r#"^dead letter (\d+) of the (?:projector|policy|reactor|ingester) "\w+", which holds the (?:last event of order "order-1"|fact of "pi_3"), and what failed on it works now$"#,
        |w, c| {
            Box::pin(async move {
                if of_the_ingester(w) {
                    w.goes_on_hosted();
                    ingesting::has_the_feed(w);
                    return ingesting::left_a_letter(w, c.arg(0));
                }
                let (name, order) = (whose(w), w.cover("order", "order-1"));
                if w.row["whose"].starts_with("the projector") {
                    // Its dead letter 8 is of that order's last event.
                    numbered(w, c.arg(0), (&name, &order));
                    inline_named(w, &name).expect("it").sticks_on(&order, None);
                } else {
                    let script = w.policy(&name, "order", "inventory");
                    let reactor = w.row["whose"].starts_with("the reactor");
                    w.policies.last_mut().expect("it").reactor = reactor;
                    let at = (order.clone(), "OrderConfirmed".to_string());
                    locked(&script).fails_on.push(at);
                    w.record(&order, "OrderConfirmed", None).await;
                    numbered(w, c.arg(0), (&name, &order));
                    locked(&script).fails_on.clear();
                }
                forgets_what_was_handed(w);
            })
        },
    ),
    when(
        r#"^the operator puts back dead letter (\d+), and the program of the \w+ "\w+" crashes before it is tried$"#,
        |w, c| {
            // What the crash leaves of the operator's act: its one write, before the try.
            let id = LetterId(w.dlq.id(c.arg(0)).try_into().expect("an id"));
            if of_the_ingester(w) {
                w.hosted().crash();
            }
            w.gives_again(id);
            assert!(w.letters().iter().all(|one| one.id != id));
            done()
        },
    ),
    when(
        r"^that program starts again, and nothing more is recorded or handed in$",
        |w, _| {
            Box::pin(async move {
                if of_the_ingester(w) {
                    w.started();
                    w.quiet();
                } else {
                    w.restarted().await;
                }
            })
        },
    ),
    then(
        r#"^(?:"\w+" handles that event|aggregate "payment" records that fact), once, and no dead letter holds it$"#,
        |w, _| {
            if of_the_ingester(w) {
                ingesting::the_letters_fact_is_recorded(w);
                return done();
            }
            let (name, order) = (whose(w), w.cover("order", "order-1"));
            assert_eq!(w.position(&name, &order), w.pages(&order).len() as u64);
            assert!(w
                .letters()
                .iter()
                .all(|one| one.stream != order || one.handler != name));
            let times = match inline_named(w, &name) {
                Some(_) => handed(w, &name, &order).len(),
                None => locked(&w.policy(&name, "order", "inventory")).sources.len(),
            };
            assert_eq!(times, 1);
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
        r#"^"(\w+)" has since been given the event of dead letter (\d+), which so left the DLQ$"#,
        |w, c| {
            Box::pin(async move {
                let held = letter(w, c.arg(1));
                let projector = inline_named(w, c.text(0)).expect("the projector");
                projector.sticks_on(&held.stream, None);
                w.record(&held.stream, "OrderNoted", None).await;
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
        r#"^the dead letter is put back(?:, and the projector "(\w+)" fails for good again)?$"#,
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
                .filter_map(|one| match one.what.as_ref()? {
                    What::Event(event) => Some(event),
                    What::Fact(_) => None,
                })
                .filter(|held| held.cover.as_ref() == Some(&cover))
                .map(|held| held.pages.clone())
                .collect();
            assert_eq!(held, [recorded]);
            done()
        },
    ),
    then(
        r"^dead letter (\d+) is gone, and one new dead letter holds that event, with reason (\w+) and when that was$",
        |w, c| {
            let (old, new) = one_before_and_after(w);
            assert_eq!(id_of(&old), w.dlq.id(c.arg(0)));
            let new = AngzarrDeadLetter::from(new);
            assert_eq!(why(&new).code, c.text(1));
            assert!(new.at.is_some(), "when");
            done()
        },
    ),
    then(
        r"^an alert is raised, and no other dead letter holds that event$",
        |w, _| {
            one_before_and_after(w);
            assert_eq!(w.alerts().len(), w.dlq.alerted + 1);
            done()
        },
    ),
    then(
        r"^the operator is told that <put back> are put back, and these are gone from the DLQ$",
        |w, _| {
            let put_back = w.row["put back"].split(" and ");
            let asked: Vec<i64> = put_back.map(|n| w.dlq.id(n.parse().unwrap())).collect();
            let told = w.dlq.told();
            assert_eq!(
                (&told.put_back[..], &told.not_put_back[..]),
                (&asked[..], &[][..])
            );
            let gone = |id: &i64| w.letters().iter().all(|one| id_of(one) != *id);
            assert!(asked.iter().all(gone), "{:?}", w.letters());
            done()
        },
    ),
    then(
        r"^each handler that can handle its event is then given OrderConfirmed of that order, once, though that order records nothing more$",
        |w, _| {
            let handled = handled(w);
            assert!(!handled.is_empty(), "one at least");
            for one in handled {
                let given = handed(w, &one.handler, &one.stream);
                let both = ["OrderPlaced", "OrderConfirmed"];
                assert_eq!(given, both, "{}", one.handler);
            }
            done()
        },
    ),
    then(r#"^"(\w+)" handles OrderPlaced$"#, |w, c| {
        let order = w.dlq.of.clone().expect("the order");
        assert_eq!(w.position(c.text(0), &order), 1);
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
        r"^(a new dead letter holds one|no dead letter holds any) of these events$",
        |w, c| {
            let new = (w.letters().into_iter())
                .filter(|one| w.dlq.before.iter().all(|before| before.id != one.id));
            let left = usize::from(c.text(0).starts_with("a new"));
            assert_eq!(new.count(), left);
            assert_eq!(handled(w).len(), 2 - left);
            done()
        },
    ),
    then(
        r#"^the operator is told that it is not put back, with reason (\w+) with arg component "(\w+)" and arg component_kind "(\w+)"$"#,
        |w, c| {
            let told = w.dlq.told();
            let ([], [reason]) = (&told.put_back[..], &told.not_put_back[..]) else {
                panic!("not put back: {told:?}");
            };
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
        r"^that dead letter is gone, a new one holds the event, and an alert is raised$",
        |w, _| {
            one_before_and_after(w);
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

/// Whose dead letter C-2633's row is about.
fn whose(w: &Coordinator) -> String {
    quoted(&w.row["whose"])[0].clone()
}

fn of_the_ingester(w: &Coordinator) -> bool {
    w.row["whose"].starts_with("the ingester")
}

/// The dead letters that the operator put back whose events are handled: none holds them now.
fn handled(w: &Coordinator) -> Vec<Letter> {
    let put_back = &w.dlq.told().put_back;
    let holds = |of: &Letter| {
        let is_its = |one: &Letter| (&one.handler, &one.stream) == (&of.handler, &of.stream);
        w.dlq.after.iter().any(is_its)
    };
    let before = w.dlq.before.iter().cloned();
    before
        .filter(|one| put_back.contains(&id_of(one)) && !holds(one))
        .collect()
}

/// The one dead letter there was, and the one that holds the same event now.
#[track_caller]
fn one_before_and_after(w: &Coordinator) -> (Letter, Letter) {
    let of = |letters: &[Letter]| match letters {
        [one] => one.clone(),
        other => panic!("one: {other:?}"),
    };
    let put_back = &w.dlq.told().put_back;
    let before = w.dlq.before.iter().cloned();
    let before = of(&before
        .filter(|one| put_back.contains(&id_of(one)))
        .collect::<Vec<_>>());
    let after = w
        .letters()
        .into_iter()
        .filter(|one| one.stream == before.stream);
    let after = of(&after.collect::<Vec<_>>());
    assert_ne!(after.id, before.id, "a new one");
    assert_eq!(
        (&after.handler, &after.stream),
        (&before.handler, &before.stream)
    );
    assert_eq!(after.event, before.event);
    (before, after)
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
