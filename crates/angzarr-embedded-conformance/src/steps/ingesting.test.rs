//! An ingester and the outside feed that it reads (ingester_delivery.feature, and C-2509 of
//! policy_facts.feature), on an [`App`](angzarr_embedded_host::App): its program is the
//! scenario's, which hands in through [`App::ingester`](angzarr_embedded_host::App::ingester)
//! and reads the feed again from where angzarr says that it stands.
//!
//! A payment is of an account of its own, a stream, unless a step says of which. A copy of
//! the ingester that is gone for good is a coordinator over connections of its own to the
//! same file, which nobody has started to send.

use std::path::Path;
use std::sync::{Arc, Barrier};
use std::time::Duration;

use angzarr_build::{Crate, Generation, Out};
use angzarr_embedded::angzarr_ports::faulty::At;
use angzarr_embedded::angzarr_ports::Cause;
use angzarr_embedded::angzarr_proto::CodedError;
use angzarr_embedded::angzarr_router::error::Code;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::markup::{HandIn, IngestClient, IngesterClient};
use angzarr_embedded::testing::Fault;
use angzarr_embedded::v1::angzarr_dead_letter::What;
use angzarr_embedded::v1::{
    component_descriptor, AngzarrDeadLetter, AngzarrReason, ComponentDescriptor, DeliveryOutcome,
    FeedFact, IngesterDescriptor, ReferenceBook,
};
use angzarr_embedded::{log, Kernel, Registry, Settings, StoreError, Which};
use angzarr_proto_transport_distributed::v1::{
    FeedCursor, IngestRequest, IngestService, PositionRequest,
};
use file_system::{Fs as _, Mode, Perms, Rooted};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::dead_letter_queue::{throws_out, why};
use crate::tests::deletes::deletes;
use crate::tests::ended_streams::ends;
use crate::tests::failed_messages::away;
use crate::tests::hold::Hold;
use crate::tests::hosted::{outside_on, until, until_passing};
use crate::tests::policy::internal;
use crate::tests::store_alerts::alerts;
use crate::tests::world::{package, root, Coordinator, Remote};

const FEED: &str = "payments-0";
const SETTLED: &str = "PaymentSettled";
const PAYEE: &str = "Ada Lovelace";
const DAY: Duration = Duration::from_secs(86_400);

/// What was handed in, and how that ended.
type Told = Result<Vec<DeliveryOutcome>, CodedError>;

/// The scenario's ingester, and its source.
#[derive(Default)]
pub(crate) struct Ingesting {
    /// Its name; none, where a scenario has no ingester.
    name: String,
    /// The full names of the facts that it declares.
    sends: Vec<String>,
    /// Its source keeps its own place.
    is_webhook: bool,
    /// The ids of the feed's records, in order, and whether each is a settled payment.
    records: Vec<(String, bool)>,
    /// Those that its program read, since it was started last.
    read: Vec<String>,
    /// Where its program knows the feed to stand.
    held: Option<FeedCursor>,
    told: Vec<Told>,
    /// The proto that declares one, and why no code was generated from it, if none was.
    declared: String,
    generated: Option<Result<(), String>>,
    /// The account that the scenario's transfer credits.
    credited: String,
    /// Where the aggregate hangs, if it does.
    hold: Option<Arc<Hold>>,
}

impl Ingesting {
    pub(crate) fn register(&self, registry: &mut Registry) {
        if self.name.is_empty() {
            return;
        }
        let descriptor = ComponentDescriptor {
            name: self.name.clone(),
            program_version: "conformance".to_string(),
            kind: Some(component_descriptor::Kind::Ingester(IngesterDescriptor {
                sends: self.sends.clone(),
            })),
        };
        let registered = registry.described_ingester(descriptor);
        registered.unwrap_or_else(|e| panic!("{} registers: {e}", self.name));
    }

    /// Why the last call was refused; none, where it was not, or none was made.
    pub(crate) fn refused(&self) -> Option<&CodedError> {
        self.told.last()?.as_ref().err()
    }

    /// What the last call was answered.
    fn answered(&self) -> &[DeliveryOutcome] {
        let told = self.told.last().expect("handed in");
        told.as_ref().expect("confirmed")
    }
}

/// `w` has the ingester `name`, which hands the fact `fact` of `aggregate` in.
fn has_ingester(w: &mut Coordinator, name: &str, (aggregate, fact): (&str, &str)) {
    w.business(aggregate).declare_fact(fact);
    w.apps.ingesting.name = name.to_string();
    let sent = format!("{}{fact}", package(aggregate).trim_start_matches('/'));
    w.apps.ingesting.sends.push(sent);
}

/// The account that the payment `id` is of, where no step says another.
fn account_of(id: &str) -> String {
    id.replace("pi_", "acc-")
}

/// The fact of the payment `id`, of `account`.
fn settled(w: &mut Coordinator, id: &str, account: &str) -> ReferenceBook {
    let account = w.cover("payment", account);
    w.fact(&account, SETTLED, id)
}

fn each(w: &mut Coordinator, ids: &[&str]) -> Vec<ReferenceBook> {
    let ids = ids.iter();
    ids.map(|id| settled(w, id, &account_of(id))).collect()
}

fn place(at: &str) -> FeedCursor {
    FeedCursor {
        cursor: at.as_bytes().to_vec().into(),
    }
}

/// The payment numbers of `text`, `"pi_1" to "pi_4"` or each named.
fn named(first: u32, last: u32) -> Vec<String> {
    (first..=last).map(|n| format!("pi_{n}")).collect()
}

/// `facts` as they are handed in, the feed standing at `through` after them.
fn request(w: &Coordinator, facts: Vec<ReferenceBook>, through: &str) -> IngestRequest {
    match w.apps.ingesting.is_webhook {
        true => IngestRequest {
            facts,
            ..IngestRequest::default()
        },
        false => IngestRequest {
            feed: FEED.to_string(),
            facts,
            held: w.apps.ingesting.held.clone(),
            through: Some(place(through)),
        },
    }
}

async fn ingest(calls: impl IngestService, request: IngestRequest) -> Told {
    let answer = calls.ingest(&request, Deadline::NONE).await?;
    Ok(answer.outcomes().collect())
}

/// Its program's client, which calls no fact by a function of its own.
struct Program;

impl IngesterClient for Program {
    type At<'f> = HandIn<'f>;
}

/// Its coordinator, in the scenario's App.
fn calls(w: &mut Coordinator) -> impl IngestService + use<> {
    let name = w.apps.ingesting.name.clone();
    let app = Arc::clone(&w.started().app);
    app.ingester(&name).expect("an ingester")
}

/// Its program hands `facts` in, and what it is told is kept.
fn hands_in(w: &mut Coordinator, facts: Vec<ReferenceBook>, through: &str) {
    let calls = calls(w);
    let request = request(w, facts, through);
    let after = request.through.clone();
    let running = w.started();
    // On its own threads, where what it logs is seen.
    let call = running.begin(ingest(calls, request));
    let told = running.block_on("the call", call);
    let told = told.expect("it does not panic");
    if told.is_ok() {
        w.apps.ingesting.held = after;
    }
    w.apps.ingesting.told.push(told);
    w.settled();
}

/// [`hands_in`], every fact of it confirmed as new.
fn confirmed(w: &mut Coordinator, ids: &[&str]) {
    let facts = each(w, ids);
    hands_in(w, facts, ids.last().expect("a payment"));
    let applied = vec![DeliveryOutcome::Applied; ids.len()];
    assert_eq!(w.apps.ingesting.answered(), applied);
}

/// The ingester's program begun: it asks where the feed stands, and reads on there to the
/// feed's end, each settled payment handed in as it is read. Nobody can say: it reads
/// nothing, and whoever runs it begins it again later.
fn reads(w: &mut Coordinator) -> Result<(), String> {
    w.apps.ingesting.read.clear();
    let client = IngestClient::new(calls(w));
    let asked = client.feed::<Program, String>(FEED);
    let asked = w.started().block_on("the feed", asked);
    let stands = asked.map_err(|e| e.to_string())?.position();
    let records = w.apps.ingesting.records.clone();
    let after = match &stands {
        Some(last) => 1 + (records.iter().position(|(id, _)| id == last)).expect("a record"),
        None => 0,
    };
    w.apps.ingesting.held = stands.as_deref().map(place);
    for (id, is_settled) in &records[after..] {
        w.apps.ingesting.read.push(id.clone());
        let ids = [&**id];
        let facts = each(w, if *is_settled { &ids } else { &[] });
        hands_in(w, facts, id);
        w.apps.ingesting.answered();
    }
    Ok(())
}

/// The source hands over the payment `id` once more: a webhook's sender sends it, and a feed
/// that holds nothing else is read from where it stands.
fn hands_over(w: &mut Coordinator, id: &str) {
    if w.apps.ingesting.is_webhook {
        let facts = each(w, &[id]);
        return hands_in(w, facts, id);
    }
    w.apps.ingesting.records = vec![(id.to_string(), true)];
    reads(w).expect("read");
}

/// The ids of the payments that `account` holds a PaymentSettled event for, once for each.
fn recorded(w: &Coordinator, account: &str) -> usize {
    w.pages(&w.cover("payment", account)).len()
}

#[track_caller]
fn once_for(w: &Coordinator, ids: &[String]) {
    for id in ids {
        assert_eq!(recorded(w, &account_of(id)), 1, "{id}");
    }
}

/// The payments that the aggregate was sent, in order.
fn sent(w: &mut Coordinator) -> Vec<String> {
    let delivered = w.business("payment").delivered();
    let covers = delivered.iter().filter_map(|one| one.cover());
    let mut ids = Vec::new();
    for cover in covers {
        let all = (1..10).map(|n| format!("pi_{n}"));
        ids.extend(all.filter(|id| w.cover("payment", &account_of(id)) == cover));
    }
    ids
}

/// The aggregate `aggregate` fails for good on every message to `stream`.
fn fails_on(w: &mut Coordinator, account: &str) {
    let fails = (root(account), internal("LEDGER_MISMATCH"));
    w.business("payment").turns_away(Some(fails));
}

/// The one dead letter, as an operator sees it.
#[track_caller]
fn the_letter(w: &Coordinator) -> AngzarrDeadLetter {
    let [one] = &w.letters()[..] else {
        panic!("one: {:?}", w.letters());
    };
    AngzarrDeadLetter::from(one.clone())
}

/// The type, the stream and the id of the fact of "pi_3", as a person is told of them.
fn the_lost(w: &Coordinator) -> [String; 3] {
    let account = w.cover("payment", &account_of("pi_3"));
    let root = account.root.as_ref().expect("a root");
    [
        format!("{}{SETTLED}", package("payment")),
        format!("payment/{root}"),
        angzarr_embedded::ids::external_fact_id("pi_3").to_string(),
    ]
}

#[track_caller]
fn the_fact(letter: &AngzarrDeadLetter) -> &FeedFact {
    match &letter.what {
        Some(What::Fact(fact)) => fact,
        other => panic!("it holds the fact: {other:?}"),
    }
}

/// The fact in `letter` is that of the payment `id`, of `account`.
#[track_caller]
fn holds(w: &Coordinator, letter: &AngzarrDeadLetter, (aggregate, stream): (&str, &str)) {
    let fact = the_fact(letter).fact.as_ref().expect("a fact");
    assert_eq!(fact.cover, Some(w.cover(aggregate, stream)));
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^an ingester "(\w+)" that turns each settled payment of the feed "payments-0" into the fact PaymentSettled for aggregate "payment"$"#,
        |w, c| {
            has_ingester(w, c.text(0), ("payment", SETTLED));
            done()
        },
    ),
    given(
        r#"^the feed "payments-0" holds the settled payments "pi_(\d)" to "pi_(\d)", in that order$"#,
        |w, c| {
            let ids = named(c.arg(0), c.arg(1)).into_iter();
            w.apps.ingesting.records = ids.map(|id| (id, true)).collect();
            done()
        },
    ),
    given(
        r"^an ingester whose source is (a feed whose place angzarr has|a webhook)(, and two copies of it|, and which keeps ids for 30 days)?$",
        |w, c| {
            w.apps.ingesting.is_webhook = c.text(0) == "a webhook";
            done()
        },
    ),
    // C-2510
    given(r#"^aggregate "payment" cannot be reached$"#, |w, _| {
        let refuse = Some(away().into());
        (w.business("payment")).every(|answer| answer.refuse = refuse);
        // It waits for as long.
        w.hosted().settles = false;
        done()
    }),
    when(r#"^payments "(\w+)" and "(\w+)" are handed in$"#, |w, c| {
        let facts = each(w, &[c.text(0), c.text(1)]);
        hands_in(w, facts, c.text(1));
        done()
    }),
    then(
        r"^both are confirmed, and nothing is on the DLQ$",
        |w, _| {
            assert_eq!(w.apps.ingesting.answered(), [DeliveryOutcome::Applied; 2]);
            let asked = Arc::clone(&w.business("payment"));
            let clock = Arc::clone(&w.hosted().clock);
            until_passing(&clock, "it is tried", || asked.delivered().len() > 1);
            assert_eq!(w.letters(), []);
            done()
        },
    ),
    then(
        r#"^once "payment" can be reached, it records PaymentSettled once for each of them, with nothing more handed in$"#,
        |w, _| {
            (w.business("payment")).every(|answer| answer.refuse = None);
            passes_until_recorded(w, &named(1, 2));
            assert_eq!(w.letters(), []);
            done()
        },
    ),
    // C-2511
    given(
        r"^an ingester whose source is (a feed whose place angzarr has|a webhook), and whose store, SQLite, takes nothing more$",
        |w, c| {
            w.apps.ingesting.is_webhook = c.text(0) == "a webhook";
            let full = StoreError::unwritable(Cause::new("disk-full", []));
            w.started().store.refuse_writes(Some(full));
            done()
        },
    ),
    when(r#"^payment "(pi_3)" is handed in$"#, |w, c| {
        let facts = each(w, &[c.text(0)]);
        hands_in(w, facts, c.text(0));
        done()
    }),
    then(
        r"^it is not confirmed, the ingester is told so, and an alert is raised that the store cannot be written$",
        |w, _| {
            let refused = w.apps.ingesting.refused().expect("not confirmed").clone();
            assert_eq!(refused.code, Code::Unavailable);
            let reason = AngzarrReason::StoreUnavailable.as_str_name();
            assert_eq!(refused.key, reason);
            assert_eq!(alerts(w).len(), 1);
            done()
        },
    ),
    then(
        r#"^once the store takes writes again, and the source has handed "(\w+)" over once more, it is recorded once$"#,
        |w, c| {
            w.started().store.refuse_writes(None);
            hands_over(w, c.text(0));
            assert_eq!(w.apps.ingesting.answered(), [DeliveryOutcome::Applied]);
            once_for(w, &[c.arg(0)]);
            done()
        },
    ),
    // C-2512
    given(
        r#"^the feed "payments-0" goes on with "(\w+)" and "(\w+)", which are not settled$"#,
        |w, c| {
            let more = [(c.arg(0), false), (c.arg(1), false)];
            w.apps.ingesting.records.extend(more);
            done()
        },
    ),
    when(
        r#"^"PaymentFeed" has read the feed to its end, and is started again$"#,
        |w, _| {
            reads(w).expect("read");
            assert_eq!(w.apps.ingesting.read.len(), 6);
            w.hosted().stops();
            reads(w).expect("read");
            done()
        },
    ),
    then(
        r#"^it reads on after "(\w+)", and nothing was recorded for "(\w+)" and "(\w+)"$"#,
        |w, c| {
            assert!(
                w.apps.ingesting.read.is_empty(),
                "{:?}",
                w.apps.ingesting.read
            );
            assert_eq!(w.apps.ingesting.held, Some(place(c.text(0))));
            for id in [c.text(1), c.text(2)] {
                assert_eq!(recorded(w, &account_of(id)), 0);
            }
            assert_eq!(recorded(w, "acc-4"), 1);
            done()
        },
    ),
    // C-1297
    given(
        r#"^the payments "pi_1" to "pi_3" were confirmed$"#,
        |w, _| {
            confirmed(w, &["pi_1", "pi_2", "pi_3"]);
            done()
        },
    ),
    when(r#"^"PaymentFeed" is started again$"#, |w, _| {
        w.hosted().stops();
        reads(w).expect("read");
        done()
    }),
    then(
        r#"^it reads the feed "payments-0" after "pi_3", and nothing before it$"#,
        |w, _| {
            assert_eq!(w.apps.ingesting.read, ["pi_4"]);
            done()
        },
    ),
    then(
        r#"^PaymentSettled is recorded once for (?:each of )?"pi_(\d)"(?: to "pi_(\d)")?$"#,
        |w, c| {
            let first: u32 = c.arg(0);
            let last = match c.text(1) {
                "" => first,
                last => last.parse().expect("a number"),
            };
            once_for(w, &named(first, last));
            done()
        },
    ),
    // C-1298
    given(
        r#"^it stopped without warning after "(\w+)" was saved, and before that was confirmed$"#,
        |w, c| {
            w.started().store.fail([Fault::LandsThenFails]);
            w.hosted().settles = false;
            // The process ends before it can send what is saved.
            w.hosted().halts_at(At::Write);
            let facts = each(w, &[c.text(0)]);
            hands_in(w, facts, c.text(0));
            assert!(w.apps.ingesting.refused().is_some(), "not confirmed");
            w.hosted().crash();
            assert_eq!(recorded(w, &account_of(c.text(0))), 0);
            done()
        },
    ),
    given(
        r#"^it stopped without warning after "(\w+)" was recorded, and before it was removed from the buffer$"#,
        |w, c| {
            w.started();
            // The first write is the aggregate's.
            w.hosted().halts_before_write(2);
            confirmed(w, &[c.text(0)]);
            until("the process ends", || w.hosted().running().has_halted());
            w.hosted().crash();
            assert_eq!(recorded(w, &account_of(c.text(0))), 1);
            done()
        },
    ),
    when(
        r"^it is started again, and the source has handed over what was not confirmed to it$",
        |w, _| {
            hands_over(w, "pi_4");
            w.quiet();
            done()
        },
    ),
    // C-2590
    given(
        r#"^the payment "pi_4" was recorded for account "acc-1"$"#,
        |w, _| {
            let facts = vec![settled(w, "pi_4", "acc-1")];
            hands_in(w, facts, "pi_4");
            assert_eq!(recorded(w, "acc-1"), 1);
            w.begin();
            done()
        },
    ),
    when(
        r#"^its source hands over "pi_4" again, for account "([\w-]+)", together with the new payment "pi_5"$"#,
        |w, c| {
            let facts = vec![settled(w, "pi_4", c.text(0)), settled(w, "pi_5", "acc-5")];
            hands_in(w, facts, "pi_5");
            done()
        },
    ),
    then(
        r#"^"PaymentFeed" is told that "pi_4" was there already and "pi_5" was taken in$"#,
        |w, _| {
            use DeliveryOutcome::{Applied, Duplicate};
            assert_eq!(w.apps.ingesting.answered(), [Duplicate, Applied]);
            done()
        },
    ),
    then(r#"^only "pi_5" is recorded$"#, |w, _| {
        let held = ["acc-1", "acc-2", "acc-5"].map(|account| recorded(w, account));
        assert_eq!(held, [1, 0, 1]);
        assert_eq!(sent(w), ["pi_5"], "nothing else was sent");
        done()
    }),
    // C-2591
    when(
        r#"^both are handed the payment "pi_5" at the same moment$"#,
        |w, _| {
            at_one_moment(w);
            done()
        },
    ),
    then(
        r#"^one says that "pi_5" was taken in and the other that it was there already, and it is recorded once$"#,
        |w, _| {
            let told = w.apps.ingesting.told.iter();
            let mut told: Vec<_> = told.map(|one| one.clone().expect("confirmed")).collect();
            told.sort();
            use DeliveryOutcome::{Applied, Duplicate};
            assert_eq!(told, [[Applied], [Duplicate]]);
            once_for(w, &named(5, 5));
            done()
        },
    ),
    // C-2594
    given(
        r#"^a transfer "tr_7" that gives one fact that account "acc-1" was debited and one that account "([\w-]+)" was credited$"#,
        |w, c| {
            w.apps.ingesting.credited = c.text(0).to_string();
            for fact in ["AccountDebited", "AccountCredited"] {
                has_ingester(w, "PaymentFeed", ("payment", fact));
            }
            done()
        },
    ),
    when(
        r#"^"PaymentFeed" hands them in one after the other, both with the id "tr_7"$"#,
        |w, _| {
            let from = w.cover("payment", "acc-1");
            let debit = w.fact(&from, "AccountDebited", "tr_7");
            hands_in(w, vec![debit], "tr_7 debit");
            credits(w, "tr_7");
            done()
        },
    ),
    then(
        r"^it is told that the first was taken in and the second was there already, and only the debit is recorded$",
        |w, _| {
            let [Ok(first), Ok(second)] = &w.apps.ingesting.told[..] else {
                panic!("two answers: {:?}", w.apps.ingesting.told);
            };
            let told = [&first[..], &second[..]];
            assert_eq!(
                told,
                [[DeliveryOutcome::Applied], [DeliveryOutcome::Duplicate]]
            );
            assert_eq!([1, 2].map(|n| recorded(w, &format!("acc-{n}"))), [1, 0]);
            done()
        },
    ),
    then(
        r"^once it hands the credit in with an id of its own, that is recorded too$",
        |w, _| {
            credits(w, "tr_7:to");
            assert_eq!(w.apps.ingesting.answered(), [DeliveryOutcome::Applied]);
            let both = [1, 2].map(|n| recorded(w, &format!("acc-{n}")));
            assert_eq!(both.iter().sum::<usize>(), 2, "{both:?}");
            done()
        },
    ),
    // C-2592
    when(
        r#"^31 days later the payment "pi_5" is handed in, and after it "pi_4" again for account "acc-1"$"#,
        |w, _| {
            let days = w.now().as_duration().unsigned_abs() + 31 * DAY;
            w.hosted().says(days);
            confirmed(w, &["pi_5"]);
            let facts = vec![settled(w, "pi_4", "acc-1")];
            hands_in(w, facts, "pi_4");
            done()
        },
    ),
    then(
        r#"^the ingester's store no longer knew "pi_4", and "payment" has recorded it once$"#,
        |w, _| {
            assert_eq!(w.apps.ingesting.answered(), [DeliveryOutcome::Applied]);
            assert_eq!(recorded(w, "acc-1"), 1);
            done()
        },
    ),
    // C-1299
    given(
        r#"^the store of "PaymentFeed" cannot be reached$"#,
        |w, _| {
            confirmed(w, &["pi_1", "pi_2"]);
            w.hosted().stops();
            w.started().store.fail_read(1);
            done()
        },
    ),
    when(r#"^"PaymentFeed" is started$"#, |w, _| {
        let told = reads(w).expect_err("nobody can say where the feed stands");
        assert!(told.contains("ANGZARR_REASON_STORE_UNAVAILABLE"), "{told}");
        done()
    }),
    then(r#"^nothing of the feed "payments-0" is read$"#, |w, _| {
        assert!(w.apps.ingesting.read.is_empty());
        done()
    }),
    then(
        r"^once the store can be reached, it reads on where the feed stands, and not from its beginning$",
        |w, _| {
            reads(w).expect("read");
            assert_eq!(w.apps.ingesting.read, ["pi_3", "pi_4"]);
            once_for(w, &named(1, 4));
            done()
        },
    ),
    // C-2513
    given(
        r#"^the payments "pi_1" and "pi_2" were confirmed, and two copies of "PaymentFeed" run during a release$"#,
        |w, _| {
            confirmed(w, &["pi_1", "pi_2"]);
            done()
        },
    ),
    when(
        r#"^the first has handed in "pi_3", and the second hands in "pi_3" as well$"#,
        |w, _| {
            let second = w.copy();
            let facts = each(w, &["pi_3"]);
            let late = request(w, facts, "pi_3");
            confirmed(w, &["pi_3"]);
            let calls = second.app.ingester("PaymentFeed").expect("an ingester");
            let told = second.block_on("the call", ingest(calls, late));
            w.apps.ingesting.told.push(told);
            second.stops();
            done()
        },
    ),
    then(
        r#"^the second is refused with reason (\w+), and finds the feed after "pi_3" once it asks again$"#,
        |w, c| {
            let refused = w.apps.ingesting.refused().expect("refused");
            assert_eq!(refused.key, c.text(0));
            reads(w).expect("read");
            assert_eq!(w.apps.ingesting.read, ["pi_4"]);
            done()
        },
    ),
    // C-2514
    given(
        r#"^two copies of "PaymentFeed" run, and one has confirmed "pi_4" and is gone for good before that is recorded$"#,
        |w, _| {
            // The other, which stays.
            w.started();
            w.quiet();
            gone_for_good(w, "pi_4");
            done()
        },
    ),
    when(r#"^the feed "payments-0" brings nothing more$"#, |w, _| {
        assert_eq!(recorded(w, "acc-4"), 0);
        done()
    }),
    then(
        r#"^the other copy sees to it that PaymentSettled is recorded once for "pi_4"$"#,
        |w, _| {
            passes_until_recorded(w, &named(4, 4));
            done()
        },
    ),
    // C-2515
    given(
        r#"^payments "pi_1" to "pi_4" are of different accounts, each a stream of its own$"#,
        |w, _| {
            // The second is held at its aggregate, to show what goes on meanwhile.
            let held = vec![root(&account_of("pi_2"))];
            w.apps.ingesting.hold = Some(w.business("payment").hangs_on(held));
            w.hosted().settles = false;
            done()
        },
    ),
    when(r#"^"PaymentFeed" hands them all in at once$"#, |w, _| {
        let facts = each(w, &["pi_1", "pi_2", "pi_3", "pi_4"]);
        hands_in(w, facts, "pi_4");
        done()
    }),
    then(
        r"^each is recorded before the one after it is sent$",
        |w, _| {
            let hold = w.apps.ingesting.hold.take().expect("held");
            hold.blocks(1);
            once_for(w, &named(1, 1));
            assert_eq!(sent(w), ["pi_1", "pi_2"]);
            hold.let_go();
            w.quiet();
            assert_eq!(sent(w), named(1, 4));
            once_for(w, &named(1, 4));
            done()
        },
    ),
    // C-2516
    given(r#"^the store of "PaymentFeed" is SQLite$"#, |w, _| {
        // Its aggregate keeps what it records in a store of its own.
        let of_payment = Remote::taking(true);
        w.remotes.insert("payment".to_string(), of_payment);
        done()
    }),
    given(
        r#"^payment "pi_4" of "Ada Lovelace" was confirmed$"#,
        |w, _| {
            let mut fact = settled(w, "pi_4", "acc-4");
            let payload = fact.page.as_mut().and_then(|page| page.payload.as_mut());
            // Field 1, a text.
            let named = [&[0x0a, PAYEE.len() as u8], PAYEE.as_bytes()].concat();
            payload.expect("a payload").value = named.into();
            hands_in(w, vec![fact], "pi_4");
            assert_eq!(w.apps.ingesting.answered(), [DeliveryOutcome::Applied]);
            done()
        },
    ),
    when(
        r"^its aggregate has recorded PaymentSettled for it$",
        |w, _| {
            w.quiet();
            let taken = w.remotes["payment"].taken();
            assert_eq!(taken.len(), 1);
            let payload = taken[0].payload().expect("a payload");
            assert!(holds_name(&payload.value), "sent as it was handed in");
            done()
        },
    ),
    then(
        r#"^"Ada Lovelace" is found in no table of that store, and in none of its bytes once its last connection is closed$"#,
        |w, _| {
            w.hosted().closes();
            let file = w.hosted().file().to_path_buf();
            let dir = std::fs::read_dir(file.parent().expect("a directory"));
            let mut many = 0;
            for file in dir.expect("it is read") {
                let bytes = std::fs::read(file.expect("a file").path()).expect("it is read");
                assert!(!holds_name(&bytes));
                many += 1;
            }
            assert!(many > 0, "the store's file");
            done()
        },
    ),
    then(
        r#"^the feed "payments-0" still stands after "pi_4"$"#,
        |w, _| {
            stands_after(w, "pi_4");
            done()
        },
    ),
    // C-1300
    given(
        r#"^aggregate "payment" fails for good on the fact of "pi_3"$"#,
        |w, _| {
            fails_on(w, "acc-3");
            done()
        },
    ),
    when(r#"^"PaymentFeed" hands in "pi_3" and "pi_4"$"#, |w, _| {
        w.begin();
        let facts = each(w, &["pi_3", "pi_4"]);
        hands_in(w, facts, "pi_4");
        done()
    }),
    then(
        r#"^both are confirmed, one dead letter of "PaymentFeed" holds the fact of "pi_3" with its feed, and an alert is raised$"#,
        |w, _| {
            assert_eq!(w.apps.ingesting.answered(), [DeliveryOutcome::Applied; 2]);
            let letter = the_letter(w);
            assert_eq!(letter.handler, "PaymentFeed");
            assert_eq!(the_fact(&letter).feed, FEED);
            holds(w, &letter, ("payment", "acc-3"));
            assert!(w.alerts().contains(&"LEDGER_MISMATCH".to_string()));
            done()
        },
    ),
    then(r#"^the fact of "pi_4" is not sent$"#, |w, _| {
        assert_eq!(recorded(w, "acc-4"), 0);
        assert_eq!(sent(w), ["pi_3"]);
        done()
    }),
    when(
        r#"^a release of "payment" can record it, and <what comes next>$"#,
        |w, _| {
            w.business("payment").turns_away(None);
            match &*w.row["what comes next"].clone() {
                "the operator puts the dead letter back" => {
                    let which = Which::Id(the_letter(w).id);
                    puts_back(w, which);
                }
                "the feed brings its next record" => confirmed(w, &["pi_5"]),
                other => panic!("nothing so: {other}"),
            }
            w.quiet();
            done()
        },
    ),
    then(
        r#"^"pi_3" and then "pi_4" are recorded, once each, and the dead letter has left the DLQ$"#,
        |w, _| {
            once_for(w, &named(3, 4));
            // The one that failed, and then both.
            assert_eq!(sent(w)[..3], ["pi_3", "pi_3", "pi_4"]);
            assert_eq!(w.letters(), []);
            done()
        },
    ),
    // C-2517
    given(
        r#"^an ingester whose source is a webhook, and aggregate "payment" fails for good on the fact of "pi_1" for account "acc-1"$"#,
        |w, _| {
            w.apps.ingesting.is_webhook = true;
            fails_on(w, "acc-1");
            let facts = vec![settled(w, "pi_1", "acc-1")];
            hands_in(w, facts, "pi_1");
            done()
        },
    ),
    when(
        r#"^payment "pi_2" of account "acc-1" and payment "pi_3" of account "acc-2" are handed in after it$"#,
        |w, _| {
            let facts = vec![settled(w, "pi_2", "acc-1"), settled(w, "pi_3", "acc-2")];
            hands_in(w, facts, "pi_3");
            done()
        },
    ),
    then(
        r#"^"pi_3" is recorded, and "pi_2" waits behind the dead letter of "pi_1"$"#,
        |w, _| {
            assert_eq!(
                ["acc-1", "acc-2"].map(|account| recorded(w, account)),
                [0, 1]
            );
            let letter = the_letter(w);
            let fact = the_fact(&letter).fact.clone().unwrap_or_default();
            let origin = angzarr_embedded::ids::external_fact_id("pi_1");
            assert_eq!(fact.page.and_then(|page| page.fact_id), Some(origin));
            w.business("payment").turns_away(None);
            puts_back(w, Which::Id(letter.id));
            w.quiet();
            assert_eq!(recorded(w, "acc-1"), 2, "it waited");
            done()
        },
    ),
    // C-2520
    given(
        r#"^dead letter 41 of "PaymentFeed" holds the fact of "pi_3", on which aggregate "payment" fails, and the fact of "pi_4" waits behind it$"#,
        |w, _| {
            fails_on(w, "acc-3");
            confirmed(w, &["pi_3", "pi_4"]);
            w.dlq.numbered(41, the_letter(w).id);
            w.dlq.before = w.letters();
            done()
        },
    ),
    then(
        r"^the call fails FAILED_PRECONDITION with reason ANGZARR_REASON_DEAD_LETTER_ONLY_COPY, and dead letter 41 is as it was$",
        |w, _| {
            let refused = w.dlq.refused().expect("refused");
            assert_eq!(refused.code, Code::FailedPrecondition);
            let reason = AngzarrReason::DeadLetterOnlyCopy.as_str_name();
            assert_eq!(refused.key, reason);
            assert_eq!(w.letters(), w.dlq.before);
            done()
        },
    ),
    then(
        r"^he is told which fact would be lost, by its type, its stream and its id$",
        |w, _| {
            let [of_type, stream, id] = the_lost(w);
            let refused = w.dlq.refused().expect("refused");
            let told = ["fact_type", "stream", "fact_id"].map(|name| &*refused.args[name]);
            assert_eq!(told, [&*of_type, &*stream, &*id]);
            done()
        },
    ),
    // C-2599
    then(
        r#"^dead letter 41 and its alert are gone, "pi_3" is never recorded, and "pi_4" is recorded$"#,
        |w, _| {
            assert_eq!(w.dlq.thrown_out, Some(Ok(())));
            w.quiet();
            assert_eq!(w.letters(), []);
            let paid = ["pi_3", "pi_4"].map(|id| recorded(w, &account_of(id)));
            assert_eq!(paid, [0, 1]);
            done()
        },
    ),
    then(
        r"^the log warns which fact was lost, by its type, its stream and its id, and holds nothing of what it says$",
        |w, _| {
            let lines = w.logged.of(log::FACT).into_iter();
            let lost = lines.filter(|line| line.field(log::OUTCOME) == Some("lost"));
            let lost: Vec<_> = lost.collect();
            let [line] = &lost[..] else {
                panic!("one line: {lost:?}");
            };
            assert_eq!(line.level, tracing::Level::WARN);
            let told = [log::FACT_TYPE, log::STREAM, log::FACT_ID];
            let told = told.map(|name| line.field(name).unwrap_or_default().to_string());
            assert_eq!(told, the_lost(w));
            // Its names, and whose it was; no field for what it says.
            let named: Vec<&str> = line.fields.keys().map(String::as_str).collect();
            let all = [
                log::ACT,
                log::COMPONENT,
                log::FACT_ID,
                log::FACT_TYPE,
                log::FEED,
                "message",
                log::OUTCOME,
                log::STREAM,
            ];
            assert_eq!(named, all);
            done()
        },
    ),
    // C-2595
    given(
        r#"^an ingester whose source is a webhook, and dead letter 41 of "PaymentFeed" holds the fact of "pi_1", on which aggregate "payment" fails, and payment "pi_2" of the same account waits behind it$"#,
        |w, _| {
            w.apps.ingesting.is_webhook = true;
            fails_on(w, "acc-1");
            let facts = ["pi_1", "pi_2"].map(|id| settled(w, id, "acc-1"));
            hands_in(w, facts.to_vec(), "");
            let letter = the_letter(w);
            holds(w, &letter, ("payment", "acc-1"));
            w.dlq.numbered(41, letter.id);
            w.business("payment").turns_away(None);
            assert_eq!(recorded(w, "acc-1"), 0);
            done()
        },
    ),
    then(
        r#"^"pi_1" is in no dead letter and is never recorded, and "pi_2" is recorded$"#,
        |w, _| {
            assert_eq!(w.dlq.thrown_out, Some(Ok(())));
            w.quiet();
            assert_eq!(w.letters(), []);
            assert_eq!(recorded(w, "acc-1"), 1);
            let last = w.business("payment").delivered().pop();
            let last = format!("{:?}", last.expect("sent"));
            assert!(last.contains("pi_2"), "{last}");
            done()
        },
    ),
    then(r#"^"pi_1" may be handed in again$"#, |w, _| {
        let facts = vec![settled(w, "pi_1", "acc-1")];
        hands_in(w, facts, "");
        assert_eq!(w.apps.ingesting.answered(), [DeliveryOutcome::Applied]);
        assert_eq!(recorded(w, "acc-1"), 2);
        done()
    }),
    // C-2593
    given(
        r#"^the fact of "pi_3" was for an account's stream that was ended, and is in a dead letter of "PaymentFeed"$"#,
        |w, _| {
            Box::pin(async move {
                let facts = vec![settled(w, "pi_2", "acc-3")];
                hands_in(w, facts, "pi_2");
                let account = w.cover("payment", "acc-3");
                ends(w, &account).await;
                confirmed(w, &["pi_3"]);
                assert_eq!(the_letter(w).handler, "PaymentFeed");
            })
        },
    ),
    when(r"^the operator throws the dead letter out$", |w, _| {
        Box::pin(async move { thrown_out(w).await })
    }),
    when(
        r#"^the source hands over "pi_3" again, corrected, for another account$"#,
        |w, _| {
            let facts = vec![settled(w, "pi_3", "acc-9")];
            hands_in(w, facts, "pi_3 corrected");
            done()
        },
    ),
    then(r#"^"pi_3" is recorded for that account$"#, |w, _| {
        assert_eq!(recorded(w, "acc-9"), 1);
        done()
    }),
    // C-1301
    given(
        r#"^an ingester's declaration whose sends name the command "(\w+)"$"#,
        |w, c| {
            w.apps.ingesting.name = String::new();
            w.apps.ingesting.declared = declaring(c.text(0));
            done()
        },
    ),
    when(r"^its code is generated$", |w, _| {
        w.apps.ingesting.generated = Some(generated(&w.apps.ingesting.declared));
        done()
    }),
    then(r#"^that is refused, naming "(\w+)"$"#, |w, c| {
        let generated = w.apps.ingesting.generated.take().expect("asked");
        let refused = generated.expect_err("refused");
        let named = format!("output_type=card.v1.{}", c.text(0));
        assert!(refused.contains("SENDS_NOT_INPUT"), "{refused}");
        assert!(refused.contains(&named), "{refused}");
        done()
    }),
    // C-2518
    when(
        r#"^"PaymentFeed" hands in "pi_1" and (a fact .+)$"#,
        |w, c| {
            confirmed(w, &["pi_0"]);
            let mut wrong = settled(w, "pi_2", "acc-2");
            match c.text(0) {
                "a fact of a type that its sends do not list" => {
                    let account = w.cover("payment", "acc-2");
                    wrong = w.fact(&account, "PaymentLost", "pi_2");
                }
                "a fact that names no root" => {
                    wrong.cover.as_mut().expect("a cover").root = None;
                }
                "a fact with no id, nor marked parts of one" => wrong = settled(w, "", "acc-2"),
                "a fact larger than the ingester's store takes" => {
                    let cause = Cause::new("too-large", []);
                    let large = StoreError::TooLarge { cause };
                    w.started().store.fail([Fault::Error(large)]);
                }
                other => panic!("nothing so: {other}"),
            }
            let facts = vec![settled(w, "pi_1", "acc-1"), wrong];
            hands_in(w, facts, "pi_2");
            done()
        },
    ),
    then(
        r#"^neither is saved, and the feed "payments-0" stands where it stood$"#,
        |w, _| {
            w.quiet();
            assert_eq!(
                ["acc-1", "acc-2"].map(|account| recorded(w, account)),
                [0, 0]
            );
            stands_after(w, "pi_0");
            done()
        },
    ),
    // C-2509
    given(
        r#"^an ingester "(\w+)" that has taken in a fact for "inventory" "([\w-]+)", which was (ended|deleted), and after it one for "inventory" "([\w-]+)"$"#,
        |w, c| {
            Box::pin(async move {
                has_ingester(w, c.text(0), ("inventory", "StockCounted"));
                let [over, open] = [1, 3].map(|at| w.cover("inventory", c.text(at)));
                let first = w.fact(&over, "StockCounted", "count-1");
                hands_in(w, vec![first], "count-1");
                match c.text(2) {
                    "ended" => ends(w, &over).await,
                    _ => deletes(w, &over).await,
                }
                w.begin();
                let facts = vec![
                    w.fact(&over, "StockCounted", "count-2"),
                    w.fact(&open, "StockCounted", "count-3"),
                ];
                hands_in(w, facts, "count-3");
            })
        },
    ),
    when(r"^the facts are sent$", |w, _| {
        w.quiet();
        done()
    }),
    then(
        r#"^the first is sent once, and one dead letter of "(\w+)" holds that fact with its stream, with reason (\w+), and an alert is raised once$"#,
        |w, c| {
            let letter = the_letter(w);
            assert_eq!(letter.handler, c.text(0));
            holds(w, &letter, ("inventory", "inv-7"));
            assert_eq!(why(&letter).code, c.text(1));
            assert_eq!(w.alerts(), [c.text(1)]);
            done()
        },
    ),
    then(r#"^"inventory" "([\w-]+)" records the second$"#, |w, c| {
        assert_eq!(w.pages(&w.cover("inventory", c.text(0))).len(), 1);
        done()
    }),
    then(
        r"^an operator who throws that dead letter out has removed the last copy of the fact$",
        |w, _| {
            Box::pin(async move {
                thrown_out(w).await;
                assert_eq!(w.letters(), []);
                w.quiet();
                assert_eq!(w.letters(), [], "nothing sends it again");
            })
        },
    ),
];

/// Whether `bytes` have the payee's name in them.
fn holds_name(bytes: &[u8]) -> bool {
    let name = PAYEE.as_bytes();
    bytes.windows(name.len()).any(|seen| seen == name)
}

/// The transfer's credit handed in, known by `id`.
fn credits(w: &mut Coordinator, id: &str) {
    let account = w.apps.ingesting.credited.clone();
    let account = w.cover("payment", &account);
    let credit = w.fact(&account, "AccountCredited", id);
    hands_in(w, vec![credit], id);
}

/// An operator throws out the one dead letter.
async fn thrown_out(w: &mut Coordinator) {
    let id = the_letter(w).id;
    throws_out(w, id).await;
    let answered = w.dlq.thrown_out.clone().expect("asked");
    answered.expect("thrown out");
}

/// `which` put back, by the App.
fn puts_back(w: &mut Coordinator, which: Which) {
    let running = w.started();
    let app = Arc::clone(&running.app);
    let put_back = async move {
        app.put_back(Some(which)).await.expect("put back");
        app.quiet().await;
    };
    running.block_on("the dead letter", put_back);
}

/// The scenario's time passes until each of `ids` is recorded, once.
fn passes_until_recorded(w: &mut Coordinator, ids: &[String]) {
    let clock = Arc::clone(&w.hosted().clock);
    until_passing(&clock, "it is recorded", || {
        let mut ids = ids.iter();
        ids.all(|id| recorded(w, &account_of(id)) > 0)
    });
    w.quiet();
    once_for(w, ids);
}

/// The ingester that the scenarios speak of runs, on a feed that begins at "pi_3".
pub(crate) fn has_the_feed(w: &mut Coordinator) {
    has_ingester(w, "PaymentFeed", ("payment", SETTLED));
    w.apps.ingesting.records = vec![("pi_3".to_string(), true)];
}

/// "PaymentFeed" has the fact of "pi_3" in the dead letter `n`, which "payment" takes now.
pub(crate) fn left_a_letter(w: &mut Coordinator, n: i64) {
    fails_on(w, "acc-3");
    confirmed(w, &["pi_3"]);
    w.dlq.numbered(n, the_letter(w).id);
    w.business("payment").turns_away(None);
}

/// That fact is recorded, once, and is in no dead letter.
pub(crate) fn the_letters_fact_is_recorded(w: &Coordinator) {
    once_for(w, &named(3, 3));
    assert_eq!(w.letters(), []);
}

fn stands_after(w: &mut Coordinator, id: &str) {
    let calls = calls(w);
    let feed = FEED.to_string();
    let asked = async move {
        let asked = PositionRequest { feed };
        calls.position(&asked, Deadline::NONE).await
    };
    let told = w.started().block_on("the position", asked);
    assert_eq!(told.expect("told").position, Some(place(id)));
}

/// `id` taken in by a copy that sends nothing any more.
fn gone_for_good(w: &mut Coordinator, id: &str) {
    let facts = each(w, &[id]);
    let request = request(w, facts, id);
    let kernel = Kernel::new(Settings::new(w.registry()));
    let name = w.apps.ingesting.name.clone();
    let file = w.hosted().file().to_path_buf();
    let taken = w.hosted().block_outside(async move {
        let store = Arc::new(outside_on(&file).await);
        let calls = kernel.ingester(&store, &name);
        let taken = ingest(calls.expect("an ingester"), request).await;
        store.close().await.expect("closed");
        taken
    });
    assert_eq!(taken.expect("confirmed"), [DeliveryOutcome::Applied]);
}

/// Two copies are handed the payment `pi_5`, and each is about to save it when the other
/// is.
fn at_one_moment(w: &mut Coordinator) {
    w.started();
    let other = w.copy();
    let facts = each(w, &["pi_5"]);
    let request = request(w, facts, "pi_5");
    let both = Arc::new(Barrier::new(2));
    let begun = [w.hosted().running(), &other].map(|copy| {
        let both = Arc::clone(&both);
        copy.store.before(At::TakeIn, move |_| {
            both.wait();
        });
        let calls = copy.app.ingester("PaymentFeed").expect("an ingester");
        copy.begin(ingest(calls, request.clone()))
    });
    for call in begun {
        let told = w.started().block_on("the call", call);
        w.apps.ingesting.told.push(told.expect("it does not panic"));
    }
    w.quiet();
    other.block_on("the other's work", other.app.quiet());
    other.stops();
}

/// The proto of a card's aggregate, which takes `command`, and of an ingester whose sends
/// name that command.
fn declaring(command: &str) -> String {
    format!(
        r#"syntax = "proto3";
package card.v1;
import "io/angzarr/v1/options.proto";

message Card {{
  option (io.angzarr.v1.component) = {{
    component_name: "card" aggregate: {{aggregate: "card"}} }};
  message Takes {{ {command} command = 1; }}
}}
message {command} {{
  option (io.angzarr.v1.command) = {{}};
  message Emits {{ Charged charged = 1; }}
}}
message Charged {{ int64 cents = 1; }}

message CardFeed {{
  option (io.angzarr.v1.component) = {{ component_name: "card-feed" ingester: {{}} }};
  message Sends {{ {command} command = 1; }}
}}
"#
    )
}

/// The code of a crate whose one proto is `declared`, as its build script makes it; or
/// why there is none.
fn generated(declared: &str) -> Result<(), String> {
    let fs = Rooted::temp().expect("a directory");
    let protos = Path::new("/card/proto");
    for dir in [protos, Path::new("/out")] {
        fs.create_dir_all(dir, Mode::DIR).expect("a directory");
    }
    let proto = protos.join("card.proto");
    let written = fs.write_atomic(&proto, declared.as_bytes(), Perms::Exact(Mode::FILE));
    written.expect("written");
    let out = Out {
        fs: &fs,
        dir: Path::new("/out"),
        protoc: Path::new("protoc"),
    };
    let of = Crate {
        dir: Path::new("/card"),
        name: "card",
        version: "1.0.0",
        links: false,
        handed: &[],
    };
    let made = Generation::new().generate_into(&out, &of);
    made.map(drop).map_err(|refused| refused.to_string())
}
