//! What an operator is alerted of while an application's store is in trouble
//! (store_failure.feature): which store, its failure, and whether a restart is
//! needed. An alert is a log line at error.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_embedded::angzarr_ports::faulty::WriteRecord;
use angzarr_embedded::angzarr_ports::RuntimeStore as _;
use angzarr_embedded::angzarr_router::error::Code;
use angzarr_embedded::log;
use angzarr_embedded::EventStore as _;
use angzarr_embedded_host::App;
use angzarr_proto_transport_distributed::v1::catch_up_request::Scope;
use angzarr_proto_transport_distributed::v1::CatchUpBehind;

use crate::tests::apps::{handed, records_each};
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::health::{trouble, waits_for_the_disk, NAME};
use crate::tests::hold::Hold;
use crate::tests::hosted::{until, until_passing, Store, UnderWay};
use crate::tests::policy::locked;
use crate::tests::projecting::{inline_named, run_inline, Pace};
use crate::tests::world::Coordinator;

/// What these scenarios hold between their steps.
#[derive(Default)]
pub(crate) struct Alerted {
    /// The pause before each try to write that failed, and how many alerts had
    /// been raised by then.
    tries: Vec<(Duration, usize)>,
    /// The write that hangs, and where.
    hangs: Option<(UnderWay, Arc<Hold>)>,
}

/// How many times the disk is tried: past the last pause that grows.
const TRIES: usize = 14;

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // C-1503
    given(
        r#"^an application whose store, SQLite, has a full disk, and an event of order "([\w-]+)" waiting for the projector "OrderSummary"$"#,
        |w, c| Box::pin(async move { waits_for_the_disk(w, c.text(0)).await }),
    ),
    when(
        r"^that work has been tried again several times, and could not be saved$",
        |w, _| {
            tried(w);
            done()
        },
    ),
    then(
        r"^the pauses grew, up to a limit, and none after that was longer$",
        |w, _| {
            let tries = &w.apps.alerted.tries;
            let pauses: Vec<_> = tries.iter().map(|(pause, _)| *pause).collect();
            let limit = pauses.last().expect("a pause");
            let grew = pauses.partition_point(|pause| pause < limit);
            assert!((3..TRIES - 1).contains(&grew), "{pauses:?}");
            assert!(pauses[..grew].is_sorted_by(|a, b| a < b), "{pauses:?}");
            assert!(pauses[grew..].iter().all(|p| p == limit), "{pauses:?}");
            done()
        },
    ),
    then(r"^an alert was raised at each try that failed$", |w, _| {
        let raised: Vec<_> = (w.apps.alerted.tries.iter())
            .map(|(_, alerts)| *alerts)
            .collect();
        // The writes that found the disk full raised theirs before.
        let before = raised[0] - 1;
        assert!(before > 0);
        assert!(raised.iter().copied().eq(before + 1..=before + TRIES));
        done()
    }),
    // C-1191
    given(r"^a started application whose store is SQLite$", |w, _| {
        w.business("order").sent("AddItem");
        w.started();
        done()
    }),
    when(r"^a command finds the store (.+)$", |w, c| {
        let trouble = trouble(&format!("is {}", c.text(0)));
        w.started().store.refuse_writes(Some(trouble));
        Box::pin(async move {
            let order = w.order();
            let command = w.command(&order, "AddItem");
            w.handle(command).await;
        })
    }),
    then(
        r"^an alert is raised that names the store, its failure, and that (.+) is needed$",
        |w, c| {
            let needed = c.text(0);
            let failure = match needed {
                "a restart" => "angzarr-ports-store-lost",
                _ => "angzarr-ports-store-damaged",
            };
            alerted(w, Some(failure), &format!("{needed} is needed"));
            done()
        },
    ),
    // C-1192
    given(
        r#"^a projector "OrderSummary" of aggregate "order", and a store, SQLite, in which the events of order "([\w-]+)" are damaged$"#,
        |w, c| {
            w.business("order").sent("RecordOrderPlaced");
            run_inline(w, NAME, "order");
            w.started();
            let order = w.cover("order", c.text(0));
            w.write(&order, &["OrderPlaced"]);
            let store = &w.hosted().running().store;
            (1..=READS).for_each(|nth| store.fail_read_with(nth, trouble("is damaged")));
            done()
        },
    ),
    given(
        r#"^a projector "OrderSummary" of aggregate "order", and a store, SQLite, in which an event of order "([\w-]+)" that "OrderSummary" has yet to handle is absent, though a later one is there$"#,
        |w, c| {
            w.business("order").sent("RecordOrderPlaced");
            run_inline(w, NAME, "order");
            w.started();
            let order = w.cover("order", c.text(0));
            w.write(&order, &["OrderPlaced", "OrderPlaced"]);
            w.hosted().changes("DELETE FROM events WHERE sequence = 0");
            done()
        },
    ),
    when(
        r#"^"OrderSummary" is to be handed the next event of order "[\w-]+"$"#,
        |w, _| {
            let logged = w.logged.clone();
            let running = w.hosted().running();
            let asked = looked_for(Arc::clone(&running.app));
            running.block_on("the catch-up", logged.during(asked));
            done()
        },
    ),
    then(
        r#"^no dead letter is written, "OrderSummary" is not suspended, and its position on order "([\w-]+)" is as it was$"#,
        |w, c| {
            assert_eq!(w.letters(), []);
            let suspended = w.hosted().outside(|store| store.suspensions(NAME));
            assert_eq!(suspended.expect("read"), []);
            assert_eq!(handed(w, NAME, c.text(0)), Vec::<String>::new());
            assert_eq!(w.position(NAME, &w.cover("order", c.text(0))), 0);
            done()
        },
    ),
    // C-1193
    given(
        r#"^a projector "OrderSummary" of aggregate "order", and a store, SQLite$"#,
        |w, _| {
            w.business("order").sent("RecordOrderPlaced");
            w.business("order").sent("RecordLater");
            run_inline(w, NAME, "order");
            done()
        },
    ),
    when(
        r#"^the store is lost while "OrderSummary" is handling an event$"#,
        |w, _| Box::pin(async move { lost_in_hand(w).await }),
    ),
    then(
        r"^an alert is raised that says that a restart is needed, and no dead letter is written for that event$",
        |w, _| {
            alerted(w, None, "a restart is needed");
            no_letter_was_asked_for(w);
            done()
        },
    ),
    then(
        r#"^once the application has restarted and that stream records its next event, "OrderSummary" is handed the event again, and then the new one$"#,
        |w, _| {
            Box::pin(async move {
                w.hosted().crash();
                let projector = inline_named(w, NAME).expect("a projector");
                locked(&projector.paces).clear();
                records_each(w, &[("order-1", "RecordLater")]).await;
                let handed = handed(w, NAME, "order-1");
                assert_eq!(handed, ["OrderPlaced", "OrderPlaced", "Later"]);
            })
        },
    ),
    // C-2268
    given(
        r"^a started application whose store is SQLite, a write of which has hung because (.+)$",
        |w, c| {
            match c.text(0) {
                "another process holds the store" => {
                    w.hosted().refuses_busy = true;
                    w.business("order").sent("AddItem");
                    w.started();
                    w.hosted().keep_busy();
                }
                _ => return Box::pin(async move { hangs_in_hand(w) }),
            }
            // It gives its turn up, and is sent again for as long.
            Box::pin(async move {
                let order = w.order();
                let command = w.command(&order, "AddItem");
                w.handle(command).await;
                let answer = w.answer();
                assert_eq!(answer.status(), Some(Code::Unavailable), "{answer:?}");
            })
        },
    ),
    when(
        r"^it has hung for longer than the application allows$",
        |w, _| {
            let clock = Arc::clone(&w.hosted().clock);
            until_passing(&clock, "it is found to hang", || !alerts(w).is_empty());
            done()
        },
    ),
    then(
        r"^an alert is raised that names the store and says that (.+)$",
        |w, c| {
            let said = match c.text(0) {
                "another process holds the store" => "which another process holds",
                _ => "which another write of this application holds",
            };
            alerted(w, None, said);
            done()
        },
    ),
    then(r"^(a|no) restart is asked for$", |w, c| {
        let asked = c.text(0) == "a";
        let liveness = w.started().conditions().statuses().liveness;
        assert_eq!(liveness, !asked);
        if let Some((call, hold)) = w.apps.alerted.hangs.take() {
            hold.let_go();
            let answer = w.hosted().running().block_on("the write", call);
            assert!(answer.expect("the call ends").is_ok());
        }
        done()
    }),
];

/// More reads of streams than one look for a stream's events takes.
const READS: u32 = 20;

/// The projector handed what it has yet to handle, as an operator asks, whatever
/// comes of it.
async fn looked_for(app: Arc<App<Arc<Store>>>) {
    let behind = Scope::Behind(CatchUpBehind { aggregate: None });
    if let Ok(mut streams) = app.catch_up(&(), NAME, behind).await {
        while streams.next().await.is_some() {}
    }
}

/// An alert of a store: its name, its failure's code, and what it says.
pub(crate) struct Alert {
    pub(crate) store: String,
    failure: String,
    says: String,
}

/// Every alert raised of a store.
pub(crate) fn alerts(w: &Coordinator) -> Vec<Alert> {
    let lines = w.logged.of(log::STORE).into_iter();
    lines
        .filter(|line| line.level.to_string() == "ERROR")
        .map(|line| {
            let named = |name| line.field(name).unwrap_or_default().to_string();
            Alert {
                store: named(log::STORE_NAME),
                failure: named(log::REASON),
                says: named("message"),
            }
        })
        .collect()
}

/// An operator was alerted, and of nothing else: by the store's name, of
/// `failure`, if a step names one, saying `said`.
fn alerted(w: &mut Coordinator, failure: Option<&str>, said: &str) {
    let store = w.started().store.name().to_string();
    let alerts = alerts(w);
    assert!(!alerts.is_empty(), "no alert is raised");
    for alert in &alerts {
        assert_eq!(alert.store, store);
        assert!(alert.says.contains(said), "{} of {said}", alert.says);
        assert!(failure.is_none_or(|failure| failure == alert.failure));
    }
}

/// The disk stays full while it is tried [`TRIES`] times.
fn tried(w: &mut Coordinator) {
    let store = Arc::clone(&w.started().store);
    let clock = Arc::clone(&w.hosted().clock);
    let slept = Arc::clone(&w.hosted().slept);
    for tried in store.probes()..store.probes() + u32::try_from(TRIES).expect("few") {
        until("it waits", || !paused(&slept).is_empty());
        let pauses = paused(&slept);
        locked(&slept).clear();
        let [pause] = pauses[..] else {
            panic!("one pause before a try: {pauses:?}");
        };
        let before = alerts(w).len();
        until_passing(&clock, "it is tried again", || store.probes() > tried);
        until("the try has failed", || alerts(w).len() > before);
        w.apps.alerted.tries.push((pause, alerts(w).len()));
    }
}

/// The waits asked of the clock that take any time.
fn paused(slept: &Mutex<Vec<Duration>>) -> Vec<Duration> {
    let slept = locked(slept);
    slept
        .iter()
        .filter(|wait| !wait.is_zero())
        .copied()
        .collect()
}

/// The store is lost as the projector is at the first event of "order-1".
async fn lost_in_hand(w: &mut Coordinator) {
    let hold = Arc::<Hold>::default();
    let projector = inline_named(w, NAME).expect("a projector");
    projector.paced(None, Pace::Blocks(Arc::clone(&hold)));
    w.hosted().settles = false;
    records_each(w, &[("order-1", "RecordOrderPlaced")]).await;
    hold.blocks(1);
    // What is waited for from here on is the store.
    locked(&w.hosted().slept).clear();
    let lost = trouble("is lost until a restart");
    w.started().store.refuse_writes(Some(lost));
    hold.let_go();
    until("the store is found lost", || !alerts(w).is_empty());
}

/// The App, which has put the event off, asked its store for no dead letter of it. The
/// store, lost, would have taken none, so that none is there says nothing.
fn no_letter_was_asked_for(w: &mut Coordinator) {
    let slept = Arc::clone(&w.hosted().slept);
    until("it waits", || !paused(&slept).is_empty());
    let writes = w.started().store.writes();
    let saved = |write: &WriteRecord| !write.positions.is_empty() && !write.landed;
    assert!(writes.iter().any(saved), "it was to be saved as handled");
    assert!(writes.iter().all(|write| write.failure.is_none()));
    assert_eq!(w.letters(), []);
}

/// A write of the application's own holds its store, and does not end.
fn hangs_in_hand(w: &mut Coordinator) {
    let hold = Arc::<Hold>::default();
    w.hosted().write_hangs = Some(Arc::clone(&hold));
    w.business("order").sent("AddItem");
    let order = w.order();
    let command = w.command(&order, "AddItem");
    w.started();
    w.hosted().hangs_midway();
    let call = w.begun(command.into());
    hold.blocks(1);
    w.apps.alerted.hangs = Some((call, hold));
}
