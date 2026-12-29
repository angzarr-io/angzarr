//! Why: other processes hear of a commit by the broker alone. What is committed
//! reaches it once the store has it, each stream in order, however long it is away,
//! and nobody who writes waits for it. What it sends when, and what other copies do
//! meanwhile, is angzarr-bus's tests'; over a real server, angzarr-bus-nats's.
//!
//! The clock is tokio's, stopped: it moves only when every task waits.

use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_bus::{Outcome, Report};
use angzarr_ports::faulty::FaultyStore;
use angzarr_ports::metrics::{Measure, OutboxWait, Recorder};
use angzarr_ports::{BoxFuture, EventStore as _};
use coded_diagnostic::Diagnostic;

use super::PUBLISHER;
use crate::angzarr_router::{cpb, error::CodedError, Deadline};
use crate::event_handler::tests::{account, Books, Scripted, View, World};
use crate::event_handlers::tests::reads;
use crate::toys::prelude::*;
use crate::toys::{self, ledger_root, registry, BrokerDown, Named};
use crate::v1::{event_page::Body, Cover, EventPage, Sequence};
use crate::{pack, Any, Misconfigured, OnRetryable, Registry, Settings};

const HOUR: Duration = Duration::from_secs(3600);

/// A broker: what it took, in order, and whether it takes anything.
#[derive(Clone, Default)]
struct Broker(Arc<Mutex<Holds>>);

#[derive(Default)]
struct Holds {
    taken: Vec<(Cover, EventPage)>,
    /// It refuses so many tries first.
    refuses: usize,
    /// It never takes the event at this sequence.
    never: Option<u64>,
    /// It does not answer to an event from this sequence on.
    hangs_from: Option<u64>,
}

impl Broker {
    fn refusing(tries: usize) -> Broker {
        let broker = Broker::default();
        broker.0.lock().unwrap().refuses = tries;
        broker
    }

    fn hangs(&self, hangs: bool) {
        self.hangs_from(hangs.then_some(0));
    }

    fn hangs_from(&self, sequence: Option<u64>) {
        self.0.lock().unwrap().hangs_from = sequence;
    }

    fn hangs_at(&self, page: &EventPage) -> bool {
        let from = self.0.lock().unwrap().hangs_from;
        from.is_some_and(|from| page.plain_sequence() >= from)
    }

    /// The events of `stream` that it took.
    fn pages_of(&self, stream: &Cover) -> Vec<EventPage> {
        let holds = self.0.lock().unwrap();
        let of = holds.taken.iter().filter(|(on, _)| on == stream);
        of.map(|(_, page)| page.clone()).collect()
    }

    fn sequences_of(&self, stream: &Cover) -> Vec<u64> {
        let pages = self.pages_of(stream);
        pages.iter().map(EventPage::plain_sequence).collect()
    }
}

impl angzarr_bus::Publish for Broker {
    type Error = BrokerDown;

    async fn publish<'a>(
        &'a self,
        stream: &'a Cover,
        pages: &'a [EventPage],
    ) -> Result<(), BrokerDown> {
        while self.hangs_at(&pages[0]) {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        let mut holds = self.0.lock().unwrap();
        let never = holds.never == Some(pages[0].plain_sequence());
        if holds.refuses > 0 || never {
            holds.refuses = holds.refuses.saturating_sub(1);
            return Err(BrokerDown::at(pages[0].plain_sequence()));
        }
        let taken = pages.iter().map(|page| (stream.clone(), page.clone()));
        holds.taken.extend(taken.collect::<Vec<_>>());
        Ok(())
    }
}

/// An application of the account, publishing to `broker`.
fn publishing(broker: &Broker, set: impl FnOnce(Settings) -> Settings) -> World {
    let to = Arc::new(broker.clone());
    World::new(registry(), |settings| set(settings.publish_to(to)))
}

fn deposited(cents: i64) -> Any {
    pack(&toys::account::Deposited { cents })
}

fn ledger() -> Cover {
    Cover {
        aggregate: "ledger".to_string(),
        root: Some(ledger_root()),
        edition: None,
    }
}

/// Why: a broker that is slow, or hangs, must cost no caller and no other handler
/// anything: their commit is the store's. It has each event, a policy's step's too,
/// whole and in its stream's order, once it answers.
#[tokio::test(start_paused = true)]
async fn nobody_who_writes_waits_for_the_broker_which_has_each_stream_in_order() {
    let (broker, policy) = (Broker::default(), Scripted::default());
    let mut registry = registry();
    registry.component_policy(Books(policy)).unwrap();
    let to = Arc::new(broker.clone());
    let world = World::new(registry, |settings| settings.publish_to(to));
    let handlers = world.running().await;
    broker.hangs(true);
    let began = tokio::time::Instant::now();
    for n in 1..=3 {
        world.commit(n).await;
    }
    assert_eq!(began.elapsed(), Duration::ZERO, "no caller waited");
    let waited = tokio::time::timeout(HOUR, handlers.quiet()).await;
    assert!(waited.is_err(), "the broker is at the first");
    assert_eq!(
        pages(&*world.store, &ledger()).len(),
        3,
        "the policy went on"
    );
    assert_eq!(broker.pages_of(&account()), []);

    broker.hangs(false);
    handlers.quiet().await;
    for stream in [account(), ledger()] {
        assert_eq!(broker.pages_of(&stream), pages(&*world.store, &stream));
    }
}

/// Why (C-1506, ruling 36): an outage outlasts any count of tries, and an event
/// given up in it would never reach a handler whose stream has no other. Each
/// sweep that left something is told, at the first event refused, an alert once the quick
/// ones are spent; it is no failure of the event, so nothing is on the DLQ. All goes on by
/// itself. No measure has it: how late the application's own handlers are would be hidden by
/// what sends to a broker.
#[tokio::test(start_paused = true)]
async fn an_outage_is_waited_out_told_and_leaves_no_dead_letter() {
    let (broker, measured) = (Broker::refusing(3 * 5), Arc::new(Recorder::new()));
    let world = publishing(&broker, |settings| {
        settings
            .metrics(measured.clone())
            .on_retryable(OnRetryable::default())
    });
    let heard = Arc::new(Mutex::new(Vec::new()));
    let told = Arc::clone(&heard);
    let handlers = (world.telling(Arc::new(move |report: &Report<'_>| {
        let Report::Failed(failed) = report else {
            return;
        };
        let of = (failed.subscription.clone(), failed.stream.clone());
        let what = (
            failed.sequence,
            Diagnostic::code(&failed.cause).to_string(),
            failed.outcome,
        );
        told.lock().unwrap().push((of, what));
    })))
    .await;
    for n in 1..=3 {
        world.commit(n).await;
    }
    handlers.quiet().await;
    assert_eq!(broker.sequences_of(&account()), [0, 1, 2]);
    assert_eq!(world.letters(), []);
    let quick = OnRetryable::default().max_retries;
    let each = (1..=5).map(|tries| {
        let alert = tries > quick;
        let of = (PUBLISHER.to_string(), account());
        let what = (
            Some(0),
            BrokerDown::CODE.to_string(),
            Outcome::Held { alert },
        );
        (of, what)
    });
    assert_eq!(*heard.lock().unwrap(), each.collect::<Vec<_>>());
    let of_an_event = |one: &Measure| {
        matches!(
            one,
            Measure::EventTook { .. } | Measure::EventLag { .. } | Measure::Duplicates { .. }
        )
    };
    let measures = measured.measures();
    assert!(!measures.iter().any(of_an_event), "{measures:?}");
}

/// Why (BUS-AWAY-002): whoever was alerted that a stream waits for the broker has to hear that
/// it waits no more, or he goes on looking for what is over. Once, however often he was alerted,
/// and not where he never was: an outage of a moment.
// @spec BUS-AWAY-002
#[tokio::test(start_paused = true)]
async fn an_alert_is_taken_back_once_the_broker_has_what_waited() {
    let quick = OnRetryable::default().max_retries as usize;
    let broker = Broker::refusing(quick + 2);
    let world = publishing(&broker, |settings| {
        settings.on_retryable(OnRetryable::default())
    });
    let heard = Arc::new(Mutex::new(Vec::new()));
    let told = Arc::clone(&heard);
    let handlers = (world.telling(Arc::new(move |report: &Report<'_>| {
        let what = match report {
            Report::Failed(failed) => match failed.outcome {
                Outcome::Held { alert: true } => ("alert", failed.sequence.unwrap()),
                _ => return,
            },
            Report::Released {
                subscription,
                stream,
                sequence,
            } => {
                assert_eq!((*subscription, *stream), (PUBLISHER, &account()));
                ("over", *sequence)
            }
            _ => panic!("it is never suspended"),
        };
        told.lock().unwrap().push(what);
    })))
    .await;
    world.commit(1).await;
    handlers.quiet().await;
    let once = [("alert", 0), ("alert", 0), ("over", 0)];
    assert_eq!(*heard.lock().unwrap(), once);

    broker.0.lock().unwrap().refuses = quick;
    world.commit(2).await;
    handlers.quiet().await;
    assert_eq!(broker.sequences_of(&account()), [0, 1]);
    assert_eq!(*heard.lock().unwrap(), once, "no alert, and no end of one");
}

/// Why: other programs miss what waits for the broker, and nothing in this one shows it. The
/// outbox's measures tell of it as of one more handler, so an operator sees an outage there
/// without a further measure to look at.
// @spec MANAGE-MEASURE-003
#[tokio::test(start_paused = true)]
async fn what_waits_for_the_broker_is_measured_under_the_publishers_name() {
    let (broker, measured) = (Broker::refusing(usize::MAX), Arc::new(Recorder::new()));
    let world = publishing(&broker, |settings| settings.metrics(measured.clone()));
    let handlers = world.running().await;
    let waiting = async || {
        measured.waits();
        tokio::time::sleep(Duration::from_nanos(1)).await;
        let waits = measured.waits().into_iter();
        let count = |one: OutboxWait| (one.handler, one.entries, one.dead_letters);
        waits.map(count).collect::<Vec<_>>()
    };
    world.commit(1).await;
    world.commit(2).await;
    assert_eq!(waiting().await, [(PUBLISHER.to_string(), 2, 0)]);

    broker.0.lock().unwrap().refuses = 0;
    handlers.quiet().await;
    assert_eq!(waiting().await, [(PUBLISHER.to_string(), 0, 0)]);
    let measures = measured.measures();
    let suspended = |one: &Measure| matches!(one, Measure::Suspended { .. });
    assert!(!measures.iter().any(suspended), "nobody can suspend it");
}

/// Why (C-2479): what is wrong with one event for the broker is not wrong with the next,
/// and a stream held up behind it would be held up for good. The handlers read what they
/// miss from here.
#[tokio::test(start_paused = true)]
async fn an_event_that_the_broker_refuses_stops_none_after_it() {
    let broker = Broker::default();
    broker.0.lock().unwrap().never = Some(1);
    let world = publishing(&broker, |settings| settings);
    let handlers = world.running().await;
    for n in 1..=3 {
        world.commit(n).await;
    }
    let waited = tokio::time::timeout(HOUR, handlers.quiet()).await;
    assert!(waited.is_err(), "it goes on trying");
    assert_eq!(broker.sequences_of(&account()), [0, 2]);

    broker.0.lock().unwrap().never = None;
    handlers.quiet().await;
    assert_eq!(broker.sequences_of(&account()), [0, 2, 1]);
}

/// Why (ruling 442, C-1541, C-2474): a store that was read for every event published would
/// be read as often as it is written. What the publisher was told of comes with its
/// save. What a crash left is sent at the next start, on a stream that has no other event
/// too, and that alone is read.
#[tokio::test(start_paused = true)]
async fn the_store_is_read_only_for_what_a_crash_left_unsent() {
    let broker = Broker::refusing(usize::MAX);
    let world = publishing(&broker, |settings| settings);
    let store = Arc::new(FaultyStore::new(Arc::clone(&world.store)));
    let handlers = world.running_over(&store).await;
    let read = reads(&store);
    world.commit(1).await;
    world.commit(2).await;
    let waited = tokio::time::timeout(HOUR, handlers.quiet()).await;
    assert!(waited.is_err(), "it goes on trying");
    assert_eq!(
        read.load(Ordering::SeqCst),
        0,
        "its events came with their saves"
    );
    // The process ends.
    drop(handlers);
    broker.0.lock().unwrap().refuses = 0;

    let handlers = world.running_over(&store).await;
    handlers.quiet().await;
    assert_eq!(broker.sequences_of(&account()), [0, 1]);
    assert_eq!(read.load(Ordering::SeqCst), 1, "the two that were left");
    let left = world.store.open_streams(PUBLISHER, None, 1).await;
    assert_eq!(left, Ok(vec![]), "and are left no more");
}

/// Why: the publisher keeps no place on a stream that could be behind, and sends what waits
/// by itself. An operator who asks for it by name is told that it is no event handler.
#[tokio::test(start_paused = true)]
async fn nobody_catches_the_publisher_up() {
    let broker = Broker::default();
    let world = publishing(&broker, |settings| settings);
    let handlers = world.running().await;
    let every = crate::toys::every_behind();
    let asked = (world.kernel).catch_up(&*world.store, PUBLISHER, every);
    let refused = asked.await.err().map(|refused| refused.to_string());
    let said = "ANGZARR_REASON_COMPONENT_NOT_FOUND component=angzarr.publisher";
    assert_eq!(refused.as_deref(), Some(said));
    world.commit(1).await;
    handlers.quiet().await;
    assert_eq!(world.position(PUBLISHER), 0, "it keeps none");
}

/// Why: a handler in another process has no upcaster of this store's aggregates, so
/// it would be given an old event in a form that it does not know. One that cannot
/// be put in its present form holds nothing up: its handler is told of it, reads it
/// here, and meets the failure at that event alone.
#[tokio::test(start_paused = true)]
async fn an_old_event_is_sent_in_its_present_form_or_announced() {
    let old = pack(&toys::account::v0::Credited { euros: 2 });
    let damaged = Any {
        value: vec![0xff].into(),
        ..old.clone()
    };
    let page = |sequence, event| EventPage {
        sequence: Some(Sequence::at(sequence)),
        body: Some(Body::Event(event)),
        ..EventPage::default()
    };
    let stored = [page(0, old), page(1, damaged), page(2, deposited(7))];
    let broker = Broker::default();
    let mut upcasts = Registry::new();
    toys::register::<toys::Account>(&mut upcasts, toys::account_upcaster()).unwrap();
    let to = Arc::new(broker.clone());
    let world = World::new(upcasts, |settings| settings.publish_to(to));
    let stream = account();
    let hearers = [angzarr_ports::Hearer {
        name: PUBLISHER,
        aggregate: "account",
    }];
    let mut write = Write::append("account", sref(&stream), 0, &stored);
    write.events.as_mut().expect("events").hearers = &hearers;
    world.store.write(write).await.expect("written");
    let handlers = world.running().await;
    handlers.quiet().await;
    let [present, _, last] = &stored;
    let present = EventPage {
        body: Some(Body::Event(deposited(200))),
        ..present.clone()
    };
    let sent = [present, stored[1].announced(), last.clone()];
    assert_eq!(broker.pages_of(&stream), sent);
}

/// Why (the bus's "Deletes"): a handler in another process forgets a stream only if
/// it is told of its delete, as of any event. What had not been sent is gone, and is
/// waited for by nothing.
#[cfg(feature = "purge")]
#[tokio::test(start_paused = true)]
async fn a_delete_is_sent_as_any_event_and_waits_for_nothing_it_took() {
    let broker = Broker::refusing(2);
    let world = publishing(&broker, |settings| settings);
    let handlers = world.running().await;
    world.commit(1).await;
    world.commit(2).await;
    let (stream, request) = (account(), toys::command_id(40));
    let purged = (world.kernel).purge(&*world.store, sref(&stream), 2, &request, toys::at(40));
    assert_eq!(purged.await, Ok(2));
    handlers.quiet().await;
    assert_eq!(broker.sequences_of(&stream), [2]);
    assert_eq!(broker.pages_of(&stream), pages(&*world.store, &stream));
}

/// Why: whoever was answered that a stream is deleted counts on its content being gone.
/// Several events go out in one turn, and the delete comes in the middle of it: the one
/// on its way cannot be called back, and none after it is sent but the delete.
#[cfg(feature = "purge")]
#[tokio::test(start_paused = true)]
async fn nothing_that_was_deleted_is_sent_after_the_send_under_way() {
    let broker = Broker::default();
    let world = publishing(&broker, |settings| settings);
    let handlers = world.running().await;
    let at_it = async || {
        let waited = tokio::time::timeout(HOUR, handlers.quiet()).await;
        assert!(waited.is_err(), "the broker is at one");
    };
    broker.hangs(true);
    for n in 1..=5 {
        world.commit(n).await;
    }
    at_it().await;
    // The first alone is a turn, and the four that came meanwhile are the next.
    broker.hangs_from(Some(1));
    at_it().await;
    let (stream, request) = (account(), toys::command_id(40));
    let purged = (world.kernel).purge(&*world.store, sref(&stream), 5, &request, toys::at(40));
    assert_eq!(purged.await, Ok(5));
    at_it().await;
    broker.hangs(false);
    handlers.quiet().await;
    assert_eq!(broker.sequences_of(&stream), [0, 1, 5]);
}

/// Why: what waits for the publisher is kept under a name, as for a handler. A component
/// of that name would share it, and each would take away what the other had to have.
#[test]
fn no_component_can_have_the_publishers_name() {
    struct Taken(View);
    impl Named for Taken {
        fn name(&self) -> &str {
            PUBLISHER
        }
    }
    impl cpb::ProjectorService for Taken {
        fn project<'a>(
            &'a self,
            request: &'a cpb::ProjectRequest,
            within: Deadline,
        ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
            self.0.project(request, within)
        }
    }
    let taken = Taken(View(Scripted::default()));
    let refused = registry().handler_projector(&["account"], taken).err();
    let duplicate = Misconfigured::DuplicateComponent {
        component: PUBLISHER.to_string(),
    };
    assert_eq!(refused, Some(duplicate));
}

/// Why: the settings hold a broker as `&dyn Publishes`, so the broker's
/// typed error is erased there, once; erased, it keeps what its reader
/// needs: its code and args (the report's reason and error) and its
/// `source` chain (the client library's own error under it).
#[test]
fn a_brokers_error_is_erased_with_its_code_args_and_source() {
    let store = Arc::new(MemoryStore::new());
    crate::toys::opened(&store, &Arc::new(registry()), 1, 0);
    let committed = pages(&store, &account());
    let broker = Broker::refusing(1);
    let publishes: &dyn crate::Publishes = &broker;
    let account = account();
    let failed = publishes.publish_committed(&account, &committed).ready();
    let failure = failed.expect_err("the broker refused");
    assert_eq!(Diagnostic::code(&*failure), BrokerDown::CODE);
    assert_eq!(failure.to_string(), "toy-broker-down sequence=0");
    let source = std::error::Error::source(&*failure).map(ToString::to_string);
    assert_eq!(source.as_deref(), Some("connection refused"));
}
