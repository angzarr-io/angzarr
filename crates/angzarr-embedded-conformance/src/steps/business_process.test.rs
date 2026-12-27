//! business_process.feature: business logic in a process of its own, given each
//! thing in a call of its own.
//!
//! The application is an [`App`] over a SQLite file, and its host's; the logic
//! runs in its children, real processes ([`Child`]). A call breaks off at the
//! moment that the child is told to break it off at, never when time says so;
//! time is the machine's, and every wait here is for something to happen, and
//! fails the scenario after [`SAFETY_NET`](crate::tests::hosted::SAFETY_NET).

use std::future::Future;
use std::num::NonZeroU64;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_coordinator::coded_diagnostic::{Arg, Diagnostic as _};
use angzarr_embedded::angzarr_bus::{Failed, Outcome};
use angzarr_embedded::angzarr_proto_transport_distributed::v1::{
    command_result, CommandHandlerCoordinatorService,
};
use angzarr_embedded::angzarr_router::error::{Code, CodedError};
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::v1::{CommandBook, Cover, EventBook, FactOrigin, ReferenceBook, Uuid};
use angzarr_embedded::{
    Any, Backoff, CommandBookExt as _, DeadLetterStore as _, Letter, OnRetryable, PositionKey,
    PositionStore as _, ReferenceBookExt as _, Registry, SignedDuration, Why,
};
use angzarr_embedded_host::angzarr_embedded_host_config::{
    ComponentKindConfig, HostConfig, StoreConfig, Supervision,
};
use angzarr_embedded_host::remote::causes;
use angzarr_embedded_host::report::Report;
use angzarr_embedded_host::{App, Host, TokioSpawn, TokioTime};
use angzarr_store_sqlite::{connect, SqliteStore};
use test_dir::TestDir;
use tokio::runtime::Runtime;

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::child::{self, Breaks, Child, Given, When, ORDER};
use crate::tests::hosted::{runtime, until};
use crate::tests::policy::locked;
use crate::tests::world::{sref, Coordinator};

const UPCASTER: &str = "OrderUpcaster";
/// How many tries the platform gives a handler.
const THREE: u32 = 3;
/// How much each of five events holds, so that all are more than a gRPC message
/// may be by itself, four megabytes.
const LARGE: usize = 3 << 19;

/// An application whose business logic runs in child processes.
pub(crate) struct Children {
    app: App<Arc<SqliteStore>>,
    children: Vec<Child>,
    /// Each failure of a handler that the host was told of.
    failed: Arc<Mutex<Vec<Failed>>>,
    /// How much each child had been given when the last When began.
    since: Vec<usize>,
    /// The message that a client sent, to be sent again.
    sent: Option<Message>,
    /// How the client was answered.
    answered: Option<Result<EventBook, CodedError>>,
    /// How many messages were made: each its own id.
    made: u8,
    /// How many events the order held before the message.
    held: usize,
    runtime: Runtime,
    _dir: TestDir,
}

/// A client's message.
#[derive(Clone)]
enum Message {
    Command(CommandBook),
    Fact(ReferenceBook),
}

impl Drop for Children {
    fn drop(&mut self) {
        // Its children end with it, and are waited for.
        let app = &self.app;
        self.runtime.block_on(async {
            app.shutdown(Duration::from_secs(5)).await;
            app.host().shutdown().await;
        });
    }
}

impl Children {
    /// The order aggregate, and `others` beside it, each in a child, every one
    /// tried as often as a platform that sets `tries` has it.
    fn run(others: &[(ComponentKindConfig, &str)], tries: u32) -> Children {
        let dir = TestDir::new("angzarr-conformance-children");
        let order = [(ComponentKindConfig::Aggregate, ORDER)];
        let children: Vec<Child> = (order.iter().chain(others))
            .map(|(kind, name)| Child::new(dir.path(), *kind, name))
            .collect();
        let runtime = runtime(2, None);
        let failed = Arc::default();
        let app = runtime.block_on(started(&dir, &children, tries, Arc::clone(&failed)));
        Children {
            app,
            since: vec![0; children.len()],
            children,
            failed,
            sent: None,
            answered: None,
            made: 0,
            held: 0,
            runtime,
            _dir: dir,
        }
    }

    fn child(&self, name: &str) -> &Child {
        let child = self.children.iter().find(|child| child.name == name);
        child.expect("one of its components")
    }

    /// What `name` was given since the last When began.
    fn given(&self, name: &str) -> Vec<Given> {
        let at = self.children.iter().position(|child| child.name == name);
        let at = at.expect("one of its components");
        self.children[at].given().split_off(self.since[at])
    }

    /// What a step does begins here.
    fn begins(&mut self) {
        self.since = (self.children.iter())
            .map(|child| child.given().len())
            .collect();
    }

    fn command(&mut self, stream: &Cover, name: &str, payload: Vec<u8>) -> Message {
        self.made += 1;
        let book = CommandBook::command(stream.clone(), any(name, payload));
        Message::Command(book.with_id(Uuid::from_bytes([self.made; 16])))
    }

    fn message(&mut self, stream: &Cover, name: &str) -> Message {
        if name != child::FACT {
            return self.command(stream, name, Vec::new());
        }
        let origin = FactOrigin {
            external_id: "shipment-7".to_string(),
            ..FactOrigin::default()
        };
        let payload = any(name, Vec::new());
        Message::Fact(ReferenceBook::fact(stream.clone(), payload, origin))
    }

    /// `message` as a client sends it, and how he is answered.
    fn sends(&self, message: &Message) -> Result<EventBook, CodedError> {
        let door: &dyn CommandHandlerCoordinatorService = &self.app;
        let accepted = self.block_on(async {
            match message {
                Message::Fact(book) => door.record(book, Deadline::NONE).await,
                Message::Command(book) => {
                    let result = door.handle(book, Deadline::NONE).await?;
                    match result.answer {
                        Some(command_result::Answer::Accepted(accepted)) => Ok(accepted),
                        other => panic!("nothing refuses it: {other:?}"),
                    }
                }
            }
        });
        accepted.map(|accepted| accepted.events.unwrap_or_default())
    }

    /// The order's `name`, sent, and accepted.
    fn records(&mut self, stream: &Cover, name: &str, payload: Vec<u8>) {
        let message = self.command(stream, name, payload);
        self.sends(&message).expect("accepted");
    }

    /// The last message sent again, until its logic can be reached.
    fn sends_again(&mut self) {
        let message = self.sent.clone().expect("a message");
        let mut answered = None;
        until("the logic is back", || {
            let answer = self.sends(&message);
            let away = matches!(&answer, Err(error) if error.code == Code::Unavailable);
            answered = Some(answer);
            !away
        });
        self.answered = answered;
    }

    fn block_on<T>(&self, work: impl Future<Output = T>) -> T {
        self.runtime.block_on(work)
    }

    /// The last failure that the client was answered.
    fn failure(&self) -> &CodedError {
        match self.answered.as_ref().expect("a client was answered") {
            Err(error) => error,
            Ok(events) => panic!("it was accepted: {events:?}"),
        }
    }

    fn events(&self, stream: &Cover) -> usize {
        let events = self.app.events(stream);
        self.block_on(events).expect("the store answers").len()
    }

    fn position(&self, handler: &str, stream: &Cover) -> u64 {
        let key = PositionKey {
            handler,
            stream: sref(stream),
        };
        let position = self.block_on(self.app.store().position(key));
        position.expect("the store answers")
    }

    fn letters(&self) -> Vec<Letter> {
        let letters = self.app.store().letters(None, None, None, usize::MAX);
        self.block_on(letters).expect("the store answers")
    }

    /// How many failures say that logic gave no answer, for `cause`.
    fn unanswered(&self, cause: &str) -> usize {
        let named = |failed: &&Failed| {
            let mut args = failed.cause.args().into_iter();
            args.any(|(_, arg)| matches!(arg, Arg::Str(text) if text == cause))
        };
        locked(&self.failed).iter().filter(named).count()
    }
}

fn any(name: &str, value: Vec<u8>) -> Any {
    Any {
        type_url: format!("type.googleapis.com/{}", child::message(name)),
        value: value.into(),
    }
}

/// The App of `children`, over a file in `dir`: nothing waits long.
async fn started(
    dir: &TestDir,
    children: &[Child],
    tries: u32,
    failed: Arc<Mutex<Vec<Failed>>>,
) -> App<Arc<SqliteStore>> {
    let ms = |ms| NonZeroU64::new(ms).expect("not zero");
    let config = HostConfig {
        components: children.iter().map(Child::component).collect(),
        supervision: Supervision {
            handshake_timeout_ms: ms(20_000),
            initial_backoff_ms: ms(20),
            max_backoff_ms: ms(40),
            ..Supervision::default()
        },
        store: StoreConfig::default(),
        retry: Default::default(),
    };
    let files = Arc::new(crate::tests::fs());
    // A socket's path is short, whatever `$TMPDIR` is.
    let host = Host::start(config, "/tmp", files, TokioTime::new()).await;
    let host = host.expect("its children start");
    let mut registry = Registry::new();
    host.register(&mut registry).expect("registered");
    let file = dir.path().join("angzarr.db");
    let connections = connect::to_write(&file, &Default::default()).await;
    let store = SqliteStore::over(connections.expect("the file opens"));
    let short = Backoff {
        initial: SignedDuration::from_millis(20),
        multiplier: 1.0,
        max: SignedDuration::from_millis(20),
        jitter: 0.0,
    };
    App::builder(Arc::new(store), registry, TokioTime::new())
        .host(host)
        .spawn_on(Arc::new(TokioSpawn::current()))
        .retry_on(short)
        .on_retryable(OnRetryable {
            max_retries: tries - 1,
            backoff: short,
            ..OnRetryable::default()
        })
        .on_serve_report(move |report: &Report<'_>| {
            let Report::Served { report, .. } = report;
            if let angzarr_embedded::angzarr_bus::Report::Failed(one) = report {
                locked(&failed).push((*one).clone());
            }
        })
        .start()
        .await
        .expect("it starts")
}

/// The scenario's application, [`Children::run`]: its logic, or its upcaster, in
/// children, as the row says. The feature's parser puts no value in the place of
/// a header of two words.
fn runs(w: &mut Coordinator, others: &[(ComponentKindConfig, &str)], tries: u32) {
    let place = ["logic runs", "upcaster runs"].map(|header| w.row.get(header));
    let place = place.into_iter().flatten().next().expect("a place");
    assert_eq!(place, "in a child process", "nothing here runs elsewhere");
    w.children = Some(Box::new(Children::run(others, tries)));
}

fn children(w: &mut Coordinator) -> &mut Children {
    w.children.as_mut().expect("its logic runs in children")
}

fn order_1(w: &Coordinator) -> Cover {
    w.cover("order", "order-1")
}

/// The sequence of each event in `given`.
fn sequences(given: &[Given]) -> Vec<u64> {
    given.iter().filter_map(|part| part.sequence).collect()
}

/// `order` holds events at sequences 0 to `last`, each `name`'s of the logic
/// itself.
pub(crate) fn holds(w: &mut Coordinator, order: &str, last: u64, (name, size): (&str, usize)) {
    let stream = w.cover("order", order);
    let children = children(w);
    for _ in 0..=last {
        children.records(&stream, name, vec![0; size]);
    }
}

/// A client sends order "order-1" the message `name`, and `child` breaks its call
/// off at `moment`.
fn breaks_off(w: &mut Coordinator, name: &str, (child, moment): (&str, When)) {
    let stream = order_1(w);
    let children = children(w);
    children.held = children.events(&stream);
    let message = children.message(&stream, name);
    children.begins();
    children.child(child).breaks(&Breaks::once(moment));
    children.answered = Some(children.sends(&message));
    children.sent = Some(message);
}

/// The client's command was accepted, and its event recorded.
pub(crate) fn is_accepted(w: &mut Coordinator) {
    let answered = children(w).answered.take().expect("answered");
    assert_eq!(answered.expect("accepted").pages.len(), 1);
}

/// The client was answered UNAVAILABLE, `code`, with `reason`, which `tells` him
/// that he may send the same again.
pub(crate) fn is_answered(w: &mut Coordinator, (code, reason): (&str, &str), tells: &str) {
    let failure = children(w).failure();
    assert_eq!((failure.code, &*failure.key), (Code::Unavailable, reason));
    assert_eq!(code, "UNAVAILABLE");
    assert_eq!(
        tells,
        ", which tells it that sending the same again may help"
    );
    assert!(angzarr_embedded_host::remote::is_retryable(failure));
}

/// Each of `orders` records OrderPlaced, one once the handler is done with the
/// other: a process that ends breaks every call off that it had, so an event
/// that it was given beside the one that ends it spends its tries with it.
pub(crate) fn each_places(w: &mut Coordinator, [first, second]: [&str; 2]) {
    let [first, second] = [first, second].map(|order| w.cover("order", order));
    let children = children(w);
    children.records(&first, "PlaceOrder", Vec::new());
    until("the first is given up", || !children.letters().is_empty());
    children.records(&second, "PlaceOrder", Vec::new());
}

/// `handler` handles the first event of `order`.
pub(crate) fn is_handled(w: &mut Coordinator, handler: &str, order: &str) {
    let stream = w.cover("order", order);
    let children = children(w);
    until("the order is handled", || {
        children.position(handler, &stream) == 1
    });
}

/// The one dead letter there is.
fn letter(children: &Children) -> Letter {
    let mut letters = children.letters();
    assert_eq!(letters.len(), 1, "{letters:?}");
    letters.remove(0)
}

/// The one dead letter holds the first event of order "order-1" with `reason`,
/// counting three failures, and an alert was raised.
fn given_up(w: &mut Coordinator, reason: &str) {
    let stream = order_1(w);
    let children = children(w);
    until("its dead letter", || !children.letters().is_empty());
    let letter = letter(children);
    assert_eq!(letter.stream, stream);
    assert_eq!(letter.event.plain_sequence(), 0);
    assert_eq!(letter.failures, THREE);
    match &letter.latest.why {
        Why::Reason(why) => assert_eq!(why.code, reason),
        Why::Transport(why) => assert!(names(why, reason), "{why:?}"),
    }
    until("an alert", || {
        let failed = locked(&children.failed);
        let given_up = |failed: &&Failed| failed.outcome == Outcome::DeadLettered;
        failed.iter().filter(given_up).count() == 1
    });
}

/// Whether `why`, packed, names `reason`.
fn names(why: &Any, reason: &str) -> bool {
    let reason = reason.as_bytes();
    why.value.windows(reason.len()).any(|part| part == reason)
}

/// `child` was given the first event of order "order-1" three times, by a process
/// each, and is not again, its stream having nothing new.
fn given_three_times(children: &Children, child: &str, of: impl Fn(&Given) -> bool) {
    until("three tries are over", || !children.letters().is_empty());
    children.block_on(children.app.quiet());
    let given = children.given(child);
    let by: Vec<u32> = given
        .iter()
        .filter(|one| of(one))
        .map(|one| one.by)
        .collect();
    let each: std::collections::BTreeSet<_> = by.iter().collect();
    assert_eq!((by.len(), each.len()), (3, 3), "{given:?}");
}

const HANDLERS: [(&str, ComponentKindConfig); 2] = [
    ("projector", ComponentKindConfig::Projector),
    ("policy", ComponentKindConfig::Policy),
];

/// The `kind` `name`, its logic and the order's each in a child, set to three
/// tries.
fn handler(w: &mut Coordinator, kind: &str, name: &str) {
    let of_kind = HANDLERS.iter().find(|(one, _)| *one == kind);
    let (_, kind) = of_kind.expect("a handler");
    runs(w, &[(*kind, name)], THREE);
}

pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // C-2360
    given(
        r#"^the aggregate "order", running <logic runs>$"#,
        |w, _| {
            runs(w, &[], 1);
            done()
        },
    ),
    given(
        r#"^the upcaster of "order", all of these being of old forms,, running <logic runs>$"#,
        |w, _| {
            let upcaster = (ComponentKindConfig::Upcaster, UPCASTER);
            runs(w, &[upcaster], 1);
            done()
        },
    ),
    given(
        r#"^the events of order "order-1" are together larger than any single message may be$"#,
        |w, _| {
            let old = children(w).children.len() > 1;
            let event = if old { "PlaceOrderOfOld" } else { "AddItem" };
            holds(w, "order-1", 4, (event, LARGE));
            done()
        },
    ),
    when(
        r#"^order "order-1" is sent an AddItem command(?:, which needs them in their new form)?$"#,
        |w, _| {
            let stream = order_1(w);
            let children = children(w);
            children.begins();
            let message = children.message(&stream, "AddItem");
            children.answered = Some(children.sends(&message));
            done()
        },
    ),
    then(
        r#"^(the aggregate "order"|the upcaster of "order", all of these being of old forms,) is given every one of these events, each once, in sequence order$"#,
        |w, c| {
            let upcaster = c.text(0).starts_with("the upcaster");
            let given = children(w).given(if upcaster { UPCASTER } else { ORDER });
            assert_eq!(sequences(&given), [0, 1, 2, 3, 4]);
            let events = given.iter().filter(|part| part.sequence.is_some());
            let whole: usize = events.map(|part| part.length).sum();
            assert_eq!(whole, 5 * LARGE, "each of them whole");
            done()
        },
    ),
    // C-2361
    given(
        r#"^the business logic of "order", running <logic runs>$"#,
        |w, _| {
            // A client's message is tried once: whatever fails, he hears of.
            runs(w, &[], 1);
            done()
        },
    ),
    when(
        r#"^a client sends order "order-1" an? (\w+) (?:command|fact), and the call to the logic breaks off (.+)$"#,
        |w, c| {
            let moment = match c.text(1) {
                "after it was given the events at sequences 0 to 2" => When::Given(3),
                "after it was given everything, before it answered" => When::Everything,
                "after its answer had begun to arrive, before the call ended" => When::Answered(1),
                other => panic!("no moment of a call: {other}"),
            };
            breaks_off(w, c.text(0), (ORDER, moment));
            done()
        },
    ),
    then(r#"^order "order-1" holds nothing new$"#, |w, _| {
        let stream = order_1(w);
        let children = children(w);
        assert_eq!(children.events(&stream), children.held);
        done()
    }),
    then(
        r"^if the logic had not been given the message itself, it decided nothing$",
        |w, _| {
            // It answers its message, the last that it is given: with none of it
            // written down, there was nothing to decide.
            let given = children(w).given(ORDER);
            let message = given.iter().find(|part| part.sequence.is_none());
            match given.len() {
                3 => assert_eq!(message, None),
                _ => assert_eq!(sequences(&given), [0, 1, 2, 3, 4]),
            }
            done()
        },
    ),
    when(
        r"^the logic can be reached, and the client sends the same again$",
        |w, _| {
            children(w).sends_again();
            done()
        },
    ),
    then(r"^it is accepted, and recorded once$", |w, _| {
        let stream = order_1(w);
        let children = children(w);
        let answered = children.answered.take().expect("answered");
        let recorded = answered.expect("accepted").pages;
        let sequence = recorded.iter().map(|page| page.plain_sequence());
        assert_eq!(sequence.collect::<Vec<_>>(), [children.held as u64]);
        assert_eq!(children.events(&stream), children.held + 1);
        done()
    }),
    // C-2362
    given(
        r#"^the (projector|policy) "(\w+)" of aggregate "order", its business logic running <logic runs>, set to three tries(?:, and started again whenever it ends)?$"#,
        |w, c| {
            handler(w, c.text(0), c.text(1));
            done()
        },
    ),
    when(
        r#"^order "order-1" records OrderPlaced, and the call that gives it to the (?:projector|policy) "(\w+)" breaks off before it is answered$"#,
        |w, c| {
            let stream = order_1(w);
            let children = children(w);
            let child = children.child(c.text(0));
            child.breaks(&Breaks::once(When::Everything));
            child.stays_away();
            children.records(&stream, "PlaceOrder", Vec::new());
            until("it is given the event", || {
                children.given(c.text(0)).len() == 1
            });
            done()
        },
    ),
    then(
        r#"^that counts as one failed try, and the position of the (?:projector|policy) "(\w+)" does not pass the event$"#,
        |w, c| {
            let stream = order_1(w);
            let children = children(w);
            until("a try counts", || {
                children.unanswered(causes::BROKEN_OFF) == 1
            });
            assert_eq!(children.position(c.text(0), &stream), 0);
            done()
        },
    ),
    then(
        r"^however long the logic then stays away, no further try is counted and no dead letter is written$",
        |w, _| {
            // Far more tries than the three that it is set to.
            let children = children(w);
            until("it is found away again and again", || {
                children.unanswered(causes::NOT_RUNNING) >= 10
            });
            assert_eq!(children.unanswered(causes::BROKEN_OFF), 1);
            assert_eq!(children.letters(), []);
            done()
        },
    ),
    when(r"^the logic can be reached$", |w, _| {
        let children = children(w);
        children.children[1].can_be_reached();
        done()
    }),
    then(
        r"^it is given the event again, with no later event of the order needed$",
        |w, _| {
            let children = children(w);
            let name = children.children[1].name.clone();
            until("it is given again", || children.given(&name).len() == 2);
            assert_eq!(sequences(&children.given(&name)), [0, 0]);
            done()
        },
    ),
    then(
        r#"^the position of the (?:projector|policy) "(\w+)" is past the event$"#,
        |w, c| {
            let stream = order_1(w);
            let children = children(w);
            until("it is past the event", || {
                children.position(c.text(0), &stream) == 1
            });
            assert_eq!(children.letters(), []);
            done()
        },
    ),
    // C-2378
    given(
        r#"^its process ends each time it is given the OrderPlaced event of order "order-1"$"#,
        |w, _| {
            let of = child::hex(order_1(w).root.as_ref());
            children(w).children[1].breaks(&Breaks {
                when: When::Everything,
                of: Some(of),
                each: true,
            });
            done()
        },
    ),
    then(
        r#"^the (?:projector|policy) "(\w+)" is given the event of order "order-1" three times, each once its logic is back, and then no more$"#,
        |w, c| {
            let of = child::hex(order_1(w).root.as_ref());
            given_three_times(children(w), c.text(0), |one| one.of == of);
            done()
        },
    ),
    then(
        r"^one dead letter holds that event with the reason, counting three failures, and an alert is raised$",
        |w, _| {
            given_up(w, "ANGZARR_REASON_HANDLER_UNAVAILABLE");
            done()
        },
    ),
    then(
        r#"^the policy "(\w+)" handles the OrderPlaced event of order "order-2"$"#,
        |w, c| {
            is_handled(w, c.text(0), "order-2");
            done()
        },
    ),
    // C-2363
    given(
        r#"^the "order" upcaster, running <upcaster runs>, and order "order-1" that holds events of old forms at sequences 0 to 4$"#,
        |w, _| {
            let upcaster = (ComponentKindConfig::Upcaster, UPCASTER);
            runs(w, &[upcaster], 1);
            holds(w, "order-1", 4, ("PlaceOrderOfOld", 0));
            done()
        },
    ),
    when(
        r#"^a client sends order "order-1" an AddItem command, and the upcaster's call breaks off after it translated the first three$"#,
        |w, _| {
            breaks_off(w, "AddItem", (UPCASTER, When::Answered(3)));
            done()
        },
    ),
    then(
        r"^business logic is given nothing, and the client is answered UNAVAILABLE with reason (\w+)$",
        |w, c| {
            let children = children(w);
            assert_eq!(children.given(ORDER), []);
            let failure = children.failure();
            assert_eq!(
                (failure.code, &*failure.key),
                (Code::Unavailable, c.text(0))
            );
            done()
        },
    ),
    when(
        r"^the upcaster can be reached, and the client sends the command again$",
        |w, _| {
            let children = children(w);
            children.begins();
            children.sends_again();
            done()
        },
    ),
    then(
        r"^business logic is given all five in their new form, and the command is accepted$",
        |w, _| {
            let children = children(w);
            assert_eq!(sequences(&children.given(UPCASTER)), [0, 1, 2, 3, 4]);
            let given = children.given(ORDER);
            assert_eq!(sequences(&given), [0, 1, 2, 3, 4]);
            let events = given.iter().filter(|part| part.sequence.is_some());
            assert!({ events }.all(|part| part.name == child::NEW), "{given:?}");
            let answered = children.answered.take().expect("answered");
            assert_eq!(answered.expect("accepted").pages.len(), 1);
            done()
        },
    ),
    // C-2382
    given(
        r#"^the projector "(\w+)" of aggregate "order", set to three tries, whose upcaster, running <upcaster runs>, is started again whenever it ends$"#,
        |w, c| {
            let upcaster = (ComponentKindConfig::Upcaster, UPCASTER);
            let projector = (ComponentKindConfig::Projector, c.text(0));
            runs(w, &[projector, upcaster], THREE);
            done()
        },
    ),
    given(
        r#"^the upcaster's process ends each time it is given the old form of the OrderPlaced event of order "order-1"$"#,
        |w, _| {
            children(w).child(UPCASTER).breaks(&Breaks {
                when: When::Everything,
                of: None,
                each: true,
            });
            done()
        },
    ),
    when(
        r#"^order "order-1" has that event to be handled$"#,
        |w, _| {
            holds(w, "order-1", 0, ("PlaceOrderOfOld", 0));
            done()
        },
    ),
    then(
        r"^the upcaster is given it three times, each once it is back, and then no more$",
        |w, _| {
            given_three_times(children(w), UPCASTER, |one| one.name == child::OLD);
            done()
        },
    ),
    then(
        r"^one dead letter holds the event with reason (\w+), counting three failures, and an alert is raised$",
        |w, c| {
            given_up(w, c.text(0));
            done()
        },
    ),
];
