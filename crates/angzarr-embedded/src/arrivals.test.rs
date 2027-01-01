//! One log line says what became of a command or fact, each time one arrives
//! (AGG-RECORD-002): a client's, a handler's, a malformed one, and one whose
//! caller leaves. C-1600 and C-2260 have what a client sees of it.

use tracing::Level;

use super::direct_tests::{does, message, noted, notes, Does, Rule, World, HOUR, POLICY};
use crate::angzarr_router::error::{AngzarrReason, Code};
use crate::log;
use crate::testing::{Fault, Logged, LoggedEvent};
use crate::toys::{at, command_id, cover, fact};
use crate::v1::{CommandBook, Cover, Uuid};
use crate::CommandBookExt as _;

/// The lines that tell of commands and facts, in no order between the two.
fn arrivals(logged: &Logged) -> Vec<LoggedEvent> {
    let targets = [log::COMMAND, log::FACT, log::HANDLER];
    targets.iter().flat_map(|to| logged.of(to)).collect()
}

/// The lines to `stream`, each its level, its outcome and why.
fn told(logged: &Logged, stream: &Cover) -> Vec<(Level, String, String)> {
    let stream = crate::error::cover_text(stream);
    let of = |line: &LoggedEvent, name| line.field(name).unwrap_or_default().to_string();
    (arrivals(logged).iter())
        .filter(|line| line.field(log::STREAM) == Some(&*stream))
        .map(|line| (line.level, of(line, log::OUTCOME), of(line, log::REASON)))
        .collect()
}

fn line(level: Level, outcome: &str, reason: &str) -> (Level, String, String) {
    (level, outcome.to_string(), reason.to_string())
}

/// Why (AGG-RECORD-002): what a handler sent is asked after as what a client did.
/// Each time that it is sent is an arrival, as all of them are again with their event, and a refusal is told by its type
/// alone: its fields may hold what is not to be read in a log.
#[tokio::test(start_paused = true)]
async fn each_message_of_a_handler_leaves_a_line_as_it_arrives() {
    let rule = Rule::new((POLICY, "order"), |value, _| {
        vec![
            does("stock", 7, value),
            does("stock", 8, value),
            notes("stock", 9, value),
        ]
    });
    let world = World::usual([rule]);
    let [taking, refusing, away] = [7, 8, 9].map(|n| cover("stock", n));
    world.desk.answers(&refusing, [Does::Refuses; 2]);
    world.desk.answers(&away, [Does::Away]);
    let live = world.started().await;
    let logged = Logged::new();
    let _here = tracing::dispatcher::set_default(&logged.dispatch());
    world.records("order", 1, 10).await;
    live.quiet().await;
    let accepted = || line(Level::INFO, "accepted", "");
    let repeated = line(Level::INFO, "repeated", "");
    assert_eq!(told(&logged, &taking), [accepted(), repeated]);
    let refused = line(Level::INFO, "refused", "test.stock.v1.No");
    assert_eq!(told(&logged, &refusing), [refused.clone(), refused]);
    let failed = line(
        Level::WARN,
        "failed",
        AngzarrReason::HandlerUnavailable.as_str_name(),
    );
    assert_eq!(told(&logged, &away), [failed, accepted()]);
    let lines = logged.of(log::COMMAND);
    let refused = lines.iter().find(|line| line.field(log::REASON).is_some());
    let named: Vec<&str> = (refused.expect("one").fields.keys())
        .map(String::as_str)
        .collect();
    let names = [
        log::COMMAND_ID,
        log::COMMAND_TYPE,
        "message",
        log::OUTCOME,
        log::REASON,
        log::STREAM,
    ];
    assert_eq!(named, names, "nothing of the message or the refusal");
}

/// Why (BUS-STUCK-008, AGG-RECORD-002): a compensation that nobody will record is an
/// alert, and the alert is its event's dead letter, so the line of its arrival is
/// none: told twice, one trouble would look like two.
#[tokio::test(start_paused = true)]
async fn a_compensation_to_a_stream_that_is_over_is_told_of_in_one_line() {
    let rule = Rule::new((POLICY, "order"), |value, _| match value {
        10 => vec![does("stock", 7, value)],
        _ => Vec::new(),
    });
    let world = World::of([rule.refused(|_| noted(98))]);
    world.records("order", 1, 10).await;
    world.desk.answers(&cover("stock", 7), [Does::Refuses]);
    let over = AngzarrReason::StreamEnded.as_str_name();
    let ended = Does::Fails(Code::FailedPrecondition, over);
    world.desk.answers(&cover("order", 1), [ended]);
    let logged = Logged::new();
    let _here = tracing::dispatcher::set_default(&logged.dispatch());
    let live = world.started().await;
    let caught = world.caught_up(1).await;
    live.quiet().await;
    assert_eq!(caught.as_str_name(), "CATCH_UP_OUTCOME_CAUGHT_UP");
    let told = told(&logged, &cover("order", 1));
    assert_eq!(told, [line(Level::WARN, "failed", over)]);
    assert_eq!((world.letter(), world.alerts()), ((0, over.to_string()), 1));
}

/// Why (C-1714, AGG-RECORD-002): a fact that meets a bug is an operator's to
/// hear of, in the one line that says what became of it.
#[tokio::test(start_paused = true)]
async fn a_clients_fact_that_meets_a_bug_is_told_of_in_the_one_alert() {
    let world = World::of([]);
    let order = cover("order", 1);
    let bug = Does::Fails(Code::Internal, "LEDGER_MISMATCH");
    world.desk.answers(&order, [bug]);
    let book = fact(order.clone(), message("order", "Note", 10), "outside-1");
    let logged = Logged::new();
    let when = at(1);
    let recorded = world.kernel.record_any(&*world.store, book, when);
    assert!(logged.during(recorded).await.is_err(), "a bug");
    let lines = arrivals(&logged);
    let [alert] = &lines[..] else {
        panic!("one line: {lines:?}");
    };
    assert_eq!((alert.level, &*alert.target), (Level::ERROR, log::HANDLER));
    let id = crate::ids::external_fact_id("outside-1").to_string();
    assert_eq!(alert.field(log::FACT_ID), Some(&*id));
    assert_eq!(alert.field(log::COMMAND_ID), None, "it is a fact");
}

/// Why (C-2446): a client's command that ends the program is answered to that client
/// alone, who may send it again and again, so an operator is alerted; a program that is
/// only away is told of where its state is, not once for each command.
#[tokio::test(start_paused = true)]
async fn a_clients_command_open_when_its_program_ends_raises_an_alert() {
    for (does, level) in [(Does::Ends, Level::ERROR), (Does::Away, Level::WARN)] {
        let world = World::of([]);
        let order = cover("order", 1);
        world.desk.answers(&order, [does]);
        let logged = Logged::new();
        let sent = logged.during(world.sends(&order, 10)).await;
        assert!(sent.is_err(), "no answer");
        let away = AngzarrReason::HandlerUnavailable.as_str_name();
        assert_eq!(told(&logged, &order), [line(level, "failed", away)]);
    }
}

/// Why (AGG-RECORD-002, C-1124): a caller whose time is up hears nothing of its
/// command, and asks the log. A line that is missing there says that the command
/// never came.
#[tokio::test(start_paused = true)]
async fn a_command_whose_caller_leaves_is_told_of_as_unanswered() {
    let world = World::of([]);
    let order = cover("order", 1);
    world.desk.answers(&order, [Does::Hangs]);
    let logged = Logged::new();
    let _here = tracing::dispatcher::set_default(&logged.dispatch());
    let left = tokio::time::timeout(HOUR, world.sends(&order, 10)).await;
    assert!(left.is_err(), "nobody answered");
    let unanswered = line(Level::WARN, "unanswered", "");
    assert_eq!(told(&logged, &order), [unanswered]);
}

/// Why (AGG-RECORD-002, C-1600): the log answers whether a command was carried
/// out, and this one was, when it first came. Said to be a repeat, it would have
/// the reader look for an arrival before it that there never was.
#[tokio::test(start_paused = true)]
async fn a_command_whose_writes_answer_is_lost_is_told_of_as_accepted() {
    let world = World::usual([]);
    let order = cover("order", 1);
    world.store.fail([Fault::LandsThenFails]);
    let logged = Logged::new();
    let _here = tracing::dispatcher::set_default(&logged.dispatch());
    let book = CommandBook::command(order.clone(), message("order", "Do", 10));
    let book = book.with_id(command_id(1));
    for _ in 0..2 {
        world.sent(book.clone()).await.expect("answered");
    }
    assert_eq!(world.recorded("order", 1), [10], "recorded once");
    let first = line(Level::INFO, "accepted", "");
    let again = line(Level::INFO, "repeated", "");
    assert_eq!(told(&logged, &order), [first, again]);
}

/// Why (C-2260): a sender asks after its fact by the id that it is known by, which
/// follows from what the fact says of itself, also when it is refused.
#[tokio::test]
async fn an_outside_fact_that_is_refused_is_told_of_by_its_id() {
    let world = World::of([]);
    let mut book = fact(cover("order", 1), message("order", "Note", 10), "outside-1");
    book.page.as_mut().unwrap().payload = None;
    let (logged, when) = (Logged::new(), at(1));
    let recorded = world.kernel.record_any(&*world.store, book, when);
    assert!(logged.during(recorded).await.is_err(), "refused");
    let [line] = &logged.of(log::FACT)[..] else {
        panic!("one line");
    };
    let id = crate::ids::external_fact_id("outside-1").to_string();
    assert_eq!(line.field(log::FACT_ID), Some(&*id));
}

/// Why (ruling 93, AGG-RECORD-002): a name that nothing here has is what is wrong
/// with the message. An operator who is not told it cannot tell a misspelt sender
/// from a release that is missing.
#[tokio::test]
async fn a_name_that_nothing_here_is_called_is_logged_as_it_came() {
    let world = World::of([]);
    let order = || cover("order", 1);
    let to = |cover: Cover| {
        CommandBook::command(cover, message("order", "Do", 10)).with_id(crate::toys::another_id())
    };
    let mut edition = order();
    edition.edition = Some("draft".to_string());
    let mut aggregate = order();
    aggregate.aggregate = "ordre".to_string();
    let mut typed = to(order());
    let payload = typed.page.as_mut().and_then(|page| page.payload.as_mut());
    payload.unwrap().type_url = "type.googleapis.com/test.order.v9.Do".to_string();
    let logged = Logged::new();
    let _here = tracing::dispatcher::set_default(&logged.dispatch());
    let stream = crate::error::cover_text;
    let sent = [
        (to(edition.clone()), log::STREAM, stream(&edition)),
        (to(aggregate.clone()), log::STREAM, stream(&aggregate)),
        (typed, log::COMMAND_TYPE, "test.order.v9.Do".to_string()),
    ];
    for (book, field, name) in sent {
        world.sent(book).await.expect_err("refused");
        let line = arrivals(&logged).pop().expect("a line");
        assert_eq!(line.field(field), Some(&*name));
    }
    let (names, when) = (["Nobody".to_string()], at(1));
    let waited = (world.kernel).handle_sync(&*world.store, to(order()), &names, when);
    waited.await.expect_err("refused");
    let line = logged.of(log::COMMAND).pop().expect("a line");
    let error = line.field(log::ERROR).expect("the error");
    assert!(error.contains("handler=Nobody"), "{error}");
}

/// Why (ruling 93; diagnostics.md, sections 1 and 6): the log is where an operator
/// reads another party's text word for word, and business logic's own args, for the
/// answer to the caller may be shortened. Only a value out of the message's payload
/// is not a log's to keep, by whatever way the error came.
#[test]
fn an_error_is_logged_as_it_is_but_for_a_payloads_value() {
    use coded_diagnostic::{Arg, Report};
    let nested = |report: Report| Arg::Nested(Box::new(report));
    let text = "disk I/O error: \"state.db\", line 1\nno space left on device";
    let whole = [
        Report::new("ANGZARR_REASON_STORE_UNAVAILABLE")
            .arg("cause", "angzarr-store-sqlite-io")
            .arg("cause.errno", "5")
            .arg("cause.ext_err_txt", text),
        // Its own args are business logic's to name, whatever they are called.
        Report::new("LEDGER_MISMATCH")
            .arg("key", "till-3")
            .arg("value", 7_i64),
        Report::new("angzarr-embedded-upcast").arg(
            "error",
            nested(Report::new("LEDGER_MISMATCH").arg("ext_err_txt", text)),
        ),
    ];
    for error in whole {
        assert_eq!(log::without_payload(&error).to_string(), error.to_string());
    }
    let wire = || crate::WireError::UnknownEnum {
        message: "test.v1.Do",
        field: "colour",
        value: 7,
    };
    let undefined = "angzarr-embedded-wire-unknown-enum";
    let left = [
        (
            Report::of(&wire()),
            format!("{undefined} message=test.v1.Do field=colour"),
        ),
        (
            Report::new("angzarr-embedded-invalid-payload")
                .arg("reason", nested(Report::of(&wire()))),
            format!(
                "angzarr-embedded-invalid-payload reason={undefined} \
                 reason.message=test.v1.Do reason.field=colour"
            ),
        ),
        // As it comes from another process, flattened.
        (
            Report::new("ANGZARR_REASON_UNHANDLED_HANDLER_ERROR")
                .arg("cause", undefined)
                .arg("cause.field", "colour")
                .arg("cause.value", "7"),
            format!("ANGZARR_REASON_UNHANDLED_HANDLER_ERROR cause={undefined} cause.field=colour"),
        ),
    ];
    for (error, logged) in left {
        assert_eq!(log::without_payload(&error).to_string(), logged);
    }
}

/// What is wrong with a message, the edit that makes it so, why it is refused,
/// and the stream and the id that could be read.
type Malformed = (
    &'static str,
    fn(&mut CommandBook),
    &'static str,
    Option<&'static str>,
    bool,
);

const MALFORMED: [Malformed; 4] = [
    (
        "no stream",
        |book| book.cover = None,
        "angzarr-embedded-malformed-no-cover",
        None,
        true,
    ),
    (
        "a root that is none",
        |book| book.cover.as_mut().unwrap().root = Some(junk()),
        "angzarr-embedded-malformed-bad-root",
        Some("order/"),
        true,
    ),
    (
        "an id that is none",
        |book| book.page.as_mut().unwrap().command_id = Some(junk()),
        "angzarr-embedded-malformed-bad-command-id",
        Some("order/00000000-0000-0000-0000-000000000001"),
        false,
    ),
    (
        "no page",
        |book| book.page = None,
        "angzarr-embedded-malformed-no-page",
        Some("order/00000000-0000-0000-0000-000000000001"),
        false,
    ),
];

/// Bytes that are no id.
fn junk() -> Uuid {
    Uuid {
        value: b"4111 1111 1111 1111".as_slice().into(),
    }
}

/// Why (C-2260): a sender's mistake is found by the line that names it, however
/// little of the message can be read. Bytes that a client put where an id goes
/// are not told: nobody knows what they are.
#[tokio::test]
async fn a_malformed_message_is_told_of_with_what_could_be_read() {
    let world = World::of([]);
    for (wrong, make, reason, stream, id) in MALFORMED {
        let root = Cover {
            root: Some(Uuid::from_bytes(1_u128.to_be_bytes())),
            ..cover("order", 1)
        };
        let mut book = CommandBook::command(root, message("order", "Do", 10));
        book.page.as_mut().unwrap().command_id = Some(command_id(1));
        make(&mut book);
        let logged = Logged::new();
        assert!(logged.during(world.sent(book)).await.is_err(), "{wrong}");
        let lines = arrivals(&logged);
        let [line] = &lines[..] else {
            panic!("{wrong}: one line: {lines:?}");
        };
        assert_eq!((line.level, &*line.target), (Level::WARN, log::COMMAND));
        assert_eq!(line.field(log::REASON), Some(reason), "{wrong}");
        assert_eq!(line.field(log::OUTCOME), Some("failed"), "{wrong}");
        assert_eq!(line.field(log::STREAM), stream, "{wrong}");
        let sent = command_id(1).to_string();
        assert_eq!(line.field(log::COMMAND_ID), id.then_some(&*sent), "{wrong}");
    }
}

/// Why (AGG-RECORD-002, C-0679): a call that waits for a handler nobody has is
/// refused before its command is looked at, and has arrived all the same.
#[tokio::test]
async fn a_command_that_waits_for_an_unknown_handler_is_told_of() {
    let world = World::of([]);
    let order = cover("order", 1);
    let book = CommandBook::command(order.clone(), message("order", "Do", 10))
        .with_id(crate::toys::another_id());
    let logged = Logged::new();
    let (names, when) = (["Nobody".to_string()], at(1));
    let call = (world.kernel).handle_sync(&*world.store, book, &names, when);
    assert!(logged.during(call).await.is_err(), "refused");
    let reason = AngzarrReason::SyncHandlerNotSubscribed.as_str_name();
    let failed = line(Level::WARN, "failed", reason);
    assert_eq!(told(&logged, &order), [failed]);
}
