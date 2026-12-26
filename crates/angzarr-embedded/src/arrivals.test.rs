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
/// Each time that it is sent is an arrival, and a refusal is told by its type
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
    let world = World::trying(1, [rule]);
    let [taking, refusing, away] = [7, 8, 9].map(|n| cover("stock", n));
    world.desk.answers(&refusing, [Does::Refuses]);
    world.desk.answers(&away, [Does::Away]);
    let live = world.started().await;
    let logged = Logged::new();
    let _here = tracing::dispatcher::set_default(&logged.dispatch());
    world.records("order", 1, 10).await;
    live.quiet().await;
    let accepted = || line(Level::INFO, "accepted", "");
    assert_eq!(told(&logged, &taking), [accepted()]);
    let refused = line(Level::INFO, "refused", "test.stock.v1.No");
    assert_eq!(told(&logged, &refusing), [refused]);
    let failed = line(
        Level::WARN,
        "failed",
        AngzarrReason::UnhandledHandlerError.as_str_name(),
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

/// Why (C-2298, AGG-RECORD-002): a compensation that nobody will record is an
/// alert, and the alert is the line of its arrival: told twice, one trouble
/// would look like two.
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
    assert_eq!(told, [line(Level::ERROR, "failed", over)]);
    let alert = logged.of(log::FACT).pop().expect("the alert");
    let said = "a compensation to a stream that is over";
    assert_eq!(alert.field("message"), Some(said), "what is wrong");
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
    let recorded = world.kernel.record_any(&*world.store, book, &when);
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
    let world = World::trying(1, []);
    let order = cover("order", 1);
    world.store.fail([Fault::LandsThenFails]);
    let logged = Logged::new();
    let _here = tracing::dispatcher::set_default(&logged.dispatch());
    for _ in 0..2 {
        world.sends(&order, 10).await.expect("answered");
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
    let recorded = world.kernel.record_any(&*world.store, book, &when);
    assert!(logged.during(recorded).await.is_err(), "refused");
    let [line] = &logged.of(log::FACT)[..] else {
        panic!("one line");
    };
    let id = crate::ids::external_fact_id("outside-1").to_string();
    assert_eq!(line.field(log::FACT_ID), Some(&*id));
}

/// What a client that puts something of its own where a name goes puts there.
const CHOSEN: &str = "ann@example.com";

/// Why (AGG-RECORD-002): a name that nothing here is called is whatever its
/// sender wrote, and may be what a log must not hold. The reason says which name
/// it was, and the sender has it.
#[tokio::test]
async fn a_name_that_nothing_here_is_called_is_not_logged() {
    let world = World::of([]);
    let order = || cover("order", 1);
    let to = |cover: Cover| CommandBook::command(cover, message("order", "Do", 10));
    let mut edition = order();
    edition.edition = Some(CHOSEN.to_string());
    let mut aggregate = order();
    aggregate.aggregate = CHOSEN.to_string();
    let mut typed = to(order());
    let payload = typed.page.as_mut().and_then(|page| page.payload.as_mut());
    payload.unwrap().type_url = format!("type.googleapis.com/{CHOSEN}");
    let logged = Logged::new();
    let _here = tracing::dispatcher::set_default(&logged.dispatch());
    for book in [to(edition), to(aggregate), typed] {
        world.sent(book).await.expect_err("refused");
    }
    let (names, when) = ([CHOSEN.to_string()], at(1));
    let waited = (world.kernel).handle_sync(&*world.store, to(order()), &names, &when);
    waited.await.expect_err("refused");
    let lines = arrivals(&logged);
    assert_eq!(lines.len(), 4, "{lines:?}");
    for line in lines {
        let held = line.fields.values().any(|value| value.contains("example"));
        assert!(!held, "{line:?}");
        assert!(line.field(log::REASON).is_some(), "says what is wrong");
    }
}

/// Why (AGG-RECORD-002): business logic names what it likes in its own error, a
/// field of its message as readily as a count. angzarr's own are known by name.
#[test]
fn an_error_is_logged_with_what_angzarr_itself_says_in_it() {
    use coded_diagnostic::{Arg, Report};
    let nested = |report: Report| Arg::Nested(Box::new(report));
    let own = || Report::new("LEDGER_MISMATCH").arg("stream", CHOSEN);
    let undecoded = Report::new("angzarr-embedded-wire-unknown-enum")
        .arg("message", "test.v1.Do")
        .arg("field", "colour")
        .arg("value", 7_i64);
    let rows = [
        (own(), "LEDGER_MISMATCH"),
        (
            undecoded,
            "angzarr-embedded-wire-unknown-enum message=test.v1.Do field=colour",
        ),
        (
            Report::new("angzarr-embedded-invalid-payload")
                .arg("stream", "order/1")
                .arg("reason", nested(own())),
            "angzarr-embedded-invalid-payload stream=order/1 reason=LEDGER_MISMATCH",
        ),
        // As it comes from another process, flattened: the status is what
        // angzarr says of the logic's error, but the logic may say one too.
        (
            Report::new("ANGZARR_REASON_UNHANDLED_HANDLER_ERROR")
                .arg("cause", "LEDGER_MISMATCH")
                .arg("cause.status", CHOSEN),
            "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR cause=LEDGER_MISMATCH",
        ),
        (
            Report::new("ANGZARR_REASON_UNHANDLED_HANDLER_ERROR")
                .arg("cause", "LEDGER_MISMATCH")
                .arg("cause.stream", CHOSEN)
                .arg("cause.status", "ABORTED"),
            "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR cause=LEDGER_MISMATCH cause.status=ABORTED",
        ),
        (
            Report::new("ANGZARR_REASON_STORE_UNAVAILABLE")
                .arg("cause", "angzarr-store-sqlite-io")
                .arg("cause.errno", "5")
                .arg("cause.ext_err_txt", CHOSEN),
            "ANGZARR_REASON_STORE_UNAVAILABLE cause=angzarr-store-sqlite-io cause.errno=5",
        ),
    ];
    for (error, logged) in rows {
        assert_eq!(log::readable(&error).to_string(), logged);
    }
}

/// Why (AGG-RECORD-002): what a key of the specification says in a log is decided
/// arg by arg. One that is new shows up here before it does in a log.
#[test]
fn each_arg_of_the_specifications_keys_is_logged_or_is_known_to_be_left_out() {
    let keys = (1..999).filter_map(|number| AngzarrReason::try_from(number).ok());
    let args = keys.flat_map(|key| key.args().iter().copied());
    let args: std::collections::BTreeSet<&str> = args.collect();
    assert!(args.contains("stream"), "read");
    let left: Vec<&str> = args.into_iter().filter(|arg| !log::is_told(arg)).collect();
    // `ext_err_txt`, `handler` and `key` may hold a client's text; the others are
    // of a descriptor, a configuration or an operator's call, never an arrival's.
    let known = "address aggregate_package check component_name enum_name ext_err_txt \
                 handler handler_kind id input_kind key name other_type package path \
                 refused second suggested_name tables type_name value";
    assert_eq!(left.join(" "), known);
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
    let book = CommandBook::command(order.clone(), message("order", "Do", 10));
    let logged = Logged::new();
    let (names, when) = (["Nobody".to_string()], at(1));
    let call = (world.kernel).handle_sync(&*world.store, book, &names, &when);
    assert!(logged.during(call).await.is_err(), "refused");
    let reason = AngzarrReason::SyncHandlerNotSubscribed.as_str_name();
    let failed = line(Level::WARN, "failed", reason);
    assert_eq!(told(&logged, &order), [failed]);
}
