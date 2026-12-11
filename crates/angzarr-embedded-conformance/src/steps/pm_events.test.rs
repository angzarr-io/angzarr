//! Process managers handed events only (decision 14.136;
//! `process_manager_delivery.feature`): each a scripted
//! `ProcessManagerHandler` ([`crate::tests::manager`]), its instances
//! streams of its own aggregate rooted at the trigger's correlation. An
//! instance's state is its stream: a scenario's "state awaiting payment"
//! is an `AwaitingPayment` event on it.

use std::sync::{Arc, Mutex};

use cucumber::{given, then, when};

use angzarr_embedded::v1::angzarr_dead_letter::Payload;
use angzarr_embedded::v1::{
    command_page, event_page, ComponentKind, Cover, EventMeta, EventPage, Sequence,
};

use angzarr_embedded::Any;

use crate::tests::business::Delivered;
use crate::tests::manager::{Answering, ManagerDef, ManagerScript};
use crate::tests::outcomes::reason_of;
use crate::tests::policy::{bare, locked, Arm, Reaction, Root};
use crate::tests::world::{camel, package, Coordinator};

/// The process manager `name`.
fn manager<'w>(w: &'w Coordinator, name: &str) -> &'w ManagerDef {
    (w.managers.iter())
        .find(|def| def.name == name)
        .unwrap_or_else(|| panic!("a process manager {name}"))
}

/// `name`'s script.
fn script<'w>(w: &'w Coordinator, name: &str) -> std::sync::MutexGuard<'w, ManagerScript> {
    locked(&manager(w, name).script)
}

/// `handled`, `Evt of "agg" and Evt of "agg"`, as (aggregate, event) pairs.
fn handled_events(handled: &str) -> Vec<(String, String)> {
    handled
        .split(" and ")
        .map(|one| {
            let (event, aggregate) = one.split_once(" of ").expect("`Event of \"aggregate\"`");
            (aggregate.trim_matches('"').to_string(), event.to_string())
        })
        .collect()
}

#[given(regex = r#"^a process manager "(\w+)" owning aggregate "([\w-]+)", handling (.+)$"#)]
fn handling(w: &mut Coordinator, name: String, aggregate: String, rest: String) {
    let (handled, own) = match rest.split_once(", whose own events are ") {
        Some((handled, own)) => (handled.to_string(), Some(own.to_string())),
        None => (rest, None),
    };
    let inputs = handled_events(&handled);
    let inputs: Vec<(&str, &str)> = (inputs.iter())
        .map(|(aggregate, event)| (aggregate.as_str(), event.as_str()))
        .collect();
    define(w, &name, &aggregate, &inputs);
    if let Some(own) = own {
        script(w, &name).events = Some(own.split(" and ").map(str::to_string).collect());
    }
}

/// The process manager `name` owning `aggregate`, handling `inputs` (each
/// an aggregate and an event of it), each of which may start an instance.
pub(crate) fn define(w: &mut Coordinator, name: &str, aggregate: &str, inputs: &[(&str, &str)]) {
    for (source, _) in inputs {
        w.aggregate(source);
    }
    let inputs: Vec<(String, String)> = (inputs.iter())
        .map(|(source, event)| (source.to_string(), event.to_string()))
        .collect();
    w.names.insert(name.to_string(), aggregate.to_string());
    w.managers.push(ManagerDef {
        name: name.to_string(),
        aggregate: aggregate.to_string(),
        starting: inputs.clone(),
        inputs,
        rules_version: "conformance".to_string(),
        script: Arc::new(Mutex::new(ManagerScript::default())),
    });
}

/// `name` answering `on` with its own `event`, reporting `version`.
pub(crate) fn answer_reporting(
    w: &mut Coordinator,
    name: &str,
    on: &str,
    event: &str,
    version: &str,
) {
    answers(w, name, on, vec![event.to_string()], Vec::new());
    script(w, name).reported = Some(version.to_string());
}

#[given(regex = r"^its starting_types lists (\w+)$")]
fn starting_lists(w: &mut Coordinator, event: String) {
    let def = w.managers.last_mut().expect("a process manager");
    let source = (def.inputs.iter())
        .find(|(_, name)| *name == event)
        .map(|(aggregate, _)| aggregate.clone())
        .expect("an event it handles");
    def.starting = vec![(source, event)];
}

#[given(regex = r#"^"(\w+)" also handles (\w+) of "([\w-]+)"$"#)]
fn also_handles(w: &mut Coordinator, name: String, event: String, aggregate: String) {
    let def = (w.managers.iter_mut())
        .find(|def| def.name == name)
        .expect("a process manager");
    def.inputs.push((aggregate, event));
}

/// `state` written to `name`'s instance for `correlation`: its event.
fn in_state(w: &mut Coordinator, name: &str, correlation: &str, state: &str) {
    let aggregate = w.aggregate_of(name);
    let cover = w.cover(&aggregate, correlation);
    let page = EventPage {
        sequence: Some(Sequence::at(0)),
        body: Some(event_page::Body::Event(Any {
            type_url: format!("/{}{}", package(&aggregate), camel(state)),
            value: Vec::new(),
        })),
        meta: Some(EventMeta {
            correlation_id: cover.root.clone(),
            ..EventMeta::default()
        }),
    };
    w.append_pages(&cover, &[page]);
}

#[given(regex = r#"^"(\w+)" has an instance for correlation "([^"]+)" in state "([^"]+)"$"#)]
fn has_instance(w: &mut Coordinator, name: String, correlation: String, state: String) {
    in_state(w, &name, &correlation, &state);
}

#[given(
    regex = r#"^"(\w+)" is in state "([^"]+)" and "(\w+)" in state "([^"]+)" for correlation "([^"]+)"$"#
)]
fn both_in_state(
    w: &mut Coordinator,
    first: String,
    first_state: String,
    second: String,
    second_state: String,
    correlation: String,
) {
    in_state(w, &first, &correlation, &first_state);
    in_state(w, &second, &correlation, &second_state);
}

/// `name` answering `on` with own `events` and `outputs`.
fn answers(w: &mut Coordinator, name: &str, on: &str, events: Vec<String>, outputs: Vec<Reaction>) {
    for output in &outputs {
        w.aggregate(&output.aggregate);
    }
    script(w, name).reactions.push(Answering {
        on: on.to_string(),
        events,
        outputs,
    });
}

/// A command of `command` for `aggregate` at `root`.
fn command_for(aggregate: &str, command: &str, root: &str) -> Reaction {
    Reaction {
        on: String::new(),
        aggregate: aggregate.to_string(),
        command: command.to_string(),
        arm: Arm::Command,
        root: Root::Named(root.to_string()),
    }
}

#[given(
    regex = r#"^"(\w+)" answers (\w+) with an? (\w+) event and an? (\w+) command for "([\w-]+)" "([\w-]+)"$"#
)]
fn answers_event_and_command(
    w: &mut Coordinator,
    name: String,
    on: String,
    event: String,
    command: String,
    aggregate: String,
    root: String,
) {
    let output = command_for(&aggregate, &command, &root);
    answers(w, &name, &on, vec![event], vec![output]);
}

#[given(regex = r#"^"(\w+)" answers (\w+) with an? (\w+) command for "([\w-]+)"$"#)]
fn answers_command(
    w: &mut Coordinator,
    name: String,
    on: String,
    command: String,
    aggregate: String,
) {
    let output = command_for(&aggregate, &command, &format!("{aggregate}-1"));
    answers(w, &name, &on, Vec::new(), vec![output]);
}

#[given(
    regex = r#"^"(\w+)" answers (\w+) with an? (\w+) event whose cause is (unset|sequence (\d+))$"#
)]
fn answers_cause(
    w: &mut Coordinator,
    name: String,
    on: String,
    event: String,
    _cause: String,
    at: String,
) {
    answers(w, &name, &on, vec![event], Vec::new());
    script(w, &name).cause = Some(at.parse().ok().map(Sequence::at));
}

#[given(regex = r#"^"(\w+)" answers (\w+) with an? (\w+) event$"#)]
fn answers_event(w: &mut Coordinator, name: String, on: String, event: String) {
    answers(w, &name, &on, vec![event], Vec::new());
}

#[given(
    regex = r#"^"(\w+)" answers (\w+) with an? (\w+) event and an? (\w+) event, each caused by the (\w+) event$"#
)]
fn answers_two_events(
    w: &mut Coordinator,
    name: String,
    on: String,
    first: String,
    second: String,
    _cause: String,
) {
    answers(w, &name, &on, vec![first, second], Vec::new());
}

#[given(regex = r#"^"(\w+)"'s sends lists (\w+) only$"#)]
fn sends_only(w: &mut Coordinator, name: String, command: String) {
    let aggregate = w.aggregate_of(&name);
    script(w, &name).sends = Some(vec![(aggregate, command)]);
}

#[given(regex = r#"^"(\w+)"'s handler fails INTERNAL$"#)]
fn handler_fails(w: &mut Coordinator, name: String) {
    script(w, &name).fails = Some(crate::tests::policy::internal("CONFORMANCE_PM_BROKEN"));
}

/// `aggregate`'s `stream` records `event`, at `at` (fillers written
/// before it) under `correlation`, as the scenario's when.
async fn records(
    w: &mut Coordinator,
    (aggregate, stream): (&str, &str),
    event: &str,
    at: Option<u64>,
    correlation: Option<&str>,
) {
    let cover = w.cover(aggregate, stream);
    if let Some(at) = at {
        let head = w.pages(&cover).len() as u64;
        let fillers: Vec<&str> = (head..at).map(|_| "OrderNoteAdded").collect();
        w.write(&cover, &fillers);
    }
    w.begin();
    w.speak_of_stream(cover.clone());
    w.record(&cover, event, correlation).await;
}

#[when(
    regex = r#"^(order|payment) "([\w-]+)" records (\w+)(?: at sequence (\d+))?(?: under correlation "([^"]+)")?(?:, handed to "\w+" in a book holding only that event)?$"#
)]
async fn source_records(
    w: &mut Coordinator,
    aggregate: String,
    stream: String,
    event: String,
    at: String,
    correlation: String,
) {
    let at = at.parse().ok();
    let correlation = (!correlation.is_empty()).then_some(correlation.as_str());
    records(w, (&aggregate, &stream), &event, at, correlation).await;
}

/// The last request `name` was handed.
fn last_handed(
    w: &Coordinator,
    name: &str,
) -> angzarr_embedded::angzarr_router::cpb::ProcessManagerRequest {
    script(w, name).handed.last().cloned().expect("a request")
}

/// The bare names of the events of `book`.
fn names(pages: &[EventPage]) -> Vec<String> {
    (pages.iter())
        .filter_map(angzarr_embedded::angzarr_router::page_event)
        .map(bare)
        .collect()
}

#[then(
    regex = r#"^"(\w+)" is handed that (\w+) event with (?:its state "([^"]+)"|an empty state)$"#
)]
fn handed_with_state(w: &mut Coordinator, name: String, event: String, state: String) {
    let request = last_handed(w, &name);
    assert_eq!(names(&request.events.unwrap_or_default().pages), [event]);
    let history = names(&request.history.unwrap_or_default().pages);
    match state.is_empty() {
        true => assert!(history.is_empty(), "{history:?}"),
        false => assert_eq!(history, [camel(&state)]),
    }
}

#[then(
    regex = r#"^"(\w+)" is handed it with its state "([^"]+)" and "(\w+)" with its state "([^"]+)"$"#
)]
fn both_handed(
    w: &mut Coordinator,
    first: String,
    first_state: String,
    second: String,
    second_state: String,
) {
    for (name, state) in [(first, first_state), (second, second_state)] {
        let request = last_handed(w, &name);
        assert_eq!(
            names(&request.history.unwrap_or_default().pages),
            [camel(&state)]
        );
    }
}

/// The own events `name` answered to its last request.
fn answered_count(w: &Coordinator, name: &str) -> usize {
    script(w, name).handed.len()
}

#[then(regex = r#"^its answer's events are appended to stream "([\w-]+)" root "([^"]+)"$"#)]
fn appended(w: &mut Coordinator, aggregate: String, correlation: String) {
    let cover = w.cover(&aggregate, &correlation);
    let own = package(&aggregate);
    let pages = w.persisted(&cover);
    assert!(!pages.is_empty(), "appended to {cover:?}");
    for page in &pages {
        let event = angzarr_embedded::angzarr_router::page_event(page).expect("an event");
        assert!(event.type_url.contains(&own), "{event:?}");
    }
}

#[then("each answer's events are appended to that process manager's own stream")]
fn each_appended(w: &mut Coordinator) {
    for def in &w.managers {
        let request = last_handed(w, &def.name);
        let trigger = request.events.unwrap_or_default().pages;
        let correlation = (trigger.first())
            .and_then(|page| page.meta.as_ref())
            .and_then(|meta| meta.correlation_id.clone());
        let cover = Cover {
            aggregate: def.aggregate.clone(),
            root: correlation,
            edition: None,
        };
        let answered = (w.persisted(&cover).iter())
            .filter_map(angzarr_embedded::angzarr_router::page_event)
            .filter(|event| bare(event) == crate::tests::manager::NOTED)
            .count();
        assert_eq!(answered, 1, "{}", def.name);
        assert_eq!(answered_count(w, &def.name), 1, "{}", def.name);
    }
}

#[then(regex = r#"^"(\w+)" is not handed the (\w+) event again$"#)]
fn not_handed_again(w: &mut Coordinator, name: String, _event: String) {
    assert_eq!(script(w, &name).handed.len(), 1, "handed once");
}

/// Whether `name` is a process manager the scenario defines, and if so
/// whether it was handed nothing.
pub(crate) fn manager_handed_nothing(w: &Coordinator, name: &str) -> Option<bool> {
    let def = w.managers.iter().find(|def| def.name == name)?;
    Some(locked(&def.script).handed.is_empty())
}

#[then(regex = r"^the coordinator logs it at debug with reason (\w+)$")]
fn logs_at_debug(w: &mut Coordinator, reason: String) {
    let events = w.logged.of(angzarr_embedded::log::PROCESS_MANAGER);
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(
        events[0].field(angzarr_embedded::log::REASON),
        Some(reason.as_str())
    );
}

#[then(regex = r#"^its count of skipped events for "(\w+)" and (\w+) goes up by one$"#)]
fn skipped_counted(w: &mut Coordinator, name: String, event: String) {
    let source = (manager(w, &name).inputs.iter())
        .find(|(_, handled)| *handled == event)
        .map(|(aggregate, _)| aggregate.clone())
        .expect("an event it handles");
    let full = format!("{}{event}", package(&source));
    assert_eq!(w.metrics.skipped(&name, &full), 1);
}

#[then(
    regex = r#"^nothing is appended to stream "([\w-]+)" and nothing is (?:dead-lettered|sent)$"#
)]
fn nothing_appended_anywhere(w: &mut Coordinator, aggregate: String) {
    let appended: Vec<Cover> = (w.store_covers(&aggregate).into_iter())
        .filter(|cover| !w.persisted(cover).is_empty())
        .collect();
    assert!(appended.is_empty(), "{appended:?}");
    for destination in destinations(w) {
        assert!(
            w.business(&destination).delivered().is_empty(),
            "nothing is sent"
        );
    }
}

#[then(regex = r#"^"(\w+)"'s position moves past the event$"#)]
fn position_past(w: &mut Coordinator, name: String) {
    let source = w.order();
    let head = w.pages(&source).len() as u64;
    assert_eq!(w.position(&name, &source), head);
}

#[then(
    regex = r#"^the (\w+) command's provenance is produced, naming the (\w+) event of (\w+) "([\w-]+)" at sequence (\d+) and the component "(\w+)"$"#
)]
fn command_provenance(
    w: &mut Coordinator,
    command: String,
    _event: String,
    aggregate: String,
    stream: String,
    sequence: u64,
    component: String,
) {
    let produced = sent_produced(w, &command);
    let trigger = produced.causation.expect("a cause");
    assert_eq!(trigger.stream, Some(w.cover(&aggregate, &stream)));
    assert_eq!(trigger.sequence, Some(Sequence::at(sequence)));
    assert_eq!(produced.component, component);
}

/// Every aggregate a process manager's reactions send to.
fn destinations(w: &Coordinator) -> Vec<String> {
    (w.managers.iter())
        .flat_map(|def| locked(&def.script).reactions.clone())
        .flat_map(|r| r.outputs)
        .map(|o| o.aggregate)
        .collect()
}

/// The command `name` a destination was handed, its page.
fn sent(w: &mut Coordinator, name: &str) -> angzarr_embedded::v1::CommandPage {
    let to: Vec<String> = (w.managers.iter())
        .flat_map(|def| locked(&def.script).reactions.clone())
        .flat_map(|r| r.outputs)
        .filter(|o| o.command == name)
        .map(|o| o.aggregate)
        .collect();
    to.iter()
        .flat_map(|aggregate| w.business(aggregate).delivered())
        .find_map(|delivered| match delivered {
            Delivered::Handle(request) => request.command.and_then(|book| book.page),
            Delivered::Record(_) => None,
        })
        .expect("the command was sent")
}

/// The produced provenance of the command `name` sent.
fn sent_produced(w: &mut Coordinator, name: &str) -> angzarr_embedded::v1::Produced {
    match sent(w, name).provenance {
        Some(command_page::Provenance::Produced(produced)) => produced,
        other => panic!("produced provenance, not {other:?}"),
    }
}

#[then(regex = r#"^it carries no Handling and the correlation "([^"]+)"$"#)]
fn no_handling(w: &mut Coordinator, correlation: String) {
    let commands: Vec<String> = (w.managers.iter())
        .flat_map(|def| locked(&def.script).reactions.clone())
        .flat_map(|r| r.outputs)
        .map(|o| o.command)
        .collect();
    let page = sent(w, &commands[0]);
    assert!(matches!(
        page.provenance,
        Some(command_page::Provenance::Produced(_))
    ));
    assert_eq!(
        page.correlation_id,
        Some(crate::tests::world::root(&correlation))
    );
}

/// Every dead letter `name` left.
fn letters_of(w: &Coordinator, name: &str) -> Vec<angzarr_embedded::v1::AngzarrDeadLetter> {
    (w.log.letters().into_iter())
        .filter(|letter| letter.source_component == name)
        .collect()
}

#[then(regex = r#"^"(\w+)"'s answer (?:fails|is refused) INTERNAL with reason (\w+), (.+)$"#)]
fn answer_fails(w: &mut Coordinator, name: String, reason: String, args: String) {
    let letters = letters_of(w, &name);
    assert_eq!(letters.len(), 1, "{letters:?}");
    let why = reason_of(&letters[0]).expect("a reason");
    assert_eq!(why.code, reason);
    let text = format!("{:?}", why.typed_args);
    let args = args.trim_start_matches("naming ").replace(" and ", ", ");
    for arg in args.split(", ") {
        let (key, value) = arg.split_once(' ').expect("`key value`");
        // A stream is named by its root's UUID, not the scenario's name.
        if key != "stream" {
            assert!(text.contains(value.trim_matches('"')), "{key}: {text}");
        }
    }
}

#[then(regex = r#"^nothing is appended to stream "([\w-]+)" root "([^"]+)" and nothing is sent$"#)]
fn nothing_appended_or_sent(w: &mut Coordinator, aggregate: String, root: String) {
    let cover = w.cover(&aggregate, &root);
    assert!(w.persisted(&cover).is_empty());
    for destination in destinations(w) {
        assert!(
            w.business(&destination).delivered().is_empty(),
            "nothing is sent"
        );
    }
}

#[then(regex = r#"^"(\w+)"'s position on order "([\w-]+)" follows its bug setting$"#)]
fn position_follows_bug(w: &mut Coordinator, name: String, order: String) {
    // The kernel's default: past a bug, dead-lettered.
    let source = w.cover("order", &order);
    let head = w.pages(&source).len() as u64;
    assert_eq!(w.position(&name, &source), head);
}

#[then(
    regex = r"^the (\w+) event is dead-lettered (?:with that reason )?as rejected_events(?: with that reason)?(?:, its reason the handler failure's key, its source_component_kind (\w+))?,? and an alert is raised$"
)]
fn book_lettered(w: &mut Coordinator, event: String, kind: String) {
    let letters: Vec<_> = (w.log.letters().into_iter())
        .filter(|letter| {
            matches!(&letter.payload, Some(Payload::RejectedEvents(book))
            if names(&book.pages) == [event.clone()])
        })
        .collect();
    assert_eq!(letters.len(), 1, "{:?}", w.log.letters());
    if !kind.is_empty() {
        assert_eq!(
            ComponentKind::try_from(letters[0].source_component_kind).ok(),
            ComponentKind::from_str_name(&kind)
        );
    }
    assert!(!w.alerts().is_empty(), "an alert is raised");
}

#[then(regex = r#"^"(\w+)" is handed the (\w+) event of stream "([\w-]+)" root "([^"]+)"$"#)]
fn projector_handed(
    w: &mut Coordinator,
    projector: String,
    event: String,
    aggregate: String,
    root: String,
) {
    let cover = w.cover(&aggregate, &root);
    let books = locked(&w.projectors[&projector].books).clone();
    let handed = books
        .iter()
        .filter(|book| book.cover.as_ref() == Some(&cover))
        .any(|book| names(&book.pages).contains(&event));
    assert!(handed, "{books:?}");
}

/// The instance edition_propagation.feature's process manager steps speak
/// of: its correlation.
const PROPAGATED: &str = "0192a6b0-0000-7000-8000-0000000000f1";

/// The process manager a step speaks of as "the PM": the last defined.
fn the_pm(w: &Coordinator) -> String {
    w.managers.last().expect("a process manager").name.clone()
}

#[given(regex = r"^the PM records an? (\w+) event on an? (\w+) event$")]
fn pm_records_on(w: &mut Coordinator, event: String, on: String) {
    let name = the_pm(w);
    answers(w, &name, &on, vec![event], Vec::new());
}

#[given(regex = r#"^the (\w+) event's cover has edition "([\w-]+)"$"#)]
fn event_in_edition(w: &mut Coordinator, _event: String, edition: String) {
    let main = w.cover("order", "order-1");
    w.fork(&crate::tests::editions::in_edition(&main, Some(&edition)));
    w.edition = Some(edition);
}

#[when(regex = r"^the (\w+) event is handed to the PM$")]
async fn handed_to_pm(w: &mut Coordinator, event: String) {
    let main = w.cover("order", "order-1");
    let cover = crate::tests::editions::in_edition(&main, w.edition.clone().as_deref());
    w.begin();
    w.record(&cover, &event, Some(PROPAGATED)).await;
}

/// The correlation of the instance a crash leaves owing an output.
const CRASHED: &str = "0192a6b0-0000-7000-8000-00000000001d";

/// The output of type `command` some process manager answers with.
fn managed_output(w: &Coordinator, command: &str) -> Reaction {
    (w.managers.iter())
        .flat_map(|def| locked(&def.script).reactions.clone())
        .flat_map(|answering| answering.outputs)
        .find(|output| output.command == command)
        .unwrap_or_else(|| panic!("no process manager sends {command}"))
}

/// A crash between the process manager's write and its send: the
/// destination's first delivery fails UNAVAILABLE with retries off, so the
/// write (events, position and outbox entry) has landed and the output is
/// still owed, as a crash leaves it.
#[given(
    regex = r"^the coordinator records (\w+) and the (\w+) output in one write, then crashes before sending it$"
)]
async fn crashes_before_sending(w: &mut Coordinator, _event: String, command: String) {
    let output = managed_output(w, &command);
    let down = angzarr_embedded::angzarr_router::error::CodedError::retryable_bug(
        angzarr_embedded::angzarr_router::error::RetryableStatus::Unavailable,
        "PROCESS_DOWN",
        [],
    );
    w.business(&output.aggregate).nth(1, |answer| {
        answer.refuse = Some(crate::tests::business::Refusal::Error(down));
    });
    let retry = w.retry;
    w.retry = angzarr_embedded::OnRetryable {
        max_retries: 0,
        ..retry
    };
    let cover = w.cover("order", "order-1");
    w.record(&cover, "OrderPlaced", Some(CRASHED)).await;
    w.retry = retry;
    let target = w.cover(&output.aggregate, &root_name(&output));
    assert!(w.pages(&target).is_empty(), "the output is not sent yet");
}

/// The name of the root `output` is addressed to.
fn root_name(output: &Reaction) -> String {
    match &output.root {
        Root::Named(name) => name.clone(),
        other => panic!("a named root: {other:?}"),
    }
}

#[when("the coordinator restarts")]
async fn restarts(w: &mut Coordinator) {
    w.begin();
    w.resume().await.expect("the restart resumes");
}

#[then(regex = r#"^the (\w+) command is sent to "([\w-]+)" "([\w-]+)" once$"#)]
fn sent_once(w: &mut Coordinator, _command: String, aggregate: String, root: String) {
    let target = w.cover(&aggregate, &root);
    assert_eq!(
        w.pages(&target).len(),
        1,
        "landed once on {aggregate} {root}"
    );
}

#[then(regex = r#"^stream "([\w-]+)" holds (\w+) once$"#)]
fn stream_holds_once(w: &mut Coordinator, aggregate: String, event: String) {
    let held = (w.store_covers(&aggregate).iter())
        .flat_map(|cover| w.pages(cover))
        .filter_map(|page| angzarr_embedded::angzarr_router::page_event(&page).map(bare))
        .filter(|name| *name == event)
        .count();
    assert_eq!(held, 1, "{event} on {aggregate}");
}
