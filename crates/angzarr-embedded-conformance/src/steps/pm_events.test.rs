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
    command_page, event_page, ComponentKind, Cover, EventBook, EventMeta, EventPage, Sequence,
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

/// `handled`, `Evt of "agg" and Evt of "agg"`, as (aggregate, event)
/// pairs; an event named alone (`PlayerReady`) is of the aggregate its
/// first word names (`player`).
fn handled_events(handled: &str) -> Vec<(String, String)> {
    handled
        .split(" and ")
        .map(|one| match one.split_once(" of ") {
            Some((event, aggregate)) => {
                (aggregate.trim_matches('"').to_string(), event.to_string())
            }
            None => (first_word(one).to_lowercase(), one.to_string()),
        })
        .collect()
}

/// The first word of the CamelCase `name`.
fn first_word(name: &str) -> &str {
    let end = (name.char_indices().skip(1))
        .find(|(_, c)| c.is_ascii_uppercase())
        .map_or(name.len(), |(at, _)| at);
    &name[..end]
}

#[given(regex = r#"^a process manager "(\w+)" owning aggregate "([\w-]+)", handling (.+)$"#)]
fn handling(w: &mut Coordinator, name: String, aggregate: String, rest: String) {
    let (rest, instance) = match rest.split_once(", with an instance for correlation ") {
        Some((rest, correlation)) => (rest.to_string(), Some(correlation.trim_matches('"'))),
        None => (rest.clone(), None),
    };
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
    if let Some(correlation) = instance {
        in_state(w, &name, correlation, "started");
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
            value: Default::default(),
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
pub(crate) fn answers(
    w: &mut Coordinator,
    name: &str,
    on: &str,
    events: Vec<String>,
    outputs: Vec<Reaction>,
) {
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
pub(crate) fn command_for(aggregate: &str, command: &str, root: &str) -> Reaction {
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

#[then(regex = r#"^"(\w+)"'s position on order "([\w-]+)" follows its failure setting$"#)]
fn position_follows_bug(w: &mut Coordinator, name: String, order: String) {
    // Past the trigger under SKIP; at it under PARK (the default) and
    // HALT, the stream parked (decision 14.163).
    let source = w.cover("order", &order);
    let head = w.pages(&source).len() as u64;
    let expected = match w.failure_setting {
        angzarr_embedded::OnHandlerFailure::Skip => head,
        _ => head - 1,
    };
    assert_eq!(
        w.position(&name, &source),
        expected,
        "{:?}",
        w.failure_setting
    );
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

/// A projector of the process manager's aggregate is handed its events as
/// it is handed any aggregate's: by its catch-up over its sources, which is
/// how an embedded projector is run beside a call (a HandleSync names the
/// call's own aggregate's projectors only).
#[then(regex = r#"^"(\w+)" is handed the (\w+) event of stream "([\w-]+)" root "([^"]+)"$"#)]
async fn projector_handed(
    w: &mut Coordinator,
    projector: String,
    event: String,
    aggregate: String,
    root: String,
) {
    crate::tests::processed::catches_up(w, projector.clone()).await;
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

/// `name`'s process manager, its aggregate its name in lower case,
/// handling `source`'s `on`: on it, `command` to `target`.
fn sending(
    w: &mut Coordinator,
    (name, source, on): (&str, &str, &str),
    command: &str,
    target: &str,
) {
    define(w, name, &name.to_lowercase(), &[(source, on)]);
    let output = command_for(target, command, &format!("{target}-1"));
    answers(w, name, on, Vec::new(), vec![output]);
}

#[given(
    regex = r#"^a process manager "(\w+)" handling "([\w-]+)" events that sends (\w+) to "([\w-]+)" on (\w+)$"#
)]
fn handling_that_sends(
    w: &mut Coordinator,
    name: String,
    source: String,
    command: String,
    target: String,
    on: String,
) {
    sending(w, (&name, &source, &on), &command, &target);
}

/// As [`handling_that_sends`], on OrderPlaced, its sends also listing
/// `fact` of `fact_target` (what its refusal callback answers).
#[given(
    regex = r#"^a process manager "(\w+)" handling "([\w-]+)" events that sends (\w+) to "([\w-]+)" and the fact (\w+) to "([\w-]+)"$"#
)]
fn handling_that_sends_and_fact(
    w: &mut Coordinator,
    name: String,
    source: String,
    command: String,
    target: String,
    fact: String,
    fact_target: String,
) {
    sending(w, (&name, &source, "OrderPlaced"), &command, &target);
    w.aggregate(&fact_target).business.declare_fact(&fact);
    script(w, &name).sends = Some(vec![(target, command), (fact_target, fact)]);
}

#[given(
    regex = r#"^"(\w+)" answers a refusal of (\w+) with an? (\w+) event and an? (\w+) fact for "([\w-]+)" "([\w-]+)"$"#
)]
fn answers_refusal(
    w: &mut Coordinator,
    name: String,
    command: String,
    event: String,
    fact: String,
    aggregate: String,
    root: String,
) {
    let output = Reaction {
        on: String::new(),
        aggregate: aggregate.clone(),
        command: fact.clone(),
        arm: Arm::Fact,
        root: Root::Named(root),
    };
    w.aggregate(&aggregate).business.sent_fact(&fact);
    script(w, &name).refusal_answers.push(Answering {
        on: command,
        events: vec![event],
        outputs: vec![output],
    });
}

#[given(regex = r#"^the "([\w-]+)" aggregate refuses (\w+) with (\w+)$"#)]
pub(crate) fn aggregate_refuses_with(
    w: &mut Coordinator,
    aggregate: String,
    command: String,
    refusal: String,
) {
    let package = package(&aggregate);
    w.business(&aggregate).rule(crate::tests::business::Rule {
        input: command,
        once: None,
        refusal: crate::tests::business::rejection(&package, &refusal),
    });
}

#[when(regex = r#"^"([\w-]+)" records (\w+) under correlation "([^"]+)"$"#)]
async fn records_under(w: &mut Coordinator, aggregate: String, event: String, correlation: String) {
    w.begin();
    let cover = w.cover(&aggregate, &format!("{aggregate}-1"));
    w.record(&cover, &event, Some(&correlation)).await;
}

/// The instance stream `aggregate` at `correlation`'s own events, by bare
/// name, with their pages.
fn instance_events(
    w: &Coordinator,
    aggregate: &str,
    correlation: &str,
) -> Vec<(String, angzarr_embedded::v1::EventPage)> {
    let cover = w.cover(aggregate, correlation);
    (w.pages(&cover).into_iter())
        .filter_map(|page| {
            let name = bare(angzarr_embedded::angzarr_router::page_event(&page)?).to_string();
            Some((name, page))
        })
        .collect()
}

#[then(
    regex = r#"^stream "([\w-]+)" root "([^"]+)" holds (\w+), written in one write with the (\w+) output$"#
)]
fn holds_with_output(
    w: &mut Coordinator,
    aggregate: String,
    correlation: String,
    event: String,
    output: String,
) {
    let held: Vec<String> = (instance_events(w, &aggregate, &correlation).into_iter())
        .map(|(name, _)| name)
        .collect();
    assert!(held.contains(&event), "{event} on {aggregate}: {held:?}");
    let sent: Vec<Delivered> = (w.aggregates.values())
        .flat_map(|aggregate| aggregate.business.delivered())
        .filter(|delivered| delivered.payload().is_some_and(|p| bare(&p) == output))
        .collect();
    assert_eq!(sent.len(), 1, "{output} sent once");
}

#[then(regex = r#"^"([\w-]+)" "([^"]+)" records (\w+), its provenance produced by "(\w+)"$"#)]
fn records_produced_by(
    w: &mut Coordinator,
    aggregate: String,
    _root: String,
    fact: String,
    component: String,
) {
    let delivered: Vec<Delivered> = (w.business(&aggregate).delivered().into_iter())
        .filter(|delivered| delivered.payload().is_some_and(|p| bare(&p) == fact))
        .collect();
    assert_eq!(delivered.len(), 1, "{fact} on {aggregate}");
    let produced = delivered[0].produced().expect("produced provenance");
    assert_eq!(produced.component, component);
}

#[then(regex = r"^(\w+)'s cause is the (\w+) event that caused the refused (\w+)$")]
fn cause_of_refused(w: &mut Coordinator, event: String, trigger: String, _command: String) {
    let def = w.managers.last().expect("a process manager");
    let aggregate = def.aggregate.clone();
    let covers = w.store_covers(&aggregate);
    let page = (covers.iter())
        .flat_map(|cover| w.pages(cover))
        .find(|page| {
            angzarr_embedded::angzarr_router::page_event(page).is_some_and(|e| bare(e) == event)
        })
        .expect("the event on the instance");
    let Some(angzarr_embedded::v1::event_meta::Causation::Event(cause)) =
        page.meta.and_then(|meta| meta.causation)
    else {
        panic!("caused by an event");
    };
    let caused_by = cause.produced.and_then(|p| p.causation).expect("a cause");
    let source = caused_by.stream.clone().expect("its stream");
    let at = caused_by.sequence.expect("its sequence").sequence;
    let trigger_page = (w.pages(&source).into_iter())
        .find(|page| page.plain_sequence() == at)
        .expect("the trigger");
    let named = angzarr_embedded::angzarr_router::page_event(&trigger_page).map(bare);
    assert_eq!(named, Some(trigger));
}

#[then(
    regex = r#"^the process manager step is dead-lettered as rejected_refusal, its source_component "(\w+)", a process manager, and an alert is raised$"#
)]
fn manager_refusal_lettered(w: &mut Coordinator, name: String) {
    let (letter, _) = crate::tests::refusals::refusal_letter(w);
    assert_eq!(letter.source_component, name, "{letter:?}");
    assert_eq!(
        letter.source_component_kind(),
        angzarr_embedded::v1::ComponentKind::ProcessManager
    );
    assert!(!w.alerts().is_empty(), "alerted");
}

#[then(
    regex = r#"^the letter holds the book of the (\w+) event, the (\w+) command as it was sent, that (\w+) and the instance's stream "([\w-]+)" root "([^"]+)"$"#
)]
fn manager_letter_holds(
    w: &mut Coordinator,
    event: String,
    command: String,
    refusal: String,
    aggregate: String,
    correlation: String,
) {
    let (letter, request) = crate::tests::refusals::refusal_letter(w);
    let trigger = request.trigger.clone().expect("the trigger's book");
    let events: Vec<String> = (trigger.pages.iter())
        .filter_map(angzarr_embedded::angzarr_router::page_event)
        .map(bare)
        .collect();
    assert_eq!(events, [event], "{letter:?}");
    let sent = (request.command.as_ref())
        .and_then(|book| book.page.as_ref())
        .and_then(|page| page.payload.as_ref())
        .expect("the refused command");
    assert_eq!(bare(sent), command);
    assert_eq!(
        bare(request.refusal.as_ref().expect("the refusal")),
        refusal
    );
    assert_eq!(request.instance, Some(w.cover(&aggregate, &correlation)));
    let handed = script(w, &letter.source_component).refusals.clone();
    let handed: Vec<_> = handed.into_iter().filter_map(|r| r.refused).collect();
    assert_eq!(handed, [request], "the refused command as handed");
}

#[given(
    regex = r#"^a process manager "(\w+)" handling events of aggregates "([\w-]+)" and "([\w-]+)"$"#
)]
pub(crate) fn handling_aggregates(
    w: &mut Coordinator,
    name: String,
    first: String,
    second: String,
) {
    let aggregate = name.to_lowercase();
    // Every stored event of either source may start an instance, so each
    // one reaches business code.
    define(
        w,
        &name,
        &aggregate,
        &[(&first, "Happened"), (&second, "Happened")],
    );
}

#[given(regex = r#"^payment "([\w-]+)" holds events at sequences 0 and 1$"#)]
fn payment_holds(w: &mut Coordinator, payment: String) {
    let cover = w.cover("payment", &payment);
    w.write(&cover, &["Happened", "Happened"]);
}

#[when(regex = r#"^the coordinator starts "(\w+)" with no position recorded$"#)]
async fn starts_with_no_position(w: &mut Coordinator, name: String) {
    manager(w, &name);
    let resumed = w.resume().await;
    w.resumed.push(resumed);
}

/// The sequences of each book `name` was handed of `cover`, in the order
/// handed.
fn handed_of(w: &Coordinator, name: &str, cover: &Cover) -> Vec<Vec<u64>> {
    (script(w, name).handed.iter())
        .filter_map(|request| request.events.as_ref())
        .filter(|book| book.cover.as_ref() == Some(cover))
        .map(|book| book.pages.iter().map(|p| p.plain_sequence()).collect())
        .collect()
}

#[then(
    regex = r#"^"(\w+)" is handed every event of order "([\w-]+)" and of payment "([\w-]+)", each stream in sequence order$"#
)]
fn handed_every_event(w: &mut Coordinator, name: String, order: String, payment: String) {
    for (cover, count) in [
        (w.cover("order", &order), 5),
        (w.cover("payment", &payment), 2),
    ] {
        let handed: Vec<u64> = handed_of(w, &name, &cover).concat();
        assert_eq!(handed, (0..count).collect::<Vec<_>>(), "{cover:?}");
    }
}

/// No order across streams is promised: no book the process manager is
/// handed holds events of two streams, so nothing it is handed orders one
/// stream's events against another's.
#[then("no order across the two streams is promised")]
fn no_cross_stream_order(w: &mut Coordinator) {
    let name = w.managers.last().expect("a process manager").name.clone();
    let handed = script(w, &name).handed.clone();
    assert!(!handed.is_empty(), "it was handed events");
    for request in handed {
        let book = request.events.expect("a book");
        let cover = book.cover.clone().expect("a cover");
        assert!(
            book.pages.iter().all(|page| page
                .meta
                .as_ref()
                .and_then(|meta| meta.correlation_id.as_ref())
                .is_none_or(|correlation| Some(correlation) == cover.root.as_ref())),
            "one stream's events only: {book:?}"
        );
    }
}

/// The last event a process manager was handed, if one was: its bare type
/// and its payload's bytes.
pub(crate) fn last_trigger(w: &Coordinator) -> Option<(String, Vec<u8>)> {
    let def = w.managers.last()?;
    let request = locked(&def.script).handed.last().cloned()?;
    let book = request.events?;
    let page = book.pages.last()?;
    angzarr_embedded::angzarr_router::page_event(page)
        .map(|event| (bare(event), event.value.to_vec()))
}

/// The bare name of every event any process manager was handed.
pub(crate) fn handed_names(w: &Coordinator) -> Vec<String> {
    (w.managers.iter())
        .flat_map(|def| locked(&def.script).handed.clone())
        .filter_map(|request| request.events)
        .flat_map(|book| book.pages)
        .filter_map(|page| angzarr_embedded::angzarr_router::page_event(&page).map(bare))
        .collect()
}

#[given(regex = r#"^a "(\w+)" process manager whose starting event is (\w+) of "([\w-]+)"$"#)]
fn starting_event(w: &mut Coordinator, name: String, event: String, source: String) {
    let aggregate = name.to_lowercase();
    define(w, &name, &aggregate, &[(&source, &event)]);
    answers(w, &name, &event, vec!["Started".to_string()], Vec::new());
}

/// The stored event (the feature's Background stores it, under its
/// stream's root as correlation, which no instance holds) is delivered as
/// the coordinator delivers any stored event a handler has not processed:
/// on its resume.
#[when(regex = r#"^order "([\w-]+)" holds an? (\w+) for a correlation with no instance$"#)]
async fn holds_old_type(w: &mut Coordinator, order: String, event: String) {
    let cover = w.cover("order", &order);
    let stored: Vec<String> = (w.pages(&cover).iter())
        .filter_map(angzarr_embedded::angzarr_router::page_event)
        .map(bare)
        .collect();
    assert_eq!(stored, [event], "the stream holds the old type only");
    let resumed = w.resume().await;
    w.resumed.push(resumed);
}

/// An instance started: the process manager's answer to the trigger is its
/// instance's first event, at the trigger's correlation.
#[then("the coordinator starts an instance")]
fn starts_an_instance(w: &mut Coordinator) {
    let def = w.managers.last().expect("a process manager");
    let (name, aggregate) = (def.name.clone(), def.aggregate.clone());
    let handed = last_handed(w, &name);
    let correlation = (handed.events.as_ref())
        .and_then(|book| book.pages.last())
        .and_then(|page| page.meta.as_ref())
        .and_then(|meta| meta.correlation_id.clone())
        .expect("the trigger's correlation");
    let instance = Cover {
        aggregate,
        root: Some(correlation),
        edition: None,
    };
    let own: Vec<String> = (w.pages(&instance).iter())
        .filter_map(angzarr_embedded::angzarr_router::page_event)
        .map(bare)
        .collect();
    assert_eq!(own, ["Started"], "its instance's stream");
}

/// The correlation of the instance a redelivered event's step served.
const REDELIVERED: &str = "0192a6b0-0000-7000-8000-00000000001e";

/// `name` handled `event` at `at` of order `order`: its own event and a
/// command it sends, written; what it was handed then is forgotten, so
/// what follows speaks only of what it is handed after.
#[given(regex = r#"^"(\w+)" has handled the (\w+) event at sequence (\d+) of order "([\w-]+)"$"#)]
async fn has_handled(w: &mut Coordinator, name: String, event: String, at: u64, order: String) {
    let reserve = command_for("inventory", "ReserveStock", "inventory-1");
    answers(
        w,
        &name,
        &event,
        vec!["FulfillmentStarted".to_string()],
        vec![reserve],
    );
    records(w, ("order", &order), &event, Some(at), Some(REDELIVERED)).await;
    assert_eq!(script(w, &name).handed.len(), 1, "handled");
    assert_eq!(sent_reserves(w), 1, "its output sent");
    script(w, &name).handed.clear();
}

/// How many ReserveStock commands reached the inventory aggregate.
fn sent_reserves(w: &mut Coordinator) -> usize {
    (w.business("inventory").delivered().iter())
        .filter(|delivered| {
            delivered
                .payload()
                .is_some_and(|p| bare(&p) == "ReserveStock")
        })
        .count()
}

/// The last event recorded is delivered again by a bus serving the
/// process manager (the owner's ruling: the bus serves process managers as
/// it serves policies), the registry no longer holding it.
#[when(regex = r"^the bus delivers that (\w+) event again$")]
async fn bus_delivers_again(w: &mut Coordinator, _event: String) {
    use crate::tests::catch_up::{served_until_settled, Again, EVERY};
    use angzarr_embedded::angzarr_bus::{
        Body, Bus as _, Delivery, Following, OrderingKey, Pumped, Subscription,
    };
    let stream = w.cover("order", "order-1");
    let sequence = (w.pages(&stream).iter())
        .map(|page| page.plain_sequence())
        .max()
        .expect("a recorded event");
    let again = Again::of(Delivery {
        key: OrderingKey::of(&stream),
        stream,
        sequence,
        attempt: None,
        body: Body::Reference,
    });
    let def = w.managers.last().expect("a process manager");
    let served = angzarr_embedded::BusPolicy::process_manager(def.descriptor(), def.handler())
        .expect("a process manager the bus serves");
    let managers = std::mem::take(&mut w.managers);
    let registry = w.registry();
    w.managers = managers;
    let kernel = w.kernel(&registry);
    let clock = angzarr_embedded::Timestamp::default;
    let host = angzarr_embedded::Host::new(
        &w.store,
        &kernel,
        &clock,
        &w.waits,
        EVERY,
        Following::FullScan,
    );
    let mut bus = angzarr_embedded::Bus::over(Pumped::new(again.clone()), host);
    let credit = std::num::NonZeroUsize::MIN;
    bus.subscribe(Subscription::policy(credit, served))
        .expect("the process manager subscribes");
    served_until_settled(&mut bus, &again).await;
    assert_eq!(again.settled().len(), 1, "the bus settled the delivery");
}

#[then("no output is sent again")]
fn no_output_again(w: &mut Coordinator) {
    assert_eq!(sent_reserves(w), 1, "sent once");
}

#[when(
    regex = r#"^"([\w-]+)" "([\w-]+)" records (\w+) in edition "([\w-]+)" under correlation "([^"]+)"$"#
)]
async fn records_in_edition_under(
    w: &mut Coordinator,
    aggregate: String,
    name: String,
    event: String,
    edition: String,
    correlation: String,
) {
    let cover = crate::tests::editions::in_edition(&w.cover(&aggregate, &name), Some(&edition));
    w.begin();
    w.record(&cover, &event, Some(&correlation)).await;
}

/// The process manager is handed the trigger in its edition, with its
/// instance's history read in that edition: the fork ForkStream wrote, over
/// main's events below it.
#[then(regex = r#"^the process manager handles it in edition "([\w-]+)"$"#)]
fn handles_in_edition(w: &mut Coordinator, edition: String) {
    let name = the_pm(w);
    let handed = script(w, &name).handed.clone();
    assert_eq!(handed.len(), 1, "the edition's trigger only: {handed:?}");
    let edition_of = |book: Option<&EventBook>| {
        (book.and_then(|b| b.cover.as_ref())).and_then(|c| c.edition.clone())
    };
    assert_eq!(edition_of(handed[0].events.as_ref()), Some(edition.clone()));
    let history = handed[0].history.as_ref().expect("its instance's history");
    assert_eq!(edition_of(Some(history)), Some(edition));
    assert!(
        (history.pages.iter()).any(angzarr_embedded::angzarr_ports::is_fork),
        "the history read in the fork: {history:?}"
    );
}
