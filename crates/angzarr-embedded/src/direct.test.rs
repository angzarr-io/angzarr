//! What a policy sends, it sends from the saved event, within the event's own
//! step: the event counts as handled, and the position moves, once every
//! message is answered (the bus's "Messages sent directly").
//!
//! The aggregates here answer what a test's script says and keep each message
//! as it reached them, so a message sent twice, or under another id, shows.
//! The clock is tokio's, stopped: it moves only when every task waits, so a
//! timeout that passes is a wait that nothing ends.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_ports::faulty::{Fault, FaultyStore};
use angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_ports::BoxFuture;
#[cfg(feature = "purge")]
use angzarr_ports::Purge as _;
use angzarr_proto_transport_distributed::v1::CatchUpOutcome;
use prost::Name as _;

use crate::angzarr_router::cpb::handle_response::Answer as Decision;
use crate::angzarr_router::cpb::{self, CommandHandlerService, PolicyService};
use crate::angzarr_router::error::{AngzarrReason, Code, CodedError, RetryableStatus};
use crate::angzarr_router::policy::{caused_by, command, fact};
use crate::angzarr_router::Deadline;
use crate::event_handler::tests::{Clock, Scripted, View, PROJECTOR, RETRY};
use crate::toys::prelude::*;
use crate::toys::{at, cover, emitting, policy_descriptor, recording, root, Named};
use crate::v1::{
    component_descriptor, handler_result, AggregateDescriptor, CommandBook, ComponentDescriptor,
    Cover, DeleteStreamRequest, EventDescriptor, EventPage, RefusedCommand, Sequence,
    StateDescriptor, Uuid,
};
use crate::{
    Any, CommandBookExt as _, EventHandlers, Kernel, OnRetryable, OnTasks, Registry, Settings,
};

pub(super) const HOUR: Duration = Duration::from_secs(3600);

pub(super) type Shared<T> = Arc<Mutex<T>>;

// ----------------------------------------------------------- the aggregates

/// `kind` of `aggregate`'s messages, holding `value`.
pub(super) fn message(aggregate: &str, kind: &str, value: u64) -> Any {
    Any {
        type_url: format!("/{}", name_of(aggregate, kind)),
        value: value.to_be_bytes().to_vec().into(),
    }
}

fn name_of(aggregate: &str, kind: &str) -> String {
    format!("test.{aggregate}.v1.{kind}")
}

/// The value of a stream's delete, which holds none.
pub(super) const GONE: u64 = u64::MAX;

fn value_of(any: &Any) -> u64 {
    if any.value.is_empty() {
        return GONE;
    }
    u64::from_be_bytes(any.value[..].try_into().expect("a value"))
}

/// What an aggregate makes of the next message to a stream of its own.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Does {
    Takes,
    Refuses,
    /// Its business code panics.
    Panics,
    /// It cannot be reached.
    Away,
    /// It never answers.
    Hangs,
    /// It takes the message once another target has one to take so too.
    Meets,
    /// It fails with this status and key: no refusal its command lists.
    Fails(Code, &'static str),
}

/// A message as it reached its aggregate's business code.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct Reached {
    pub(super) stream: Cover,
    pub(super) value: u64,
    pub(super) id: Uuid,
}

/// The aggregates' business code: each message recorded as one event of its
/// value, unless the script of its stream says otherwise.
#[derive(Default)]
pub(super) struct Desk {
    script: Mutex<HashMap<String, VecDeque<Does>>>,
    reached: Mutex<Vec<Reached>>,
    /// Where two targets meet ([`Does::Meets`]).
    both: Meeting,
}

/// Lets nobody on before two are here.
struct Meeting(tokio::sync::Barrier);

impl Default for Meeting {
    fn default() -> Meeting {
        Meeting(tokio::sync::Barrier::new(2))
    }
}

impl Desk {
    /// The next messages to `stream` are answered so, one after the other.
    pub(super) fn answers(&self, stream: &Cover, does: impl IntoIterator<Item = Does>) {
        let script = does.into_iter().collect();
        (self.script.lock().unwrap()).insert(format!("{stream:?}"), script);
    }

    /// What reached `stream`, each time it did.
    pub(super) fn reached(&self, stream: &Cover) -> Vec<Reached> {
        let reached = self.reached.lock().unwrap();
        let to = reached.iter().filter(|one| &one.stream == stream);
        to.cloned().collect()
    }

    async fn decided(
        &self,
        (stream, value, id): (Option<Cover>, &Any, Option<Uuid>),
    ) -> Result<Decision, CodedError> {
        let stream = stream.expect("a cover");
        let aggregate = stream.aggregate.clone();
        let does = {
            let mut script = self.script.lock().unwrap();
            let next = script.get_mut(&format!("{stream:?}"));
            next.and_then(VecDeque::pop_front).unwrap_or(Does::Takes)
        };
        let value = value_of(value);
        let id = id.expect("an id");
        (self.reached.lock().unwrap()).push(Reached { stream, value, id });
        if does == Does::Meets {
            self.both.0.wait().await;
        }
        match does {
            Does::Takes | Does::Meets => Ok(Decision::Accepted(cpb::Accepted {
                events: vec![message(&aggregate, "Done", value)],
                state: None,
            })),
            Does::Panics => panic!("the target's code panics"),
            Does::Refuses => Ok(Decision::Refused(message(&aggregate, "No", value))),
            Does::Away => Err(CodedError::retryable_bug(
                RetryableStatus::Unavailable,
                "test-away",
                [],
            )),
            Does::Hangs => std::future::pending().await,
            Does::Fails(status, key) => Err(CodedError {
                errors: Vec::new(),
                key: key.to_string(),
                args: Default::default(),
                code: status,
            }),
        }
    }
}

struct OfDesk(Arc<Desk>);

impl CommandHandlerService for OfDesk {
    fn handle<'a>(
        &'a self,
        req: &'a cpb::HandleRequest,
        _: Deadline,
    ) -> crate::angzarr_router::send::BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move {
            let book = req.command.clone().expect("a command");
            let page = book.page.expect("a page");
            let payload = page.payload.expect("a payload");
            let decided = self.0.decided((book.cover, &payload, page.command_id));
            Ok(cpb::HandleResponse {
                answer: Some(decided.await?),
                rules_version: "1".to_string(),
            })
        })
    }

    fn record<'a>(
        &'a self,
        req: &'a cpb::RecordRequest,
        _: Deadline,
    ) -> crate::angzarr_router::send::BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move {
            let book = req.fact.clone().expect("a fact");
            let page = book.page.expect("a page");
            let payload = page.payload.expect("a payload");
            let decided = self.0.decided((book.cover, &payload, page.fact_id));
            let Decision::Accepted(accepted) = decided.await? else {
                panic!("a fact is not refused");
            };
            Ok(cpb::RecordResponse {
                accepted: Some(accepted),
                rules_version: "1".to_string(),
            })
        })
    }
}

/// `aggregate`, taking the commands `Do` and `Close` and the fact `Note`.
fn aggregate(aggregate: &str) -> ComponentDescriptor {
    let done = name_of(aggregate, "Done");
    let mut takes = emitting(&name_of(aggregate, "Do"), &[&done]);
    takes.refuses = vec![name_of(aggregate, "No")];
    ComponentDescriptor {
        name: aggregate.to_string(),
        rules_version: "1".to_string(),
        kind: Some(component_descriptor::Kind::Aggregate(AggregateDescriptor {
            aggregate: aggregate.to_string(),
            state: Some(StateDescriptor {
                type_name: name_of(aggregate, "State"),
            }),
            // One that lists a refusal, and one that lists none.
            commands: vec![takes, emitting(&name_of(aggregate, "Close"), &[&done])],
            events: vec![EventDescriptor {
                type_name: done.clone(),
                commutes_with: Vec::new(),
            }],
            facts: vec![recording(&name_of(aggregate, "Note"), &[&done])],
        })),
    }
}

// ------------------------------------------------------------- the policies

/// What a policy makes of an event, by its value and its stream.
type Reacts = Box<dyn Fn(u64, &Cover) -> Vec<cpb::Output> + Send + Sync>;
/// A message of a value, to a stream of an aggregate.
type Message = fn(&str, u128, u64) -> cpb::Output;
/// What it makes of a command that came back.
type Refused = Box<dyn Fn(&RefusedCommand) -> Vec<cpb::Output> + Send + Sync>;

/// A policy that answers as a test says, and keeps the value of each event it
/// was asked for.
pub(super) struct Rule {
    name: &'static str,
    of: Vec<String>,
    sends: Vec<String>,
    reacts: Reacts,
    refused: Refused,
    asked: Shared<Vec<u64>>,
    /// How it fails, one call after the other, before it answers again.
    fails: Shared<VecDeque<Fails>>,
    /// How its refusal callback does.
    fails_told: Shared<VecDeque<Fails>>,
    /// Registered as a reactor, a verdict before each effect.
    reactor: bool,
    /// How often its verdict was asked.
    pub(super) verdicts: Shared<u32>,
    /// The key of each command that came back to it, as a reactor.
    keys: Shared<Vec<Uuid>>,
}

/// How a handler's own code fails on an event.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Fails {
    /// It answers this status and key of its own.
    With(Code, &'static str),
    /// It panics.
    Panics,
}

impl Fails {
    /// The next of `script`, if it has one left.
    fn next(script: &Mutex<VecDeque<Fails>>) -> Result<(), CodedError> {
        let next = script.lock().unwrap().pop_front();
        match next {
            Some(Fails::With(status, key)) => Err(CodedError::new(status, key, [])),
            Some(Fails::Panics) => panic!("the handler's code panics"),
            None => Ok(()),
        }
    }
}

impl Rule {
    pub(super) fn new(
        (name, of): (&'static str, &str),
        reacts: impl Fn(u64, &Cover) -> Vec<cpb::Output> + Send + Sync + 'static,
    ) -> Rule {
        let kinds = |to| ["Do", "Close", "Note"].map(|kind| name_of(to, kind));
        let types = ["order", "stock"].map(kinds);
        Rule {
            name,
            of: vec![of.to_string()],
            sends: types.concat(),
            reacts: Box::new(reacts),
            refused: Box::new(|_| Vec::new()),
            asked: Shared::default(),
            fails: Shared::default(),
            fails_told: Shared::default(),
            reactor: false,
            verdicts: Shared::default(),
            keys: Shared::default(),
        }
    }

    /// It, failing on its next calls so.
    pub(super) fn failing(self, fails: impl IntoIterator<Item = Fails>) -> Rule {
        self.fails.lock().unwrap().extend(fails);
        self
    }

    /// It, its refusal callback failing on its next calls so.
    pub(super) fn failing_told(self, fails: impl IntoIterator<Item = Fails>) -> Rule {
        self.fails_told.lock().unwrap().extend(fails);
        self
    }

    /// It, as a reactor whose verdict is always to deliver.
    pub(super) fn reactor(self) -> Rule {
        Rule {
            reactor: true,
            ..self
        }
    }

    /// It, declaring that it sends deletes.
    pub(super) fn deleting(mut self) -> Rule {
        self.sends.push(DeleteStreamRequest::full_name());
        self
    }

    /// What it makes of the one event of `events`.
    fn reacts_to(
        &self,
        events: Option<&crate::v1::EventBook>,
    ) -> Result<Vec<cpb::Output>, CodedError> {
        let (stream, page) = page_of(events);
        let value = event_value(page);
        self.asked.lock().unwrap().push(value);
        Fails::next(&self.fails)?;
        let outputs = (self.reacts)(value, stream);
        Ok(caused_by(outputs, page.sequence.unwrap_or_default()))
    }

    /// What it makes of a command that came back.
    fn told(&self, refused: &RefusedCommand) -> Result<cpb::HandleRefusalResponse, CodedError> {
        let (_, page) = page_of(refused.trigger.as_ref());
        let outputs = (self.refused)(refused);
        Fails::next(&self.fails_told)?;
        Ok(cpb::HandleRefusalResponse {
            outputs: caused_by(outputs, page.sequence.unwrap_or_default()),
            state: None,
        })
    }

    pub(super) fn refused(
        self,
        refused: impl Fn(&RefusedCommand) -> Vec<cpb::Output> + Send + Sync + 'static,
    ) -> Rule {
        Rule {
            refused: Box::new(refused),
            ..self
        }
    }
}

fn page_of(book: Option<&crate::v1::EventBook>) -> (&Cover, &EventPage) {
    let book = book.expect("events");
    (book.cover.as_ref().expect("a cover"), &book.pages[0])
}

fn event_value(page: &EventPage) -> u64 {
    value_of(crate::angzarr_router::page_event(page).expect("an event"))
}

impl PolicyService for Rule {
    fn react<'a>(
        &'a self,
        req: &'a cpb::ReactRequest,
        _: Deadline,
    ) -> crate::angzarr_router::send::BoxFuture<'a, Result<cpb::ReactResponse, CodedError>> {
        Box::pin(async move {
            let outputs = self.reacts_to(req.events.as_ref())?;
            Ok(cpb::ReactResponse { outputs })
        })
    }

    fn handle_refusal<'a>(
        &'a self,
        req: &'a RefusedCommand,
        _: Deadline,
    ) -> crate::angzarr_router::send::BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>>
    {
        Box::pin(std::future::ready(self.told(req)))
    }
}

impl cpb::ReactorService for Rule {
    fn react<'a>(
        &'a self,
        req: &'a cpb::ReactorTrigger,
        _: Deadline,
    ) -> crate::angzarr_router::send::BoxFuture<'a, Result<cpb::ReactorResponse, CodedError>> {
        Box::pin(async move {
            let outputs = self.reacts_to(req.trigger.as_ref())?;
            let state = None;
            Ok(cpb::ReactorResponse { outputs, state })
        })
    }

    fn handle_refusal<'a>(
        &'a self,
        req: &'a cpb::ReactorRefusal,
        _: Deadline,
    ) -> crate::angzarr_router::send::BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>>
    {
        let key = req.key.clone().expect("a key");
        self.keys.lock().unwrap().push(key);
        let refused = req.refusal.as_ref().expect("the refused command");
        Box::pin(std::future::ready(self.told(refused)))
    }

    fn verdict<'a>(
        &'a self,
        _: &'a cpb::VerdictRequest,
        _: Deadline,
    ) -> crate::angzarr_router::send::BoxFuture<'a, Result<cpb::VerdictResponse, CodedError>> {
        *self.verdicts.lock().unwrap() += 1;
        Box::pin(std::future::ready(Ok(cpb::VerdictResponse {
            verdict: cpb::ReactorVerdict::Deliver.into(),
            ..Default::default()
        })))
    }
}

impl Named for Rule {
    fn name(&self) -> &str {
        self.name
    }

    fn input_aggregates(&self) -> &[String] {
        &self.of
    }

    fn sends(&self) -> &[String] {
        &self.sends
    }
}

fn reactor_descriptor(rule: &Rule) -> ComponentDescriptor {
    let kind = component_descriptor::Kind::Reactor(crate::v1::ReactorDescriptor {
        input_aggregates: rule.of.clone(),
        sends: rule.sends.clone(),
        ..Default::default()
    });
    ComponentDescriptor {
        name: rule.name.to_string(),
        rules_version: "1".to_string(),
        kind: Some(kind),
    }
}

/// The command `Do` of `value` to `aggregate`'s stream `n`.
pub(super) fn does(aggregate: &str, n: u128, value: u64) -> cpb::Output {
    command(Some(root(n)), message(aggregate, "Do", value))
}

/// The command `Close` of `value` to `aggregate`'s stream `n`.
pub(super) fn closes(aggregate: &str, n: u128, value: u64) -> cpb::Output {
    command(Some(root(n)), message(aggregate, "Close", value))
}

/// The fact `Note` of `value` to `aggregate`'s stream `n`.
pub(super) fn notes(aggregate: &str, n: u128, value: u64) -> cpb::Output {
    fact(Some(root(n)), message(aggregate, "Note", value))
}

/// The delete of `stream`, as [`Outputs::delete`](crate::Outputs::delete)
/// answers one.
pub(super) fn deletes(stream: Cover) -> cpb::Output {
    let request = DeleteStreamRequest {
        stream: Some(stream.clone()),
        ..DeleteStreamRequest::default()
    };
    cpb::Output {
        cover: Some(stream),
        ..command(None, crate::payload::pack(&request))
    }
}

/// A policy of the order that notes each of its events in stock 7.
pub(super) fn noting() -> Rule {
    Rule::new((POLICY, "order"), |value, _| vec![notes("stock", 7, value)])
}

pub(super) const POLICY: &str = "OrderToStock";

// ---------------------------------------------------------------- the world

/// Tasks that end when the test says the process does.
#[derive(Default)]
struct Process(Mutex<Vec<tokio::task::JoinHandle<()>>>);

impl angzarr_ports::Spawn for Process {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        self.0.lock().unwrap().push(tokio::spawn(task));
    }
}

/// An order and a stock, policies between them, and a store that outlives the
/// process.
pub(super) struct World {
    pub(super) desk: Arc<Desk>,
    pub(super) store: Arc<FaultyStore<MemoryStore>>,
    pub(super) kernel: Kernel,
    pub(super) reports: crate::toys::Reports,
    /// What each policy was asked for, by name.
    asked: HashMap<&'static str, Shared<Vec<u64>>>,
}

/// The handlers of a [`World`], running in a process of their own.
pub(super) struct Live {
    handlers: EventHandlers,
    process: Process,
}

impl Live {
    /// The process ends where it stands: nothing it was doing goes on.
    pub(super) async fn crash(self) {
        let tasks = std::mem::take(&mut *self.process.0.lock().unwrap());
        // All at once, or a task still up goes on with another's stream.
        tasks.iter().for_each(|task| task.abort());
        for task in tasks {
            let _ended = task.await;
        }
    }

    /// Everything the events led to is done, or is held for good: a wait that
    /// nothing ends fails the test.
    pub(super) async fn quiet(&self) {
        let quiet = tokio::time::timeout(HOUR, self.handlers.quiet()).await;
        quiet.expect("everything is handled");
    }
}

impl World {
    pub(super) fn of(rules: impl IntoIterator<Item = Rule>) -> World {
        World::over(Registry::new(), 0, rules)
    }

    /// Each message sent again up to `retries` times within its event's step.
    pub(super) fn trying(retries: u32, rules: impl IntoIterator<Item = Rule>) -> World {
        World::over(Registry::new(), retries, rules)
    }

    /// Tried as often as a platform that says nothing of it has it.
    pub(super) fn usual(rules: impl IntoIterator<Item = Rule>) -> World {
        World::over(Registry::new(), OnRetryable::default().max_retries, rules)
    }

    pub(super) fn over(
        mut registry: Registry,
        retries: u32,
        rules: impl IntoIterator<Item = Rule>,
    ) -> World {
        let desk = Arc::new(Desk::default());
        for name in ["order", "stock"] {
            let handler = OfDesk(Arc::clone(&desk));
            let added = registry.command_handler(name, handler, aggregate(name));
            added.expect("registered");
        }
        let mut asked = HashMap::new();
        for rule in rules {
            asked.insert(rule.name, Arc::clone(&rule.asked));
            let added = match rule.reactor {
                true => registry.reactor(reactor_descriptor(&rule), rule),
                false => {
                    let described = policy_descriptor(rule.name, &rule.of, &rule.sends);
                    registry.described_policy(described, rule)
                }
            };
            added.expect("registered");
        }
        let burst = OnRetryable {
            max_retries: retries,
            ..OnRetryable::default()
        };
        let settings = Settings::new(registry)
            .on_retryable(burst)
            .time_with(Arc::new(Clock));
        World {
            desk,
            store: Arc::new(FaultyStore::new(MemoryStore::new())),
            kernel: Kernel::new(settings),
            reports: crate::toys::Reports::new(),
            asked,
        }
    }

    /// A process started over the store, as a host starts one.
    pub(super) async fn started(&self) -> Live {
        self.started_over(&self.store).await
    }

    /// [`World::started`] over a store that is not the world's.
    pub(super) async fn started_over<S>(&self, store: &Arc<S>) -> Live
    where
        S: crate::Store + angzarr_ports::Purge + crate::CommitNotify + 'static,
    {
        let process = Process::default();
        let on = OnTasks {
            spawn: &process,
            retry: RETRY,
            conditions: &RuntimeConditions::new(),
            told: self.reports.told(),
        };
        let handlers = EventHandlers::start(&self.kernel, store, &on);
        Live { handlers, process }
    }

    /// A client's `Do` of `value` to `aggregate`'s stream `n`, accepted.
    pub(super) async fn records(&self, aggregate: &str, n: u128, value: u64) {
        self.records_in(&*self.store, (aggregate, n), value).await;
    }

    /// [`World::records`] in a store that is not the world's.
    pub(super) async fn records_in<S: crate::Store>(
        &self,
        store: &S,
        (aggregate, n): (&str, u128),
        value: u64,
    ) {
        let book = CommandBook::command(cover(aggregate, n), message(aggregate, "Do", value));
        let when = at(1000 + value as i64 + 100 * n as i64);
        let handled = self.kernel.handle_any(store, book, &when).await;
        crate::toys::accepted(handled.expect("handled"));
    }

    /// A client's `Do` of `value` to `stream`, however it ends.
    pub(super) async fn sends(
        &self,
        stream: &Cover,
        value: u64,
    ) -> Result<crate::Answer, crate::Failure<std::convert::Infallible>> {
        let payload = message(&stream.aggregate, "Do", value);
        self.sent(CommandBook::command(stream.clone(), payload))
            .await
    }

    /// `book` handled, however it ends.
    pub(super) async fn sent(
        &self,
        book: CommandBook,
    ) -> Result<crate::Answer, crate::Failure<std::convert::Infallible>> {
        self.kernel.handle_any(&*self.store, book, &at(1000)).await
    }

    /// [`World::records`] of the order `n`, by a caller who waits until
    /// [`PROJECTOR`] has seen it: what of it he is told.
    pub(super) async fn records_and_waits(&self, n: u128, value: u64) -> handler_result::Outcome {
        let book = CommandBook::command(cover("order", n), message("order", "Do", value));
        let (names, when) = ([PROJECTOR.to_string()], at(n as i64));
        let handled = (self.kernel).handle_sync(&*self.store, book, &names, &when);
        let handled = tokio::time::timeout(HOUR, handled).await.expect("answered");
        let accepted = handled.expect("projected").accepted().expect("accepted");
        let [result] = &accepted.results[..] else {
            panic!("one: {:?}", accepted.results);
        };
        result.outcome.clone().expect("an outcome")
    }

    /// The value of each event of `aggregate`'s stream `n`.
    pub(super) fn recorded(&self, aggregate: &str, n: u128) -> Vec<u64> {
        let events = pages(self.store.inner(), &cover(aggregate, n));
        events.iter().map(event_value).collect()
    }

    /// What the policy `name` was asked for, each time.
    pub(super) fn asked(&self, name: &str) -> Vec<u64> {
        self.asked[name].lock().unwrap().clone()
    }

    /// The next sequence of the order `n` that [`POLICY`] has yet to handle.
    pub(super) fn stands_at(&self, n: u128) -> u64 {
        crate::toys::position(self.store.inner(), POLICY, &cover("order", n))
    }

    /// The one dead letter there is: the sequence of its event, what it last
    /// failed for, and how often it has.
    #[track_caller]
    pub(super) fn letter(&self) -> (u64, String, u32) {
        let letter = crate::toys::one_letter(self.store.inner());
        let last = crate::toys::last_code(&letter).to_string();
        (letter.event.plain_sequence(), last, letter.failures)
    }

    /// Every dead letter there is.
    pub(super) fn letters(&self) -> Vec<crate::Letter> {
        crate::toys::letters(self.store.inner())
    }

    /// How often a person was told that something is wrong.
    pub(super) fn alerts(&self) -> usize {
        use angzarr_bus::Outcome::{DeadLettered, Held, Tried};
        let failed = self.reports.failed().into_iter();
        let alerts = failed.filter(|failed| match failed.outcome {
            Tried | Held { alert: false } => false,
            Held { alert: true } | DeadLettered => true,
        });
        alerts.count()
    }

    /// [`POLICY`] brought up to date on the order `n`, by a caller who waits.
    pub(super) async fn caught_up(&self, n: u128) -> CatchUpOutcome {
        self.catches_up(n).await.expect("caught up")
    }

    /// [`World::caught_up`], or why the call ended.
    async fn catches_up(&self, n: u128) -> Result<CatchUpOutcome, crate::CatchUpError> {
        let scope = crate::toys::Scope::Stream(cover("order", n));
        let caught = (self.kernel).catch_up(&*self.store, POLICY, scope);
        let caught = tokio::time::timeout(HOUR, crate::testing::to_end(caught)).await;
        Ok(caught.expect("answered")?[0].outcome())
    }
}

// ----------------------------------------------------- the order of a stream

/// Why (C-1494, BUS-ORDER-003): the reservation of an order's first line must
/// not be overtaken by the change of its second. A message that its target
/// could not take holds the later events of its stream back, so what they lead
/// to comes after it, whatever stream it goes to.
#[tokio::test(start_paused = true)]
async fn an_earlier_events_messages_are_answered_before_a_later_event_is_handed() {
    let world = World::of([noting()]);
    let stock = cover("stock", 7);
    world.desk.answers(&stock, [Does::Away; 9]);
    let live = world.started().await;
    world.records("order", 1, 10).await;
    world.records("order", 1, 11).await;
    assert_eq!(world.caught_up(1).await, CatchUpOutcome::Failed);
    assert!(!world.asked(POLICY).contains(&11), "the later one waits");
    assert_eq!(world.stands_at(1), 0);

    world.desk.answers(&stock, []);
    world.records("order", 1, 12).await;
    live.quiet().await;
    let reached = world.desk.reached(&stock);
    let mut values: Vec<u64> = reached.iter().map(|one| one.value).collect();
    values.dedup();
    assert_eq!(values, [10, 11, 12]);
    assert_eq!(world.recorded("stock", 7), [10, 11, 12]);
    assert_eq!(world.stands_at(1), 3);
}

// ------------------------------------------------------------- the refusal

/// Why (C-1488): only the policy knows what to do instead of a refused
/// command. If its event counted as handled before that was sent and taken, a
/// stop in between would leave the order without its decline for ever.
#[tokio::test(start_paused = true)]
async fn a_refusal_is_answered_before_its_event_counts_as_handled() {
    let rule = Rule::new((POLICY, "order"), |value, _| match value {
        10 => vec![does("stock", 7, value)],
        _ => Vec::new(),
    });
    let rule = rule.refused(|_| vec![notes("order", 1, 99)]);
    let world = World::of([rule]);
    let live = world.started().await;
    let order = cover("order", 1);
    (world.desk).answers(&cover("stock", 7), std::iter::repeat_n(Does::Refuses, 9));
    let away = std::iter::repeat_n(Does::Away, 9);
    (world.desk).answers(&order, std::iter::once(Does::Takes).chain(away));
    world.records("order", 1, 10).await;
    assert_eq!(world.caught_up(1).await, CatchUpOutcome::Failed);
    assert_eq!(world.stands_at(1), 0, "not past the order's event");

    world.desk.answers(&order, []);
    world.records("order", 1, 11).await;
    live.quiet().await;
    assert_eq!(world.recorded("order", 1), [10, 11, 99], "declined, once");
    assert_eq!(world.recorded("stock", 7), []);
    assert_eq!(world.stands_at(1), 3);
}

// --------------------------------------------------------------- the crash

/// Why (C-1495, C-1477): a process can stop with one message taken and the
/// next one not sent. Nothing says so at the next start, which sends nothing.
/// The order's next event brings the policy up to date: it is handed the
/// first event again, sends the same messages under the same ids, and the
/// stock that has one records nothing more.
#[tokio::test(start_paused = true)]
async fn after_a_crash_between_two_messages_nothing_is_recorded_twice() {
    let both = |value, _: &Cover| vec![notes("stock", 7, value), notes("stock", 8, value)];
    let world = World::of([Rule::new((POLICY, "order"), both)]);
    world.desk.answers(&cover("stock", 8), [Does::Hangs]);
    let live = world.started().await;
    world.records("order", 1, 10).await;
    let waited = tokio::time::timeout(HOUR, live.handlers.quiet()).await;
    waited.expect_err("the second message is on its way");
    assert_eq!(world.recorded("stock", 7), [10]);
    assert_eq!(world.stands_at(1), 0, "not handled");
    live.crash().await;

    let live = world.started().await;
    live.quiet().await;
    assert_eq!(world.asked(POLICY), [10], "a start tries nothing itself");
    assert_eq!(world.recorded("stock", 8), []);

    world.records("order", 1, 11).await;
    live.quiet().await;
    assert_eq!(world.asked(POLICY), [10, 10, 11]);
    for n in [7, 8] {
        assert_eq!(world.recorded("stock", n), [10, 11], "stock {n}");
    }
    let eighth = world.desk.reached(&cover("stock", 8));
    assert_eq!(eighth[0].id, eighth[1].id, "sent again under its id");
    assert_eq!(world.stands_at(1), 2);
}

/// Why (C-1495): the narrowest stop: every message taken, and the position not
/// yet saved. The event is handed again though nothing is left to do, and
/// that must leave no trace either.
#[tokio::test(start_paused = true)]
async fn after_a_crash_before_the_position_is_saved_nothing_is_recorded_twice() {
    let world = World::of([noting()]);
    let live = world.started().await;
    world.records("order", 1, 10).await;
    // The stock's own write lands. The position's does not, nor any after it.
    let mut faults = vec![Fault::Sound];
    faults.extend(std::iter::repeat_n(Fault::Unavailable, 9));
    world.store.fail(faults);
    let ended = world.catches_up(1).await.expect_err("the store is away");
    let code = coded_diagnostic::Diagnostic::code(&ended).to_string();
    assert_eq!(code, "ANGZARR_REASON_STORE_UNAVAILABLE");
    live.crash().await;
    world.store.fail([]);
    assert_eq!(world.recorded("stock", 7), [10]);
    assert_eq!(world.stands_at(1), 0, "and nothing says so");

    let live = world.started().await;
    world.records("order", 1, 11).await;
    live.quiet().await;
    assert_eq!(world.asked(POLICY), [10, 10, 11]);
    assert_eq!(world.recorded("stock", 7), [10, 11]);
    assert_eq!(world.stands_at(1), 2);
}

// ------------------------------------------------------- one message fails

/// A policy that notes each event in three stocks.
pub(super) fn three() -> Rule {
    let to = |value, _: &Cover| [7, 8, 9].map(|n| notes("stock", n, value)).to_vec();
    Rule::new((POLICY, "order"), to)
}

/// Why (C-1521, C-2289, ruling 409): the messages of one answer have no order
/// among them. One that fails holds back neither those before it nor those
/// after it, and they are not sent again with it.
#[tokio::test(start_paused = true)]
async fn of_three_messages_only_the_one_that_failed_is_sent_again() {
    let world = World::trying(3, [three()]);
    let eighth = cover("stock", 8);
    world.desk.answers(&eighth, [Does::Away; 2]);
    let live = world.started().await;
    world.records("order", 1, 10).await;
    live.quiet().await;
    for (n, times) in [(7, 1), (8, 3), (9, 1)] {
        let reached = world.desk.reached(&cover("stock", n));
        assert_eq!(reached.len(), times, "stock {n}");
        assert!(reached.iter().all(|one| one.id == reached[0].id));
        assert_eq!(world.recorded("stock", n), [10], "stock {n}");
    }
    assert_eq!(world.asked(POLICY), [10], "asked nothing meanwhile");
    assert_eq!(world.stands_at(1), 1);
}

// ------------------------------------------------- what a target can answer

/// Why (C-0981, ruling 366): a target has answered a command once it took it
/// or refused it with a refusal the command lists. A status that says no more
/// than that something is wrong at the target, however it reads, is no such
/// answer: were it taken for one, the event would count as handled and the
/// command would be lost.
#[tokio::test(start_paused = true)]
async fn a_status_is_no_answer_to_a_command_and_its_event_is_not_handled() {
    let failures = [
        (Code::FailedPrecondition, "ACCOUNT_CLOSED"),
        (Code::PermissionDenied, "CREDENTIAL_EXPIRED"),
        (Code::NotFound, "NO_SUCH_THING"),
        (Code::Internal, "LEDGER_MISMATCH"),
    ];
    for (status, key) in failures {
        let rule = Rule::new((POLICY, "order"), |value, _| vec![does("stock", 7, value)]);
        let rule = rule.refused(|_| panic!("a failure is no refusal"));
        let world = World::of([rule]);
        let stock = cover("stock", 7);
        world.desk.answers(&stock, [Does::Fails(status, key); 9]);
        let live = world.started().await;
        world.records("order", 1, 10).await;
        assert_eq!(world.caught_up(1).await, CatchUpOutcome::Failed, "{key}");
        assert_eq!(world.stands_at(1), 0, "{key}");
        assert_eq!(world.recorded("stock", 7), [], "{key}");
        world.desk.answers(&stock, []);
        world.records("order", 1, 11).await;
        live.quiet().await;
        assert_eq!(world.recorded("stock", 7), [10, 11], "{key}");
    }
}

/// Why (C-1487, ruling 366): nothing can be recorded in a stream that ended or
/// was deleted, now or later. Were that a failure, the sender's own stream
/// would wait for ever for a target that is gone. An operator is told of a
/// command that nobody took; a fact is only logged.
#[tokio::test(start_paused = true)]
async fn a_message_to_a_stream_that_is_over_holds_nothing_up() {
    let over = [AngzarrReason::StreamEnded, AngzarrReason::StreamPurged];
    let messages: [(&str, Message); 2] = [(crate::log::COMMAND, does), (crate::log::FACT, notes)];
    for (reason, (target, message)) in over.iter().flat_map(|one| messages.map(|m| (one, m))) {
        let rule = Rule::new((POLICY, "order"), move |value, _| match value {
            10 => vec![message("stock", 7, value)],
            _ => Vec::new(),
        });
        let rule = rule.refused(|_| panic!("it is not told"));
        let world = World::of([rule]);
        let key = reason.as_str_name();
        let ended = Does::Fails(Code::FailedPrecondition, key);
        world.desk.answers(&cover("stock", 7), [ended; 9]);
        let live = world.started().await;
        let logged = crate::testing::Logged::new();
        let _here = tracing::dispatcher::set_default(&logged.dispatch());
        world.records("order", 1, 10).await;
        world.records("order", 1, 11).await;
        live.quiet().await;
        assert_eq!(world.asked(POLICY), [10, 11], "{key}");
        assert_eq!(world.stands_at(1), 2, "{key}");
        assert_eq!(world.desk.reached(&cover("stock", 7)).len(), 1, "{key}");
        let told = logged.of(target);
        assert_eq!(told.len(), 1, "{key} at {target}");
        let reasons = told.iter().map(|line| line.field(crate::log::REASON));
        assert_eq!(reasons.collect::<Vec<_>>(), [Some(key)]);
    }
}

/// Why (C-1487, BUS-ORDER-003): the same of a stream that was really deleted:
/// its business code is not asked, and nothing of it begins again.
#[cfg(feature = "purge")]
#[tokio::test(start_paused = true)]
async fn a_message_to_a_deleted_stream_holds_nothing_up_and_does_not_begin_it_again() {
    let messages: [(&str, Message); 2] = [(crate::log::COMMAND, does), (crate::log::FACT, notes)];
    for (target, message) in messages {
        let rule = Rule::new((POLICY, "order"), move |value, _| match value {
            10 => vec![message("stock", 7, value)],
            _ => Vec::new(),
        });
        let world = World::of([rule.refused(|_| panic!("it is not told"))]);
        let stock = cover("stock", 7);
        world.records("stock", 7, 1).await;
        world
            .store
            .purge(sref(&stock), 1, &Default::default())
            .await
            .expect("deleted");
        let left = pages(world.store.inner(), &stock);
        let live = world.started().await;
        let logged = crate::testing::Logged::new();
        let _here = tracing::dispatcher::set_default(&logged.dispatch());
        world.records("order", 1, 10).await;
        world.records("order", 1, 11).await;
        live.quiet().await;
        assert_eq!(world.asked(POLICY), [10, 11]);
        assert_eq!(world.stands_at(1), 2);
        assert_eq!(world.desk.reached(&stock).len(), 1, "before the delete");
        assert_eq!(pages(world.store.inner(), &stock), left, "only the mark");
        let told = logged.of(target);
        let reasons = told.iter().map(|line| line.field(crate::log::REASON));
        let purged = AngzarrReason::StreamPurged.as_str_name();
        assert_eq!(reasons.collect::<Vec<_>>(), [Some(purged)], "at {target}");
        assert_eq!(world.letters(), []);
    }
}

// --------------------------------------------------------- a moved target

/// How often the target has moved on: enough to exhaust a stack that grew
/// with each.
const MOVES: u64 = 5_000;

/// Why (C-1489, ruling 410): a handler that sends again and again to a busy
/// stream is told of each move, with no limit. If each were a call within the
/// one before, a busy stream would end the process.
#[tokio::test(start_paused = true)]
async fn a_target_that_moved_is_told_of_each_time_and_exhausts_no_stack() {
    // The stock is at 0: every other sequence is one it is not at.
    let expecting = |sequence| cpb::Output {
        expected_sequence: Some(Sequence::at(sequence)),
        ..does("stock", 7, 10)
    };
    let told = Shared::<Vec<u64>>::default();
    let heard = Arc::clone(&told);
    let rule = Rule::new((POLICY, "order"), move |_, _| vec![expecting(MOVES)]);
    let rule = rule.refused(move |refused| {
        let page = refused.command.as_ref().and_then(|book| book.page.as_ref());
        let expected = page.and_then(|page| page.expected_sequence.as_ref());
        let expected = expected.expect("a sequence").sequence;
        heard.lock().unwrap().push(expected);
        vec![expecting(expected - 1)]
    });
    let world = World::of([rule]);
    let live = world.started().await;
    world.records("order", 1, 10).await;
    live.quiet().await;
    let every: Vec<u64> = (1..=MOVES).rev().collect();
    assert_eq!(*told.lock().unwrap(), every);
    assert_eq!(world.recorded("stock", 7), [10]);
    assert_eq!(world.stands_at(1), 1);
}

/// What a refusal callback was told of a target that moved: the sequence the
/// command expected, and the one the target is at.
fn told(refused: &RefusedCommand) -> (u64, u64) {
    let Some(crate::v1::refused_command::Answer::Moved(moved)) = &refused.answer else {
        panic!("a target that moved, and not {refused:?}");
    };
    let at = |at: &Option<Sequence>| at.as_ref().expect("a sequence").sequence;
    (at(&moved.expected), at(&moved.actual))
}

/// `output`, expecting its target at `sequence`.
fn expecting(sequence: u64, output: cpb::Output) -> cpb::Output {
    cpb::Output {
        expected_sequence: Some(Sequence::at(sequence)),
        ..output
    }
}

/// The policy's answers to a target that moved: what `again` makes of the
/// sequence it is at. `meanwhile` runs before the first is given.
fn following(
    reacts: impl Fn(u64, &Cover) -> Vec<cpb::Output> + Send + Sync + 'static,
    meanwhile: impl Fn() + Send + Sync + 'static,
    again: impl Fn(u64) -> Vec<cpb::Output> + Send + Sync + 'static,
) -> Rule {
    let first = std::sync::Once::new();
    Rule::new((POLICY, "order"), reacts).refused(move |refused| {
        let (_, actual) = told(refused);
        first.call_once(&meanwhile);
        again(actual)
    })
}

/// A world whose target can be moved from within a policy's answer.
struct Moving(Arc<std::sync::OnceLock<World>>);

impl Moving {
    fn new() -> Moving {
        Moving(Arc::default())
    }

    /// What records `value` in stock 7, wherever it is called.
    fn moves(&self, value: u64) -> impl Fn() + Send + Sync + 'static {
        let world = Arc::clone(&self.0);
        move || {
            let world = world.get().expect("the world");
            world.records("stock", 7, value).ready();
        }
    }

    fn holds(&self, world: World) -> &World {
        self.0.get_or_init(|| world)
    }
}

/// Why (C-1495, ruling 440): the target moves twice while its hold is sent, and
/// the event is handed again because of another message. In the second round
/// the target has moved once more, by the hold itself: the policy is told so
/// one step sooner than in the first. If each answer took its id from the
/// command that last came back, that hold would be under an id nobody has
/// seen, and the wallet would hold the money twice.
#[tokio::test(start_paused = true)]
async fn a_command_sent_again_after_its_target_moved_is_recorded_once_over_two_rounds() {
    let moving = Moving::new();
    let hold = |sequence| expecting(sequence, does("stock", 7, 10));
    let rule = following(
        move |value, _| match value {
            10 => vec![hold(0), notes("stock", 8, 10)],
            _ => Vec::new(),
        },
        moving.moves(2),
        move |actual| vec![hold(actual)],
    );
    let world = moving.holds(World::of([rule]));
    world.records("stock", 7, 1).await;
    world.desk.answers(&cover("stock", 8), [Does::Away]);
    let live = world.started().await;
    world.records("order", 1, 10).await;
    live.quiet().await;
    world.records("order", 1, 11).await;
    live.quiet().await;
    assert_eq!(world.asked(POLICY), [10, 10, 11], "two rounds");
    assert_eq!(world.recorded("stock", 7), [1, 2, 10], "held once");
    assert_eq!(world.recorded("stock", 8), [10]);
    assert_eq!(world.stands_at(1), 2);
}

/// The value of the command that came back.
fn came_back(refused: &RefusedCommand) -> u64 {
    let page = refused.command.as_ref().and_then(|book| book.page.as_ref());
    let payload = page.and_then(|page| page.payload.as_ref());
    value_of(payload.expect("a payload"))
}

/// Why (ruling 440, C-1495): an answer to a moved target may hold two commands
/// of one type to one stream, and the first that lands moves the target on
/// under the other, which is told so and sent again alone. It is the same
/// message still. Named by its place in the last answer, it would take the id
/// of the other, which its stream already has: it would be dropped, and nobody
/// told.
#[tokio::test(start_paused = true)]
async fn each_command_of_an_answer_to_a_moved_target_keeps_an_id_of_its_own() {
    let hold = |sequence, value| expecting(sequence, does("stock", 7, value));
    let rule = Rule::new((POLICY, "order"), move |_, _| vec![hold(9, 10)]);
    let rule = rule.refused(move |refused| match told(refused) {
        (9, at) => vec![hold(at, 10), hold(at, 20)],
        (_, at) => vec![hold(at, came_back(refused))],
    });
    let world = World::of([rule]);
    let live = world.started().await;
    world.records("order", 1, 10).await;
    live.quiet().await;
    let mut held = world.recorded("stock", 7);
    held.sort_unstable();
    assert_eq!(held, [10, 20], "in whatever order (ruling 409)");
    assert_eq!(world.stands_at(1), 1);
}

/// Why (rulings 248 and 438, C-1364): what a policy answers a target that
/// moved, and what it answers a refusal, are named apart. Here a command
/// answered to a move finds its own target moved, is sent again, and is then
/// refused: the answer to that move and the answer to the refusal each send
/// the same type to the same stream. Were the two under one name, the second
/// would be dropped as a repeat of the first, and nobody told.
#[tokio::test(start_paused = true)]
async fn what_answers_a_move_and_what_answers_a_refusal_both_arrive() {
    use crate::v1::refused_command::Answer;
    let hold = |sequence| expecting(sequence, does("stock", 7, 10));
    let rule = Rule::new((POLICY, "order"), move |_, _| vec![hold(9)]);
    let rule = rule.refused(move |refused| match &refused.answer {
        Some(Answer::Moved(_)) => match told(refused).0 {
            9 => vec![notes("stock", 8, 1), hold(8)],
            _ => vec![hold(0), notes("stock", 9, 30)],
        },
        _ => vec![notes("stock", 8, 2), notes("stock", 9, 40)],
    });
    let world = World::of([rule]);
    world.desk.answers(&cover("stock", 7), [Does::Refuses]);
    let live = world.started().await;
    world.records("order", 1, 10).await;
    live.quiet().await;
    assert_eq!(world.recorded("stock", 7), [], "refused");
    assert_eq!(world.recorded("stock", 8), [1, 2]);
    assert_eq!(world.recorded("stock", 9), [30, 40]);
    assert_eq!(world.stands_at(1), 1);
}

/// Why (ruling 440, C-1495): a policy answers each move of its target with a
/// fact and the command again. The event is handed again, and then the target
/// has moved another number of times. Named by the command that last came back,
/// the fact and the command would be under new ids each time, and each would
/// be recorded once more.
#[tokio::test(start_paused = true)]
async fn a_fact_beside_a_command_sent_again_is_recorded_once_whatever_the_moves() {
    let moving = Moving::new();
    let hold = |sequence| expecting(sequence, does("stock", 7, 10));
    let rule = following(
        move |value, _| match value {
            10 => vec![hold(0), notes("stock", 8, 10)],
            _ => Vec::new(),
        },
        moving.moves(2),
        move |actual| vec![notes("stock", 9, 99), hold(actual)],
    );
    let world = moving.holds(World::of([rule]));
    world.records("stock", 7, 1).await;
    world.desk.answers(&cover("stock", 8), [Does::Away]);
    let live = world.started().await;
    world.records("order", 1, 10).await;
    live.quiet().await;
    world.records("order", 1, 11).await;
    live.quiet().await;
    assert_eq!(world.asked(POLICY), [10, 10, 11], "two rounds");
    assert_eq!(world.recorded("stock", 7), [1, 2, 10], "held once");
    assert_eq!(world.recorded("stock", 9), [99], "noted once");
    assert_eq!(world.stands_at(1), 2);
}

/// Why (C-1495, C-2289, rulings 409 and 440): a policy answers a move with the
/// command again and a fact beside it, and the fact fails, or a crash cuts it
/// off. The command goes out all the same, whichever stands first. The event
/// handed again finds it recorded, and the policy has to be asked about the
/// move once more, or the fact would be lost and its event count as handled.
#[tokio::test(start_paused = true)]
async fn what_stands_beside_a_command_sent_again_is_never_lost() {
    let hold = |sequence| expecting(sequence, does("stock", 7, 10));
    for (cut, last) in [(Does::Away, true), (Does::Away, false), (Does::Hangs, true)] {
        let rule = Rule::new((POLICY, "order"), move |value, _| match value {
            10 => vec![hold(0)],
            _ => Vec::new(),
        });
        let rule = rule.refused(move |refused| {
            let (again, beside) = (hold(told(refused).1), notes("stock", 8, 99));
            match last {
                true => vec![again, beside],
                false => vec![beside, again],
            }
        });
        let world = World::of([rule]);
        world.records("stock", 7, 1).await;
        world.desk.answers(&cover("stock", 8), [cut]);
        let live = world.started().await;
        world.records("order", 1, 10).await;
        let _ = tokio::time::timeout(HOUR, live.handlers.quiet()).await;
        assert_eq!(
            world.recorded("stock", 7),
            [1, 10],
            "{cut:?}: not held back"
        );
        assert_eq!(world.recorded("stock", 8), [], "{cut:?}");
        assert_eq!(world.stands_at(1), 0, "{cut:?}");
        live.crash().await;

        let live = world.started().await;
        world.records("order", 1, 11).await;
        live.quiet().await;
        assert_eq!(world.recorded("stock", 8), [99], "{cut:?}");
        assert_eq!(world.recorded("stock", 7), [1, 10], "{cut:?}");
        assert_eq!(world.stands_at(1), 2, "{cut:?}");
    }
}

/// Why (C-1495, ruling 440): a crash cuts off an answer to a move, one fact of
/// it recorded, one on its way and the command not yet sent. Handed again, the
/// event finds the target moving twice where it had moved once. Were an id made
/// of the number of moves, or of the command that last came back, what was
/// recorded before the crash would be recorded once more.
#[tokio::test(start_paused = true)]
async fn everything_stands_once_though_the_target_moves_more_often_after_a_crash() {
    let moving = Moving::new();
    let hold = |sequence| expecting(sequence, does("stock", 7, 10));
    let rule = Rule::new((POLICY, "order"), move |value, _| match value {
        10 => vec![hold(0)],
        _ => Vec::new(),
    });
    let (moves, moved) = (moving.moves(2), Shared::<Vec<u64>>::default());
    let heard = Arc::clone(&moved);
    let rule = rule.refused(move |refused| {
        let (_, actual) = told(refused);
        let mut heard = heard.lock().unwrap();
        heard.push(actual);
        // The stock moves on once more after the crash.
        if heard.len() == 2 {
            moves();
        }
        let beside = [("stock", 8, 98), ("stock", 9, 99)];
        let beside = beside.map(|(to, n, value)| notes(to, n, value));
        beside.into_iter().chain([hold(actual)]).collect()
    });
    let world = moving.holds(World::of([rule]));
    world.records("stock", 7, 1).await;
    world.desk.answers(&cover("stock", 9), [Does::Hangs]);
    let live = world.started().await;
    world.records("order", 1, 10).await;
    let _ = tokio::time::timeout(HOUR, live.handlers.quiet()).await;
    assert_eq!(world.recorded("stock", 8), [98]);
    assert_eq!(world.recorded("stock", 7), [1], "cut off before it");
    live.crash().await;

    let live = world.started().await;
    world.records("order", 1, 11).await;
    live.quiet().await;
    assert_eq!(*moved.lock().unwrap(), [1, 1, 2], "once, and then twice");
    assert_eq!(world.recorded("stock", 7), [1, 2, 10]);
    assert_eq!(world.recorded("stock", 8), [98]);
    assert_eq!(world.recorded("stock", 9), [99]);
    assert_eq!(world.stands_at(1), 2);
}

/// Why (reactors.md): a reactor remembers by its key what it has
/// done outside, and answers a key it knows with what it answered then. Each
/// move of a target is another question: under one key for all, the reactor
/// would answer the second as the first, with a sequence long passed, for ever.
/// The same move told again, because the event was handed again, is the same
/// question, and must not run the effect twice.
#[tokio::test(start_paused = true)]
async fn each_move_of_a_reactors_target_has_a_key_of_its_own_and_keeps_it() {
    let moving = Moving::new();
    let hold = |sequence| expecting(sequence, does("stock", 7, 10));
    let rule = Rule::new((POLICY, "order"), move |value, _| match value {
        10 => vec![hold(0)],
        _ => Vec::new(),
    });
    let (moves, asked) = ([moving.moves(2), moving.moves(3)], Shared::<u32>::default());
    let rule = rule.reactor().refused(move |refused| {
        let mut asked = asked.lock().unwrap();
        *asked += 1;
        // The stock moves on twice once the event is handled again.
        match *asked {
            2 => moves[0](),
            3 => moves[1](),
            _ => (),
        }
        vec![notes("stock", 8, 99), hold(told(refused).1)]
    });
    let keys = Arc::clone(&rule.keys);
    let world = moving.holds(World::of([rule]));
    world.records("stock", 7, 1).await;
    world.desk.answers(&cover("stock", 8), [Does::Hangs]);
    let live = world.started().await;
    world.records("order", 1, 10).await;
    let _ = tokio::time::timeout(HOUR, live.handlers.quiet()).await;
    live.crash().await;

    let live = world.started().await;
    world.records("order", 1, 11).await;
    live.quiet().await;
    assert_eq!(world.recorded("stock", 7), [1, 2, 3, 10]);
    let keys = keys.lock().unwrap();
    assert_eq!(keys.len(), 4, "at 1, at 1 again, sent again at 2 and at 3");
    assert_eq!(keys[0], keys[1], "the same move");
    assert_ne!(keys[2], keys[3], "one command, moved twice");
}

/// Why (ruling 441): what follows a move is recorded, and the event is handed
/// again all the same, because the fact beside it failed or a crash cut it off.
/// The target is then found further on, by the reactor's own command. The
/// command that comes back is the same, and so is the question: under a key
/// that says where the target was found, the reactor would not know it, and
/// would run its act outside a second time.
#[tokio::test(start_paused = true)]
async fn a_reactor_told_of_a_move_again_is_asked_under_the_key_it_knows() {
    let hold = |sequence| expecting(sequence, does("stock", 7, 10));
    for (cut, crashes) in [(Does::Away, false), (Does::Hangs, true)] {
        let moving = Moving::new();
        let rule = Rule::new((POLICY, "order"), move |value, _| match value {
            10 => vec![hold(0)],
            _ => Vec::new(),
        });
        let (moves, asked) = (moving.moves(2), Shared::<u32>::default());
        let rule = rule.reactor().refused(move |refused| {
            let mut asked = asked.lock().unwrap();
            *asked += 1;
            // The stock moves on once more while the event is handled again.
            if *asked == 2 {
                moves();
            }
            vec![hold(told(refused).1), notes("stock", 8, 99)]
        });
        let keys = Arc::clone(&rule.keys);
        let world = moving.holds(World::of([rule]));
        world.records("stock", 7, 1).await;
        world.desk.answers(&cover("stock", 8), [cut]);
        let mut live = world.started().await;
        world.records("order", 1, 10).await;
        let _ = tokio::time::timeout(HOUR, live.handlers.quiet()).await;
        assert_eq!(world.recorded("stock", 7), [1, 10], "{cut:?}: answered");
        assert_eq!(world.recorded("stock", 8), [], "{cut:?}: the fact is not");
        if crashes {
            live.crash().await;
            live = world.started().await;
        }
        world.records("order", 1, 11).await;
        live.quiet().await;
        assert_eq!(world.recorded("stock", 7), [1, 10, 2], "{cut:?}");
        assert_eq!(world.recorded("stock", 8), [99], "{cut:?}");
        let keys = keys.lock().unwrap();
        assert_eq!(keys.len(), 2, "{cut:?}: found at 1, then at 2");
        assert_eq!(keys[0], keys[1], "{cut:?}: one command, one question");
    }
}

/// Why (rulings 248 and 440): in one round a policy answers with a fact first,
/// in the next with a command in that place, to the same stream. Were an id
/// made of the place in the answer, the command would be dropped as a repeat
/// of the fact.
#[tokio::test(start_paused = true)]
async fn two_types_at_one_place_in_two_rounds_both_arrive() {
    let hold = |sequence| expecting(sequence, does("stock", 7, 10));
    let rule = Rule::new((POLICY, "order"), move |_, _| vec![hold(9)]);
    let rule = rule.refused(move |refused| match told(refused) {
        // The fact moves the stock on, so the command finds it moved again.
        (9, at) => vec![notes("stock", 7, 20), hold(at)],
        (_, at) => vec![hold(at)],
    });
    let world = World::of([rule]);
    let live = world.started().await;
    world.records("order", 1, 10).await;
    live.quiet().await;
    assert_eq!(world.recorded("stock", 7), [20, 10]);
    assert_eq!(world.stands_at(1), 1);
}

// ---------------------------------------------------------------- the stop

/// Why (ruling 410, bus-design "An orderly stop"): the host allows a stop so
/// much time and then ends. A target that never answers, or one that moves
/// each time a handler has decided again, would keep the process up for ever.
/// The step is cut off: its event is not handled, and its messages have the
/// same ids the next time.
#[tokio::test(start_paused = true)]
async fn a_stop_ends_in_time_whatever_the_target_does() {
    let moving = || {
        let ahead = |at| expecting(at, does("stock", 7, 10));
        // Whatever the stock is at, the policy expects one more.
        Rule::new((POLICY, "order"), move |_, _| vec![ahead(1)])
            .refused(move |refused| vec![ahead(told(refused).1 + 1)])
    };
    for (rule, does) in [(noting(), Does::Hangs), (moving(), Does::Takes)] {
        let world = World::of([rule]);
        world.desk.answers(&cover("stock", 7), [does]);
        let live = world.started().await;
        world.records("order", 1, 10).await;
        let stopping = live.handlers.shutdown(HOUR);
        // A policy that is told of a move at once, again and again, leaves no
        // task waiting, and the clock stands: it is moved here.
        let passing = async {
            tokio::task::yield_now().await;
            tokio::time::advance(HOUR).await;
        };
        tokio::join!(stopping, passing);
        assert_eq!(world.stands_at(1), 0, "{does:?}");
        assert_eq!(world.recorded("stock", 7), [], "{does:?}");
    }
}

// ------------------------------------------------------------ there and back

/// How often a message goes on to the other aggregate.
const HOPS: u64 = 6;

/// A policy each way: an event of `value` leads to one of `value - 1` in the
/// other aggregate's stream of the same root, down to none.
fn to_and_fro() -> [Rule; 2] {
    let on = |to: &'static str| {
        move |value: u64, from: &Cover| {
            let next = value.checked_sub(1);
            let on = next.map(|value| cpb::Output {
                cover: Some(Cover {
                    root: from.root.clone(),
                    ..Cover::default()
                }),
                ..does(to, 0, value)
            });
            on.into_iter().collect::<Vec<_>>()
        }
    };
    [
        Rule::new((POLICY, "order"), on("stock")),
        Rule::new(("StockToOrder", "stock"), on("order")),
    ]
}

/// Why (code-plan F): a message is sent within its event's step. If anything
/// of that step were held while the target is called, the source's stream or
/// the store itself, a chain that comes back to where it began would wait for
/// itself. Two chains cross: each is inside the other's stream, waiting for the
/// other to be there too, before either target answers.
async fn chains_that_cross_end<S>(store: Arc<S>)
where
    S: crate::Store
        + angzarr_ports::Purge
        + crate::CommitNotify
        + crate::ListStreams
        + crate::Processed
        + crate::DeadLetterStore
        + 'static,
{
    let world = World::of(to_and_fro());
    let streams = [cover("order", 1), cover("stock", 1)];
    // Before anything hears of them, so that the next message to each is the
    // other chain's.
    for stream in &streams {
        world.records_in(&*store, (&stream.aggregate, 1), 1).await;
        world.desk.answers(stream, [Does::Meets]);
    }
    let live = world.started_over(&store).await;
    let kernel = &world.kernel;
    let begun = |name: &'static str, from: &Cover| {
        let scope = crate::toys::Scope::Stream(from.clone());
        crate::testing::to_end(kernel.catch_up(&*store, name, scope))
    };
    let (order, stock) = tokio::join!(
        begun(POLICY, &streams[0]),
        begun("StockToOrder", &streams[1])
    );
    for caught in [order, stock] {
        let caught = caught.expect("caught up")[0].outcome();
        assert_eq!(caught, CatchUpOutcome::CaughtUp);
    }
    live.quiet().await;
    for stream in &streams {
        let read = store.read(sref(stream), 0, None).await.expect("read");
        let values: Vec<u64> = read.pages.iter().map(event_value).collect();
        assert_eq!(values, [1, 0], "{}: each step, once", stream.aggregate);
    }
}

#[tokio::test(start_paused = true)]
async fn chains_that_cross_inside_their_targets_end() {
    chains_that_cross_end(Arc::new(MemoryStore::new())).await;
}

/// Over a file, whose one writer a step could keep waiting; its steps on
/// threads of their own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn chains_that_cross_inside_their_targets_end_over_sqlite() {
    let path = test_dir::TestFile::new(
        concat!(env!("CARGO_PKG_NAME"), "-chains-on-sqlite"),
        "state.db",
    );
    let options = Default::default();
    let open = angzarr_store_sqlite::connect::to_write(&path, &options);
    let store = angzarr_store_sqlite::SqliteStore::over(open.await.expect("open"));
    let crossed = chains_that_cross_end(Arc::new(store));
    let crossed = tokio::time::timeout(Duration::from_secs(60), crossed).await;
    crossed.expect("neither waits for the other");
}

/// Why (code-plan F): a chain that comes back to where it began has its own
/// stream's next event to handle, and so has the other chain on that root. On
/// more roots than a handler works on at once, with callers waiting, each step
/// of each still happens, once.
#[tokio::test(start_paused = true)]
async fn chains_that_come_back_and_cross_end_while_callers_wait() {
    const ROOTS: u128 = 20;
    let mut registry = Registry::new();
    let view = View(Scripted::default());
    (registry.handler_projector(&["order"], view)).expect("registered");
    let world = World::over(registry, 0, to_and_fro());
    let live = world.started().await;
    for n in 1..=ROOTS {
        world.records("stock", n, HOPS).await;
        world.records_and_waits(n, HOPS).await;
    }
    for n in 1..=ROOTS {
        let caught = world.caught_up(n).await;
        let there = matches!(caught, CatchUpOutcome::CaughtUp | CatchUpOutcome::Level);
        assert!(there, "root {n}: {caught:?}");
    }
    live.quiet().await;
    for n in 1..=ROOTS {
        // Each stream has every value but those the other chain left it.
        let (order, stock) = (world.recorded("order", n), world.recorded("stock", n));
        let mut all = [order, stock].concat();
        all.sort_unstable();
        let each: Vec<u64> = (0..=HOPS).flat_map(|value| [value, value]).collect();
        assert_eq!(all, each, "root {n}: each step of both chains, once");
    }
}
