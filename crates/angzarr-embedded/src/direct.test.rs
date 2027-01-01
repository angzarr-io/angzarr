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
#[cfg(feature = "delete")]
use angzarr_ports::Delete as _;
use angzarr_proto::unreachable;
use angzarr_proto_transport_distributed::v1::CatchUpOutcome;
use prost::Name as _;

use crate::angzarr_router::cpb::handle_response::Answer as Decision;
use crate::angzarr_router::cpb::{self, CommandHandlerService, PolicyService};
use crate::angzarr_router::error::{AngzarrReason, Code, CodedError};
use crate::angzarr_router::policy::{caused_by, command, fact};
use crate::angzarr_router::Deadline;
use crate::event_handler::tests::{Clock, Scripted, View, PROJECTOR, RETRY};
use crate::toys::prelude::*;
use crate::toys::{at, cover, emitting, recording, root, sharing_descriptor, Named};
use crate::v1::{
    component_descriptor, handler_result, AggregateDescriptor, CommandBook, ComponentDescriptor,
    Cover, DeleteStreamRequest, EventDescriptor, EventPage, RefusedCommand, StateDescriptor, Uuid,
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
    /// Its program ends with the call open.
    Ends,
    /// It is given the message, and does not answer in time.
    Late,
    /// It never answers.
    Hangs,
    /// Once another target has a message so too, it does with it what the script says
    /// next.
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
    /// What says instead of the script what an aggregate makes of a message to a stream.
    pub(super) chance: std::sync::OnceLock<Chance>,
}

/// What an aggregate makes of the next message to a stream, once it has made it.
pub(super) type Chance = Box<dyn Fn(Cover) -> BoxFuture<'static, Does> + Send + Sync>;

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

    /// What reached any stream, in order.
    pub(super) fn all_reached(&self) -> Vec<Reached> {
        self.reached.lock().unwrap().clone()
    }

    /// What reached `stream`, each time it did.
    pub(super) fn reached(&self, stream: &Cover) -> Vec<Reached> {
        let reached = self.reached.lock().unwrap();
        let to = reached.iter().filter(|one| &one.stream == stream);
        to.cloned().collect()
    }

    /// The next message at a [`Does::Meets`] goes on, once it is there.
    pub(super) async fn meets(&self) {
        self.both.0.wait().await;
    }

    /// What the script says next of the stream `on`, taken.
    fn next_on(&self, on: &str) -> Does {
        let mut script = self.script.lock().unwrap();
        let next = script.get_mut(on).and_then(VecDeque::pop_front);
        next.unwrap_or(Does::Takes)
    }

    pub(super) async fn decided(
        &self,
        (stream, value, id): (Option<Cover>, &Any, Option<Uuid>),
    ) -> Result<Decision, CodedError> {
        let stream = stream.expect("a cover");
        let aggregate = stream.aggregate.clone();
        let on = format!("{stream:?}");
        let mut does = self.next_on(&on);
        if let Some(chance) = self.chance.get() {
            does = chance(stream.clone()).await;
        }
        let value = value_of(value);
        let id = id.expect("an id");
        (self.reached.lock().unwrap()).push(Reached { stream, value, id });
        if does == Does::Meets {
            self.meets().await;
            does = self.next_on(&on);
        }
        match does {
            Does::Takes | Does::Meets => Ok(Decision::Accepted(cpb::Accepted {
                events: vec![message(&aggregate, "Done", value)],
                state: None,
            })),
            Does::Panics => panic!("the target's code panics"),
            Does::Refuses => Ok(Decision::Refused(message(&aggregate, "No", value))),
            Does::Away => Err(unanswered(&aggregate, unreachable::NOT_RUNNING)),
            Does::Ends => Err(unanswered(&aggregate, unreachable::BROKEN_OFF)),
            Does::Late => Err(unanswered(&aggregate, unreachable::TIMEOUT)),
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

pub(super) struct OfDesk(pub(super) Arc<Desk>);

impl CommandHandlerService for OfDesk {
    fn handle<'a>(
        &'a self,
        req: &'a cpb::HandleCall,
        _: Deadline,
    ) -> crate::angzarr_router::send::BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move {
            let book = req.command.clone();
            let page = book.page.expect("a page");
            let payload = page.payload.expect("a payload");
            let decided = self.0.decided((book.cover, &payload, page.command_id));
            Ok(cpb::HandleResponse {
                answer: Some(decided.await?),
                program_version: "1".to_string(),
                // As the message was written.
                serialization: page.serialization,
            })
        })
    }

    fn record<'a>(
        &'a self,
        req: &'a cpb::RecordCall,
        _: Deadline,
    ) -> crate::angzarr_router::send::BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move {
            let book = req.fact.clone();
            let page = book.page.expect("a page");
            let payload = page.payload.expect("a payload");
            let decided = self.0.decided((book.cover, &payload, page.fact_id));
            let Decision::Accepted(accepted) = decided.await? else {
                panic!("a fact is not refused");
            };
            Ok(cpb::RecordResponse {
                accepted: Some(accepted),
                program_version: "1".to_string(),
                // As the message was written.
                serialization: page.serialization,
            })
        })
    }
}

/// The fact that any aggregate may take: `Ring` of a package that has none.
pub(super) const SHARED: &str = "test.any.v1.Ring";

/// `aggregate`, taking the commands `Do` and `Close`, the fact `Note`, and
/// `shared`, a fact that any aggregate may take.
pub(super) fn aggregate(aggregate: &str, shared: Option<&str>) -> ComponentDescriptor {
    let done = name_of(aggregate, "Done");
    let note = name_of(aggregate, "Note");
    let facts = std::iter::once(&*note).chain(shared);
    let mut takes = emitting(&name_of(aggregate, "Do"), &[&done]);
    takes.refuses = vec![name_of(aggregate, "No")];
    ComponentDescriptor {
        name: aggregate.to_string(),
        program_version: "1".to_string(),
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
            facts: facts.map(|fact| recording(fact, &[&done])).collect(),
        })),
    }
}

// ------------------------------------------------------------- the policies

/// What a policy makes of an event, by its value and its stream.
type Reacts = Box<dyn Fn(u64, &Cover) -> Vec<cpb::Output> + Send + Sync>;
/// A message of a value, to a stream of an aggregate.
pub(super) type Message = fn(&str, u128, u64) -> cpb::Output;
/// What it compensates a command that came back with.
type Refused = Box<dyn Fn(&RefusedCommand) -> Option<Any> + Send + Sync>;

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
    /// Its next answer is not given before this is let go.
    until: Shared<Option<Arc<tokio::sync::Notify>>>,
    /// Its refusal callback never answers.
    never_told: bool,
    /// Registered as a reactor, a verdict before each effect.
    reactor: bool,
    /// A reactor's: its verdict finds its act done, whatever it is asked.
    done: bool,
    /// How often its verdict was asked.
    pub(super) verdicts: Shared<u32>,
}

/// How a handler's own code fails on an event.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Fails {
    /// It answers this status and key of its own.
    With(Code, &'static str),
    /// It panics.
    Panics,
    /// It gives no answer, for this cause.
    Unanswered(&'static str),
}

/// What whoever calls `component`, in another process, is told where it gives no
/// answer.
pub(super) fn unanswered(component: &str, cause: &str) -> CodedError {
    use crate::v1::{reason_args as args, AngzarrReason};
    let args = [(args::COMPONENT, component), (args::CAUSE, cause)];
    let args = args.map(|(name, value)| (name.to_string(), value.to_string()));
    CodedError::spec(AngzarrReason::HandlerUnavailable, args)
}

impl Fails {
    /// The next of `script`, if it has one left.
    fn next(script: &Mutex<VecDeque<Fails>>) -> Result<(), CodedError> {
        let next = script.lock().unwrap().pop_front();
        match next {
            Some(Fails::With(status, key)) => Err(CodedError::new(status, key, [])),
            Some(Fails::Panics) => panic!("the handler's code panics"),
            Some(Fails::Unanswered(cause)) => Err(unanswered("notes", cause)),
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
        let types = ["order", "stock"].map(kinds).concat();
        let types = types.into_iter().chain([SHARED.to_string()]);
        Rule {
            name,
            of: vec![of.to_string()],
            sends: types.collect(),
            reacts: Box::new(reacts),
            refused: Box::new(|_| None),
            asked: Shared::default(),
            fails: Shared::default(),
            fails_told: Shared::default(),
            until: Shared::default(),
            never_told: false,
            reactor: false,
            done: false,
            verdicts: Shared::default(),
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

    /// It, at work on its first event until `gate` is let go.
    pub(super) fn working_until(self, gate: &Arc<tokio::sync::Notify>) -> Rule {
        *self.until.lock().unwrap() = Some(Arc::clone(gate));
        self
    }

    /// It, its refusal callback never answering.
    pub(super) fn never_told(self) -> Rule {
        Rule {
            never_told: true,
            ..self
        }
    }

    async fn worked(&self) {
        let until = self.until.lock().unwrap().take();
        if let Some(gate) = until {
            gate.notified().await;
        }
    }

    /// It, as a reactor whose verdict is always to deliver.
    pub(super) fn reactor(self) -> Rule {
        Rule {
            reactor: true,
            ..self
        }
    }

    /// It, as a reactor that finds its act done, and answers with what it would
    /// have sent.
    pub(super) fn done_before(self) -> Rule {
        Rule {
            done: true,
            ..self.reactor()
        }
    }

    /// It, declaring that it sends `sent` too.
    pub(super) fn sending(mut self, sent: &str) -> Rule {
        self.sends.push(sent.to_string());
        self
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
    async fn told(
        &self,
        refused: &RefusedCommand,
    ) -> Result<cpb::HandleRefusalResponse, CodedError> {
        if self.never_told {
            std::future::pending::<()>().await;
        }
        let compensation = (self.refused)(refused);
        Fails::next(&self.fails_told)?;
        Ok(cpb::HandleRefusalResponse {
            compensation,
            serialization: refused.serialization.clone(),
        })
    }

    pub(super) fn refused(
        self,
        refused: impl Fn(&RefusedCommand) -> Option<Any> + Send + Sync + 'static,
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

pub(super) fn event_value(page: &EventPage) -> u64 {
    value_of(crate::angzarr_router::page_event(page).expect("an event"))
}

impl PolicyService for Rule {
    fn react<'a>(
        &'a self,
        req: &'a cpb::EventCall,
        _: Deadline,
    ) -> crate::angzarr_router::send::BoxFuture<'a, Result<cpb::ReactResponse, CodedError>> {
        Box::pin(async move {
            let outputs = self.reacts_to(Some(&crate::toys::handed(req)))?;
            self.worked().await;
            Ok(cpb::ReactResponse {
                outputs,
                ..Default::default()
            })
        })
    }

    fn handle_refusal<'a>(
        &'a self,
        req: &'a RefusedCommand,
        _: Deadline,
    ) -> crate::angzarr_router::send::BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>>
    {
        Box::pin(self.told(req))
    }
}

impl cpb::ReactorService for Rule {
    fn react<'a>(
        &'a self,
        req: &'a cpb::ReactorTrigger,
        _: Deadline,
    ) -> crate::angzarr_router::send::BoxFuture<'a, Result<cpb::ReactorResponse, CodedError>> {
        Box::pin(async move {
            let outputs = self.reacts_to(req.trigger.as_ref());
            self.worked().await;
            Ok(cpb::ReactorResponse { outputs: outputs? })
        })
    }

    fn handle_refusal<'a>(
        &'a self,
        req: &'a cpb::ReactorRefusal,
        _: Deadline,
    ) -> crate::angzarr_router::send::BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>>
    {
        let refused = req.refusal.as_ref().expect("the refused command");
        Box::pin(self.told(refused))
    }

    fn verdict<'a>(
        &'a self,
        req: &'a cpb::VerdictRequest,
        _: Deadline,
    ) -> crate::angzarr_router::send::BoxFuture<'a, Result<cpb::VerdictResponse, CodedError>> {
        *self.verdicts.lock().unwrap() += 1;
        let trigger = match &req.cause {
            Some(cpb::verdict_request::Cause::Trigger(trigger)) if self.done => trigger,
            _ => {
                return Box::pin(std::future::ready(Ok(cpb::VerdictResponse {
                    verdict: cpb::ReactorVerdict::Deliver.into(),
                    ..Default::default()
                })))
            }
        };
        let skipped = self.reacts_to(trigger.trigger.as_ref());
        Box::pin(std::future::ready(skipped.map(|outputs| {
            cpb::VerdictResponse {
                verdict: cpb::ReactorVerdict::Skip.into(),
                outputs,
            }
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
        shared_facts: vec![SHARED.to_string()],
        ..Default::default()
    });
    ComponentDescriptor {
        name: rule.name.to_string(),
        program_version: "1".to_string(),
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

/// The fact `Ring` of `value`, which any aggregate may take, to `aggregate`'s
/// stream `n`.
pub(super) fn rings(aggregate: &str, n: u128, value: u64) -> cpb::Output {
    crate::outputs::output(aggregate, root(n), message("any", "Ring", value), true)
}

/// A compensation with the order's fact `Note` of `value`.
pub(super) fn noted(value: u64) -> Option<Any> {
    Some(message("order", "Note", value))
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
    pub(super) handlers: EventHandlers,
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

    /// Its host stops it, and waits for nothing.
    pub(super) async fn stops(&self) {
        self.handlers.shutdown(Duration::ZERO).await;
    }

    /// Its host stops it, and gives what is under way `within` to be done.
    pub(super) async fn stops_within(&self, within: Duration) {
        self.handlers.shutdown(within).await;
    }

    /// Everything the events led to is done, or is held for good: a wait that
    /// nothing ends fails the test.
    pub(super) async fn quiet(&self) {
        let quiet = tokio::time::timeout(HOUR, self.handlers.quiet()).await;
        quiet.expect("everything is handled");
    }

    /// One of its handlers is at something that never ends, and the others are
    /// done.
    pub(super) async fn stuck(&self) {
        let quiet = tokio::time::timeout(HOUR, self.handlers.quiet()).await;
        quiet.expect_err("something never ends");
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
        registry: Registry,
        retries: u32,
        rules: impl IntoIterator<Item = Rule>,
    ) -> World {
        World::set(registry, retries, rules, |settings| settings)
    }

    /// [`World::over`], its platform setting what `set` does too.
    pub(super) fn set(
        mut registry: Registry,
        retries: u32,
        rules: impl IntoIterator<Item = Rule>,
        set: impl FnOnce(Settings) -> Settings,
    ) -> World {
        let desk = Arc::new(Desk::default());
        for name in ["order", "stock"] {
            let handler = OfDesk(Arc::clone(&desk));
            let added = registry.command_handler(name, handler, aggregate(name, Some(SHARED)));
            added.expect("registered");
        }
        let mut asked = HashMap::new();
        for rule in rules {
            asked.insert(rule.name, Arc::clone(&rule.asked));
            let added = match rule.reactor {
                true => registry.reactor(reactor_descriptor(&rule), rule),
                false => {
                    let shared = [SHARED.to_string()];
                    let sends = (&rule.sends[..], &shared[..]);
                    let described = sharing_descriptor(rule.name, &rule.of, sends);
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
            kernel: Kernel::new(set(settings)),
            reports: crate::toys::Reports::new(),
            asked,
        }
    }

    /// A process started over the store, as a host starts one.
    pub(super) async fn started(&self) -> Live {
        self.started_over(&self.store).await
    }

    /// [`World::started`] over a store that is not the world's.
    ///
    /// Where something is recorded already, the start may still look for what a stop left as the
    /// test goes on. An event that has failed by then, others behind it, is among that, and is
    /// given once more (C-2468). A test that counts the tries, or whose script fails once, waits
    /// for [`Live::quiet`] then before it records anything.
    pub(super) async fn started_over<S>(&self, store: &Arc<S>) -> Live
    where
        S: crate::Store
            + angzarr_ports::DeadLetterStore
            + angzarr_ports::buffer::Buffer
            + angzarr_ports::Delete
            + angzarr_ports::ListStreams
            + crate::CommitNotify
            + 'static,
    {
        let process = Process::default();
        let on = OnTasks {
            spawn: &process,
            retry: RETRY,
            conditions: &RuntimeConditions::new(),
            told: self.reports.told(),
        };
        let handlers = EventHandlers::start(&self.kernel, store, &on);
        let handlers = crate::toys::looked(handlers, &**store).await;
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
        let book = CommandBook::command(cover(aggregate, n), message(aggregate, "Do", value))
            .with_id(crate::toys::another_id());
        let when = at(1000 + value as i64 + 100 * n as i64);
        let handled = self.kernel.handle_any(store, book, when).await;
        crate::toys::accepted(handled.expect("handled"));
    }

    /// A client's `Do` of `value` to `stream`, however it ends.
    pub(super) async fn sends(
        &self,
        stream: &Cover,
        value: u64,
    ) -> Result<crate::Answer, crate::Failure<std::convert::Infallible>> {
        let payload = message(&stream.aggregate, "Do", value);
        self.sent(CommandBook::command(stream.clone(), payload).with_id(crate::toys::another_id()))
            .await
    }

    /// `book` handled, however it ends.
    pub(super) async fn sent(
        &self,
        book: CommandBook,
    ) -> Result<crate::Answer, crate::Failure<std::convert::Infallible>> {
        self.kernel.handle_any(&*self.store, book, at(1000)).await
    }

    /// [`World::records`] of the order `n`, by a caller who waits until
    /// [`PROJECTOR`] has seen it: what of it he is told.
    pub(super) async fn records_and_waits(&self, n: u128, value: u64) -> handler_result::Outcome {
        let book = CommandBook::command(cover("order", n), message("order", "Do", value))
            .with_id(crate::toys::another_id());
        let [outcome] = self.waits_for([PROJECTOR], (book, at(n as i64))).await;
        outcome
    }

    /// `book`, a command, sent at `when` by a caller who waits for `named`: what
    /// of each he is told.
    pub(super) async fn waits_for<const N: usize>(
        &self,
        named: [&str; N],
        (book, when): (CommandBook, crate::Timestamp),
    ) -> [handler_result::Outcome; N] {
        let names = named.map(str::to_string);
        let handled = (self.kernel).handle_sync(&*self.store, book, &names, when);
        let handled = tokio::time::timeout(HOUR, handled).await.expect("answered");
        let accepted = handled.expect("handled").accepted().expect("accepted");
        let results = accepted.results.into_iter().zip(named);
        let outcomes: Vec<_> = results
            .map(|(result, name)| {
                assert_eq!(result.handler, name);
                result.outcome.expect("an outcome")
            })
            .collect();
        outcomes.try_into().expect("one of each")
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
            Held { alert: true } | DeadLettered { .. } => true,
        });
        alerts.count()
    }

    /// [`POLICY`] brought up to date on the order `n`, by a caller who waits.
    pub(super) async fn caught_up(&self, n: u128) -> CatchUpOutcome {
        self.catches_up(n).await.expect("caught up")
    }

    /// [`World::caught_up`], or why the call ended.
    pub(super) async fn catches_up(&self, n: u128) -> Result<CatchUpOutcome, crate::CatchUpError> {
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
    assert_eq!(world.caught_up(1).await, CatchUpOutcome::Away);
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
    let rule = rule.refused(|_| noted(99));
    let world = World::of([rule]);
    let live = world.started().await;
    let order = cover("order", 1);
    (world.desk).answers(&cover("stock", 7), std::iter::repeat_n(Does::Refuses, 9));
    let away = std::iter::repeat_n(Does::Away, 9);
    (world.desk).answers(&order, std::iter::once(Does::Takes).chain(away));
    world.records("order", 1, 10).await;
    assert_eq!(world.caught_up(1).await, CatchUpOutcome::Away);
    assert_eq!(world.stands_at(1), 0, "not past the order's event");

    world.desk.answers(&order, []);
    world.records("order", 1, 11).await;
    live.quiet().await;
    assert_eq!(world.recorded("order", 1), [10, 11, 99], "declined, once");
    assert_eq!(world.recorded("stock", 7), [0; 0]);
    assert_eq!(world.stands_at(1), 3);
}

// --------------------------------------------------------------- the crash

/// Why (C-1495, BUS-RUN-005): a process can stop with one message taken and the
/// next one not sent. The next start hands the policy its event again: it sends the
/// same messages under the same ids, and the stock that has one records nothing more.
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
    assert_eq!(world.asked(POLICY), [10, 10]);
    assert_eq!(world.recorded("stock", 7), [10], "once");
    assert_eq!(world.recorded("stock", 8), [10]);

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

/// Why (C-1495, ruling 409): a process can stop with a refusal compensated and
/// the event's next message not sent. Its event is handed again, and the
/// compensation must be known by its id: one recorded twice would release a hold
/// twice.
#[tokio::test(start_paused = true)]
async fn after_a_crash_behind_a_compensation_everything_stands_once() {
    let rule = || {
        let rule = Rule::new((POLICY, "order"), |value, _| match value {
            10 => vec![does("stock", 7, value), notes("stock", 9, value)],
            _ => Vec::new(),
        });
        rule.refused(|_| noted(99))
    };
    for (kind, rule) in [("policy", rule()), ("reactor", rule().reactor())] {
        let world = World::of([rule]);
        // The event's own command is refused each time it is sent.
        world.desk.answers(&cover("stock", 7), [Does::Refuses; 2]);
        world.desk.answers(&cover("stock", 9), [Does::Hangs]);
        let live = world.started().await;
        world.records("order", 1, 10).await;
        let waited = tokio::time::timeout(HOUR, live.handlers.quiet()).await;
        waited.expect_err("the second message is on its way");
        assert_eq!(world.recorded("order", 1), [10, 99], "{kind}");
        assert_eq!(world.stands_at(1), 0, "{kind}: not handled");
        live.crash().await;

        let live = world.started().await;
        world.records("order", 1, 11).await;
        live.quiet().await;
        assert_eq!(world.recorded("stock", 7), [0; 0], "{kind}");
        assert_eq!(world.recorded("stock", 9), [10], "{kind}");
        assert_eq!(world.recorded("order", 1), [10, 99, 11], "{kind}");
        assert_eq!(world.stands_at(1), 3, "{kind}");
    }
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
        assert_eq!(world.recorded("stock", 7), [0; 0], "{key}");
        world.desk.answers(&stock, []);
        world.records("order", 1, 11).await;
        live.quiet().await;
        assert_eq!(world.recorded("stock", 7), [10, 11], "{key}");
    }
}

/// The lines under `target` that name `stream`.
fn lines_to(
    logged: &crate::testing::Logged,
    target: &str,
    stream: &Cover,
) -> Vec<crate::testing::LoggedEvent> {
    let stream = crate::error::cover_text(stream);
    let mut lines = logged.of(target);
    lines.retain(|line| line.field(crate::log::STREAM) == Some(&*stream));
    lines
}

/// Why (C-1487, BUS-STUCK-008): nothing can be recorded in a stream that ended or
/// was deleted, now or later. Were that a failure as any other, the sender's own
/// stream would wait for ever for a target that is gone; were it none, nobody would
/// hear of the mistake. So its dead letter is kept, a fact's as a command's, and is
/// the one alert.
#[tokio::test(start_paused = true)]
async fn a_message_to_a_stream_that_is_over_holds_nothing_up() {
    let over = [AngzarrReason::StreamEnded, AngzarrReason::StreamDeleted];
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
        let told = lines_to(&logged, target, &cover("stock", 7));
        let told: Vec<_> = (told.iter())
            .map(|line| (line.level, line.field(crate::log::REASON)))
            .collect();
        assert_eq!(told, [(tracing::Level::WARN, Some(key))], "at {target}");
        assert_eq!(
            (world.letter(), world.alerts()),
            ((0, key.to_string(), 1), 1)
        );
    }
}

/// Why (C-1487, BUS-STUCK-008): the same of a stream that was really deleted:
/// its business code is not asked, and nothing of it begins again.
#[cfg(feature = "delete")]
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
            .delete(sref(&stock), 1, &Default::default(), &[])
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
        let told = lines_to(&logged, target, &cover("stock", 7));
        let reasons = told.iter().map(|line| line.field(crate::log::REASON));
        let deleted = AngzarrReason::StreamDeleted.as_str_name();
        assert_eq!(reasons.collect::<Vec<_>>(), [Some(deleted)], "at {target}");
        assert_eq!(
            (world.letter(), world.alerts()),
            ((0, deleted.to_string(), 1), 1)
        );
    }
}

// ---------------------------------------------------------------- the stop

/// Why (bus-design "An orderly stop"): the host allows a stop so
/// much time and then ends. A target that never answers would keep the process
/// up for ever.
/// The step is cut off: its event is not handled, and its messages have the
/// same ids the next time.
#[tokio::test(start_paused = true)]
async fn a_stop_ends_in_time_whatever_the_target_does() {
    let world = World::of([noting()]);
    world.desk.answers(&cover("stock", 7), [Does::Hangs]);
    let live = world.started().await;
    world.records("order", 1, 10).await;
    live.handlers.shutdown(HOUR).await;
    assert_eq!(world.stands_at(1), 0);
    assert_eq!(world.recorded("stock", 7), [0; 0]);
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
        + angzarr_ports::Delete
        + angzarr_ports::DeadLetterStore
        + angzarr_ports::buffer::Buffer
        + crate::CommitNotify
        + crate::ListStreams
        + crate::Processed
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
