//! The business process behind an aggregate, as the coordinator sees it: a
//! scripted `CommandHandlerService`, registered with
//! `Registry::command_handler` as a child's would be. It keeps every
//! `HandleCall` and `RecordCall` it is delivered and answers each as
//! its script says: by default as a well-behaved client library would, one
//! event per input, the state returned with it.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use angzarr_embedded::angzarr_router::cpb::{self, CommandHandlerService};
use angzarr_embedded::angzarr_router::cpb::{
    handle_response, Accepted, HandleCall, HandleResponse, RecordCall, RecordResponse,
};
use angzarr_embedded::angzarr_router::error::{Code, CodedError};
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::testing::MemoryStore;
use angzarr_embedded::v1::{
    command_page, event_page, fact_page, CommandDescriptor, ConflictMode, Cover, EventBook,
    EventDescriptor, EventMeta, EventPage, EventRef, FactDescriptor, Produced, Sequence,
};
use angzarr_embedded::{
    Any, Delete as _, EventStore, Input, StreamRef, Timestamp, WireTime, Write,
};

use crate::tests::clock::ManualClock;
use crate::tests::hold::Hold;
use crate::tests::library;
use crate::tests::policy::{bare, locked};
use crate::tests::world::Waits;

/// Another write that lands while a delivery is decided: after the
/// stream was loaded, before the command is written.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Race {
    /// On the delivery's own stream, at its head.
    SameStream,
    /// On the delivery's own stream, at its head, an event of this type
    /// (a bare name).
    SameStreamEvent(String),
    /// On another root of the same aggregate.
    OtherRoot,
    /// This stream is deleted.
    Deletes(Cover),
}

/// `stream` of `store` deleted by somebody else, each other task having a turn
/// meanwhile.
pub(crate) async fn deleted_meanwhile(store: &MemoryStore, stream: &Cover) {
    let at = StreamRef::try_from(stream).expect("a stream");
    let head = store.head(at).await.expect("read").next_sequence;
    let meta = EventMeta::default();
    let deleted = store.delete(at, head, &meta, &[]);
    deleted.await.expect("deleted");
    all_have_a_turn().await;
}

/// What `call` hands, as a book of the one event.
pub(crate) fn handed(call: &cpb::EventCall) -> EventBook {
    EventBook {
        cover: Some(call.cover.clone()),
        pages: vec![call.event.clone()],
    }
}

/// Each task that has something to do has had a turn.
pub(crate) async fn all_have_a_turn() {
    for _ in 0..10 {
        let mut yielded = false;
        std::future::poll_fn(|cx| match std::mem::replace(&mut yielded, true) {
            true => Poll::Ready(()),
            false => {
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        })
        .await;
    }
}

/// How business code turns an input down: a command's typed refusal, an OK
/// answer (decision 14.124), or an error, which a fact's is too.
#[derive(Clone, Debug)]
pub(crate) enum Refusal {
    /// The command's typed refusal object.
    Typed(Any),
    /// A failed call, with this error.
    Error(CodedError),
}

impl From<CodedError> for Refusal {
    fn from(error: CodedError) -> Refusal {
        Refusal::Error(error)
    }
}

/// What business code was handed: a command to handle or a fact to
/// record.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Delivered {
    Handle(HandleCall),
    Record(RecordCall),
}

/// An input as a coordinator elsewhere was handed it, no history with it.
impl From<Input> for Delivered {
    fn from(input: Input) -> Delivered {
        match input {
            Input::Command(book) => Delivered::Handle(HandleCall {
                command: book,
                ..HandleCall::default()
            }),
            Input::Fact(book) => Delivered::Record(RecordCall {
                fact: book,
                ..RecordCall::default()
            }),
        }
    }
}

impl Delivered {
    /// The stream's history handed with it.
    pub(crate) fn history(&self) -> Option<&cpb::History> {
        match self {
            Delivered::Handle(request) => Some(&request.history),
            Delivered::Record(request) => Some(&request.history),
        }
    }

    /// When the coordinator accepted it.
    pub(crate) fn recorded_at(&self) -> Option<Timestamp> {
        match self {
            Delivered::Handle(request) => request.recorded_at.and_then(|at| at.time()),
            Delivered::Record(request) => request.recorded_at.and_then(|at| at.time()),
        }
    }

    /// The input, as the coordinator holds it.
    pub(crate) fn input(&self) -> Option<Input> {
        match self {
            Delivered::Handle(request) => Some(Input::Command(request.command.clone())),
            Delivered::Record(request) => Some(Input::Fact(request.fact.clone())),
        }
    }

    /// The input's payload.
    pub(crate) fn payload(&self) -> Option<Any> {
        self.input()?.payload().cloned()
    }

    /// The input's cover.
    pub(crate) fn cover(&self) -> Option<Cover> {
        self.input()?.cover().cloned()
    }

    /// Whether it is a fact.
    pub(crate) fn is_fact(&self) -> bool {
        matches!(self, Delivered::Record(_))
    }

    /// What produced the input, when a component did: its provenance.
    pub(crate) fn produced(&self) -> Option<Produced> {
        match self.input()? {
            Input::Command(book) => match book.page?.provenance? {
                command_page::Provenance::Produced(produced) => Some(produced),
                command_page::Provenance::Client(_) => None,
            },
            Input::Fact(book) => match book.page?.provenance? {
                fact_page::Provenance::Produced(produced) => Some(produced),
                fact_page::Provenance::External(_) => None,
            },
        }
    }

    /// The event that caused the input, when a component produced it.
    pub(crate) fn causation(&self) -> Option<EventRef> {
        self.produced()?.causation
    }

    /// The command handed, for a command.
    pub(crate) fn command(&self) -> Option<&HandleCall> {
        match self {
            Delivered::Handle(request) => Some(request),
            Delivered::Record(_) => None,
        }
    }
}

/// How one delivery is answered.
#[derive(Clone, Debug, Default)]
pub(crate) struct Answer {
    /// Turned down, so, instead of answered.
    pub(crate) refuse: Option<Refusal>,
    pub(crate) race: Option<Race>,
    /// The program version reported, if not the registered one.
    pub(crate) program_version: Option<String>,
    /// The state type answered, if not the registered one.
    pub(crate) state_type: Option<String>,
    /// The types of the events recorded, if not the one named for the
    /// input.
    pub(crate) events: Option<Vec<String>>,
    /// Never answered: business code is still deciding when its caller
    /// gives the call up.
    pub(crate) stall: bool,
    /// Never answered: business code crashes, its process living on.
    pub(crate) crashes: bool,
    /// A step that business code traces itself.
    pub(crate) traces: bool,
    /// How long business code is at work, on the clock it passes on.
    pub(crate) works: Option<(Arc<Waits>, Duration)>,
}

/// The router's refusal of a command of a type no handler takes:
/// `ANGZARR_REASON_UNKNOWN_COMMAND_TYPE`, INTERNAL, naming `type_url`.
pub(crate) fn unknown_command_type(type_url: &str) -> CodedError {
    CodedError {
        errors: Vec::new(),
        key: "ANGZARR_REASON_UNKNOWN_COMMAND_TYPE".to_string(),
        args: BTreeMap::from([("type_url".to_string(), type_url.to_string())]),
        code: Code::Internal,
    }
}

/// The typed refusal `name` of `package` (`/orders.v1.`), decision 14.124.
pub(crate) fn rejection(package: &str, name: &str) -> Refusal {
    Refusal::Typed(Any {
        type_url: format!("/{package}{name}"),
        value: Default::default(),
    })
}

/// A refusal of every input of a type, or only once the stream holds an
/// event of a type.
#[derive(Clone, Debug)]
pub(crate) struct Rule {
    /// The input's type, by bare name.
    pub(crate) input: String,
    /// The event the stream must hold for the rule to apply.
    pub(crate) once: Option<String>,
    pub(crate) refusal: Refusal,
}

/// The script: an answer for every delivery, and for some by number.
#[derive(Default)]
struct Script {
    every: Answer,
    nth: BTreeMap<usize, Answer>,
}

/// One aggregate's business process.
pub(crate) struct Business {
    /// Its aggregate's type URL package: `/orders.v1.` for `order`.
    package: String,
    /// The version it reports: the one it was built at.
    program_version: Mutex<String>,
    state_type: String,
    /// The stream it lands races on.
    store: MemoryStore,
    /// The fact types it has a handler for.
    facts: Mutex<BTreeSet<String>>,
    script: Mutex<Script>,
    /// The command types sent to it, by bare name: what its descriptor
    /// lists.
    commands: Mutex<BTreeSet<String>>,
    /// Each command's conflict mode its descriptor names, by bare name;
    /// unnamed is STRICT.
    conflicts: Mutex<BTreeMap<String, ConflictMode>>,
    /// Each event type its descriptor declares commuting with others, by
    /// bare names.
    commutes: Mutex<BTreeMap<String, Vec<String>>>,
    /// Typed refusals it answers that no command's descriptor lists, by
    /// bare name.
    undeclared: Mutex<BTreeSet<String>>,
    /// The typed refusals each command's descriptor lists beyond those its
    /// rules and script answer, by bare names.
    refuses: Mutex<BTreeMap<String, BTreeSet<String>>>,
    /// The fact types sent to it, by bare name: what its descriptor lists
    /// beside the facts it has a handler for.
    sent_facts: Mutex<BTreeSet<String>>,
    /// Each input's emits its descriptor lists in place of the events it
    /// answers, by bare names (decision 14.146).
    emits: Mutex<BTreeMap<String, Vec<String>>>,
    /// The inputs, by bare name, whose own `(root)` field says what stream they
    /// are for: the component library holds them to it before they are its own
    /// to decide ([`library::refused`]).
    rooted: Mutex<BTreeSet<String>>,
    seen: Mutex<Vec<Delivered>>,
    /// The deliveries made before the scenario's first when.
    before: Mutex<usize>,
    rules: Mutex<Vec<Rule>>,
    /// The roots whose messages it hangs on, every one where none is named, and
    /// where.
    hangs: Mutex<Option<(Vec<angzarr_embedded::v1::Uuid>, Arc<Hold>)>>,
    /// How long it is about each message, on whose clock.
    takes: Mutex<Option<(Arc<ManualClock>, Duration)>>,
    /// For how many messages that time was begun to count.
    begun: AtomicUsize,
    /// The root whose messages do not reach it, and how that fails.
    away: Mutex<Option<(angzarr_embedded::v1::Uuid, CodedError)>>,
}

impl Business {
    pub(crate) fn new(
        package: &str,
        program_version: &str,
        state_type: &str,
        store: &MemoryStore,
    ) -> Business {
        Business {
            package: package.to_string(),
            program_version: Mutex::new(program_version.to_string()),
            state_type: state_type.to_string(),
            store: store.clone(),
            facts: Mutex::default(),
            script: Mutex::default(),
            commands: Mutex::default(),
            conflicts: Mutex::default(),
            commutes: Mutex::default(),
            undeclared: Mutex::default(),
            refuses: Mutex::default(),
            sent_facts: Mutex::default(),
            emits: Mutex::default(),
            rooted: Mutex::default(),
            seen: Mutex::default(),
            before: Mutex::default(),
            rules: Mutex::default(),
            hangs: Mutex::default(),
            takes: Mutex::default(),
            begun: AtomicUsize::new(0),
            away: Mutex::default(),
        }
    }

    /// Inputs refused as `rule` says.
    pub(crate) fn rule(&self, rule: Rule) {
        locked(&self.rules).push(rule);
    }

    /// No input refused by a rule any more.
    pub(crate) fn no_rules(&self) {
        locked(&self.rules).clear();
    }

    /// The messages of the root that `away` names, if any, do not reach it, and
    /// fail so.
    pub(crate) fn turns_away(&self, away: Option<(angzarr_embedded::v1::Uuid, CodedError)>) {
        *locked(&self.away) = away;
    }

    /// It hangs on every message of `roots`, of any root where none is named,
    /// until a step lets go of what is returned.
    pub(crate) fn hangs_on(&self, roots: Vec<angzarr_embedded::v1::Uuid>) -> Arc<Hold> {
        let hold = Arc::<Hold>::default();
        *locked(&self.hangs) = Some((roots, Arc::clone(&hold)));
        hold
    }

    /// It answers each message once `span` has passed on `clock`.
    pub(crate) fn takes(&self, clock: &Arc<ManualClock>, span: Duration) {
        *locked(&self.takes) = Some((Arc::clone(clock), span));
    }

    /// How many messages it was asked and [takes its time](Business::takes) over,
    /// the time of each counting from what the clock read then, as does the limit
    /// that it is held to.
    pub(crate) fn begun(&self) -> usize {
        self.begun.load(Ordering::SeqCst)
    }

    /// Where it hangs on `delivered`, if it does.
    fn hangs(&self, delivered: &Delivered) -> Option<Arc<Hold>> {
        let hangs = locked(&self.hangs);
        let (roots, hold) = hangs.as_ref()?;
        let to = delivered.cover()?.root?;
        (roots.is_empty() || roots.contains(&to)).then(|| Arc::clone(hold))
    }

    /// How `delivered` fails, its root being away.
    fn turned_away(&self, delivered: &Delivered) -> Option<CodedError> {
        let away = locked(&self.away);
        let (root, error) = away.as_ref()?;
        let to = delivered.cover()?.root;
        (to.as_ref() == Some(root)).then(|| error.clone())
    }

    /// A command of the type `name` (a bare name) sent to it.
    pub(crate) fn sent(&self, name: &str) {
        locked(&self.commands).insert(name.to_string());
    }

    /// A fact of the type `name` (a bare name) sent to it.
    pub(crate) fn sent_fact(&self, name: &str) {
        locked(&self.sent_facts).insert(name.to_string());
    }

    /// An input of the type `name` (a bare name) a policy sends it: a fact
    /// when it has a handler for that fact, else a command.
    pub(crate) fn sent_by_policy(&self, name: &str) {
        if locked(&self.facts).contains(name) {
            self.sent_fact(name);
        } else {
            self.sent(name);
        }
    }

    /// Its input `input`'s descriptor lists `events` as its emits (bare
    /// names), whatever it answers.
    pub(crate) fn declare_emits(&self, input: &str, events: &[&str]) {
        locked(&self.emits).insert(
            input.to_string(),
            events.iter().map(|e| e.to_string()).collect(),
        );
    }

    /// The emits of input `name` (a bare name) as its descriptor lists
    /// them, by full name: those declared for it, else the event it
    /// answers and every event its script answers.
    fn emits_of(&self, name: &str) -> Vec<String> {
        if let Some(listed) = locked(&self.emits).get(name) {
            return listed
                .iter()
                .map(|e| format!("{}{e}", self.package))
                .collect();
        }
        let script = locked(&self.script);
        let mut events: BTreeSet<String> = std::iter::once(&script.every)
            .chain(script.nth.values())
            .filter_map(|answer| answer.events.clone())
            .flatten()
            .collect();
        let bare = name.rsplit('.').next().unwrap_or(name);
        events.insert(recorded(bare).to_string());
        events
            .iter()
            .map(|e| format!("{}{e}", self.package))
            .collect()
    }

    /// The full name of `name` in this aggregate's package, or the full name that
    /// `name` is: a message that aggregates of several packages take.
    fn full_name(&self, name: &str) -> String {
        match name.contains('.') {
            true => name.to_string(),
            false => format!("{}{name}", self.package),
        }
    }

    /// Its facts as its descriptor lists them: each it has a handler for
    /// or is sent, with its emits.
    pub(crate) fn fact_descriptors(&self) -> Vec<FactDescriptor> {
        let mut names = locked(&self.facts).clone();
        names.extend(locked(&self.sent_facts).iter().cloned());
        names
            .into_iter()
            .map(|name| FactDescriptor {
                type_name: self.full_name(&name),
                emits: self.emits_of(&name),
            })
            .collect()
    }

    /// Its command `name`'s descriptor names conflict mode `mode`.
    pub(crate) fn conflict(&self, name: &str, mode: ConflictMode) {
        locked(&self.commands).insert(name.to_string());
        locked(&self.conflicts).insert(name.to_string(), mode);
    }

    /// Its event `event`'s descriptor declares it commutes with `others`
    /// (bare names).
    pub(crate) fn commutes(&self, event: &str, others: &[&str]) {
        locked(&self.commutes).insert(
            event.to_string(),
            others.iter().map(|o| o.to_string()).collect(),
        );
    }

    /// Its input `input` (a bare name) marks the field that names its stream.
    pub(crate) fn marks_root(&self, input: &str) {
        locked(&self.rooted).insert(input.to_string());
    }

    /// How the component library refuses `delivered`, a message to another
    /// stream than its own content names.
    fn not_its_stream(&self, delivered: &Delivered) -> Option<CodedError> {
        let name = delivered.payload().map(|payload| bare(&payload))?;
        let marks = locked(&self.rooted).contains(&name);
        marks.then(|| library::refused(delivered)).flatten()
    }

    /// Its command `command`'s descriptor lists the typed refusal
    /// `refusal` (bare names).
    pub(crate) fn declare_refusal(&self, command: &str, refusal: &str) {
        locked(&self.commands).insert(command.to_string());
        (locked(&self.refuses)
            .entry(command.to_string())
            .or_default())
        .insert(format!("{}{refusal}", self.package));
    }

    /// The typed refusal `name` (a bare name) is answered but listed by no
    /// command's descriptor.
    pub(crate) fn undeclared(&self, name: &str) {
        locked(&self.undeclared).insert(name.to_string());
    }

    /// Its commands as its descriptor lists them: each command sent to it
    /// or a rule speaks of, under the conflict mode named for it, refusing
    /// every typed refusal a rule for it or its script answers but those
    /// left undeclared (decision 14.124).
    pub(crate) fn command_descriptors(&self) -> Vec<CommandDescriptor> {
        let rules = locked(&self.rules).clone();
        let script = locked(&self.script);
        let scripted: Vec<String> = std::iter::once(&script.every)
            .chain(script.nth.values())
            .filter_map(|answer| typed_name(answer.refuse.as_ref()?))
            .collect();
        // Released before each command's emits read the script again.
        drop(script);
        let undeclared: BTreeSet<String> = (locked(&self.undeclared).iter())
            .map(|name| format!("{}{name}", self.package))
            .collect();
        let conflicts = locked(&self.conflicts).clone();
        let listed = locked(&self.refuses).clone();
        let mut names = locked(&self.commands).clone();
        names.extend(rules.iter().map(|rule| rule.input.clone()));
        names
            .into_iter()
            .map(|name| {
                let mut refuses: BTreeSet<String> = scripted.iter().cloned().collect();
                refuses.extend(
                    (rules.iter().filter(|rule| rule.input == name))
                        .filter_map(|rule| typed_name(&rule.refusal)),
                );
                refuses.extend(listed.get(&name).into_iter().flatten().cloned());
                let conflict = conflicts.get(&name).copied().unwrap_or_default();
                CommandDescriptor {
                    type_name: format!("{}{name}", self.package),
                    conflict: conflict.into(),
                    refuses: refuses.difference(&undeclared).cloned().collect(),
                    emits: self.emits_of(&name),
                }
            })
            .collect()
    }

    /// Its events as its descriptor lists them: each declared commuting
    /// with others.
    pub(crate) fn event_descriptors(&self) -> Vec<EventDescriptor> {
        (locked(&self.commutes).iter())
            .map(|(event, others)| EventDescriptor {
                type_name: format!("{}{event}", self.package),
                commutes_with: (others.iter())
                    .map(|other| format!("{}{other}", self.package))
                    .collect(),
            })
            .collect()
    }

    /// How a rule turns down `delivered`'s input of type `name`.
    fn ruled(&self, name: &str, delivered: &Delivered) -> Option<Refusal> {
        let held: Vec<String> = delivered.history().map_or(Vec::new(), |e| {
            e.pages
                .iter()
                .filter_map(angzarr_embedded::angzarr_router::page_event)
                .map(bare)
                .collect()
        });
        locked(&self.rules)
            .iter()
            .find(|r| r.input == name && r.once.as_ref().is_none_or(|e| held.contains(e)))
            .map(|r| r.refusal.clone())
    }

    /// It is built at `version` from now on: what it reports.
    pub(crate) fn built_at(&self, version: &str) {
        *locked(&self.program_version) = version.to_string();
    }

    /// Its handler for the fact `name` (a bare name: `RecordShipmentDispatch`;
    /// the full name of a fact that is not its package's own).
    pub(crate) fn declare_fact(&self, name: &str) {
        locked(&self.facts).insert(name.to_string());
    }

    /// Every delivery answered as `edit` makes `answer`.
    pub(crate) fn every(&self, edit: impl FnOnce(&mut Answer)) {
        edit(&mut locked(&self.script).every);
    }

    /// The `n`th delivery (from 1) answered as `edit` makes it, from the
    /// answer for every delivery.
    pub(crate) fn nth(&self, n: usize, edit: impl FnOnce(&mut Answer)) {
        let mut script = locked(&self.script);
        let mut answer = script
            .nth
            .get(&n)
            .cloned()
            .unwrap_or_else(|| script.every.clone());
        edit(&mut answer);
        script.nth.insert(n, answer);
    }

    /// The scenario's first when begins: what was delivered before it was
    /// the givens'.
    pub(crate) fn begin(&self) {
        *locked(&self.before) = locked(&self.seen).len();
    }

    /// Every delivery since the first when, in order.
    pub(crate) fn delivered(&self) -> Vec<Delivered> {
        let before = *locked(&self.before);
        locked(&self.seen)[before..].to_vec()
    }

    /// The answer for the delivery just kept as the `n`th.
    fn answer(&self, n: usize) -> Answer {
        let script = locked(&self.script);
        script
            .nth
            .get(&n)
            .cloned()
            .unwrap_or_else(|| script.every.clone())
    }

    /// The type URL of `name` in this aggregate's package, or of the full
    /// name `name` is.
    pub(crate) fn type_url(&self, name: &str) -> String {
        format!("/{}", self.full_name(name))
    }

    /// Another write on `stream`'s aggregate while a delivery is decided.
    async fn land(&self, stream: &Cover, race: Race) {
        let event = match &race {
            Race::Deletes(stream) => return deleted_meanwhile(&self.store, stream).await,
            Race::SameStreamEvent(event) => event.clone(),
            Race::SameStream | Race::OtherRoot => "OrderNoteAdded".to_string(),
        };
        let stream = match race {
            Race::SameStream | Race::SameStreamEvent(_) | Race::Deletes(_) => stream.clone(),
            Race::OtherRoot => Cover {
                root: Some(angzarr_embedded::v1::Uuid::from_bytes([0xee; 16])),
                ..stream.clone()
            },
        };
        let at = StreamRef::try_from(&stream).expect("a stream");
        let head = self.store.head(at).await.expect("read").next_sequence;
        let page = EventPage {
            sequence: Some(Sequence::at(head)),
            body: Some(event_page::Body::Event(Any {
                type_url: self.type_url(&event),
                value: Default::default(),
            })),
            meta: None,
            serialization: None,
        };
        self.store
            .write(Write::append(at.aggregate, at, head, &[page]))
            .await
            .expect("another write lands");
    }

    /// What `delivered`'s handler records: the events `answer` names, else
    /// one named for its input, holding what the input holds.
    fn events(&self, delivered: &Delivered, answer: &Answer) -> Result<Vec<Any>, Refusal> {
        let is_fact = delivered.is_fact();
        let input = delivered.payload().unwrap_or_default();
        let name = bare(&input);
        if let Some(refusal) = self
            .ruled(&name, delivered)
            .filter(|r| applies(r, delivered))
        {
            return Err(refusal);
        }
        let full = angzarr_embedded::type_name(&input.type_url);
        let facts = locked(&self.facts).clone();
        let declared = facts.contains(&name) || facts.contains(full);
        if !is_fact && declared {
            // Its handler for the type is a fact handler: the router finds
            // no command handler for it.
            return Err(unknown_command_type(&input.type_url).into());
        }
        // A payload with no type URL is of no type a handler is for.
        let handled = !input.type_url.is_empty() && declared;
        if is_fact && !handled {
            return Err(Refusal::Error(CodedError {
                errors: Vec::new(),
                key: "ANGZARR_REASON_NO_FACT_HANDLER".to_string(),
                args: BTreeMap::from([("type_url".to_string(), input.type_url.clone())]),
                code: Code::Internal,
            }));
        }
        let Some(names) = &answer.events else {
            return Ok(vec![Any {
                type_url: self.type_url(recorded(&name)),
                value: input.value,
            }]);
        };
        Ok(names
            .iter()
            .map(|name| Any {
                type_url: self.type_url(name),
                value: Default::default(),
            })
            .collect())
    }
}

/// The event an input of `name` records: `Record<Event>` records its
/// event, `AddItem` records `ItemAdded`, and a fact the scenarios name in
/// the imperative records the past-tense event they name for it
/// (`RecordPaymentCapture` records `PaymentCaptured`); any other fact
/// records itself.
pub(crate) fn recorded(name: &str) -> &str {
    if name == "RecordPaymentCapture" {
        return "PaymentCaptured";
    }
    if let Some(event) = name.strip_prefix("Record") {
        return event;
    }
    match name {
        "AddItem" => "ItemAdded",
        "CreateOrder" => "OrderCreated",
        "ChangeShippingAddress" => "ShippingAddressChanged",
        other => other,
    }
}

/// Whether `refusal` turns `delivered` down: an error turns down any
/// input, a typed refusal only a command, as a fact is never refused
/// (decision 14.120).
fn applies(refusal: &Refusal, delivered: &Delivered) -> bool {
    matches!(refusal, Refusal::Error(_)) || !delivered.is_fact()
}

/// A typed refusal's full name, for a typed refusal.
fn typed_name(refusal: &Refusal) -> Option<String> {
    match refusal {
        Refusal::Typed(object) => Some(object.type_url.trim_start_matches('/').to_string()),
        Refusal::Error(_) => None,
    }
}

/// What a delivery came to: its events and the state returned with them,
/// at a program version.
struct Decided {
    events: Vec<Any>,
    state: Any,
    program_version: String,
}

/// A [`Business`] as the generated `CommandHandlerService`; its kind is its
/// descriptor's.
#[derive(Clone)]
pub(crate) struct Process {
    pub(crate) business: Arc<Business>,
}

impl Process {
    /// `delivered`, kept and answered as the script says.
    async fn decide(&self, delivered: Delivered) -> Result<Decided, Refusal> {
        let business = &self.business;
        if let Some(refused) = business.not_its_stream(&delivered) {
            return Err(refused.into());
        }
        let n = {
            let mut seen = locked(&business.seen);
            seen.push(delivered.clone());
            seen.len()
        };
        if let Some(away) = business.turned_away(&delivered) {
            return Err(away.into());
        }
        let answer = business.answer(n);
        assert!(!answer.crashes, "business code crashes here");
        if answer.traces {
            tracing::info_span!("price the basket").in_scope(|| ());
        }
        if let Some((clock, span)) = &answer.works {
            clock.passes(*span);
        }
        if answer.stall {
            std::future::pending::<()>().await;
        }
        let takes = locked(&business.takes).clone();
        let slept = async {
            if let Some((clock, span)) = takes {
                let slept = angzarr_embedded::Time::sleep(&*clock, span);
                business.begun.fetch_add(1, Ordering::SeqCst);
                slept.await;
            }
        };
        let hangs = business.hangs(&delivered);
        // Of one that does both, the sleep is on the clock while it hangs.
        tokio::join!(slept, async { hangs.iter().for_each(|hold| hold.block()) });
        let stream = (delivered.history())
            .and_then(|events| events.cover.clone())
            .unwrap_or_default();
        if let Some(race) = answer.race.clone() {
            business.land(&stream, race).await;
        }
        if let Some(refusal) = (answer.refuse.clone()).filter(|r| applies(r, &delivered)) {
            return Err(refusal);
        }
        let events = business.events(&delivered, &answer)?;
        let state = Any {
            type_url: answer
                .state_type
                .clone()
                .unwrap_or_else(|| business.state_type.clone()),
            value: n.to_be_bytes().to_vec().into(),
        };
        Ok(Decided {
            events,
            state,
            program_version: answer
                .program_version
                .unwrap_or_else(|| locked(&business.program_version).clone()),
        })
    }
}

impl CommandHandlerService for Process {
    fn handle<'a>(
        &'a self,
        delivered: &'a HandleCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<HandleResponse, CodedError>> {
        Box::pin(async move {
            // A refusal reports the version its delivery's answer names.
            let program_version = || {
                let n = locked(&self.business.seen).len();
                (self.business.answer(n).program_version)
                    .unwrap_or_else(|| locked(&self.business.program_version).clone())
            };
            match self.decide(Delivered::Handle(delivered.clone())).await {
                Ok(decided) => Ok(HandleResponse {
                    answer: Some(handle_response::Answer::Accepted(Accepted {
                        events: decided.events,
                        state: Some(decided.state),
                    })),
                    program_version: decided.program_version,
                    serialization: None,
                }),
                Err(Refusal::Typed(object)) => Ok(HandleResponse {
                    answer: Some(handle_response::Answer::Refused(object)),
                    program_version: program_version(),
                    serialization: None,
                }),
                Err(Refusal::Error(error)) => Err(error),
            }
        })
    }

    /// A fact is never refused ([`applies`]): it is recorded, or the call
    /// fails.
    fn record<'a>(
        &'a self,
        delivered: &'a RecordCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<RecordResponse, CodedError>> {
        Box::pin(async move {
            match self.decide(Delivered::Record(delivered.clone())).await {
                Ok(decided) => Ok(RecordResponse {
                    accepted: Some(Accepted {
                        events: decided.events,
                        state: Some(decided.state),
                    }),
                    program_version: decided.program_version,
                    serialization: None,
                }),
                Err(Refusal::Typed(object)) => unreachable!("a fact refused with {object:?}"),
                Err(Refusal::Error(error)) => Err(error),
            }
        })
    }
}
