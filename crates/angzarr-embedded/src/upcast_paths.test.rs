//! Why (decision 14.155, C-1115, C-1116): an upcaster is there for a few old events among
//! very many of today. On each path by which a stored event leaves the kernel, an event
//! that no rule takes never reaches the upcaster, and its payload is the stored bytes: it
//! is not decoded and encoded for an upcaster that would do nothing. What a reader outside
//! the kernel is given is angzarr-embedded-serve's test.

use std::sync::{Arc, Mutex};

use angzarr_bus::Publish;
use angzarr_ports::{BoxFuture, EventStore as _, Hearer, Write};
use angzarr_router::cpb::{self, upcast_request, UpcastCall, UpcastResponse};
use angzarr_router::{error::CodedError, page_event, Deadline};

use crate::event_handler::tests::{account, World, POLICY, PROJECTOR};
use crate::publish::PUBLISHER;
use crate::toys::account::{v0::Credited, Deposited};
use crate::toys::{
    at, generated, nth, policy_descriptor, projector_descriptor, registry, sref, Account,
    BrokerDown,
};
use crate::v1::{
    component_descriptor::Kind, event_page::Body, ComponentDescriptor, Cover, EventBook,
    EventDescriptor, EventPage, Sequence, UpcasterDescriptor,
};
use crate::{pack, Any, Registry, Upcaster};
use prost::Message as _;

/// Payloads or pages, in the order that they came.
struct Seen<T>(Arc<Mutex<Vec<T>>>);

impl<T> Clone for Seen<T> {
    fn clone(&self) -> Self {
        Seen(Arc::clone(&self.0))
    }
}

impl<T> Default for Seen<T> {
    fn default() -> Self {
        Seen(Arc::default())
    }
}

impl<T> Seen<T> {
    fn sees(&self, them: impl IntoIterator<Item = T>) {
        self.0.lock().unwrap().extend(them);
    }

    /// All of it, once.
    fn take(&self) -> Vec<T> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}

/// Where an upcaster runs.
#[derive(Clone, Copy, Debug)]
enum Runs {
    /// The aggregate's.
    InTheProgram,
    /// That of the component so named, a process of its own.
    BesideIt(&'static str),
}
use Runs::{BesideIt, InTheProgram};

const THE_AGGREGATES: [Runs; 2] = [InTheProgram, BesideIt("account")];

/// The rule: a credit of euros is a deposit of cents.
fn rule(seen: Seen<Any>) -> Upcaster {
    let (old, new) = (full_name::<Credited>(), full_name::<Deposited>());
    Upcaster::new("euros", "account").on_event(&old, &new, move |event| {
        seen.sees([event.clone()]);
        Ok(deposited(200))
    })
}

fn full_name<T: prost::Name>() -> String {
    T::full_name()
}

fn deposited(cents: i64) -> Any {
    pack(&Deposited { cents })
}

/// [`rule`] in a process of its own, which keeps every payload of every call.
struct Beside {
    rule: Upcaster,
    seen: Seen<Any>,
}

impl cpb::UpcasterService for Beside {
    fn upcast<'a>(
        &'a self,
        call: &'a UpcastCall,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<Vec<UpcastResponse>, CodedError>> {
        assert!(!call.payloads.is_empty(), "a call for nothing");
        self.seen.sees(
            (call.payloads.iter()).filter_map(|sent| match sent.input.as_ref()? {
                upcast_request::Input::Event(page) => page_event(page).cloned(),
                upcast_request::Input::LonePayload(payload) => Some(payload.clone()),
            }),
        );
        self.rule.upcast(call, deadline)
    }
}

/// `registry`, `upcasts` registered, which keeps in `sent` what it is sent.
fn upcasting(mut registry: Registry, upcasts: Runs, sent: &Seen<Any>) -> Registry {
    let BesideIt(of) = upcasts else {
        registry.upcast_with("account", rule(sent.clone())).unwrap();
        return registry;
    };
    let rule = rule(Seen::default());
    let described = ComponentDescriptor {
        name: of.to_string(),
        rules_version: "v1".to_string(),
        kind: Some(Kind::Upcaster(UpcasterDescriptor {
            component: of.to_string(),
            rules: rule.rules(),
        })),
    };
    let seen = sent.clone();
    let description = registry.upcast_sidecar(of, "euros", Beside { rule, seen });
    description.unwrap().replace(described).unwrap();
    registry
}

/// An event of today, with a field that this build does not know, before the one that it
/// does: whoever decodes it and encodes it again gives other bytes.
fn today(sequence: u64) -> EventPage {
    const FIELD_15: [u8; 2] = [0x78, 0x01];
    let known = deposited(sequence as i64 + 1);
    let again = Deposited::decode(&*[&FIELD_15[..], &known.value].concat()).unwrap();
    assert_eq!(
        again.encode_to_vec(),
        known.value[..],
        "it is lost on the way"
    );
    stored(
        sequence,
        Any {
            value: [&FIELD_15[..], &known.value].concat().into(),
            ..known
        },
    )
}

/// One of long ago.
fn old(sequence: u64) -> EventPage {
    stored(sequence, pack(&Credited { euros: 2 }))
}

fn stored(sequence: u64, event: Any) -> EventPage {
    EventPage {
        sequence: Some(Sequence::at(sequence)),
        body: Some(Body::Event(event)),
        ..EventPage::default()
    }
}

/// Holds for each of `upcasters` in `registry`, for the `path` that answers the pages it
/// gives of those stored: a history of today is given as it is stored and sends its
/// upcaster nothing; of a mixed one the old event alone is sent, and the rest is given as
/// it is stored.
async fn holds_for(
    upcasters: &[Runs],
    registry: impl Fn() -> Registry,
    path: impl AsyncFn(Registry, &[EventPage]) -> Vec<EventPage>,
) {
    for upcasts in upcasters {
        let sent = Seen::default();
        let current = [today(0), today(1)];
        let given = path(upcasting(registry(), *upcasts, &sent), &current).await;
        assert_eq!(given, current, "{upcasts:?}");
        assert_eq!(sent.take(), [], "{upcasts:?}: nothing is old");

        let mixed = [today(0), old(1), today(2)];
        let given = path(upcasting(registry(), *upcasts, &sent), &mixed).await;
        let present = [today(0), stored(1, deposited(200)), today(2)];
        assert_eq!(given, present, "{upcasts:?}");
        let credited = page_event(&mixed[1]).cloned().expect("an event");
        assert_eq!(sent.take(), [credited], "{upcasts:?}: the old one alone");
    }
}

/// `pages` in the account's stream, owed to `hearers`.
async fn save(world: &World, pages: &[EventPage], hearers: &[&str]) {
    let hearers: Vec<Hearer<'_>> = (hearers.iter())
        .map(|name| Hearer {
            name,
            aggregate: "account",
        })
        .collect();
    let stream = account();
    let mut write = Write::append("account", sref(&stream), 0, pages);
    write.events.as_mut().expect("events").hearers = &hearers;
    world.store.write(write).await.expect("written");
}

/// The account, handled by whoever keeps the history that it is handed.
struct History(Seen<EventPage>);

impl cpb::CommandHandlerService for History {
    fn handle<'a>(
        &'a self,
        call: &'a cpb::HandleCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        self.0.sees(call.history.pages.iter().cloned());
        let answer = cpb::handle_response::Answer::Accepted(cpb::Accepted::default());
        let answer = cpb::HandleResponse {
            answer: Some(answer),
            rules_version: "v2".to_string(),
            ..Default::default()
        };
        Box::pin(std::future::ready(Ok(answer)))
    }

    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        unreachable!("no fact is sent")
    }
}

/// [`History`]'s own, whose one event is a deposit.
fn described() -> ComponentDescriptor {
    let mut descriptor = generated::<Account>();
    let Some(Kind::Aggregate(aggregate)) = &mut descriptor.kind else {
        panic!("an aggregate's: {descriptor:?}");
    };
    aggregate.events = vec![EventDescriptor {
        type_name: full_name::<Deposited>(),
        commutes_with: Vec::new(),
    }];
    descriptor
}

/// A projector and a policy of the account that keep the events they are given.
struct Given(Seen<EventPage>);

impl Given {
    fn sees(&self, events: Option<&EventBook>) {
        self.0
            .sees(events.into_iter().flat_map(|book| book.pages.clone()));
    }
}

impl cpb::ProjectorService for Given {
    fn project<'a>(
        &'a self,
        request: &'a cpb::ProjectRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        self.sees(request.events.as_ref());
        Box::pin(std::future::ready(Ok(cpb::ProjectResponse::default())))
    }
}

impl cpb::PolicyService for Given {
    fn react<'a>(
        &'a self,
        request: &'a cpb::ReactRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactResponse, CodedError>> {
        self.sees(request.events.as_ref());
        Box::pin(std::future::ready(Ok(cpb::ReactResponse::default())))
    }

    fn handle_refusal<'a>(
        &'a self,
        _: &'a angzarr_router::pb::RefusedCommand,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>> {
        unreachable!("it sends nothing")
    }
}

/// A broker that keeps what it is sent.
struct Broker(Seen<EventPage>);

impl Publish for Broker {
    type Error = BrokerDown;

    async fn publish<'a>(&'a self, _: &'a Cover, pages: &'a [EventPage]) -> Result<(), BrokerDown> {
        self.0.sees(pages.iter().cloned());
        Ok(())
    }
}

/// The history that a command is decided by.
#[tokio::test(start_paused = true)]
async fn a_commands_history_sends_its_upcaster_the_old_events_alone() {
    let given = Seen::default();
    let registry = || {
        let mut registry = Registry::new();
        let history = History(given.clone());
        let descriptor = described();
        registry
            .command_handler("account", history, descriptor)
            .unwrap();
        registry
    };
    holds_for(&THE_AGGREGATES, registry, async |registry, stored| {
        let world = World::new(registry, |settings| settings);
        save(&world, stored, &[]).await;
        let handled = world.kernel.handle_any(&*world.store, nth(9), at(9)).await;
        handled.expect("handled");
        given.take()
    })
    .await;
}

/// What is published to other programs.
#[tokio::test(start_paused = true)]
async fn a_published_event_goes_to_its_upcaster_only_if_it_is_old() {
    holds_for(&THE_AGGREGATES, registry, async |registry, stored| {
        let sent = Seen::default();
        let broker = Arc::new(Broker(sent.clone()));
        let world = World::new(registry, |settings| settings.publish_to(broker));
        save(&world, stored, &[PUBLISHER]).await;
        world.running().await.quiet().await;
        sent.take()
    })
    .await;
}

/// What a handler is handed: by the upcaster of the aggregate, and by one of its own.
#[tokio::test(start_paused = true)]
async fn a_handler_is_handed_an_event_through_an_upcaster_only_if_it_is_old() {
    for handler in [PROJECTOR, POLICY] {
        let all = [InTheProgram, BesideIt("account"), BesideIt(handler)];
        let given = Seen::default();
        let registry = || {
            let mut registry = registry();
            let its = Given(given.clone());
            let registered = match handler {
                PROJECTOR => {
                    let descriptor = projector_descriptor(PROJECTOR, &["account"]);
                    registry.described_projector(descriptor, its)
                }
                _ => {
                    let descriptor = policy_descriptor::<&str>(POLICY, &["account"], &[]);
                    registry.described_policy(descriptor, its)
                }
            };
            registered.unwrap();
            registry
        };
        holds_for(&all, registry, async |registry, stored| {
            let world = World::new(registry, |settings| settings);
            save(&world, stored, &[handler]).await;
            world.running().await.quiet().await;
            given.take()
        })
        .await;
    }
}
