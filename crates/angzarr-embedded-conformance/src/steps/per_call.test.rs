//! per_call_delivery.feature: what one call hands a handler. The kernel
//! hands every handler one event a call, which is what a handler declaring
//! nothing is owed (decision 14.174).

use std::sync::{Arc, Mutex};

use angzarr_embedded::angzarr_ports::{ChangeCursor, Changes as _};
use angzarr_embedded::angzarr_router::cpb;
use angzarr_embedded::angzarr_router::cpb::ReactorService;
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::v1::{
    component_descriptor, ComponentDescriptor, Cover, EventBook, ReactorDescriptor,
};
use angzarr_embedded::Registry;

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::policy::locked;
use crate::tests::processed::Projected;
use crate::tests::world::{sref, Coordinator};

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^order "([\w-]+)" recorded "(\w+)" at sequence (\d+) and "(\w+)" at sequences (\d+) and (\d+)$"#,
        |w, c| {
            Box::pin(async move {
                let last = [c.arg(4), c.arg(5)];
                recorded(w, c.arg(0), (c.arg(1), c.arg(2)), (c.arg(3), last)).await;
            })
        },
    ),
    given(
        r#"^a (policy|projector|process manager|reactor) "(\w+)" of aggregate "([\w-]+)" that declares nothing of what a call hands it$"#,
        |w, c| {
            declaring_nothing(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    when(
        r#"^the order's events at sequences (\d+) to (\d+) are delivered to "(\w+)"$"#,
        |w, c| Box::pin(async move { delivered(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
    then(
        r#"^"(\w+)" is called three times, each call handed one event, in order$"#,
        |w, c| {
            called_for_each(w, c.arg(0));
            done()
        },
    ),
];

/// The scenario's order, its handler, and what its reactor was handed.
#[derive(Default)]
pub(crate) struct Watching {
    order: Option<Cover>,
    /// The change-feed cursor taken before the order's named events.
    since: Option<ChangeCursor>,
    kind: String,
    reactor: Option<Watcher>,
}

impl Watching {
    /// The scenario's reactor registered into `registry`, if it has one.
    pub(crate) fn register(&self, registry: &mut Registry) {
        let Some(reactor) = &self.reactor else {
            return;
        };
        let descriptor = ComponentDescriptor {
            name: reactor.name.clone(),
            rules_version: "conformance".to_string(),
            kind: Some(component_descriptor::Kind::Reactor(ReactorDescriptor {
                input_aggregates: vec![reactor.source.clone()],
                sends: Vec::new(),
                idempotent: true,
                per_call: 0,
                state: None,
            })),
        };
        let registered = registry.idempotent_reactor(descriptor, reactor.clone());
        registered.unwrap_or_else(|e| panic!("{} registers: {e}", reactor.name));
    }
}

/// A reactor keeping the book of each call, answering nothing.
#[derive(Clone)]
struct Watcher {
    name: String,
    source: String,
    books: Arc<Mutex<Vec<EventBook>>>,
}

impl ReactorService for Watcher {
    fn react<'a>(
        &'a self,
        req: &'a cpb::ReactorTrigger,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactorResponse, CodedError>> {
        Box::pin(async move {
            locked(&self.books).push(req.trigger.clone().unwrap_or_default());
            Ok(cpb::ReactorResponse::default())
        })
    }
}

/// `order` holds `first` at its sequence and `then` at each of the two
/// after it, the feed's cursor taken before the first.
async fn recorded(
    w: &mut Coordinator,
    order: String,
    (first, at): (String, u64),
    (then, last): (String, [u64; 2]),
) {
    assert_eq!(last, [at + 1, at + 2], "one after the other");
    let cover = w.cover("order", &order);
    let before = usize::try_from(at).expect("a sequence");
    w.write(&cover, &vec!["OrderCreated"; before]);
    w.watching.since = Some(w.store.changes_cursor().await.expect("the feed's cursor"));
    w.write(&cover, &[&first, &then, &then]);
    w.watching.order = Some(cover);
}

fn declaring_nothing(w: &mut Coordinator, kind: String, name: String, source: String) {
    match kind.as_str() {
        "policy" => {
            w.policy(&name, &source, "inventory");
        }
        "projector" => {
            let projected = Projected {
                aggregates: vec![source],
                ..Projected::default()
            };
            w.projectors.insert(name, projected);
            w.configured.registered = true;
        }
        "process manager" => {
            let events = [(source.as_str(), "OrderPlaced"), (&source, "OrderAmended")];
            crate::tests::pm_events::define(w, &name, "watching", &events);
        }
        _ => {
            w.watching.reactor = Some(Watcher {
                name,
                source,
                books: Arc::default(),
            });
        }
    }
    w.watching.kind = kind;
}

/// `name`, past the order's events before `from`, handed those from it to
/// `to` by the bus, driven from the cursor taken before them.
async fn delivered(w: &mut Coordinator, from: u64, to: u64, name: String) {
    let cover = w.watching.order.clone().expect("the order");
    assert_eq!(w.pages(&cover).len() as u64, to + 1, "its last event");
    let marked = angzarr_embedded::testing::mark(&w.store, &name, sref(&cover), from);
    marked.await.expect("the position is written");
    w.begin();
    let since = w.watching.since.clone();
    let (registry, store) = (Arc::new(w.registry()), w.store.clone());
    let kernel = w.kernel(&registry);
    let drive = kernel.drive(&store, since.as_ref(), None);
    w.logged.during(drive).await.expect("the drive ends");
}

/// The book of each call `name` was handed.
fn books(w: &Coordinator, name: &str) -> Vec<EventBook> {
    match w.watching.kind.as_str() {
        "policy" => {
            let def = w.policies.iter().find(|def| def.name == name);
            locked(&def.expect("a policy").script).sources.clone()
        }
        "projector" => locked(&w.projectors[name].books).clone(),
        "process manager" => {
            let def = w.managers.iter().find(|def| def.name == name);
            let script = locked(&def.expect("a process manager").script);
            let handed = script.handed.iter();
            handed.filter_map(|handed| handed.events.clone()).collect()
        }
        _ => {
            let reactor = w.watching.reactor.as_ref().expect("a reactor");
            locked(&reactor.books).clone()
        }
    }
}

fn called_for_each(w: &mut Coordinator, name: String) {
    let order = w.watching.order.clone().expect("the order");
    let calls: Vec<Vec<u64>> = (books(w, &name).iter())
        .filter(|book| book.cover.as_ref() == Some(&order))
        .map(|book| {
            book.pages
                .iter()
                .map(|page| page.plain_sequence())
                .collect()
        })
        .collect();
    assert_eq!(calls, [[3], [4], [5]], "one event a call, in order");
}
