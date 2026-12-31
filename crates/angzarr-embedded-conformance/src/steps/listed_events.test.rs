//! What a handler that names some events is called for (catch_up.feature,
//! C-0994): angzarr-router's own table stands before its author's functions, as
//! it does before those of a generated component.

use std::sync::{Arc, Mutex};

use angzarr_embedded::angzarr_router::cpb;
use angzarr_embedded::angzarr_router::error::{CodedError, PayloadKind};
use angzarr_embedded::angzarr_router::policy::{command, PolicyDispatch};
use angzarr_embedded::angzarr_router::projector::ProjectorDispatch;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::{decode_message, page_event, Deadline};
use angzarr_embedded::v1::component_descriptor::Kind;
use angzarr_embedded::v1::{
    event_page, ComponentDescriptor, Cover, EventBook, EventMeta, EventPage, PolicyDescriptor,
    ProjectorDescriptor, ReactorDescriptor, Sequence,
};
use angzarr_embedded::{type_name, Registry};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::Delivered;
use crate::tests::handler_failure::the_handler;
use crate::tests::policy::{locked, payload};
use crate::tests::projecting::run_inline_of;
use crate::tests::world::{package, root, Coordinator};

/// A handler of each kind, by what the scenario's row calls it.
#[derive(Clone, Copy, PartialEq)]
enum Of {
    Policy,
    Reactor,
    Projector,
}

/// A handler whose author wrote a function for each event that it lists.
pub(crate) struct Listed {
    name: String,
    of: Of,
    sources: Vec<String>,
    /// Each event that it lists, after its aggregate.
    lists: Vec<(&'static str, &'static str)>,
    /// Whether each of its functions takes the event as a message, which its
    /// table then decodes.
    decodes: bool,
    /// The events that its author's functions were called for.
    called: Arc<Mutex<Vec<String>>>,
}

/// What its author's functions of a policy or a reactor answer, each time.
const SENT: &str = "ReserveStock";

impl Listed {
    pub(crate) fn register(&self, registry: &mut Registry) {
        let kind = match self.of {
            Of::Policy => Kind::Policy(PolicyDescriptor {
                input_aggregates: self.sources.clone(),
                sends: self.table().sends().to_vec(),
                shared_facts: Vec::new(),
            }),
            Of::Reactor => Kind::Reactor(ReactorDescriptor {
                input_aggregates: self.sources.clone(),
                sends: self.table().sends().to_vec(),
                ..ReactorDescriptor::default()
            }),
            Of::Projector => Kind::Projector(ProjectorDescriptor {
                input_aggregates: self.sources.clone(),
            }),
        };
        let descriptor = ComponentDescriptor {
            name: self.name.clone(),
            program_version: "conformance".to_string(),
            kind: Some(kind),
        };
        let registered = match self.of {
            Of::Policy => registry.described_policy(descriptor, self.table()),
            Of::Reactor => registry.reactor(descriptor, Acting(self.table())),
            Of::Projector => registry.described_projector(descriptor, self.view()),
        };
        registered.expect("the handler registers");
    }

    /// The table of a policy, or of a reactor's effects.
    fn table(&self) -> PolicyDispatch {
        let empty = PolicyDispatch::new(&self.name).sending([full("inventory", SENT)]);
        self.lists.iter().fold(empty, |table, (aggregate, event)| {
            let (called, event) = (Arc::clone(&self.called), event.to_string());
            let decodes = self.decodes;
            table.on_event(aggregate, &full(aggregate, &event), move |any, _| {
                if decodes {
                    decode_message::<Cover>(PayloadKind::Event, any)?;
                }
                locked(&called).push(event.clone());
                let stock = Some(root("inv-7"));
                Ok(vec![command(stock, payload("inventory", SENT))])
            })
        })
    }

    fn view(&self) -> ProjectorDispatch<()> {
        let empty = ProjectorDispatch::new(&self.name, || ());
        self.lists.iter().fold(empty, |table, (aggregate, event)| {
            let (called, event) = (Arc::clone(&self.called), event.to_string());
            table.on_event(&full(aggregate, &event), move |_, _, _| {
                locked(&called).push(event.clone());
                Ok(())
            })
        })
    }
}

fn full(aggregate: &str, name: &str) -> String {
    format!("{}{name}", package(aggregate))
}

/// A reactor whose verdict on an event that it lists is to act, and on another
/// that there is nothing to do.
struct Acting(PolicyDispatch);

impl Acting {
    fn lists(&self, book: &EventBook) -> bool {
        let types = self.0.event_types();
        let events = book.pages.iter().filter_map(page_event);
        let mut names = events.map(|event| type_name(&event.type_url).to_string());
        names.any(|name| types.contains(&name))
    }
}

impl cpb::ReactorService for Acting {
    fn react<'a>(
        &'a self,
        request: &'a cpb::ReactorTrigger,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactorResponse, CodedError>> {
        let trigger = request.trigger.clone().unwrap_or_default();
        let answered = self.0.react(&cpb::EventCall {
            cover: trigger.cover.unwrap_or_default(),
            event: trigger.pages.into_iter().next().unwrap_or_default(),
            ..Default::default()
        });
        let answered = answered.map(|answered| cpb::ReactorResponse {
            outputs: answered.outputs,
        });
        Box::pin(std::future::ready(answered))
    }

    fn verdict<'a>(
        &'a self,
        request: &'a cpb::VerdictRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::VerdictResponse, CodedError>> {
        use cpb::verdict_request::Cause;
        let Some(Cause::Trigger(trigger)) = &request.cause else {
            panic!("a verdict on an event: {request:?}");
        };
        let verdict = match self.lists(&trigger.trigger.clone().unwrap_or_default()) {
            true => cpb::ReactorVerdict::Deliver,
            false => cpb::ReactorVerdict::Skip,
        };
        Box::pin(std::future::ready(Ok(cpb::VerdictResponse {
            verdict: verdict.into(),
            outputs: Vec::new(),
        })))
    }
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^the projector "(\w+)" of aggregates "([\w-]+)" and "([\w-]+)"$"#,
        |w, c| {
            run_inline_of(w, c.text(0), &[c.text(1), c.text(2)]);
            done()
        },
    ),
    given(
        r#"^the policy "(\w+)" translating from "([\w-]+)" to "([\w-]+)"$"#,
        |w, c| {
            w.policy(c.text(0), c.text(1), c.text(2));
            done()
        },
    ),
    when(
        r#"^an OrderNoted event, which it does not list, and then an OrderPlaced event are recorded for order "([\w-]+)", a ReturnReceived event for returns "([\w-]+)" and a PaymentReceived event for payment "([\w-]+)"$"#,
        |w, c| {
            Box::pin(async move {
                lists_all_but_one(w);
                w.begin();
                for (aggregate, root, event) in [
                    ("order", c.text(0), "OrderNoted"),
                    ("order", c.text(0), "OrderPlaced"),
                    ("returns", c.text(1), "ReturnReceived"),
                    ("payment", c.text(2), "PaymentReceived"),
                ] {
                    let stream = w.cover(aggregate, root);
                    w.record(&stream, event, None).await;
                    assert_eq!(w.answer().delivery(), Some("APPLIED"), "{:?}", w.answer());
                    w.written.push(stream);
                }
            })
        },
    ),
    then(
        r"^its author's functions are called for (.+), and for nothing else$",
        |w, c| {
            let words = c.text(0).split(' ');
            let events: Vec<&str> = words
                .filter(|word| word.starts_with(char::is_uppercase))
                .collect();
            assert_eq!(*locked(&the_listed(w).called), events);
            done()
        },
    ),
    // C-1165
    given(
        r#"^the payload does not decode, in the store's own copy either, on the OrderPlaced event of order "([\w-]+)"$"#,
        |w, c| {
            decodes(w, "OrderPlaced");
            let order = w.cover("order", c.text(0));
            let mut bad = payload("order", "OrderPlaced");
            bad.value = vec![0xff].into();
            let bad = EventPage {
                sequence: Some(Sequence::at(0)),
                body: Some(event_page::Body::Event(bad)),
                meta: Some(EventMeta {
                    correlation_id: order.root.clone(),
                    ..EventMeta::default()
                }),
                serialization: None,
            };
            w.append_pages(&order, &[bad]);
            w.trigger = Some((c.arg(0), "OrderPlaced".to_string()));
            done()
        },
    ),
    then(
        r#"^the policy "\w+"'s business code is asked for the event not once$"#,
        |w, _| {
            assert_eq!(*locked(&the_listed(w).called), Vec::<String>::new());
            done()
        },
    ),
    then(
        r"^nothing is sent or kept for the OrderNoted event$",
        |w, _| {
            let sends = the_listed(w).of != Of::Projector;
            let sent = w.business("inventory").delivered();
            let causes = sent.iter().filter_map(Delivered::causation);
            let causes = causes.map(|cause| (cause.stream, cause.sequence));
            let placed = Sequence::at(1);
            let of_the_placed = (Some(w.order()), Some(placed));
            assert_eq!(
                causes.collect::<Vec<_>>(),
                vec![of_the_placed; usize::from(sends)]
            );
            assert_eq!(w.letters(), []);
            done()
        },
    ),
    then(
        r"^its position is past every event of the aggregates it names$",
        |w, _| {
            let (name, sources) = {
                let listed = the_listed(w);
                (listed.name.clone(), listed.sources.clone())
            };
            for stream in &w.written {
                let end = match sources.contains(&stream.aggregate) {
                    true => w.pages(stream).len() as u64,
                    false => 0,
                };
                assert_eq!(w.position(&name, stream), end, "{stream:?}");
            }
            done()
        },
    ),
];

/// The scenario's policy decodes each `event` of its source, in its own table,
/// before its author's function is called.
fn decodes(w: &mut Coordinator, event: &'static str) {
    let def = w.policies.pop().expect("the policy");
    w.business("inventory").sent(SENT);
    w.apps.listed = Some(Listed {
        name: def.name,
        of: Of::Policy,
        sources: def.inputs,
        lists: vec![("order", event)],
        decodes: true,
        called: Arc::default(),
    });
}

fn the_listed(w: &Coordinator) -> &Listed {
    w.apps.listed.as_ref().expect("a handler that lists events")
}

/// The scenario's handler, as its author wrote it: it lists the events that the
/// scenario names but one, those of its own aggregates or, for a projector, of
/// any.
fn lists_all_but_one(w: &mut Coordinator) {
    let name = the_handler(w);
    let (of, sources) = match w.policies.pop() {
        Some(def) if def.reactor => (Of::Reactor, def.inputs),
        Some(def) => (Of::Policy, def.inputs),
        None => {
            let names = ["order", "returns"].map(str::to_string);
            w.projecting.clear();
            (Of::Projector, names.to_vec())
        }
    };
    let lists = match of {
        Of::Projector => vec![
            ("order", "OrderPlaced"),
            ("returns", "ReturnReceived"),
            ("payment", "PaymentReceived"),
        ],
        _ => vec![("order", "OrderPlaced")],
    };
    w.business("inventory").sent(SENT);
    w.apps.listed = Some(Listed {
        name,
        of,
        sources,
        lists,
        decodes: false,
        called: Arc::default(),
    });
}
