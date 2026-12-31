//! Upcasting, through an aggregate's upcaster sidecar: a scripted
//! `UpcasterService`, registered with `Registry::upcast_sidecar` as a child's
//! sidecar is, mapping old types to current ones (bytes as they are), or
//! unreachable; described with its rules as its coordinator describes it
//! once it is connected (decision 14.155), and the kernel routing by that
//! description.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use angzarr_embedded::angzarr_router::cpb::{
    self, upcast_request, upcast_response, UpcastCall, UpcastRequest, UpcastResponse,
};
use angzarr_embedded::angzarr_router::error::{Code, CodedError};
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::coded_diagnostic::Diagnostic as _;
use angzarr_embedded::testing::Ready as _;
use angzarr_embedded::v1::{
    component_descriptor, AggregateDescriptor, ComponentDescriptor, EventPage, Sequence,
    UpcastRule, UpcasterDescriptor,
};
use angzarr_embedded::{log, Answer, Any, Input, Registry, UpcastError, UpcasterReadiness};

use crate::tests::answer::status;
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::{Delivered, Rule};
use crate::tests::business_process;
use crate::tests::policy::{bare, internal, locked};
use crate::tests::projecting::run_inline;
use crate::tests::world::{package, Coordinator};

/// How a sidecar keys its answer to a stream's pages (decisions 14.96 and
/// 14.97): by each page's sequence, in an order of its own; or with an
/// entry too many.
#[derive(Clone, Debug, Default)]
pub(crate) enum Keying {
    /// Each page by its sequence, in the request's order.
    #[default]
    BySequence,
    /// Each page by its sequence, answered in this order of sequences.
    InOrder(Vec<u64>),
    /// An extra entry for this sequence, which was not asked.
    Extra(u64),
    /// These entries alone, each a sequence and a type, whatever was asked.
    Exactly(Vec<(u64, String)>),
    /// Each page by its sequence, but for this one.
    Without(u64),
}

/// What is wrong with a sidecar's description (C-1114), each a check of
/// decision 14.155's.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Fault {
    EmptyProgramVersion,
    OtherKind,
    NoComponent,
    OtherComponent,
    TakesCurrent,
    Duplicate,
    ProducesNothing,
    ProducesUnknown,
    Cycle,
}

impl Fault {
    /// The fault a scenario's row words.
    fn worded(fault: &str) -> Fault {
        match fault {
            "has an empty program version" => Fault::EmptyProgramVersion,
            "is of another kind than COMPONENT_KIND_UPCASTER" => Fault::OtherKind,
            "is an upcaster naming no component" => Fault::NoComponent,
            "is an upcaster of another component" => Fault::OtherComponent,
            "has a rule taking one of \"order\"'s current types" => Fault::TakesCurrent,
            "has two rules taking one type" => Fault::Duplicate,
            "has a rule producing nothing" => Fault::ProducesNothing,
            "has a rule producing a type \"order\" neither has nor upcasts" => {
                Fault::ProducesUnknown
            }
            "has rules that upcast in a cycle" => Fault::Cycle,
            other => panic!("no fault worded {other:?}"),
        }
    }

    /// `descriptor`, a sound description of `package`'s types, given this
    /// fault.
    fn apply(self, descriptor: &mut ComponentDescriptor, package: &str) {
        let Some(component_descriptor::Kind::Upcaster(upcaster)) = descriptor.kind.as_mut() else {
            return;
        };
        let first = upcaster.rules[0].clone();
        match self {
            Fault::EmptyProgramVersion => descriptor.program_version.clear(),
            Fault::OtherKind => {
                descriptor.kind = Some(component_descriptor::Kind::Aggregate(AggregateDescriptor {
                    aggregate: upcaster.component.clone(),
                    ..AggregateDescriptor::default()
                }))
            }
            Fault::NoComponent => upcaster.component.clear(),
            Fault::OtherComponent => upcaster.component = "invoice".to_string(),
            Fault::TakesCurrent => upcaster.rules.push(UpcastRule {
                from_type: first.to_type.clone(),
                to_type: first.to_type.clone(),
            }),
            Fault::Duplicate => upcaster.rules.push(first),
            Fault::ProducesNothing => upcaster.rules[0].to_type.clear(),
            Fault::ProducesUnknown => upcaster.rules[0].to_type = format!("{package}OrderPlacedV9"),
            Fault::Cycle => {
                let between = format!("{package}OrderPlacedV0");
                upcaster.rules[0].to_type = between.clone();
                upcaster.rules.push(UpcastRule {
                    from_type: between,
                    to_type: first.from_type,
                });
            }
        }
    }
}

/// One aggregate's sidecar: its rules, old type name to current, whether it can be
/// reached, whether its coordinator has connected to it (and so described
/// it), what is wrong with its description, any answer it gives that its
/// rules do not make, how it keys a stream's pages, every request it was
/// sent, those sent while it was not connected, and how many times it was
/// described.
#[derive(Default)]
pub(crate) struct Sidecar {
    pub(crate) rules: BTreeMap<String, String>,
    pub(crate) down: bool,
    pub(crate) disconnected: bool,
    pub(crate) fault: Option<Fault>,
    pub(crate) answers: BTreeMap<String, String>,
    pub(crate) keying: Keying,
    pub(crate) requests: Vec<UpcastCall>,
    pub(crate) undescribed_requests: Vec<UpcastCall>,
    pub(crate) described: usize,
}

/// A [`Sidecar`] as the kernel's `UpcasterService`.
pub(crate) struct Port(pub(crate) Arc<Mutex<Sidecar>>);

impl Sidecar {
    /// The current types its rules end in, by bare name.
    fn ends(&self) -> BTreeSet<String> {
        self.rules.values().cloned().collect()
    }

    /// Its answer to `Describe`, as the upcaster of `aggregate`'s
    /// component: its rules, in `aggregate`'s package; then its fault, if it has one.
    pub(crate) fn descriptor(&self, aggregate: &str) -> ComponentDescriptor {
        let package = package(aggregate);
        let rules = (self.rules.iter())
            .map(|(old, current)| UpcastRule {
                from_type: format!("{package}{old}"),
                to_type: format!("{package}{current}"),
            })
            .collect();
        let mut descriptor = ComponentDescriptor {
            name: aggregate.to_string(),
            program_version: "sidecar-1".to_string(),
            kind: Some(component_descriptor::Kind::Upcaster(UpcasterDescriptor {
                component: aggregate.to_string(),
                rules,
            })),
        };
        if let Some(fault) = self.fault {
            fault.apply(&mut descriptor, &package);
        }
        descriptor
    }

    fn upcast_one(&self, any: &Any) -> Any {
        let name = bare(any);
        match self.answers.get(&name).or_else(|| self.rules.get(&name)) {
            Some(current) => Any {
                type_url: any
                    .type_url
                    .replace(&format!(".{name}"), &format!(".{current}")),
                value: any.value.clone(),
            },
            None => any.clone(),
        }
    }

    /// `payload`, answered under `key`.
    fn answered(&self, key: upcast_response::Key, payload: &Any) -> UpcastResponse {
        UpcastResponse {
            key: Some(key),
            payload: Some(self.upcast_one(payload)),
            serialization: None,
        }
    }

    /// The answers to `call`, keyed as the script says.
    fn answer(&self, call: &UpcastCall) -> Vec<UpcastResponse> {
        if let [UpcastRequest {
            input: Some(upcast_request::Input::LonePayload(payload)),
            ..
        }] = &call.payloads[..]
        {
            let key = upcast_response::Key::NoSequence(cpb::NoSequence {});
            return vec![self.answered(key, payload)];
        }
        let keyed = |sequence: u64, payload: &Any| {
            self.answered(
                upcast_response::Key::Sequence(Sequence::at(sequence)),
                payload,
            )
        };
        let events: Vec<(u64, Any)> = events(call)
            .filter_map(|page| {
                let event = angzarr_embedded::angzarr_router::page_event(page)?;
                Some((page.plain_sequence(), event.clone()))
            })
            .collect();
        let by = |sequence: u64| events.iter().find(|(s, _)| *s == sequence).cloned();
        let mut answer: Vec<UpcastResponse> = match &self.keying {
            Keying::InOrder(order) => (order.iter())
                .filter_map(|s| by(*s))
                .map(|(s, e)| keyed(s, &e))
                .collect(),
            Keying::Exactly(entries) => (entries.iter())
                .map(|(s, name)| (s, name, events[0].1.type_url.rsplit_once('.')))
                .map(|(s, name, url)| UpcastResponse {
                    key: Some(upcast_response::Key::Sequence(Sequence::at(*s))),
                    payload: Some(Any {
                        type_url: format!("{}.{name}", url.expect("a type").0),
                        value: Default::default(),
                    }),
                    serialization: None,
                })
                .collect(),
            Keying::Without(one) => (events.iter())
                .filter(|(s, _)| s != one)
                .map(|(s, e)| keyed(*s, e))
                .collect(),
            _ => events.iter().map(|(s, e)| keyed(*s, e)).collect(),
        };
        if let Keying::Extra(sequence) = &self.keying {
            answer.push(keyed(*sequence, &Any::default()));
        }
        answer
    }
}

/// The events of `call`, in its order.
fn events(call: &UpcastCall) -> impl Iterator<Item = &EventPage> {
    (call.payloads.iter()).filter_map(|sent| match &sent.input {
        Some(upcast_request::Input::Event(page)) => Some(page),
        _ => None,
    })
}

impl angzarr_embedded::angzarr_router::cpb::UpcasterService for Port {
    fn upcast<'a>(
        &'a self,
        call: &'a UpcastCall,
        _deadline: angzarr_embedded::angzarr_router::Deadline,
    ) -> BoxFuture<
        'a,
        Result<Vec<UpcastResponse>, angzarr_embedded::angzarr_router::error::CodedError>,
    > {
        let mut sidecar = locked(&self.0);
        sidecar.requests.push(call.clone());
        if sidecar.disconnected {
            sidecar.undescribed_requests.push(call.clone());
        }
        let answer = match sidecar.down {
            true => Err(CodedError::new(
                angzarr_embedded::angzarr_router::error::Code::Unavailable,
                "sidecar-unreachable",
                [],
            )),
            false => Ok(sidecar.answer(call)),
        };
        Box::pin(std::future::ready(answer))
    }
}

/// The name `aggregate`'s sidecar is registered under.
fn sidecar_name(aggregate: &str) -> String {
    format!("{aggregate}-upcaster")
}

/// `sidecar` registered into `registry` as `aggregate`'s upcaster sidecar,
/// and, connected and reachable, described as its coordinator describes it
/// (decision 14.155): a refused description leaves it unreachable, the
/// refusal logged.
pub(crate) fn register(registry: &mut Registry, aggregate: &str, sidecar: &Arc<Mutex<Sidecar>>) {
    let description = registry
        .upcast_sidecar(
            aggregate,
            &sidecar_name(aggregate),
            Port(Arc::clone(sidecar)),
        )
        .unwrap_or_else(|e| panic!("{aggregate}'s sidecar registers: {e}"));
    let scripted = locked(sidecar);
    if !scripted.disconnected && !scripted.down {
        let _ = description.replace(scripted.descriptor(aggregate));
    }
}

/// The current types `sidecar`'s rules end in, in `aggregate`'s package:
/// types its business process has.
pub(crate) fn locked_ends(sidecar: &Arc<Mutex<Sidecar>>, aggregate: &str) -> BTreeSet<String> {
    let package = package(aggregate);
    let ends = locked(sidecar).ends();
    ends.into_iter()
        .map(|end| format!("{package}{end}"))
        .collect()
}

/// The old types `sidecar`'s rules take, in `aggregate`'s package.
pub(crate) fn locked_olds(sidecar: &Arc<Mutex<Sidecar>>, aggregate: &str) -> BTreeSet<String> {
    let package = package(aggregate);
    let scripted = locked(sidecar);
    (scripted.rules.keys())
        .map(|old| format!("{package}{old}"))
        .collect()
}

/// The input a delivery hands business code, its type and bytes.
fn handed(delivered: &Delivered) -> (String, Vec<u8>, bool) {
    let p = delivered.payload().unwrap_or_default();
    (bare(&p), p.value.to_vec(), delivered.is_fact())
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^an "(\w+)" aggregate whose upcaster (?:sidecar upcasts|turns) (\w+) (?:to|into) (\w+)$"#,
        |w, c| {
            aggregate_upcasting(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r#"^the "(\w+)" upcaster sidecar upcasts (\w+) to (\w+)(, a command of "\w+" that business code does not handle)?$"#,
        |w, c| {
            sidecar_upcasts(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    given(
        r#"^order "([\w-]+)" has a stored (\w+) event at sequence 0$"#,
        |w, c| {
            stored_old_event(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^order "([\w-]+)" also has (?:a )?stored (\w+) events? at sequences? (\d+)(?: and (\d+))?(?:, which no rule (?:upcasts|takes))?$"#,
        |w, c| {
            also_stored(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    given(
        r#"^the sidecar answers the pages of order "([\w-]+)" keyed by sequence, in the order (\d+), (\d+), (\d+)$"#,
        |w, c| {
            keyed_in_order(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    given(
        r#"^the "order" upcaster sidecar answers the pages of order "([\w-]+)" with entries for sequences 0 and (\d+)$"#,
        |w, c| {
            w.sidecar("order").keying = Keying::Extra(c.arg(1));
            done()
        },
    ),
    when(
        r#"^a client sends (the fact )?(\w+) "(\w+)" to order "([\w-]+)"(?: and waits for the answer)?$"#,
        |w, c| {
            Box::pin(async move { client_sends(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3)).await })
        },
    ),
    then(r"^the (?:command|fact) is accepted$", |w, _| {
        match w.children {
            Some(_) => business_process::is_accepted(w),
            None => accepted(w),
        }
        done()
    }),
    then(r#"^nothing is recorded on order "([\w-]+)"$"#, |w, c| {
        nothing_recorded_on(w, c.arg(0));
        done()
    }),
    then(
        r"^business code receives an OrderPlaced event at sequence 0, then OrderNoted events at sequences 1 and 2$",
        |w, _| {
            receives_in_sequence(w);
            done()
        },
    ),
    then(
        r"^each event keeps the sequence and EventMeta it was stored with$",
        |w, _| {
            keeps_meta(w);
            done()
        },
    ),
    given(r#"^the "(\w+)" aggregate is registered$"#, |w, c| {
        aggregate_registered(w, c.arg(0));
        done()
    }),
    given(
        r#"^a coordinator that has not yet connected to the "(\w+)" upcaster sidecar$"#,
        |w, c| {
            not_yet_connected(w, c.arg(0));
            done()
        },
    ),
    given(
        r#"^the coordinator holds the "(\w+)" upcaster sidecar's rules$"#,
        |w, c| Box::pin(async move { holds_rules(w, c.arg(0)).await }),
    ),
    given(
        r#"^the "(\w+)" upcaster sidecar restarts on a build that also upcasts (\w+) to (\w+)$"#,
        |w, c| {
            sidecar_restarts(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r#"^the "(\w+)" upcaster sidecar's description (.+)$"#,
        |w, c| {
            faulty_description(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^the "(\w+)" business binary restarts on a build whose aggregate no longer has (\w+)$"#,
        |w, c| {
            business_restarts(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^the "(\w+)" upcaster sidecar answers the (\w+) of order "[\w-]+" with (?:an? |the )(\w+)(?:, which its rules do not produce from it| unchanged)$"#,
        |w, c| {
            answers_otherwise(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r#"^order "([\w-]+)" holds only events of types no rule takes$"#,
        |w, c| {
            holds_untaken(w, c.arg(0));
            done()
        },
    ),
    when(
        r#"^the coordinator connects to the "(\w+)" upcaster sidecar$"#,
        |w, c| Box::pin(async move { connects(w, c.arg(0)).await }),
    ),
    when(
        r#"^the coordinator's connection to the "(\w+)" upcaster sidecar comes back up$"#,
        |w, c| Box::pin(async move { sidecar_back_up(w, c.arg(0)).await }),
    ),
    when(
        r#"^the coordinator's connection to the "(\w+)" business binary comes back up$"#,
        |w, c| Box::pin(async move { business_back_up(w, c.arg(0)).await }),
    ),
    then(
        r"^the coordinator asks the sidecar to describe (the rules it upcasts by, and to upcast nothing before|its rules again)$",
        |w, c| {
            asked_to_describe(w, c.arg(0));
            nothing_asked_undescribed(w);
            done()
        },
    ),
    then(
        r#"^the coordinator holds the sidecar's rules for the "(\w+)" aggregate$"#,
        |w, c| {
            holds_rules_for(w, c.arg(0));
            done()
        },
    ),
    then(
        r"^the coordinator holds rules for (\w+) and (\w+)$",
        |w, c| {
            holds_rules_for_both(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r"^the sidecar is asked to upcast nothing before that answer$",
        |w, _| {
            nothing_asked_undescribed(w);
            done()
        },
    ),
    then(
        r"^the sidecar's description is refused, for reason (\w+)$",
        |w, c| {
            description_refused(w, c.arg(0));
            done()
        },
    ),
    then(
        r#"^a command to order "([\w-]+)" that was refused before is accepted$"#,
        |w, c| {
            Box::pin(async move {
                assert_eq!(told_to(w, c.text(0)).await, None);
            })
        },
    ),
    then(
        r#"^a command to order "([\w-]+)" waits for a corrected one, answered UNAVAILABLE, and a command to an order with current events only is accepted$"#,
        |w, c| {
            Box::pin(async move {
                assert_eq!(told_to(w, c.text(0)).await, Some(status("UNAVAILABLE")));
                let current = w.cover("order", "order-current");
                w.write(&current, &["OrderPlaced"]);
                assert_eq!(told_to(w, "order-current").await, None);
            })
        },
    ),
    then(
        r#"^an alert is raised that names the sidecar and the "(\w+)" aggregate$"#,
        |w, c| {
            logs_refusal(w, c.arg(0));
            done()
        },
    ),
    then(
        r#"^no command for the "(\w+)" aggregate reaches business code$"#,
        |w, c| Box::pin(async move { no_command_reaches(w, c.arg(0)).await }),
    ),
    then(
        r"^the sidecar is asked to upcast the page at sequence (\d+) only$",
        |w, c| {
            asked_only(w, c.arg(0));
            done()
        },
    ),
    then(
        r"^business code receives an (\w+) event at sequence (\d+), then the (\w+) event at sequence (\d+)$",
        |w, c| {
            receives_then(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    then(r#"^the "(\w+)" upcaster sidecar is not called$"#, |w, c| {
        not_called(w, c.arg(0));
        done()
    }),
    given(
        r#"^the "(\w+)" upcaster turns (\w+) into (\w+), and (\w+) into (\w+)$"#,
        |w, c| {
            sidecar_upcasts(w, c.arg(0), c.arg(1), c.arg(2), String::new());
            sidecar_upcasts(w, c.arg(0), c.arg(3), c.arg(4), String::new());
            done()
        },
    ),
    when(
        r#"^a client sends an? (\w+) (command|fact) for "(\w+)" to order "([\w-]+)"$"#,
        |w, c| {
            Box::pin(async move {
                let fact = c
                    .text(1)
                    .strip_prefix("command")
                    .map_or("the fact ", |_| "");
                client_sends(w, fact.to_string(), c.arg(0), c.arg(2), c.arg(3)).await;
            })
        },
    ),
    // C-1003
    given(
        r#"^the "(\w+)" upcaster takes (\w+)V1 and (\w+)V1$"#,
        |w, c| {
            for current in [c.text(1), c.text(2)] {
                let (name, old) = (c.arg(0), format!("{current}V1"));
                sidecar_upcasts(w, name, old, current.to_string(), String::new());
            }
            done()
        },
    ),
    given(
        r#"^order "([\w-]+)" has a stored (\w+) event at sequence 0, and an? (\w+)(?: event)? at sequence 1$"#,
        |w, c| {
            stored_old_event(w, c.arg(0), c.arg(1));
            also_stored(w, c.arg(0), c.arg(2), 1, String::new());
            done()
        },
    ),
    given(r"^for these two the upcaster gives (.+)$", |w, c| {
        let entries: &[(u64, &str)] = match c.text(0) {
            "an OrderPlaced and a PaymentRequested for sequence 0, and an OrderNoted for 1" => &[
                (0, "OrderPlaced"),
                (0, "PaymentRequested"),
                (1, "OrderNoted"),
            ],
            "one OrderPlaced for both" => &[(0, "OrderPlaced")],
            "an OrderPlaced for sequence 0, and nothing for sequence 1" => &[(0, "OrderPlaced")],
            other => panic!("no such answer: {other}"),
        };
        let entries = entries.iter().map(|(at, name)| (*at, name.to_string()));
        w.sidecar("order").keying = Keying::Exactly(entries.collect());
        done()
    }),
    then(
        r"^the call fails INTERNAL as the upcaster's error, an alert is raised, business logic is not asked, and nothing is recorded$",
        |w, _| {
            let answer = w.answer();
            assert_eq!(answer.status(), Some(status("INTERNAL")), "{answer:?}");
            let theirs = answer.arg("error");
            assert_eq!(theirs, Some("angzarr-embedded-upcast-answer-keys"));
            assert_eq!(w.alerts(), [answer.reason().expect("a reason")]);
            assert_eq!(w.business("order").delivered().len(), 0);
            assert_eq!(w.persisted(&w.order()), []);
            done()
        },
    ),
    // C-0586
    given(
        r#"^a projector "(\w+)" subscribed to "order", whose upcaster runs <upcaster runs>$"#,
        |w, c| {
            w.holds_for("upcaster runs", "in the application's own process");
            run_inline(w, c.text(0), "order");
            done()
        },
    ),
    when(
        r#"^the projector (catches up on|fills a gap in|is rebuilt from) order "([\w-]+)"'s stored history from sequence 0$"#,
        |w, c| {
            Box::pin(async move {
                let order = w.cover("order", c.text(1));
                if c.text(0) == "fills a gap in" {
                    // It is told of the event after the one it never had.
                    w.record(&order, "OrderConfirmed", None).await;
                    return;
                }
                w.begin();
                w.catch_up_all().await;
                if c.text(0) == "is rebuilt from" {
                    // Under a new name, whose position is on no order yet.
                    w.projecting.clear();
                    run_inline(w, "OrderSummary2", "order");
                    w.catch_up_all().await;
                }
            })
        },
    ),
    then(
        r"^the projector receives an (\w+) event at sequence 0$",
        |w, c| {
            let order = w.order();
            let first = w.projecting[0].handed.lock().unwrap().first().cloned();
            assert_eq!(first, Some((order.clone(), c.arg(0))));
            let end = w.pages(&order).len() as u64;
            assert_eq!(w.position(&w.projecting[0].name, &order), end);
            done()
        },
    ),
    then(r"^the projector is never given an (\w+) event$", |w, c| {
        let handed = w.projecting[0].handed.lock().unwrap().clone();
        assert_eq!(handed.len(), w.pages(&w.order()).len(), "each, once");
        assert!(handed.iter().all(|(_, event)| event != c.text(0)));
        done()
    }),
    then(
        r"^the upcaster is given that payload alone, with no page and no sequence, and its answer is marked as having no sequence$",
        |w, _| {
            let sidecar = w.sidecar("order");
            let [call] = &sidecar.requests[..] else {
                panic!("asked once: {:?}", sidecar.requests);
            };
            let [UpcastRequest {
                input: Some(upcast_request::Input::LonePayload(_)),
                ..
            }] = &call.payloads[..]
            else {
                panic!("a payload alone: {call:?}");
            };
            let answer = sidecar.answer(call);
            let [one] = &answer[..] else {
                panic!("one answer: {answer:?}");
            };
            let unsequenced = Some(upcast_response::Key::NoSequence(cpb::NoSequence {}));
            assert_eq!(one.key, unsequenced, "{one:?}");
            done()
        },
    ),
    then(
        r#"^business logic is given an? (\w+) (command|fact) for "(\w+)", and never the old form$"#,
        |w, c| {
            let fact = c.text(1).strip_prefix("command").map_or("fact", |_| "");
            handed_as(w, c.arg(0), fact.to_string(), c.arg(2));
            never_handed(w, format!("{}V1", c.text(0)));
            done()
        },
    ),
];

fn aggregate_upcasting(w: &mut Coordinator, aggregate: String, old: String, current: String) {
    w.aggregate(&aggregate);
    w.sidecar(&aggregate).rules.insert(old, current);
}

pub(crate) fn sidecar_upcasts(
    w: &mut Coordinator,
    name: String,
    old: String,
    current: String,
    unhandled: String,
) {
    let aggregate = w.aggregate_of(&name);
    w.sidecar(&aggregate).rules.insert(old, current.clone());
    if unhandled.is_empty() {
        // Business code handles the current type: its descriptor lists it.
        w.business(&aggregate).sent(&current);
    } else {
        w.business(&aggregate).rule(Rule {
            input: current,
            once: None,
            refusal: internal("ANGZARR_REASON_UNKNOWN_COMMAND_TYPE").into(),
        });
    }
}

fn stored_old_event(w: &mut Coordinator, order: String, event: String) {
    w.speak_of(&order);
    let cover = w.order();
    w.write(&cover, &[&event]);
}

fn also_stored(w: &mut Coordinator, order: String, event: String, first: u64, second: String) {
    let cover = w.cover("order", &order);
    let count = if second.is_empty() { 1 } else { 2 };
    assert_eq!(w.pages(&cover).len() as u64, first, "stored in order");
    w.write(&cover, &vec![event.as_str(); count]);
}

fn keyed_in_order(w: &mut Coordinator, _order: String, a: u64, b: u64, c: u64) {
    w.sidecar("order").keying = Keying::InOrder(vec![a, b, c]);
}

/// A client's input of the type `name` to `cover`, its payload `content`'s
/// bytes.
fn input_of(w: &mut Coordinator, fact: bool, name: &str, content: &str) -> Input {
    let cover = w.order();
    let value = content.as_bytes().to_vec();
    match fact {
        true => {
            let mut book = w.fact(&cover, name, "delivery-1");
            if let Some(payload) = book.page.as_mut().and_then(|p| p.payload.as_mut()) {
                payload.value = value.into();
            }
            book.into()
        }
        false => {
            let mut book = w.command(&cover, name);
            if let Some(payload) = book.page.as_mut().and_then(|p| p.payload.as_mut()) {
                payload.value = value.into();
            }
            book.into()
        }
    }
}

async fn client_sends(
    w: &mut Coordinator,
    fact: String,
    name: String,
    content: String,
    order: String,
) {
    w.speak_of(&order);
    w.begin();
    let fact = !fact.is_empty();
    if fact {
        let current = w
            .sidecar("order")
            .rules
            .get(&name)
            .cloned()
            .unwrap_or(name.clone());
        w.business("order").declare_fact(&current);
    }
    let book = input_of(w, fact, &name, &content);
    w.handle(book).await;
}

fn handed_as(w: &mut Coordinator, name: String, fact: String, content: String) {
    let aggregate = w
        .handled
        .last()
        .and_then(|(b, _)| b.cover().cloned())
        .expect("a stream")
        .aggregate;
    let delivered = w.business(&aggregate).delivered().pop().expect("delivered");
    let (got, bytes, is_fact) = handed(&delivered);
    assert_eq!(got, name);
    assert_eq!(is_fact, !fact.is_empty());
    if !content.is_empty() {
        assert_eq!(bytes, content.as_bytes());
    }
}

/// The bare name of every payload and event any business code was handed:
/// each aggregate's inputs and the history delivered with them, each
/// policy's events, each projector's runs.
fn every_handed_name(w: &Coordinator) -> Vec<String> {
    let mut handed: Vec<String> = Vec::new();
    for aggregate in w.aggregates.values() {
        for delivered in aggregate.business.delivered() {
            handed.extend(delivered.payload().map(|p| bare(&p)));
            let history = delivered.history().map(|h| h.pages.clone());
            handed.extend(page_names(&history.unwrap_or_default()));
        }
    }
    for policy in &w.policies {
        let sources = locked(&policy.script).sources.clone();
        handed.extend(sources.iter().flat_map(|book| page_names(&book.pages)));
    }
    for projected in w.projectors.values() {
        let books = projected.books.lock().unwrap().clone();
        handed.extend(books.iter().flat_map(|book| page_names(&book.pages)));
    }
    handed
}

/// The bare name of each event of `pages`.
fn page_names(pages: &[EventPage]) -> Vec<String> {
    (pages.iter())
        .filter_map(angzarr_embedded::angzarr_router::page_event)
        .map(bare)
        .collect()
}

/// No business code of the scenario, any aggregate's, policy's or projector's,
/// was handed the type, as an input or in a history: something was handed, and
/// none of it is the type.
fn never_handed(w: &mut Coordinator, name: String) {
    let handed = every_handed_name(w);
    assert!(!handed.is_empty(), "business code was handed something");
    assert!(!handed.contains(&name), "handed {handed:?}");
}

fn accepted(w: &mut Coordinator) {
    let (_, result) = w.handled.last().expect("an input was handled");
    assert!(
        matches!(result, Ok(Answer::Accepted(_))),
        "{:?}",
        w.answer()
    );
}

fn nothing_recorded_on(w: &mut Coordinator, order: String) {
    let cover = w.cover("order", &order);
    assert!(w.persisted(&cover).is_empty(), "{:?}", w.persisted(&cover));
}

fn receives_in_sequence(w: &mut Coordinator) {
    let delivered = w.business("order").delivered().pop().expect("delivered");
    let pages = delivered
        .history()
        .map(|e| e.pages.clone())
        .unwrap_or_default();
    let got: Vec<(u64, String)> = pages
        .iter()
        .map(|p| {
            let event = angzarr_embedded::angzarr_router::page_event(p).map(bare);
            (p.plain_sequence(), event.unwrap_or_default())
        })
        .collect();
    assert_eq!(
        got,
        [
            (0, "OrderPlaced".to_string()),
            (1, "OrderNoted".to_string()),
            (2, "OrderNoted".to_string())
        ]
    );
}

fn keeps_meta(w: &mut Coordinator) {
    let delivered = w.business("order").delivered().pop().expect("delivered");
    let pages = delivered
        .history()
        .map(|e| e.pages.clone())
        .unwrap_or_default();
    let stored = w.pages(&w.order());
    for (handed, stored) in pages.iter().zip(&stored) {
        assert_eq!(handed.sequence, stored.sequence);
        assert_eq!(handed.meta, stored.meta);
    }
}

// ---------------------------------------------------------------------
// The sidecar describes its rules; the coordinator routes by them
// (decision 14.155).
// ---------------------------------------------------------------------

/// `aggregate`'s upcaster readiness, as the coordinator holds it now.
fn readiness(w: &Coordinator, aggregate: &str) -> Option<UpcasterReadiness> {
    w.registry().catalog().upcaster_readiness(aggregate)
}

/// The type, by bare name, each of `names` (bare, stored in order at 0, 1,
/// ...) reads as through `aggregate`'s upcaster, as the coordinator holds
/// it now.
fn read_through(
    w: &Coordinator,
    aggregate: &str,
    names: &[&str],
) -> Result<Vec<String>, UpcastError> {
    let package = package(aggregate);
    let pages: Vec<EventPage> = (0..)
        .zip(names)
        .map(|(sequence, name)| EventPage {
            sequence: Some(Sequence::at(sequence)),
            body: Some(angzarr_embedded::v1::event_page::Body::Event(Any {
                type_url: format!("/{package}{name}"),
                value: Default::default(),
            })),
            meta: None,
            serialization: None,
        })
        .collect();
    let registry = w.registry();
    let read = registry.catalog().upcast_pages(aggregate, pages).ready()?;
    Ok((read.iter())
        .filter_map(angzarr_embedded::angzarr_router::page_event)
        .map(bare)
        .collect())
}

/// The coordinator connects to `aggregate`'s sidecar and describes it,
/// whatever it logs recorded.
async fn connect(w: &mut Coordinator, aggregate: &str) {
    {
        let mut sidecar = w.sidecar(aggregate);
        sidecar.disconnected = false;
        sidecar.described += 1;
    }
    let logged = w.logged.clone();
    let registry = logged.during(async { w.registry() }).await;
    drop(registry);
}

fn aggregate_registered(w: &mut Coordinator, aggregate: String) {
    w.aggregate(&aggregate);
}

fn not_yet_connected(w: &mut Coordinator, aggregate: String) {
    w.sidecar(&aggregate).disconnected = true;
}

async fn holds_rules(w: &mut Coordinator, aggregate: String) {
    connect(w, &aggregate).await;
    assert_eq!(readiness(w, &aggregate), Some(UpcasterReadiness::Ready));
}

fn sidecar_restarts(w: &mut Coordinator, aggregate: String, old: String, current: String) {
    let mut sidecar = w.sidecar(&aggregate);
    sidecar.rules.insert(old, current);
    sidecar.disconnected = true;
}

fn faulty_description(w: &mut Coordinator, aggregate: String, fault: String) {
    let fault = Fault::worded(&w.resolve(&fault));
    let mut sidecar = w.sidecar(&aggregate);
    sidecar.fault = Some(fault);
    sidecar.disconnected = true;
}

fn business_restarts(w: &mut Coordinator, aggregate: String, event: String) {
    w.restarting.entry(aggregate).or_default().insert(event);
}

fn answers_otherwise(w: &mut Coordinator, aggregate: String, old: String, answered: String) {
    w.sidecar(&aggregate).answers.insert(old, answered);
}

fn holds_untaken(w: &mut Coordinator, order: String) {
    w.speak_of(&order);
    let cover = w.order();
    w.write(&cover, &["OrderNoted", "OrderNoted"]);
}

async fn connects(w: &mut Coordinator, aggregate: String) {
    connect(w, &aggregate).await;
}

/// The connection back up: a reader that needs the sidecar arrives before
/// its description is answered (and waits), then it is described.
async fn sidecar_back_up(w: &mut Coordinator, aggregate: String) {
    let early = read_through(w, &aggregate, &["OrderPlacedV1", "OrderNotedV1"]);
    assert!(
        matches!(early, Err(UpcastError::Unavailable { .. })),
        "a reader waits for the description: {early:?}"
    );
    connect(w, &aggregate).await;
}

/// The business process described again on the new build, while the
/// sidecar's description is held: its registration replaced, and the
/// sidecar's rules checked against it.
async fn business_back_up(w: &mut Coordinator, aggregate: String) {
    let mut registry = Registry::new();
    let registered = w.register_aggregates(&mut registry);
    if let Some(sidecar) = w.sidecars.get(&aggregate) {
        register(&mut registry, &aggregate, sidecar);
    }
    assert_eq!(
        registry.catalog().upcaster_readiness(&aggregate),
        Some(UpcasterReadiness::Ready),
        "held before the restart"
    );
    let dropped = w.restarting.remove(&aggregate).unwrap_or_default();
    w.without
        .entry(aggregate.clone())
        .or_default()
        .extend(dropped);
    let rebuilt = w.aggregate_descriptor(&aggregate);
    let logged = w.logged.clone();
    let replaced = logged
        .during(async { registered[&aggregate].replace(rebuilt) })
        .await;
    assert_eq!(
        replaced,
        Ok(()),
        "the business process is registered by its new build"
    );
    w.kept_readiness = registry.catalog().upcaster_readiness(&aggregate);
}

fn asked_to_describe(w: &mut Coordinator, again: String) {
    let times = match again.as_str() {
        "its rules again" => 2,
        _ => 1,
    };
    assert_eq!(w.sidecar("order").described, times);
    assert_ne!(
        readiness(w, "order"),
        Some(UpcasterReadiness::Undescribed),
        "its answer is held"
    );
}

fn holds_rules_for(w: &mut Coordinator, aggregate: String) {
    let rules = w.sidecar(&aggregate).rules.clone();
    for (old, current) in rules {
        assert_eq!(read_through(w, &aggregate, &[&old]), Ok(vec![current]));
    }
}

fn holds_rules_for_both(w: &mut Coordinator, first: String, second: String) {
    let rules = w.sidecar("order").rules.clone();
    let read = read_through(w, "order", &[&first, &second]);
    assert_eq!(
        read,
        Ok(vec![rules[&first].clone(), rules[&second].clone()])
    );
}

fn nothing_asked_undescribed(w: &mut Coordinator) {
    let sidecar = w.sidecar("order");
    assert!(
        sidecar.undescribed_requests.is_empty(),
        "{:?}",
        sidecar.undescribed_requests
    );
}

fn description_refused(w: &mut Coordinator, reason: String) {
    let now = w.kept_readiness.clone().or_else(|| readiness(w, "order"));
    let Some(UpcasterReadiness::Refused(refusal)) = now else {
        panic!("refused: {now:?}");
    };
    assert_eq!(refusal.code(), reason);
}

fn logs_refusal(w: &mut Coordinator, aggregate: String) {
    let refused = w.logged.of(log::UPCASTER);
    assert!(
        refused.iter().any(|event| {
            event.field(log::SIDECAR) == Some(sidecar_name(&aggregate).as_str())
                && event.field(log::COMPONENT) == Some(aggregate.as_str())
        }),
        "{refused:?}"
    );
}

/// The status an AddItem command to order `order` is answered with, `None`
/// for one accepted.
async fn told_to(w: &mut Coordinator, order: &str) -> Option<Code> {
    let cover = w.cover("order", order);
    let book = w.command(&cover, "AddItem");
    w.handle(book).await;
    w.answer().status()
}

async fn no_command_reaches(w: &mut Coordinator, aggregate: String) {
    let cover = w.order();
    w.begin();
    let book = w.command(&cover, "AddItem");
    w.handle(book).await;
    let (_, result) = w.handled.last().expect("handled");
    assert!(result.is_err(), "{result:?}");
    assert!(w.business(&aggregate).delivered().is_empty());
}

fn asked_only(w: &mut Coordinator, sequence: u64) {
    let requests = w.sidecar("order").requests.clone();
    let asked: Vec<u64> = (requests.iter())
        .flat_map(events)
        .map(|page| page.plain_sequence())
        .collect();
    assert!(!asked.is_empty(), "{requests:?}");
    assert!(asked.iter().all(|at| *at == sequence), "{asked:?}");
}

fn receives_then(w: &mut Coordinator, first: String, at: u64, second: String, then: u64) {
    let delivered = w.business("order").delivered().pop().expect("delivered");
    let pages = delivered
        .history()
        .map(|e| e.pages.clone())
        .unwrap_or_default();
    let got: Vec<(u64, String)> = (pages.iter())
        .map(|p| {
            let event = angzarr_embedded::angzarr_router::page_event(p).map(bare);
            (p.plain_sequence(), event.unwrap_or_default())
        })
        .collect();
    assert_eq!(got, [(at, first), (then, second)]);
}

fn not_called(w: &mut Coordinator, aggregate: String) {
    let requests = w.sidecar(&aggregate).requests.clone();
    assert!(requests.is_empty(), "{requests:?}");
}
