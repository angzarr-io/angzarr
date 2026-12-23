//! Upcasting, through an aggregate's upcaster sidecar: a scripted
//! `UpcasterService`, registered with `Registry::upcast_sidecar` as a child's
//! sidecar is, mapping old types to current ones (bytes as they are), or
//! unreachable; described with its rules as its coordinator describes it
//! once it is connected (decision 14.155), and the kernel routing by that
//! description.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use angzarr_embedded::angzarr_router::cpb::{
    self, upcast_request, upcasted, UpcastRequest, UpcastResponse,
};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::coded_diagnostic::Diagnostic as _;
use angzarr_embedded::testing::Ready as _;
use angzarr_embedded::v1::{
    command_page, component_descriptor, AggregateDescriptor, CommandPage, ComponentDescriptor,
    EventBook, EventPage, Sequence, UpcastRule, UpcasterDescriptor,
};
use angzarr_embedded::{log, Answer, Any, Input, Registry, UpcastError, UpcasterReadiness};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::{Delivered, Rule};
use crate::tests::policies::{reaction, reacts, Header};
use crate::tests::policy::{bare, internal, locked, Root};
use crate::tests::processed::{catches_up, Projected};
use crate::tests::world::{package, root as root_of, Coordinator};

/// How a sidecar keys its answer to a stream's pages (decisions 14.96 and
/// 14.97): by each page's sequence, in an order of its own; or with one of
/// the keying bugs C-0821 names.
#[derive(Clone, Debug, Default)]
pub(crate) enum Keying {
    /// Each page by its sequence, in the request's order.
    #[default]
    BySequence,
    /// Each page by its sequence, answered in this order of sequences.
    InOrder(Vec<u64>),
    /// No entry for this sequence.
    Missing(u64),
    /// An extra entry for this sequence, which was not asked.
    Extra(u64),
    /// Two entries for this sequence.
    Twice(u64),
    /// This sequence's entry split into parts 0 and 2 of two, with no
    /// part 1.
    Gapped(u64),
}

/// What is wrong with a sidecar's description (C-1114), each a check of
/// decision 14.155's.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Fault {
    EmptyRulesVersion,
    OtherKind,
    NoAggregate,
    OtherComponent,
    OtherAggregate,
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
            "has an empty rules version" => Fault::EmptyRulesVersion,
            "is of another kind than COMPONENT_KIND_UPCASTER" => Fault::OtherKind,
            "is an upcaster naming no aggregate" => Fault::NoAggregate,
            "is an upcaster of another component" => Fault::OtherComponent,
            "is an upcaster of another aggregate" => Fault::OtherAggregate,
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
            Fault::EmptyRulesVersion => descriptor.rules_version.clear(),
            Fault::OtherKind => {
                descriptor.kind = Some(component_descriptor::Kind::Aggregate(AggregateDescriptor {
                    aggregate: upcaster.aggregate.clone(),
                    ..AggregateDescriptor::default()
                }))
            }
            Fault::NoAggregate => upcaster.aggregate.clear(),
            Fault::OtherComponent => descriptor.name = "invoice".to_string(),
            Fault::OtherAggregate => upcaster.aggregate = "invoice".to_string(),
            Fault::TakesCurrent => upcaster.rules.push(UpcastRule {
                from_type: first.to_types[0].clone(),
                to_types: first.to_types.clone(),
            }),
            Fault::Duplicate => upcaster.rules.push(first),
            Fault::ProducesNothing => upcaster.rules[0].to_types.clear(),
            Fault::ProducesUnknown => {
                upcaster.rules[0].to_types = vec![format!("{package}OrderPlacedV9")]
            }
            Fault::Cycle => {
                let between = format!("{package}OrderPlacedV0");
                upcaster.rules[0].to_types = vec![between.clone()];
                upcaster.rules.push(UpcastRule {
                    from_type: between,
                    to_types: vec![first.from_type],
                });
            }
        }
    }
}

/// One aggregate's sidecar: its rules, old type name to current, its splits,
/// old type name to its parts' (decision 14.123), whether it can be
/// reached, whether its coordinator has connected to it (and so described
/// it), what is wrong with its description, any answer it gives that its
/// rules do not make, how it keys a stream's pages, every request it was
/// sent, those sent while it was not connected, and how many times it was
/// described.
#[derive(Default)]
pub(crate) struct Sidecar {
    pub(crate) rules: BTreeMap<String, String>,
    pub(crate) splits: BTreeMap<String, Vec<String>>,
    pub(crate) down: bool,
    pub(crate) disconnected: bool,
    pub(crate) fault: Option<Fault>,
    pub(crate) answers: BTreeMap<String, String>,
    pub(crate) keying: Keying,
    pub(crate) requests: Vec<UpcastRequest>,
    pub(crate) undescribed_requests: Vec<UpcastRequest>,
    pub(crate) described: usize,
}

/// A [`Sidecar`] as the kernel's `UpcasterService`.
pub(crate) struct Port(pub(crate) Arc<Mutex<Sidecar>>);

impl Sidecar {
    /// The current types its rules end in, by bare name.
    fn ends(&self) -> BTreeSet<String> {
        let mut ends: BTreeSet<String> = self.rules.values().cloned().collect();
        ends.extend(self.splits.values().flatten().cloned());
        ends
    }

    /// Its answer to `Describe`, as the upcaster of `aggregate`'s
    /// component: its rules and splits, in `aggregate`'s package, a split
    /// in place of a rule for the same type; then its fault, if it has one.
    pub(crate) fn descriptor(&self, aggregate: &str) -> ComponentDescriptor {
        let package = package(aggregate);
        let mut by_type: BTreeMap<&String, Vec<String>> = (self.rules.iter())
            .map(|(old, current)| (old, vec![current.clone()]))
            .collect();
        by_type.extend(self.splits.iter().map(|(old, parts)| (old, parts.clone())));
        let rules = (by_type.into_iter())
            .map(|(old, to)| UpcastRule {
                from_type: format!("{package}{old}"),
                to_types: to.iter().map(|t| format!("{package}{t}")).collect(),
            })
            .collect();
        let mut descriptor = ComponentDescriptor {
            name: aggregate.to_string(),
            rules_version: "sidecar-1".to_string(),
            kind: Some(component_descriptor::Kind::Upcaster(UpcasterDescriptor {
                aggregate: aggregate.to_string(),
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

    /// A stored event's answer: its parts when a split applies, (n, 0)
    /// carrying the count, else the event upcast, keyed by its sequence.
    fn answer_event(&self, sequence: u64, any: &Any) -> Vec<cpb::Upcasted> {
        let Some(parts) = self.splits.get(&bare(any)) else {
            return vec![cpb::Upcasted {
                key: Some(upcasted::Key::Sequence(Sequence::at(sequence))),
                payload: Some(self.upcast_one(any)),
            }];
        };
        let count = u32::try_from(parts.len()).ok();
        (0u32..)
            .zip(parts)
            .map(|(sub, part)| cpb::Upcasted {
                key: Some(upcasted::Key::Sequence(Sequence {
                    sequence,
                    sub,
                    sub_count: (sub == 0).then_some(count).flatten(),
                })),
                payload: Some(Any {
                    type_url: any.type_url.replace(&bare(any), part),
                    value: any.value.clone(),
                }),
            })
            .collect()
    }

    /// The answer to `request`, keyed as the script says.
    fn answer(&self, request: &UpcastRequest) -> UpcastResponse {
        let keyed = |sequence: u64, payload: &Any| cpb::Upcasted {
            key: Some(upcasted::Key::Sequence(Sequence::at(sequence))),
            payload: Some(self.upcast_one(payload)),
        };
        let pages = match &request.input {
            None => Vec::new(),
            Some(upcast_request::Input::LonePayload(payload)) => vec![cpb::Upcasted {
                key: Some(upcasted::Key::NoSequence(cpb::NoSequence {})),
                payload: Some(self.upcast_one(payload)),
            }],
            Some(upcast_request::Input::Pages(pages)) => {
                let events: Vec<(u64, Any)> = pages
                    .events
                    .iter()
                    .filter_map(|p| {
                        angzarr_embedded::angzarr_router::page_event(p)
                            .map(|e| (p.plain_sequence(), e.clone()))
                    })
                    .collect();
                let by = |sequence: u64| events.iter().find(|(s, _)| *s == sequence).cloned();
                let mut answer: Vec<cpb::Upcasted> = match &self.keying {
                    Keying::InOrder(order) => order
                        .iter()
                        .filter_map(|s| by(*s))
                        .map(|(s, e)| keyed(s, &e))
                        .collect(),
                    _ => (events.iter())
                        .flat_map(|(s, e)| self.answer_event(*s, e))
                        .collect(),
                };
                match &self.keying {
                    Keying::Missing(sequence) => {
                        let key = Some(upcasted::Key::Sequence(Sequence::at(*sequence)));
                        answer.retain(|u| u.key != key)
                    }
                    Keying::Extra(sequence) => answer.push(keyed(*sequence, &Any::default())),
                    Keying::Twice(sequence) => {
                        if let Some((s, e)) = by(*sequence) {
                            answer.push(keyed(s, &e));
                        }
                    }
                    Keying::Gapped(sequence) => {
                        if let Some((s, e)) = by(*sequence) {
                            let key = Some(upcasted::Key::Sequence(Sequence::at(s)));
                            answer.retain(|u| u.key != key);
                            for (sub, sub_count) in [(0, Some(2)), (2, None)] {
                                answer.push(cpb::Upcasted {
                                    key: Some(upcasted::Key::Sequence(Sequence {
                                        sequence: s,
                                        sub,
                                        sub_count,
                                    })),
                                    payload: Some(self.upcast_one(&e)),
                                });
                            }
                        }
                    }
                    Keying::BySequence | Keying::InOrder(_) => {}
                }
                answer
            }
        };
        UpcastResponse { pages }
    }
}

impl angzarr_embedded::angzarr_router::cpb::UpcasterService for Port {
    fn upcast<'a>(
        &'a self,
        request: &'a UpcastRequest,
        _deadline: angzarr_embedded::angzarr_router::Deadline,
    ) -> BoxFuture<'a, Result<UpcastResponse, angzarr_embedded::angzarr_router::error::CodedError>>
    {
        let mut sidecar = locked(&self.0);
        sidecar.requests.push(request.clone());
        if sidecar.disconnected {
            sidecar.undescribed_requests.push(request.clone());
        }
        let answer = match sidecar.down {
            true => Err(CodedError::new(
                angzarr_embedded::angzarr_router::error::Code::Unavailable,
                "sidecar-unreachable",
                [],
            )),
            false => Ok(sidecar.answer(request)),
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
    (scripted.rules.keys().chain(scripted.splits.keys()))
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
        r#"^an "(\w+)" aggregate whose upcaster sidecar upcasts (\w+) to (\w+)$"#,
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
        r#"^the "(\w+)" upcaster sidecar is configured but unreachable$"#,
        |w, c| {
            sidecar_down(w, c.arg(0));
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
        r#"^the "order" upcaster sidecar answers the pages of order "([\w-]+)" (?:with (no entry for|an entry for|two entries for)|(split into parts 0 and 2 of)) sequence (\d+)$"#,
        |w, c| {
            keyed_badly(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    when(
        r#"^a client sends (the fact )?(\w+) "(\w+)" to order "([\w-]+)"(?: and waits for the answer)?$"#,
        |w, c| {
            Box::pin(async move { client_sends(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3)).await })
        },
    ),
    then(
        r"^business code receives an? (\w+) event at sequence (\d+)$",
        |w, c| {
            receives_event(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^order "([\w-]+)"'s stored event at sequence (\d+) is still an? (\w+)$"#,
        |w, c| {
            still_stored_as(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r#"^business code is handed an? (\w+)( fact)?(?: for "(\w+)")?$"#,
        |w, c| {
            handed_as(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(r"^business code is never handed an? (\w+)$", |w, c| {
        never_handed(w, c.arg(0));
        done()
    }),
    then(r"^the (?:command|fact) is accepted$", |w, _| {
        accepted(w);
        done()
    }),
    then(
        r#"^the client is refused (\w+) with reason (\w+), which is also its status message$"#,
        |w, c| {
            refused_with(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^the refusal's error info carries (\w+) "([^"]+)"$"#,
        |w, c| {
            error_info(w, c.arg(0), c.arg(1));
            done()
        },
    ),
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
    then(
        r"^the sidecar is asked to upcast the command's payload as a lone payload, with no page and no sequence$",
        |w, _| {
            asked_lone_payload(w);
            done()
        },
    ),
    then(r"^it answers one payload keyed no_sequence$", |w, _| {
        answers_no_sequence(w);
        done()
    }),
    then(
        r#"^the "(\w+)" coordinator reports NOT_SERVING$"#,
        |w, c| {
            reports_not_serving(w, c.arg(0));
            done()
        },
    ),
    given(
        r#"^the "(\w+)" upcaster sidecar splits (\w+) into (\w+) and (\w+)$"#,
        |w, c| {
            sidecar_splits(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    given(
        r#"^a projector "(\w+)" that answers success for (\w+) and fails for (\w+)$"#,
        |w, c| {
            projector_failing_on(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    when(
        r#"^the coordinator delivers the stream of order "([\w-]+)" to (?:a projector|"(\w+)")$"#,
        |w, c| Box::pin(async move { delivers_stream(w, c.arg(0), c.arg(1)).await }),
    ),
    then(
        r"^the projector receives (\w+) as part 0 of sequence (\d+), carrying a part count of (\d+), then (\w+) as part 1 of sequence (\d+)$",
        |w, c| {
            receives_parts(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3), c.arg(4));
            done()
        },
    ),
    then(
        r"^both parts are in the same book, consecutive and in part order$",
        |w, _| {
            parts_in_one_book(w);
            done()
        },
    ),
    then(
        r"^each part keeps the EventMeta of the stored event$",
        |w, _| {
            parts_keep_meta(w);
            done()
        },
    ),
    given(
        r#"^a policy "(\w+)" that sends one (\w+) to "([\w-]+)" "([^"]+)" for each of (\w+) and (\w+)$"#,
        |w, c| {
            sends_one_for_each(
                w,
                c.arg(0),
                c.arg(1),
                c.arg(2),
                c.arg(3),
                c.arg(4),
                c.arg(5),
            );
            done()
        },
    ),
    when(
        r#"^the policy reacts to the stream of order "([\w-]+)"$"#,
        |w, c| Box::pin(async move { policy_reacts_to_stream(w, c.arg(0)).await }),
    ),
    then(
        r#"^"([\w-]+)" "([^"]+)" handles two (\w+) commands with different command ids$"#,
        |w, c| {
            handles_two_distinct(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r#"^one names part 0 of sequence (\d+) of order "([\w-]+)" as its causation and the other part 1$"#,
        |w, c| {
            causes_name_parts(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(r"^both parts are delivered again$", |w, _| {
        Box::pin(parts_delivered_again(w))
    }),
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
        r#"^the "(\w+)" coordinator reports itself (not )?ready$"#,
        |w, c| {
            reports_ready(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r"^the coordinator asks the sidecar to describe (the rules it upcasts by|its rules again)$",
        |w, c| {
            asked_to_describe(w, c.arg(0));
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
        r#"^the coordinator logs an error naming the sidecar and the "(\w+)" aggregate$"#,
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
];

fn aggregate_upcasting(w: &mut Coordinator, aggregate: String, old: String, current: String) {
    w.aggregate(&aggregate);
    w.sidecar(&aggregate).rules.insert(old, current);
}

fn sidecar_upcasts(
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

fn sidecar_down(w: &mut Coordinator, aggregate: String) {
    w.sidecar(&aggregate).down = true;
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

fn keyed_badly(w: &mut Coordinator, _order: String, how: String, split: String, sequence: u64) {
    w.sidecar("order").keying = match how.as_str() {
        _ if !split.is_empty() => Keying::Gapped(sequence),
        "no entry for" => Keying::Missing(sequence),
        "an entry for" => Keying::Extra(sequence),
        _ => Keying::Twice(sequence),
    };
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

fn receives_event(w: &mut Coordinator, event: String, sequence: u64) {
    let delivered = w.business("order").delivered().pop().expect("delivered");
    let pages = delivered
        .history()
        .map(|e| e.pages.clone())
        .unwrap_or_default();
    let page = pages
        .iter()
        .find(|p| p.plain_sequence() == sequence)
        .expect("the event");
    assert_eq!(
        angzarr_embedded::angzarr_router::page_event(page).map(bare),
        Some(event)
    );
}

fn still_stored_as(w: &mut Coordinator, order: String, sequence: usize, event: String) {
    let cover = w.cover("order", &order);
    let pages = w.pages(&cover);
    assert_eq!(
        angzarr_embedded::angzarr_router::page_event(&pages[sequence]).map(bare),
        Some(event)
    );
}

fn handed_as(w: &mut Coordinator, name: String, fact: String, content: String) {
    if w.handled.is_empty() {
        if let Some((got, bytes)) = crate::tests::pm_events::last_trigger(w) {
            // A process manager is handed events only (decision 14.136):
            // never a fact, whatever the line names.
            assert_eq!(got, name, "the process manager's trigger");
            assert!(fact.is_empty(), "a process manager is handed no fact");
            if !content.is_empty() {
                assert_eq!(bytes, content.as_bytes(), "the trigger's content");
            }
            return;
        }
    }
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
/// process manager's and policy's events, each projector's runs.
fn every_handed_name(w: &Coordinator) -> Vec<String> {
    let mut handed: Vec<String> = Vec::new();
    for aggregate in w.aggregates.values() {
        for delivered in aggregate.business.delivered() {
            handed.extend(delivered.payload().map(|p| bare(&p)));
            let history = delivered.history().map(|h| h.pages.clone());
            handed.extend(page_names(&history.unwrap_or_default()));
        }
    }
    handed.extend(crate::tests::pm_events::handed_names(w));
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

/// No business code of the scenario, any aggregate's, process manager's,
/// policy's or projector's, was handed the type, as an input or in a
/// history: something was handed, and none of it is the type.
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

fn refused_with(w: &mut Coordinator, status_name: String, reason: String) {
    let answer = w.answer();
    assert_eq!(
        answer.status(),
        Some(crate::tests::answer::status(&status_name)),
        "{answer:?}"
    );
    assert_eq!(answer.reason(), Some(reason.as_str()));
}

fn error_info(w: &mut Coordinator, name: String, value: String) {
    assert_eq!(
        w.answer().arg(&name),
        Some(value.as_str()),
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

fn asked_lone_payload(w: &mut Coordinator) {
    let requests = w.sidecar("order").requests.clone();
    assert!(
        requests
            .iter()
            .any(|r| matches!(r.input, Some(upcast_request::Input::LonePayload(_)))),
        "{requests:?}"
    );
}

fn answers_no_sequence(w: &mut Coordinator) {
    let sidecar = w.sidecar("order");
    let lone = sidecar
        .requests
        .iter()
        .find(|r| matches!(r.input, Some(upcast_request::Input::LonePayload(_))))
        .expect("a lone payload asked");
    let answer = sidecar.answer(lone);
    assert_eq!(answer.pages.len(), 1);
    assert!(matches!(
        answer.pages[0].key,
        Some(upcasted::Key::NoSequence(_))
    ));
}

/// The readiness the kernel holds for the aggregate's upcaster, which its
/// coordinator reports (decision 14.155; upcasting.md section 5): a
/// sidecar configured but unreachable never described its rules, so it is
/// not ready, and the coordinator is not serving what needs it. As "the
/// coordinator reports itself not ready" reads it.
fn reports_not_serving(w: &mut Coordinator, aggregate: String) {
    let now = readiness(w, &aggregate);
    assert!(now.is_some(), "{aggregate} has an upcaster");
    assert_ne!(now, Some(UpcasterReadiness::Ready));
}

fn sidecar_splits(
    w: &mut Coordinator,
    aggregate: String,
    old: String,
    first: String,
    second: String,
) {
    w.sidecar(&aggregate)
        .splits
        .insert(old, vec![first, second]);
}

/// The projector a scenario names, else the one it speaks of as "a
/// projector": over `order`, created when first named.
fn projector_named(w: &mut Coordinator, name: &str) -> String {
    w.projectors
        .entry(name.to_string())
        .or_insert_with(|| Projected {
            aggregates: vec!["order".to_string()],
            ..Projected::default()
        });
    name.to_string()
}

fn projector_failing_on(w: &mut Coordinator, name: String, _succeeds: String, fails: String) {
    projector_named(w, &name);
    if let Some(projected) = w.projectors.get_mut(&name) {
        projected.fails_on = Some(fails);
    }
}

async fn delivers_stream(w: &mut Coordinator, order: String, name: String) {
    w.speak_of(&order);
    let name = match name.is_empty() {
        true => "projector".to_string(),
        false => name,
    };
    projector_named(w, &name);
    catches_up(w, name).await;
}

/// Every book the projector a scenario speaks of was handed.
fn handed_books(w: &Coordinator) -> Vec<EventBook> {
    let projected = w.projectors.values().next().expect("a projector");
    locked(&projected.books).clone()
}

/// The pages of the first book handed: the type and sequence of each.
fn handed_parts(w: &Coordinator) -> Vec<(String, Sequence)> {
    let book = handed_books(w).into_iter().next().expect("a book handed");
    (book.pages.iter())
        .map(|page| {
            let event = angzarr_embedded::angzarr_router::page_event(page).map(bare);
            (event.unwrap_or_default(), page.sequence.unwrap_or_default())
        })
        .collect()
}

fn receives_parts(
    w: &mut Coordinator,
    first: String,
    sequence: u64,
    count: u32,
    second: String,
    again: u64,
) {
    let part = |sub, sub_count| Sequence {
        sequence,
        sub,
        sub_count,
    };
    assert_eq!(sequence, again);
    assert_eq!(
        handed_parts(w),
        [(first, part(0, Some(count))), (second, part(1, None))]
    );
}

fn parts_in_one_book(w: &mut Coordinator) {
    let books = handed_books(w);
    assert_eq!(books.len(), 1, "one book: {books:?}");
    let subs: Vec<u32> = handed_parts(w).iter().map(|(_, at)| at.sub).collect();
    assert_eq!(subs, [0, 1]);
}

fn parts_keep_meta(w: &mut Coordinator) {
    let stored = w.pages(&w.order());
    let book = handed_books(w).remove(0);
    for part in &book.pages {
        let at = stored
            .iter()
            .find(|page| page.plain_sequence() == part.plain_sequence())
            .expect("its stored event");
        assert_eq!(part.meta, at.meta);
    }
}

fn sends_one_for_each(
    w: &mut Coordinator,
    name: String,
    command: String,
    aggregate: String,
    root: String,
    first: String,
    second: String,
) {
    let header = Header {
        name,
        input: "order".to_string(),
        output: aggregate.clone(),
    };
    for on in [first, second] {
        let reaction = reaction(&on, &aggregate, &command, Root::Named(root.clone()));
        reacts(w, &header, reaction);
    }
}

async fn policy_reacts_to_stream(w: &mut Coordinator, order: String) {
    w.speak_of(&order);
    w.begin();
    let caught = w.catch_up_all().await;
    assert!(!caught.is_empty(), "the policy reacts");
}

/// The produced provenance of each `command` `aggregate`'s `root` handled.
fn produced_handled(
    w: &mut Coordinator,
    aggregate: &str,
    root: &str,
    command: &str,
) -> Vec<CommandPage> {
    (w.business(aggregate).delivered().into_iter())
        .filter(|delivered| delivered.payload().is_some_and(|p| bare(&p) == command))
        .filter(|delivered| delivered.cover().and_then(|c| c.root) == Some(root_of(root)))
        .filter_map(|delivered| match delivered.input()? {
            Input::Command(book) => book.page,
            Input::Fact(_) => None,
        })
        .collect()
}

fn handles_two_distinct(w: &mut Coordinator, aggregate: String, root: String, command: String) {
    let pages = produced_handled(w, &aggregate, &root, &command);
    assert_eq!(pages.len(), 2, "{pages:?}");
    assert_ne!(pages[0].command_id, pages[1].command_id);
}

fn causes_name_parts(w: &mut Coordinator, sequence: u64, order: String) {
    let cover = w.cover("order", &order);
    let mut causes: Vec<(u64, u32)> = Vec::new();
    let aggregates: Vec<String> = w.aggregates.keys().cloned().collect();
    for aggregate in aggregates {
        for delivered in w.business(&aggregate).delivered() {
            let Some(Input::Command(book)) = delivered.input() else {
                continue;
            };
            let Some(command_page::Provenance::Produced(produced)) =
                book.page.and_then(|page| page.provenance)
            else {
                continue;
            };
            let trigger = produced.causation.unwrap_or_default();
            if trigger.stream.as_ref() == Some(&cover) {
                let at = trigger.sequence.unwrap_or_default();
                causes.push((at.sequence, at.sub));
            }
        }
    }
    causes.sort_unstable();
    assert_eq!(causes, [(sequence, 0), (sequence, 1)]);
}

/// Again: its stream is parked at the event it failed, whose letter an
/// operator replays.
async fn parts_delivered_again(w: &mut Coordinator) {
    let name = w.projectors.keys().next().cloned().expect("a projector");
    let order = w.cover("order", "order-1");
    crate::tests::handler_failure::replayed(w, &name, &order).await;
    let books = handed_books(w);
    assert_eq!(books.len(), 2, "{books:?}");
    for book in books {
        let subs: Vec<u32> = (book.pages.iter())
            .map(|page| page.sequence.unwrap_or_default().sub)
            .collect();
        assert_eq!(subs, [0, 1]);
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

fn reports_ready(w: &mut Coordinator, aggregate: String, not: String) {
    let now = w
        .kept_readiness
        .clone()
        .or_else(|| readiness(w, &aggregate));
    match not.is_empty() {
        true => assert_eq!(now, Some(UpcasterReadiness::Ready)),
        false => assert_ne!(now, Some(UpcasterReadiness::Ready)),
    }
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
                && event.field(log::AGGREGATE) == Some(aggregate.as_str())
        }),
        "{refused:?}"
    );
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
        .flat_map(|request| match &request.input {
            Some(upcast_request::Input::Pages(pages)) => pages.events.clone(),
            _ => Vec::new(),
        })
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
