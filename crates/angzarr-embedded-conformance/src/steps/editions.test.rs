//! Editions as the kernel meets them (decisions 14.32, 14.106 and 14.107):
//! every stream of an edition is forked explicitly, a fork an
//! `EditionCreated` naming its parent (main or an edition, decision
//! 14.142) in its page's meta-event arm at its fork sequence, and
//! an input (a client's or a policy's) to a stream not forked in its
//! edition is refused `ANGZARR_REASON_EDITION_NOT_FORKED` before business
//! code; a source event's edition is stamped on what a policy sends, and a
//! process manager's events land in its input's edition. angzarr-embedded
//! serves no edition administration RPC (those are the distributed
//! transport's): a scenario's "ForkStream" is the application forking the
//! stream through its store at the fork sequence it states, as
//! `Coordinator::fork_from` writes it, and the request refused is the
//! store's refusal, answered as angzarr-embedded-serve answers a store
//! error ([`fork_answer`]).

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

use angzarr_coordinator::angzarr_coordinator_base::Coded;
use angzarr_embedded::angzarr_ports::{Cause, Editions, StoreError};
use angzarr_embedded::testing::Ready as _;
use angzarr_embedded::v1::angzarr_dead_letter::Payload;
use angzarr_embedded::v1::{
    event_page, meta_event, Cover, EditionEnded, EditionSummary, EventMeta, EventPage, MetaEvent,
};
use angzarr_embedded::Failure;

use crate::tests::answer::{status, Answered};
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::Delivered;
use crate::tests::outcomes::reason_of;
use crate::tests::policies::{last_policy, quoted, reaction, reacts, Address, Header};
use crate::tests::policy::{bare, locked, Arm, Root, Translation};
use crate::tests::world::Coordinator;

/// `cover` in `edition` (`None`: main).
pub(crate) fn in_edition(cover: &Cover, edition: Option<&str>) -> Cover {
    Cover {
        edition: edition.map(str::to_string),
        ..cover.clone()
    }
}

/// An edition as a scenario spells it: `""`, `"angzarr"`, a name, or
/// `unset`.
fn spelled(text: &str) -> Option<String> {
    match text {
        "unset" => None,
        quoted => Some(quoted.trim_matches('"').to_string()),
    }
}

/// The edition of a delivery's input.
fn edition_of(delivered: &Delivered) -> Option<String> {
    delivered.cover().and_then(|c| c.edition)
}

/// Whether `page` is an aggregate event (not a meta-event).
fn is_event(page: &angzarr_embedded::v1::EventPage) -> bool {
    matches!(page.body, Some(event_page::Body::Event(_)))
}

/// The pages `cover` holds of its own in its edition: what it reads, less
/// main's below its fork.
fn own_pages(w: &Coordinator, cover: &Cover) -> Vec<angzarr_embedded::v1::EventPage> {
    let main = in_edition(cover, None);
    let mains = w.pages(&main);
    w.pages(cover)
        .into_iter()
        .filter(|page| !mains.contains(page))
        .collect()
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(r#"^the source event has edition "([\w-]+)"$"#, |w, c| {
        source_edition(w, c.arg(0));
        done()
    }),
    given(r"^the source event has no edition set$", |w, _| {
        source_main(w);
        done()
    }),
    given(
        r#"^the destination "([\w-]+)" stream is forked in edition "([\w-]+)"$"#,
        |w, c| {
            destination_forked(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^the PM's stream is forked in edition "([\w-]+)"$"#,
        |w, c| {
            pm_forked(w, c.arg(0));
            done()
        },
    ),
    given(
        r"^the policy answers a refusal of (\w+) with an? (\w+) fact (\w+) for the trigger's root$",
        |w, c| {
            translates_into(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r"^the (\w+) aggregate refuses (\w+) with a typed refusal$",
        |w, c| {
            aggregate_refuses(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    when(
        r#"^a client sends an AddItem command to "([\w-]+)" with edition (unset|"[^"]*")$"#,
        |w, c| Box::pin(async move { sends_with_edition(w, c.arg(0), c.arg(1)).await }),
    ),
    when(
        r"^an OrderCreated event is dispatched to the policy$",
        |w, _| Box::pin(dispatched_to_policy(w)),
    ),
    then(
        r#"^the delivered (?:command|fact)'s cover has (?:edition "([\w-]+)"|no edition set)$"#,
        |w, c| {
            delivered_cover_edition(w, c.arg(0));
            done()
        },
    ),
    then(
        r#"^the (\w+) event is persisted on the PM's stream in edition "([\w-]+)"$"#,
        |w, c| {
            pm_event_in_edition(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r"^the PM's stream on the main timeline is unchanged$",
        |w, _| {
            pm_main_unchanged(w);
            done()
        },
    ),
    then(
        r#"^the (\w+) fact is delivered to the trigger's stream with edition "([\w-]+)"$"#,
        |w, c| {
            refusal_fact_in_edition(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^an? "([\w-]+)" aggregate "([\w-]+)" with (\d+) events on the main timeline$"#,
        |w, c| {
            with_events_on_main(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r#"^"([\w-]+)" "([\w-]+)" is forked into edition "([\w-]+)"(?: at sequence (\d+))?$"#,
        |w, c| {
            forked_into(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    given(
        r#"^"([\w-]+)" "([\w-]+)" with (\d+) events on the main timeline (?:has no fork in|is not forked in) (?:edition )?"[\w-]+"$"#,
        |w, c| {
            unforked(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r#"^"([\w-]+)" "([\w-]+)" has no fork in edition "([\w-]+)"$"#,
        |w, c| {
            has_no_fork(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r#"^"(\w+)" sends (\w+), a fact "([\w-]+)" declares, to ("[\w-]+" "[^"]+") on (\w+)(?: in place of (\w+))?$"#,
        |w, c| {
            sends_fact_instead(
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
    given(
        r#"^a client's (\w+) command to "([\w-]+)" "([\w-]+)" in edition "([\w-]+)" was refused (\w+)$"#,
        |w, c| {
            Box::pin(async move {
                was_refused(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3), c.arg(4)).await
            })
        },
    ),
    when(
        r#"^ForkStream forks "([\w-]+)" "([\w-]+)" into edition "([\w-]+)"(?: at fork_sequence (\d+))?$"#,
        |w, c| {
            fork_stream(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    when(
        r#"^ForkStream forks "([\w-]+)" "([\w-]+)" from edition "([\w-]+)" into edition "([\w-]+)" at fork_sequence (\d+)$"#,
        |w, c| {
            fork_from_edition(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3), c.arg(4));
            done()
        },
    ),
    given(
        r#"^"([\w-]+)" "([\w-]+)" is not forked into edition "([\w-]+)"$"#,
        |w, c| {
            not_forked_into(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r#"^the request is refused (\w+) with reason (\w+), naming edition "([\w-]+)"$"#,
        |w, c| {
            fork_refused(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r"^the request is refused (ALREADY_EXISTS|ABORTED)$",
        |w, c| {
            fork_refused_with(w, c.arg(0));
            done()
        },
    ),
    then(
        r#"^"([\w-]+)" "([\w-]+)" in edition "([\w-]+)" holds an EditionCreated event at sequence (\d+)$"#,
        |w, c| {
            fork_at(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    then(
        r#"^"([\w-]+)" "([\w-]+)" loaded in edition "([\w-]+)" is main's events 0 to (\d+), then the fork event at (\d+)$"#,
        |w, c| {
            loaded_to_fork(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3), c.arg(4));
            done()
        },
    ),
    then(
        r#"^no EditionCreated event of edition "([\w-]+)" exists anywhere$"#,
        |w, c| {
            no_fork_of_edition(w, c.arg(0));
            done()
        },
    ),
    then(
        r"^the loaded history is main's events 0 to (\d+), edition \x22([\w-]+)\x22's fork event at (\d+) and its event at (\d+), then edition \x22[\w-]+\x22's fork event at (\d+) and its own event at (\d+)$",
        |w, c| {
            loaded_through_ancestors(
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
    then(
        r#"^the fork event at (\d+) names its parent, edition "([\w-]+)"$"#,
        |w, c| {
            fork_names_parent(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^ForkStream has forked "([\w-]+)" "([^"]+)" into edition "([\w-]+)"$"#,
        |w, c| {
            fork_stream_given(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    when(
        r"^the client resends the SeatPlayer command with the same command_id$",
        |w, _| Box::pin(resends(w)),
    ),
    then(
        r#"^the (\w+) command is handled in edition "([\w-]+)", its events at sequence (\d+) and after$"#,
        |w, c| {
            handled_in_edition(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r#"^the main timeline of "([\w-]+)" "([\w-]+)" is unchanged$"#,
        |w, c| {
            main_unchanged(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    when(
        r#"^"([\w-]+)" "([\w-]+)" records (\w+) in edition "([\w-]+)"$"#,
        |w, c| {
            Box::pin(
                async move { records_in_edition(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3)).await },
            )
        },
    ),
    then(
        r#"^the (\w+) command is refused at "([\w-]+)" "([\w-]+)" before business code, with reason (\w+), stream "[\w-]+" "[\w-]+" and edition "([\w-]+)"$"#,
        |w, c| {
            reaction_refused(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3), c.arg(4));
            done()
        },
    ),
    then(r"^the policy's ReactToRefusal is never called$", |w, _| {
        translate_never_called(w);
        done()
    }),
    then(r"^the router is never called$", |w, _| {
        router_never_called(w);
        done()
    }),
    then(
        r#"^"([\w-]+)" "([\w-]+)" holds no event in edition "([\w-]+)"$"#,
        |w, c| {
            holds_no_event_in(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r#"^"([\w-]+)" "([^"]+)" in edition "([\w-]+)" (?:still )?holds exactly one EditionCreated event(?:, the one ForkStream wrote)?$"#,
        |w, c| {
            one_fork(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    when(
        r#"^a client sends a (command|fact) to "([\w-]+)" "([\w-]+)" in edition "([\w-]+)"(?:, which has no fork there)?$"#,
        |w, c| {
            Box::pin(
                async move { sends_in_edition(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3)).await },
            )
        },
    ),
    when(
        r#"^a command is sent to "([\w-]+)" "([\w-]+)" in edition "([\w-]+)"$"#,
        |w, c| {
            Box::pin(async move { command_sent_in_edition(w, c.arg(0), c.arg(1), c.arg(2)).await })
        },
    ),
    then(
        r#"^(?:it|the command) is (?:refused|answered) (?:(\w+) |before business code )with reason (\w+)(?:, naming the stream and the edition|, stream "([\w-]+)" "([\w-]+)" and edition "([\w-]+)")$"#,
        |w, c| {
            refused_not_forked(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3), c.arg(4));
            done()
        },
    ),
    then(
        r#"^nothing is written(?: in edition "([\w-]+)")?$"#,
        |w, c| {
            nothing_written(w, c.arg(0));
            done()
        },
    ),
    given(
        r#"^no fork event of edition "([\w-]+)" exists anywhere$"#,
        |w, c| {
            no_fork_anywhere(w, c.arg(0));
            done()
        },
    ),
    given(
        r#"^a (?:policy "\w+"|projector) with a handler for every "([\w-]+)" event$"#,
        |w, c| {
            handler_for_every(w, c.arg(0));
            done()
        },
    ),
    when(
        r#"^"([\w-]+)" "([\w-]+)" is loaded in edition "([\w-]+)" for a command$"#,
        |w, c| Box::pin(async move { loaded_for_command(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
    then(
        r"^the EditionCreated is handed to no policy, process manager, aggregate or projector$",
        |w, _| {
            no_handler_given_fork(w);
            done()
        },
    ),
    then(
        r"^business code is handed only pages of the event arm$",
        |w, _| {
            only_event_pages(w);
            done()
        },
    ),
    then(r"^the router is never given it$", |w, _| {
        router_never_given(w);
        done()
    }),
    when(
        r#"^a client sends a command whose payload is an io\.angzarr\.v1\.EditionCreated to "([\w-]+)" "([\w-]+)"$"#,
        |w, c| Box::pin(async move { sends_edition_created(w, c.arg(0), c.arg(1)).await }),
    ),
    then(r"^no EditionCreated event is written anywhere$", |w, _| {
        no_fork_written(w);
        done()
    }),
    then(
        r#"^the client is refused (\w+) with reason (\w+), type_url "([^"]+)"$"#,
        |w, c| {
            refused_type_url(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r#"^"([\w-]+)" "([\w-]+)" (?:on the main timeline|in edition "([\w-]+)") gains (\d+) (?:more events|events?(?: of its own)?)$"#,
        |w, c| {
            gains(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    when(
        r#"^"([\w-]+)" "([\w-]+)" in edition "([\w-]+)" gains (\d+) events? of its own$"#,
        |w, c| {
            gains_now(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    when(
        r#"^"([\w-]+)" "([\w-]+)" is loaded in edition "([\w-]+)"$"#,
        |w, c| {
            loaded_in(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r"^the loaded history is main's events 0 to (\d+), then the fork event at (\d+), then the edition's own event at (\d+)$",
        |w, c| {
            loaded_history(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r"^none of main's events at or after sequence (\d+) are in it$",
        |w, c| {
            none_of_mains_after(w, c.arg(0));
            done()
        },
    ),
    given(
        r#"^("[\w-]+" "[\w-]+" and "[\w-]+" "[\w-]+") are forked into edition "([\w-]+)"$"#,
        |w, c| {
            both_forked(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^"([\w-]+)" "([\w-]+)" (?:is also|was) forked into edition "([\w-]+)"(?: with ForkStream, and no policy flow leads to it from "[\w-]+")?$"#,
        |w, c| {
            forked_apart(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r#"^the edition store (fails the first|keeps failing every) append to "([\w-]+)" "([\w-]+)" in edition "([\w-]+)"(?:, then takes it)?$"#,
        |w, c| {
            fails_appends(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    then(r"^EndEdition answers (\w+) with reason (\w+)$", |w, c| {
        end_answers(w, c.arg(0), c.arg(1));
        done()
    }),
    then(
        r#"^"([\w-]+)" "([\w-]+)" in edition "([\w-]+)" holds (one|none)(?: EditionEnded)?$"#,
        |w, c| {
            holds_ended(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    given(
        r#"^"([\w-]+)" "([\w-]+)" is forked into edition "([\w-]+)" and its EditionEnded is written$"#,
        |w, c| Box::pin(async move { forked_and_ended(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
    given(
        r#"^(.+) in edition "([\w-]+)" already holds? their EditionEnded$"#,
        |w, c| {
            already_ended(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    when(r#"^EndEdition ends "([\w-]+)"$"#, |w, c| {
        Box::pin(async move { end_edition(w, c.arg(0)).await })
    }),
    when(r"^EndEdition is requested with an empty name$", |w, _| {
        Box::pin(end_unnamed(w))
    }),
    then(
        r#"^it finds ("[\w-]+" "[\w-]+" and "[\w-]+" "[\w-]+") by their EditionCreated events in edition "([\w-]+)"$"#,
        |w, c| {
            finds_both(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^each stream in edition "([\w-]+)" gains one page whose meta_event arm holds an EditionEnded in its ended arm$"#,
        |w, c| {
            each_gains_ended(w, c.arg(0));
            done()
        },
    ),
    then(r"^no row of either stream is removed$", |w, _| {
        no_row_removed(w);
        done()
    }),
    then(r"^no policy is called for the ending$", |w, _| {
        no_policy_called(w);
        done()
    }),
    then(
        r"^the request is refused (NOT_FOUND|INVALID_ARGUMENT)(?: because main is unnamed and cannot be ended)?$",
        |w, c| {
            request_refused(w, c.arg(0));
            done()
        },
    ),
    then(
        r#"^(?:both streams|each of the two streams) in edition "([\w-]+)" holds? (?:one|exactly one) EditionEnded$"#,
        |w, c| {
            both_hold_one(w, c.arg(0));
            done()
        },
    ),
    then(r"^EndEdition answers OK$", |w, _| {
        end_answers_ok(w);
        done()
    }),
    then(
        r#"^"([\w-]+)" "([\w-]+)" in edition "([\w-]+)" gains nothing$"#,
        |w, c| {
            gains_nothing(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r"^it is dead-lettered as rejected_command with that reason, and an alert is raised$",
        |w, _| {
            command_dead_lettered(w);
            done()
        },
    ),
    when(
        r#"^(a client's command|a client's fact|a policy's command) arrives at "([\w-]+)" "([\w-]+)" in edition "([\w-]+)"$"#,
        |w, c| {
            Box::pin(async move { input_arrives(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3)).await })
        },
    ),
    then(r"^the client is answered it$", |w, _| {
        client_answered_it(w);
        done()
    }),
    then(
        r"^business code is not invoked and nothing is written$",
        |w, _| {
            not_invoked_nothing_written(w);
            done()
        },
    ),
    given(
        r#"^"([\w-]+)" "([\w-]+)"'s EditionEnded is written$"#,
        |w, c| {
            its_edition_ended(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^"(\w+)"'s position on "([\w-]+)" "([\w-]+)" in edition "([\w-]+)" does not pass (\w+)$"#,
        |w, c| {
            position_held(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3), c.arg(4));
            done()
        },
    ),
    then(r#"^"(\w+)"'s position moves past (\w+)$"#, |w, c| {
        position_past(w, c.arg(0), c.arg(1));
        done()
    }),
];

fn source_edition(w: &mut Coordinator, edition: String) {
    w.edition = Some(edition);
}

fn source_main(w: &mut Coordinator) {
    w.edition = None;
}

fn destination_forked(w: &mut Coordinator, aggregate: String, edition: String) {
    let reached: Vec<Cover> = w
        .policies
        .iter()
        .flat_map(|p| locked(&p.script).reactions.clone())
        .filter(|r| r.aggregate == aggregate)
        .filter_map(|r| match &r.root {
            Root::Named(name) => Some(w.cover(&aggregate, name)),
            _ => None,
        })
        .collect();
    for cover in reached {
        w.fork(&in_edition(&cover, Some(&edition)));
    }
}

fn pm_forked(w: &mut Coordinator, edition: String) {
    let main = w.cover("fulfillment", "0192a6b0-0000-7000-8000-0000000000f1");
    w.fork(&in_edition(&main, Some(&edition)));
}

fn translates_into(w: &mut Coordinator, command: String, aggregate: String, fact: String) {
    let header = last_policy(w);
    // A compensation is an output its sends lists (decision 14.140).
    crate::tests::policies::also_sends(w, &header.name, &aggregate, &fact);
    let script = w.policy(&header.name, &header.input, &header.output);
    let mut script = locked(&script);
    if !script.reactions.iter().any(|r| r.command == command) {
        script.reactions.push(reaction(
            "OrderCreated",
            &header.output,
            &command,
            Root::Named("inv-1".to_string()),
        ));
    }
    script.translation = Some(Translation::Fact(fact));
}

fn aggregate_refuses(w: &mut Coordinator, aggregate: String, command: String) {
    let package = crate::tests::world::package(&aggregate);
    w.business(&aggregate).rule(crate::tests::business::Rule {
        input: command,
        once: None,
        refusal: crate::tests::business::rejection(&package, "OutOfStock"),
    });
}

async fn sends_with_edition(w: &mut Coordinator, name: String, edition: String) {
    w.begin();
    let cover = in_edition(&w.cover("order", &name), spelled(&edition).as_deref());
    let book = w.command(&cover, "AddItem");
    w.handle(book).await;
}

async fn dispatched_to_policy(w: &mut Coordinator) {
    let header = last_policy(w);
    if locked(&w.policies.last().expect("a policy").script)
        .reactions
        .is_empty()
    {
        let reaction = reaction(
            "OrderCreated",
            &header.output,
            "ReserveStock",
            Root::Named("inv-1".to_string()),
        );
        reacts(w, &header, reaction);
    }
    w.begin();
    let main = w.cover("order", "order-1");
    let edition = w.edition.clone();
    if edition.is_some() {
        w.fork(&in_edition(&main, edition.as_deref()));
    }
    let cover = in_edition(&main, edition.as_deref());
    w.record(&cover, "OrderCreated", None).await;
}

fn delivered_cover_edition(w: &mut Coordinator, edition: String) {
    let output = w.policies.last().expect("a policy").output.clone();
    let delivered = w
        .business(&output)
        .delivered()
        .pop()
        .expect("the output delivered");
    let expected = (!edition.is_empty()).then_some(edition);
    assert_eq!(edition_of(&delivered), expected);
}

fn pm_event_in_edition(w: &mut Coordinator, event: String, edition: String) {
    let main = w.cover("fulfillment", "0192a6b0-0000-7000-8000-0000000000f1");
    let forked = in_edition(&main, Some(&edition));
    let own: Vec<String> = own_pages(w, &forked)
        .iter()
        .filter_map(angzarr_embedded::angzarr_router::page_event)
        .map(bare)
        .collect();
    assert_eq!(own, [event], "its events in {edition}");
}

fn pm_main_unchanged(w: &mut Coordinator) {
    let main = w.cover("fulfillment", "0192a6b0-0000-7000-8000-0000000000f1");
    assert!(w.persisted(&main).is_empty(), "none on main");
}

fn refusal_fact_in_edition(w: &mut Coordinator, fact: String, edition: String) {
    let input = w.policies.last().expect("a policy").inputs[0].clone();
    let facts: Vec<Delivered> = w
        .business(&input)
        .delivered()
        .into_iter()
        .filter(|d| d.is_fact() && d.payload().is_some_and(|f| bare(&f) == fact))
        .collect();
    assert_eq!(facts.len(), 1, "{facts:?}");
    assert_eq!(edition_of(&facts[0]), Some(edition));
    let trigger = facts[0].causation().and_then(|c| c.stream);
    let cover = facts[0].cover();
    assert_eq!(cover, trigger, "the trigger's exact stream");
}

fn with_events_on_main(w: &mut Coordinator, aggregate: String, name: String, count: usize) {
    let cover = w.cover(&aggregate, &name);
    let names = vec!["Happened"; count];
    w.write(&cover, &names);
}

fn forked_into(w: &mut Coordinator, aggregate: String, name: String, edition: String, at: String) {
    let cover = in_edition(&w.cover(&aggregate, &name), Some(&edition));
    let head = w.pages(&w.cover(&aggregate, &name)).len() as u64;
    if let Ok(at) = at.parse::<u64>() {
        assert_eq!(at, head, "a fork at main's head");
    }
    w.fork(&cover);
}

fn unforked(w: &mut Coordinator, aggregate: String, name: String, count: usize) {
    with_events_on_main(w, aggregate, name, count);
}

fn has_no_fork(w: &mut Coordinator, aggregate: String, name: String, edition: String) {
    let cover = in_edition(&w.cover(&aggregate, &name), Some(&edition));
    assert!(own_pages(w, &cover).is_empty(), "no fork");
}

fn sends_fact_instead(
    w: &mut Coordinator,
    policy: String,
    fact: String,
    aggregate: String,
    to: Address,
    on: String,
    instead: String,
) {
    w.business(&aggregate).declare_fact(&fact);
    let def = w
        .policies
        .iter()
        .find(|p| p.name == policy)
        .expect("the policy");
    let mut script = locked(&def.script);
    script.reactions.retain(|r| r.command != instead);
    let mut reaction = reaction(&on, &to.aggregate, &fact, Root::Named(to.root));
    reaction.arm = Arm::Fact;
    script.reactions.push(reaction);
}

async fn was_refused(
    w: &mut Coordinator,
    command: String,
    aggregate: String,
    name: String,
    edition: String,
    reason: String,
) {
    let cover = in_edition(&w.cover(&aggregate, &name), Some(&edition));
    let book = w.command(&cover, &command);
    w.handle(book).await;
    assert_eq!(
        w.answer().reason(),
        Some(reason.as_str()),
        "{:?}",
        w.answer()
    );
}

/// ForkStream from main (decision 14.107) at the fork sequence the scenario
/// states, main's head when it states none: the store writes the fork, or
/// refuses it (a second fork, one above main's head); what it came to is
/// kept.
fn fork_stream(w: &mut Coordinator, aggregate: String, name: String, edition: String, at: String) {
    w.begin();
    let main = w.cover(&aggregate, &name);
    let at = (at.parse::<u64>()).unwrap_or_else(|_| w.pages(&main).len() as u64);
    let cover = in_edition(&main, Some(&edition));
    let forked = w.fork_from(&cover, None, at);
    w.forked = Some((cover, forked));
}

/// The last ForkStream's stream and the store's refusal of it, as
/// angzarr-embedded-serve answers a store error
/// (`angzarr_embedded_serve::coded`, the coordinators' answer to every
/// store error): a second fork ALREADY_EXISTS, a fork above its parent's
/// head ABORTED, a parent edition with no fork of the stream
/// FAILED_PRECONDITION `ANGZARR_REASON_EDITION_NOT_FORKED`.
fn fork_answer(w: &Coordinator) -> (Cover, Coded) {
    let (cover, forked) = w.forked.clone().expect("a ForkStream");
    let refused = match forked {
        Err(refused) => refused,
        Ok(()) => panic!("the fork was written"),
    };
    let answer = angzarr_embedded_serve::coded(&angzarr_embedded::KernelError::Store(refused));
    (cover, answer)
}

/// ForkStream from a parent edition (decision 14.142): the store writes
/// the fork naming its parent, or refuses it; what it came to is kept.
fn fork_from_edition(
    w: &mut Coordinator,
    aggregate: String,
    name: String,
    parent: String,
    edition: String,
    at: u64,
) {
    w.begin();
    let cover = in_edition(&w.cover(&aggregate, &name), Some(&edition));
    let forked = w.fork_from(&cover, Some(&parent), at);
    w.forked = Some((cover, forked));
}

fn not_forked_into(w: &mut Coordinator, aggregate: String, name: String, edition: String) {
    has_no_fork(w, aggregate, name, edition);
}

/// The store's refusal of the fork, as ForkStream answers it
/// ([`fork_answer`]): its status, reason and edition.
fn fork_refused(w: &mut Coordinator, grpc: String, reason: String, edition: String) {
    let (cover, answer) = fork_answer(w);
    assert_eq!(answer.code.name(), grpc, "{answer:?}");
    assert_eq!(answer.key, reason, "{answer:?}");
    assert_eq!(answer.args.get("edition"), Some(&edition), "{answer:?}");
    let editions = w.store.list_editions().ready().expect("the editions list");
    assert!(
        editions
            .iter()
            .all(|e| cover.edition.as_ref() != Some(&e.name)),
        "no fork written: {editions:?}"
    );
}

/// The store's refusal of a second fork, or of one above main's head, as
/// ForkStream answers it ([`fork_answer`]).
fn fork_refused_with(w: &mut Coordinator, grpc: String) {
    let (_, answer) = fork_answer(w);
    assert_eq!(answer.code.name(), grpc, "{answer:?}");
}

/// The stream's one fork, at `at`, in its page's meta-event arm.
fn fork_at(w: &mut Coordinator, aggregate: String, name: String, edition: String, at: u64) {
    let cover = in_edition(&w.cover(&aggregate, &name), Some(&edition));
    let forks: Vec<u64> = (w.pages(&cover).iter())
        .filter(|page| angzarr_embedded::angzarr_ports::is_fork(page))
        .map(|page| page.plain_sequence())
        .collect();
    assert_eq!(forks, [at]);
}

/// The stream as its edition reads it (the store's read, the one the
/// kernel loads a stream through): main's events up to `last_main`, then
/// the fork at `fork`, and nothing after. It is the stream spoken of from
/// here on.
fn loaded_to_fork(
    w: &mut Coordinator,
    aggregate: String,
    name: String,
    edition: String,
    last_main: usize,
    fork: u64,
) {
    let main = w.cover(&aggregate, &name);
    let cover = in_edition(&main, Some(&edition));
    w.speak_of_stream(cover.clone());
    let pages = w.pages(&cover);
    let sequences: Vec<u64> = pages.iter().map(|p| p.plain_sequence()).collect();
    assert_eq!(sequences, (0..=fork).collect::<Vec<_>>());
    assert_eq!(pages[..=last_main], w.pages(&main)[..=last_main]);
    let at = &pages[fork as usize];
    assert!(angzarr_embedded::angzarr_ports::is_fork(at), "{at:?}");
}

/// No stream holds a fork of the edition: the store lists an edition while
/// any fork of it exists.
fn no_fork_of_edition(w: &mut Coordinator, edition: String) {
    no_fork_anywhere(w, edition);
}

fn loaded_through_ancestors(
    w: &mut Coordinator,
    last_main: u64,
    parent: String,
    parent_fork: u64,
    parent_event: u64,
    fork: u64,
    own: u64,
) {
    // The edition loaded is the stream spoken of last.
    let cover = w.order();
    let pages = w.pages(&cover);
    let sequences: Vec<u64> = pages.iter().map(|p| p.plain_sequence()).collect();
    assert_eq!(sequences, (0..=own).collect::<Vec<_>>());
    let main = w.pages(&in_edition(&cover, None));
    assert_eq!(&pages[..=last_main as usize], &main[..=last_main as usize]);
    let parents = w.pages(&in_edition(&cover, Some(&parent)));
    let at = |n: u64| &pages[n as usize];
    assert_eq!(at(parent_fork), &parents[parent_fork as usize]);
    assert!(!is_event(at(parent_fork)), "{:?}", at(parent_fork));
    assert_eq!(at(parent_event), &parents[parent_event as usize]);
    assert!(is_event(at(parent_event)));
    assert!(!is_event(at(fork)), "{:?}", at(fork));
    assert!(is_event(at(own)));
    assert_ne!(
        at(fork),
        &parents[fork as usize],
        "not the parent's later event"
    );
}

fn fork_names_parent(w: &mut Coordinator, at: u64, parent: String) {
    let pages = w.pages(&w.order());
    let named = match &pages[at as usize].body {
        Some(event_page::Body::MetaEvent(MetaEvent {
            kind: Some(meta_event::Kind::Created(created)),
        })) => created.parent.clone(),
        other => panic!("no fork at {at}: {other:?}"),
    };
    assert_eq!(named, Some(parent));
}

fn fork_stream_given(w: &mut Coordinator, aggregate: String, name: String, edition: String) {
    forked_into(w, aggregate, name, edition, String::new());
}

async fn resends(w: &mut Coordinator) {
    w.begin();
    let book = w.last_book();
    w.handle(book).await;
}

fn handled_in_edition(w: &mut Coordinator, _command: String, edition: String, from: u64) {
    let book = w.last_book();
    let cover = book.cover().cloned().expect("a cover");
    assert_eq!(cover.edition.as_deref(), Some(edition.as_str()));
    let own: Vec<u64> = own_pages(w, &cover)
        .iter()
        .filter(|p| is_event(p))
        .map(|p| p.plain_sequence())
        .collect();
    assert!(!own.is_empty() && own.iter().all(|s| *s >= from), "{own:?}");
}

fn main_unchanged(w: &mut Coordinator, aggregate: String, name: String) {
    let main = w.cover(&aggregate, &name);
    assert!(w.persisted(&main).is_empty(), "{:?}", w.persisted(&main));
}

async fn records_in_edition(
    w: &mut Coordinator,
    aggregate: String,
    name: String,
    event: String,
    edition: String,
) {
    w.begin();
    let cover = in_edition(&w.cover(&aggregate, &name), Some(&edition));
    w.record(&cover, &event, None).await;
}

/// The stream text a scenario's `stream "D" "R"` in `edition` names.
fn stream_text(w: &Coordinator, aggregate: &str, name: &str, edition: &str) -> String {
    let cover = in_edition(&w.cover(aggregate, name), Some(edition));
    format!(
        "{}/{}@{}",
        cover.aggregate,
        cover.root.expect("a root"),
        edition
    )
}

fn reaction_refused(
    w: &mut Coordinator,
    _command: String,
    aggregate: String,
    name: String,
    reason: String,
    edition: String,
) {
    let answer = refusal(w);
    assert_eq!(
        answer.status(),
        Some(status("FAILED_PRECONDITION")),
        "{answer:?}"
    );
    assert_eq!(answer.reason(), Some(reason.as_str()));
    assert_eq!(
        answer.arg("stream"),
        Some(stream_text(w, &aggregate, &name, &edition).as_str())
    );
    assert_eq!(answer.arg("edition"), Some(edition.as_str()));
    assert!(
        w.business(&aggregate).delivered().is_empty(),
        "before business code"
    );
}

fn translate_never_called(w: &mut Coordinator) {
    for def in &w.policies {
        assert!(locked(&def.script).refusals.is_empty(), "{}", def.name);
    }
}

fn router_never_called(w: &mut Coordinator) {
    for aggregate in w.aggregates.keys().cloned().collect::<Vec<_>>() {
        let delivered = w.business(&aggregate).delivered();
        assert!(delivered.is_empty(), "{aggregate}: {delivered:?}");
    }
}

fn holds_no_event_in(w: &mut Coordinator, aggregate: String, name: String, edition: String) {
    let cover = in_edition(&w.cover(&aggregate, &name), Some(&edition));
    let main = w.cover(&aggregate, &name);
    assert_eq!(w.pages(&cover), w.pages(&main), "it reads as main's");
}

/// The stream's one fork: ForkStream's, or the earlier one a refused
/// second fork left alone.
fn one_fork(w: &mut Coordinator, aggregate: String, name: String, edition: String) {
    let cover = in_edition(&w.cover(&aggregate, &name), Some(&edition));
    let forks = w
        .pages(&cover)
        .iter()
        .filter(|p| angzarr_embedded::angzarr_ports::is_fork(p))
        .count();
    assert_eq!(forks, 1);
}

async fn sends_in_edition(
    w: &mut Coordinator,
    kind: String,
    aggregate: String,
    name: String,
    edition: String,
) {
    w.begin();
    let cover = in_edition(&w.cover(&aggregate, &name), Some(&edition));
    let book: angzarr_embedded::Input = match kind.as_str() {
        "fact" => w.fact(&cover, "SeatReserved", "seat-1").into(),
        _ => w.command(&cover, "SeatPlayer").into(),
    };
    w.handle(book).await;
}

async fn command_sent_in_edition(
    w: &mut Coordinator,
    aggregate: String,
    name: String,
    edition: String,
) {
    w.begin();
    let cover = in_edition(&w.cover(&aggregate, &name), Some(&edition));
    let book = w.command(&cover, "RecordPlayerReady");
    w.handle(book).await;
}

/// A policy's reaction to `aggregate` `name` in `edition`, its trigger
/// written on a forked source stream and its owed step run, as a catch-up
/// runs it: no business code runs but the destination's.
async fn reaction_arrives(w: &mut Coordinator, aggregate: &str, name: &str, edition: &str) {
    let header = Header {
        name: "Arrival".to_string(),
        input: "payment".to_string(),
        output: aggregate.to_string(),
    };
    let reaction = reaction(
        "PaymentReceived",
        aggregate,
        "SeatPlayer",
        Root::Named(name.to_string()),
    );
    reacts(w, &header, reaction);
    let source = in_edition(&w.cover("payment", "p-1"), Some(edition));
    w.fork(&source);
    w.write(&source, &["PaymentReceived"]);
    w.begin();
    let resumed = w.resume().await;
    w.resumed.push(resumed);
}

/// The failure the last catch-up came to.
fn resumed_failure(w: &Coordinator) -> Answered {
    match w.resumed.last().expect("a catch-up ran") {
        Err(Failure::Downstream(downstream)) => Answered::of_step(&downstream.error),
        Err(other) => panic!("a failure down the chain, not {other:?}"),
        Ok(_) => panic!("a failure, not a catch-up that recorded"),
    }
}

/// The answer the last input or catch-up came to, as its failure: a step's
/// when a catch-up ran.
fn refusal(w: &Coordinator) -> Answered {
    if let Some(letter) = reaction_letter(w) {
        return letter;
    }
    match w.resumed.is_empty() {
        true => match w.handled.last().map(|(_, r)| r) {
            Some(Err(Failure::Downstream(downstream))) => Answered::of_step(&downstream.error),
            _ => w.answer(),
        },
        false => resumed_failure(w),
    }
}

/// A policy's command the framework refused, as its dead letter records
/// it (the command has no caller to answer): its reason under the status
/// the key is declared with.
pub(crate) fn reaction_letter(w: &Coordinator) -> Option<Answered> {
    use angzarr_embedded::SpecKey as _;
    let letters = w.log.letters();
    let letter = letters
        .iter()
        .rfind(|l| matches!(l.payload, Some(Payload::RejectedCommand(_))))?;
    let reason = reason_of(letter)?;
    let key = angzarr_embedded::v1::AngzarrReason::from_str_name(&reason.code)?;
    Some(Answered::Failed {
        status: key.grpc()?,
        reason: reason.code.clone(),
        args: reason.flat_args().into_iter().collect(),
    })
}

fn refused_not_forked(
    w: &mut Coordinator,
    grpc: String,
    reason: String,
    aggregate: String,
    name: String,
    edition: String,
) {
    let answer = refusal(w);
    if !grpc.is_empty() {
        assert_eq!(answer.status(), Some(status(&grpc)), "{answer:?}");
    }
    assert_eq!(answer.reason(), Some(reason.as_str()), "{answer:?}");
    match aggregate.is_empty() {
        true => {
            assert!(answer.arg("stream").is_some(), "{answer:?}");
            assert!(answer.arg("edition").is_some(), "{answer:?}");
        }
        false => {
            assert_eq!(
                answer.arg("stream"),
                Some(stream_text(w, &aggregate, &name, &edition).as_str())
            );
            assert_eq!(answer.arg("edition"), Some(edition.as_str()));
        }
    }
}

fn nothing_written(w: &mut Coordinator, _edition: String) {
    for aggregate in w.aggregates.keys().cloned().collect::<Vec<_>>() {
        for cover in w.store_covers(&aggregate) {
            let own: Vec<_> = (w.persisted(&cover).into_iter())
                .filter(|page| is_event(page) || is_ended(page))
                .collect();
            assert!(own.is_empty(), "{cover:?}: {own:?}");
        }
    }
}

fn no_fork_anywhere(w: &mut Coordinator, edition: String) {
    let editions = w.store.list_editions().ready().expect("the editions list");
    assert!(editions.iter().all(|e| e.name != edition));
}

fn handler_for_every(w: &mut Coordinator, aggregate: String) {
    w.aggregate(&aggregate);
}

async fn loaded_for_command(w: &mut Coordinator, aggregate: String, name: String, edition: String) {
    w.begin();
    let cover = in_edition(&w.cover(&aggregate, &name), Some(&edition));
    let book = w.command(&cover, "RecordPlayerChecked");
    w.handle(book).await;
}

fn no_handler_given_fork(w: &mut Coordinator) {
    // The EditionCreated is ForkStream's: a refused fork wrote none to hand.
    let forked = w.forked.as_ref().map(|(_, forked)| forked);
    assert!(matches!(forked, Some(Ok(()))), "{forked:?}");
    for def in &w.policies {
        let script = locked(&def.script);
        for source in &script.sources {
            assert!(source.pages.iter().all(is_event), "{source:?}");
        }
    }
}

/// Every page of the histories each aggregate's business code was handed,
/// by aggregate.
pub(crate) fn handed_pages(w: &mut Coordinator) -> Vec<(String, Vec<EventPage>)> {
    let aggregates: Vec<String> = w.aggregates.keys().cloned().collect();
    aggregates
        .into_iter()
        .flat_map(|aggregate| {
            let handed: Vec<Vec<EventPage>> = (w.business(&aggregate).delivered().iter())
                .map(|delivered| {
                    (delivered.history())
                        .map(|h| h.pages.clone())
                        .unwrap_or_default()
                })
                .collect();
            handed
                .into_iter()
                .map(move |pages| (aggregate.clone(), pages))
        })
        .collect()
}

fn only_event_pages(w: &mut Coordinator) {
    for (aggregate, pages) in handed_pages(w) {
        assert!(pages.iter().all(is_event), "{aggregate}: {pages:?}");
    }
}

fn router_never_given(w: &mut Coordinator) {
    only_event_pages(w);
}

async fn sends_edition_created(w: &mut Coordinator, aggregate: String, name: String) {
    w.begin();
    let cover = w.cover(&aggregate, &name);
    let mut book = w.command(&cover, "Placeholder");
    if let Some(page) = book.page.as_mut() {
        page.payload = Some(angzarr_embedded::pack(
            &angzarr_embedded::v1::EditionCreated { parent: None },
        ));
    }
    w.business(&aggregate).rule(crate::tests::business::Rule {
        input: "EditionCreated".to_string(),
        once: None,
        refusal: crate::tests::business::unknown_command_type("/io.angzarr.v1.EditionCreated")
            .into(),
    });
    w.handle(book).await;
}

fn no_fork_written(w: &mut Coordinator) {
    let editions = w.store.list_editions().ready().expect("the editions list");
    let main_forks: usize = w
        .aggregates
        .keys()
        .cloned()
        .collect::<Vec<_>>()
        .iter()
        .flat_map(|d| w.store_covers(d))
        .map(|c| {
            w.pages(&c)
                .iter()
                .filter(|p| angzarr_embedded::angzarr_ports::is_fork(p))
                .count()
        })
        .sum();
    assert_eq!(main_forks, 0);
    assert!(editions.is_empty() || editions.iter().all(|e| !e.forks.is_empty()));
}

fn refused_type_url(w: &mut Coordinator, grpc: String, reason: String, type_url: String) {
    let answer = w.answer();
    assert_eq!(answer.status(), Some(status(&grpc)), "{answer:?}");
    assert_eq!(answer.reason(), Some(reason.as_str()));
    assert_eq!(answer.arg("type_url"), Some(type_url.as_str()));
}

fn gains(w: &mut Coordinator, aggregate: String, name: String, edition: String, count: usize) {
    let edition = (!edition.is_empty()).then_some(edition);
    let cover = in_edition(&w.cover(&aggregate, &name), edition.as_deref());
    // An edition's own event is told apart from main's by its type.
    let event = match edition {
        Some(_) => "HappenedInEdition",
        None => "Happened",
    };
    w.write(&cover, &vec![event; count]);
}

/// [`gains`], as a scenario's action (C-1083: the forked stream gains
/// its own event after the fork).
fn gains_now(w: &mut Coordinator, aggregate: String, name: String, edition: String, count: usize) {
    gains(w, aggregate, name, edition, count);
}

fn loaded_in(w: &mut Coordinator, aggregate: String, name: String, edition: String) {
    // The load is the store's read of the edition's stream, the one the
    // kernel loads a stream through: a then reads it again.
    w.speak_of_stream(in_edition(&w.cover(&aggregate, &name), Some(&edition)));
}

fn loaded_history(w: &mut Coordinator, last_main: u64, fork: u64, own: u64) {
    let pages = w.pages(&w.order());
    let main = w.pages(&in_edition(&w.order(), None));
    let sequences: Vec<u64> = pages.iter().map(|p| p.plain_sequence()).collect();
    assert_eq!(sequences, (0..=own).collect::<Vec<_>>());
    assert_eq!(&pages[..=last_main as usize], &main[..=last_main as usize]);
    assert!(
        !is_event(&pages[fork as usize]),
        "the fork event: {:?}",
        pages[fork as usize]
    );
    assert!(is_event(&pages[own as usize]));
}

fn none_of_mains_after(w: &mut Coordinator, from: usize) {
    let pages = w.pages(&w.order());
    let main = w.pages(&in_edition(&w.order(), None));
    for page in &main[from..] {
        assert!(!pages.contains(page), "{page:?}");
    }
}

/// The scenario's edition store: the in-memory one, ending an edition
/// stream by stream, each `EditionEnded` its own append, as a store with
/// no transaction across streams ends one (the port asks for one
/// transaction only where the store allows it). An append to the faulted
/// stream fails as a store it cannot reach: the first `times` of them, or
/// every one. A stream it fails on is left as it was, and the others are
/// still ended.
struct EditionStore {
    inner: angzarr_embedded::testing::MemoryStore,
    fault: Option<EndFault>,
    failed: Arc<AtomicU32>,
}

/// The appends EndEdition makes to `stream` that fail: the first `times`,
/// or every one (`None`).
#[derive(Clone, Debug)]
pub(crate) struct EndFault {
    stream: Cover,
    times: Option<u32>,
}

impl EditionStore {
    /// Whether this append to `cover` fails, counting it.
    fn fails(&self, cover: &Cover) -> bool {
        let Some(fault) = self.fault.as_ref().filter(|f| &f.stream == cover) else {
            return false;
        };
        let made = self.failed.fetch_add(1, Ordering::SeqCst);
        fault.times.is_none_or(|times| made < times)
    }

    /// Every stream forked in edition `name`, refusing a name no stream is
    /// forked in.
    async fn forks(&self, name: &str) -> Result<Vec<Cover>, StoreError> {
        let summaries = self.inner.list_editions().await?;
        let forks: Vec<Cover> = (summaries.into_iter())
            .filter(|summary| summary.name == name)
            .flat_map(|summary| summary.forks)
            .filter_map(|fork| fork.stream)
            .collect();
        match forks.is_empty() {
            true => Err(StoreError::EditionNotFound {
                name: name.to_string(),
            }),
            false => Ok(forks),
        }
    }

    /// `cover`'s `EditionEnded`, appended at its head unless it holds one:
    /// whether it was ended now.
    async fn end_stream(&self, cover: &Cover, meta: &EventMeta) -> Result<bool, StoreError> {
        use angzarr_embedded::EventStore as _;
        let at = crate::tests::world::sref(cover);
        let slice = self.inner.read(at, 0, None).await?;
        if slice
            .pages
            .iter()
            .any(angzarr_embedded::angzarr_ports::is_ended)
        {
            return Ok(false);
        }
        if self.fails(cover) {
            return Err(StoreError::transient(Cause::new("edition-store-down", [])));
        }
        let head = slice.next_sequence;
        let page = angzarr_embedded::angzarr_ports::edition_ended(head, meta);
        let write =
            angzarr_embedded::Write::append(at.aggregate, at, head, std::slice::from_ref(&page));
        self.inner.write(write).await?;
        Ok(true)
    }
}

impl Editions for EditionStore {
    async fn list_editions(&self) -> Result<Vec<EditionSummary>, StoreError> {
        self.inner.list_editions().await
    }

    async fn end_edition(&self, name: &str, meta: &EventMeta) -> Result<u64, StoreError> {
        if name.is_empty() {
            return Err(StoreError::EditionNameRequired);
        }
        let mut ended = 0;
        let mut failure = None;
        for cover in self.forks(name).await? {
            match self.end_stream(&cover, meta).await {
                Ok(now) => ended += u64::from(now),
                Err(error) => failure = Some(error),
            }
        }
        failure.map_or(Ok(ended), Err)
    }
}

/// EndEdition of `name`, as the scenario's edition store takes it.
async fn end(w: &mut Coordinator, name: &str) {
    let store = EditionStore {
        inner: w.store.clone(),
        fault: w.end_fault.clone(),
        failed: Arc::default(),
    };
    w.end_edition(store, name).await;
}

/// The quoted streams of `text`, `"player" "p-1" and "table" "t-1"`, as
/// (aggregate, root) pairs.
fn streams_named(text: &str) -> Vec<(String, String)> {
    quoted(text)
        .chunks(2)
        .map(|pair| (pair[0].clone(), pair[1].clone()))
        .collect()
}

fn both_forked(w: &mut Coordinator, streams: String, edition: String) {
    for (aggregate, name) in streams_named(&streams) {
        forked_into(w, aggregate, name, edition.clone(), String::new());
    }
}

fn forked_apart(w: &mut Coordinator, aggregate: String, name: String, edition: String) {
    forked_into(w, aggregate, name, edition, String::new());
}

fn fails_appends(
    w: &mut Coordinator,
    how: String,
    aggregate: String,
    name: String,
    edition: String,
) {
    let stream = in_edition(&w.cover(&aggregate, &name), Some(&edition));
    let times = (how == "fails the first").then_some(1);
    w.end_fault = Some(EndFault { stream, times });
}

fn end_answers(w: &mut Coordinator, grpc: String, reason: String) {
    let answered = match w.ended.last() {
        Some(Err(error)) => Answered::of_kernel(error),
        other => panic!("a failed EndEdition: {other:?}"),
    };
    assert_eq!(answered.status(), Some(status(&grpc)), "{answered:?}");
    assert_eq!(answered.reason(), Some(reason.as_str()), "{answered:?}");
}

fn holds_ended(
    w: &mut Coordinator,
    aggregate: String,
    name: String,
    edition: String,
    count: String,
) {
    let cover = in_edition(&w.cover(&aggregate, &name), Some(&edition));
    let expected = usize::from(count == "one");
    assert_eq!(ended_pages(w, &cover), expected, "{cover:?}");
}

async fn forked_and_ended(w: &mut Coordinator, aggregate: String, name: String, edition: String) {
    forked_into(w, aggregate, name, edition.clone(), String::new());
    end(w, &edition).await;
    assert!(matches!(w.ended.last(), Some(Ok(1))), "{:?}", w.ended);
}

/// An `EditionEnded` page written at `cover`'s head, as EndEdition writes
/// one.
fn write_ended(w: &mut Coordinator, cover: &Cover) {
    use angzarr_embedded::EventStore as _;
    let head = w.pages(cover).len() as u64;
    let page = angzarr_embedded::v1::EventPage {
        sequence: Some(angzarr_embedded::v1::Sequence::at(head)),
        body: Some(event_page::Body::MetaEvent(MetaEvent {
            kind: Some(meta_event::Kind::Ended(EditionEnded::default())),
        })),
        meta: None,
    };
    let at = crate::tests::world::sref(cover);
    w.store
        .write(angzarr_embedded::Write::append(
            at.aggregate,
            at,
            head,
            &[page],
        ))
        .ready()
        .expect("the EditionEnded is written");
}

fn already_ended(w: &mut Coordinator, streams: String, edition: String) {
    for (aggregate, name) in streams_named(&streams) {
        let cover = in_edition(&w.cover(&aggregate, &name), Some(&edition));
        write_ended(w, &cover);
    }
}

async fn end_edition(w: &mut Coordinator, edition: String) {
    w.begin();
    end(w, &edition).await;
}

async fn end_unnamed(w: &mut Coordinator) {
    w.begin();
    end(w, "").await;
}

/// Whether `page` holds an `EditionEnded` in its meta-event arm.
fn is_ended(page: &angzarr_embedded::v1::EventPage) -> bool {
    matches!(
        &page.body,
        Some(event_page::Body::MetaEvent(MetaEvent {
            kind: Some(meta_event::Kind::Ended(_))
        }))
    )
}

/// Every stream forked in `edition`, in the scenario's aggregates.
fn forked_in(w: &Coordinator, edition: &str) -> Vec<Cover> {
    let aggregates: Vec<String> = w.aggregates.keys().cloned().collect();
    let mut covers: Vec<Cover> = aggregates
        .iter()
        .flat_map(|d| w.store_covers(d))
        .filter(|c| c.edition.as_deref() == Some(edition))
        .collect();
    covers.sort_by_key(|c| (c.aggregate.clone(), c.root.clone().map(|r| r.value)));
    covers.dedup();
    covers
}

/// How many `EditionEnded` pages `cover` holds of its own.
fn ended_pages(w: &Coordinator, cover: &Cover) -> usize {
    own_pages(w, cover).iter().filter(|p| is_ended(p)).count()
}

fn finds_both(w: &mut Coordinator, streams: String, edition: String) {
    let expected = streams_named(&streams).len() as u64;
    assert!(
        matches!(w.ended.last(), Some(Ok(n)) if *n == expected),
        "{:?}",
        w.ended
    );
    for (aggregate, name) in streams_named(&streams) {
        let cover = in_edition(&w.cover(&aggregate, &name), Some(&edition));
        assert_eq!(ended_pages(w, &cover), 1, "{cover:?}");
    }
}

fn each_gains_ended(w: &mut Coordinator, edition: String) {
    let covers = forked_in(w, &edition);
    assert!(!covers.is_empty());
    for cover in covers {
        let gained = w.persisted(&cover);
        assert_eq!(gained.len(), 1, "{cover:?}: {gained:?}");
        assert!(is_ended(&gained[0]), "{gained:?}");
    }
}

fn no_row_removed(w: &mut Coordinator) {
    let edition = w.ended.len();
    assert!(edition > 0, "an EndEdition ran");
    for cover in forked_in(w, "what-if") {
        let own = own_pages(w, &cover);
        assert!(
            own.iter().any(|p| matches!(
                &p.body,
                Some(event_page::Body::MetaEvent(MetaEvent {
                    kind: Some(meta_event::Kind::Created(_))
                }))
            )),
            "its fork kept: {own:?}"
        );
    }
}

fn no_policy_called(w: &mut Coordinator) {
    for def in &w.policies {
        assert!(locked(&def.script).sources.is_empty(), "{}", def.name);
    }
    for aggregate in w.aggregates.keys().cloned().collect::<Vec<_>>() {
        assert!(w.business(&aggregate).delivered().is_empty(), "{aggregate}");
    }
}

fn request_refused(w: &mut Coordinator, grpc: String) {
    if let Some(code) = crate::tests::queries::refused_with(w) {
        assert_eq!(code, crate::tests::answer::status(&grpc));
        return;
    }
    let error = match w.ended.last() {
        Some(Err(angzarr_embedded::KernelError::Store(error))) => error.clone(),
        other => panic!("refused by the store: {other:?}"),
    };
    match grpc.as_str() {
        "NOT_FOUND" => assert!(
            matches!(error, StoreError::EditionNotFound { .. }),
            "{error:?}"
        ),
        _ => assert!(
            matches!(error, StoreError::EditionNameRequired),
            "{error:?}"
        ),
    }
}

fn both_hold_one(w: &mut Coordinator, edition: String) {
    let covers = forked_in(w, &edition);
    assert_eq!(covers.len(), 2, "{covers:?}");
    for cover in covers {
        assert_eq!(ended_pages(w, &cover), 1, "{cover:?}");
    }
}

fn end_answers_ok(w: &mut Coordinator) {
    assert!(matches!(w.ended.last(), Some(Ok(_))), "{:?}", w.ended);
}

fn gains_nothing(w: &mut Coordinator, aggregate: String, name: String, edition: String) {
    let cover = in_edition(&w.cover(&aggregate, &name), Some(&edition));
    assert!(w.persisted(&cover).is_empty(), "{:?}", w.persisted(&cover));
}

fn command_dead_lettered(w: &mut Coordinator) {
    let reason = refusal(w).reason().map(str::to_string).expect("a reason");
    let letters = w.log.letters();
    assert!(
        letters
            .iter()
            .any(|l| matches!(l.payload, Some(Payload::RejectedCommand(_)))
                && reason_of(l).is_some_and(|r| r.code == reason)),
        "{letters:?}"
    );
    assert!(!w.alerts().is_empty(), "an alert");
}

async fn input_arrives(
    w: &mut Coordinator,
    input: String,
    aggregate: String,
    name: String,
    edition: String,
) {
    let cover = in_edition(&w.cover(&aggregate, &name), Some(&edition));
    match input.as_str() {
        "a client's command" => {
            w.begin();
            let book = w.command(&cover, "SeatPlayer");
            w.handle(book).await;
        }
        "a client's fact" => {
            w.business(&aggregate).declare_fact("PlayerArrived");
            w.begin();
            let book = w.fact(&cover, "PlayerArrived", "arrival-1");
            w.handle(book).await;
        }
        _ => reaction_arrives(w, &aggregate, &name, &edition).await,
    }
}

fn client_answered_it(w: &mut Coordinator) {
    let (_, result) = w.handled.last().expect("a client's input");
    assert!(result.is_err(), "{result:?}");
}

fn not_invoked_nothing_written(w: &mut Coordinator) {
    for aggregate in w.aggregates.keys().cloned().collect::<Vec<_>>() {
        assert!(
            w.business(&aggregate).delivered().is_empty(),
            "{aggregate} invoked"
        );
    }
    nothing_written(w, String::new());
}

fn its_edition_ended(w: &mut Coordinator, aggregate: String, name: String) {
    let root = crate::tests::world::root(&name);
    let forks: Vec<Cover> = w
        .store_covers(&aggregate)
        .into_iter()
        .filter(|cover| cover.edition.is_some() && cover.root.as_ref() == Some(&root))
        .collect();
    assert_eq!(forks.len(), 1, "one fork: {forks:?}");
    write_ended(w, &forks[0]);
}

/// The sequence of the last event of type `name` on `cover`, if any.
fn last_of(w: &Coordinator, cover: &Cover, name: &str) -> Option<u64> {
    let suffix = format!(".{name}");
    w.pages(cover)
        .iter()
        .filter(|page| {
            matches!(&page.body, Some(event_page::Body::Event(any)) if any.type_url.ends_with(&suffix))
        })
        .map(|page| page.plain_sequence())
        .next_back()
}

fn position_held(
    w: &mut Coordinator,
    policy: String,
    aggregate: String,
    name: String,
    edition: String,
    event: String,
) {
    let cover = in_edition(&w.cover(&aggregate, &name), Some(&edition));
    let trigger = last_of(w, &cover, &event).expect("the trigger is recorded");
    assert!(w.position(&policy, &cover) <= trigger, "held at {trigger}");
}

fn position_past(w: &mut Coordinator, policy: String, event: String) {
    let input = w
        .policies
        .iter()
        .find(|def| def.name == policy)
        .expect("the policy")
        .inputs[0]
        .clone();
    let passed: Vec<(Cover, u64)> = w
        .store_covers(&input)
        .into_iter()
        .filter_map(|cover| last_of(w, &cover, &event).map(|at| (cover, at)))
        .collect();
    assert!(!passed.is_empty(), "the trigger is recorded");
    for (cover, at) in passed {
        assert!(w.position(&policy, &cover) > at, "past {at} on {cover:?}");
    }
}
