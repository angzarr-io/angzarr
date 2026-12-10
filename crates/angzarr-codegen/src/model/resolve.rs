//! The resolver: the rules the declarations as a whole must keep
//! (component-options.md section 4 and the failure list), held once, for
//! the lint, the descriptors and every generator alike. A rule that finds
//! a fault refuses at the first, in the order they are written here; the
//! spec fixes no order between rules, so a declaration breaking two is
//! refused for the earlier.

use std::collections::BTreeMap;

use super::{ComponentKind, Declared, Input, Markup, MarkupError, MessageDescriptor, values};

/// A message carrying both `(command)` and `(fact)`, refused: a message is
/// one or the other (decision 14.91).
pub(super) fn one_option(
    markup: &Markup<'_>,
    declaring: &[MessageDescriptor],
) -> Result<(), MarkupError> {
    for message in declaring {
        let command = !values(message, markup.command.as_ref()).is_empty();
        let fact = !values(message, markup.fact.as_ref()).is_empty();
        if command && fact {
            return Err(MarkupError::CommandAndFact {
                message: message.full_name().to_string(),
            });
        }
    }
    Ok(())
}

/// Every rule over the declared components, `declaring` the messages of the
/// whole set.
pub(super) fn check(
    markup: &Markup<'_>,
    declaring: &[MessageDescriptor],
    declared: &[Declared],
) -> Result<(), MarkupError> {
    folding(markup, declaring)?;
    one_name_each(declared)?;
    let owners = markup.owners(declaring);
    for d in declared {
        names_an_event(d)?;
        starts_from_its_inputs(d)?;
        has_a_source(&owners, d)?;
        sends_inputs(markup, d)?;
        source_takes_a_fact(declared, d)?;
        commuting(d)?;
    }
    Ok(())
}

/// An event folded by two stateful components, and an aggregate override on an
/// event whose owner is in the set.
fn folding(markup: &Markup<'_>, declaring: &[MessageDescriptor]) -> Result<(), MarkupError> {
    let stateful = markup.aggregates();
    for message in declaring {
        let consumers: Vec<(String, String)> = markup
            .consumers(message)
            .iter()
            .map(|c| {
                (
                    super::string_field(c, "component"),
                    super::string_field(c, "aggregate"),
                )
            })
            .collect();
        let mut folders: Vec<&str> = Vec::new();
        for (component, _) in &consumers {
            if stateful.contains_key(component) && !folders.contains(&component.as_str()) {
                folders.push(component);
            }
        }
        if let [first, second, ..] = folders[..] {
            return Err(MarkupError::EventFoldedTwice {
                event: message.full_name().to_string(),
                first: first.to_string(),
                second: second.to_string(),
            });
        }
        if !folders.is_empty()
            && let Some((component, aggregate)) = consumers.iter().find(|(_, d)| !d.is_empty())
        {
            return Err(MarkupError::OverrideOnOwned {
                event: message.full_name().to_string(),
                component: component.clone(),
                aggregate: aggregate.clone(),
            });
        }
    }
    Ok(())
}

/// Two components of the set never share a `component_name`.
fn one_name_each(declared: &[Declared]) -> Result<(), MarkupError> {
    let mut seen: BTreeMap<&str, &str> = BTreeMap::new();
    for c in declared.iter().map(|d| &d.component) {
        if let Some(first) = seen.insert(&c.component_name, c.anchor.full_name()) {
            return Err(MarkupError::DuplicateName {
                first: first.to_string(),
                second: c.anchor.full_name().to_string(),
                name: c.component_name.clone(),
            });
        }
    }
    Ok(())
}

/// A policy or projector reacts to or folds the events it names: with none
/// it would do nothing.
fn names_an_event(d: &Declared) -> Result<(), MarkupError> {
    let c = &d.component;
    if matches!(c.kind, ComponentKind::Policy | ComponentKind::Projector) && c.events.is_empty() {
        return Err(MarkupError::NoEvent {
            component: c.anchor.full_name().to_string(),
        });
    }
    Ok(())
}

/// Each starting type of a process manager is one of its own commands or
/// facts.
fn starts_from_its_inputs(d: &Declared) -> Result<(), MarkupError> {
    let c = &d.component;
    for starting in &c.starting_types {
        if c.input(starting).is_none() {
            return Err(MarkupError::StartingTypeNotInput {
                component: c.anchor.full_name().to_string(),
                starting_type: starting.clone(),
            });
        }
    }
    Ok(())
}

/// Each event a policy or projector names has a source: an owner in the
/// set, else the aggregate its entry gives.
fn has_a_source(owners: &BTreeMap<String, String>, d: &Declared) -> Result<(), MarkupError> {
    if d.component.kind.is_aggregate() {
        return Ok(());
    }
    for (event, aggregate) in &d.entries {
        if aggregate.is_empty() && !owners.contains_key(event.full_name()) {
            return Err(MarkupError::EventWithoutSource {
                component: d.component.anchor.full_name().to_string(),
                event: event.full_name().to_string(),
            });
        }
    }
    Ok(())
}

/// Each `sends` entry of a process manager is a command or fact of an
/// aggregate, and a policy's one of its output aggregate's (component-options.md
/// section 10). While a process manager takes commands and facts (C-1041,
/// held open by the codegen tier's PENDING_PM_EVENTS), a policy whose output
/// aggregate is a process manager's sends that manager's inputs.
fn sends_inputs(markup: &Markup<'_>, d: &Declared) -> Result<(), MarkupError> {
    let c = &d.component;
    for sends in &c.sends {
        let fits = match (markup.input_owner(sends), c.kind) {
            (Some((_, aggregate)), ComponentKind::Policy) => aggregate == c.output_aggregate,
            (Some((kind, _)), _) => kind == ComponentKind::Aggregate,
            (None, _) => false,
        };
        if !fits {
            return Err(MarkupError::SendsNotInput {
                component: c.anchor.full_name().to_string(),
                sends: sends.clone(),
            });
        }
    }
    Ok(())
}

/// A policy sending a command that can refuse needs each of its sources
/// (when in the set) to take a fact, which its refusal callback answers.
fn source_takes_a_fact(declared: &[Declared], d: &Declared) -> Result<(), MarkupError> {
    let c = &d.component;
    if c.kind != ComponentKind::Policy {
        return Ok(());
    }
    let owner = |aggregate: &str| {
        declared
            .iter()
            .map(|d| &d.component)
            .find(|o| o.kind.is_aggregate() && o.aggregate == aggregate)
    };
    let Some(target) = owner(&c.output_aggregate) else {
        return Ok(());
    };
    let refusing = |i: &Input| {
        !i.fact && !i.refuses.is_empty() && c.sends.iter().any(|s| s == i.message.full_name())
    };
    if !target.inputs.iter().any(refusing) {
        return Ok(());
    }
    for source in &c.sources {
        if let Some(found) = owner(source)
            && !found.inputs.iter().any(|i| i.fact)
        {
            return Err(MarkupError::SourceTakesNoFact {
                policy: c.anchor.full_name().to_string(),
                aggregate: source.clone(),
            });
        }
    }
    Ok(())
}

/// The commuting events an aggregate's events declare are its own events,
/// each pair declared on both sides; a process manager declares none
/// (component-options.md section 13).
fn commuting(d: &Declared) -> Result<(), MarkupError> {
    let c = &d.component;
    for (event, others) in &c.commutes {
        if c.kind != ComponentKind::Aggregate {
            return Err(MarkupError::CommutesOnProcessManager {
                event: event.clone(),
                component: c.anchor.full_name().to_string(),
            });
        }
        for other in others {
            if !c.events.iter().any(|e| e.full_name() == other) {
                return Err(MarkupError::CommutingNotOwn {
                    event: event.clone(),
                    other: other.clone(),
                });
            }
            if !c
                .commutes
                .get(other)
                .is_some_and(|back| back.contains(event))
            {
                return Err(MarkupError::CommutingOneSided {
                    event: event.clone(),
                    other: other.clone(),
                    declaration: format!("option (io.angzarr.v1.commutes_with) = \"{event}\";"),
                });
            }
        }
    }
    Ok(())
}
