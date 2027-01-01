//! The resolver: what the declarations of a descriptor set say together, and
//! the rules they must keep (component-options.md, its failure list in
//! section 14), held once, for the lint, the descriptors and every generator
//! alike. It refuses at the first fault it finds; the spec fixes no order
//! between rules.

use std::collections::{BTreeMap, BTreeSet};

use prost_reflect::MessageDescriptor;

use super::declared::{
    COMMUTES_WITH, EMITS, Marker, Markup, REFUSES, fact_events, only_words, unresolved, used, word,
};
use super::{Component, ComponentKind, DELETE_STREAM, ENDS, Input, SCHEDULER};
use crate::error::MarkupError;

/// The declarations of a whole descriptor set.
pub(super) struct Declarations<'a> {
    markup: &'a Markup,
    markers: Vec<Marker>,
    /// Each marker's commands and facts, beside it in `markers`.
    inputs: Vec<Vec<Input>>,
    /// The marker of the aggregate each event belongs to, by the event's
    /// full name (section 4).
    owners: BTreeMap<String, usize>,
    /// Whether each marker is of the application ([`of_the_application`]), beside it in
    /// `markers`.
    of_it: Vec<bool>,
}

/// `messages`, the set's, read whole: every marker, what each aggregate
/// takes, and which aggregate each event belongs to; for the application that `files`
/// declare, whose names alone are apart.
pub(super) fn read<'a>(
    markup: &'a Markup,
    messages: &[MessageDescriptor],
    files: &[&str],
) -> Result<Declarations<'a>, MarkupError> {
    let used = used(messages);
    for message in messages {
        one_option(markup, message)?;
        if markup.is_command(message) {
            only_words(message, &[EMITS, REFUSES], &used)?;
        } else if markup.is_fact(message) {
            only_words(message, &[EMITS], &used)?;
        }
    }
    let mut markers = Vec::new();
    for message in messages {
        markers.extend(markup.marker(message)?);
    }
    let inputs = taken(markup, &markers)?;
    let of_it = of_the_application(&markers, &inputs, files);
    one_name_each(
        markers
            .iter()
            .zip(&of_it)
            .filter_map(|(m, of_it)| of_it.then_some(m)),
    )?;
    let owners = owners(&markers, &inputs)?;
    let declarations = Declarations {
        markup,
        markers,
        inputs,
        owners,
        of_it,
    };
    for message in messages {
        if declarations.owners.contains_key(message.full_name()) {
            only_words(message, &[COMMUTES_WITH], &used)?;
        }
    }
    Ok(declarations)
}

/// A message is a command or a fact, never both (decision 14.91).
fn one_option(markup: &Markup, message: &MessageDescriptor) -> Result<(), MarkupError> {
    if markup.is_command(message) && markup.is_fact(message) {
        return Err(MarkupError::CommandAndFact {
            message: message.full_name().to_string(),
        });
    }
    Ok(())
}

/// Whether each of `markers` is of the application that `files` declare: a component of
/// theirs, or an aggregate that one of these follows or sends to; `inputs`, beside
/// `markers`, is what each takes. Any other comes along with
/// a file that is imported for its types, and may have whatever name it has.
fn of_the_application(markers: &[Marker], inputs: &[Vec<Input>], files: &[&str]) -> Vec<bool> {
    let declared = |marker: &&Marker| files.contains(&marker.message.parent_file().name());
    let named: BTreeSet<String> = (markers.iter().filter(declared))
        .flat_map(|marker| marker.follows.iter().chain(&marker.sends))
        .map(|message| message.full_name().to_string())
        .collect();
    let is_named = |message: &MessageDescriptor| named.contains(message.full_name());
    let reached = |marker: &Marker, taken: &[Input]| {
        let own = marker.message.package_name();
        taken.iter().any(|input| {
            let to_it = input.message.package_name() == own && is_named(&input.message);
            to_it || input.emits.iter().any(is_named)
        })
    };
    let mut of_it: Vec<bool> = (markers.iter().zip(inputs))
        .map(|(marker, taken)| declared(&marker) || reached(marker, taken))
        .collect();
    // A fact that any may take goes to the one named: where none of these takes it, that is
    // one that does.
    let takes = |at: usize, fact: &str| {
        (inputs[at].iter()).any(|input| input.fact && input.message.full_name() == fact)
    };
    for fact in &named {
        let taken = (0..markers.len()).any(|at| of_it[at] && takes(at, fact));
        for at in (0..markers.len()).filter(|_| !taken) {
            of_it[at] |= takes(at, fact);
        }
    }
    of_it
}

/// Two components of the application, its `markers`, never share a `component_name`, nor two
/// aggregates of it the name that their streams are stored under.
fn one_name_each<'a>(markers: impl Iterator<Item = &'a Marker> + Clone) -> Result<(), MarkupError> {
    if let Some((first, second)) = alike(markers.clone(), |marker| &marker.component_name) {
        return Err(MarkupError::DuplicateName {
            first: first.message.full_name().to_string(),
            second: second.message.full_name().to_string(),
            name: second.component_name.clone(),
        });
    }
    let aggregates = markers.filter(|marker| marker.kind == ComponentKind::Aggregate);
    if let Some((first, second)) = alike(aggregates, |marker| &marker.aggregate) {
        return Err(MarkupError::AggregateTwice {
            aggregate: second.aggregate.clone(),
            first: first.message.full_name().to_string(),
            second: second.message.full_name().to_string(),
        });
    }
    Ok(())
}

/// The first of `markers` that has the `name` of one before it, after that one.
fn alike<'a>(
    mut markers: impl Iterator<Item = &'a Marker>,
    name: impl Fn(&'a Marker) -> &'a String,
) -> Option<(&'a Marker, &'a Marker)> {
    let mut seen: BTreeMap<&String, &Marker> = BTreeMap::new();
    markers.find_map(|marker| Some((seen.insert(name(marker), marker)?, marker)))
}

/// What each of `markers` takes: a command one of them alone, a fact any
/// number.
fn taken(markup: &Markup, markers: &[Marker]) -> Result<Vec<Vec<Input>>, MarkupError> {
    let mut commands: BTreeSet<String> = BTreeSet::new();
    let mut taken = Vec::with_capacity(markers.len());
    for marker in markers {
        let mut inputs = Vec::with_capacity(marker.takes.len());
        for message in &marker.takes {
            let command = markup.is_command(message);
            let twice = command && !commands.insert(message.full_name().to_string());
            if twice || (!command && !markup.is_fact(message)) {
                return Err(unresolved(&marker.message, message.full_name()));
            }
            inputs.push(input(markup, marker, message)?);
        }
        taken.push(inputs);
    }
    Ok(taken)
}

/// The input `message` is to the aggregate `marker`: declared in its package,
/// but for a fact that names no events, whose events the marker names itself;
/// its refusals too.
fn input(
    markup: &Markup,
    marker: &Marker,
    message: &MessageDescriptor,
) -> Result<Input, MarkupError> {
    let fact = markup.is_fact(message);
    let mut declared = message.clone();
    let mut emits = word(message, EMITS)?;
    if !fact || !emits.is_empty() {
        in_package(message, marker)?;
    }
    if message.package_name() != marker.message.package_name() {
        (declared, emits) = fact_events(&marker.message, message)?;
    }
    let input = |event: &&MessageDescriptor| markup.is_command(event) || markup.is_fact(event);
    if let Some(input) = emits.iter().find(input) {
        return Err(unresolved(&declared, input.full_name()));
    }
    let refuses = match fact {
        true => Vec::new(),
        false => word(message, REFUSES)?,
    };
    for refusal in &refuses {
        in_package(refusal, marker)?;
    }
    Ok(Input {
        message: message.clone(),
        emits,
        refuses,
        fact,
        conflict: markup.conflict(message),
        root: markup.root(message)?,
        id_parts: match fact {
            true => markup.id_parts(message)?,
            false => Vec::new(),
        },
    })
}

/// `message`, a command, a fact or a refusal, declared in the package of
/// `marker`, its aggregate's (decision 14.154).
fn in_package(message: &MessageDescriptor, marker: &Marker) -> Result<(), MarkupError> {
    let aggregate_package = marker.message.package_name();
    if message.package_name() == aggregate_package {
        return Ok(());
    }
    Err(MarkupError::OutsidePackage {
        message: message.full_name().to_string(),
        package: message.package_name().to_string(),
        aggregate_package: aggregate_package.to_string(),
    })
}

/// The aggregate of each event that `inputs`, beside `markers`, emit: one
/// alone (section 4).
fn owners(
    markers: &[Marker],
    inputs: &[Vec<Input>],
) -> Result<BTreeMap<String, usize>, MarkupError> {
    let mut owners: BTreeMap<String, usize> = BTreeMap::new();
    for (at, taken) in inputs.iter().enumerate() {
        for event in taken.iter().flat_map(|input| &input.emits) {
            let first = *owners.entry(event.full_name().to_string()).or_insert(at);
            if first != at {
                return Err(MarkupError::EventFoldedTwice {
                    event: event.full_name().to_string(),
                    first: markers[first].message.full_name().to_string(),
                    second: markers[at].message.full_name().to_string(),
                });
            }
        }
    }
    Ok(owners)
}

impl Declarations<'_> {
    /// The component each marker of `files` declares, in the order of the
    /// set, with the rules that bind a component generated here. `files` is
    /// `None` for a reading of the whole set, whose handlers are references:
    /// what they follow is judged where they are generated. An aggregate that is none of the
    /// application's and has the name of one that is, is left out: by that name the
    /// application means its own.
    pub fn components(mut self, files: Option<&[&str]>) -> Result<Vec<Component>, MarkupError> {
        let mut components = Vec::with_capacity(self.markers.len());
        for at in 0..self.markers.len() {
            let file = self.markers[at].message.parent_file();
            if files.is_some_and(|files| !files.contains(&file.name())) {
                continue;
            }
            if self.is_shadowed(at) {
                continue;
            }
            let inputs = std::mem::take(&mut self.inputs[at]);
            let mut component = self.component(&self.markers[at], inputs);
            if component.kind == ComponentKind::Aggregate {
                component.commutes = self.commuting(&component.events)?;
            }
            if let Some(files) = files {
                self.follows(&mut component, files)?;
                self.sends(&component)?;
            } else {
                self.sources(&mut component);
            }
            components.push(component);
        }
        Ok(components)
    }

    /// Whether the marker `at` is an aggregate that is none of the application's, and has the
    /// name of one that is.
    fn is_shadowed(&self, at: usize) -> bool {
        let name = &self.markers[at].aggregate;
        let mut of_it = self.markers.iter().zip(&self.of_it);
        !self.of_it[at]
            && !name.is_empty()
            && of_it.any(|(m, of_it)| *of_it && m.aggregate == *name)
    }

    /// The component `marker` declares, taking `inputs`, its sources yet to
    /// be worked out.
    fn component(&self, marker: &Marker, inputs: Vec<Input>) -> Component {
        let events = match marker.kind {
            ComponentKind::Aggregate => events(&inputs),
            // An event of the meta-event list has a function of its own,
            // named or not (section 4).
            _ => (marker.follows.iter())
                .filter(|event| !ENDS.iter().any(|(end, _)| *end == event.full_name()))
                .cloned()
                .collect(),
        };
        Component {
            marker: marker.message.clone(),
            state: marker.keeps.clone(),
            kind: marker.kind,
            name: marker.message.name().to_string(),
            component_name: marker.component_name.clone(),
            aggregate: marker.aggregate.clone(),
            idempotent: marker.idempotent,
            inputs,
            events,
            sources: Vec::new(),
            elsewhere: Vec::new(),
            sends: (marker.sends.iter())
                .map(|sent| sent.full_name().to_string())
                .collect(),
            shared: (marker.sends.iter())
                .filter(|sent| self.any_may_take(sent))
                .cloned()
                .collect(),
            alarms: (marker.sends.iter())
                .filter(|sent| self.is_the_schedulers(sent))
                .map(|sent| sent.full_name().to_string())
                .collect(),
            commutes: BTreeMap::new(),
        }
    }

    /// Whether the scheduler takes `message`.
    fn is_the_schedulers(&self, message: &MessageDescriptor) -> bool {
        message.package_name() == SCHEDULER
            && (self.markers.iter()).any(|marker| marker.takes.contains(message))
            && !self.any_may_take(message)
    }

    /// Whether `message` is a fact that any aggregate may take: one with no
    /// Emits, that no aggregate of its own package takes (section 7).
    pub fn any_may_take(&self, message: &MessageDescriptor) -> bool {
        let at_home = (self.markers.iter()).any(|marker| {
            marker.message.package_name() == message.package_name()
                && marker.takes.contains(message)
        });
        self.markup.is_fact(message)
            && !at_home
            && word(message, EMITS).is_ok_and(|emits| emits.is_empty())
    }

    /// What `component`'s handler follows, held to section 4: an event at
    /// least, each emitted here or declared in a file outside `files`, and
    /// one aggregate for a policy or a reactor. An aggregate and an ingester follow
    /// nothing.
    fn follows(&self, component: &mut Component, files: &[&str]) -> Result<(), MarkupError> {
        if [ComponentKind::Aggregate, ComponentKind::Ingester].contains(&component.kind) {
            return Ok(());
        }
        let name = || component.marker.full_name().to_string();
        let kind = component.kind.component_kind().to_string();
        if component.events.is_empty() {
            return Err(MarkupError::NoEvent {
                component: name(),
                kind,
            });
        }
        for event in &component.events {
            if !self.owners.contains_key(event.full_name())
                && files.contains(&event.parent_file().name())
            {
                return Err(MarkupError::EventWithoutSource {
                    component: name(),
                    event: event.full_name().to_string(),
                });
            }
        }
        self.sources(component);
        match component.sources.as_slice() {
            [first, second, ..] if component.kind != ComponentKind::Projector => {
                Err(MarkupError::TwoInputAggregates {
                    component: component.marker.full_name().to_string(),
                    kind,
                    first: first.clone(),
                    second: second.clone(),
                })
            }
            _ => Ok(()),
        }
    }

    /// The aggregates whose events `component`'s handler follows, each once,
    /// in the order of its events, and the events of none in the set.
    fn sources(&self, component: &mut Component) {
        if component.kind == ComponentKind::Aggregate {
            return;
        }
        for event in &component.events {
            let Some(owner) = self.owners.get(event.full_name()) else {
                component.elsewhere.push(event.clone());
                continue;
            };
            let aggregate = &self.markers[*owner].aggregate;
            if !component.sources.contains(aggregate) {
                component.sources.push(aggregate.clone());
            }
        }
    }

    /// Each entry of `component`'s Sends is a command or a fact that an
    /// aggregate takes, a fact that any may take, or a delete (section 10); of an
    /// ingester's, a fact: nobody would hear that a command was refused.
    // @spec INGEST-CALL-001
    fn sends(&self, component: &Component) -> Result<(), MarkupError> {
        let facts_only = component.kind == ComponentKind::Ingester;
        let taken = |sent: &String| {
            (self.markers.iter())
                .flat_map(|marker| &marker.takes)
                .any(|input| {
                    input.full_name() == sent && (!facts_only || self.markup.is_fact(input))
                })
        };
        let deletes = |sent: &String| sent == DELETE_STREAM && !facts_only;
        let shared = |sent: &String| component.shared.iter().any(|m| m.full_name() == sent);
        match (component.sends.iter()).find(|sent| !(deletes(sent) || shared(sent) || taken(sent)))
        {
            Some(sends) => Err(MarkupError::SendsNotInput {
                component: component.marker.full_name().to_string(),
                sends: sends.clone(),
            }),
            None => Ok(()),
        }
    }

    /// The events each of `events`, an aggregate's, commutes with, by its
    /// full name: one of a pair declares it for both, and both are the
    /// aggregate's (section 13).
    fn commuting(
        &self,
        events: &[MessageDescriptor],
    ) -> Result<BTreeMap<String, Vec<String>>, MarkupError> {
        let mut pairs: BTreeSet<(String, String)> = BTreeSet::new();
        for event in events {
            for other in word(event, COMMUTES_WITH)? {
                let (event, other) = (event.full_name().to_string(), other.full_name().to_string());
                if self.owners.get(&event) != self.owners.get(&other) {
                    return Err(MarkupError::CommutingNotOwn { event, other });
                }
                pairs.insert((event.clone(), other.clone()));
                pairs.insert((other, event));
            }
        }
        let mut commutes: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for (event, other) in pairs {
            commutes.entry(event).or_default().push(other);
        }
        Ok(commutes)
    }
}

/// The events `inputs` name in their Emits, each once, in order.
fn events(inputs: &[Input]) -> Vec<MessageDescriptor> {
    let mut events: Vec<MessageDescriptor> = Vec::new();
    for event in inputs.iter().flat_map(|input| &input.emits) {
        if !events.contains(event) {
            events.push(event.clone());
        }
    }
    events
}

/// The marks on the fields of `messages`, the generated files', that mean
/// nothing where they stand: a (root) on a message that is neither a command
/// nor a fact, an (id_part) on one that is no fact (section 15), or on a field of
/// a fact that no id can be made from ([`Markup::id_parts`]).
pub(super) fn field_marks(
    markup: &Markup,
    messages: &[MessageDescriptor],
) -> Result<(), MarkupError> {
    for message in messages {
        if markup.is_fact(message) {
            markup.id_parts(message)?;
            continue;
        }
        if let Some(field) = markup.marked_id_parts(message).first() {
            return Err(MarkupError::IdPartOnNonFact {
                message: message.full_name().to_string(),
                field: field.name().to_string(),
            });
        }
        if let Some(field) = markup.marked_roots(message).first()
            && !markup.is_command(message)
        {
            return Err(MarkupError::RootOnNonInput {
                message: message.full_name().to_string(),
                field: field.name().to_string(),
            });
        }
    }
    Ok(())
}
