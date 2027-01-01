//! The scheduler, an aggregate: one stream for each target, whose state is the
//! alarms of that target that are set.

use std::collections::BTreeMap;

use angzarr_embedded::markup::{
    AggregateDispatch, AggregateRoot, Bug, Context, Emit, FactEmit, Failed, Routed, TypedRefusal,
    Unrefusable, pack_message, run_command, run_fact,
};
use angzarr_embedded::v1::{Cover, Sequence, Uuid};
use angzarr_embedded::{
    Aggregate, GeneratedDescriptors as _, Misconfigured, PageContext, Registry, State, Timestamp,
};
use angzarr_proto::ids::RootedName;
use prost::Name as _;

use crate::SchedulerError;
use crate::descriptors::DESCRIPTORS;
use crate::domain::{
    AlarmArmed, AlarmCancelled, AlarmFired, ArmAlarm, CancelAlarm, RecordAlarmDue,
    SchedulerAggregateCommand, SchedulerAggregateEvent, SchedulerAggregateFact,
    SchedulerAggregateRoot,
};
use crate::wire;

/// The most bytes that an alarm's name may have. The list's key holds it, and Postgres
/// takes no key of more than 2,704 bytes; one limit for every database, so that an
/// application runs on each alike.
pub(crate) const LONGEST_NAME: usize = 1024;

/// The scheduler's stream for `target`: rooted by the target's text, its
/// aggregate, `/` and its root (docs/design/scheduler.md, section 2).
pub fn scheduler_of(target: &Cover) -> SchedulerAggregateRoot {
    let root = target.root.as_ref().map(Uuid::to_string);
    let text = format!("{}/{}", target.aggregate, root.unwrap_or_default());
    const NAME: RootedName<'_> = RootedName::new(SchedulerAggregateRoot::AGGREGATE).unwrap();
    SchedulerAggregateRoot::of(NAME.root(&text))
}

/// The component's name, which is not that of its streams.
pub(crate) const DECLARED: &str = "agg-scheduler";

/// The alarms of one target that are set, by name.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Scheduler {
    set: BTreeMap<String, Alarm>,
}

/// An alarm that is set.
#[derive(Clone, Debug, PartialEq)]
struct Alarm {
    target: Cover,
    at: Timestamp,
    /// Where the `AlarmArmed` that set it stands in the scheduler's stream: what
    /// a due alarm is known by.
    armed_at: Sequence,
}

/// Registers the scheduler.
pub(crate) fn register(registry: &mut Registry) -> Result<(), Misconfigured> {
    let descriptor = DESCRIPTORS.descriptor(DECLARED)?;
    registry.aggregate(descriptor, Scheduler::default)?;
    Ok(())
}

impl Scheduler {
    /// Sets the alarm. One set for that instant already stays as it is.
    fn arm(&self, command: &ArmAlarm, _: &Context) -> Result<Emit<Self>, Failed<Unrefusable>> {
        named(&command.alarm_id)?;
        listable(&command.alarm_id)?;
        if !names_a_stream(&command.target) {
            return Err(Failed::bug(&SchedulerError::AlarmWithoutTarget));
        }
        let set = self.set.get(&command.alarm_id);
        if set.is_some_and(|alarm| alarm.at == command.at) {
            return Ok(Emit::none());
        }
        Ok(Emit::of(AlarmArmed {
            target: command.target.clone(),
            alarm_id: command.alarm_id.clone(),
            at: command.at,
        }))
    }

    /// Withdraws the alarm, if it is set.
    fn cancel(
        &self,
        command: &CancelAlarm,
        _: &Context,
    ) -> Result<Emit<Self>, Failed<Unrefusable>> {
        named(&command.alarm_id)?;
        let set = self.set.contains_key(&command.alarm_id);
        Ok(Emit::of(set.then(|| AlarmCancelled {
            alarm_id: command.alarm_id.clone(),
        })))
    }

    /// Fires the alarm, if it is still as the event that the fact names set it:
    /// the clock reads a list that may be behind.
    fn due(&self, fact: &RecordAlarmDue, _: &Context) -> Result<FactEmit<Self>, Bug> {
        let set = self.set.get(&fact.alarm_id);
        let due = set.filter(|alarm| alarm.armed_at == fact.armed_at_sequence);
        let fired = due.map(|alarm| AlarmFired {
            target: alarm.target.clone(),
            alarm_id: fact.alarm_id.clone(),
            at: alarm.at,
        });
        Ok(FactEmit::of(fired.map(pack_message)))
    }
}

/// An alarm is known by its name, so an empty one names none.
fn named(alarm_id: &str) -> Result<(), Failed<Unrefusable>> {
    match alarm_id {
        "" => Err(Failed::bug(&SchedulerError::AlarmWithoutName)),
        _ => Ok(()),
    }
}

/// A name that a database does not take would keep the list from every later alarm of
/// its target too.
fn listable(alarm_id: &str) -> Result<(), Failed<Unrefusable>> {
    if alarm_id.len() <= LONGEST_NAME && !alarm_id.contains('\0') {
        return Ok(());
    }
    Err(Failed::bug(&SchedulerError::AlarmNameUnfit {
        bytes: alarm_id.len(),
        most: LONGEST_NAME,
    }))
}

/// Whether `target` is the address of a stream: no aggregate's name has a NUL, which a
/// database's text does not hold.
fn names_a_stream(target: &Cover) -> bool {
    let root = target.root.as_ref();
    let aggregate = &target.aggregate;
    let named = !aggregate.is_empty() && !aggregate.contains('\0');
    named && root.is_some_and(Uuid::is_well_formed)
}

impl State for Scheduler {
    /// Its declaration keeps no snapshot.
    type Anchor = ();
}

impl Aggregate for Scheduler {
    type State = Self;
    type Command = SchedulerAggregateCommand;
    type Fact = SchedulerAggregateFact;
    type Event = SchedulerAggregateEvent;
    type Rejection = TypedRefusal;

    const NAME: &'static str = SchedulerAggregateRoot::AGGREGATE;

    fn apply(state: &mut Self, event: &Self::Event, page: &PageContext<'_>) {
        match event {
            SchedulerAggregateEvent::AlarmArmed(armed) => {
                let alarm = Alarm {
                    target: armed.target.clone(),
                    at: armed.at,
                    armed_at: page.sequence,
                };
                state.set.insert(armed.alarm_id.clone(), alarm);
            }
            SchedulerAggregateEvent::AlarmCancelled(AlarmCancelled { alarm_id })
            | SchedulerAggregateEvent::AlarmFired(AlarmFired { alarm_id, .. }) => {
                state.set.remove(alarm_id);
            }
        }
    }
}

impl Routed for Scheduler {
    fn route(table: AggregateDispatch<Self>) -> AggregateDispatch<Self> {
        table
            .on_command(&wire::ArmAlarm::full_name(), |any, state, ctx| {
                run_command(any, state, ctx, Self::arm)
            })
            .on_command(&wire::CancelAlarm::full_name(), |any, state, ctx| {
                run_command(any, state, ctx, Self::cancel)
            })
            .on_fact(&wire::RecordAlarmDue::full_name(), |any, state, ctx| {
                run_fact(any, state, ctx, Self::due)
            })
    }
}

#[cfg(test)]
#[path = "scheduler.test.rs"]
mod tests;
