---
parent: high-level-design
prefix: SCHED
---
# The scheduler

## Purpose
The scheduler lets an application wait for a time (a [durable timer](../../prior-art.md#durable-timer)): "if no payment arrives within 15 minutes, cancel the order". It is
a **package of ordinary components** that angzarr brings, for whoever wants alarms. **It can be taken out**: angzarr's core and
bus know nothing of it, nothing else of angzarr's depends on it but the program that is its pod (below), and a check of the build holds that. It uses only what any
application can use. It does **not** decide what a passed time means (the target does), deliver or retry (the bus), or tell
the time (the platform). The words stand in the [high-level design](../../high-level-design.md); the rules are in the
feature files, as `@SCHED-...`. What `[proposed]`, `[open]`, `[inferred]` and *(planned)* mean stands there too.

## More words
| Word | Meaning here |
|---|---|
| **Alarm** | A wish to be told once an instant is reached. It **fires** when the scheduler records that it was. |
| **Target** | The stream that is told, such as one order. |
| **Name** | What the author calls an alarm, such as `payment`. Unique within its target. |

## What the author does
1. **The aggregate puts the deadline in its own event**, worked out from the time its command was accepted.
2. **A policy** that follows the aggregate sets the alarm at that event, and cancels it at the event that settles the matter.
   The package has one function for each. It is given the target once, and makes from it both the scheduler's stream and the
   message (`ArmAlarm`, `CancelAlarm`), so the two cannot disagree.
3. **The aggregate takes the fact** `RecordAlarm`, and compares it with its own state:

```python
PAYMENT = "payment"                                 # the alarm's name, written once

# in the policy
alarm(order, PAYMENT, event.pay_by)
cancel_alarm(order, PAYMENT)

# in the aggregate
def record_alarm(self, fact: RecordAlarm, state: OrderState):
    if state.awaiting_payment and fact.alarm_id == PAYMENT and fact.at == state.pay_by:
        return [OrderCancelled()]
    return []                                       # an old alarm: nothing is recorded
```

The order declares, beside `Takes`, that it records `OrderCancelled` for a `RecordAlarm`, which names no events itself (Code generation).

**The name is a constant** that the policy and the aggregate share. Written twice, one misspelling would let the alarm fire and
never be recognised.

**The comparison is always needed**, since a cancel or a move can cross a firing. Without it, an order that was given
more time would be cancelled by the alarm for the old deadline.

**`==` holds for a deadline made from angzarr's time**: the time the command was accepted, and whole microseconds more. One
that a caller gives may be finer, and a policy in Python hands it back cut at the microsecond (Code generation). To an
aggregate in Rust it is then another time: the alarm is taken for an old one, the deadline never takes effect, and nobody is
told. **So compare a caller's deadline by its microsecond**, in Rust
`fact.at.as_microsecond() == state.pay_by.as_microsecond()`. In Python `==` does that, since both sides are cut there.

## How it works
```mermaid
flowchart LR
  pol[Author's policy] -->|"set, cancel"| agg[Scheduler aggregate]
  agg -->|events| list[(The list)]
  time[Platform's time] --> clock[Clock]
  list --> clock
  clock -->|"fact: due"| agg
  agg -->|"AlarmFired"| del[Delivery]
  del -->|"fact: RecordAlarm"| target[Target]
```

| Piece | Kind of component | What it does |
|---|---|---|
| **Scheduler** | aggregate | Keeps one stream for each target, its root computed from the target's cover. Its state: the alarms that are set |
| **The list** | projector with its own storage | Holds all alarms that are set, sorted by instant: target, name, instant, correlation, and the sequence of the event that set it |
| **The clock** | none: an ordinary client of the scheduler, run on a task that the platform gives | Tells the scheduler what is due |
| **Delivery** | policy, one for all targets | Turns `AlarmFired` into the fact `RecordAlarm {alarm_id, at}` for the target |

| The scheduler is given | It records |
|---|---|
| `ArmAlarm {target, alarm_id, at}` | `AlarmArmed`. An alarm that is set already is moved; if the instant is the same, no event is recorded |
| `CancelAlarm {target, alarm_id}` | `AlarmCancelled`; if it is not set, no event is recorded |
| `RecordAlarmDue {alarm_id, armed_at_sequence}`, the clock's fact | `AlarmFired {target, alarm_id, at}`, if the alarm is still as that event set it; else no event is recorded |

**Setting and cancelling are never refused**. A missing instant or name, an instant that does not exist (its nanoseconds negative, or a second or more), or a target that names no stream, is a
permanent failure of the sender: the event that led to it goes on the DLQ, with an alert. The target is a cover.

**Finding what is due.** The clock asks the list for the rows whose instant has passed, earliest first. It reads
the time in whole microseconds, as what is recorded has them: no alarm is recorded before its own instant. It never reads
an event stream. Then it waits on the platform's timer until the next instant, but no longer than a pause that the platform may
set, a minute if it does not. The pause covers a computer that slept, or a time that was changed. A new row
wakes the clock at once.

**Who waits can be exchanged.** The clock is an ordinary client, and the platform decides whether to run it. An outside service can
wait in its place: a reactor follows `AlarmArmed` and `AlarmCancelled` and books or cancels the call there *(planned)*. Such a driver is a
package of its own, for [scheduled messages of NATS JetStream](../../prior-art.md#scheduled-delivery) or for a cloud's scheduler, which is the way where
no program keeps running.

**Firing.** The clock's fact has a fixed id: the sequence of the event that set the alarm. Sent twice, by two copies of
the clock for instance, it is recorded once. Without an answer the clock alerts, goes on with the
other rows, and tries that one again after the pause. `RecordAlarm` has the id of any handler's message, so the target
records it once. The correlation goes with the row, through to the target.

**After a crash** the alarm goes on by itself, at the next start or by a copy that stands. Each step on its way, from the event that sets it to the one that says that it fired, is an
event with entries in the outbox like any other (Bus, *The outbox*). Nothing here is the scheduler's own.

**A row leaves the list** by the scheduler's own events: `AlarmFired`, a cancel, or the end or delete of its stream. The clock only
reads. The cost: while the list is behind, the clock reports a finished alarm again at each look, and nothing is recorded.

**Late, or again.** An alarm that comes due while nothing runs fires once at the next start. One that is set for a past
instant fires at the next look: refusing it would lose the deadline whenever a policy was behind. One that
is set again after it fired is new, and fires again, even for the same instant; the comparison makes that
harmless.

**When the target is over**, ended or deleted, nobody has to cancel its alarms: the late fact leaves a dead letter, with an alert, and the delivery goes on
(Bus). The scheduler's own stream for that target stays, with the target's id in it, until someone deletes it.

**When the target does not take alarms**, because its aggregate was retired or never declared `RecordAlarm`, there is an alert,
and the alarm is passed over (Handlers). Otherwise a few such targets would stop the delivery for all. The cost: an author who
forgot the declaration loses those alarms, with an alert for each.

**A target that hangs can hold up all alarms.** Delivery works on 8 targets at once, for the whole application. A target that takes
the connection and never answers keeps its place until the call's time is over, and then takes one again; with several alarms of
such targets, those of all others wait, for minutes or longer. The alerts name the target that hangs, not the alarms behind it. One that refuses the connection holds up nobody.

A target that takes alarms and fails for good holds up only its own. But when 128 targets do so, the bus suspends Delivery
as it does any handler, and no alarm reaches anybody until an operator resumes it.

**Sensitive data.** An alarm carries none, since a shred does not reach it. An alarm's name is not a person's name.

**Lyrics** *(planned)*. The clock may log a cheerful line at each firing, from a collection of lyrics that angzarr has permission to
use.

## What the platform does for alarms
**History.** A policy that sets alarms and is new to an application with history goes through the old events, and each old
deadline fires at once, often before the cancel that follows it. The comparison makes that harmless. A platform that does not want it
can give that policy a start time (Bus), before the day the policy is added by more than the longest deadline.

**While the scheduler or a target fails in a way that may pass**, or is away, the event waits and goes on by itself, however long that takes (Bus). That matters here, since an order that nobody pays has no next event of its own: the alarm was to cause it.
**A dead letter waits for an operator**: after a permanent failure, or too many crashes, nothing else has the alarm set or its target told, and it comes late by as long as nobody acts. So whoever uses alarms watches the DLQ, where the setting policies run and where
Delivery runs.

**The list's storage.** The list has tables of its own, in whatever database the platform hands in, SQLite or Postgres: the event store's file or database, or another (Store). Its
positions, which say how far it has read each stream, stand with the handler's records. They are backed up and moved
together: an empty table whose positions are at the end looks complete, and no alarm in it would ever fire. An export
does not hold the table. The list has **one name**, so two schedulers cannot share one schema of a database, and a platform cannot have
the list filled again under another: a table that was lost comes back from the backup that holds its positions too. A release that changes
its columns brings the list under a new name, which is backfilled; until that is done, alarms set earlier do not fire.

## Where it runs
Everything above holds embedded, without a broker, as it does distributed, and the author's code is the same.

- **From a file**: the supplied program contains the package, switched off. The file switches it on, by `agg-scheduler: {}`.
  The list's storage is the application's own database; the file is to name another, and the pause *(planned)*. So an application in Python alone has alarms.
- **By a Rust application:** it adds the package in code, and hands in the list's connection, the one time that it gives the
  App, a task for the clock, and its way to send. The package opens, starts and reads nothing by itself.
- **Distributed**, a program of its own, `angzarr-scheduler-pod`, runs the scheduler's three components and its
  clock together, and nothing else. It is the coordinator's program with these inside, in one pod and with nothing beside it: every other component has
  its author's program beside its coordinator, and the scheduler is angzarr's own, with no logic of an author's to put there.
  To the others it is an aggregate like any other: a policy's command to set an alarm comes in on the port of the calls, and
  Delivery's fact goes to the coordinator of the target's aggregate. In the chart it is a component
  in the list like the others, `agg-scheduler: {}`. Its schema in the application's database holds the list too.

**One copy of it runs** unless the chart is told otherwise `[proposed]`, since one is enough: while none does, no alarm fires and none is set, and all of it goes on once one is there.
For a moment there are two, in a release, or when a pod is deleted or its node is drained. That is safe: each alarm fires once, and the target records it once.
What the copy that ends leaves, an alarm that has fired and that its target was not told of, or one that was just set and is not on the list yet, the copy
that stands takes up, about 20 seconds later (Bus, *The outbox*). An alarm that was set for sooner than that comes late by as much. The clock of each looks at the whole list, so what is on it needs no such look.

**An application that sets alarms and has no scheduler** is not told so at its start `[proposed]`: a policy declares which
messages it sends, and not to which aggregates, and no coordinator knows what `ArmAlarm` is, since it knows nothing of the
scheduler. The policy's event waits, as for any aggregate that is away, and each failed try is an alert that names the aggregate `scheduler`.
The chart says at its installation if there is no `agg-scheduler`.

**The scheduler's pod does not yet** delete its streams when it is asked.

An alarm does not start a program that is closed.

## What it does not promise
- **Precision.** An alarm can be late, by the work ahead of it or while the program is closed. It can be early if the
  computer that worked out the instant and the one that runs the clock disagree about the time.
- **Order between alarms** of different targets.
- **Silence after a cancel** that crossed the firing, or that another handler sent than the one that set the alarm.
- **Repetition or calendars.** At each firing's event the policy sets the next alarm. Each firing begins a new chain of reactions,
  so the limit on a chain's hops (Bus, *When it fails*) never stops an alarm that is set again and again.

## Decisions
| Decision | Refused | Why |
|---|---|---|
| The clock is a small loop of our own | A library such as [apalis or tokio-cron-scheduler](../../prior-art.md#apalis); an outside cron | A library's own store would be a second record of the alarms. On our store, the query and the waiting would still be ours to write. The cost: the loop is ours to keep right |
| The list is kept | Rebuild it at each start | No start reads the history. The cost: its table needs care |
| A firing is known by the event that set the alarm | By name and instant | The state would keep every instant ever reached. The cost: a policy that goes through old events fires old alarms again |

## Relies on
- **Bus**: *When it fails*, *The DLQ*, *Stops and crashes*, *The outbox*, *What the handler is given*; BUS-STUCK-002, -009, BUS-RUN-005,
  BUS-ORDER-003.
- **Aggregates**: a repeat is known by its id, AGG-REPEAT-001; *Ended and deleted streams*, AGG-OVER-001.
- **Handlers**: *Reading a projector*, for storage of its own; *A new name*.
- **Platform and transports**: *What the platform hands in*; *One process, or many*. The clock is an
  ordinary client on the platform's task.
- **Store**: *Choosing and moving the store*, for exports and a projector's own tables.
- **Code generation**: *What an author declares*, for a fact that any aggregate may take.
