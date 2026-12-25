---
parent: high-level-design
prefix: SCHED
---
# The scheduler

## Purpose
The scheduler lets an application wait for a time: "if no payment arrives within 15 minutes, cancel the order". It is
a **package of ordinary components** that angzarr brings, for whoever wants alarms. angzarr's core and bus know
nothing of it. It does **not** decide what a passed time means (the target does), deliver or retry (the bus), or tell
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
2. **A policy** that follows the aggregate answers that event with `ArmAlarm`, and the event that settles the matter
   with `CancelAlarm`.
3. **The aggregate takes the fact** `RecordAlarm`, and compares it with its own state:

```python
def record_alarm(self, fact: RecordAlarm, state: OrderState):
    if state.awaiting_payment and fact.alarm_id == "payment" and fact.at == state.pay_by:
        return [OrderCancelled()]
    return []                                       # an old alarm: nothing is recorded
```

**The comparison is always needed**, since a cancel or a move can cross a firing. Without it, an order that was given
more time would be cancelled by the alarm for the old deadline.

## How it works
```mermaid
flowchart LR
  pol[Author's policy] -->|"set, cancel"| agg[Scheduler aggregate]
  agg -->|events| list[(The list)]
  time[Platform's time] --> clock[Clock]
  list <--> clock
  clock -->|"fact: due"| agg
  agg -->|"AlarmFired"| del[Delivery]
  del -->|"fact: RecordAlarm"| target[Target]
```

| Piece | Kind of component | What it does |
|---|---|---|
| **Scheduler** | aggregate | Keeps one stream for each target, its root computed from the target's cover. Its state: the alarms that are set |
| **The list** | projector with its own storage | Holds all alarms that are set, sorted by instant: target, name, instant, correlation, and the sequence of the event that set it |
| **The clock** | ingester: it turns time, an outside feed, into facts | Tells the scheduler what is due |
| **Delivery** | policy, one for all targets | Turns `AlarmFired` into the fact `RecordAlarm {alarm_id, at}` for the target |

| The scheduler is given | It records |
|---|---|
| `ArmAlarm {target, alarm_id, at}` | `AlarmArmed`. An alarm that is set already is moved; if the instant is the same, no event is recorded |
| `CancelAlarm {target, alarm_id}` | `AlarmCancelled`; if it is not set, no event is recorded |
| `RecordAlarmDue {alarm_id, armed_at_sequence}`, the clock's fact | `AlarmFired {target, alarm_id, at}`, if the alarm is still as that event set it; else no event is recorded |

**Setting and cancelling are never refused** `[proposed]`. A missing instant or name, or a target that names no stream, is a
permanent failure of the sender: the event that led to it goes on the DLQ, with an alert. The target is a cover.

**Finding what is due.** The clock asks the list for the rows whose instant has passed, earliest first. It never reads
an event stream. Then it waits on the platform's timer until the next instant, but no longer than a pause that the platform may
set, a minute if it does not `[proposed]`. The pause covers a computer that slept, or a time that was changed. A new row
wakes the clock at once.

**Firing.** The clock's fact has a fixed id: the sequence of the event that set the alarm. Sent twice, by two copies of
the clock for instance, it is recorded once. Once the scheduler has answered, or says that its stream is over, the clock
deletes the row, if the row still holds the same sequence `[proposed]`. Without an answer it alerts, goes on with the
other rows, and tries that one again after the pause. `RecordAlarm` has the id of any handler's message, so the target
records it once. The correlation goes with the row, through to the target.

**Late, or again.** An alarm that comes due while nothing runs fires once at the next start. One that is set for a past
instant fires at the next look `[proposed]`: refusing it would lose the deadline whenever a policy was behind. One that
is set again after it fired is new, and fires again, even for the same instant `[proposed]`; the comparison makes that
harmless.

**When the target is over**, ended or deleted, nobody has to cancel its alarms: the late fact is logged and passed over
(the bus). The scheduler's own stream for that target stays, with the target's id in it, until someone deletes it.

**When the target does not take alarms**, because its aggregate was retired or never declared `RecordAlarm`, there is an alert,
and the alarm is passed over (Handlers). Otherwise a few such targets would stop the delivery for all. The cost: an author who
forgot the declaration loses those alarms, with an alert for each.

A target that takes alarms and fails for good holds up only its own. But when 128 targets do so, the bus suspends Delivery
as it does any handler, and no alarm reaches anybody until an operator resumes it.

**Sensitive data.** An alarm carries none, since a shred does not reach it. An alarm's name is not a person's name.

**Lyrics.** The clock may log a cheerful line at each firing, from a collection of lyrics that angzarr has permission to
use `[proposed]`.

## What the platform does for alarms
**A start time.** A policy that sets alarms, when it is renamed or added to an application with history, gets a start
time: a fixed date, the same at every start. It lies before the day the policy is added, by more than the longest
deadline. Without one the policy goes through the old events, and each old deadline fires at once, often before the
cancel that follows it.

**Two options of the bus.** A handler that was cut off and is not on a saved list hears nothing more until its stream's
next event. An order that nobody pays has none: the alarm was to cause it. So whoever uses alarms leaves the first
option on, and turns on the second. The scheduler runs without them too, at the platform's risk.

| Option | Where | Without it |
|---|---|---|
| **The unfinished list is saved**, as it is unless turned off | in the scheduler's program, and wherever the setting policies run or their events are recorded | A stop or a crash can lose an alarm at any step, with only a general warning at the next start |
| **Dead letters of transients put back by age** | where the setting policies run, and where Delivery runs | If the scheduler or a target is away for longer than a few tries, the event that led to the message waits for an operator |

**The list's storage.** The list has a file or connection of its own, never the event store's file (the store). Its
positions, which say how far it has read each stream, stand with the handler's records. They are backed up and moved
together: an empty table whose positions are at the end looks complete, and no alarm in it would ever fire. An export
does not hold the table. After a move, a loss, or a release that changes its columns, the platform gives the list **a new
name and backfills it**. Until that is done, alarms set earlier do not fire.

## Where it runs
Everything above holds embedded, without a broker, as it does distributed, and the author's code is the same.

- **From a file** *(planned)*: the supplied program contains the package, switched off. The file switches it on, and names the
  list's storage and the pause. So an application in Python alone has alarms.
- **By a Rust application:** it adds the package in code, and hands in the list's connection, the time with its timer,
  and a task for the clock.
- **Distributed** *(planned)*, the supplied program runs the scheduler's four components together `[proposed]`, and nothing else.

An alarm does not start a program that is closed.

## What it does not promise
- **Precision.** An alarm can be late, by the work ahead of it or while the program is closed. It can be early if the
  computer that worked out the instant and the one that runs the clock disagree about the time.
- **Order between alarms** of different targets.
- **Silence after a cancel** that crossed the firing, or that another handler sent than the one that set the alarm.
- **Repetition or calendars.** At each firing's event the policy sets the next alarm.

## Decisions
| Decision | Refused | Why |
|---|---|---|
| The clock is a small loop of our own | A library such as apalis or tokio-cron-scheduler; an outside cron | A library's own store would be a second record of the alarms. On our store, the query and the waiting would still be ours to write. The cost: the loop is ours to keep right |
| The list is kept | Rebuild it at each start | No start reads the history. The cost: its table needs care |
| A firing is known by the event that set the alarm `[proposed]` | By name and instant | The state would keep every instant ever reached. The cost: a policy that goes through old events fires old alarms again |

## Relies on
- **Bus**: *A failure*, *Put back by age*, *Stops and crashes*, *What the handler is given*; BUS-STUCK-002, BUS-RUN-005,
  BUS-ORDER-003.
- **Aggregates**: a repeat is known by its id, AGG-REPEAT-001; *Ended and deleted streams*, AGG-OVER-001.
- **Handlers**: *Reading a projector*, for storage of its own; *A new name, and the alias*.
- **Platform and transports**: *What the platform hands in*; *One process, or many*. Until the ingester is designed, the
  clock is an ordinary client on the platform's task.
- **Store**: *Choosing and moving the store*, for exports and a projector's own tables.
- **Code generation**: *What an author declares*, for a fact that any aggregate may take.
