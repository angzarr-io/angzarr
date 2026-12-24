---
parent: high-level-design
prefix: SCHED
---
# The scheduler

## Purpose
The scheduler lets an application wait for a time: "if no payment arrives within 15 minutes, cancel the order". It is a
**package of ordinary components** that angzarr brings, for whoever wants alarms. It uses only what any application may
use; angzarr's core and bus know nothing of it, and an application that does not want it has no table and no loop of it.
It does **not** decide what a passed time means (the target does), deliver or retry (the bus), or tell the time (the
host). The words stand in the [high-level design](../../high-level-design.md).

## More words
| Word | Meaning here |
|---|---|
| **Alarm** | A wish to be told once an instant is reached. It **fires** when the scheduler records that it was. |
| **Target** | The stream that is told, such as one order. |
| **Name** | What the author calls an alarm, such as `payment`. Unique within its target. |

## What the author does
**The deadline stands in the target's own event**, worked out by the aggregate from the time its command was accepted. A
policy passes it on as an alarm; when the alarm fires, the target compares. The names in the code are examples.

```rust
impl PaymentDeadlinePolicy for PaymentDeadline {                    // follows Order
    fn order_placed(&self, e: &OrderPlaced, ctx: &Context) -> Result<Outputs, Bug> {
        Ok(Outputs::of(ArmAlarm { target: ctx.stream().to_text(), alarm_id: "payment".into(), at: e.pay_by }))
    }                                                               // the same for an event that moves the deadline
    fn order_paid(&self, _: &OrderPaid, ctx: &Context) -> Result<Outputs, Bug> {
        Ok(Outputs::of(CancelAlarm { target: ctx.stream().to_text(), alarm_id: "payment".into() }))
    }
}
impl OrderFacts for Order {
    fn record_alarm(&self, fact: &RecordAlarm, state: &OrderState) -> Result<Events, Bug> {
        let due = state.awaiting_payment && fact.alarm_id == "payment" && fact.at == state.pay_by;
        Ok(if due { Events::of(OrderCancelled {}) } else { Events::none() })
    }
}
```
```python
class PaymentDeadline(PaymentDeadlinePolicy):                       # follows Order
    def order_placed(self, e: OrderPlaced, ctx):
        return [ArmAlarm(target=ctx.stream.to_text(), alarm_id="payment", at=e.pay_by)]
    def order_paid(self, e: OrderPaid, ctx):
        return [CancelAlarm(target=ctx.stream.to_text(), alarm_id="payment")]
class Order(OrderAggregate):
    def record_alarm(self, fact: RecordAlarm, state: OrderState):
        if state.awaiting_payment and fact.alarm_id == "payment" and fact.at == state.pay_by:
            return [OrderCancelled()]
        return []                                                   # an empty answer; None would be a failure
```

**The target always checks its state and the instant.** A cancel can cross a firing, and so can a move: a customer is
given until 13:00, and the alarm for 12:15 fires before the new one arrives. Without the comparison the order would be
cancelled too early.

## How it works
```mermaid
flowchart LR
  pol[Author's policy] -->|"set, cancel"| agg[Scheduler aggregate]
  agg -->|events| list[(The list)]
  time[Host's time] --> clock[Clock]
  list <--> clock
  clock -->|"fact: due"| agg
  agg -->|"AlarmFired"| del[Delivery]
  del -->|"fact: RecordAlarm"| target[Target]
```

| Piece | Kind of component | What it does |
|---|---|---|
| **Scheduler** | aggregate | One stream for each target. Its root is computed from the target's text, as from any business key. Its state is the alarms that are set |
| **The list** | projector with its own storage | The read model of all alarms that are set, sorted by instant. One row for each: target, name, instant, correlation, and the sequence of the event that set it |
| **The clock** | ingester: it turns time, an outside feed, into facts | Tells the scheduler what is due, and removes the rows it has an answer for |
| **Delivery** | policy, one for all targets | Turns `AlarmFired` into the fact `RecordAlarm {alarm_id, at}` for the target |

| The scheduler is given | It records |
|---|---|
| `ArmAlarm {target, alarm_id, at}`, the target as text: `order/<uuid>` | `AlarmArmed`. An alarm that is set already is moved to the new instant; if the instant is the same, no event is recorded |
| `CancelAlarm {target, alarm_id}` | `AlarmCancelled`; if it is not set, no event is recorded |
| `CancelAllAlarms {target}` `[proposed]` | `AlarmCancelled` for each alarm that is set; if none is, no event is recorded |
| `RecordAlarmDue {alarm_id, armed_at_sequence}`, the clock's fact | `AlarmFired`, if the alarm is still as that event set it; else no event is recorded |

Setting and cancelling are never refused. A missing instant, an unreadable target or a missing name is the sender's bug,
with a letter and an alert.

**Finding what is due.** The clock asks the list for the rows whose instant has passed, earliest first, by an index. It
reads no event stream, at a start or later. One look goes once through all due rows, in batches, each behind the last.
Then the clock waits on the host's timer until the next instant **after now**, but no longer than the host's longest
pause, a minute unless it says otherwise `[proposed]`; that covers a computer that slept or a time that was changed. A
new row wakes it at once.

**Firing.** The clock's fact has a fixed id: the sequence of the event that set the alarm. Sent twice, it is recorded
once. Once the scheduler has answered, or says that its stream is ended or deleted, the clock deletes the row, if the
row still holds the same sequence `[proposed]`. If there is no answer, it alerts, goes on with the others, and tries
that one again after the longest pause. `RecordAlarm` has the id of any handler's message, so the target records it
once. The correlation goes with the row, through to the target.

**Late.** An alarm that comes due while nothing runs fires once at the next start. One that is set for a past instant
fires at the next look `[proposed]`: refusing it would lose the deadline whenever a policy was behind.

**Set again after it fired**, an alarm is new, even for the same instant, and fires again `[proposed]`. The target's
comparison makes that harmless.

**A policy that sets alarms, when it is added or renamed, gets a start time**, set back from now by a little more than
its longest deadline. Without one it goes through the old events, and each old deadline fires at once, often before the
cancel that follows it.

**An ended or deleted target** refuses `RecordAlarm`, which leaves a letter that can only be deleted. So the policy that
sets alarms also answers the end and the delete of its stream, with one `CancelAllAlarms`. In a delete build it may
instead send a delete of the scheduler's stream for that target, and pass over the refusal if there is none; otherwise
that stream stays, with the target's id in it. The list drops its rows when the scheduler's stream is ended, as when it
is deleted.

**The list's table and its places** (how far it has read each stream) live and move together: in one backup, on one
move. An empty table whose places are at the end looks complete, and no alarm in it would ever fire. An export of a
store does not hold the table. After a move without it, a loss, or a release that changes its columns, the host gives
the list **a new name, and backfills it**: that reads the scheduler's streams once. Until it is done, alarms set earlier
do not fire.

**Sensitive data.** An alarm carries none, since a shred does not look here; a name is not a person's name or address.

**Not for signs of life.** A deadline moved at each heartbeat records two events each time. Keep in memory who is alive,
and record who went silent.

**Lyrics.** Optional, off the core path: each firing may log a cheerful line taken from a collection of lyrics that
angzarr has permission to use; without the collection, nothing.

## What to turn on with alarms
A handler that was cut off hears nothing more until its stream's next event. For an order that nobody pays there is
none: the alarm was to cause it. Two options of the host cure this. Both are off unless it turns them on, and whoever
uses alarms turns on both. The scheduler starts without them too: what a crash loses is the host's to accept. The first
costs one small row for each handler at each write.

| Option (the bus) | Where | Without it |
|---|---|---|
| **The unfinished list written through** | in the scheduler's program, and in every process that records the events at which alarms are set or that runs those policies | After a crash an alarm may never have been set, never have entered the list, or have fired without its target being told. The next start gives only a general warning, and an operator must backfill |
| **Letters of transients put back by age** | where the setting policies run, and where Delivery runs | While the scheduler or a target is away for longer than a few tries, each `ArmAlarm`, `CancelAlarm` or `RecordAlarm` ends as a letter, and waits for an operator to replay it |

## Where it runs
**In one process**, with SQLite and no broker, everything above holds, and so it does distributed; the author's code is
the same. There is one shell (Host and transports), driven in two ways:

- **From a file:** the supplied program contains the package, switched off. The file switches it on, and names the
  list's storage and the longest pause. So an application in Python alone has alarms; its policies and aggregates are
  children.
- **By a Rust application:** it adds the package in code, and hands in the list's connection, the time with its timer,
  and a task for the clock. If it has a loop of its own, it calls the clock's single look instead, and is told when the
  next is due.

**The list has a file or connection of its own**, not the event store's `[open: Store]`.

**Distributed**, the supplied program runs with only the scheduler switched on, its four components together
`[proposed]`, and is connected to the coordinators of the targets.

**An orderly stop** ends the clock first; it has nothing to save. The bus finishes or saves the rest.

**A program that is mostly closed** is not started by an alarm. At the next start the clock may be ahead of a cancel or
a move that is still to come; the target's check covers both. A host that wants to be woken in time asks the list for
the next instant, and gives it to the operating system.

**Two copies** of the clock do no harm: the same fact has the same id. Two copies of the whole package are the host's to
prevent, as with any handler.

**In a test** the host's time stands still until it is moved: place an order, move the time by 15 minutes, look once,
see the order cancelled. Nothing sleeps.

## What it does not promise
- **Precision.** Late by the work ahead and by the time the program was closed. Early by no more than the difference
  between the computer that worked out the instant and the one that runs the clock, or a jump of the host's time.
- **Order between alarms** of different targets.
- **Silence after a cancel** that crossed the firing, or that another handler sent than the one that set the alarm.
- **Repetition or calendars.** At each firing's event the policy sets the next one.
- **A timeout inside a process manager:** it takes only events, so its alarm goes to an aggregate that it follows, and
  one that belongs to no aggregate needs one.

## Decisions
| Decision | Refused | Why |
|---|---|---|
| A kept list | Rebuild it at each start | No start reads the history. The cost: its table needs care |
| The clock deletes the row it has an answer for `[proposed]` | Wait until the projector has; an event for a fact that does not fit | A row that is wrongly there goes by itself. The cost: two parts of one package write to the list |
| A firing is known by the event that set the alarm `[proposed]` | By name and instant | The state would keep every instant ever reached. The cost: a renamed policy can fire old alarms again, unless it has a start time |
| Cancelling all alarms is a command of its own `[proposed]` | A `CancelAlarm` without a name | A forgotten name would cancel everything |
| The clock is a small loop of our own over the list | apalis, with its stores or a backend of our own; tokio-cron-scheduler; an outside cron | A library's own store would be a second record of the alarms, and with a backend of ours the query, the wait and the wake-up would still be ours to write. The timer beneath is that of the host's runtime. The cost: the loop is ours to keep right |
| No refusals `[proposed]` | Refuse a bad alarm | Each policy would need a function for what is only a bug. The cost: the generator warns that the command can never be refused |

## Relies on
- **Bus**: a letter after a few tries (*A failure*, BUS-STUCK-002); a list of unfinished streams that outlives a crash
  (*Through a crash too*); letters put back by age (*Put back by age*); a start time for a new handler (*Who wants an
  event*).
- **Aggregates**: an id counts within one stream, and a repeat is known by it (*Repeats and conflicts*, AGG-REPEAT-001);
  a target is written as text (*A cover as text*); a stream that is over refuses a fact (AGG-OVER-001).
- **Handlers**: a projector with storage of its own (*Reading a projector*); the id of a message, and a fact that
  several aggregates take, whose cover names which (*What each kind is asked, and answers*) `[proposed]`; a new name and
  a backfill (*A new name, and the alias*); being told of a delete or an end.
- **Host and transports**: the one shell and its file (*One process, or many*); tasks and time (*What the host hands
  in*); the correlation and the time that come with each message (*Business logic, wherever it is*). The ingester is not
  designed yet; until it is, the clock is an ordinary client that runs on the host's task.
- **Store**: what an export holds (*Choosing and moving the store*), and whether a projector's own table may stand in
  the event store's file `[open]`.
- **Code generation**: a stream's root computed from a text field; a fact that any aggregate may list as its own
  `[proposed]`.
