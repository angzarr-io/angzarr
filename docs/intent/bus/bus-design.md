---
parent: high-level-design
prefix: BUS
---
# The bus

## Purpose

The bus brings recorded events to the handlers that want them. One handler gets a stream's events one after the
other; different streams run side by side. The bus decides what a handler is given, in what order, and what happens
when it fails. Commands and facts do not travel by the bus: they go by a gRPC call to their target's coordinator.
The words, and what a transient and a permanent failure are, stand in the [high-level design](../../high-level-design.md). The
rules are in the feature files, as `@BUS-...`. What `[proposed]`, `[open]` and `[inferred]` mean stands there too.

## More words

| Word | Meaning here |
|---|---|
| **Handler** | A projector, policy, reactor or process manager. Two parts of angzarr follow the same rules without being handlers: what sends events to a broker, and each coordinator that follows the shreds. |
| **Position** | How far one handler has got on one stream. |
| **Behind** | Said of a handler whose position is not at the end of a stream, whatever the reason. |
| **Unfinished list** | The names of the streams that a handler still has to look at. It holds no events. |
| **Letter** | A saved note for an operator: which event or message failed, and why. |

## How it works

**The idea.** The bus pushes events to a handler: in each stream one at a time, and the next only when the last one is
handled. It keeps no queue of events. The store holds them, and the handler has a position in each stream. The bus is
only told "something is new in this stream"; it looks where the handler stands, and gives it what comes next.

There is no central bus process. Each handler's coordinator does this for its own handler:

```mermaid
flowchart LR
  store[(Event store)] -->|"1: something is new in order-1"| list["Unfinished list:<br/>order-1, order-7"]
  list -->|"2: take a stream"| turn["A turn on order-1"]
  store -->|"3: the events after the position"| turn
  turn -->|"4: one event"| handler[Handler]
  handler -->|"5: its answer"| turn
  turn -->|"6: the new position"| pos[("Handler's records")]
```

1. **A stream has something new.** Its name is put on the **unfinished list**, once, however often it is told.
2. **A turn begins** on that stream. A stream has one turn at a time; many streams have theirs side by side.
3. The turn reads the handler's **position** in the stream, and the events after it.
4. It gives the handler the **first** of them.
5. The handler answers: a change to its read model, or messages. The messages are sent, and their targets answer.
6. The event is **handled**, and the new position is saved. If there are more events, the turn goes on at 4. If not, the
   stream's name leaves the list.

**An example.** A projector stands at sequence 4 of order-1. Events 5 and 6 are recorded, one just after the other. The
name order-1 is on the list once. The turn gives event 5, saves position 5, gives event 6, saves position 6, and is
done. If event 5 fails, a letter is saved, the position stays at 4, and event 6 is not given. When event 7 is recorded,
order-1 is on the list again, and the turn begins with event 5.

Everything else on this page is one of four questions about this loop: what puts a stream on the list, what the handler
is given, what happens when step 4 or 5 fails, and what is left of the list when the process stops.

### What puts a stream on the list
A commit in the same process, a gRPC message from the process that has the store, a message from a broker, an
operator's replay or backfill, and at a start the list that was saved. All say the same: look at this stream. None is
trusted to say where the handler stands; the position does. So a hint that comes twice, late or out of order does no
harm. With the name goes the last sequence heard of, so that an event recorded during the turn's last step is not missed.

A **caller who waits** for a handler does not go through the list: his turn is the next free one on that stream (below).

### What the handler is given
**The types it lists**, of the aggregates it follows. An event of another type is passed over: the position moves on
without a call `[proposed]`. angzarr's own events are always given: a stream was deleted, a stream has ended, a subject
was shredded. What happens if the author wrote nothing for one, Code generation says.

**From where.** A stream that is new to a handler begins when it next has an event, or when an operator asks. It begins
at its first event, or at the first one since the handler's **start time**. That is a fixed date which the platform sets,
the same at every start. A handler that sends messages, publishes or acts on the outside gets one when it is added to an
application with history; without it, it would act on every old event `[proposed]`.

**When it counts as handled.** The handler has answered, and each message it sent was answered by its target or is saved
for sending. So a later event's message cannot overtake an earlier one's. After each event the turn makes way if a
caller is waiting for one. If something else moved the position meanwhile, the answer is not saved, and the turn reads
again.

**A short cut** `[proposed]`. An event often arrives with its content, and then step 3 need not read the store. This holds
only if a turn can begin at once, the position is directly before the event, and a projector's entry is at hand. Two
cases need care:
- The stream may have been deleted meanwhile. In the same store, the read of the position shows it. A handler
  elsewhere may still be given the event, and then the delete.
- A broker may bring an event in an old form, whose type the handler does not list. The store's copy is looked at
  before such an event is passed over.

### When it fails
**A failure.** A permanent failure leaves a letter at once. A transient is tried a few times with short pauses, and then leaves a
letter too. The platform sets the number and the pause once for the whole application; it is three tries unless the
platform says otherwise `[proposed]`. The letter raises an alert, and the turn ends. The position stays before the
failed event. A projector's entry that cannot be loaded is a failure of the event that needed it; the letter's
cause names the event on which the load failed `[proposed]`.

**What comes next.** The stream's next event finds the handler behind. The failed event is given first, then the
others in order. So the order holds, and an outage mends itself on every stream that goes on. A quiet stream stays
behind until an operator acts. An event that fails again counts on the same letter, which keeps the first cause and
the latest and alerts again `[proposed]`.

**One mechanism.** An operator has the same few ways to move things on:
- A **replay** puts a letter's event back on the bus, where it takes the ordinary way. If the position has passed the
  event, nothing is given.
- A **backfill** does the same for a stream that is behind, with or without a letter, or for all of them.
- A **skip** is different. It moves the position past one event for good, but never past a stream's deletion
  (Management). The later events of the stream then follow at once `[proposed]`. Messages of that event which were
  not delivered are never sent. A skip waits for the stream's turn. If the handler was given the event, did not
  answer in time, and may still be working on it, the skip does not wait for it, and the operator is told that the
  event may still take effect `[proposed]`. A skip may also name the event on which a load failed `[proposed]`.

An operator who asks for one stream waits like any caller. Many streams take their ordinary place behind other work,
and each is reported as it ends. When the call ends, by a stop too, what has not begun is dropped; it is safe to ask
again `[proposed]`.

**Put back by age** (BUS-STUCK-005). A platform may set an age; none is set at first. A letter of a transient whose
last failure is that old is then put back on the bus, again and again until its event or message is dealt with. That of a permanent
failure never is, nor that of a fact rejected for a shredded subject. The bus looks for such letters from time
to time, on the platform's clock.

**A letter is processed** when nothing is left that a replay could do. An event's letter is processed once the
position has passed the event, in whatever way. A message's letter is processed once the message was taken, was
skipped, or was refused for good because its stream is over `[proposed]`. Processed letters stay until an operator
deletes them. Which others may be deleted is Management's.

**Letters about a message.** Sometimes the handler is past the event and only a message failed. A replay then sends
that message again. This happens in four cases:
- a message in a message outbox, or a handler's delete, that failed;
- a refusal, brought back through the outbox, that the handler failed to take;
- a fact that needs the value of a shredded subject;
- a command to a stream that has ended or was deleted. This letter is processed from the start. A fact to such a
  stream leaves no letter: it is logged and passed over.

**Messages sent directly.** If one of several messages fails, only that one is tried again. If a letter is left, the
whole event is given to the handler later, and it may decide anew. A message that its target recorded before is
recognised by its id.

**When nothing could be given.** If something is away that the bus itself needs, no event has failed. The streams
wait, there is an alert for each failed try to connect, no letter is written, and the work goes on by itself when it
is back `[proposed]`. A broker is told "again later". What counts as away:
- the handler's own store, also if the database says that its file is damaged, or its business logic; for what
  sends to a broker, the broker. Then everything waits.
- the coordinator that keeps the events, or a sensitive value of one; or the key store, also if the platform never
  supplied one. Then only the events wait that need it, with what follows them in their streams. Behind a broker,
  many that wait can hold back other streams too.

A **target** that is away is different, since only some events send to it. Each of those leaves its letter after a
few tries. So it is when a target cannot fetch the message's sensitive values.

**A crash** is logic that ended without an answer, or an exception that nobody caught. If the coordinator lives on,
that was one try, as for any transient. If both share a process, both are gone: there is no letter and no alert, and the handler is behind.

**A call given up** at its deadline may still be running.
- *In the application's own process*, no other call for that stream begins until it ends. So there is no second try,
  and the letter comes at once `[proposed]`.
- *In another process*, the bus cannot see whether it has ended. The next try may run beside it, so logic must stop
  when it is told that its call is over.

Logic that may hang, or bring its process down, belongs in a child process.

**Suspended.** An operator can stop a handler on one stream, or on all streams of one aggregate. The suspension holds
from the moment it is saved. Nothing is given or replayed there, but a skip is possible. The operator's answer names
calls that may still be running when the platform's time is up `[proposed]`. The resume finds which streams are behind
and brings them up to date, those with a letter too `[proposed]`.

**Taken down by its own failures** (BUS-STUCK-006). When 128 streams of one handler are stopped now, each by a permanent
failure or a crash, something is wrong for all of them, most likely the release. The bus then suspends that handler on
every aggregate it follows, and alerts. All other handlers go on. The platform can set another number. What does not
count is a failure that the logic itself reports as a transient, something that is away, or a call that ran out of time
`[proposed]`: an outage mends by itself. A stream counts until its failed event is handled or skipped.

It is a suspension like an operator's: it outlives a restart, and only an operator's resume ends it. After the resume
the streams with a letter are tried first, and only when that is done is the number looked at again `[proposed]`. If
the cause is still there, the handler goes down again. A few letters more than the number may be left by calls that were
already running.

### A caller who waits
A call may name handlers of any kind and wait for their results.
1. Before the call's events are written, it asks each named handler's coordinator for a turn on the stream. This
   holds nothing up.
2. The events are written. The caller's turn is the next free one, ahead of streams that nobody waits for. An earlier
   event that had failed is given first, as in any turn.
3. Each handler's result goes to the caller, whichever turn produced it. Sensitive values in it are closed (not shown); who wants
   them looks them up `[proposed]`.

A handler that fails gives its error beside the others' results. One that is suspended or away gives it at once. If
the stream is deleted meanwhile, the caller is told that `[proposed]`. The wait covers a message that a handler sends
back to the same stream, and what the named handlers make of that. It does not cover a message to another stream. A
time limit ends the wait. A repeated call whose events were already handled is told so, without the earlier result.
Between processes it is the same, and no broker is part of it.

**What an operator sees.** Letters, and on asking, which streams are behind. A handler reports how many letters are
not processed, and whether it is suspended or disconnected.

## Stops and crashes

The unfinished list is kept in memory. A platform chooses how much of it outlives the process.

**An orderly stop.** The bus works on for the time the platform allows, cuts off what still runs, and tells the platform
which streams are left. Then each handler's coordinator saves its list in one write, with a mark that the list is
**complete**. It adds its names to any that are there already `[proposed]`. A list fed by a broker is not saved,
since the broker brings its events again.

**A start** goes on with the saved streams, and with no others. It first removes the mark, and the saved list too,
unless the list is written through `[proposed]`. It also sends every saved message that has no letter, a handler's
delete included, with or without a message outbox `[proposed]`. A message that fails there leaves a letter like any
other.

A start that finds no mark warns that streams may have been left behind; an operator can ask which. That is so
after a crash, or after a stop that could not save. A handler that has never run does not warn, nor does one that a
broker feeds. If two copies of a handler share a store, the mark of one hides the crash of the other `[proposed]`.

**Through a crash too** (BUS-RUN-005). A platform may have the list **written through**; this is off at first. The write
that records an event, or deletes a stream, then also saves the stream's name for each handler. Both are saved or
neither. The name is removed in the write that moves the position or saves the letter, unless a later event was
recorded meanwhile. After a crash, the start goes on with the names and warns that the stop was not orderly.

| | A handler in process | A handler over gRPC | What sends to a broker |
|---|---|---|---|
| Added to each write of events | One small row for each handler | The same | One row |
| Removed | With the position | By one small write, when the handler's coordinator says up to which sequence it is done | With its position |
| What it gains | What a crash cut off goes on | The same; and what was recorded while it was away is given when it connects | What a crash kept from the broker is sent |

Every process that writes to the store must have this turned on. The platform names the handlers for which it is done,
those in other processes too `[proposed]`. A name stays there until its handler comes, or the platform removes it. What
an operator had asked for is not on this list.

**What can be left behind without a letter:**
- what a crash cut off, in process;
- what was recorded while a handler over gRPC was away, or cut off for falling behind;
- what a second process on the same store recorded;
- what was recorded before a handler was added, unless a broker still has it;
- what a broker dropped because of its age or amount.

It waits for the stream's next event, or for an operator. After a delete there is no next event. A list written
through closes the first two gaps.

## Transports

A transport carries events, turns them to and from bytes, keeps no positions and decides nothing. If its connection
breaks, it connects again until it succeeds. After a few quick tries every failed one raises an alert, a refused
credential included `[proposed]`.

| | The in-process bus | A broker: NATS |
|---|---|---|
| Who uses it | A handler beside the store; or one in another process, over a gRPC connection | Handlers in other processes |
| How a handler hears | Each commit names its stream; over gRPC, the store's owner passes that on | A durable consumer for each handler, named by the platform |
| Events a handler missed while away | Not sent later, unless the list is written through | Brought again, unless they are past the age or amount that the platform lets the broker keep |

**A broker must be durable:** it keeps an event for each handler until that handler's coordinator says "done",
within the limits of age and amount that the platform sets. NATS is the first, and RabbitMQ is next; others are added
as they are needed, and each passes the same shared tests.

**When a broker is told "done".** "Done" means that the bus is now responsible: the event is handled, its stream's
letter is saved, or the handler is suspended there. Otherwise the answer is "again later". There is one exception. A
copy too damaged to say which stream it is of is "done", with an alert, since bringing it again would not mend it.

## The message outbox

Without an outbox, a handler whose event was cut off by a crash or left a letter is asked again, and may answer
differently. If it sends a message of the same type to the same target with other content, the first one stands. A
message to another target is new, and both stand. What makes a message the same is Aggregates'.

A platform may give a handler's coordinator a **message outbox**. The handler's messages are then saved in the write that
moves the position, and sent afterwards. The handler is not asked again. Messages to one target stream go one at a
time and in order. One that fails leaves a letter and stays unsent, and the next message to that target has it sent
first. An operator can replay or skip it.

## Decisions

| Decision | Refused | Why, and what it costs |
|---|---|---|
| A letter after a few tries, and nothing tried by itself after it | Try for ever, more and more slowly | Waiting work needs saved notes, a schedule and limits of its own. A quiet stream stays behind until an operator acts, or its letter is put back by age. |
| Letters of transients may be put back by age | Never; always | A quiet stream mends without an operator. After a long outage many come back together, and what fails for ever is tried for ever. |
| A failed event is given again before the next one, after a permanent failure too | Go on without it; or hold the stream until an operator acts, as Axon and Marten do | Going on would break the order. A corrected release mends busy streams by itself. Each new event asks for the failed one again. |
| 128 streams stopped by permanent failures or crashes take the handler down; outages never do | Never stop a handler; count every failure | One bad release cannot leave a letter for every stream, or repeat a wrong act without end. After an outage nobody is needed. The cost: once it is down, the good streams wait too, until an operator resumes it; and a failure that the logic calls a transient never counts. Axon and Marten draw the line elsewhere: in Axon a full queue, of 1,024 unless changed, makes one segment wait and try again by itself; Marten stops at 1,000 in the store, or at more than half of one batch and at least 20. |
| Nothing searches for missed events at a start | Compare every stream | It would load everything just when everything restarts. |
| In process, only an orderly stop saves the list, unless the platform wants more | Always save each event on its way; save nothing | Ordinary work writes nothing extra. What a crash cut off waits. |
| One unfinished list, saved at a stop or written through | A record of the stop, and an outbox around the bus, side by side | Both would name the same streams. |
| The name is saved in the event's own write `[proposed]` | Save it before, in any storage | No crash falls between the two. Only the event store can hold it. |
| A handler in another process may do without a broker | Always a broker | The same bus and the same rules serve both. What is recorded while it is away is not sent later, unless the list is written through. |
| A resume looks for what is behind `[proposed]` | Note each stream that waits | Nothing is written meanwhile. The resume of a whole aggregate compares every stream of it, once. |
| Give one event in each call | Several in one book | A failure belongs to one event. Catching up takes more calls. |
| Read the store from the position | Sort arriving events in memory; a cache of decoded events | One way covers gaps, repeats and order. Each handler that is behind reads and decodes for itself. |
| Pass over a type the handler does not list `[proposed]` | Give every event | Logic need not answer for what it does not follow. A release that lists more types is given them only from its position on. |
| Sent directly, a skip takes the whole event | Skip only the failed message | angzarr would have to remember what was skipped. A message with nothing wrong may never be sent. |
| In the application's own process, no second call while the first runs | Try again beside it; allow logic only in children | Two calls would overlap. A call that never ends holds its thread until a restart. |
| A caller goes first | A fair queue | The caller sees his own write soon. A program that calls without pause can starve other streams. |

## Relies on

- **Store:** *Writing* (STORE-KEEP-002, -003), for one write on the position read; *Reading* (STORE-READ-001); *When
  the store fails* (STORE-FAIL-001).
- **Aggregates:** *Repeats and conflicts* (AGG-REPEAT-001); *Failures* (AGG-FAIL-001); *Ended and deleted streams*
  (AGG-OVER-001).
- **Handlers:** *What each kind is asked, and answers* (HANDLER-SEND-001, HANDLER-REFUSED-001); *The entry*
  (HANDLER-ENTRY-002); *Deletes, ends and shreds* (HANDLER-DELETE-001, -002).
- **Sealing:** *The shred* (SEAL-SHRED-005); *The claim check* (SEAL-FETCH-001).
- **Management:** *Looking* and *Acting* (MANAGE-SEE-001, -003, MANAGE-REPLAY-001, MANAGE-SKIP-001,
  MANAGE-BACKFILL-001).
- **Platform and transports:** *Business logic, wherever it is* (PLATFORM-FAIL-001); *Start and stop* (PLATFORM-STOP-001); *What
  the platform hands in* (PLATFORM-GIVEN-001).
- **Code generation:** *What an author declares*, for the types a handler lists.
- **NATS:** a durable consumer brings again what was not answered (JetStream documentation, Consumers).
