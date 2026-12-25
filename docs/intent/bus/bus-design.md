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
rules are in the feature files, as `@BUS-...`. What `[proposed]`, `[open]`, `[inferred]` and *(planned)* mean stands there too.

## More words

| Word | Meaning here |
|---|---|
| **Handler** | A projector, policy or reactor. Two parts of angzarr follow the same rules without being handlers: what sends events to a broker, and each coordinator that follows the shreds. |
| **Position** | How far one handler has got on one stream. |
| **Behind** | Said of a handler whose position is not at the end of a stream, whatever the reason. |
| **Unfinished list** | The names of the streams that a handler still has to look at. It holds no events. |
| **DLQ** | Short for dead letter queue. Where the bus puts what a handler failed on, for whoever watches. |
| **Dead letter** | One entry in the DLQ: the event that failed, or a handler's delete that could not be done, with the cause. |

## How it works

**The idea.** The bus pushes events to a handler: in each stream one at a time, and the next only when the last one is
handled. It keeps no queue of events. The store holds them, and the handler has a position in each stream. The bus is
only told "something is new in this stream"; it looks where the handler stands, and gives it what comes next.

There is no central bus process. Each handler's coordinator does this for its own handler:

```mermaid
flowchart LR
  store[(Event store)] -->|"1: something is new in order-1"| list["Unfinished list:<br/>order-1, order-7"]
  list -->|"2: take a stream"| co["Coordinator,<br/>at work on order-1"]
  store -->|"3: the events after the position"| co
  co -->|"4: one event"| handler[Handler]
  handler -->|"5: its answer"| co
  co -->|"6: the new position"| pos[("Handler's records")]
```

1. **A stream has something new.** Its name is put on the **unfinished list**, once, however often it is told.
2. **The coordinator takes up** that stream. It works on a stream only once at a time, and on many streams side by side.
3. It reads the handler's **position** in the stream, and the events after it.
4. It gives the handler the **first** of them.
5. The handler answers: a change to its read model, or messages. The messages are sent, and their targets answer.
6. The event is **handled**, and the new position is saved. If there are more events, it goes on at 4. If not, the
   stream's name leaves the list.

**An example.** A projector stands at sequence 4 of order-1. Events 5 and 6 are recorded, one just after the other. The
name order-1 is on the list once. The coordinator gives event 5, saves position 5, gives event 6, saves position 6, and is
done. If event 5 fails, it goes on the DLQ, the position stays at 4, and event 6 is not given. When event 7 is recorded,
order-1 is on the list again, and the coordinator begins with event 5.

Everything else on this page is one of four questions about this loop: what puts a stream on the list, what the handler
is given, what happens when step 4 or 5 fails, and what is left of the list when the process stops.

### What puts a stream on the list
A commit in the same process, a gRPC message from the process that has the store, a message from a broker, an
operator's replay or backfill, and at a start the list that was saved. All say the same: look at this stream. None is
trusted to say where the handler stands; the position does. So a hint that comes twice, late or out of order does no
harm. With the name goes the last sequence heard of, so that an event recorded during the last step is not missed.

A **caller who waits** for a handler does not go through the list: the coordinator takes up that stream
for the caller next (below).

### What the handler is given
**The types it lists**, of the aggregates it follows. An event of another type is passed over: the position moves on
without a call. angzarr's own events are always given: a stream was deleted, a stream has ended, a subject
was shredded. What happens if the author wrote nothing for one, Code generation says.

**From where.** A stream that is new to a handler begins when it next has an event, or when an operator asks. It begins
at its first event, or at the first one since the handler's **start time**. That is a fixed date which the platform sets,
the same at every start. A handler that sends messages, publishes or acts on the outside gets one when it is added to an
application with history; without it, it would act on every old event `[proposed]`.

**When it counts as handled.** The handler has answered, and each message it sent was answered by its target; a delete is saved
for sending instead. So a later event's message cannot overtake an earlier one's. After each event the coordinator sees
to a caller who waits for that stream, if there is one. If something else moved the position meanwhile, the answer is not saved, and the
coordinator reads again.

**A short cut** `[proposed]`. An event often arrives with its content, and then step 3 need not read the store. This holds
only if nothing is at work on the stream, the position is directly before the event, and a projector's entry is at hand. Two
cases need care:
- The stream may have been deleted meanwhile. In the same store, the read of the position shows it. A handler
  elsewhere may still be given the event, and then the delete.
- A broker *(planned)* may bring an event in an old form, whose type the handler does not list. The store's copy is looked at
  before such an event is passed over.

### When it fails
**A failure.** A permanent failure puts the event on the DLQ at once. A transient is tried a few times with short pauses, and
then puts it there too. The platform sets the number and the pause once for the whole application; it is three tries unless the
platform says otherwise `[proposed]`. The dead letter raises an alert, and the coordinator leaves the stream. The position stays before the
failed event. A projector's entry that cannot be loaded is a failure of the event that needed it; the dead letter's
cause names the event on which the load failed `[proposed]`.

**What comes next.** The stream's next event finds the handler behind. The failed event is given first, then the
others in order. So the order holds, and an outage mends itself on every stream that goes on. A quiet stream stays
behind until an operator acts, or its dead letter is put back by age. An event that fails again counts on the same dead
letter, and alerts again `[proposed]`.

**One mechanism.** An operator has the same two ways to move things on:
- A **replay** puts a dead letter back on the bus, where its event takes the ordinary way (*The DLQ*).
- A **backfill** does the same for a stream that is behind, with or without a dead letter, or for all of them.

An operator who asks for one stream waits like any caller. Many streams take their ordinary place behind other work,
and each is reported as it ends. When the call ends, by a stop too, what has not begun is dropped; it is safe to ask
again `[proposed]`.

**A message to a stream that is over**, ended or deleted, was answered, and trying again would change nothing. So the event
counts as handled, and there is no dead letter. A command raises an alert that names it and the stream, and a fact is logged.

**Messages sent directly.** If one of several messages fails, only that one is tried again. If it still fails, the
event that led to it is the dead letter, not the message. The whole event is given to the handler later, and it may decide
anew. A message that its target recorded before is recognised by its id.

**When nothing could be given.** If something is away that the bus itself needs, no event has failed. The streams
wait, nothing goes on the DLQ, an operator is alerted, and the work goes on by itself when it is back (BUS-AWAY-001). After a few
quick tries there is an alert for each failed try to connect `[proposed]`. A broker is told "again later". What counts as away:
- the handler's own store, also if the database says that its file is damaged, or its business logic; for what
  sends to a broker, the broker. Then everything waits.
- the coordinator that keeps the events, or a sensitive value of one; or the key store, also if the platform never
  supplied one. Then only the events wait that need it, with what follows them in their streams. Behind a broker,
  many that wait can hold back other streams too.

A **target** that is away is different, since only some events send to it. Each of those goes on the DLQ after a
few tries. So it is when a target cannot fetch the message's sensitive values.

**A crash** is logic that ended without an answer, or an exception that nobody caught. If the coordinator lives on, that
was one try, as for any transient. If both share a process, both are gone: there is no dead letter and no alert, and the next
start tries again, from the saved list.

**A call given up** at its deadline may still be running.
- *In the application's own process*, no other call for that stream begins until it ends. So there is no second try,
  and the event goes on the DLQ at once.
- *In another process*, the bus cannot see whether it has ended. The next try may run beside it, so logic must stop
  when it is told that its call is over.

Logic that may hang, or bring its process down, belongs in a child process.

**Suspended** *(planned)*. An operator can stop a handler on one stream, or on all streams of one aggregate. The suspension holds
from the moment it is saved. Nothing is given or replayed there. The operator's answer names
calls that may still be running when the platform's time is up `[proposed]`.

**Resumed.** An operator's resume finds which streams are behind
and brings them up to date, those with a dead letter too `[proposed]`.

**Taken down by its own failures** (BUS-STUCK-006). When 128 streams of one handler are stopped now, each by a permanent
failure or a crash, something is wrong for all of them, most likely the release. The bus then suspends that handler on
every aggregate it follows, and alerts. All other handlers go on. The platform can set another number. It does not matter whether the handler or
the target of its message failed, so a healthy policy may go down because of its target. What does not
count is a failure that the logic itself reports as a transient, something that is away, or a call that ran out of time
`[proposed]`: an outage mends by itself. A stream counts until its failed event is handled.

It is a suspension like an operator's: it outlives a restart, and only an operator's resume ends it. After the resume
the streams with a dead letter are tried first, and only when that is done is the number looked at again `[proposed]`. If
the cause is still there, the handler goes down again. A few dead letters more than the number may be left by calls that were
already running.

### The DLQ
The bus owns its DLQ and manages it.

**What goes on it.** The event that a handler failed on goes there itself, with its stream, though the store still has it. With
it stand the handler, how often it failed, and when and why, the first time and the latest. Every handler has dead letters
of its own. A failed command or fact is never a dead letter: the event that led to it is. Only a handler's **delete** that
could not be done is one of its own, since the handler is past the event by then. Such a delete holds up no stream.

**When it leaves.** By itself, once it is handled: an event in the write that moves the position past it, a delete when its
target has done it. It also goes when its stream is deleted (Store). Afterwards only the log tells of the failure.

**Throwing one away** is something a broker offers, with its own tools. angzarr does not, and so neither does its own bus. An operator should not do it before a
release copes with the event: logic that treats it as a no-op, or an upcaster. The event is still in the store and its stream still
waits, but nothing shows that any more until the stream's next event has the failed one given again.

**Order stays.** With most brokers the queue goes on past a dead letter. Here the event is not taken out of its stream: the later events of that stream wait behind it, for that handler.

**Listing.** The list comes in pages: all dead letters, or those of one handler or one stream. Sensitive values are shown closed.

**Putting back** (a replay). An operator names one dead letter, all of one handler, or all of one stream. The bus gives the
handler the event once more, in order with all else that it missed on that stream; a delete is sent again. For each one the
operator is told that it was handled, that it failed again and why, or that the handler is suspended there and nothing
was tried. Those of one stream, here and in the list, are the dead letters of its events and the deletes sent because of its
events, not a delete sent to it `[proposed]`.

**Put back by age** (BUS-STUCK-005). A platform may set an age; none is set at first. The dead letter of a transient whose
last failure is that old is then put back by itself, again and again until it is handled. That of a permanent
failure never is. The bus looks for such dead letters from time to time, on the platform's clock.

**Two measurements** for each handler: how many dead letters it has, and how old the oldest is (Management).

**Behind a broker** *(planned)*, the DLQ is the broker's, and is managed with the broker's own tools; angzarr builds nothing around it.
How the order in a stream, and the answer "done" (*Transports*), go together with a broker's DLQ is `[open]`.

**A known gap.** A dead letter whose handler no longer exists can never be handled. Unless its stream is deleted, it
stays until handlers can be forgotten, which is planned (Management).

### A caller who waits
A call may name handlers of any kind and wait for their results.
1. Before the call's events are written, it tells each named handler's coordinator that a caller waits on the stream. This
   holds nothing up.
2. The events are written. The coordinator takes up that stream next, ahead of streams that nobody waits for. An earlier
   event that had failed is given first, as always.
3. Each handler's result goes to the caller, also if the event was handled before the coordinator came to the caller. It
   holds the entry, if the handler keeps one; the messages sent, as the handler decided them, each with what its target
   recorded if that is known yet; and whether a reactor found its act already done. Sensitive values in it are closed (not shown); who wants
   them looks them up `[proposed]`.

A handler that fails gives its error beside the others' results. One that is suspended or away gives it at once. If
the stream is deleted meanwhile, the caller is told that `[proposed]`. The wait covers a message that a handler sends
back to the same stream, and what the named handlers make of that. It does not cover a message to another stream. A
time limit ends the wait. A repeated call whose events were already handled is told so, without the earlier result.
Between processes it is the same, and no broker is part of it.

**What an operator sees.** The DLQ, its two measurements, and whether a handler is suspended or disconnected; and on asking,
which streams are behind.

## Stops and crashes

**The unfinished list is saved with every write** (BUS-RUN-005). The write that records an event, or deletes a stream,
also saves the stream's name for each handler. Both are saved or neither. The name is removed in the write that moves
the position or saves the dead letter, unless a later event was recorded meanwhile. So a stop and a crash leave the same
behind, and nothing is lost by either.

| | A handler in process | A handler over gRPC *(planned)* | What sends to a broker *(planned)* |
|---|---|---|---|
| Added to each write of events | One small row for each handler | The same | One row |
| Removed | With the position | By one small write, when the handler's coordinator says up to which sequence it is done | With its position |
| What it gains | What a stop or crash cut off goes on | The same; and what was recorded while it was away is given when it connects | What a stop or crash kept from the broker is sent |

angzarr does this by itself for the handlers in its own program; the platform names those in other processes
`[proposed]`. A name stays there until its handler comes, or the platform removes it. What a broker feeds is not on a
saved list, since the broker brings its events again; nor is what an operator had asked for.

**A platform may turn this off**, in every process that writes to that store. Then nothing of the list is saved, and
each start warns that streams may have been left behind; an operator can ask which.

**An orderly stop.** The bus works on for the time the platform allows, cuts off what still runs, and tells the platform
which streams are left.

**A start** goes on with the saved streams, and with no others. It also sends every saved
delete that has no dead letter `[proposed]`. One that fails there goes on the DLQ like any other. An event that ends the
whole process is met again at every start, until a corrected release: logic that copes with it, or an upcaster that reads it differently.

**What can be left behind without a dead letter:**
- what a second process on the same store recorded, until the next start;
- what was recorded before a handler was added, unless a broker still has it;
- what a broker dropped because of its age or amount;
- with the saving turned off: what a stop or a crash cut off, and what was recorded while a handler over gRPC was away,
  or cut off for falling behind.

It waits for the stream's next event, or for an operator. After a delete there is no next event.

## Transports

A transport carries events, turns them to and from bytes, keeps no positions and decides nothing. If its connection
breaks, it connects again until it succeeds, whatever the cause, a refused credential included. After a few quick tries
every failed one raises an alert `[proposed]`.

| | The in-process bus | A broker: NATS *(planned)* |
|---|---|---|
| Who uses it | A handler beside the store; or one in another process, over a gRPC connection *(planned)* | Handlers in other processes |
| How a handler hears | Each commit names its stream; over gRPC, the store's owner passes that on | A durable consumer for each handler, named by the platform |
| Events a handler missed while away | Given when it connects again, unless the saving of the list is turned off | Brought again, unless they are past the age or amount that the platform lets the broker keep |

**A broker must be durable** *(planned)*: it keeps an event for each handler until that handler's coordinator says "done",
within the limits of age and amount that the platform sets. NATS is the first, and RabbitMQ is next; others are added
as they are needed, and each passes the same shared tests.

**When a broker is told "done"** *(planned)*. "Done" means that the bus is now responsible: the event is handled, a dead letter is
saved for its stream, or the handler is suspended there. Otherwise the answer is "again later". There is one exception. A
copy too damaged to say which stream it is of is "done", with an alert, since bringing it again would not mend it.

## A handler asked again

A handler whose event was cut off by a crash or went on the DLQ is asked again, and may answer
differently. If it sends a message of the same type to the same target with other content, the first one stands. A
message to another target is new, and both stand. What makes a message the same is Aggregates'.

Only a delete that a handler sends is always saved, in the write that moves the position, and sent afterwards. One that
fails for good goes on the DLQ, and is sent again when it is put back.

## Decisions

| Decision | Refused | Why, and what it costs |
|---|---|---|
| On the DLQ after a few tries, and nothing tried by itself after it | Try for ever, more and more slowly | Waiting work needs saved notes, a schedule and limits of its own. A quiet stream stays behind until an operator acts, or its dead letter is put back by age. |
| The rejected event itself goes on the DLQ, though the store still has it | Only its name | Who watches sees the event and the cause in one place, as in a broker's own queue. The cost: it exists twice, and a copy that went to a broker or a monitoring tool stays there after a delete. |
| A dead letter leaves by itself once it is handled | A flag "processed", which an operator clears; a call to discard one; choosing by error code | Nobody has to tidy it. Discarding would not let the stream go on, since the event is still in the store. The cost: a repaired failure is only in the log. |
| The bus manages its DLQ, and a broker its own | A management service for dead letters, over every bus | A broker's tools do it already. The cost: an operator works with other tools behind a broker than on angzarr's own bus. |
| Dead letters of transients may be put back by age | Never; always | A quiet stream mends without an operator. After a long outage many come back together, and what fails for ever is tried for ever. |
| A failed event is given again before the next one, after a permanent failure too | Go on without it; or hold the stream until an operator acts, as Axon and Marten do | Going on would break the order. A corrected release mends busy streams by itself. Each new event asks for the failed one again. |
| 128 streams stopped by permanent failures or crashes take the handler down; outages never do | Never stop a handler; count every failure | One bad release cannot put an event of every stream on the DLQ, or repeat a wrong act without end. After an outage nobody is needed. The cost: once it is down, the good streams wait too, until an operator resumes it; and a failure that the logic calls a transient never counts. Axon and Marten draw the line elsewhere: in Axon a full queue, of 1,024 unless changed, makes one segment wait and try again by itself; Marten stops at 1,000 in the store, or at more than half of one batch and at least 20. |
| A position for each stream | One saved place for all events, read on from there, as Akka and Marten do | Order is kept within a stream only, so a stuck stream holds up no other. One place needs one order over all streams, which a shared database gives only with extra work. The cost: what a crash cut off has to be on the saved list `[proposed]` |
| Nothing searches for missed events at a start | Compare every stream | It would load everything just when everything restarts. |
| An event that ends the process waits for a corrected release, until events can be blanked (Store) | Suspend before the start; count the crashes and stop by itself | What is stored is never rewritten, and an aggregate loads the event again with the next command. The cost: the application stays down until the release. |
| A handler that a crash cut off is asked again | Save its messages first and send them afterwards (an outbox) | A policy decides from its saved event alone, and what joins several aggregates records its decision before a policy sends (Handlers). So the same message is sent again, and its id stops the repeat. The costs: a policy that a new release has changed meanwhile, or a refused command that is accepted the second time, leaves both messages standing; and a target that is away holds the whole source stream. |
| The unfinished list is saved with every write, unless the platform turns that off | Save it only at an orderly stop; save it only if the platform asks | Work goes on after a crash by itself, and one way serves a stop and a crash. The cost: a small row for each handler in every write. With the saving off, an orderly stop loses the list too. |
| The name is saved in the event's own write `[proposed]` | Save it before, in any storage | No crash falls between the two. Only the event store can hold it. |
| A handler in another process may do without a broker *(planned)* | Always a broker | The same bus and the same rules serve both. What is recorded while it is away waits on the saved list. |
| A resume looks for what is behind `[proposed]` | Go by the saved list | It works also where the list is not saved. The resume of a whole aggregate compares every stream of it, once. |
| Give one event in each call | Several in one book | A failure belongs to one event. Catching up takes more calls. |
| Read the store from the position | Sort arriving events in memory; a cache of decoded events | One way covers gaps, repeats and order. Each handler that is behind reads and decodes for itself. |
| Pass over a type the handler does not list | Give every event | Logic need not answer for what it does not follow. A release that lists more types is given them only from its position on. |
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
- **Management:** *Looking* and *Acting* (MANAGE-SEE-001, -003, MANAGE-MEASURE-001, MANAGE-REPLAY-001,
  MANAGE-BACKFILL-001).
- **Platform and transports:** *Business logic, wherever it is* (PLATFORM-FAIL-001); *Start and stop* (PLATFORM-STOP-001); *What
  the platform hands in* (PLATFORM-GIVEN-001).
- **Code generation:** *What an author declares*, for the types a handler lists.
- **NATS:** a durable consumer brings again what was not answered (JetStream documentation, Consumers).
