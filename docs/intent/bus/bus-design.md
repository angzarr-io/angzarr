---
parent: high-level-design
prefix: BUS
---
# The bus

## Purpose

The bus brings recorded events to the handlers that want them ([publish-subscribe](../../prior-art.md#publish-subscribe)). One handler gets a stream's events one after the
other; different streams run side by side (a [sequential convoy](../../prior-art.md#sequential-convoy)). The bus decides what a handler is given, in what order, and what happens
when it fails. This is the **event bus**. Commands and facts go to one aggregate instead: handed over inside a program, or by a gRPC call
([Platform, *Transports*](../platform/platform-design.md#transports)).
The words, and what a transient and a permanent failure are, stand in the [high-level design](../../high-level-design.md). The
rules are in the feature files, as `@BUS-...`. What `[proposed]`, `[open]`, `[inferred]` and *(planned)* mean stands there too.

## More words

| Word | Meaning here |
|---|---|
| **Handler** | A projector, policy or reactor. Two parts of angzarr follow the same rules without being handlers: what sends events to a broker, and each coordinator that follows the shreds. |
| **Position** | How far one handler has got on one stream. |
| **Behind** | Said of a handler whose position is not at the end of a stream, whatever the reason. |
| **DLQ** | Short for [dead letter queue](../../prior-art.md#dead-letter-queue). Where the bus puts what a handler failed on, for whoever watches. |
| **Dead letter** | One entry in the DLQ: an event that failed for good, with the cause. |
| **Outbox** | A small table beside the events. An entry in it says that one handler, or the broker, has not had that event yet ([transactional outbox](../../prior-art.md#transactional-outbox)). |

## How it works

**The idea.** The bus pushes events to a handler: in each stream one at a time, and the next only when the last one is
handled. An event comes with its message, and the handler is given that. The event store is read only for a **gap**: when the message that
arrives is later than the one the handler needs next. Reading it for every event would swamp the store as handlers and
events grow.

There is no central bus process. Each handler's coordinator does this for its own handler. It keeps the handler's position,
suspensions and dead letters in a local store of its own. That is another role than the event store's, though in one program both may
be tables of one database:

```mermaid
flowchart LR
  bus["Bus"] -->|"1: event 5 of order-1"| co["Handler's coordinator"]
  pos[("Coordinator's<br/>local store")] -->|"2: position, suspended or not"| co
  store[("Event store")] -.->|"3: only for a gap"| co
  co -->|"4: one event"| handler[Handler]
  handler -->|"5: its answer"| co
  co -->|"6: the new position"| pos
```

1. **An event arrives.** Each copy of a coordinator works on a stream only once at a time, and on many streams side by side.
2. It reads the handler's **position** in that stream, and whether the handler is suspended there. It does so every time, from its local
   store, since several consumers may share the work of one handler ([competing consumers](../../prior-art.md#competing-consumers)).
3. It compares the event with the position:
   - it is the next one: go on;
   - the handler is past it: a repeat, which is answered as done and not given again;
   - it is later than the next one: a gap. The missing events are read from the event store and go first.
4. It gives the handler the event.
5. The handler answers: that it is done, or with messages. The messages are sent, and their targets answer.
6. The event is **handled**, and the new position is saved.

**An example.** A projector stands at sequence 4 of order-1. Event 5 arrives and is given. Events 6 and 7 are recorded meanwhile, and the
bus holds them. Event 5 is handled, then 6 and 7 follow, and the event store was not read at all. Had event 5 failed, it would go on
the DLQ, the position would stay at 4, and 6 and 7 would not be given. When event 8 arrives, the coordinator sees the gap, reads 5 to 7
from the event store, and gives 5, 6, 7 and 8.

Everything else on this page is one of four questions about this loop: what sets it going, what the handler
is given, what happens when step 4 or 5 fails, and what is left when the process stops.

### What sets it going
What a save in the same process answers (*The outbox*), a gRPC message from the process that has the store, or a message from a broker, each with its
events; an operator's replay or backfill; or, at the program's start, an entry in the outbox. None is
trusted to say where the handler stands; the position does. So an event that comes twice, late or out of order does no
harm.

**While the handler is busy** with a stream, that stream's later events stay with the bus. A broker keeps them itself, and
angzarr holds no copy. The in-process bus keeps them in memory, up to a limit; past it, it drops them, and they are read later as a
gap. It lets go of them too when the event before them goes on the DLQ. None is lost: the event store has them, and their entries in the outbox stay.

**Several copies of a handler** share its events, and no stream belongs to a copy. That takes a broker, and one store for the handler's records that all of them reach. What a copy did is saved only if
the position still stands where that copy read it. So if two work on one event, the first to finish is saved; the other drops
its work and its answer, a failure included, and goes on from the new position. If one is given event 6 while another is still at 5, it finds a gap, reads 5
and handles both. What is saved stays whole and in order. What can happen twice, or late, is what angzarr does not save:
- a projector's rows, so it writes them on condition that the sequence it saved for the stream is lower than the event's, in one transaction with it;
- a reactor's act outside, so the copy that means to act records its start first, and the other leaves the event to it (Handlers);
- a message, which its target knows by its id. A refused command left nothing there, so a handler fed by a broker notes that it
  compensates before it does, and looks for the compensation where it finds that note (Handlers).

A **caller who waits** for a handler has that stream taken up next (below).

### What the handler is given
**Every event of the aggregates it follows.** The coordinator does not know which types the author named. The generated code
passes over the others: it answers that there is nothing to do, and the position moves on. The author's code sees only the types
it names, and angzarr's own events, which are always given: a stream was deleted, a stream has ended, a subject
was shredded. What happens if the author wrote nothing for one, Code generation says.

**From where.** A stream that is new to a handler begins when it next has an event, or when an operator asks. It begins
at its first event, so a new handler acts on history too. The platform can give a policy or a reactor that must not a **start
time** of its own, a fixed date, the same at every start; then a stream begins at the first event recorded at that date or
after it. A projector has none: it needs the whole history.

**Warning.** Give a start time before the handler first runs. Given later, a stream whose very first event for that handler is
on the DLQ, and older than the start time, counts as new: that event is passed over, and is never handled. Its dead letter
disappears once a later event of the stream is handled. Nothing prevents it.

**When it counts as handled.** The handler has answered, and each message it sent was answered by its target, a
delete too. So a later event's message cannot overtake an earlier one's. After each event the coordinator sees
to a caller who waits for that stream, if there is one. If something else moved the position meanwhile, the answer is not saved, and the
coordinator looks at the position again.

**Two cases to know** of an event that comes with its message:
- Its stream may have been deleted meanwhile. The handler may still be given the event, and then the delete.
- A broker may bring an event in an old form. It is brought to its current form before the handler is given it `[proposed]`.

### When it fails
**A failure.** The same holds for the handler's own failure and for that of the target of a message that it sent:

| The failure | What follows |
|---|---|
| Permanent | The event is a dead letter at once |
| One that may pass: the logic or the target says "unavailable", gives no answer in time, loses its race, or does not let angzarr's program in | The event stays with the bus, and is tried until it is handled. It is never a dead letter |
| A crash | It is tried again likewise, but counted. After 16 crashes on the event, or the number that the platform sets for the whole application, about 30 minutes with the pauses below, it is a dead letter. With 0 it never is |

While it waits, the coordinator has left the stream, and the position stays before the failed event. The log tells of each failed try, and from the third on as an alert `[proposed]`. A dead letter raises an alert of its own.

**The pauses** ([retry](../../prior-art.md#retry)): 1 second at first, each 1.6 times the last, at most 10 minutes, without an end. Up to a fifth is taken off each at random, so that streams which failed together do not
come back together. They are the platform's to change, and begin anew once the event is handled. A stream that waits keeps none of the few places of its handler, so it holds up no other. The pause and the count of crashes are in memory: each copy has its own, and a restart begins anew.

**A new event of the stream** has the failed one tried at once, for it may be the repair that brings it. There are two exceptions: after a crash it waits for the pause, or a busy stream would use up its 16 crashes within seconds;
and so it does while a reactor's act may still be going on (Handlers). That is the same in the program and behind a broker.

**After a dead letter** nothing tries the event by itself. The stream's next event finds the handler behind. That is a gap like any other: the failed event is given first, then the
others in order. So the order holds, and a corrected release mends every stream that goes on. A quiet stream stays
behind until an operator acts; or, if later events wait behind the failed one, until the program's next start (*The outbox*). An event that is given again
is an event like any other: what may pass is tried until it is handled, and its crashes are counted from nothing. If it fails for good again, that is a new dead letter, with a new alert.

**One mechanism.** An operator has the same two ways to move things on:
- A **replay** puts a dead letter back on the bus, where its event takes the ordinary way. Once that is handled, what waits behind it follows (*The DLQ*).
- A **backfill** does the same for a stream that is behind, with or without a dead letter, or for all of them.

An operator who has one stream brought up to date waits like any caller. Many streams take their ordinary place behind other work,
and of a backfill each is reported as it ends. A stream whose target is away is reported as such, with what is away and why, and the others go on `[proposed]`. When the call ends, by a stop too, what has not begun is dropped; it is safe to ask
again.

**A message to a stream that is over** (BUS-STUCK-008), ended or deleted, is a mistake of whoever sent it, and trying again would change nothing. So the event
that led to it is a dead letter at once, and alerts: for a command, a fact and a compensation alike. But nothing waits behind it. A dead letter holds up what follows
for the sake of the order, and a stream that takes nothing has none to keep. So the handler goes on with its stream's next event, once the other messages of the answer
are taken. If one of those fails for another reason, that holds the event as always. There is one dead letter for the event and the handler, whose reasons name each
such stream; it holds no copy of a message. A stream that never existed is not over: its first message starts it, and the aggregate's logic decides. **Warning.** So a fact with a
wrong root starts a new stream, unless its aggregate checks for that.

**A missing earlier event**, absent though a later one was recorded, is damage to the event store, not a failure of the handler. An operator is
alerted, with the stream and the event's place in it, there is no dead letter, and the stream waits until the store is repaired. Then it goes on
by itself, but the application reports the damage until it is restarted (Store).

An event that the bus was told of and that the store does not show, with nothing after it, proves no loss: a copy of the store may be behind. The stream waits and is tried again, with no dead
letter, and is reported as any stream that is held; the store is not reported as damaged. So a loss at the very end of a stream is not
told from this.

**Messages sent directly.** The messages of one answer have no order among them. If one fails, the others are sent all the same, and
only that one is tried again. Only a delete goes last, once the others are answered. If a message still fails, the
event that led to it is the dead letter, not the message. If its target is away, the event waits. The whole event is given to the handler later, and it may decide
anew. A message that its target recorded before is recognised by its id.

**A chain without end.** Handlers whose messages lead back to each other would go on forever. So each message has a
[hop count](../../prior-art.md#hop-count): 0 for a client's or one from outside, and one more than its cause's for one that a
handler sends. A message that would be more than 100 hops from the beginning is not sent, nor is the rest of that answer. The
event that led to it goes on the DLQ at once, as after any permanent failure, with a reason that names the limit
and the message's type, and an operator is alerted. The platform can set another limit, one for the whole application, as with the number of crashes.
It holds for commands, facts and deletes, and for what a handler answers to a refusal.
- That event's stream waits, for that handler, until the logic is repaired or the limit raised, and the event is given again.
- What the chain recorded before stands. So does what a reactor did outside for that last event, since it acts before it answers.
- **Warning.** The limit bounds how long a chain is, not how many messages it sends. Handlers that send two for each event may
  double them at each hop.
- The count goes with a message to another process, a delete included.
- An alarm that goes off begins a new count, since the scheduler's clock tells of it as a client does. So one that sets itself
  again and again is never stopped (Scheduler).

**When something is away** that an event needs, the event has not failed. Its stream waits, nothing goes on the
DLQ, an operator is alerted, and the work goes on by itself when it is back (BUS-AWAY-001). After a few
quick tries there is an alert for each failed try to connect. A broker is told "again later". What counts as away:
- the handler's own store, also if the database says that its file is damaged, or its business logic; for what
  sends to a broker, the broker. Then everything waits.
- the coordinator that keeps the events, or a sensitive value of one; the upcaster, for an event in an old form; or the key
  store, also if the platform never supplied one. Then only the events wait that need it, with what follows them in their
  streams. Behind a broker, many that wait can hold back other streams too.
- the target of a message, if its logic was not given the message: it cannot be reached, is stopping, has too much to do, or
  its business logic cannot be reached. Then only the events wait that send to it, with what follows them in their streams.

**How long it waits.** As long as it takes, with the pauses above. Each time the handler is asked again; what other targets recorded
before is known by its id. So a restart or a peak at the target leaves no dead letter.
- Whoever makes the connection to a target gives it a short time to connect in, less than a call may take. A machine that is
  gone answers nothing: without that limit the call runs out of its time.
- A target that was given the message is not away, whatever becomes of it: that is a failure as above, and only its crashes count. They stay counted while the target is away, so a command that brings its target down each time is given up
  after as many crashes as are allowed.
- Logic that a program drops as it ends, a handler's own or a target's, is judged alike `[proposed]`: before it began it was
  given nothing and is away; once it had begun it broke off, which is one crash, since it may have done half of its work.
- A target that cannot fetch the message's sensitive values *(planned)* has failed on it.
- If another message of the same answer failed for good, the event goes on the DLQ at once all the same.
- The cost: a target that is gone for good, or always too busy, shows only in the alerts. Its streams wait until a release sends
  elsewhere, or until they are deleted. And a handler with two targets holds back the stream for both.

**A crash** is logic that ended without an answer, or an exception that nobody caught. If the coordinator lives on, that
is counted. So it is when a call to another process breaks off after the event was sent, for nobody can tell the two apart; while the logic is then
away, nothing more is counted. If both share a process, both are gone: there is no dead letter and no alert, and the
event is given again as after any crash (*Stops and crashes*).

**If several events were open** in a process of its own that ended, nobody can see which of them ended it. So none counts: an alert names them all, and each is given again after its pause, like any other. Only an event that was open alone counts.
The cost: where a handler is always busy, the event that ends its process may never be alone. It is then tried on, and only the alert tells.

**Each crash is reported** through OpenTelemetry, from the first on, so an operator hears of it long before the 16th (Management).

**Warning.** So an event that makes a handler bring the whole program down does so again at every start, until a
corrected release runs. Nothing else in that program works meanwhile. In a program that is built to end at a panic, any
panic of a handler does this. Nothing prevents it, and it is seen at once. In a process of its own, only that process goes down:
the event is a dead letter after its crashes, and everything else goes on.

**When business code crashes**, angzarr's library catches the panic, answers for it with a reason of its own, and reports it by OpenTelemetry (Management); the program lives on. That holds for a handler's event and for an aggregate's command or fact alike. Not to catch it would end nothing: tokio, on which the program runs, keeps it alive all the same. But the caller would see
a broken connection and no more, and could not tell a mistake in the code from the network, so neither the count of an event's crashes nor the alert would work. An author who wants the program to end instead sets `panic = "abort"` in his own Cargo.toml: every other call under way breaks off with it, and whoever runs the program, such as Kubernetes, starts it again and counts that ([for authors](../../embedded/configuration.md#when-your-code-fails-or-crashes)).

**A call given up** at its deadline may still be running.
- *In the application's own process*, no other call for that stream begins until it ends. The event waits so long,
  and is then tried again.
- *In another process*, the bus cannot see whether it has ended. The next try may run beside it, so logic must stop
  when it is told that its call is over.

Logic that may hang, or bring its process down, belongs in a process of its own, such as a child.

**Suspended** *(planned)*. An operator can stop a handler on one stream, or on all streams of one aggregate. The suspension holds
from the moment it is saved. Nothing is given or replayed there.

**Resumed.** A resume looks for nothing. The handler takes up what it missed on a stream when that stream next has an event,
when the program next starts, or when an operator has it brought up to date. On a store that other copies use, the look for what a copy left finds the streams that wait too, so they go on by themselves (*The outbox*).

**Taken down by its own failures** (BUS-STUCK-006). When 128 streams of one handler are stopped now, each by a permanent
failure or a crash, something is wrong for all of them, most likely the release. The bus then suspends that handler on
every aggregate it follows (a [circuit breaker](../../prior-art.md#circuit-breaker)), and alerts. All other handlers go on. The platform can set another number. It does not matter whether the handler or
the target of its message failed, so a healthy policy may go down because of its target. What does not
count is a failure that the logic itself reports as a transient, something that is away, or a call that ran out of time: an outage mends by itself. A stream counts while its failed event is on the DLQ, so one on which the handler crashes counts only once that has come 16 times. One that was deleted does not count, even if the delete is what the handler failed on; nor does a dead letter that a message to a stream that is over left, since it stops nothing.

It is a suspension like an operator's: it outlives a restart, and only an operator's resume ends it. If
the cause is still there, the handler goes down again. Only streams stopped since the resume count then, since the old dead letters are still there. A few dead letters more than the number may be left by calls that were
already running.

### The DLQ
The bus owns its DLQ and manages it.

**What goes on it.** The event that a handler failed on goes there itself, with its stream, though the store still has it. With
it stand the handler, and when and why it failed. Why is a list, also of one reason; each reason stands by itself. Every handler has dead letters
of its own. A failed command, fact or delete is never a dead letter: the event that led to it is. An ingester's dead letter holds the fact, with its feed, since nothing else has it.

**When it leaves**. As soon as its event is given again, whatever brings that about: the stream's next event, a start, a backfill or an operator. It also goes when its stream is deleted (Store): with the events where the handler's records are beside them, else as soon as its coordinator hears of the delete. And it goes when an operator throws it out. Afterwards only the log tells of the failure.

**How that survives a crash**. The dead letter is one row in the handler's records. As its event is given again, a mark on the row takes it off the list and out of the count. The row itself goes once the event is handled, by whichever copy;
if the event fails for good again, a new dead letter takes its place, without a mark, whatever it failed on. A start gives the events of all marked rows, and so does the look on a shared database, for the copy that made the mark may be gone for good. So nothing is lost, also where the handler's records are in another store than the events.
The cost: while a fault lasts, each new event of such a stream makes a new dead letter and a new alert, and a number that an operator read may be gone when he uses it.

**It rests, behind a broker too**. The broker still has the event, and brings it again and again. So each copy looks for a dead letter before every try, and leaves its event alone, without an alert. Where two copies both fail for good, the second leaves the resting dead letter as it is. What counts as new there is told by the times: an event
that was recorded after the dead letter was written. A later event of the stream that is older than the dead letter has it tried only once for each start of a copy; the failed event itself never does. The limit: where the clock of the machine that records is 3 seconds slow, an event within 3 seconds after the dead letter counts as old, and waits for the next one, a start or an operator.

**Throwing one out** (MANAGE-DISCARD-001). An operator can throw out one dead letter, by its id. The entry and its alert go, and nothing else changes: the event is still in the store and its stream still
waits, though nothing shows that any more until the stream's next event has the failed one given again. Behind a broker the event may be tried once more as soon as it is brought, and so leave one new dead letter `[proposed]`. So throwing out mends nothing. What does is a release that copes
with the event: logic that treats it as a no-op, or an upcaster. An ingester's fact is different: it is in no store but its dead letter, and is lost with it (Management). Only where a message had gone to a stream that is over is the matter ended so, since nothing waits there.

**Order stays.** With most brokers the queue goes on past a dead letter. Here the event is not taken out of its stream: the later events of that stream wait behind it, for that handler. The one exception is a message to a stream that is over.

**Listing.** The list comes in pages: all dead letters, or those of one handler or one stream. Sensitive values are shown closed.

**Putting back** (a replay). An operator names one dead letter, all of one handler, or all of one stream. He is answered at once: which are put back, and why any other is not. Their events are then given and tried like any other, and
no other handler is given them. Whether a repair helped is seen on the DLQ afterwards. While the handler is suspended, nothing of it is put back: it is resumed first. Those of one stream, here and in the list, are the dead letters of its events.

**What waits behind it** follows once the dead letter's event is handled, in order, up to the stream's end. What held the stream for this handler was only its
position, and that has moved on. If event 5 is the dead letter, and 6 and 7 were recorded after it, a replay has 5, 6 and 7 handled, with no
further event of the stream. All of that is the bus's ordinary work and no part of the operator's call. If 6 then
fails for good, it is a dead letter of its own. If event 8 came before the replay, it had 5, 6 and
7 given ahead of it, the dead letter left with that, and a replay finds nothing to put back. A stop or a crash cuts this
work off like any other (*Stops and crashes*). One more case leaves the rest waiting: a backfill has just handled 5, and its operator
left before 6. Then 6 and
7 wait for the stream's next event, the program's next start or a backfill, or are taken up by the look (*The outbox*).

**Nothing is put back by its age**. Whoever wants crashed events tried again by the clock has an operator's call made by a job of his own.

**Two measurements** for each handler: how many dead letters it has, and how old the oldest is (Management). They are apart from the outbox's two, which count what still goes on by itself, an event that is given again after its dead letter included `[proposed]`.

**Behind a broker** it is the same DLQ: an event that a handler fails on is a dead letter of angzarr's own, with
the reason, and never on a DLQ of the broker's (*Transports*).

**A dead letter whose handler no longer exists** can never be handled. It stays until its stream is deleted or an operator
throws it out. Forgetting such a handler as a whole is planned (Management).

### A caller who waits
A call may name handlers of any kind and wait for their results.

**It can be done, and is sometimes warranted. It is strongly advised against for routine use**, though it is not quite a last resort.
It gives up much of what the framework is for: that a sender depends on the stream it writes to and on nothing else.
A caller that waits is as slow as the slowest handler that it names, and is told of a failure when one of them is
away or repaired, though what it sent is recorded and stands. It raises the load: the caller's own resources are held while it
waits, its stream goes before all others, and those wait longer. A handler that is waited for each time can no longer be made slower, moved
or stopped without its callers noticing. Where a caller only needs to see its own write, it can read the stream or
subscribe to it; where work must follow, a handler does it without anybody waiting. This is of synchronous calls
alone: a call that names nobody pays nothing for it.

1. Before the call's events are written, it tells each named handler's coordinator that a caller waits on the stream. This
   holds nothing up.
2. The events are written. The coordinator takes up that stream next, ahead of streams that nobody waits for. An earlier
   event that had failed is given first, as always.
3. Each handler's result goes to the caller. It tells what the handler decided, before its messages to other streams are answered: while a
   caller waits, those back to the call's stream go first;
   it comes also if the event was handled before the coordinator came to the caller. It
   holds the messages sent, as the handler decided them, each with what its target
   recorded, or how it refused, if that is known yet; one that met the end or the delete of the call's stream is told as
   refused, with angzarr's reason; and whether a reactor found its act already done. A projector says only that
   it is done. Sensitive values in it are closed (not shown) `[proposed]`.

A handler that fails gives its error beside the others' results. One that is suspended or away gives it at once. If
the stream is deleted meanwhile, the caller gets that as the handler's failure, with the reason of a deleted stream. The wait covers a message that a handler sends
back to the same stream, and what the named handlers make of that. It does not cover a message to another stream, nor, once a handler
has sent one, what that handler makes of an event that came back: it is given that only after the other stream has answered. One
time limit for the whole call ends the wait. If handlers keep sending to the stream until then, those that do are too late; any
other is answered with what it had handled by then, if that is at least one of the events that came back; one that has handled none
of them has taken too long as well. A repeated call whose events were already handled is told so, without the earlier result.
Between processes it is the same, and no broker is part of it.

**What an operator sees.** The DLQ, its two measurements, and whether a handler is suspended or disconnected.

## Stops and crashes

**An orderly stop.** The bus takes nothing more of a broker, and gives back what no handler has begun, for the next copy to have at once; RabbitMQ
passes it on when what this copy is at is done `[proposed]`. An event that another copy is at, or that waits because what its handler needs is away, is left to the broker too: it has the event, and brings it to
whoever is there `[proposed]`. If only this program knows of the event, as in one that sends to no broker, nobody else would try it, so it is tried on, though another copy may look for it later: nobody here can tell whether one stands. On everything else the bus works on for the time the platform allows, and then cuts off what still runs.

**What they cut off goes on by itself**: at the program's next start, or with the stream's next event if that
comes first. On a store that other copies use, one that stands takes it up. Nobody has to ask for it, and no further event is needed. That holds for handlers, for what is sent to a broker, for alarms, and for a delete or an end.

### The outbox
**One entry for each event and each hearer.** A **hearer** is a handler of this program that follows the aggregate, or the broker that its events go to, if there is one. An entry says: this hearer has not had this event yet. It is saved in the
same write as the event (Store), and copies nothing of it. So whoever sent the command is answered once events and entries are saved. No handler is waited for unless he names it, and no broker: one that is away stops no command.

```mermaid
flowchart LR
    save["Save: the event,<br/>an entry for each hearer"] -->|"answers what waits<br/>on this stream"| sweep["Sweep,<br/>lowest first"]
    start["Start: which streams<br/>have something waiting?"] --> sweep
    sweep --> own["Handler: its entry goes<br/>with its position"]
    sweep --> broker["Broker: the entry goes<br/>once it has the event"]
```

1. **Save.** The save answers what waits on that stream, this event and older ones, lowest first: at most 64 for each hearer. The rest is read once the sweep gets there.
2. **Sweep.** Each hearer is given what waits for it, lowest first. Events just saved are still in memory; only older ones are read.
3. **The entry goes** when its hearer has the event.

**If nobody knows the outcome** of a save or a delete, because the store failed or fell silent meanwhile, each handler here that follows the stream, and what sends to the broker, looks at that stream alone `[proposed]`. First it waits until the store has ended that save, however long that takes, with the usual retries. So nothing that landed is passed over. If the program stops before, the start has it.

A start does the same from step 2, for every stream on which something waits. There is no other way for an event to its hearer beside the store, unless somebody asks for it (a caller who waits, a replay, a backfill). No hearer looks at what another has done. So nothing is locked, and one that
is slow or suspended keeps no other's entries.

**Which entries go:**

| The event | Its entry |
|---|---|
| was handled, or passed over because the author names no such type | goes in the write that saves the position, with all that the handler still had before it |
| is a dead letter | goes in the write that saves the dead letter, also if the handler is suspended. With no later event of its stream behind it, neither a start nor a resume brings it back: a replay does, a backfill, or the stream's next event. Once it is given again, the mark on the dead letter has a start give it (*The DLQ*). If later events wait behind it, a start or a resume gives it again first, for they cannot go before it |
| led to a message to a stream that is over | goes in the write that saves its dead letter, which moves the position past the event too. Only a replay gives it again |
| waits behind a dead letter | stays. The start gives the failed event first, then those behind it. So a corrected release also mends a quiet stream on which later events wait |
| waits because the handler is suspended | stays, until the handler was resumed and has handled it |
| waits because something is away | stays |
| is older than the start time of a policy or reactor | goes once the handler comes to it and passes over it: at once in a running program, else at the next start |
| was taken by the broker | goes by itself. None before it goes along: the broker may not have taken that one |
| is of a deleted stream | goes with the event, for every hearer. The delete is an event with entries of its own, so all are told |

**A start** opens no stream to look whether something waits. It asks, for each hearer apart, on which streams it has entries, and has these taken up like
any others, a reactor's verdict first.
- **256 streams at a time**, for each hearer. Once each of these has had a **turn** (the handler was given what it takes at once, mostly one event, however that ended), those with more waiting have their next one, and the next streams are read into the places of the others `[proposed]`. So only the names of 256 streams
  are in memory for each handler, however many wait. The exception is streams whose target is away: each keeps a name and its pause in memory, as in a running program. The cost: if 256 streams each have very many events waiting, the rest wait until one of these is done.
- So a new event waits, for that handler, behind at most 256 of the streams that waited at the start, however many there are. If its own stream has earlier events waiting, these go first, and each of them waits behind at most 256 others too `[proposed]`.
  After an outage in a running program this bound does not hold: there all that waited is taken up again.
- A stream that gets a new event meanwhile leaves the start and has its turns as in a running program. So the new event waits for no hanging call on another stream, and streams that stay busy take no places from those that wait. Such streams do not count among the 256: another new event waits behind them too, as at any other time.
- A handler that is slow, or whose target is away, holds up no other handler. Its own next streams wait until the slowest of these turns has ended; each call has its limit.
- Meanwhile the program takes calls. Between streams there is no order, as everywhere. If the entries cannot be read, that is tried again, as whenever the store is away.
- Whoever asks whether the program is at rest is answered only when the start's streams had their turn. A store that is opened later has its entries read then `[proposed]`.

**Sending to a broker**. An event that the broker did not take stops none after it. Its entry stays, and it is sent again: after a pause while the program runs, at once when the stream has a new event, else at the next
start or by another copy. A handler that was brought event 6 before 5 finds the gap, reads 5 from the source, and passes over 5 when that comes. So each handler has the order, though the broker may not. While the broker is
away, a sweep ends after 64 events of which it took none `[proposed]`, a new event lengthens no pause, and a start takes up no more than the 256 streams that it has in hand. After a pause the store is asked again what waits, so nothing is sent that another copy has deleted or sent meanwhile.
While the broker is full, that is while it is there and has no room for an event, the stream stops at that event and nothing goes past it; it is tried again as in an outage. The queue of one handler may be full alone, so other streams go on, and
a start stops only once 256 streams wait for room `[proposed]`. The streams behind these are then reached by the look described next: so at a start other streams may wait about 20 seconds for each 256 full ones ahead of them,
some two hours behind 100 000 `[proposed]`. New events on them go out at once. The adapter's error says which it is: away, full, or a refusal of this one event.

**What a copy left that is gone for good**, on a stream with no further event, a copy that stands takes up. Every 10 seconds each copy looks which streams have
something waiting for the broker, 256 of them at a time `[proposed]`: twice at the same, then on to the next, and behind the last it begins anew. It takes up those whose lowest waiting event is the one it saw at the look before, in an order drawn by chance. It leaves alone what it is sending or waits to send
again itself, and what another copy makes progress on. While the broker is away, that is while it cannot be reached, it forgets what it saw. A broker that is full or refuses an event is there: the look goes on, so while a broker is full for all, each copy comes to hold more of the streams that wait, 256 with every second look `[proposed]`.

**Handlers inside the program are looked after in the same way**, each apart, on a shared database, which other copies may use: the store says so of itself `[proposed]`. A SQLite file has one copy, so nothing is looked for there and no timer runs. What a copy left is so handled about 20 seconds later, and 20 more for each 256 streams ahead of it.
- **A dead letter that rests is not tried by the clock**, nor what waits behind it. Once an operator throws the dead letter out, its stream is taken up like any other.
- **A suspended handler's** streams are not opened. Once it is resumed they go on by themselves.
- **What waits here for its next try** keeps its pauses.
- **Two copies may come to one event**, as with a broker: when a handler takes longer than the look, or its target is away for both. That happens in a release too: a copy that starts takes up at once whatever waits, also what another is at. One position is saved, each message is recorded once by its id, and a reactor records its start (Handlers).
- **The cost**: one small read for each handler and copy every 10 seconds, up to three more for each stream that waits. While a target is away, two copies try and alert twice as often. A handler that takes longer than about 20 seconds is run by a second copy too.

**An event may be sent twice**: if the program ends after the broker took it and before the entry is gone, or if two copies send what waits on one stream at the same moment. Each handler passes over the second by its position.
[NATS JetStream](../../prior-art.md#nats) drops a repeat itself within its window; RabbitMQ does not. A broker that is new to a store is sent only what is recorded from then on; handlers read what is older from the source.

**One store, one program.** A store is one set of angzarr's tables: a SQLite file, or a schema of a Postgres database. The events and the records of a program's own handlers are always in one store, so one write covers the two. Such
a store belongs to one program and its copies `[proposed]`. **Warning.** Two different programs on one store, in the same tables, are not supported: the one that saves an event makes entries for its own hearers alone,
so no start tells a handler of the other. One Postgres database holds the stores of many programs, each in a schema of its own `[proposed]`. Several copies need a shared database. A SQLite file has one copy at a time `[proposed]`: a second one that starts takes up what the first is at work on, and though only one of them saves it, a reactor may act twice.

**The limits:**
- **A host with the bare kernel that drops a call** while its save or delete is in hand wakes nobody: what landed goes to its handlers with the stream's next event, or at the next start `[proposed]`. Angzarr's own host (`angzarr-embedded-host`) finishes the save when its caller leaves.
- **An import, or a write by another program**, wakes nobody either.
- **A delete, with several copies.** Another copy that has just read an event may still send it to the broker, after the delete. So may the copy that deletes, if a save of that same moment is told to what sends after the delete `[proposed]`. Handlers pass over it, but the broker has had the deleted content.
- **A stop while the broker is away** takes all the time that the platform gives it, trying to send what waits. Nothing is lost: the next start sends it, or another copy.
- **A handler that is taken out** gets no new entries. Its old ones stay until their stream is deleted, and nobody reads them. If it comes back under its name, a start goes on with them.
- **A new handler** has no entries for what was recorded before it. An old stream reaches it with its next event, or when an operator has it backfilled. The same holds for what an older copy
  of the program records during a release, for a handler that only the newer one has.
- **A handler that is fed by another program** has no entries: its broker keeps the event for it, and without a broker it waits for the stream's next event, or a backfill. Logic that merely runs in a process of its own has them like any other.
- **The release that brings the outbox** begins with an empty one. What was cut off before, or waited for a suspended handler, takes one backfill of every handler.
- **A backfill that was cut off** is not gone on with. The operator asks again.
- **What a broker dropped** because of its age or amount is not sent again.

The costs: an entry for each event and hearer, so a little more work for each write; and a handler that is suspended for long gathers one for each event, which each start reads.

## Transports

A transport carries events, writes and reads their bytes, keeps no positions and decides nothing. If its connection
breaks, it connects again until it succeeds, whatever the cause, a refused credential included. After a few quick tries
every failed one raises an alert.

| | The in-process bus | A broker: NATS JetStream, RabbitMQ |
|---|---|---|
| Who uses it | A handler beside the store; or one of another program, over a gRPC connection | Handlers of other programs |
| How a handler hears | What a save answers names its events, which are still in memory; over gRPC, the store's owner passes them on | A durable consumer for each handler (a [durable subscriber](../../prior-art.md#durable-subscriber)), named by the platform, and shared by the handler's copies |
| Who keeps events while a handler is busy | The bus, in memory, up to a limit | The broker |
| Events a handler missed while away | Beside the store: given at the program's next start, or the stream's next event. In another program: given at the stream's next event, or at a backfill | Brought again, unless they are past the age or amount that the platform lets the broker keep |

**A broker must be durable**: it keeps an event for each handler until that handler's coordinator says "done",
within the limits of age and amount that the platform sets. [NATS JetStream](../../prior-art.md#nats) and RabbitMQ are the first; others are added
as they are needed, and each passes the same shared tests.

**How events reach a broker.** The process that has the store runs a *publisher* beside its handlers. It is one more hearer of every stream, by
the name `angzarr.publisher` `[proposed]`, and keeps no position: what the broker has not got yet is in the outbox. It is told of each commit as they are, with its events, so no call waits for the
broker, and the event store is read only for what an earlier run or another copy left. While the broker is away it tries on, and gives nothing up. How it sends, and what follows a crash, is said under *The outbox*. An operator cannot backfill it, and need not.
Of a stream that is deleted, only an event already on its way still goes out, and then the delete.
The event is sent in its current form. One that cannot be brought to it, or that is larger than the broker takes, is announced without its
content, and its handler reads it from the event store. If the process that has the store cannot translate it for the handler either, that is
the event's failure at that handler, and permanent: it goes on the handler's DLQ, without its content.

**What a message says beside its event.** The headers are described here for operators and tools, which look at what stands in the broker. They are no way in for other programs.

**WARNING: the events in a broker are internal.** They are the application's own, and may change with any release of it. angzarr cannot keep somebody who has access to the broker from reading them, but nobody should build on them.
Another program is fed by a projector, with messages made for it ([Handlers, *Reading a projector*](../handlers/handlers-design.md#reading-a-projector)).

On every broker `angzarr-format` `[proposed]` names the format that the business content is written in, protobuf included; a
message without it is protobuf. It says what the event itself says. If the two disagree, the message counts as damaged. The coordinator passes on a format that it does not know, since only business logic reads the content. An event that is announced names the format
that its content has at its source, for that is what its receiver reads next `[proposed]`. A deleted stream's last event is angzarr's own, so it is protobuf. `traceparent` and `tracestate` name the trace, where there is one. Which event it is stands in the subject and the
`Nats-Msg-Id` on NATS JetStream, and in `angzarr-aggregate`, `angzarr-root` and `angzarr-sequence` on RabbitMQ.

**When a broker is told "done"**. Only when the event is handled. Otherwise the answer is no (a nack), and the
broker brings the event again, as often as it takes. That holds for an event that failed, one too damaged to read, one of a
suspended handler, one of an aggregate that only a newer copy of the handler reads, one whose target is away, and one that waits behind a failed event. For the last, unless the failed one is a dead letter that rests (*The DLQ*), the failed event is read from the event store and tried
first. If it is handled now, the later one follows at once, without a further event of the stream. A stream that waits is tried once a
pause, by each copy that is brought something of it: what the broker brings before the next try is due goes back until then, and is no try. An event that is new, or put back, causes a try at once, but for the two exceptions under *When it fails*. If that try fails too, it lengthens no pause: the one under way ends when it would have `[proposed]`.
New is what the broker brought to no copy before, as it says itself. So an event whose copy died before it looked at it waits with its stream, for one pause at most.
On RabbitMQ that is one of its delays more at most.

**How long a broker is asked to wait** `[proposed]`. The copy that holds a stream tries it by itself; the broker is there for the case that this copy is gone. So it is asked to bring the event again soon after the next
try: after the pause that would follow that one, 1.6 seconds at first and 10 minutes at last. If the copy still holds the stream by then, it says "again later" once more. So when a release ends the
policy's copy while its target is away, the orders go on in the new copy after about as long again as the target was away, and after 10 minutes at most. A copy that held the stream too, and lives on, keeps its own pauses. What waits behind a dead letter, or for a suspended handler, comes again
after 10 minutes, so what already waited may go on that long after a repair or a resume; a new event has its stream go on at once, and a replay does not wait either.
On RabbitMQ, 4.3 or later, the delay is one for the whole queue, whatever the bus asks for, since the broker has none for one message alone: 1 minute. So a copy that is newly started has the event within that time. One that held the stream itself tries it when its own pause ends, 10 minutes later at most.

**WARNING: a broker has room for only so many events that wait** `[proposed]`. On NATS JetStream it is 100,000 for each handler (the *window*). On RabbitMQ, where events that waited come before new ones, it is as many as the copies can take in one delay, some 300,000 `[inferred]`.
Past that the good streams get nothing new either, and angzarr names no cause. What one sees: the whole handler falls behind without errors for those streams, and its `angzarr.outbox.oldest_age` keeps rising for the streams on hold, as in any outage. The cause shows at the broker only: on NATS the consumer's
`num_ack_pending` stands at 100,000, on RabbitMQ the queue, which has the handler's name, has more messages than that.

**The broker moves nothing away by itself** `[proposed]`. Some count how often they brought an event, and past a limit move it to a DLQ of their own, with everything that the copy held. So on RabbitMQ angzarr makes its queues without that limit (`x-delivery-limit` -1) and without
a dead letter queue, and on NATS it sets no limit. RabbitMQ advises against that, since an event given back without end can threaten a queue; here such an event is a dead letter of angzarr's after its crashes, unless it ends the coordinator itself.
What may still take an event away is the operator's own setting there: a limit by policy, an age or a length. It is in the event store all the while, and is taken up as a gap at the stream's next event, or at a backfill. NATS keeps events for 7 days unless told otherwise, so after a longer outage a backfill is due.

**How much one copy holds**. At most 256 of a broker's events that are not finished, unless the platform says otherwise: the *prefetch*, one
setting, the same for every broker. The rest is there for the other copies. An event whose stream is not tried yet goes back to the
broker at once, so streams that wait take no places from the others. The cost: they are brought and sent back again each pause.

**An old copy that connects again during a release** sets what the broker brings to what the old release reads. If the new one reads an
aggregate more, its copies are not brought that aggregate's events until one of them connects again. What was recorded in between waits for its stream's
next event, or a backfill. RabbitMQ is only ever told to bring more, so there nothing is missed; what no copy reads any more comes back again and again until an operator
removes its binding.

## A handler asked again

A handler whose event was cut off by a crash or went on the DLQ is asked again, and may answer
differently. If it sends a message of the same type to the same target with other content, the first one stands. A
message to another target is new, and both stand. What makes a message the same is Aggregates'.

## Decisions

| Decision | Refused | Why, and what it costs |
|---|---|---|
| What may pass is tried until it is handled, more and more slowly, and never goes on the DLQ | On the DLQ after a few tries; or a longest time, after which it goes there | The DLQ would fill with streams that need nothing but time, and hide those that need a person. The outbox, or the broker, keeps the waiting event already. The cost: a fault that calls itself "unavailable" shows only in the alerts and the measures, and once all is well again a quiet stream goes on up to 10 minutes later. |
| A crash is counted, and is a dead letter after 16 | At once, or after three; or never | It may have been a shortage of memory, and then passes. One that comes for 30 minutes will not. The number is one for the whole application, and 0 is never. The cost: until then only the alert tells. |
| After a dead letter nothing tries the event by the clock | Try on, down to once an hour; put it back at an age that the platform sets | What no repeat can mend is not repeated. The cost: a quiet stream stays behind until an operator acts, or, if later events wait there, the program starts again. |
| A crash is not tried again before its pause, also when the stream has a new event | At once, as after other failures | Sixteen new events would use up the count within seconds. The cost: the new event waits for up to 10 minutes. |
| The rejected event itself goes on the DLQ, though the store still has it | Only its name | Who watches sees the event and the cause in one place, as in a broker's own queue. The cost: it exists twice, and a copy that went to a broker or a monitoring tool stays there after a delete. |
| A dead letter leaves as soon as its event is given again, and a new failure is a new one | It stays until its event is handled, and counts the failures; a flag "processed", which an operator clears | An event that is given again is one like any other, and nobody has to tidy. The cost: the DLQ does not say how often an event was there before, and a repaired failure is only in the log. |
| Putting back is answered at once | The operator waits for each try, and hears how it went | A failure that may pass is tried without an end, so there may be no outcome to wait for. The cost: he has to look at the DLQ again. |
| An operator can throw a dead letter out, and its stream waits all the same | No call for it; or the stream goes on without the event, as in [Axon](../../prior-art.md#axon) and [Marten](../../prior-art.md#marten) | It is his choice what stays on the list. Going on would break the order, and the event is still in the store. The cost: a stream may wait with nothing on the DLQ that shows it. |
| A message to a stream that is over leaves a dead letter, and its sender goes on | An alert alone; or the sender's stream waits, as for any other failure | It is a mistake that a person has to see, and no release makes that stream take messages again. The cost: the DLQ holds letters that nothing waits for, until somebody throws them out. |
| There is one DLQ, angzarr's, and a broker is given no limit past which it moves events to its own `[proposed]` | A broker's own DLQ beside it, watched and emptied with the broker's tools | Such a limit takes events that nothing is wrong with, and angzarr is not told. The cost: an event that ends the coordinator itself is brought for ever, and shows as a program that keeps restarting. |
| An event whose target is away waits, as often as it takes | A dead letter after five minutes; a stored queue for commands at the target | The policy's queue at the broker already keeps the work, one step before the target's would. A long outage mends by itself. A queue for commands needs a stored way back for refusals, and dead letters of commands. The cost: a target that never returns shows only in the alerts. |
| A handled replay has the stream go on by itself, and the operator is answered before that | Give the one event alone, and the later ones with the stream's next event; or answer once the whole stream is through | A quiet stream would stay behind, with no dead letter left to show it. A long stream would hold up the answer and the next dead letter. The cost: who wants to know that the whole stream is through asks for a backfill of it, or looks for a new dead letter. |
| A failed event is given again before the next one, after a permanent failure too | Go on without it; or hold the stream until someone starts it again: an operator, as in [Marten](../../prior-art.md#marten), or the application, as in [Axon](../../prior-art.md#axon) | Going on would break the order. A corrected release mends busy streams by itself. Each new event asks for the failed one again. |
| 128 streams stopped by permanent failures or crashes take the handler down; outages never do | Never stop a handler; count every failure | One bad release cannot put an event of every stream on the DLQ, or repeat a wrong act without end. After an outage nobody is needed. The cost: once it is down, the good streams wait too, until an operator resumes it; and a failure that the logic calls a transient never counts, nor does a hang, so a handler that always hangs is never suspended. [Axon](../../prior-art.md#axon) and [Marten](../../prior-art.md#marten) draw the line elsewhere: in Axon a full queue, of 1,024 unless changed, makes one segment wait and try again by itself; Marten stops at 1,000 in the store, or at more than half of one batch and at least 20. |
| A message more than 100 hops from the beginning is not sent, and its event goes on the DLQ | Only measure how far a chain has come; look for rings among the declarations when the application starts | A ring fills the store until somebody looks at the measure. A ring among the declarations may be meant, as in a game, and only the logic knows that it ends. The mail standard, [RFC 5321, section 6.3](https://www.rfc-editor.org/rfc/rfc5321.html#section-6.3), counts the same way and names at least 100; [AWS Lambda](https://docs.aws.amazon.com/lambda/latest/dg/invocation-recursion.html) stops at about 16, and hands the event to its dead letter queue if there is one. The cost: a stream stands until somebody acts, and work that is meant to take more than 100 hops needs a higher limit, or an alarm in between. |
| A position for each stream | One saved place for all events, read on from there, as [Marten](../../prior-art.md#marten) does; or one by time for each slice of the streams, as [Akka](../../prior-art.md#akka) does | Order is kept within a stream only, so a stuck stream holds up no other. One place needs one order over all streams, which a shared database gives only with extra work. The cost: positions alone do not show which streams wait, short of comparing every one; the outbox does that. |
| One entry for each event and each that has to hear of it | Nothing saved, so that what a crash cut off waits for the stream's next event or an operator; comparing every stream at a start; one entry for each event, which goes with the last who had to hear of it | Without it a quiet, an ended or a deleted stream waits, and nothing shows it. A comparison would load everything just when everything restarts. With one entry for all, each has to look how far the others are, and two that finish together need a lock. The cost: more entries, 191 bytes each on Postgres. |
| The outbox is read at a start, for a stream when that saves an event, and every 10 seconds where other copies may have left something: for the broker, and for the handlers on a shared database | Never look, so that what a copy that is gone left on a quiet stream waits for the next start; let the copies watch each other; have a copy keep a lease on each stream | A pod may be gone at any time while another stands, and an alarm's stream has no next event. A sign of life or a lease is a write for each copy or stream, all the time; the look is one small read, and what it takes up twice is saved once. A program that is alone, on SQLite, has no timer. |
| Copies send to a broker without a lock, and an event that it did not take stops none after it | A lock on the stream while one copy sends; stop at the event that the broker did not take | Every handler keeps the order by its position, whatever the broker brings. A lock holds a connection to the database while the broker answers. The cost: an event may be sent twice, or after a later one. |
| An event that ends the whole program is given again at every start, until a corrected release runs or events can be blanked (Store) | Suspend before the start; leave the event out after three starts that ended with it | It is seen at once, and nothing is added. Counting takes one more save before each event that a start gives, and an aggregate loads the event again with the next command anyway. The cost: until the release nothing in that program works. Logic that may do this belongs in a process of its own. |
| A handler that a crash cut off is asked again | Save its messages first and send them afterwards, an outbox for messages beside the one for events | A policy decides from its saved event alone, and what joins several aggregates records its decision before a policy sends (Handlers). So the same message is sent again, and its id stops the repeat. The costs: a policy that a new release has changed meanwhile leaves both messages standing; and a target that is away holds the whole source stream. |
| A handler in another program may do without a broker | Always a broker | The same bus and the same rules serve both. What is recorded while it is away waits for the stream's next event. |
| Give one event in each call | Several in one book | A failure belongs to one event. Catching up takes more calls. |
| Give the event that came with the message, and read the event store only for a gap | Read the event store for every event | Reading each time would swamp the store as handlers and events grow. The cost: the bus has two ways to come by an event, and both must give the same. |
| Read the position and the suspension each time | Keep them in memory | Several consumers may serve one handler, and an operator may act at any moment. It is the coordinator's local store, not the event store. |
| The generated code passes over the types that the handler does not name | The coordinator knows the types and leaves the others out | The declaration alone says what a handler follows, and the description need not repeat it. The cost: a call for each unwanted event, which matters only for logic in another process. A release that names more types is given them only from its position on. |
| In the application's own process, no second call while the first runs | Try again beside it; allow logic only in children | Two calls would overlap. A call that never ends holds its thread until a restart. |
| A caller goes first | A fair queue | The caller sees his own write soon. A program that calls without pause can starve other streams. |

## Relies on

- **Store:** *Writing* (STORE-KEEP-002, -003), for one write on the position read; *Reading* (STORE-READ-001); *When
  the store fails* (STORE-FAIL-001).
- **Aggregates:** *Repeats and conflicts* (AGG-REPEAT-001); *Failures* (AGG-FAIL-001); *Ended and deleted streams*
  (AGG-OVER-001).
- **Handlers:** *What each kind is asked, and answers* (HANDLER-SEND-001, HANDLER-REFUSED-001, -002); *Deletes, ends and shreds* (HANDLER-DELETE-001 to -003); a reactor's act that may still be going on (HANDLER-ACT-002).
- **Sealing:** *The shred* (SEAL-SHRED-005); *The claim check* (SEAL-FETCH-001).
- **Management:** *Looking* and *Acting* (MANAGE-SEE-001, MANAGE-MEASURE-001, MANAGE-REPLAY-001,
  MANAGE-DISCARD-001, MANAGE-BACKFILL-001); *Alerts on the measures* (MANAGE-ALERT-001).
- **Platform and transports:** *Business logic, wherever it is* (PLATFORM-FAIL-001); *Start and stop* (PLATFORM-STOP-001); *What
  the platform hands in* (PLATFORM-GIVEN-001).
- **Code generation:** *What an author declares*, for the types a handler names; *What is made from it*, for passing over the others.
- **[NATS JetStream](../../prior-art.md#nats):** a durable consumer brings again what was not answered (its documentation, Consumers).
- **RabbitMQ:** a [quorum queue](https://www.rabbitmq.com/docs/quorum-queues) brings again what was not answered, and keeps what is given back for the queue's delay. With `x-delivery-limit` -1 it moves none away.
