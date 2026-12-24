---
parent: high-level-design
prefix: BUS
---
# The bus

## Purpose

The bus pushes recorded events to the handlers that want them: a stream's next event only once the one before is
acknowledged, and different streams side by side. It alone decides what a handler is given, and in what order; a
transport only carries. Commands and facts do not travel by the bus: they go by a gRPC call to their target's
coordinator. The words, and what a transient and a bug are, stand in the [high-level
design](../../high-level-design.md). The rules are in the feature files, as `@BUS-...`.

## More words
| Word | Meaning here |
|---|---|
| **Handler** | A projector, policy, reactor or process manager. The aggregate it names is a kind, such as "order", not one order. What sends events to NATS is none of these, but follows the same rules. |
| **Stream** | One aggregate and one root. |
| **Position** | How far one handler has got on one stream. A reactor's is always saved, even if its state is only in memory. |
| **Behind** | Said of a handler whose position is not at the end of a stream. It does not matter why. |
| **Unfinished list** | The names of the streams a handler still has to look at, each with the last sequence recorded there. It is held in memory, and saved at an orderly stop. It holds no event. |
| **Letter** | A saved note that an event or message failed, and why, for an operator. It holds nothing up. |

## How it works

There is no central bus process: each handler's coordinator does the bus's work for it. What it saves in ordinary
work is a position for each stream, and letters.

```mermaid
flowchart LR
  commit[A commit in this process] --> list
  grpc[The same, over gRPC] --> list
  nats[NATS] <-->|"done, or again later"| list
  op[An operator] --> list
  saved[("The list, saved")] <-->|"at a stop, at a start"| list
  list[The unfinished list] --> turn[One turn on one stream]
  call[A caller who waits] -->|goes first| turn
    store[(Event store)] -->|events after the position, unless given directly| turn
  turn <-->|"event, answer"| handler[Handler]
  turn <-->|"command or fact, by gRPC"| target[Target's coordinator]
  turn -->|"position, or letter"| pos[("Handler's records")]
```

**Who wants an event.** A handler is given the events of the aggregates it names, if they are of a type it lists. Any
other is passed over: the position moves on without a call `[proposed]`. angzarr's own events, which say that a stream
was wiped, ended or had a subject shredded, are always given. A stream new to a handler begins when it next has an
event, or an operator asks: at its first event, or the first since a start time its host sets.

**What arrives is a hint.** A commit, a gRPC message, a NATS message, a replay and a backfill all say the same thing:
look at this stream. The first three may bring the event too. The coordinator puts the stream on its **unfinished
list**, in memory, once, however often it is told. It keeps no queue of events. A stream leaves the list when it is
up to date, or its letter is saved; but only if the last sequence noted for it is no later than what the turn has
read.

**A turn.** Each stream has one turn at a time. It reads the position, reads the store from there if need be, and
gives the handler one event; the next only when that one is handled. It goes on until the stream is up to date, so an
event that arrives meanwhile is taken by the same turn. It gives up its place after any event if a caller is waiting
for one. If the position moved meanwhile, the answer is not saved: the turn reads again.

**Given directly** `[proposed]`. An event may arrive with its content: from the writer after its commit, as the
shared object it is, over gRPC, or from NATS; sensitive values are still encrypted. If a turn begins at once, and the
position is directly before the event, the turn gives it without reading the store. Otherwise only the stream's name
is kept, and the turn reads. If the stream was wiped meanwhile, the read of a position in the same store says so. A
handler elsewhere may still be given the event, and then the wipe; once it has the wipe, its position is past both. A
type that the handler does not list may be an old form, if a broker brought it: the store is read before it is passed
over. A sensitive value is opened in a copy for each handler; a child gets the bytes as they came if none was.

**Handled** means that the handler has answered, and that each message it sent is answered by its target or saved for
delivery. Normally the handler's coordinator calls the target and waits for its answer. A later event's message
therefore cannot overtake an earlier one's.

**A failure.** A bug leaves a letter at once. A transient is tried a few times, with short pauses, each try logged,
and then leaves a letter too. How many times, and how long a pause, the host sets once for the application; three
times unless it says otherwise `[proposed]`. The letter alerts, and the turn ends. The position stays before the
failed event, and nothing tries it again by itself.

**What comes next.** The stream's next event finds the handler behind, and brings it up to date: the failed event
first, then the others in order. So the order holds, nothing is passed over, and an outage mends itself on every
stream that goes on. A stream that stays quiet stays behind, until an operator puts its letter back on the bus. If the
event fails again, the same letter counts it, keeps the first cause and the latest, and alerts again `[proposed]`; the
later events are not given.

**One mechanism.** A replay puts the letter's event back on the bus, where it takes the ordinary way: the position,
the gap, the order, the few tries, and the letter again if it fails. If the position has passed it meanwhile, nothing
is given. A backfill does the same for one stream, or for each that it finds behind, letter or not; a resume is a
backfill of what was suspended. Whoever asks and wants the outcome waits as any caller does. Only a skip is another
act: it moves the position past one event, for good.

**Put back by age** `[proposed]`. The host may set an age, and none is set at first. A transient's letter whose last
failure is that old is then put back on the bus as an operator would do it, again and again until it is handled. A
bug's never is. This needs one thing more than a replay: a look through the letters from time to time, on the host's
clock.

**A letter is dealt with** once the position has reached its event, by whatever way. It is then flagged as processed,
and stays until an operator deletes it. To delete a letter changes nothing else: it is not a skip `[proposed]`. A
letter about an event names it, and does not copy it: the event is in the store `[proposed]`.

**Letters about a message.** In four cases the position has passed the event, and the letter speaks of a message: with
an outbox, one that failed, or a refusal that the handler failed to take; a fact that needs a shredded subject's
value; and a command to a stream that was ended or wiped. A replay sends the message, or gives the refusal, again;
once it is taken, the letter is flagged. The last can only be deleted `[proposed]`.

**Messages sent directly**, where some were delivered. The few tries repeat only the message that failed. After the
letter, the whole event is given to the handler again, a reactor's question "already done?" first. What was recorded
is recognised by its id; what was refused is decided again. A skip takes the whole event: messages not yet delivered
are never sent, what was delivered stands, and the operator is told which before.

**When nothing could be given.** No event has failed if its handler's store or its business logic is away, or, for
what sends to NATS, NATS itself. No turn begins, no letter is written, and there is one alert for each failed try to
connect. The streams on the list wait, and go on when it is back; a broker is told "again later" `[proposed]`. A
target that is away is another matter: only some events need it, so each of them leaves its letter after a few tries.

A key store that is away, or that the host never supplied, stops only an event that holds a sensitive value, or whose
answer does. That event waits, with what follows it in its stream. There is an alert and no letter, and it goes on by
itself; all other events are given.

**A crash** is logic that ended without an answer: its process ended, or an exception was caught by nobody. If the
coordinator lives on, that was a try. If they share the process, both are gone: there is no letter and no alert, and
the handler is simply behind. A server written without angzarr's library may turn an exception into an error that
explains nothing, and that is a bug.

**A call given up** at its deadline may still be running. In the application's own process no other call for its
stream begins while it does, so there is no second try: the letter comes at once, and says so `[proposed]`. An event
that arrives before the call has ended is not given either, and counts on the letter. In another process the bus
cannot see whether it has ended, so the next try may run beside it: logic must stop when it is told that its call is
over. Logic that may hang, or bring its process down, belongs in a child process (Host and transports).

**Suspended.** An operator can stop a handler on one stream, or on all streams of one aggregate. Only that is saved.
Nothing is given, tried or replayed there, a skip is possible, and a broker is told "done". The resume looks which of
the streams it covers are behind, and brings them up to date, those with a letter too `[proposed]`.

**A caller who waits.** A call may name handlers, of any kind, and wait for their results. Before its events are
written, it takes its place with each of them. The place holds nothing up: whichever turn handles them, the result
goes to the caller. Its turn is the next free one, ahead of the streams nobody waits for. It is a turn like any other,
so an earlier event that had failed is tried again first. A handler that fails, on that one or on the call's own,
gives its error after the few tries, beside the others' results; one that is suspended or away gives it at once. A
message back to the same stream is waited for, with the handlers of what it records; one to another stream is not. A
time limit ends it. A repeat gets no earlier result.

Between processes the same holds, and no broker is part of it. The caller's coordinator asks each named handler's
coordinator for the place, writes, and then tells each one the sequences, or that nothing was recorded, which gives
the place back. What it tells is a hint like any other. One that does not answer does not hold up the write: the
caller is given an error for it, and it hears of the events as if nobody waited.

**An orderly stop.** The bus works for the time the host allows, cuts off what still runs, the few tries of an event
included, and tells the host which streams are left, with a warning in the log. Then the stop is signalled to the
unfinished list, and each handler's coordinator saves its own in one write, marked **complete**, though it may be
empty. It adds its names to those that are there already `[proposed]`. A list fed by a broker is never saved: the
broker brings its events again. The write belongs to the time given, so the work ends a little sooner `[proposed]`.
Ordinary work writes nothing for this.

**A start** takes the saved list back into memory, and removes it with its mark, in one write before any work, unless
it is written through `[proposed]`. It goes on with exactly those streams, by the ordinary turn. An event whose tries
were cut off starts them anew. Every other stream goes on at its next event; besides, only a message outbox is read,
and the letters if they are to be put back by age. A start that finds no mark, though the handler has a position
somewhere, warns that streams may have been left behind; an operator can ask which. That is so after a crash, after a
crash just behind the start, after a store that was away at the stop, or a stop that had no time left to save
`[proposed]`. What is lost then is accepted.

**Through a crash too.** For any bus the host may have the same list **written through** `[proposed]`; it is off
unless the host says so. The write that records an event then also saves the name of its stream, for each handler
that wants it. Both are saved or neither, so no crash falls between them. A name goes from the saved list when it
goes from memory, by the same comparison of sequences, made in that write: an event recorded while the handler works
keeps its stream there. A start leaves the saved list, marked as written through, where it is. After a crash it goes
on with it, and the warning is another: the stop was not orderly, these streams are unfinished and go on, and none is
left behind. Only events are written through: what an operator had asked for and the crash cut short must be asked
again.

| | A handler in process | A handler over gRPC | What sends to a broker |
|---|---|---|---|
| Added to each write of events | One small row for each handler that wants them, and no write more | The same | One row |
| Taken off again | With the position, no write more | The handler's coordinator says "done", and up to which sequence; one small write | With its position, no write more |
| What it gains | What a crash cut off goes on | The same; and what was committed while it was away is given when it connects | What a crash kept from the broker is sent |

These costs are counted, not measured. Every process that writes to the store must have it turned on, or its events
are not on the list. Over gRPC it needs one more message, "done", which the connection does not have today. A handler
that never comes back leaves one name for each stream, until the host removes it.

**Whose list, and where.** Each handler has its own, saved with its other records; written through, it is in the
event store, wherever those are `[proposed]`. The process that owns a store keeps one more for each handler that
hears it over gRPC, and for what sends to a broker: the streams whose news it had not passed on. Those it passes on
once that handler is connected again. A suspended stream on a list is not begun: the resume finds it. If two copies
of one handler run on one store, they share the saved list, and the mark of one says nothing about a crash of the
other: that crash goes without a warning `[proposed]`.

**What an operator sees.** The letters, and on asking, which streams are behind, with or without a letter. A handler
reports how many letters it has that are not processed, and whether it is suspended or disconnected. A letter makes no
handler and no process "not ready" `[proposed]`.

## Transports

A transport connects, and connects again until it succeeds, with an alert at every failed try after a few quick ones,
for whatever cause, a refused credential included `[proposed]`. It carries events, turns them to and from bytes,
keeps no positions and decides nothing.

| | The in-process bus | A broker: NATS |
|---|---|---|
| Who uses it | A handler beside the store; or in another process, which hears the same bus over a gRPC connection | Handlers in other processes |
| How a handler hears | Each commit names its streams; over gRPC, the store's owner passes that on | A durable consumer for each handler, named by the host |
| Durable | Through an orderly stop; through a crash if the host wants | Yes, as every broker transport must be |
| Events a handler missed while away | Not sent later, unless the list is written through | Brought again, unless older than the host lets the broker keep them |

**A broker must be durable**: it keeps an event for each handler until that handler's coordinator says "done". Every
broker transport, NATS or a later one, has to pass the same shared tests.

**Only a broker is answered.** "Done" means the bus is now responsible: the event is handled, its stream's letter is
saved, or the handler is suspended there. Otherwise, a stop included, the answer is "again later". A copy too damaged
to say which stream it is of is "done", with an alert: to bring it again would not mend it. That is the one exception.
What sends events to NATS is a part of angzarr, not a component, and may carry any aggregate.

**What can be left behind without a letter.** What was committed while a handler over gRPC was away, before a handler
was added, or by a second process on the same store; what a broker dropped for its age; and, in process, what a crash
cut off. It waits for the stream's next event, or for an operator. A list written through saves the first and
the last of these.

## The message outbox

This one keeps messages, the unfinished list only names of streams: they share nothing `[proposed]`.

Without an outbox, the handler is asked again after a crash, and after a letter. A corrected handler may then answer
differently. Another order changes nothing. A message of the same type to the same target, with other content, is
dropped: the first stands. One to another target is new: both stand. What makes a message the same is Aggregates'.

A host may give a handler's coordinator a message outbox. It keeps the handler's messages, in the same write as the
position and in the handler's own event store, and sends them afterwards. The event is then handled, and the handler
is not asked again. The messages to one target stream follow the rules of a stream: one at a time, in order; a
failure is tried a few times and leaves a letter, and stays unsent; the next message to that target has the unsent
ones sent first; an operator can replay or skip one. A start sends the messages that have no letter `[proposed]`. The
interface leaves room for a backend that cannot join the store's write.

## Decisions

| Decision | Refused | Why |
|---|---|---|
| A letter after a few tries, and nothing tried by itself after it | Try for ever, more and more slowly, and go on after a restart | Waiting work needs saved notes, a schedule and limits of its own. The next event mends an outage without them. The cost: a stream that gets no further event stays behind until an operator replays its letter. |
| A failed event keeps the position before it, and the next event has it tried again, after a bug too | Go on, and leave the event to the letter; or, as Axon and Marten do, hold the later events of the stream without calling the logic | To go on would break the order. To hold them would need an operator on every stream, while a corrected release mends busy streams by itself; and the bus need not remember which failure was a bug. The cost: on a stream with a bug, each new event asks for the failed one again, and alerts. |
| However many streams fail, the handler goes on with the others | A brake: Marten pauses the projection when many streams fail; Axon's queue fills up, and its processing waits | One stream's trouble stops no other. The cost: a bad release can leave a letter, with its alert, for each stream that has an event, until it is corrected or an operator suspends the handler. |
| One letter for each failed event, counted `[proposed]` | A letter for each failure | A busy stream with a bug would fill the list. The cost: only the first cause and the latest are kept. |
| Flag a letter as processed when the position has reached it | Delete it by itself; let the operator find out | An operator sees what happened, and clears it in one act. The cost: letters stay until someone deletes them. |
| A replay is only a hint that the stream has something to do | A way of its own, which gives the handler the letter's event | It could pass the order, or meet a turn on the same stream. The cost: the events behind it are given too, wanted or not. |
| Few tries, one number for the application `[proposed]` | A number for each handler or target | There is little to tune in a few seconds. |
| No letters while what every event needs is away `[proposed]` | A letter for each event | One failure would leave thousands of letters, and the store that keeps them may be what is away. The cost: a crash meanwhile leaves the streams on the list behind without one. |
| Every broker transport is durable | Allow one that forgets | A broker is there to outlive a process. |
| In process, only an orderly stop saves what is left, as names, unless the host wants more | Always save each event on its way; save nothing; save the events | Ordinary work writes nothing extra, and the events are in the store. The cost: what a crash cuts off waits for its stream's next event or an operator. |
| One unfinished list, in memory, saved at an orderly stop or written through `[proposed]` | Streams noted in memory, a record of the stop, and an outbox around the bus, side by side | All three name the streams to look at. Only when it is written differs. |
| With the option on, the name is saved in the event's own write `[proposed]` | Save it before the write, in any storage | Before it, each write needs an entry of its own, kept until its outcome is known, by one process at a time; and a server may finish a write after its client died. In the same write all of that goes. The cost: only the event store can hold it. Files stay possible for the names of an orderly stop. |
| The list is a table in the event store, behind an interface | Files | One write, in what is there already. The interface leaves room for files. |
| A stop adds its names to the saved list `[proposed]` | Replace what is there; a note of each run | Two copies that stop in turn lose nothing. The cost: a mark of one hides the crash of another. |
| Try a refused credential again like any broken connection `[proposed]` | Stop, and wait for the next start | A login service that fails for a minute mends by itself. The cost: an alert at each try, until somebody mends it. |
| Remove the saved list before the work begins, unless it is written through `[proposed]` | After each stream, or once all are done | A crash meanwhile would look like an orderly stop. The cost: that crash loses the names, and the next start warns. |
| A handler in another process without a broker hears the in-process bus over gRPC | A bus of its own | One bus fewer, and the same rules. The cost: what is committed while it is away is not sent later, unless the list is written through. |
| A transient's letter may be put back by age, if the host sets one `[proposed]` | Never by itself; always | A quiet stream then mends without an operator. The cost: each time that fails alerts again; after a long outage many come back together; and what fails for ever, as logic that always crashes, is tried for ever. |
| A resume looks for what is behind `[proposed]` | Save each stream that waits | Nothing is written meanwhile. The cost: the resume of a whole aggregate compares every stream of it, once. |
| Read the store from the position, but for an event given directly | Keep and sort arriving events in memory; a cache of decoded events | One mechanism covers gaps, repeats and order, and there is no size to set. The cost: a handler that is behind reads and decodes for itself. |
| Give one event in each call | Give several in one book | A failure then belongs to one event. The cost is more calls when catching up. |
| Pass over a type the handler does not list `[proposed]` | Give every event of the aggregate | Logic need not answer for what it does not follow. The cost: a release that lists more types is given them only from its position on, and what an old copy passes over during a rollout is never given. |
| Sent directly, a skip takes the whole event | Skip only the failed message | angzarr would have to remember what was skipped, and ask the handler again. The cost: a message with nothing wrong may never be sent. |
| In the application's own process, begin no second call for a stream while the first still runs | Try again beside it; allow logic only in children | Two calls would overlap, and each would hold a thread. The cost: a hang on many streams can still take every thread, and one that never ends is freed only by a restart. |
| Between processes, try again though the earlier call may still run | Wait until it ends | The bus cannot see its end. The cost: two calls may overlap. |
| An exception that nobody caught is a crash | It is a bug | angzarr cannot tell a passing cause from a fault. The cost: a plain fault is tried a few times for nothing. |
| Keep messages in the event store | Keep them in files | One write covers position and messages. |
| Take a caller's place before its events are written | After, but before they are announced | A turn already running can read a written event before it is announced. |
| Ask a handler's coordinator for the caller's place directly | Let the broker bring the events | A broker holds back what follows on too much unanswered. The caller would wait for others' backlog. |
| Tell a broker "done" once the letter is saved | Leave a failed event with the broker | The broker would bring it again and again, past the few tries. |
| A caller goes first | A fair queue | Its stream is caught up on the way. A host that calls without pause can starve waiting streams. |

## Relies on

- **Store**, *Writing* (STORE-KEEP-002, -003): position, entry and outbox messages land in one write, only on the
  position read; the names on an unfinished list land with the event, if the host wants. *Reading* (STORE-READ-001):
  a read shows every event the bus was told of. *When the store fails*
  (STORE-FAIL-001): when it is away, and when it is back.
- **Aggregates**, *Repeats and conflicts* (AGG-REPEAT-001): a repeat is known by its id, whose recipe stands there;
  the bus sends a message again under the same one. *Failures* (AGG-FAIL-001): a target tells a refusal from a
  transient and from a bug. *Ended and wiped streams* (AGG-OVER-001): the answer of a stream that is over is final.
- **Handlers**, *What each kind is asked, and answers* (HANDLER-SEND-001, HANDLER-REFUSED-001): what is sent, and who
  is told of a refusal. *The entry* (HANDLER-ENTRY-002): a missing one is made again, never beside a turn on its
  stream. *Wipes, ends and shreds* (HANDLER-WIPE-001): a handler is given a wipe, and nothing older.
- **Sealing**, *Shredding a subject* (SEAL-SHRED-005): a fact that needs a shredded value leaves a letter.
- **Management**, *Looking* and *Acting* (MANAGE-SEE-001, -003, MANAGE-REPLAY-001, MANAGE-SKIP-001,
  MANAGE-BACKFILL-001): an operator sees letters and what is behind, replays, skips, backfills, suspends, and deletes
  letters.
- **Host and transports**, *Business logic, wherever it is* (HOST-FAIL-001): which failure is a transient, threads,
  children, and logic that is away. *Start and stop* (HOST-STOP-001): the time of a stop. *What the host hands in*
  (HOST-GIVEN-001): tasks, clock and connections.
- **Code generation**, *What an author declares*: the types a handler lists.
- NATS brings a lasting consumer again what it has not answered (JetStream documentation, Consumers).
