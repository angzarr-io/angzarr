---
parent: high-level-design
prefix: BUS
---
# The bus

## Purpose

The bus brings recorded events to the handlers that want them. It alone decides what a handler is given, in what order,
and what waits; a transport only carries. Commands and facts do not travel by the bus: they go by a gRPC call to their
target's coordinator. The words, and what a transient and a bug are, stand in the
[high-level design](../../high-level-design.md). The rules are in the feature files, as `@BUS-...`.

## More words
| Word | Meaning here |
|---|---|
| **Handler** | A projector, policy, reactor or process manager. The aggregate it names is a kind, such as "order", not one order. What sends events to NATS is none of these, but waits and gets stuck as they do. |
| **Stream** | One aggregate, root and edition. A fork is a stream of its own: handlers are given what the fork itself recorded, not its parent's events again. |
| **Position** | How far one handler has got on one stream. A reactor's is always saved, even if its state is only in memory. |
| **Mark** | A saved note beside the position: "this handler is not finished here", with the cause, and the target it waits for if there is one. A suspended stream on which something waits has one too. |
| **Letter** | A record of a failed event or message, kept with the handler whose work it is, for an operator to replay or delete. Deleting it has the handler skip the event or, with an outbox, that message alone. |

| Four ways to **wait** | Why | At a restart |
|---|---|---|
| **Tried again** | A transient, a crash or a hang among them | Tried again, if its mark was saved |
| **Waiting for an operator** | A bug | Still waits, until its letter is replayed or deleted |
| **Suspended** | An operator said so | Still waits, until an operator resumes it |
| **Left over at a stop** | The host's time ran out: an interruption, not a failure | Done at once, with no alert |

## How it works

There is no central bus process: each handler's coordinator does the bus's work for it.

```mermaid
flowchart LR
  commit[A commit in this process] --> list
  grpc[gRPC feed] --> list
  nats[NATS] <-->|"done, or again later"| list
  mark[("Marks, at a start")] --> list
  list[Streams to look at] --> turn[One turn on one stream]
  call[A caller who waits] -->|goes first| turn
  store[(Event store)] -->|events after the position| turn
  turn <-->|"event, answer"| handler[Handler]
  turn <-->|"command or fact, by gRPC"| target[Target's coordinator]
  turn -->|"position, or mark"| pos[("Handler's records")]
```

**Who wants an event.** A handler is given the events of the aggregates it names, if they are of a type it lists. Any
other is passed over: the position moves on without a call `[proposed]`. angzarr's own events, which say that a stream
was wiped, ended or had a subject shredded, are always given. A stream new to a handler begins when it next has an
event, or an operator asks: at its first event, or the first since a start time its host sets.

**What arrives is a hint.** A commit, a gRPC message or a NATS message all say the same thing: this stream has events up
to here. The coordinator notes the stream once, however often it is told. It keeps no queue of events.

**A turn.** A handler works on several streams at once, but each stream has one turn at a time. A turn reads the
position, reads the store from there, and gives the handler one event. The next is given only when that one is handled.
The turn goes on until the stream is up to date, but gives up its place after any event if a caller is waiting for one.
An event that arrives out of sequence is not given: its stream is brought up to date first, or, if something blocks it,
the event waits behind that. A replay does not change the order either. If the position moved meanwhile, the answer is
not saved: the turn reads again, and drops the answer if the event has been passed.

**Handled** means that the handler has answered, and that each message it sent is answered by its target or saved for
delivery. Normally the handler's coordinator calls the target and waits for its answer. A later event's message therefore
cannot overtake an earlier one's.

**Stuck.** A bug makes a stream stuck at once; a transient does after a few quick tries, each one logged. The mark is
saved, an operator is alerted, and that stream waits, for that handler alone. A transient is tried again, more slowly,
without a limit, and each failed try alerts; monitoring groups alerts, the bus does not. Any other failure is a bug: a
letter is kept and an operator must act, who can have any stuck event skipped. A wipe ends it.

**A crash** is logic that ended without an answer: its process ended, or an exception was caught by nobody. So a plain
coding fault that throws is tried again, with alerts, until it is mended. A server written without angzarr's library
may turn such an exception into an error that explains nothing, and that is a bug.

**A call given up** at its deadline may still be running. In the application's own process, no other call for its
stream begins while it does: each due try still alerts, and the event is tried again once that call has ended. A call
that never ends is freed only by a restart. In another process the bus cannot see whether it has ended, so the next
call may run beside it: logic must stop when it is told that its call is over. Logic that may hang, or bring its
process down, belongs in a child process (Host and transports).

**Letters that stop nothing.** Three letters are only a record, and the handler has gone on: of a command to a stream
that was ended or wiped, of a fact that needs a shredded subject's value, and, with an outbox, of a refusal that the
handler failed to take. Deleting one skips no event.

**A skip** takes the whole event when its messages are sent directly: those not yet delivered are never sent, and what
was delivered stands. The operator is told beforehand which will never be sent. With an outbox each message is saved,
and skipped, on its own.

**A caller who waits.** A call may name handlers, of any kind, and wait for their results. Before its events are
written, it takes its place with each of them. The place holds nothing up: whichever turn handles them, the result goes
to the caller. Its turn is the next free one, ahead of the streams nobody waits for, after what the stream had waiting.
One that fails gives its error beside the others' results. A message back to the same stream is waited for, with the
handlers of what it records; one to another stream is not. A time limit ends it. A repeat gets no earlier result.

Between processes the same holds, and no broker is part of it. The caller's coordinator asks each named handler's
coordinator for the place, writes, and then tells each one the sequences, or that nothing was recorded, which gives the
place back. What it tells is a hint like any other. One that does not answer does not hold up the write: the caller is
given an error for it, and it hears of the events as if nobody waited.

**Start and stop.** A start reads the marks and goes on with those streams, and sends what an outbox still holds. At a
stop the bus works for the time the host allows, cuts off what still runs, marks every stream that is left, and names
each to the host. The marks are one write, however many, and belong to that time.

## Transports

A transport connects, and connects again until it succeeds, with an alert at every failed try after a few quick ones. It
carries events, turns them to and from bytes, keeps no positions and decides nothing.

| | In process | gRPC feed | NATS |
|---|---|---|---|
| Who uses it | A handler beside the store | A handler in another process, without a broker | Handlers in other processes, through a broker |
| How the bus hears | Each commit names its streams | The store's owner sends each commit | A durable consumer for each handler, named by the host |
| Events it missed while away | Not sent later | Not sent later | Delivered, unless older than the host lets NATS keep them |

**Only NATS is answered.** "Done" means the bus is now responsible, not that the event was handled: the position or the
mark is saved. If neither can be saved, the answer is "again later". A copy too damaged to say which stream it is of is
"done", with an alert: to bring it again would not mend it. That is the one exception. What sends events to NATS is a part of angzarr, not a
component, and may carry any aggregate; while NATS is away, its streams are stuck like a handler's.

**What can be left behind.** An event has no mark if it was never tried: after a crash, while a gRPC handler was away,
before a handler was added, when a second process on the same store commits, or when NATS drops it for its age. Nor
has one that was being tried for the first few times when the process ended, even if the logic itself ended it: nobody
is alerted. It waits for the stream's next event, or for an operator, who can ask which streams are behind.

## The outbox

Without an outbox, the handler is asked again after a crash, and so it is by a replay. A repeated message is
recognised and dropped if it recorded something; one that was refused is decided again, and may now be accepted. A
corrected handler may answer differently. Another order changes nothing. A message of the same type to the same
target, with other content, is dropped: the first stands. One to another target is new: both stand. What makes a
message the same is Aggregates'.

A host may give a handler's coordinator an outbox. It keeps the handler's messages, in the same write as the position and
in the handler's own event store, and sends them afterwards. Each is kept until its target has answered, and none overtakes
another to its target stream. So a slow target, or a bug there, holds only what follows to that target stream.
The interface leaves room for a backend that cannot join the store's write.

## Decisions

| Decision | Refused | Why |
|---|---|---|
| Read the store from the position | Keep and sort arriving events in memory | One mechanism covers gaps, repeats and order. The cost is reading the store. |
| Give one event in each call | Give several in one book | A failure then belongs to one event. The cost is more calls when catching up. |
| Save a mark only when a stream is stuck, left over or suspended | Save a note for each event on its way | Normal running writes nothing extra. The cost: what was never tried waits, and so does, with no alert, what was on its first tries when the process ended. |
| Pass over a type the handler does not list `[proposed]` | Give every event of the aggregate | Logic need not answer for what it does not follow. The cost: a release that lists more types is given them only from its position on, and what an old copy passes over during a rollout is never given. |
| Sent directly, a skip takes the whole event | Skip only the failed message | angzarr would have to remember what was skipped, and ask the handler again. The cost: a message with nothing wrong may never be sent. |
| In the application's own process, begin no second call for a stream while the first still runs | Try again beside it; allow logic only in children | Two calls would overlap, and each would hold a thread. The cost: a hang on many streams can still take every thread, and one that never ends is freed only by a restart. |
| Between processes, try again though the earlier call may still run | Wait until it ends | The bus cannot see its end, and one hang would hold the stream for ever. The cost: two calls may overlap. |
| An exception that nobody caught is a crash | It is a bug | angzarr cannot tell a passing cause from a fault. The cost: a plain fault is tried without end, and alerts. |
| When the store cannot be read, as when its owner is away, no stream is stuck: turns wait, and a broker is told "again later" `[inferred]` | Mark each stream | It is one failure, already told, not one for each stream. |
| Ask a handler's coordinator for the caller's place directly | Let the broker bring the events | A broker holds back what follows on too much unanswered. The caller would wait for others' backlog. |
| Keep messages in the event store | Keep them in files | One write covers position and messages. |
| Take a caller's place before its events are written | After, but before they are announced | A turn already running can read a written event before it is announced. |
| Tell a broker "done" once the mark is saved | Leave a stuck event with the broker | Brokers count attempts and give up. The bus must not. |
| A caller goes first | A fair queue | Its stream is caught up on the way. A host that calls without pause can starve waiting streams. |

## Relies on

- **Store**, *Writing* (STORE-KEEP-002, -003): position, mark, letter, entry and outbox messages land in one write,
  only on the position read; so do all marks of a stop. *Reading* (STORE-READ-001): a read shows every event the bus
  was told of. *When the store fails* (STORE-FAIL-001): while it cannot be written, no turn begins.
- **Aggregates**, *Repeats and conflicts* (AGG-REPEAT-001): a repeat is known by its id, whose recipe stands there; the bus sends a message again
  under the same one. *Failures* (AGG-FAIL-001): a target tells a refusal from a transient and from a bug. *Forks,
  ended and wiped streams* (AGG-OVER-001): the answer of a stream that is over is final.
- **Handlers**, *What each kind is asked, and answers* (HANDLER-SEND-001, HANDLER-REFUSED-001): what is sent, and who
  is told of a refusal. *The entry* (HANDLER-ENTRY-002): a missing one is made again, never beside a turn on its
  stream. *Wipes, ends and shreds* (HANDLER-WIPE-001): a handler is given a wipe, and nothing older.
- **Sealing**, *Shredding a subject* (SEAL-SHRED-005): a fact that needs a shredded value leaves a letter.
- **Management**, *Looking* and *Acting* (MANAGE-SEE-001, -003, MANAGE-REPLAY-001, MANAGE-SKIP-001): an operator sees
  what waits and what is behind, replays, skips, backfills and suspends. No replay runs during a suspension.
- **Host and transports**, *Business logic, wherever it is* (HOST-FAIL-001): which failure is a transient, threads, and children. *Start and
  stop* (HOST-STOP-001): the time of a stop. *What the host hands in* (HOST-GIVEN-001): tasks, clock and connections.
- **Code generation**, *What an author declares*: the types a handler lists.
- NATS brings a lasting consumer again what it has not answered (JetStream documentation, Consumers).
