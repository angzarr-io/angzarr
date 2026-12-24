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
| **Mark** | A saved note beside the position: "this handler is not finished here", with the cause, and the target it waits for if there is one. |
| **Letter** | A record of a failed event or message, for a person to replay or delete. Deleting it has the handler skip the event. |

| Four ways to **wait** | Why | At a restart |
|---|---|---|
| **Tried again** | A transient, a crash or a hang among them | Tried again |
| **Waiting for a person** | A bug | Still waits, until its letter is replayed or deleted |
| **Suspended** | A person said so | Still waits, until a person resumes it |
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

**Who wants an event.** A handler is given the events of the aggregates it names. A stream new to it begins when it next
has an event, or a person asks: at its first event, or the first since a start time its host sets.

**What arrives is a hint.** A commit, a gRPC message or a NATS message all say the same thing: this stream has events up
to here. The coordinator notes the stream once, however often it is told. It keeps no queue of events.

**A turn.** A handler works on several streams at once, but each stream has one turn at a time. A turn reads the
position, reads the store from there, and gives the handler one event, a split one with all its parts. The next is given
only when that one is handled. An event that arrives out of sequence is not given: its stream is brought up to date
first, or, if something blocks it, the event waits behind that. Only a replay can change the order.

**Handled** means that the handler has answered, and that each message it sent is answered by its target or saved for
delivery. Normally the handler's coordinator calls the target and waits for its answer. A later event's message therefore
cannot overtake an earlier one's.

**Stuck.** A bug makes a stream stuck at once; a transient does after a few quick tries, each one logged. The mark is
saved, a person is alerted, and that stream waits, for that handler alone. A transient, a crash or a hang included, is
tried again, more slowly, without a limit, and each failed try alerts; monitoring groups alerts, the bus does not. Any
other failure is a bug: a letter is kept and a person must act, who can have any stuck event skipped. A wipe ends it.

**A caller who waits.** A call may name handlers, of any kind, and wait for their results. Before its events are
written, it takes its place with each of them. The place holds nothing up: whichever turn handles them, the result goes
to the caller. Its turn is the next free one, ahead of the streams nobody waits for, after what the stream had waiting.
One that fails gives its error beside the others' results. A message back to the same stream is waited for, with the
handlers of what it records; one to another stream is not. A time limit ends it. A repeat gets no earlier result.

**Start and stop.** A start reads the marks and goes on with those streams. At a stop the bus works for the time the host
allows, cuts off what still runs, marks every stream that is left, and names each to the host.

## Transports

A transport connects, and connects again until it succeeds, with an alert at every failed try after a few quick ones. It
carries events, turns them to and from bytes, keeps no positions and decides nothing.

| | In process | gRPC feed | NATS |
|---|---|---|---|
| Who uses it | A handler beside the store | A handler in another process, without a broker | Handlers in other processes, through a broker |
| How the bus hears | Each commit names its streams | The store's owner sends each commit | A durable consumer for each handler, named by the host |
| Events it missed while away | Not sent later | Not sent later | Delivered, unless older than the host lets NATS keep them |

**Only NATS is answered.** "Done" means the bus is now responsible, not that the event was handled: the position or the
mark is saved. If neither can be saved, the answer is "again later". What sends events to NATS is a part of angzarr, not
a component, and may carry any aggregate; while NATS is away, its streams are stuck like a handler's.

**What can be left behind.** An event never tried has no mark: after a crash, while a gRPC handler was away, before a handler
was added, when a second process on the same store commits, or when NATS drops it for its age. It waits for the stream's
next event, or for a person, who can ask which streams are behind.

## The outbox

Without an outbox, the handler is asked again after a crash. A repeated message is recognised and dropped, but if the
handler now answers differently, both answers stand.

A host may give a handler's coordinator an outbox. It keeps the handler's messages, in the same write as the position and
in the handler's own event store, and sends them afterwards. Each is kept until its target has answered, and none overtakes
another to its target stream. So a slow target, or a bug there, holds only what follows to that target stream.
The interface leaves room for a backend that cannot join the store's write.

## Decisions

| Decision | Refused | Why |
|---|---|---|
| Read the store from the position | Keep and sort arriving events in memory | One mechanism covers gaps, repeats and order. The cost is reading the store. |
| Give one event in each call | Give several in one book | A failure then belongs to one event. The cost is more calls when catching up. The book can hold several, so this may change later. |
| Save a mark only when a stream is stuck or left over | Save a note for each event on its way | Normal running writes nothing extra. The cost: what was never tried waits. |
| Keep messages in the event store | Keep them in files | One write covers position and messages. |
| Take a caller's place before its events are written | After, but before they are announced | A turn already running can read a written event before it is announced. |
| Tell a broker "done" once the mark is saved | Leave a stuck event with the broker | Brokers count attempts and give up. The bus must not. |
| A caller goes first | A fair queue | Its stream is caught up on the way. A host that calls without pause can starve waiting streams. |

## Relies on

- Position, mark, letter and the outbox's messages are saved in one write; a position moves only from the value read.
  A read shows every event the bus was told of, and says where a purge or a fork left a gap (Store).
- A handler's failure says: transient or bug. A crash, or no answer in time, is a transient (Running business code).
- An event is identified by its cover and sequence; a command or fact also has an id. A repeat is recognised by that id
  and not applied again: it is answered as already applied, with its events, without a projection already made. A
  handler's message sent again keeps its id. A target tells a refusal from a failure, and logs each outcome (Aggregates).
- A projector's missing entry is rebuilt, never beside a turn on its stream (Projectors).
- A person can list what is behind, replay, delete, skip, backfill, suspend and resume (Management). Marks are
  shown to people; while the disk is full no turn begins (Readiness).
- The host gives tasks, a clock and connections, and runs one copy of each handler (Host). NATS redelivers to a durable
  consumer what it has not acknowledged (JetStream documentation, Consumers).
