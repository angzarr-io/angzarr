---
parent: high-level-design
prefix: HANDLER
---
# Handlers

## Purpose
A handler responds to events. This part covers the three kinds: what each is asked, answers and remembers.

It does **not** decide which events a handler is given, their order, or what follows a failure (Bus), whether a command is
accepted (Aggregates), or what a person may do (Management). The words stand in the [high-level
design](../../high-level-design.md). The rules are in the feature files, as `@HANDLER-...`. What `[proposed]`, `[open]`, `[inferred]`
and *(planned)* mean stands there too.

## More words
| Word | Meaning here |
|---|---|
| **Position** | How far a handler has got in a stream. angzarr alone keeps it, and always saves it. |
| **Entry** | The one thing that angzarr keeps for a projector or a reactor about one stream. |
| **Integration aggregate** | An ordinary aggregate whose purpose is to join several others. Elsewhere often a [process manager](../../prior-art.md#process-manager), or a [saga](../../prior-art.md#saga). |

## What each kind is asked, and answers
| | Follows | Given with each event | Answers | Remembers |
|---|---|---|---|---|
| **[Policy](../../prior-art.md#policy)** | one aggregate | nothing more | messages | nothing |
| **Reactor** | one aggregate | its last entry *(planned)*, if it declares one | messages, and its new entry *(planned)* | its entry *(planned)*, or nothing |
| **[Projector](../../prior-art.md#materialized-view)** | one aggregate or more | its last entry *(planned)* | its new entry *(planned)*, which is also its result; or what to publish | its entry *(planned)*, its own storage, or nothing |

**One aggregate, or several.** Each aggregate is a domain. What joins several is an integration aggregate (below), so a policy
or a reactor that follows two is refused. A projector may follow several, since it decides nothing. No order is promised
between them.

**Sending.** The business logic answers with messages, each with a payload and a root. They have no order among them, but that
a delete goes last; what depends on something having happened follows the event that records it. Any aggregate may be the target. It
follows from the message's type; if several aggregates take the type, or it is unknown here, the cover names which one. The
coordinator adds the rest of the [envelope](../../prior-art.md#envelope): the id (Aggregates), the [correlation](../../prior-art.md#correlation-identifier), the cause, and how many reactions led to this message.
angzarr counts them, so that an endless ring can be seen, but never stops one. A handler states no expected
sequence: sequences are for control, not data (Aggregates). The target decides on its present state.

**A wrong message is a permanent failure.** A handler declares the types it sends. A type not declared or a missing
root is found before any of the answer is sent. A message that its target cannot read or does not know is the
handler's error too, not a refusal; what other targets took stands. A policy may send
to any stream, the one whose event it answers included. While an application runs, angzarr does not look for messages that go
round in circles; the generator is to warn of them *(planned)* (Code generation, *When a declaration is wrong*).

**A fact that any aggregate may take**, such as the scheduler's alarm, is different: if its target does not take it, there
is an alert, no dead letter, and the event counts as handled. One such target must not stop a handler that serves all.

The description of a handler names those facts among the messages that it sends, so its coordinator can tell such a fact from a message
with a wrong target. The generator sees which they are; the author states nothing.

**A refusal comes back, and is compensated.** The handler that sent the command is called once, with the event, the command and
the refusal. Its answer is a **[compensation](../../prior-art.md#compensating-transaction)**: one fact or none, for the stream whose event led to the command. The author names
no target. A policy [translates](../../prior-art.md#message-translator) here too; its aggregate decides what follows. Who else must know hears it from that aggregate's
event, by another policy. One message only, or a crash could fall between two; and a fact, since a command could be refused in turn,
without end. The same call is made for a command that its target cannot record because the subject of a value was shredded (Sealing).
If this call fails, the whole event is handled again later.

**That stream is the [saga log](../../prior-art.md#saga-log).** A target records nothing when it refuses, so a command sent again after a crash might be
accepted, after its refusal was compensated. So before a coordinator sends a command again, it looks in the stream of the event for the
compensation of that command, by its id. If it is there, the command is not sent, and the handler is not asked. If it is not
there, nobody has acted on a refusal, and the command may be decided afresh. The first time an event is handled nothing is
looked up. What stays: a handler that compensated with nothing, or whose aggregate recorded nothing for the fact, may see the command accepted the second time;
a copy of a command that was delayed on its way is decided when it arrives; and if the event's stream is over by then, the compensation records
nothing, which is logged and alerted (Bus).

The logic is not told that the
target stream has ended or was deleted; that raises an alert, and the event counts as handled (Bus). Nor is it told of a
rejected fact, one that needs a new value for a shredded subject; the event that led to it goes on the DLQ (Sealing).

**A reactor** changes the outside world, where angzarr cannot see whether something was done. So before each act its own
logic is asked for a **verdict**: is this already done ([observe before acting](../../prior-art.md#observe-then-act))? It answers *deliver*, and is told to act; or *skip*, already done,
perhaps with messages and a new entry. The author writes one verdict for each event that the reactor follows, and one for a refusal.
If asking fails, nothing is done, and that is an ordinary failure. A reactor whose act does no harm twice
may declare itself idempotent, and is not asked. A slow act can be done twice too, if the platform gives up the call meanwhile.
So the act is handed an [idempotency key](../../prior-art.md#idempotency-key), the same for every try of one event, by which the outside can recognise it.

**The verdict on a delete or an end may be left out**, and is then *deliver*, since most reactors do nothing outside for one. The cost: an author
who does act outside on a delete, and forgets its verdict, may do that act twice after a crash.

**A reactor does one act for each event.** Two acts are two reactors, each with a key, tries and dead letters of its own, so that
one can fail without the other. If the second must follow the first, it follows an event that the first one's message led to.

**An act that takes long is only started.** While a reactor acts, its stream waits, and at the platform's deadline the call is
given up though the outside may still be working. So the reactor starts the work, says so in a message, and answers. When the
work ends, its result comes in as a fact, sent by whatever part of the application the outside reports to. An alarm
(Scheduler) covers the case that nothing ever comes.

**A skip must bring all that is still owed:** the entry, and every message of the act that may not have arrived. One
that had arrived does no harm. After a crash between the act and its messages, only this answer still brings them.

## Joining several aggregates
Work that waits for several aggregates, such as an order that ships once it is placed and paid, is an **integration
aggregate** ([orchestration](../../prior-art.md#process-manager)). Without one, each policy just sends on what its
aggregate recorded ([choreography](../../prior-art.md#choreography)). Nothing in angzarr treats it differently from any other aggregate.

1. **In.** A policy on each aggregate sends it a fact, or a command where it may say no.
2. **Decide.** It records events of its own. It takes one message at a time in each stream, so two that arrive together
   are decided one after the other. Messages from different aggregates come in no fixed order; any may be the first.
3. **Out.** A policy that follows it sends what comes next.

```mermaid
flowchart LR
  order[Order] -->|OrderPlaced| p1[Policy] -->|fact| f[Fulfilment]
  payment[Payment] -->|PaymentTaken| p2[Policy] -->|fact| f
  f -->|ReadyToShip| p3[Policy] -->|Ship| shipping[Shipping]
```

**It never sends, because the decision has to be saved first.** A policy asked again after a crash reads the same event and
sends the same message under the same id, unless a new release came in between (Bus). The stream's root should be one that
every policy that feeds it can work out from its own source stream, such as the order's own id. The correlation id serves too,
but a delete carries that of its own request, so it does not lead there. A refused command comes back to the policy that sent it, whose compensation tells the aggregate. So may a policy that
is told of a delete, an end or a shred. An alarm reaches the aggregate as a fact.

**Wrapped events** *(planned)*. Many a policy on the way in would only pass the event on. angzarr can supply that
policy. When an integration aggregate has a fact handler for another aggregate's event, its coordinator follows that
aggregate, wraps each such event as a fact, and gives it to its own aggregate.

- It is a policy like any other, through the same interface; only, the coordinator of the aggregate that is fed runs it.
  Order, tries, dead letters and the position are a policy's.
- Nothing is declared: it follows from the handler. The aggregate's generated page lists the foreign events it takes,
  since a change of such an event reaches this aggregate too.
- The fact's id comes from the event. The root is the event's correlation id.
- Only what the aggregate decides is recorded, with the event as its cause.
- A fact that led to no event is judged again, on a newer state, if a crash comes before the position is saved.

An author still writes a policy where an event needs translating, another root, or the right to be refused.

## The entry *(planned)*
Until it is built, a projector keeps a model of its own, and a reactor asks the outside whether an act was done, or is idempotent.

A projector or a reactor may have one entry for each stream. angzarr hands it over with each event and keeps the new one,
apart for each handler. **A reactor's entry is always durable.** Only its author knows whether it may forget: one that must
remember declares an entry, and one that need not declares none. A projector's entry can be made again from its stream, so
there the platform chooses, and the logic is the same:

| | In memory | Durable, in the store |
|---|---|---|
| May be lost | at any time: at a restart, or for want of room; it is loaded again when needed | no |
| Suits | early work, short streams, low traffic | long streams, many lookups |

**The position is not part of the entry.** It is always saved in the store, also for a projector whose entries are only in
memory, and for a reactor that has none. So a reactor always knows which sequences it has finished, and no restart, replay or
catch-up makes it act on them again. Only an event whose handling a crash cut off comes back, and then its verdict is asked for first. A reactor without an entry has to ask the outside, or be idempotent.

**Loading.** A projector's missing entry is made by giving it the stream again from where it began. Its position does not go back. If it fails on the way, nothing of the load is kept. The
lookup that asked for it gets the error, with an alert. An event that needed it has failed, like any other: its dead letter's
cause names the event on which the load failed. The next event or
lookup begins the load again.

**After a new release** the upcaster brings an old entry into its current form. A projector's entry that still does not fit
is loaded again; a reactor's is a permanent failure.

## Reading a projector
**Looking up.** One service, the same for every application, answers a lookup by projector and cover with the entry and the
sequence it reaches. It may be behind. Only if no entry is kept is the stream loaded first, and the reader sees no
difference. "Does not exist" is said only after the event store was asked. It can also be "cannot be loaded", with the
reason, "deleted", or "older than this projector's start time".

**Own storage** (a database, files) is for a model that lists, searches or joins streams, which an entry never does. Such a
projector answers its own readers and has no entry. A caller who waits for it is told only that it is done. The
position is saved after its answer, so an event can come twice, but never go missing. The projector saves each event's
sequence with its rows, and so an event given twice changes nothing.

**Publishing** is output one way: a projector answers with messages for the outside, and its coordinator hands them to the
publisher that the platform supplies. A projector keeps a model or publishes, not both, so that loading a model never sends out
old news. A crash can publish an event twice, under the same id. Whether sensitive values leave in the clear is `[open]`.

**One event at a time, or several.** A projector written on the generated functions works on one event at a time, whatever its store allows.
If its code hangs and blocks, all its streams wait until it ends, and each event that waits past the limit gets a dead letter. One written on the
component's service works on several streams at once, and there only the one stream waits.

**A caller may wait** for handlers of any kind (Bus).

## A new name, and the alias
A corrected projector gets a new name and is backfilled beside the old one (a [blue-green](../../prior-art.md#blue-green) rebuild), so readers have the old model until the new one
is whole. They use an **alias**: one saved record that says which projector a name stands for, in lookups and in calls that
wait. The answer to the backfill tells how each stream ended; then a person moves the alias with one management call.
All readers move together, while everything runs. Both projectors run in one process, for now. The application
itself moves the readers of a projector's own storage.

A handler whose name is new is given the whole history, also if it sends or acts. For the exceptions, mostly reactors, the platform can
set a start time (Bus).

## Deletes, ends and shreds
**Told of a delete.** A handler has copies of its own to erase. So a delete is given to every handler of the stream, as its
last event, in place of the events it had not reached. What angzarr kept for the handler goes with the stream, in the same
write (Store). If it is kept in another store, it goes when the handler's coordinator hears of the delete. Until then an older event
may still be given, and a lookup answered; afterwards nothing. An answer that is still being made is sent all the
same, since its event did happen, but not a delete in it; and a refusal of it is told as always. The cost: a message can take effect for a stream that is gone, until
the handler's answer to the delete undoes it.

**Sending a delete** is declared like any message. It may be of the stream that the handler answers, a policy's too. It is sent
last, once every other message of the answer has been answered and any refusal among them has been handled, and has its id and correlation like any message. A delete that
states a sequence, or names handlers to wait for, is the handler's error. The logic is not told what became of it. *No such
stream* and *deleted before* count as done. Two costs, both only when an answer is sent again after a crash: a stream that did
not exist, and was created meanwhile, is deleted then; and a command of the same answer to the deleted stream raises an alert for
nothing. A build that cannot delete does not send it, and only logs that, which is easily
overlooked. If only the target's build cannot, or the target cannot be reached, the event goes on the DLQ, and its stream waits (Bus).

**Told of an end.** An end comes after all other events but a later shred, so the handler knows that nothing more will come.
Nothing is cleared.

**Given a shred** *(planned)*. Destroying the key ([crypto-shredding](../../prior-art.md#crypto-shredding)) does not reach copies that a handler made in the clear. So the shred event, which
names the subject by its id, is given in order to every handler of a stream that held such a value (Sealing). The handler
erases its copies, those in its entry included. In what angzarr keeps for it, only that subject's values change: they read
as erased. If the events it follows hold sensitive fields and its author wrote nothing for a shred, it fails with
"unimplemented", which is a permanent failure.

**Who has heard.** A call that ends or deletes a stream may name handlers to wait for; each answers, or its error is given.
A call that shreds waits for none (Sealing). One that was suspended or away, or that a crash
cut off, hears only when an operator has it brought up to date, since the stream has no next event (Bus).

## Decisions
| Decision | Refused | Why |
|---|---|---|
| A refusal is compensated with one fact or none, to the event's own stream, which serves as the saga log | Several messages to anyone; a log of refusals beside the events; the target keeps its refusals; one write for both sides; [two-phase commit](../../prior-art.md#two-phase-commit) | The event already says what was compensated, in one program or several. A log beside it is a second record of the same. A target that keeps refusals does so for every caller. The two sides have a coordinator and maybe a store each, so no write covers both, and a commit in two phases blocks the target while the sender is away. The cost: news for a third aggregate takes one event and one policy more |
| angzarr keeps the entry and answers lookups | Each application does | Moving from memory to the store changes no logic. The cost: a field and a service |
| angzarr alone keeps every position | A projector may keep its own | One way to be told and to catch up. The position is saved after the answer, so an event may come twice but is never lost |
| A person moves the alias, live | A setting of the platform | No restart. The cost: a saved record and a call |
| What joins several aggregates is an aggregate | A kind of its own that hears events and sends messages (a [process manager](../../prior-art.md#process-manager), a [saga](../../prior-art.md#saga)) | Such a kind sends on a decision that is not saved yet; after a crash or a failure it may decide differently, and both messages stand. Here the decision is an event first. The cost: a policy more, and people look for the kind they know |
| Wrapped events are a policy, run by the coordinator of the aggregate that is fed *(planned)* | A way into the aggregate of their own | Order, tries, dead letters and position are a policy's already. The cost: a fact that led to no event may be judged twice |
| A reactor does one act for each event | Several, each with a key of its own | Two reactors already keep two acts apart. The cost: one more reactor |
| A handler's delete goes last, a policy's of its own stream too | Send it with the other messages | The delete would take the rest of the answer with it. The cost: while the target cannot be reached, or cannot delete, the handler waits on that stream |
| A reactor's entry is always durable | The platform chooses, as for a projector | It cannot be made again without acting on old events, and only the author knows whether losing it does harm |

## Relies on
- **Bus**: *What the handler is given*, for the start time; order, failures, waiting callers and a handler asked again: BUS-STUCK-001, -002, BUS-CALL-001, -002.
- **Aggregates**: *Repeats and conflicts*, for a message's id; *Ended and deleted streams*, AGG-DELETE-001.
- **Store**: *Writing*, for the position and the entry; *Deleting a stream*, STORE-DELETE-001.
- **Management**: *Acting*, for backfill, suspend *(planned)* and the alias.
- **Code generation**: *What is made from it*, for the calls each kind must answer.
- **Sealing**: *The shred*, SEAL-SHRED-002.
